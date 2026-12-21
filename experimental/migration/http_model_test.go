package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func modelRequestFixture() ModelRequest {
	return ModelRequest{Role: Translator, ProtocolVersion: modelProtocolVersion, MaxOutputTokens: 128,
		Instructions: "Return raw SQL", SourceDescription: "fixture schema only", TargetEngine: "postgres"}
}

type fixtureModelTransport func(*http.Request) (*http.Response, error)

func (f fixtureModelTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type fixtureModelCatalog func(context.Context) (Catalog, error)

func (f fixtureModelCatalog) ReadCatalog(ctx context.Context) (Catalog, error) { return f(ctx) }

func TestPlanBindsBuiltInModelsToCurrentRoleAndConsent(t *testing.T) {
	remote := ProviderRoute{Kind: OpenAIResponses, Model: "translator", Endpoint: "https://provider.invalid/v1"}
	local := ProviderRoute{Kind: OpenAIResponses, Model: "test-author", Endpoint: "http://127.0.0.1:43123"}
	consent := Disclosure{
		AllowedOrigins: []string{"https://provider.invalid"}, AllowedEndpoints: []string{"https://provider.invalid/v1/responses"},
	}
	for _, test := range []struct {
		name string
		edit func(*Preflight)
	}{
		{name: "matching exact consent", edit: func(p *Preflight) { p.Translator.Endpoint += "/responses" }},
		{name: "preflight declares local only", edit: func(p *Preflight) {
			p.Disclosure = Disclosure{LocalOnly: true}
			p.Translator.Endpoint = local.Endpoint
		}},
		{name: "origin consent without endpoint", edit: func(p *Preflight) { p.Disclosure.AllowedEndpoints = nil }},
		{name: "different model", edit: func(p *Preflight) { p.Translator.Model = "other" }},
		{name: "different transport", edit: func(p *Preflight) { p.Translator.Kind = LMStudioChat }},
		{name: "different author route", edit: func(p *Preflight) { p.TestAuthor.Endpoint = "http://127.0.0.1:43124" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			preflight := Preflight{Translator: remote, TestAuthor: local, Disclosure: consent}
			test.edit(&preflight)
			reads, calls := 0, 0
			model := func(route ProviderRoute, content string) *HTTPModel {
				client, err := NewHTTPModel(HTTPModelOptions{Kind: route.Kind, Route: route, Key: "fixture", Consent: consent})
				if err != nil {
					t.Fatal(err)
				}
				reply, err := json.Marshal(map[string]any{"status": "completed", "output": []any{map[string]any{
					"type": "message", "role": "assistant", "status": "completed",
					"content": []any{map[string]string{"type": "output_text", "text": content}},
				}}})
				if err != nil {
					t.Fatal(err)
				}
				client.client.Transport = fixtureModelTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					if r.URL.String() != client.endpoint {
						t.Errorf("unexpected bound endpoint: %s", r.URL)
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(reply)))}, nil
				})
				return client
			}
			deps := Dependencies{
				Translator: model(remote, `CREATE TABLE "tab" ("id" bigint NOT NULL);`),
				TestAuthor: model(local, `{"cases":[{"id":"probe","steps":[{"op":"insert","table":"tab","values":[{"column":"id","value":1}]}]}]}`),
				Source: fixtureModelCatalog(func(context.Context) (Catalog, error) {
					reads++
					return Catalog{Engine: "postgres", Provenance: "fixture", Description: "fixture schema",
						Tables: []Table{{Name: "tab", Columns: []string{"id"}}}}, nil
				}),
				Artifacts: &MemoryArtifacts{},
			}
			result, err := Plan(t.Context(), Request{RunID: "routecheck", SourceEngine: "postgres", TargetEngine: "postgres",
				Draft: true, Preflight: &preflight}, deps)
			if test.name == "matching exact consent" {
				if err != nil || result.Bundle.Report.Outcome != DraftOnly || reads != 1 || calls != 2 {
					t.Fatalf("matching consenting preflight did not produce a draft: %v (%d reads and %d calls)", err, reads, calls)
				}
				return
			}
			var blocked *RunError
			if !errors.As(err, &blocked) || blocked.Stage != StagePreflight || reads != 0 || calls != 0 {
				t.Fatalf("mismatched preflight progressed past routing: %v (%d reads and %d calls)", err, reads, calls)
			}
		})
	}
}

func TestHTTPModelResponsesLocalChatAndRoutePolicy(t *testing.T) {
	for _, kind := range []HTTPModelKind{OpenAIResponses, LMStudioChat} {
		t.Run(string(kind), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				if body["model"] != "fixture" || body["previous_response_id"] != nil || body["tools"] != nil {
					t.Error("model request contained history or tools")
				}
				if kind == OpenAIResponses {
					if r.URL.Path != "/v1/responses" || body["store"] != false || r.Header.Get("Authorization") != "Bearer fixture" ||
						!strings.Contains(body["input"].(string), "fixture schema only") {
						t.Error("wrong Responses request shape")
					}
					fmt.Fprint(w, `{"model":"fixture-2026-01-01","status":"completed","output":[{"type":"reasoning","summary":[{"text":"private traces"}]},{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"CREATE TABLE fixture (id INT);"}]}],"usage":{"input_tokens":12,"output_tokens":8,"output_tokens_details":{"reasoning_tokens":2}}}`)
				} else {
					if r.URL.Path != "/v1/chat/completions" || body["stream"] != false || len(body["messages"].([]any)) != 2 {
						t.Error("wrong LM Studio request shape")
					}
					fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"CREATE TABLE fixture (id INT);","reasoning_content":"private traces"}}],"usage":{"prompt_tokens":12,"completion_tokens":8}}`)
				}
			}))
			defer server.Close()
			model, err := NewHTTPModel(HTTPModelOptions{Kind: kind, Route: ProviderRoute{Endpoint: server.URL, Model: "fixture"}, Key: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			defer model.CloseIdleConnections()
			reply, err := model.Generate(t.Context(), modelRequestFixture())
			if err != nil || calls.Load() != 1 || reply.Content != "CREATE TABLE fixture (id INT);" ||
				kind == OpenAIResponses && reply.Call.ReportedModel != "fixture-2026-01-01" ||
				!reply.Call.Usage.Known || reply.Call.Usage.Output != 8 || strings.Contains(fmt.Sprintf("%+v", reply), "private traces") {
				t.Fatalf("unexpected response %+v, %v", reply, err)
			}
		})
	}
	remote := ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid/v1"}
	if _, err := NewHTTPModel(HTTPModelOptions{Kind: OpenAIResponses, Route: remote, Key: "fixture",
		Consent: Disclosure{AllowedOrigins: []string{"https://provider.invalid"}, AllowedEndpoints: []string{"https://provider.invalid/v1/chat/completions"}}}); err == nil {
		t.Fatal("origin approval or approval for another path authorized an endpoint")
	}
}

func TestHTTPModelOperationalFailuresAreTypedAndBounded(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		kind   ProviderFailure
	}{
		{"rate", 429, `{"error":{"code":"rate_limit_exceeded","message":"secret remote detail"}}`, ProviderRateLimited},
		{"billing", 429, `{"error":{"code":"insufficient_quota"}}`, ProviderBilling},
		{"authorization", 401, `{}`, ProviderCredential},
		{"unavailable", 503, `{}`, ProviderUnavailable},
		{"refusal", 200, `{"status":"completed","output":[{"type":"message","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":"private"}]}]}`, ProviderRefused},
		{"truncation", 200, `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}`, ProviderTruncated},
		{"malformed", 200, `{"status":`, ProviderInvalidReply},
		{"too large", 200, `{"status":"completed","extra":"` + strings.Repeat("A", maxModelEnvelope) + `"}`, ProviderTruncated},
		{"tool", 200, `{"status":"completed","output":[{"type":"function_call","name":"tool"}]}`, ProviderInvalidReply},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(test.status)
				_, _ = fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			m, err := NewHTTPModel(HTTPModelOptions{Kind: OpenAIResponses, Route: ProviderRoute{Model: "fixture", Endpoint: server.URL}, Key: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			defer m.CloseIdleConnections()
			reply, err := m.Generate(t.Context(), modelRequestFixture())
			var got *ProviderError
			if !errors.As(err, &got) || got.Kind != test.kind || calls.Load() != 1 || reply.Content != "" || strings.Contains(err.Error(), "secret") {
				t.Fatalf("unexpected reply %+v, %v (%d calls)", reply, err, calls.Load())
			}
		})
	}
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Add(1) }))
	defer target.Close()
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer first.Close()
	model, err := NewHTTPModel(HTTPModelOptions{Kind: LMStudioChat, Route: ProviderRoute{Model: "fixture", Endpoint: first.URL}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = model.Generate(t.Context(), modelRequestFixture())
	var got *ProviderError
	if !errors.As(err, &got) || got.Kind != ProviderPolicy || redirected.Load() != 0 {
		t.Fatal("model client followed a redirect")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = model.Generate(ctx, modelRequestFixture())
	if !errors.As(err, &got) || got.Kind != ProviderCancelled {
		t.Fatalf("cancellation was not typed: %v", err)
	}
	model.CloseIdleConnections()
}

func TestModelDescriptionDoesNotCarryNativeFreeText(t *testing.T) {
	c := syntheticRoutes("postgres", "private_schema_name", true)
	c.Tables[0].Objects[0].Definition = "raw native definition with sensitive setup detail"
	c.Settings = append(c.Settings, Setting{"opaque", "private server detail"})
	prompt, err := modelDescription(c)
	if err != nil || !strings.Contains(prompt, `"Seed":"41"`) || strings.Contains(prompt, "private") || strings.Contains(prompt, "sensitive") {
		t.Fatalf("unexpected model catalog %s, %v", prompt, err)
	}
}

func TestHTTPModelDeadlineTerminatesTheCurrentCall(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(200 * time.Millisecond):
			_, _ = fmt.Fprint(w, `{}`)
		}
	}))
	defer server.Close()
	client, err := NewHTTPModel(HTTPModelOptions{Kind: LMStudioChat, Route: ProviderRoute{Model: "fixture", Endpoint: server.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = client.Generate(ctx, modelRequestFixture())
	var typed *ProviderError
	if !errors.As(err, &typed) || typed.Kind != ProviderTimeout {
		t.Fatalf("deadline was not typed: %v", err)
	}
}

func TestAuthorCannotReceiveTargetProfile(t *testing.T) {
	client, err := NewHTTPModel(HTTPModelOptions{Kind: OpenAIResponses, Route: ProviderRoute{
		Model: "fixture", Endpoint: "http://127.0.0.1:43124"}, Key: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	client.client.Transport = fixtureModelTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("test author received the translator's profile")
		return nil, nil
	})
	req := modelRequestFixture()
	req.Role, req.TargetProfile.Namespace = TestAuthor, "private"
	_, err = client.Generate(t.Context(), req)
	var provider *ProviderError
	if !errors.As(err, &provider) || provider.Kind != ProviderPolicy {
		t.Fatal("cross-role request should fail before transmission")
	}
}

func TestStructuredProposalRepairFreezesOnlyReplacement(t *testing.T) {
	route := ProviderRoute{Kind: OpenAIResponses, Model: "fixture", Endpoint: "http://127.0.0.1:43124"}
	client, err := NewHTTPModel(HTTPModelOptions{Kind: route.Kind, Route: route, Key: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	client.client.Transport = fixtureModelTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		var request struct {
			Input, Instructions string
			Text                json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		var input struct {
			Repair     *TestFeedback `json:"proposal_feedback"`
			Correction *Correction   `json:"correction"`
		}
		if err := json.Unmarshal([]byte(request.Input), &input); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(request.Input, "discard_me") || input.Correction != nil {
			t.Fatal("proposal content or corrections leaked between calls")
		}
		if calls <= 2 && (!strings.Contains(request.Instructions, listFields) || strings.Contains(request.Instructions, mapFields) ||
			strings.Contains(request.Input, "target_profile")) {
			t.Fatal("test author protocol disagreed with the schema or included a target profile")
		}
		var payload string
		switch calls {
		case 1:
			if request.Text == nil || input.Repair != nil {
				t.Fatal("unexpected initial proposal protocol")
			}
			payload = `{"cases":[{"id":"discard_me","steps":[{"op":"insert","table":"tab","values":[{"column":"id","value":1}]}]}]}`
		case 2:
			if request.Text == nil || input.Repair == nil || input.Repair.Table != "tab" || input.Repair.Operation != Update ||
				input.Repair.Issue != "missing_direct_positive_write" {
				t.Fatalf("expected only the missing update, got %+v", input.Repair)
			}
			payload = `{"cases":[{"id":"fixed","steps":[{"op":"insert","table":"tab","values":[{"column":"id","value":1}]},{"op":"update","table":"tab","values":[{"column":"id","value":2}],"where":[{"column":"id","value":1}]}]}]}`
		case 3:
			if request.Text != nil || input.Repair != nil || strings.Contains(request.Input, "fixed") {
				t.Fatal("the DDL request included a proposal or its diagnostics")
			}
			payload = `CREATE TABLE "tab" ("id" bigint NOT NULL);`
		default:
			t.Fatal("unexpected additional call")
		}
		content, _ := json.Marshal(payload)
		reply := fmt.Sprintf(`{"status":"completed","model":"fixture","output":[{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":%s}]}]}`, content)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	source := Catalog{Engine: "postgres", Provenance: "fixture", Description: "fixture schema", Tables: []Table{{Name: "tab", Columns: []string{"id"}}}}
	request := Request{RunID: "repair", SourceEngine: "postgres", TargetEngine: "postgres", Draft: true, MaxTestRepairs: 1,
		Scope: Scope{Required: []Operation{Insert, Update}}, Preflight: &Preflight{Translator: route, TestAuthor: route}}
	// Passing through a Model decorator must not silently change the wire format.
	author := struct{ Model }{client}
	got, err := Plan(t.Context(), request, Dependencies{Source: scratchFixtureCatalog{source}, Translator: client, TestAuthor: author, Artifacts: &MemoryArtifacts{}})
	r := got.Bundle.Report
	if err != nil || r.Outcome != DraftOnly || r.TestCalls != 2 || r.DDLCalls != 1 || len(r.TestRepairs) != 1 ||
		len(got.Bundle.Tests) != 1 || got.Bundle.Tests[0].Case.ID != "fixed" || r.Counts.Proposed != 1 {
		t.Fatalf("bad repaired draft %v %+v", err, r)
	}
}

// TestHTTPModelAnthropicMessages pins the Messages request shape (x-api-key,
// pinned version, one system prompt and one user turn, no sampling, tools
// or thinking override) and the reply decoder, which skips thinking blocks.
func TestHTTPModelAnthropicMessages(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path != "/v1/messages" || r.Header.Get("x-api-key") != "fixture" || r.Header.Get("Authorization") != "" ||
			r.Header.Get("anthropic-version") != anthropicVersion {
			t.Error("wrong Messages route or headers")
		}
		messages, _ := body["messages"].([]any)
		first, _ := messages[0].(map[string]any)
		if body["model"] != "fixture" || body["max_tokens"] != float64(128) || len(messages) != 1 || first["role"] != "user" ||
			!strings.Contains(first["content"].(string), "fixture schema only") || !strings.Contains(body["system"].(string), "Return raw SQL") {
			t.Errorf("wrong Messages body %v", body)
		}
		for _, banned := range []string{"tools", "thinking", "temperature", "top_p", "top_k", "stream", "store"} {
			if body[banned] != nil {
				t.Errorf("Messages body carried %s", banned)
			}
		}
		if output, _ := body["output_config"].(map[string]any); output["effort"] != "high" || output["format"] != nil {
			t.Errorf("wrong output_config %v", body["output_config"])
		}
		fmt.Fprint(w, `{"type":"message","role":"assistant","model":"fixture-2026-01-01","stop_reason":"end_turn","content":[{"type":"thinking","thinking":"private traces","signature":"x"},{"type":"text","text":"CREATE TABLE fixture "},{"type":"text","text":"(id INT);"}],"usage":{"input_tokens":12,"output_tokens":8}}`)
	}))
	defer server.Close()
	model, err := NewHTTPModel(HTTPModelOptions{Kind: AnthropicMessages, Route: ProviderRoute{Endpoint: server.URL, Model: "fixture"}, Key: "fixture", Reasoning: "high"})
	if err != nil {
		t.Fatal(err)
	}
	defer model.CloseIdleConnections()
	reply, err := model.Generate(t.Context(), modelRequestFixture())
	if err != nil || calls.Load() != 1 || reply.Content != "CREATE TABLE fixture (id INT);" || reply.Call.ReportedModel != "fixture-2026-01-01" ||
		reply.Call.Finish != "stop" || !reply.Call.Usage.Known || reply.Call.Usage.Output != 8 || strings.Contains(fmt.Sprintf("%+v", reply), "private traces") {
		t.Fatalf("unexpected response %+v, %v", reply, err)
	}
	local := ProviderRoute{Endpoint: server.URL, Model: "fixture"}
	for name, opts := range map[string]HTTPModelOptions{
		"no key":        {Kind: AnthropicMessages, Route: local},
		"reasoning off": {Kind: AnthropicMessages, Route: local, Key: "fixture", Reasoning: "off"},
		"another path": {Kind: AnthropicMessages, Route: ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid/v1"}, Key: "fixture",
			Consent: Disclosure{AllowedOrigins: []string{"https://provider.invalid"}, AllowedEndpoints: []string{"https://provider.invalid/v1/responses"}}},
	} {
		if _, err := NewHTTPModel(opts); err == nil {
			t.Errorf("%s: Anthropic route was accepted", name)
		}
	}
	if _, err := NewHTTPModel(HTTPModelOptions{Kind: AnthropicMessages, Route: ProviderRoute{Model: "fixture", Endpoint: "https://provider.invalid"}, Key: "fixture",
		Consent: Disclosure{AllowedOrigins: []string{"https://provider.invalid"}, AllowedEndpoints: []string{"https://provider.invalid/v1/messages"}}}); err != nil {
		t.Fatalf("consented Messages endpoint was refused: %v", err)
	}
}

// TestHTTPModelAnthropicStrictSchemas checks that both strict reply schemas
// reach the Messages API in the subset it compiles, with the structure kept.
func TestHTTPModelAnthropicStrictSchemas(t *testing.T) {
	model, err := NewHTTPModel(HTTPModelOptions{Kind: AnthropicMessages, Route: ProviderRoute{Endpoint: "http://127.0.0.1:1", Model: "fixture"}, Key: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer model.CloseIdleConnections()
	author := modelRequestFixture()
	author.Role, author.Instructions = TestAuthor, "Write tests"+mapFields
	author.RequiredActions = []Operation{Insert, Update}
	hybrid := ModelRequest{Role: Translator, ProtocolVersion: modelProtocolVersion, MaxOutputTokens: 128, Instructions: "fill",
		TargetEngine: "postgres", Gaps: []FragmentGap{{ID: "g1"}, {ID: "g2"}}}
	for name, request := range map[string]ModelRequest{"author": author, "hybrid": hybrid} {
		raw, err := model.payload(request)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			OutputConfig struct {
				Effort string
				Format struct {
					Type   string
					Schema map[string]any
				}
			} `json:"output_config"`
		}
		if err := json.Unmarshal(raw, &body); err != nil || body.OutputConfig.Format.Type != "json_schema" || body.OutputConfig.Effort != "" {
			t.Fatalf("%s: wrong output_config %s", name, raw)
		}
		text := string(raw)
		for _, unsupported := range []string{"maxItems", "pattern", `"minItems":2`} {
			if strings.Contains(text, unsupported) {
				t.Errorf("%s: schema kept %s", name, unsupported)
			}
		}
		if !strings.Contains(text, `"additionalProperties":false`) || !strings.Contains(text, `"minItems":1`) {
			t.Errorf("%s: schema lost its structure: %s", name, text)
		}
	}
	if got := anthropicSchema(fragmentSchema([]FragmentGap{{ID: "a"}, {ID: "b"}, {ID: "c"}})); !strings.Contains(fmt.Sprint(got), "enum:[a b c]") {
		t.Fatalf("fragment ids were not kept: %v", got)
	}
	// Bounds inside anyOf branches and generic lists are dropped too, so a
	// future schema edit cannot leak a keyword the API will not compile.
	synthetic := map[string]any{"anyOf": []map[string]any{
		{"type": "string", "minLength": 1, "maxLength": 9, "pattern": "^a$"},
		{"type": "array", "items": map[string]any{"type": "number", "minimum": 0, "maximum": 9, "multipleOf": 2}, "minItems": 3, "maxItems": 4},
	}, "allOf": []any{map[string]any{"type": "integer", "exclusiveMinimum": 0, "exclusiveMaximum": 9}}}
	raw, err := json.Marshal(anthropicSchema(synthetic))
	if err != nil {
		t.Fatal(err)
	}
	for _, unsupported := range []string{"minLength", "maxLength", "pattern", "minimum", "maximum", "multipleOf", "exclusive", "maxItems", `"minItems":3`} {
		if strings.Contains(string(raw), unsupported) {
			t.Errorf("synthetic schema kept %s: %s", unsupported, raw)
		}
	}
	if !strings.Contains(string(raw), `"minItems":1`) || !strings.Contains(string(raw), `"type":"integer"`) {
		t.Errorf("synthetic schema lost its structure: %s", raw)
	}
}

// TestCallModelAcceptsAnthropicReplies runs Anthropic replies through
// callModel, the layer every workflow uses, so the decoder's finish labels
// stay inside the contract callModel enforces.
func TestCallModelAcceptsAnthropicReplies(t *testing.T) {
	for _, test := range []struct {
		stop    string
		content string
		finish  string
		failure ProviderFailure
	}{
		{"end_turn", "CREATE TABLE x (id INT);", "stop", ""},
		{"max_tokens", "CREATE TABLE", "length", ProviderTruncated},
		{"refusal", "secret", "", ProviderRefused},
	} {
		t.Run(test.stop, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprintf(w, `{"type":"message","role":"assistant","stop_reason":%q,"content":[{"type":"text","text":%q}],"usage":{"input_tokens":3,"output_tokens":4}}`, test.stop, test.content)
			}))
			defer server.Close()
			model, err := NewHTTPModel(HTTPModelOptions{Kind: AnthropicMessages, Route: ProviderRoute{Endpoint: server.URL, Model: "fixture"}, Key: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			defer model.CloseIdleConnections()
			report := &Report{}
			reply, err := callModel(t.Context(), report, model, modelRequestFixture())
			var got *ProviderError
			if test.failure == "" && (err != nil || reply.Content != test.content) ||
				test.failure != "" && (!errors.As(err, &got) || got.Kind != test.failure) {
				t.Fatalf("callModel returned %+v, %v", reply, err)
			}
			if len(report.ModelCalls) != 1 || report.ModelCalls[0].Finish != test.finish || report.ModelCalls[0].Failure != test.failure {
				t.Fatalf("recorded calls %+v", report.ModelCalls)
			}
		})
	}
}

// TestHTTPModelAnthropicFailuresAreTyped maps Messages errors and stop
// reasons onto the shared failure kinds without echoing provider text.
func TestHTTPModelAnthropicFailuresAreTyped(t *testing.T) {
	message := func(stop, content string) string {
		return `{"type":"message","role":"assistant","stop_reason":"` + stop + `","content":[` + content + `],"usage":{"input_tokens":1,"output_tokens":1}}`
	}
	for _, test := range []struct {
		name   string
		status int
		body   string
		kind   ProviderFailure
	}{
		{"rate", 429, `{"type":"error","error":{"type":"rate_limit_error","message":"secret remote detail"}}`, ProviderRateLimited},
		{"billing", 402, `{"type":"error","error":{"type":"billing_error"}}`, ProviderBilling},
		{"billing type", 400, `{"type":"error","error":{"type":"billing_error"}}`, ProviderBilling},
		{"overloaded", 529, `{"type":"error","error":{"type":"overloaded_error"}}`, ProviderUnavailable},
		{"authentication", 401, `{"type":"error","error":{"type":"authentication_error"}}`, ProviderCredential},
		{"permission", 403, `{"type":"error","error":{"type":"permission_error"}}`, ProviderCredential},
		{"invalid request", 400, `{"type":"error","error":{"type":"invalid_request_error"}}`, ProviderPolicy},
		{"refusal", 200, message("refusal", `{"type":"text","text":"secret"}`), ProviderRefused},
		{"max tokens", 200, message("max_tokens", `{"type":"text","text":"{\"cases\":"}`), ProviderTruncated},
		{"context window", 200, message("model_context_window_exceeded", ``), ProviderContextLength},
		{"tool use", 200, message("tool_use", `{"type":"tool_use","id":"t","name":"x","input":{}}`), ProviderInvalidReply},
		{"pause", 200, message("pause_turn", ``), ProviderInvalidReply},
		{"unknown block", 200, message("end_turn", `{"type":"text","text":"x"},{"type":"server_tool_use","id":"t"}`), ProviderInvalidReply},
		{"only thinking", 200, message("end_turn", `{"type":"thinking","thinking":""}`), ProviderInvalidReply},
		{"not a message", 200, `{"type":"error","error":{"type":"api_error"}}`, ProviderInvalidReply},
		{"usage over limit", 200, `{"type":"message","role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"x"}],"usage":{"input_tokens":1,"output_tokens":129}}`, ProviderTruncated},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			m, err := NewHTTPModel(HTTPModelOptions{Kind: AnthropicMessages, Route: ProviderRoute{Model: "fixture", Endpoint: server.URL}, Key: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			defer m.CloseIdleConnections()
			reply, err := m.Generate(t.Context(), modelRequestFixture())
			var got *ProviderError
			if !errors.As(err, &got) || got.Kind != test.kind || reply.Content != "" || strings.Contains(err.Error(), "secret") {
				t.Fatalf("unexpected reply %+v, %v", reply, err)
			}
		})
	}
}

func TestProviderStopCodes(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   ProviderFailure
	}{
		{400, `{"error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. secret"}}`, ProviderBilling},
		{404, `{"error":{"code":"model_not_found","message":"secret"}}`, "model_access"},
		{403, `{"error":{"code":"model_access_denied"}}`, "model_access"},
		{404, `{"error":{"type":"not_found_error","message":"model: secret"}}`, "model_access"},
		{400, `{"error":{"code":"context_length_exceeded"}}`, "context_length"},
		{422, `{"error":{"type":"context_window_exceeded"}}`, "context_length"},
		{400, `{"error":"Trying to keep the first 9100 tokens when context overflows. secret"}`, "context_length"},
		{400, `{"error":{"message":"This model's maximum context length is 1024 tokens. secret"}}`, "context_length"},
		{400, `{"error":{"message":"unsupported argument","type":"invalid_request_error"}}`, ProviderPolicy},
		{400, `{"error":{"message":"model_not_found is text supplied in the prompt"}}`, ProviderPolicy},
		{401, `{"error":{"code":"model_not_found"}}`, ProviderCredential},
		{404, `{"error":{"message":"route missing"}}`, ProviderUnavailable},
		{429, `{"error":{"code":"insufficient_quota"}}`, ProviderBilling},
		{429, `{"error":{"message":"context length"}}`, ProviderRateLimited},
		{400, `{"error":{"code":"model_not_found"}`, ProviderPolicy},
	} {
		err := statusFailure(tc.status, []byte(tc.body))
		var cause *ProviderError
		if !errors.As(err, &cause) || cause.Status != tc.status || cause.Kind != tc.want ||
			checkedProviderFailure(cause.Kind) != tc.want || strings.Contains(err.Error(), "secret") {
			t.Errorf("HTTP %d %s: got %v, want %s", tc.status, tc.body, err, tc.want)
			continue
		}
		for _, role := range []Role{TestAuthor, Translator} {
			var stop *RunError
			if !errors.As(providerRunError(t.Context(), role, err), &stop) || stop.Code != string(role)+"_"+string(tc.want) {
				t.Errorf("%s: wrong stop %v", role, stop)
			}
		}
	}
}
