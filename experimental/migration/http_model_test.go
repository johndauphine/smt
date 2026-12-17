package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func modelRequestFixture() ModelRequest {
	return ModelRequest{Role: Translator, ProtocolVersion: BundleVersion, MaxOutputTokens: 128,
		Instructions: "Return raw SQL", SourceDescription: "fixture schema only", TargetEngine: "postgres"}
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
					fmt.Fprint(w, `{"status":"completed","output":[{"type":"reasoning","summary":[{"text":"private traces"}]},{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"CREATE TABLE fixture (id INT);"}]}],"usage":{"input_tokens":12,"output_tokens":8,"output_tokens_details":{"reasoning_tokens":2}}}`)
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
