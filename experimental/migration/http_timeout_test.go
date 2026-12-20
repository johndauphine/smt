package migration

import (
	"errors"
	"testing"
	"time"
)

// TestLocalModelTimeoutBound pins that a local model may wait up to 30
// minutes while a cloud endpoint stays within three.
func TestLocalModelTimeoutBound(t *testing.T) {
	local := HTTPModelOptions{Kind: LMStudioChat,
		Route: ProviderRoute{Model: "gemma", Endpoint: "http://127.0.0.1:1234/v1", Kind: LMStudioChat}}
	cloud := HTTPModelOptions{Kind: AnthropicMessages, Key: "key",
		Route:   ProviderRoute{Model: "claude", Endpoint: "https://api.anthropic.com", Kind: AnthropicMessages},
		Consent: Disclosure{AllowedEndpoints: []string{"https://api.anthropic.com/v1/messages"}}}
	cases := []struct {
		name   string
		opts   HTTPModelOptions
		wait   time.Duration
		policy bool
	}{
		{"local 20 minutes", local, 20 * time.Minute, false},
		{"local exactly 30 minutes", local, 30 * time.Minute, false},
		{"local 31 minutes", local, 31 * time.Minute, true},
		{"IPv6 loopback 20 minutes", withEndpoint(local, "http://[::1]:1234/v1"), 20 * time.Minute, false},
		{"hostname has no loopback exemption", withEndpoint(local, "http://localhost:1234/v1"), 20 * time.Minute, true},
		{"cloud 3 minutes", cloud, 3 * time.Minute, false},
		{"cloud 4 minutes", cloud, 4 * time.Minute, true},
	}
	for _, tc := range cases {
		tc.opts.Timeout = tc.wait
		_, err := NewHTTPModel(tc.opts)
		var pe *ProviderError
		refused := errors.As(err, &pe) && pe.Kind == ProviderPolicy
		if refused != tc.policy {
			t.Errorf("%s: refused = %t, want %t (err %v)", tc.name, refused, tc.policy, err)
		}
	}
}

// withEndpoint returns opts with its route pointed at endpoint.
func withEndpoint(opts HTTPModelOptions, endpoint string) HTTPModelOptions {
	opts.Route.Endpoint = endpoint
	return opts
}
