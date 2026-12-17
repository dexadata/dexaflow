package cli

import (
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/version"
	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// ciHeader is the header the CLI sets to "true" on its requests to a control
// plane when it runs in a pipeline (#1772), so a server, or a platform in
// front of it, can tell an interactive deploy from an automated one.
const ciHeader = "X-Dexaflow-CI"

// ciEnvVars are the variables the usual CI systems set: CI (most of them),
// GITHUB_ACTIONS and GITLAB_CI.
var ciEnvVars = []string{"CI", "GITHUB_ACTIONS", "GITLAB_CI"}

// cliUserAgent is the User-Agent of every request the CLI sends to a
// control plane: dexaflow-cli/<version>.
func cliUserAgent() string {
	return "dexaflow-cli/" + version.Get().Version
}

// inCI reports whether one of ciEnvVars is set to anything but empty,
// "false" or "0".
func inCI() bool {
	for _, k := range ciEnvVars {
		switch strings.ToLower(strings.TrimSpace(os.Getenv(k))) {
		case "", "false", "0":
		default:
			return true
		}
	}
	return false
}

// setClientHeaders sets the headers that name the CLI on a request to a
// control plane: its User-Agent, and ciHeader when it runs in CI.
func setClientHeaders(h http.Header) {
	h.Set("User-Agent", cliUserAgent())
	if inCI() {
		h.Set(ciHeader, "true")
	}
}

// cliTransport sets the headers that name the CLI (setClientHeaders), and
// the Identity-Aware Proxy credential when one is set (setIAPHeader), on a
// copy of every request, then sends it with base. Every client the CLI
// builds goes through it (cliHTTPClient), so no request can leave without
// them.
type cliTransport struct {
	base http.RoundTripper
}

// RoundTrip sends a copy of req with the CLI's headers; req itself is left
// as it is, as http.RoundTripper requires.
func (t cliTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	setClientHeaders(r.Header)
	setIAPHeader(r)
	return t.base.RoundTrip(r)
}

// cliBaseTransport is a copy of http.DefaultTransport that only the CLI
// uses. Anything in the process may call CloseIdleConnections on the shared
// default transport (httptest.Server.Close does), and a request that has just
// picked one of those idle connections then fails with "transport connection
// broken: http: CloseIdleConnections called". A transport of its own keeps
// CLI requests out of that.
var cliBaseTransport = cloneDefaultTransport()

// cloneDefaultTransport copies http.DefaultTransport, or falls back to the
// shared one if something in the process replaced it with another type.
func cloneDefaultTransport() http.RoundTripper {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		return t.Clone()
	}
	return http.DefaultTransport
}

// cliHTTPClient is the HTTP client of every request the CLI sends to a
// control plane, with the given timeout (0 for none): cliBaseTransport
// behind cliTransport.
func cliHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: cliTransport{base: cliBaseTransport}}
}

// cliAPIClient is apiclient.New on cliHTTPClient, with no timeout unless
// opts give another cliHTTPClient.
func cliAPIClient(baseURL, token string, opts ...apiclient.ClientOption) (*apiclient.ClientWithResponses, error) {
	all := append([]apiclient.ClientOption{apiclient.WithHTTPClient(cliHTTPClient(0))}, opts...)
	return apiclient.New(baseURL, token, all...)
}

// cliBareAPIClient is apiclient.NewClient, with no bearer token, on
// cliHTTPClient with the given timeout.
func cliBareAPIClient(serverURL string, timeout time.Duration) (*apiclient.Client, error) {
	return apiclient.NewClient(serverURL, apiclient.WithHTTPClient(cliHTTPClient(timeout)))
}

// iapTokenVars hold a Google-signed OIDC ID token for a control plane behind
// Identity-Aware Proxy (ADR 0120), such as the output of
// `gcloud auth print-identity-token --audiences=OAUTH_CLIENT_ID`. The CLI
// sends it as Proxy-Authorization, which IAP consumes, so the Authorization
// header still carries the Dexaflow token to the server.
var iapTokenVars = []string{"DEXAFLOW_IAP_TOKEN", "LEOFLOW_IAP_TOKEN"}

// iapToken returns the first non-empty iapTokenVars value.
func iapToken() string {
	for _, k := range iapTokenVars {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

// setIAPHeader adds Proxy-Authorization for Identity-Aware Proxy to r when an
// IAP token is set, r goes over https, and r is not a redirect to another host
// than the request that started it. Over plain http, which IAP never serves,
// the Google credential would travel in the clear to whatever answers, and a
// redirect elsewhere would hand it to a host it was not meant for.
func setIAPHeader(r *http.Request) {
	if r.URL == nil || r.URL.Scheme != "https" || r.Header.Get("Proxy-Authorization") != "" {
		return
	}
	origin := r
	for origin.Response != nil && origin.Response.Request != nil {
		origin = origin.Response.Request
	}
	if origin.URL == nil || !strings.EqualFold(origin.URL.Host, r.URL.Host) {
		return
	}
	if tok := iapToken(); tok != "" {
		r.Header.Set("Proxy-Authorization", "Bearer "+tok)
	}
}
