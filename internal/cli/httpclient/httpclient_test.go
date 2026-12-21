package httpclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// ciVariables are the variables whose presence says the CLI runs in a
// pipeline (#1772).
var ciVariables = []string{"CI", "GITHUB_ACTIONS", "GITLAB_CI"}

// clearCI unsets every CI variable for the test, as on a laptop.
func clearCI(t *testing.T) {
	t.Helper()
	for _, k := range ciVariables {
		t.Setenv(k, "")
	}
}

// TestInCI: a CI variable counts when set to anything but empty, false or 0.
func TestInCI(t *testing.T) {
	cases := map[string]bool{"": false, "false": false, "0": false, "FALSE": false, "true": true, "1": true, "yes": true}
	for v, want := range cases {
		clearCI(t)
		t.Setenv("GITLAB_CI", v)
		if got := InCI(); got != want {
			t.Errorf("GITLAB_CI=%q: InCI() = %v, want %v", v, got, want)
		}
	}
}

// TestCLITransportSetsTheHeaders: the transport sets the headers on a copy
// of each request, leaving the caller's untouched.
func TestCLITransportSetsTheHeaders(t *testing.T) {
	clearCI(t)
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r.Header.Clone() }))
	defer srv.Close()
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
	resp, err := NewHTTP(5 * time.Second).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got.Get("User-Agent") != UserAgent() || got.Get(CIHeader) != "" {
		t.Errorf("headers = %v, want the CLI's User-Agent and no CI header outside CI", got)
	}
	if req.Header.Get("User-Agent") != "" {
		t.Errorf("the transport changed the caller's request: %v", req.Header)
	}
}

func TestCLITransportSendsIAPTokenOnlyOverHTTPS(t *testing.T) {
	var got []string
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		got = append(got, r.Header.Get("Proxy-Authorization"))
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
	})
	tr := transport{base: base}
	send := func(url string) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if req.Header.Get("Proxy-Authorization") != "" {
			t.Fatal("RoundTrip modified the caller's request")
		}
	}

	t.Setenv("DEXAFLOW_IAP_TOKEN", "")
	t.Setenv("LEOFLOW_IAP_TOKEN", "")
	send("https://flow.example.com/api/v2/version")
	t.Setenv("LEOFLOW_IAP_TOKEN", "legacy-id-token")
	send("https://flow.example.com/api/v2/version")
	t.Setenv("DEXAFLOW_IAP_TOKEN", "google-id-token")
	send("https://flow.example.com/api/v2/version")
	send("http://flow.example.com/api/v2/version")

	want := []string{"", "Bearer legacy-id-token", "Bearer google-id-token", ""}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("request %d Proxy-Authorization = %q, want %q", i, got[i], want[i])
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The Google ID token must not follow a redirect to another host, which Go's
// client does not strip because the transport adds the header on every hop.
func TestCLIIAPTokenDoesNotFollowACrossHostRedirect(t *testing.T) {
	t.Setenv("DEXAFLOW_IAP_TOKEN", "google-id-token")
	got := map[string]string{}
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		got[r.URL.Host+r.URL.Path] = r.Header.Get("Proxy-Authorization")
		switch r.URL.Host + r.URL.Path {
		case "flow.example.com/start":
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"https://flow.example.com/next"}}, Body: http.NoBody, Request: r}, nil
		case "flow.example.com/next":
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"https://evil.example/steal"}}, Body: http.NoBody, Request: r}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
	})
	client := &http.Client{Transport: transport{base: base}}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://flow.example.com/start", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got["flow.example.com/start"] == "" || got["flow.example.com/next"] == "" {
		t.Errorf("same-host hops lost the IAP token: %v", got)
	}
	if v := got["evil.example/steal"]; v != "" {
		t.Errorf("cross-host redirect received Proxy-Authorization %q", v)
	}
}
