package alerts

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRenderSubstitutesRunContext(t *testing.T) {
	ev := Event{DagID: "sales", RunID: "run-1", LogicalDate: "2026-07-17", FailedTasks: []string{"extract", "load"}}
	got := Render("{{dag}} {{run_id}} @ {{logical_date}} failed: {{tasks}}", ev)
	want := "sales run-1 @ 2026-07-17 failed: extract, load"
	if got != want {
		t.Fatalf("Render = %q, want %q", got, want)
	}
}

// An empty template yields a sensible default summary rather than a blank message.
func TestRenderEmptyTemplateDefaults(t *testing.T) {
	ev := Event{DagID: "sales", RunID: "run-1", FailedTasks: []string{"load"}}
	got := Render("", ev)
	if got == "" {
		t.Fatal("empty template must produce a default summary")
	}
	if !contains(got, "sales") || !contains(got, "run-1") {
		t.Fatalf("default summary %q missing dag/run", got)
	}
}

func TestSendSlackPostsText(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := NewNotifier(&http.Client{Timeout: 2 * time.Second})
	if err := n.Send(context.Background(), "slack", srv.URL, nil, "boom", Event{DagID: "d", RunID: "r"}); err != nil {
		t.Fatalf("Send slack: %v", err)
	}
	if body["text"] != "boom" {
		t.Fatalf("slack payload = %v, want text=boom", body)
	}
}

func TestSendWebhookPostsStructuredPayload(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	n := NewNotifier(&http.Client{Timeout: 2 * time.Second})
	ev := Event{DagID: "sales", RunID: "run-1", FailedTasks: []string{"load"}}
	if err := n.Send(context.Background(), "webhook", srv.URL, nil, "sales failed", ev); err != nil {
		t.Fatalf("Send webhook: %v", err)
	}
	if body["dag_id"] != "sales" || body["run_id"] != "run-1" || body["message"] != "sales failed" {
		t.Fatalf("webhook payload = %v, want dag_id/run_id/message set", body)
	}
}

func TestSendAppliesAuthHeader(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := NewNotifier(&http.Client{Timeout: 2 * time.Second})
	headers := map[string]string{"Authorization": "GenieKey abc123"}
	if err := n.Send(context.Background(), "webhook", srv.URL, headers, "ping", Event{}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if gotAuth != "GenieKey abc123" {
		t.Fatalf("Authorization header = %q, want it applied", gotAuth)
	}
}

func TestSendNon2xxIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	n := NewNotifier(&http.Client{Timeout: 2 * time.Second})
	if err := n.Send(context.Background(), "slack", srv.URL, nil, "x", Event{}); err == nil {
		t.Fatal("expected error on non-2xx response")
	}
}

func TestSendUnknownChannelIsError(t *testing.T) {
	n := NewNotifier(&http.Client{Timeout: 2 * time.Second})
	if err := n.Send(context.Background(), "carrier-pigeon", "http://x", nil, "m", Event{}); err == nil {
		t.Fatal("expected error on unknown channel type")
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// Placeholders and value() are two halves of one vocabulary. If a name is added
// to the list without a case in value(), Render substitutes an empty string and
// the alert silently loses a field; if it is added to value() without the list,
// template validation rejects a placeholder that actually works. This ties them.
func TestEveryPlaceholderIsSubstituted(t *testing.T) {
	ev := Event{
		DagID:       "etl",
		RunID:       "manual__2026-07-30T12:00:00+00:00",
		LogicalDate: "2026-07-30T00:00:00Z",
		FailedTasks: []string{"extract", "load"},
	}
	for _, name := range Placeholders {
		tmpl := "{{" + name + "}}"
		got := Render(tmpl, ev)
		if got == tmpl {
			t.Errorf("%s was left literal — declared in Placeholders with no case in value()", tmpl)
		}
		if got == "" {
			t.Errorf("%s rendered empty on a fully-populated event", tmpl)
		}
	}
}

// A populated event must never render the absent marker.
func TestAbsentMarkerOnlyForMissingValues(t *testing.T) {
	full := Event{DagID: "etl", RunID: "r1", LogicalDate: "2026-07-30T00:00:00Z", FailedTasks: []string{"x"}}
	if got := Render("{{dag}} {{run_id}} {{logical_date}} {{task}} {{tasks}}", full); strings.Contains(got, "(none)") {
		t.Errorf("a fully-populated event rendered the absent marker: %q", got)
	}
	empty := Event{}
	got := Render("{{dag}}|{{run_id}}|{{logical_date}}|{{task}}|{{tasks}}", empty)
	if got != "(none)|(none)|(none)|(none)|(none)" {
		t.Errorf("empty event rendered %q, want the marker for every field", got)
	}
}

// postCapture serves one alert request and returns its decoded JSON body.
func postCapture(t *testing.T, channelType, message string) map[string]any {
	t.Helper()
	var body map[string]any
	var contentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentType = r.Header.Get("Content-Type")
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("%s payload is not JSON: %v (%s)", channelType, err, raw)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := NewNotifier(&http.Client{Timeout: 2 * time.Second})
	ev := Event{DagID: "sales", RunID: "run-1", FailedTasks: []string{"load"}}
	if err := n.Send(context.Background(), channelType, srv.URL, nil, message, ev); err != nil {
		t.Fatalf("Send %s: %v", channelType, err)
	}
	if !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("%s Content-Type = %q, want application/json", channelType, contentType)
	}
	return body
}

// A Google Chat incoming webhook takes a message whose text is the "text" field.
func TestSendGoogleChatPostsText(t *testing.T) {
	body := postCapture(t, "google_chat", "sales failed")
	if body["text"] != "sales failed" {
		t.Fatalf("google_chat payload = %v, want text=sales failed", body)
	}
}

// A Discord webhook takes the message in "content"; "text" is ignored there and
// a body without content is refused with a 400.
func TestSendDiscordPostsContent(t *testing.T) {
	body := postCapture(t, "discord", "sales failed")
	if body["content"] != "sales failed" {
		t.Fatalf("discord payload = %v, want content=sales failed", body)
	}
}

// A Microsoft Teams Workflows webhook takes a message activity carrying an
// Adaptive Card; the connector-era {"text": ...} shape no longer posts.
func TestSendTeamsPostsAdaptiveCard(t *testing.T) {
	body := postCapture(t, "teams", "sales failed")
	if body["type"] != "message" {
		t.Fatalf("teams payload type = %v, want message", body["type"])
	}
	atts, ok := body["attachments"].([]any)
	if !ok || len(atts) != 1 {
		t.Fatalf("teams payload attachments = %v, want exactly one", body["attachments"])
	}
	att, _ := atts[0].(map[string]any)
	if att["contentType"] != "application/vnd.microsoft.card.adaptive" {
		t.Fatalf("teams attachment contentType = %v", att["contentType"])
	}
	card, _ := att["content"].(map[string]any)
	if card["type"] != "AdaptiveCard" || card["version"] == "" || card["version"] == nil {
		t.Fatalf("teams card = %v, want an AdaptiveCard with a version", card)
	}
	blocks, _ := card["body"].([]any)
	if len(blocks) != 1 {
		t.Fatalf("teams card body = %v, want one TextBlock", card["body"])
	}
	block, _ := blocks[0].(map[string]any)
	if block["type"] != "TextBlock" || block["text"] != "sales failed" || block["wrap"] != true {
		t.Fatalf("teams TextBlock = %v, want the message, wrapped", block)
	}
}

// The schemas' enum of alert types and the channels Send speaks are one list:
// a type the schema accepts but Send refuses would compile, deploy and then
// fail every alert at run time.
func TestSchemaAlertTypesAreAllSendable(t *testing.T) {
	for _, path := range []string{"../domain/schemas/dag-schema.json", "../domain/schemas/leoflow-yaml-schema.json"} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var schema struct {
			Properties struct {
				Alerts struct {
					Properties struct {
						OnFailure struct {
							Items struct {
								Properties struct {
									Type struct {
										Enum []string `json:"enum"`
									} `json:"type"`
								} `json:"properties"`
							} `json:"items"`
						} `json:"on_failure"`
					} `json:"properties"`
				} `json:"alerts"`
			} `json:"properties"`
		}
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		enum := schema.Properties.Alerts.Properties.OnFailure.Items.Properties.Type.Enum
		if len(enum) == 0 {
			t.Fatalf("%s: no alert type enum found", path)
		}
		for _, typ := range enum {
			if _, err := payload(typ, "m", Event{}); err != nil {
				t.Errorf("%s accepts alert type %q that Send refuses: %v", path, typ, err)
			}
		}
	}
}
