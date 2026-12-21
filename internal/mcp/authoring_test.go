package mcp

import (
	"context"
	"strings"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// TestAuthoringGuideResource: the guide is served as markdown, states that
// this server does not deploy, and names the CLI path that does.
func TestAuthoringGuideResource(t *testing.T) {
	h := &handlers{}
	res, err := h.readAuthoringGuide(context.Background(), &mcpsdk.ReadResourceRequest{
		Params: &mcpsdk.ReadResourceParams{URI: AuthoringGuideURI},
	})
	if err != nil {
		t.Fatalf("readAuthoringGuide: %v", err)
	}
	if len(res.Contents) != 1 || res.Contents[0].MIMEType != "text/markdown" {
		t.Fatalf("contents = %+v, want one text/markdown entry", res.Contents)
	}
	text := res.Contents[0].Text
	for _, want := range []string{"does not write DAG files", "dexaflow validate", "dexaflow deploy", "list_dag_versions"} {
		if !strings.Contains(text, want) {
			t.Errorf("guide lacks %q", want)
		}
	}
}

// TestDagAuthoringPrompt: the prompt points the model at the guide, carries
// the user's description sanitized and capped, and keeps the deploy outside
// this server.
func TestDagAuthoringPrompt(t *testing.T) {
	h := &handlers{}
	long := "load sales\x1b from GCS " + strings.Repeat("x", 5000)
	res, err := h.dagAuthoringPrompt(context.Background(), &mcpsdk.GetPromptRequest{
		Params: &mcpsdk.GetPromptParams{Name: "dag_authoring", Arguments: map[string]string{"description": long}},
	})
	if err != nil {
		t.Fatalf("dagAuthoringPrompt: %v", err)
	}
	text := res.Messages[0].Content.(*mcpsdk.TextContent).Text
	if !strings.Contains(text, AuthoringGuideURI) {
		t.Errorf("prompt does not point at the guide: %q", text)
	}
	if !strings.Contains(text, "load sales from GCS") || strings.Contains(text, "\x1b") {
		t.Errorf("description must arrive sanitized: %q", text)
	}
	if len([]rune(text)) > 4000 {
		t.Errorf("prompt is %d runes, want the description capped", len([]rune(text)))
	}
	if !strings.Contains(text, "dexaflow deploy") || !strings.Contains(text, "does not deploy") {
		t.Errorf("prompt must keep the deploy outside the server: %q", text)
	}

	empty, err := h.dagAuthoringPrompt(context.Background(), &mcpsdk.GetPromptRequest{Params: &mcpsdk.GetPromptParams{Name: "dag_authoring"}})
	if err != nil {
		t.Fatalf("dagAuthoringPrompt without description: %v", err)
	}
	if !strings.Contains(empty.Messages[0].Content.(*mcpsdk.TextContent).Text, "Ask me what the pipeline") {
		t.Error("without a description the prompt must ask for one")
	}
}
