package mcp

import (
	"context"
	_ "embed"
	"strings"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// AuthoringGuideURI is the resource that teaches a model to write a DAG
// Dexaflow accepts. The server itself never writes, compiles or deploys a
// DAG (ADR 0050 D5 and D6, ADR 0067 section 4): the guide hands those steps
// to the dexaflow CLI and the team's CI.
const AuthoringGuideURI = "dexaflow://authoring-guide"

//go:embed authoring_guide.md
var authoringGuide string

// maxDescriptionRunes caps the pipeline description a prompt repeats.
const maxDescriptionRunes = 2000

func (h *handlers) registerAuthoring(s *mcpsdk.Server) {
	s.AddResource(&mcpsdk.Resource{
		Name: "authoring-guide", URI: AuthoringGuideURI, MIMEType: "text/markdown",
		Description: "How to write a DAG Dexaflow accepts (dag.py and dexaflow.yaml), check it with the CLI, and deploy it outside this server.",
	}, h.readAuthoringGuide)
	s.AddPrompt(&mcpsdk.Prompt{
		Name:        "dag_authoring",
		Description: "Write a new Dexaflow DAG from a description, check it locally, and say how to deploy and monitor it.",
		Arguments: []*mcpsdk.PromptArgument{{
			Name:        "description",
			Description: "what the pipeline should do, its schedule and its sources; omit to be asked",
		}},
	}, h.dagAuthoringPrompt)
}

func (h *handlers) readAuthoringGuide(_ context.Context, req *mcpsdk.ReadResourceRequest) (*mcpsdk.ReadResourceResult, error) {
	return &mcpsdk.ReadResourceResult{Contents: []*mcpsdk.ResourceContents{{
		URI: req.Params.URI, MIMEType: "text/markdown", Text: authoringGuide,
	}}}, nil
}

func (h *handlers) dagAuthoringPrompt(_ context.Context, req *mcpsdk.GetPromptRequest) (*mcpsdk.GetPromptResult, error) {
	var desc string
	if req != nil && req.Params != nil {
		desc = strings.TrimSpace(truncRunes(stripControl(req.Params.Arguments["description"]), maxDescriptionRunes))
	}
	var b strings.Builder
	b.WriteString("Help me write a new Dexaflow DAG. Read the " + AuthoringGuideURI + " resource first and follow it.\n\n")
	if desc == "" {
		b.WriteString("Ask me what the pipeline should do, how often it runs and what it reads and writes before you write anything.\n\n")
	} else {
		b.WriteString("The pipeline:\n" + desc + "\n\n")
	}
	b.WriteString("Write dag.py and, when it needs dependencies or overrides, dexaflow.yaml, in one project directory named after the dag_id. " +
		"Use only constructs the guide says compile. Then give me the commands to check it (dexaflow validate --parse, dexaflow compile) " +
		"and run them if you have a shell in my workspace. This server does not deploy: the deploy is dexaflow deploy or my CI pipeline, " +
		"so show me that command and stop there. Once I say it is deployed, use list_dag_versions and get_dag to confirm it reached the control plane, " +
		"and list_runs and diagnose_run to follow its runs.")
	return userPrompt("Author a Dexaflow DAG", b.String()), nil
}
