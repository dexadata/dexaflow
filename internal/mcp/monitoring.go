package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// The monitoring reads answer "how is it doing" where diagnose_run answers
// "why did it fail": the runs of a DAG, one DAG's status, and its versions.
// They are reads like the rest, through the caller's client.

const (
	defaultRunLim     = 25
	maxRunLim         = 100
	defaultVersionLim = 25
	maxVersionLim     = 200
	// maxNoteRunes caps free text a trigger or an author wrote (a run note,
	// a DAG description) before it reaches the agent.
	maxNoteRunes = 500
)

// runStates are the run states list_runs filters on, as /api/v2 knows them.
var runStates = []string{"queued", "running", "success", "failed"}

func (h *handlers) registerMonitoring(s *mcpsdk.Server) {
	addTool(h, s, &mcpsdk.Tool{
		Name: "list_runs",
		Description: "List a DAG's runs, newest logical date first, with state, run type, timing, duration and the DAG version each ran. " +
			"Filter by state (queued, running, success, failed). Use it to find the latest run, recent failures, or what is still running; " +
			"then call diagnose_run on a failed one.",
	}, h.listRuns)
	addTool(h, s, &mcpsdk.Tool{
		Name: "get_dag",
		Description: "Show one DAG's status in one call: paused or active, import errors, schedule and next run, owners and tags, " +
			"its latest run and the version new runs use.",
	}, h.getDag)
	addTool(h, s, &mcpsdk.Tool{
		Name: "list_dag_versions",
		Description: "List a DAG's registered versions, newest first: who registered each and when, its image, and which one is current. " +
			"Use it to tell whether a deploy reached the control plane or a rollback happened.",
	}, h.listDagVersions)
}

// truncRunes caps s at n runes on a rune boundary.
func truncRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + " …[truncated]"
}

// cleanText sanitizes and caps author or trigger free text.
func cleanText(s string) string { return truncRunes(stripControl(s), maxNoteRunes) }

type listRunsInput struct {
	DagID string `json:"dag_id" jsonschema:"the DAG id"`
	State string `json:"state,omitempty" jsonschema:"only runs in this state: queued, running, success or failed"`
	Limit int    `json:"limit,omitempty" jsonschema:"maximum number of runs to return (default 25, max 100)"`
}

type runSummary struct {
	RunID           string     `json:"run_id"`
	State           string     `json:"state"`
	RunType         string     `json:"run_type,omitempty"`
	LogicalDate     *time.Time `json:"logical_date,omitempty"`
	StartDate       *time.Time `json:"start_date,omitempty"`
	EndDate         *time.Time `json:"end_date,omitempty"`
	DurationSeconds float64    `json:"duration_seconds,omitempty"`
	VersionNumber   int        `json:"version_number,omitempty"`
	Note            string     `json:"note,omitempty"`
	WebURL          string     `json:"web_url,omitempty"`
}

type listRunsOutput struct {
	DagID        string       `json:"dag_id"`
	Runs         []runSummary `json:"runs"`
	TotalEntries int          `json:"total_entries"`
}

// listRuns returns one page of a DAG's runs in the control plane's order,
// newest logical date first.
func (h *handlers) listRuns(ctx context.Context, req *mcpsdk.CallToolRequest, in listRunsInput) (*mcpsdk.CallToolResult, listRunsOutput, error) {
	if in.DagID == "" {
		return nil, listRunsOutput{}, errors.New("dag_id is required")
	}
	if in.State != "" && !slices.Contains(runStates, in.State) {
		return nil, listRunsOutput{}, fmt.Errorf("unknown state %q (want one of %v)", in.State, runStates)
	}
	limit := clampLimit(in.Limit, defaultRunLim, maxRunLim)
	api, err := apiFor(h, req)
	if err != nil {
		return nil, listRunsOutput{}, err
	}
	runs, total, versions, err := fetchRuns(ctx, api, in.DagID, in.State, limit)
	if err != nil {
		return nil, listRunsOutput{}, err
	}
	out := listRunsOutput{DagID: in.DagID, Runs: make([]runSummary, 0, len(runs)), TotalEntries: total}
	for i, r := range runs {
		out.Runs = append(out.Runs, h.runSummaryOf(in.DagID, r, versions[i]))
	}
	return nil, out, nil
}

func clampLimit(n, def, maxN int) int {
	if n <= 0 {
		return def
	}
	return min(n, maxN)
}

// fetchRuns reads one page of runs and, per run, the version it ran: the
// generated model has no field for a run's dag_versions, so they are read
// from the same body.
func fetchRuns(ctx context.Context, api *apiclient.ClientWithResponses, dagID, state string, limit int) (runs []apiclient.DAGRun, total int, versions []int, err error) {
	params := &apiclient.ListDagRunsParams{Limit: &limit}
	if state != "" {
		params.State = &[]apiclient.ListDagRunsParamsState{apiclient.ListDagRunsParamsState(state)}
	}
	resp, err := api.ListDagRunsWithResponse(ctx, dagID, params)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("listing runs of %s: %w", dagID, err)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, 0, nil, fmt.Errorf("control plane returned %d listing runs of %s", resp.StatusCode(), dagID)
	}
	runs = deref(resp.JSON200.DagRuns)
	var raw struct {
		DagRuns []json.RawMessage `json:"dag_runs"`
	}
	versions = make([]int, len(runs))
	// Best-effort: on a parse failure every version stays 0.
	if json.Unmarshal(resp.Body, &raw) == nil {
		for i := range runs {
			if i < len(raw.DagRuns) {
				versions[i] = runVersion(raw.DagRuns[i])
			}
		}
	}
	return runs, deref(resp.JSON200.TotalEntries), versions, nil
}

func (h *handlers) runSummaryOf(dagID string, r apiclient.DAGRun, version int) runSummary {
	s := runSummary{
		RunID:         deref(r.DagRunId),
		State:         stateString(r.State),
		RunType:       runTypeString(r.RunType),
		LogicalDate:   r.LogicalDate,
		StartDate:     r.StartDate,
		EndDate:       r.EndDate,
		VersionNumber: version,
		Note:          cleanText(deref(r.Note)),
	}
	if r.StartDate != nil && r.EndDate != nil && r.EndDate.After(*r.StartDate) {
		s.DurationSeconds = r.EndDate.Sub(*r.StartDate).Seconds()
	}
	s.WebURL = h.links.run(dagID, s.RunID)
	return s
}

type getDagInput struct {
	DagID string `json:"dag_id" jsonschema:"the DAG id"`
}

type versionSummary struct {
	VersionNumber int        `json:"version_number"`
	Label         string     `json:"label,omitempty"`
	IsCurrent     bool       `json:"is_current"`
	CreatedAt     *time.Time `json:"created_at,omitempty"`
	CreatedBy     string     `json:"created_by,omitempty"`
	Image         string     `json:"image,omitempty"`
	SpecHash      string     `json:"spec_hash,omitempty"`
}

type getDagOutput struct {
	DagID               string          `json:"dag_id"`
	DisplayName         string          `json:"display_name,omitempty"`
	Description         string          `json:"description,omitempty"`
	IsPaused            bool            `json:"is_paused"`
	IsActive            bool            `json:"is_active"`
	HasImportErrors     bool            `json:"has_import_errors"`
	Schedule            string          `json:"schedule,omitempty"`
	ScheduleDescription string          `json:"schedule_description,omitempty"`
	NextRunAfter        *time.Time      `json:"next_run_after,omitempty"`
	Owners              []string        `json:"owners,omitempty"`
	Tags                []string        `json:"tags,omitempty"`
	MaxActiveRuns       int             `json:"max_active_runs,omitempty"`
	MaxActiveTasks      int             `json:"max_active_tasks,omitempty"`
	LastParsedTime      *time.Time      `json:"last_parsed_time,omitempty"`
	LatestRun           *runSummary     `json:"latest_run,omitempty"`
	TotalRuns           int             `json:"total_runs"`
	CurrentVersion      *versionSummary `json:"current_version,omitempty"`
	WebURL              string          `json:"web_url,omitempty"`
}

// getDag composes the DAG, its latest run and its current version: three
// reads the agent would otherwise chain.
func (h *handlers) getDag(ctx context.Context, req *mcpsdk.CallToolRequest, in getDagInput) (*mcpsdk.CallToolResult, getDagOutput, error) {
	if in.DagID == "" {
		return nil, getDagOutput{}, errors.New("dag_id is required")
	}
	api, err := apiFor(h, req)
	if err != nil {
		return nil, getDagOutput{}, err
	}
	resp, err := api.GetDagWithResponse(ctx, in.DagID)
	if err != nil {
		return nil, getDagOutput{}, fmt.Errorf("fetching dag: %w", err)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, getDagOutput{}, fmt.Errorf("control plane returned %d for dag %s", resp.StatusCode(), in.DagID)
	}
	out := h.dagStatusOf(in.DagID, *resp.JSON200)

	runs, total, versions, err := fetchRuns(ctx, api, in.DagID, "", 1)
	if err != nil {
		return nil, getDagOutput{}, err
	}
	out.TotalRuns = total
	if len(runs) > 0 {
		latest := h.runSummaryOf(in.DagID, runs[0], versions[0])
		out.LatestRun = &latest
	}
	all, err := fetchVersions(ctx, api, in.DagID)
	if err != nil {
		return nil, getDagOutput{}, err
	}
	for i := range all {
		if all[i].IsCurrent {
			out.CurrentVersion = &all[i]
		}
	}
	return nil, out, nil
}

func (h *handlers) dagStatusOf(dagID string, d apiclient.DAG) getDagOutput {
	out := getDagOutput{
		DagID:               dagID,
		DisplayName:         cleanText(deref(d.DagDisplayName)),
		Description:         cleanText(deref(d.Description)),
		IsPaused:            deref(d.IsPaused),
		IsActive:            deref(d.IsActive),
		HasImportErrors:     deref(d.HasImportErrors),
		Schedule:            stripControl(deref(d.TimetableSummary)),
		ScheduleDescription: stripControl(deref(d.TimetableDescription)),
		NextRunAfter:        d.NextDagrunRunAfter,
		Tags:                dagTags(d),
		MaxActiveRuns:       deref(d.MaxActiveRuns),
		MaxActiveTasks:      deref(d.MaxActiveTasks),
		LastParsedTime:      d.LastParsedTime,
		WebURL:              h.links.dag(dagID),
	}
	for _, o := range deref(d.Owners) {
		out.Owners = append(out.Owners, cleanText(o))
	}
	return out
}

// dagTags returns a DAG's tag names, sanitized.
func dagTags(d apiclient.DAG) []string {
	var tags []string
	for _, t := range deref(d.Tags) {
		if n := cleanText(deref(t.Name)); n != "" {
			tags = append(tags, n)
		}
	}
	return tags
}

type listDagVersionsInput struct {
	DagID string `json:"dag_id" jsonschema:"the DAG id"`
	Limit int    `json:"limit,omitempty" jsonschema:"maximum number of versions to return, newest first (default 25, max 200)"`
}

type listDagVersionsOutput struct {
	DagID                string           `json:"dag_id"`
	Versions             []versionSummary `json:"versions"`
	CurrentVersionNumber int              `json:"current_version_number,omitempty"`
	TotalEntries         int              `json:"total_entries"`
}

func (h *handlers) listDagVersions(ctx context.Context, req *mcpsdk.CallToolRequest, in listDagVersionsInput) (*mcpsdk.CallToolResult, listDagVersionsOutput, error) {
	if in.DagID == "" {
		return nil, listDagVersionsOutput{}, errors.New("dag_id is required")
	}
	api, err := apiFor(h, req)
	if err != nil {
		return nil, listDagVersionsOutput{}, err
	}
	all, err := fetchVersions(ctx, api, in.DagID)
	if err != nil {
		return nil, listDagVersionsOutput{}, err
	}
	out := listDagVersionsOutput{DagID: in.DagID, TotalEntries: len(all)}
	for _, v := range all {
		if v.IsCurrent {
			out.CurrentVersionNumber = v.VersionNumber
		}
	}
	out.Versions = all[:min(len(all), clampLimit(in.Limit, defaultVersionLim, maxVersionLim))]
	return nil, out, nil
}

// fetchVersions reads every registered version of a DAG, newest first.
func fetchVersions(ctx context.Context, api *apiclient.ClientWithResponses, dagID string) ([]versionSummary, error) {
	resp, err := api.ListDagVersionsWithResponse(ctx, dagID)
	if err != nil {
		return nil, fmt.Errorf("listing dag versions: %w", err)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, fmt.Errorf("control plane returned %d listing the versions of %s", resp.StatusCode(), dagID)
	}
	src := deref(resp.JSON200.DagVersions)
	out := make([]versionSummary, 0, len(src))
	for _, v := range src {
		out = append(out, versionSummary{
			VersionNumber: deref(v.VersionNumber),
			Label:         stripControl(deref(v.BundleVersion)),
			IsCurrent:     deref(v.IsCurrent),
			CreatedAt:     v.CreatedAt,
			CreatedBy:     stripControl(deref(v.CreatedBy)),
			Image:         stripControl(deref(v.Image)),
			SpecHash:      deref(v.SpecHash),
		})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].VersionNumber > out[j].VersionNumber })
	return out, nil
}
