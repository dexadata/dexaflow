package mcp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// The dbt side of the diagnosis (#576, ADR 0112). dbt's own MCP server
// (dbt-mcp) covers the transformation view: model details, metrics, the
// Discovery API. This server stays on orchestration and adds only what joins
// the two without dbt Cloud: which dbt nodes a failed task's log names, and
// what they hold back, read from the manifest stored with the run's DAG
// version.

// maxDbtManifestBytes bounds a manifest this server decompresses; the server
// refuses to store a larger one.
const maxDbtManifestBytes = 256 << 20

// maxDbtFailures and maxDbtImpacted cap what one failed task reports.
const (
	maxDbtFailures = 50
	maxDbtImpacted = 100
)

// dbtFailure is one dbt node a task's log names as failed.
type dbtFailure struct {
	ResourceType string `json:"resource_type"`
	Name         string `json:"name"`
	Path         string `json:"path,omitempty"`
	UniqueID     string `json:"unique_id,omitempty"`
}

// dbtFailureLine matches dbt's summary of a failed node: "Failure in test
// x (models/schema.yml)", "Runtime Error in model y (models/y.sql)",
// "Database Error in model ...", "Compilation Error in model ...".
var dbtFailureLine = regexp.MustCompile(`\b(?:Failure|Error) in (model|test|seed|snapshot|unit_test) ([A-Za-z0-9_.-]+)(?: \(([^()\s]{1,512})\))?`)

// dbtFailuresInLog returns the dbt nodes log names as failed, once each and in
// the order they appear.
func dbtFailuresInLog(log string) []dbtFailure {
	var out []dbtFailure
	seen := map[string]bool{}
	for _, m := range dbtFailureLine.FindAllStringSubmatch(log, -1) {
		key := m[1] + "." + m[2]
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, dbtFailure{ResourceType: m[1], Name: m[2], Path: m[3]})
		if len(out) == maxDbtFailures {
			break
		}
	}
	return out
}

// dbtManifestView is the part of a dbt manifest.json this server reads.
type dbtManifestView struct {
	Nodes     map[string]dbtManifestNode `json:"nodes"`
	ParentMap map[string][]string        `json:"parent_map"`
	ChildMap  map[string][]string        `json:"child_map"`
}

type dbtManifestNode struct {
	Name             string `json:"name"`
	ResourceType     string `json:"resource_type"`
	OriginalFilePath string `json:"original_file_path"`
}

// decodeDbtManifest decodes a gzip-compressed manifest.json, bounded.
func decodeDbtManifest(gz []byte) (*dbtManifestView, error) {
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return nil, fmt.Errorf("decompressing the dbt manifest: %w", err)
	}
	var m dbtManifestView
	if err := json.NewDecoder(io.LimitReader(zr, maxDbtManifestBytes)).Decode(&m); err != nil {
		return nil, fmt.Errorf("decoding the dbt manifest: %w", err)
	}
	return &m, nil
}

// find returns the unique ids of the nodes named name of resourceType.
func (m *dbtManifestView) find(resourceType, name string) []string {
	var ids []string
	for id, n := range m.Nodes {
		if n.Name == name && (resourceType == "" || n.ResourceType == resourceType) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// isBuilt says whether a node is a relation a build makes: a model, a seed
// or a snapshot, not a test.
func (m *dbtManifestView) isBuilt(id string) bool {
	switch m.Nodes[id].ResourceType {
	case "model", "seed", "snapshot":
		return true
	}
	return false
}

// impacted returns the models, seeds and snapshots downstream of the failed
// nodes, which a dbt build skips or a later task reads stale: below a failed
// model, or below the node a failed test tests. Names, sorted, capped.
func (m *dbtManifestView) impacted(failed []string) (names []string, truncated bool) {
	start := map[string]bool{}
	for _, id := range failed {
		if m.Nodes[id].ResourceType == "test" || m.Nodes[id].ResourceType == "unit_test" {
			// A failed test skips what depends on the node it tests.
			for _, p := range m.ParentMap[id] {
				for _, c := range m.ChildMap[p] {
					start[c] = true
				}
			}
			continue
		}
		for _, c := range m.ChildMap[id] {
			start[c] = true
		}
	}
	failedSet := map[string]bool{}
	for _, id := range failed {
		failedSet[id] = true
	}
	seen := map[string]bool{}
	queue := make([]string, 0, len(start))
	for id := range start {
		queue = append(queue, id)
	}
	sort.Strings(queue)
	set := map[string]bool{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] {
			continue
		}
		seen[id] = true
		if m.isBuilt(id) && !failedSet[id] {
			set[m.Nodes[id].Name] = true
		}
		queue = append(queue, m.ChildMap[id]...)
	}
	for n := range set {
		names = append(names, n)
	}
	sort.Strings(names)
	if len(names) > maxDbtImpacted {
		return names[:maxDbtImpacted], true
	}
	return names, false
}

// dbtManifests fetches and caches, per group, the manifests of one DAG
// version for the length of one call.
type dbtManifests struct {
	api     *apiclient.ClientWithResponses
	dagID   string
	version string
	groups  map[string]bool
	listed  bool
	cache   map[string]*dbtManifestView
}

func newDbtManifests(api *apiclient.ClientWithResponses, dagID, version string) *dbtManifests {
	return &dbtManifests{api: api, dagID: dagID, version: version, cache: map[string]*dbtManifestView{}}
}

// groupOf returns the manifest group a task belongs to: "" for a dbt-only
// DAG, else the dbt_group whose name prefixes the task id (group__task).
func (d *dbtManifests) groupOf(ctx context.Context, taskID string) (string, bool) {
	if !d.listed {
		d.listed = true
		params := &apiclient.ListDagDbtManifestsParams{}
		if d.version != "" {
			params.Version = &d.version
		}
		resp, err := d.api.ListDagDbtManifestsWithResponse(ctx, d.dagID, params)
		if err == nil && resp.StatusCode() == http.StatusOK && resp.JSON200 != nil {
			d.groups = map[string]bool{}
			for _, m := range resp.JSON200.DbtManifests {
				d.groups[m.Group] = true
			}
		}
	}
	if d.groups[""] {
		return "", true
	}
	best := ""
	for g := range d.groups {
		if g != "" && strings.HasPrefix(taskID, g+"__") && len(g) > len(best) {
			best = g
		}
	}
	return best, best != ""
}

// get returns group's manifest, or an error saying why there is none.
func (d *dbtManifests) get(ctx context.Context, group string) (*dbtManifestView, error) {
	if m, ok := d.cache[group]; ok {
		if m == nil {
			return nil, errors.New("the dbt manifest could not be read")
		}
		return m, nil
	}
	params := &apiclient.GetDagDbtManifestParams{}
	if d.version != "" {
		params.Version = &d.version
	}
	if group != "" {
		params.Group = &group
	}
	d.cache[group] = nil
	resp, err := d.api.GetDagDbtManifestWithResponse(ctx, d.dagID, params)
	if err != nil {
		return nil, fmt.Errorf("fetching the dbt manifest: %w", err)
	}
	if resp.StatusCode() != http.StatusOK {
		return nil, fmt.Errorf("the control plane returned %d for the dbt manifest", resp.StatusCode())
	}
	m, err := decodeDbtManifest(resp.Body)
	if err != nil {
		return nil, err
	}
	d.cache[group] = m
	return m, nil
}

// enrichFromDbtManifest resolves each failed task's dbt failures against the
// manifest stored with the run's version: their unique ids and paths, and
// the models they hold back. Best-effort: with no manifest the failures named
// by the log stand alone.
func enrichFromDbtManifest(ctx context.Context, api *apiclient.ClientWithResponses, dagID, version string, failed []failedTask) {
	var manifests *dbtManifests
	for i := range failed {
		ft := &failed[i]
		if len(ft.DbtFailures) == 0 {
			continue
		}
		if manifests == nil {
			manifests = newDbtManifests(api, dagID, version)
		}
		group, ok := manifests.groupOf(ctx, ft.TaskID)
		if !ok {
			continue
		}
		m, err := manifests.get(ctx, group)
		if err != nil {
			continue
		}
		var ids []string
		for j := range ft.DbtFailures {
			f := &ft.DbtFailures[j]
			found := m.find(f.ResourceType, f.Name)
			if len(found) == 0 {
				continue
			}
			f.UniqueID = found[0]
			if f.Path == "" {
				f.Path = m.Nodes[found[0]].OriginalFilePath
			}
			ids = append(ids, found...)
		}
		ft.DbtImpactedModels, ft.DbtImpactedTruncated = m.impacted(ids)
	}
}

// runVersion reads, from a run as the control plane serves it, the
// version_number of the DAG version it executes: the last of its
// dag_versions. 0 when the answer names none.
func runVersion(body []byte) int {
	var run struct {
		DagVersions []struct {
			VersionNumber int `json:"version_number"`
		} `json:"dag_versions"`
	}
	if json.Unmarshal(body, &run) != nil || len(run.DagVersions) == 0 {
		return 0
	}
	return run.DagVersions[len(run.DagVersions)-1].VersionNumber
}

// dagSpecFor returns the spec the run executes: that of its version when the
// run names one, else the DAG's current spec.
func dagSpecFor(ctx context.Context, api *apiclient.ClientWithResponses, dagID string, versionNumber int) ([]byte, bool) {
	if versionNumber > 0 {
		if c, ok := api.ClientInterface.(*apiclient.Client); ok {
			spec, err := c.GetDagVersionSpec(ctx, dagID, versionNumber)
			if err == nil {
				return spec, true
			}
		}
	}
	resp, err := api.GetDagSpecWithResponse(ctx, dagID)
	if err != nil || resp.StatusCode() != http.StatusOK {
		return nil, false
	}
	return resp.Body, true
}

type dbtLineageInput struct {
	DagID         string `json:"dag_id" jsonschema:"the DAG id"`
	Model         string `json:"model" jsonschema:"the dbt model (or seed, snapshot) name"`
	Group         string `json:"group,omitempty" jsonschema:"the dbt_group the model belongs to, for a DAG that embeds several dbt projects"`
	VersionNumber int    `json:"version_number,omitempty" jsonschema:"the DAG version to read (from the dagVersions listing); the current one when omitted"`
}

type dbtLineageOutput struct {
	DagID      string   `json:"dag_id"`
	Version    string   `json:"version"`
	Group      string   `json:"group,omitempty"`
	UniqueID   string   `json:"unique_id"`
	Type       string   `json:"resource_type"`
	Path       string   `json:"path,omitempty"`
	TaskID     string   `json:"task_id,omitempty"`
	Upstream   []string `json:"upstream"`
	Downstream []string `json:"downstream"`
	Truncated  bool     `json:"truncated,omitempty"`
	WebURL     string   `json:"web_url,omitempty"`
}

func (h *handlers) registerDbt(s *mcpsdk.Server) {
	addTool(h, s, &mcpsdk.Tool{
		Name:        "dbt_lineage",
		Description: "For a dbt model of a DAG, from the manifest stored with the DAG version: the Dexaflow task that runs it, the models it reads directly, and every model built from it downstream. For model details, metrics and docs, use dbt's own MCP server.",
	}, h.dbtLineage)
}

// dbtLineage answers what a dbt model reads and feeds, and which task runs
// it, from the manifest stored with the version (#576).
func (h *handlers) dbtLineage(ctx context.Context, req *mcpsdk.CallToolRequest, in dbtLineageInput) (*mcpsdk.CallToolResult, dbtLineageOutput, error) {
	if in.DagID == "" || in.Model == "" {
		return nil, dbtLineageOutput{}, errors.New("dag_id and model are required")
	}
	api, err := apiFor(h, req)
	if err != nil {
		return nil, dbtLineageOutput{}, err
	}
	rawSpec, ok := dagSpecFor(ctx, api, in.DagID, in.VersionNumber)
	if !ok {
		return nil, dbtLineageOutput{}, fmt.Errorf("the spec of DAG %s could not be read", in.DagID)
	}
	var spec struct {
		DagVersion string     `json:"dag_version"`
		Tasks      []specTask `json:"tasks"`
	}
	if jerr := json.Unmarshal(rawSpec, &spec); jerr != nil {
		return nil, dbtLineageOutput{}, fmt.Errorf("reading the spec of DAG %s: %w", in.DagID, jerr)
	}
	manifests := newDbtManifests(api, in.DagID, spec.DagVersion)
	m, err := manifests.get(ctx, in.Group)
	if err != nil {
		return nil, dbtLineageOutput{}, fmt.Errorf("version %q of DAG %s: %w (a DAG pushed before 0.6.1 has none; push it again)", spec.DagVersion, in.DagID, err)
	}
	var id string
	for _, t := range []string{"model", "seed", "snapshot"} {
		if found := m.find(t, in.Model); len(found) > 0 {
			id = found[0]
			break
		}
	}
	if id == "" {
		return nil, dbtLineageOutput{}, fmt.Errorf("the dbt manifest of version %q has no model %q", spec.DagVersion, in.Model)
	}
	out := dbtLineageOutput{
		DagID: in.DagID, Version: spec.DagVersion, Group: in.Group, UniqueID: id,
		Type: m.Nodes[id].ResourceType, Path: m.Nodes[id].OriginalFilePath,
		Upstream: []string{}, Downstream: []string{}, WebURL: h.links.dag(in.DagID),
	}
	for _, p := range m.ParentMap[id] {
		if m.isBuilt(p) || strings.HasPrefix(p, "source.") {
			out.Upstream = append(out.Upstream, nodeLabel(m, p))
		}
	}
	sort.Strings(out.Upstream)
	// Downstream of a model is what impacted reports for a failure of it.
	down, truncated := m.impacted([]string{id})
	out.Downstream, out.Truncated = append(out.Downstream, down...), truncated
	out.TaskID = taskRunning(spec.Tasks, in.Group, in.Model)
	return nil, out, nil
}

// nodeLabel names a node for the lineage: its name, or source_name.table for
// a source.
func nodeLabel(m *dbtManifestView, id string) string {
	if n, ok := m.Nodes[id]; ok {
		return n.Name
	}
	return strings.TrimPrefix(id, "source.")
}

// taskRunning returns the task whose dbt command selects model, within the
// group's tasks for a DAG that embeds dbt projects.
func taskRunning(tasks []specTask, group, model string) string {
	for _, t := range tasks {
		if group != "" && !strings.HasPrefix(t.TaskID, group+"__") {
			continue
		}
		for _, sel := range dbtSelectModels(t.Entrypoint) {
			if sel == model {
				return t.TaskID
			}
		}
	}
	return ""
}
