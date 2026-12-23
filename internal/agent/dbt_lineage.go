package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/connuri"
	"github.com/dexadata/dexaflow/internal/lineage/dataset"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// maxDbtArtifactBytes bounds each dbt artifact the agent reads for lineage. A
// manifest of several thousand models stays well under it, and the dbt
// process that wrote it, gone by then, held far more of the same container's
// memory. A larger file is skipped, so a runaway project costs a log line,
// not the agent's memory.
const maxDbtArtifactBytes = 64 << 20

// dbtProfileFlag is the runtime step a dbt task with a managed connection
// runs first (internal/dbt decorateCommands); the word after it is the
// connection id the profile was written from.
const dbtProfileFlag = "--dbt-profile"

// dbtRunResults is the part of dbt's run_results.json lineage reads.
type dbtRunResults struct {
	Results []struct {
		UniqueID string `json:"unique_id"`
		Status   string `json:"status"`
	} `json:"results"`
}

// dbtManifest is the part of dbt's manifest.json lineage reads: the physical
// relation of every node and source (ADR 0059 A4).
type dbtManifest struct {
	Metadata struct {
		AdapterType string `json:"adapter_type"`
	} `json:"metadata"`
	Nodes   map[string]dbtRelationNode `json:"nodes"`
	Sources map[string]dbtRelationNode `json:"sources"`
}

type dbtRelationNode struct {
	ResourceType string `json:"resource_type"`
	Database     string `json:"database"`
	Schema       string `json:"schema"`
	Alias        string `json:"alias"`
	Identifier   string `json:"identifier"`
	Name         string `json:"name"`
	Config       struct {
		Materialized string `json:"materialized"`
	} `json:"config"`
	DependsOn struct {
		Nodes []string `json:"nodes"`
	} `json:"depends_on"`
}

// relation is the table or view a node or source names. dbt writes a model's
// table under its alias and a source's under its identifier, both falling
// back to the name.
func (n dbtRelationNode) relation() dataset.Relation {
	name := n.Alias
	if name == "" {
		name = n.Identifier
	}
	if name == "" {
		name = n.Name
	}
	return dataset.Relation{Database: n.Database, Schema: n.Schema, Name: name}
}

// writesRelation reports whether a node that ran wrote a table or view: a
// model that is not ephemeral, a seed or a snapshot. Tests, operations and
// ephemeral models write nothing.
func (n dbtRelationNode) writesRelation() bool {
	switch n.ResourceType {
	case "seed", "snapshot":
		return true
	case "model":
		return n.Config.Materialized != "ephemeral"
	default:
		return false
	}
}

// dbtLineage reads what the dbt invocation of this attempt read and wrote,
// from the run_results.json and manifest.json it left in DBT_TARGET_PATH
// (ADR 0059 Amendment C). These are the artifacts of the real run, made with
// the profile the task ran with, so the relations carry the database and
// schema the warehouse has, not those of the author's machine at compile
// time. ok is false when the attempt ran no dbt: no target path, or no
// results written since since.
func dbtLineage(argv, env []string, since time.Time) (dataset.Report, bool, error) {
	target := taskEnvValue(env, "DBT_TARGET_PATH")
	if target == "" {
		return dataset.Report{}, false, nil
	}
	resultsPath := filepath.Join(target, "run_results.json")
	info, err := os.Stat(resultsPath)
	if errors.Is(err, fs.ErrNotExist) {
		return dataset.Report{}, false, nil
	}
	if err != nil {
		return dataset.Report{}, false, err
	}
	// A warm worker keeps one target path across attempts: results older
	// than this attempt belong to another one. The comparison is to the
	// second, because some file systems keep no finer time.
	if info.ModTime().Before(since.Truncate(time.Second)) {
		return dataset.Report{}, false, nil
	}
	var results dbtRunResults
	if err := readBoundedJSON(resultsPath, &results); err != nil {
		return dataset.Report{}, false, err
	}
	var manifest dbtManifest
	if err := readBoundedJSON(filepath.Join(target, "manifest.json"), &manifest); err != nil {
		return dataset.Report{}, false, err
	}
	report := dataset.Report{
		Version:  dataset.ReportVersion,
		Location: dbtLocation(manifest.Metadata.AdapterType, argv, env),
	}
	report.Inputs, report.Outputs = dbtRelations(manifest, results)
	return report, len(report.Outputs) > 0, nil
}

// dbtRelations returns the relations the nodes that succeeded read and wrote.
// An input is a parent of one of them, a source or a node, reached through
// ephemeral models, which dbt inlines; a relation the same invocation wrote
// is an output only. Both lists are sorted, so a report is stable.
func dbtRelations(m dbtManifest, r dbtRunResults) (inputs, outputs []dataset.Relation) {
	written := map[dataset.Relation]bool{}
	var ran []dbtRelationNode
	for _, res := range r.Results {
		n, ok := m.Nodes[res.UniqueID]
		if !ok || res.Status != "success" || !n.writesRelation() {
			continue
		}
		ran = append(ran, n)
		written[n.relation()] = true
	}
	read := map[dataset.Relation]bool{}
	for _, n := range ran {
		for _, rel := range m.parents(n, map[string]bool{}) {
			if !written[rel] {
				read[rel] = true
			}
		}
	}
	return sortedRelations(read), sortedRelations(written)
}

// parents returns the relations n reads, walking through ephemeral models.
func (m dbtManifest) parents(n dbtRelationNode, seen map[string]bool) []dataset.Relation {
	var out []dataset.Relation
	for _, id := range n.DependsOn.Nodes {
		if seen[id] {
			continue
		}
		seen[id] = true
		if src, ok := m.Sources[id]; ok {
			out = append(out, src.relation())
			continue
		}
		p, ok := m.Nodes[id]
		if !ok {
			continue
		}
		if p.ResourceType == "model" && p.Config.Materialized == "ephemeral" {
			out = append(out, m.parents(p, seen)...)
			continue
		}
		if p.writesRelation() {
			out = append(out, p.relation())
		}
	}
	return out
}

func sortedRelations(set map[dataset.Relation]bool) []dataset.Relation {
	out := make([]dataset.Relation, 0, len(set))
	for rel := range set {
		out = append(out, rel)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Database != b.Database {
			return a.Database < b.Database
		}
		if a.Schema != b.Schema {
			return a.Schema < b.Schema
		}
		return a.Name < b.Name
	})
	return out
}

// dbtLocation is where the warehouse of the run lives, read from the managed
// connection the task's profile step names. Only the host, port, account or
// file is kept, never a credential. Without a managed connection (a project
// that brings its own profiles.yml) only the adapter is known, and the
// emitter names only datasets that need no more (BigQuery).
func dbtLocation(adapter string, argv, env []string) dataset.Location {
	loc := dataset.Location{Adapter: adapter}
	conn := dbtConnectionID(argv)
	if conn == "" {
		return loc
	}
	raw := taskEnvValue(env, "AIRFLOW_CONN_"+strings.ToUpper(conn))
	if raw == "" {
		return loc
	}
	// Read the connection the way Airflow does in the task: net/url refuses an
	// encoded `/` in a host and reads a protocol inside the host as the host.
	c, err := connuri.Parse(conn, raw)
	if err != nil {
		return loc
	}
	if loc.Adapter == "" {
		scheme, _, _ := strings.Cut(strings.TrimSpace(raw), ":")
		loc.Adapter = strings.ReplaceAll(strings.ToLower(scheme), "-", "_")
	}
	extra := connExtra(c.Extra)
	switch loc.Adapter {
	case "snowflake":
		loc.Account = firstNonEmpty(extra["account"], extra["extra__snowflake__account"])
	case "duckdb":
		loc.Path = firstNonEmpty(extra["path"], extra["extra__duckdb__path"], duckdbSchemaPath(c.Schema))
	default:
		// dbt profiles name the host without a protocol (databricks reads
		// `https://adb-...` in Airflow's form).
		_, loc.Host, _ = cutProtocol(c.Host)
		if c.Port != nil {
			loc.Port = *c.Port
		}
	}
	return loc
}

// dbtConnectionID is the connection id after the profile step's flag in the
// task's command, or "" when the command has none.
func dbtConnectionID(argv []string) string {
	for _, arg := range argv {
		fields := strings.Fields(arg)
		for i, f := range fields {
			if f == dbtProfileFlag && i+1 < len(fields) {
				return fields[i+1]
			}
		}
	}
	return ""
}

// connExtra is the string values of a connection's extra JSON object. The
// parser already folded a URI's plain query parameters into it, the form
// Airflow writes for a flat extra.
func connExtra(raw string) map[string]string {
	out := map[string]string{}
	var blob map[string]any
	if err := json.Unmarshal([]byte(raw), &blob); err == nil {
		for k, v := range blob {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
	}
	return out
}

// duckdbSchemaPath is the database file a duckdb connection's schema names,
// absolute as the runtime writes it into profiles.yml.
func duckdbSchemaPath(schema string) string {
	if schema == "" || strings.HasPrefix(schema, "/") {
		return schema
	}
	return "/" + schema
}

// cutProtocol drops a `proto://` prefix from a connection host.
func cutProtocol(host string) (proto, rest string, ok bool) {
	if p, r, found := strings.Cut(host, "://"); found {
		return p, r, true
	}
	return "", host, false
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// taskEnvValue is the last value of key in env, as the process sees it.
func taskEnvValue(env []string, key string) string {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], prefix) {
			return env[i][len(prefix):]
		}
	}
	return ""
}

func readBoundedJSON(path string, v any) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() > maxDbtArtifactBytes {
		return fmt.Errorf("%s is %d bytes, over the %d byte bound", filepath.Base(path), info.Size(), maxDbtArtifactBytes)
	}
	b, err := os.ReadFile(path) //nolint:gosec // the path is the task's own dbt target directory
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("decoding %s: %w", filepath.Base(path), err)
	}
	return nil
}

// pushDbtLineage stores the datasets the attempt's dbt run read and wrote as
// the reserved dataset.XComKey XCom, for the OpenLineage emitter to read when
// the run settles. It is best effort: lineage is observability, so nothing
// here fails a task that worked.
func (r *Runner) pushDbtLineage(ctx context.Context, argv, env []string, since time.Time) {
	report, ok, err := dbtLineage(argv, env, since)
	if err != nil {
		slog.Warn("reading the dbt run's datasets for lineage", "error", err)
		return
	}
	if !ok {
		return
	}
	if report.Trim() {
		slog.Warn("the dbt run's datasets were cut for lineage", "max", dataset.MaxRelations)
	}
	value, err := json.Marshal(report)
	if err != nil {
		slog.Warn("encoding the dbt run's datasets", "error", err)
		return
	}
	resp, err := r.pushXCom(ctx, &agentv1.PushXComRequest{
		Key:         dataset.XComKey,
		Value:       value,
		ContentType: "application/json",
	})
	switch {
	case err != nil:
		slog.Warn("pushing the dbt run's datasets", "error", err)
	case !resp.GetAccepted():
		slog.Warn("the control plane refused the dbt run's datasets", "reason", resp.GetRejectionReason())
	}
}
