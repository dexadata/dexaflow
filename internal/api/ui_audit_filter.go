package api

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// FilteredAuditLogReader lists audit entries with every filter of Airflow's
// GET /api/v2/eventLogs (#2911). The storage repository implements it; a
// reader without it is asked for the DAG filter alone.
type FilteredAuditLogReader interface {
	ListAuditLogsFiltered(ctx context.Context, tenant string, f domain.AuditLogFilter, limit, offset int) ([]domain.AuditLogEntry, int, error)
}

// FilteredAuditLogPageReader is the keyset form of FilteredAuditLogReader.
type FilteredAuditLogPageReader interface {
	ListAuditLogsFilteredAfter(ctx context.Context, tenant string, f domain.AuditLogFilter, after domain.PageCursor, limit int) ([]domain.AuditLogEntry, int, error)
}

// airflowEventAliases names, for each event Airflow 3.3 records for an
// action Dexaflow audits too, the Dexaflow events of that action. Dexaflow
// keeps its own event names (the audit log page lists them); an event
// filter that names an Airflow event matches its Dexaflow events as well, so
// a filter or a habit brought from Airflow finds the same entries.
var airflowEventAliases = map[string][]string{
	"patch_dag":                 {"dag.pause", "dag.unpause"},
	"patch_dags":                {"dag.pause", "dag.unpause"},
	"delete_dag":                {"dag.delete", "dag.history.clear"},
	"trigger_dag_run":           {"dagrun.manual.trigger"},
	"patch_dag_run":             {"dagrun.mark.success", "dagrun.mark.failed", "dagrun.mark.queued"},
	"bulk_dag_runs":             {"dagrun.mark.success", "dagrun.mark.failed", "dagrun.mark.queued", "dagrun.delete"},
	"delete_dag_run":            {"dagrun.delete"},
	"clear_dag_run":             {"taskinstance.clear"},
	"clear_dag_runs":            {"taskinstance.clear"},
	"post_clear_task_instances": {"taskinstance.clear"},
	"patch_task_instance":       {"taskinstance.mark.success", "taskinstance.mark.failed", "taskinstance.mark.skipped"},
	"post_connection":           {"connection.create"},
	"patch_connection":          {"connection.update"},
	"delete_connection":         {"connection.delete"},
	"bulk_connections":          {"connection.create", "connection.update", "connection.delete"},
	"post_variable":             {"variable.create"},
	"patch_variable":            {"variable.update"},
	"delete_variable":           {"variable.delete"},
	"bulk_variables":            {"variable.create", "variable.update", "variable.delete"},
	"post_pool":                 {"pool.create"},
	"patch_pool":                {"pool.update"},
	"delete_pool":               {"pool.delete"},
	"bulk_pools":                {"pool.create", "pool.update", "pool.delete"},
}

// withAliases returns the events with the Dexaflow events of every Airflow
// alias among them, without repeats, in a stable order.
func withAliases(events []string) []string {
	if len(events) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, e := range events {
		seen[e] = true
		for _, d := range airflowEventAliases[e] {
			seen[d] = true
		}
	}
	out := make([]string, 0, len(seen))
	for e := range seen {
		out = append(out, e)
	}
	sort.Strings(out)
	return out
}

// eventPatterns is the event_pattern search as LIKE patterns: the substring
// itself, plus the Dexaflow events of every Airflow event whose name has it,
// so event_pattern=trigger_dag finds dagrun.manual.trigger.
func eventPatterns(pattern string) []string {
	if pattern == "" {
		return nil
	}
	out := []string{"%" + pattern + "%"}
	lower := strings.ToLower(pattern)
	for _, af := range sortedAliasNames() {
		if strings.Contains(af, lower) {
			out = append(out, airflowEventAliases[af]...) // no LIKE wildcards in these names
		}
	}
	return out
}

func sortedAliasNames() []string {
	names := make([]string, 0, len(airflowEventAliases))
	for n := range airflowEventAliases {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// queryList reads a list query parameter as Airflow's clients send it:
// repeated (?included_events=a&included_events=b) or comma separated.
func queryList(c *gin.Context, name string) []string {
	var out []string
	for _, v := range c.QueryArray(name) {
		for _, part := range strings.Split(v, ",") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}

// auditLogFilterOf reads the filters of GET /api/v2/eventLogs. It answers
// 422 itself, as Airflow does, for a try_number or map_index that is not an
// integer and a before or after that is not a date time.
func auditLogFilterOf(c *gin.Context) (domain.AuditLogFilter, bool) {
	f := domain.AuditLogFilter{
		DagID: c.Query("dag_id"), RunID: c.Query("run_id"), TaskID: c.Query("task_id"),
		Owner:          c.Query("owner"),
		IncludedEvents: withAliases(queryList(c, "included_events")),
		ExcludedEvents: withAliases(queryList(c, "excluded_events")),
		DagIDPattern:   c.Query("dag_id_pattern"), RunIDPattern: c.Query("run_id_pattern"),
		TaskIDPattern: c.Query("task_id_pattern"), OwnerPattern: c.Query("owner_pattern"),
		EventPatterns: eventPatterns(c.Query("event_pattern")),
		DagIDPrefix:   c.Query("dag_id_prefix_pattern"), RunIDPrefix: c.Query("run_id_prefix_pattern"),
		TaskIDPrefix: c.Query("task_id_prefix_pattern"), OwnerPrefix: c.Query("owner_prefix_pattern"),
	}
	if e := c.Query("event"); e != "" {
		f.Events = withAliases([]string{e})
	}
	if p := c.Query("event_prefix_pattern"); p != "" {
		f.EventPatterns = append(f.EventPatterns, escapeLike(p)+"%")
	}
	for name, dst := range map[string]**int{"try_number": &f.TryNumber, "map_index": &f.MapIndex} {
		if raw := c.Query(name); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", fmt.Sprintf("%s must be an integer", name))
				return f, false
			}
			*dst = &n
		}
	}
	for name, dst := range map[string]**time.Time{"before": &f.Before, "after": &f.After} {
		if raw := c.Query(name); raw != "" {
			t, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", fmt.Sprintf("%s must be an RFC 3339 date time", name))
				return f, false
			}
			*dst = &t
		}
	}
	return f, true
}

// escapeLike escapes the LIKE wildcards of s, so a prefix is matched as
// typed (event_prefix_pattern is case-sensitive in Airflow; the event
// patterns here are ILIKE, which only widens case).
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}
