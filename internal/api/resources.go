package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// ErrNotFound is returned by repositories when a resource does not exist.
var ErrNotFound = domain.ErrNotFound

// DagRepository reads, updates, and deletes registered DAGs.
type DagRepository interface {
	ListDags(ctx context.Context, tenant string, limit, offset int) ([]domain.DAG, int, error)
	GetDag(ctx context.Context, tenant, dagID string) (domain.DAG, error)
	// SetPausedBy sets is_paused on behalf of the user actorUserID, who a
	// change is audited for.
	SetPausedBy(ctx context.Context, tenant, actorUserID, dagID string, paused bool) (domain.DAG, error)
	DeleteDag(ctx context.Context, tenant, dagID string) error
	ClearDagHistory(ctx context.Context, tenant, dagID string, resetSchedule *bool) (kept bool, err error)
	ListDagsFiltered(ctx context.Context, tenant, runState string, paused *bool, limit, offset int) ([]domain.DAG, int, error)
	ListDagsWithFilter(ctx context.Context, tenant string, filter domain.DagFilter) ([]domain.DAG, int, error)
	ListDagTags(ctx context.Context, tenant, pattern, prefixPattern string, limit, offset int) (tags []string, total int, err error)
}

// DagRunRepository reads and creates DAG runs.
type DagRunRepository interface {
	ListDagRuns(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.DagRun, int, error)
	ListDagRunsWithFilter(ctx context.Context, tenant, dagID string, filter domain.DagRunFilter) ([]domain.DagRun, int, error)
	GetDagRun(ctx context.Context, tenant, dagID, runID string) (domain.DagRun, error)
	CreateDagRun(ctx context.Context, tenant, dagID string, run domain.DagRun) (domain.DagRun, error)
	SetDagRunState(ctx context.Context, tenant, dagID, runID, state string) error
	// SetDagRunNote stores a user's note on the run; nil clears it (#2755).
	SetDagRunNote(ctx context.Context, tenant, dagID, runID string, note *string) error
	DeleteDagRun(ctx context.Context, tenant, dagID, runID string) error
}

// TaskInstanceRepository reads task instances, clears them for re-run, and sets
// their state directly (the UI's mark-success/failed actions).
type TaskInstanceRepository interface {
	ListTaskInstances(ctx context.Context, tenant, dagID, runID string, limit, offset int) ([]domain.TaskInstance, int, error)
	ListTaskInstancesWithFilter(ctx context.Context, tenant, dagID, runID string, filter domain.TaskInstanceFilter) ([]domain.TaskInstance, int, error)
	// ListTaskInstanceAttempts returns every attempt for (run, task), oldest
	// first: the current row UNIONed with the archived history. The UI's
	// /tries endpoint needs all attempts to render its navigable tabs.
	ListTaskInstanceAttempts(ctx context.Context, tenant, dagID, runID, taskID string) ([]domain.TaskInstance, error)
	ClearTaskInstances(ctx context.Context, tenant, dagID, runID string, taskIDs []string, onlyFailed bool, opts domain.ClearOptions) (int, error)
	// RunsKeepingVersion lists, without writing, the runs among runIDs that a
	// clear with opts asks to move to the DAG's current version and that keep
	// their own, with the reason (ADR 0086); domain.ErrNotFound for a run the
	// tenant does not have.
	RunsKeepingVersion(ctx context.Context, tenant, dagID string, runIDs []string, opts domain.ClearOptions) ([]domain.ClearVersionKept, error)
	SetTaskInstanceState(ctx context.Context, tenant, dagID, runID, taskID, state string) error
	// SetTaskInstanceNote stores a user's note on the task instance, on every
	// map index when mapIndex is nil; a nil note clears it (#2755).
	SetTaskInstanceNote(ctx context.Context, tenant, dagID, runID, taskID string, mapIndex *int, note *string) error
}

// AuditWriter records task-level actions (clear, mark state) for the Audit Log
// view, with the acting user and the run/task in the entry.
type AuditWriter interface {
	RecordTaskActionAudit(ctx context.Context, tenant, userID, action, dagID, runID, taskID string, tryNumber int) error
	// RecordRunActionAudit logs a run-level action with extra metadata
	// fields, such as the state a PATCH asked for when it stored another.
	RecordRunActionAudit(ctx context.Context, tenant, userID, action, dagID, runID string, metadata map[string]string) error
}

// recordTaskAudit writes a best-effort audit entry for a task action; an audit
// failure must not fail the action the user requested.
func recordTaskAudit(c *gin.Context, audit AuditWriter, action, runID, taskID string, tryNumber int) {
	recordTaskAuditOf(c, audit, action, c.Param("dag_id"), runID, taskID, tryNumber)
}

// recordTaskAuditOf is recordTaskAudit for an explicit DAG.
func recordTaskAuditOf(c *gin.Context, audit AuditWriter, action, dagID, runID, taskID string, tryNumber int) {
	if audit == nil {
		return
	}
	userID := ""
	if u, ok := UserFromContext(c); ok {
		userID = u.ID
	}
	if err := audit.RecordTaskActionAudit(c.Request.Context(), tenantOf(c), userID, action,
		dagID, runID, taskID, tryNumber); err != nil {
		slog.Warn("recording task audit", "action", action, "task", taskID, "error", err)
	}
}

func pagination(c *gin.Context) (limit, offset int) {
	limit, offset = 100, 0
	if n, err := strconv.Atoi(c.Query("limit")); err == nil && n > 0 {
		limit = n
	}
	if n, err := strconv.Atoi(c.Query("offset")); err == nil && n >= 0 {
		offset = n
	}
	return capPageLimit(c, limit), offset
}

// contextKeyMaxPageLimit carries server.max_page_limit into the handlers.
const contextKeyMaxPageLimit = "leoflow.max_page_limit"

// maxPageLimit stamps the configured page-size cap on every request, so the
// shared pagination helpers can read it. Registered only when a cap is set.
func maxPageLimit(n int) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(contextKeyMaxPageLimit, n)
		c.Next()
	}
}

// capPageLimit clamps n to server.max_page_limit when one is configured, the
// way Airflow serves a limit above [api] maximum_page_limit.
func capPageLimit(c *gin.Context, n int) int {
	if maxN := c.GetInt(contextKeyMaxPageLimit); maxN > 0 && n > maxN {
		return maxN
	}
	return n
}

// dagRunPageLister lists a DAG's runs without counting them all. Handlers
// that discard the total use it when the repository offers it.
type dagRunPageLister interface {
	ListDagRunsPage(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.DagRun, error)
}

// listDagRunsPage returns one page of runs, skipping the COUNT over every run
// of the DAG when the repository can.
func listDagRunsPage(c *gin.Context, repo DagRunRepository, dagID string, limit, offset int) ([]domain.DagRun, error) {
	if p, ok := repo.(dagRunPageLister); ok {
		return p.ListDagRunsPage(c.Request.Context(), tenantOf(c), dagID, limit, offset)
	}
	runs, _, err := repo.ListDagRuns(c.Request.Context(), tenantOf(c), dagID, limit, offset)
	return runs, err
}

// setPaginationLinks sets an RFC 5988 Link header with next/prev relations.
func setPaginationLinks(c *gin.Context, total, limit, offset int) {
	links := make([]string, 0, 2)
	path := c.Request.URL.Path
	if offset+limit < total {
		links = append(links, fmt.Sprintf(`<%s?limit=%d&offset=%d>; rel="next"`, path, limit, offset+limit))
	}
	if offset > 0 {
		prev := offset - limit
		if prev < 0 {
			prev = 0
		}
		links = append(links, fmt.Sprintf(`<%s?limit=%d&offset=%d>; rel="prev"`, path, limit, prev))
	}
	if len(links) > 0 {
		c.Header("Link", strings.Join(links, ", "))
	}
}

// tenantOf returns the tenant the request's principal belongs to. It fails
// closed: a request with no principal, or a principal that names no tenant, gets
// the empty name, so every tenant-scoped lookup misses instead of serving the
// default tenant's data. No tenant is named "" today: the migrations seed
// "default" and the service API only creates names matching serviceTenantName.
// The authenticator and JWTAuth already refuse a tenantless principal, and
// DevBypassAuth names the default tenant explicitly, so this only matters for a
// handler reached without either.
func tenantOf(c *gin.Context) string {
	if u, ok := UserFromContext(c); ok && u.TenantID != "" {
		return u.TenantID
	}
	return ""
}

// statusClientClosedRequest (499, nginx convention) marks a request the client
// aborted before the server finished: not a server fault.
const statusClientClosedRequest = 499

// handleRepoError maps a repository failure to a status and a client-safe
// detail, and hands the real error to the request log (see AbortProblemCause).
// It is the single funnel for storage errors in this package; a handler that
// renders a repository error any other way must apply the same redaction.
func handleRepoError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		AbortProblemCause(c, http.StatusNotFound, "not found", safeDetail(err, detailNotFound), err)
	case errors.Is(err, domain.ErrConflict):
		AbortProblemCause(c, http.StatusConflict, "conflict", safeDetail(err, detailConflict), err)
	// A canceled/timed-out context means the client went away (the UI routinely
	// supersedes in-flight grid requests). That is NOT a server error: mapping it
	// to 500 produced spurious ti_summaries 500s under rapid refresh. Report 499 so
	// it logs as a client-side 4xx, not a server fault. The detail is fixed rather
	// than composed: pgconn reports a connect timeout as a ConnectError whose text
	// carries the database user and name, and that error satisfies
	// errors.Is(err, context.DeadlineExceeded).
	//
	// Gate on the REQUEST's context, not on the error's chain. A pgconn connect
	// timeout satisfies errors.Is(err, context.DeadlineExceeded) while the caller
	// is still perfectly connected, so chain-matching alone reported a database
	// outage as the tenant hanging up: WARN instead of ERROR, a 4xx instead of a
	// 5xx, and a 5xx-rate alert that misses the one incident it exists to catch
	// (#1071). A caller who went away has a done context; a dead database does not.
	case c.Request != nil && c.Request.Context().Err() != nil &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		AbortProblemCause(c, statusClientClosedRequest, "client closed request", detailClientClosed, err)
	// A business-rule input failure (unknown role, undeclared variable/connection)
	// is the client's to fix, not a server fault, so the whole class maps to 400:
	// otherwise it reads as a server error and points users at the logs instead of
	// their request. The rule that rejected it is stated only when the storage
	// layer composed the phrase itself with domain.Safef.
	case errors.Is(err, domain.ErrValidation):
		AbortProblemCause(c, http.StatusBadRequest, "invalid request", safeDetail(err, detailInvalidInput), err)
	// A tenant limit the operator set (max_dags, max_runs_per_day,
	// min_schedule_interval_seconds): the request is valid but not allowed for
	// this tenant, and the storage layer names the limit with domain.Safef.
	// A register or rollback that would hand the DAG's tasks secrets its
	// current version does not receive, by a principal without the use
	// permission: allowed to deploy, not to widen what the deploy reads.
	case errors.Is(err, domain.ErrSecretUseDenied):
		AbortProblemCause(c, http.StatusForbidden, "forbidden", safeDetail(err, detailSecretUseDenied), err)
	case errors.Is(err, domain.ErrLimitExceeded):
		AbortProblemCause(c, http.StatusForbidden, "limit exceeded", safeDetail(err, detailLimitExceeded), err)
	// The operator suspended the tenant (#2181): the request is valid and
	// succeeds once the suspension is lifted; the detail carries the reason.
	case errors.Is(err, domain.ErrTenantSuspended):
		AbortProblemCause(c, http.StatusConflict, "tenant suspended", safeDetail(err, detailTenantSuspended), err)
	// A stored secret no configured key opens (a Variable or a connection extra
	// after a key rotation that dropped the old key): still a server fault, but the storage layer
	// names the value and the way out with domain.Safef.
	case errors.Is(err, domain.ErrValueUnreadable):
		AbortProblemCause(c, http.StatusInternalServerError, "internal error", safeDetail(err, detailInternal), err)
	default:
		AbortProblemCause(c, http.StatusInternalServerError, "internal error", detailInternal, err)
	}
}

func listDagsHandler(repo DagRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit, offset := pagination(c)
		filter := domain.DagFilter{
			DagIDPattern:                c.Query("dag_id_pattern"),
			DagIDPrefixPattern:          c.Query("dag_id_prefix_pattern"),
			DagDisplayNamePattern:       c.Query("dag_display_name_pattern"),
			DagDisplayNamePrefixPattern: c.Query("dag_display_name_prefix_pattern"),
			LastDagRunState:             c.Query("last_dag_run_state"),
			Paused:                      pausedFilter(c),
			Tags:                        parseQueryStrings(c, "tags"),
			TagsMatchMode:               c.Query("tags_match_mode"),
			Owners:                      parseQueryStrings(c, "owners"),
			OrderBy:                     c.Query("order_by"),
			Limit:                       limit,
			Offset:                      offset,
		}
		dags, total, err := repo.ListDagsWithFilter(c.Request.Context(), tenantOf(c), filter)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := dagCollectionDTO{Dags: make([]dagDTO, 0, len(dags)), TotalEntries: total}
		for _, d := range dags {
			out.Dags = append(out.Dags, toDagDTO(d, time.Now()))
		}
		setPaginationLinks(c, total, limit, offset)
		c.JSON(http.StatusOK, out)
	}
}

// dagTagCollectionDTO is Airflow's DAGTagCollectionResponse: the tag names as
// plain strings, which the UI's tag filter uses as both label and value.
type dagTagCollectionDTO struct {
	Tags         []string `json:"tags"`
	TotalEntries int      `json:"total_entries"`
}

// listDagTagsHandler serves GET /api/v2/dagTags: the tenant's distinct DAG
// tags, narrowed by tag_name_pattern (anywhere) and tag_name_prefix_pattern
// (the UI's tag filter sends this one), with paging (#1927).
func listDagTagsHandler(repo DagRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit, offset := pagination(c)
		tags, total, err := repo.ListDagTags(c.Request.Context(), tenantOf(c),
			c.Query("tag_name_pattern"), c.Query("tag_name_prefix_pattern"), limit, offset)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		if tags == nil {
			tags = []string{}
		}
		setPaginationLinks(c, total, limit, offset)
		c.JSON(http.StatusOK, dagTagCollectionDTO{Tags: tags, TotalEntries: total})
	}
}

func registerDagTags(r gin.IRouter, dags DagRepository) {
	if dags == nil {
		r.GET("/api/v2/dagTags", apiEmptyCollection("tags"))
		return
	}
	r.GET("/api/v2/dagTags", RequirePermission("read", "dag"), listDagTagsHandler(dags))
}

func getDagHandler(repo DagRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		d, err := repo.GetDag(c.Request.Context(), tenantOf(c), c.Param("dag_id"))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, toDagDTO(d, time.Now()))
	}
}

func patchDagHandler(repo DagRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body struct {
			IsPaused *bool `json:"is_paused"`
		}
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		// is_paused is all this route sets. A body without it must not read as
		// false, which would unpause the DAG for a request that asked for
		// something else.
		if body.IsPaused == nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", "is_paused (true or false) is required")
			return
		}
		d, err := repo.SetPausedBy(c.Request.Context(), tenantOf(c), actorOf(c), c.Param("dag_id"), *body.IsPaused)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, toDagDTO(d, time.Now()))
	}
}

// parseDagRunFilter reads the list filters the Airflow UI sends for a DAG's
// runs (#1928). Patterns are SQL LIKE expressions matched case-insensitively,
// and the date bounds are RFC 3339; a bound that does not parse is the
// client's error, not an unfiltered page.
func parseDagRunFilter(c *gin.Context, limit, offset int) (domain.DagRunFilter, error) {
	states := c.QueryArray("state")
	if len(states) == 0 {
		states = c.QueryArray("states")
	}
	prefix := c.Query("run_id_prefix_pattern")
	if prefix == "" {
		prefix = c.Query("dag_run_id_prefix_pattern")
	}
	pattern := c.Query("run_id_pattern")
	if pattern == "" {
		pattern = c.Query("dag_run_id_pattern")
	}
	filter := domain.DagRunFilter{
		RunIDPrefixPattern: prefix,
		RunIDPattern:       pattern,
		RunType:            c.Query("run_type"),
		States:             states,
		OrderBy:            dagRunOrderBy(c.Query("order_by")),
		Limit:              limit,
		Offset:             offset,
	}
	for _, b := range []struct {
		name string
		dst  **time.Time
	}{
		{"start_date_gte", &filter.StartDateGte},
		{"start_date_lte", &filter.StartDateLte},
		{"end_date_gte", &filter.EndDateGte},
		{"end_date_lte", &filter.EndDateLte},
	} {
		raw := c.Query(b.name)
		if raw == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return domain.DagRunFilter{}, fmt.Errorf("%s must be an RFC 3339 timestamp: %q", b.name, raw)
		}
		*b.dst = &t
	}
	return filter, nil
}

// runListCursor applies the request's cursor to a run list: it answers a
// keyset cursor itself (done) when the filter allows keyset paging, and
// otherwise returns the offset the cursor carries, or offset when there is
// none.
func runListCursor(c *gin.Context, repo DagRunRepository, versions DagVersionLister, filter domain.DagRunFilter, keysetOK bool, offset int) (int, bool) {
	raw := c.Query("cursor")
	if raw == "" {
		return offset, false
	}
	cur, err := decodeListCursor(raw)
	if err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return 0, true
	}
	if cur.Keyset != nil && keysetOK {
		listDagRunsByCursor(c, repo, versions, *cur.Keyset, cur.Offset, filter.States, filter.Limit)
		return 0, true
	}
	return cur.Offset, false
}

// dagRunSortColumns maps the order_by names of Airflow's run list to the
// ones the storage query sorts on: run_after is the logical date in Dexaflow
// and dag_run_id is the run id.
var dagRunSortColumns = map[string]string{
	"id": "id", "state": "state", "run_id": "run_id", "dag_run_id": "run_id",
	"logical_date": "logical_date", "run_after": "logical_date",
	"start_date": "start_date", "end_date": "end_date",
}

// dagRunOrderBy reads GET dagRuns' order_by. The newest first (empty, or
// "-logical_date" and its run_after twin) is the list's default and comes
// back empty, so it keeps the keyset cursor. This differs from Airflow in two
// ways: a name the list cannot sort on (dag_id, updated_at, conf, duration,
// partition_date, or one Airflow refuses with 400) keeps the default, as it
// did before order_by was read, and the default is the newest first where
// Airflow's is the id ascending (the oldest first).
func dagRunOrderBy(raw string) string {
	name, desc := strings.CutPrefix(raw, "-")
	col, ok := dagRunSortColumns[name]
	if !ok || (desc && col == "logical_date") {
		return ""
	}
	if desc {
		return "-" + col
	}
	return col
}

// narrowsBeyondState reports whether f filters on anything but the run state,
// or sorts on anything but the default. The keyset cursor only knows states
// and the newest first order, so such a list pages by offset.
func narrowsBeyondState(f domain.DagRunFilter) bool {
	return f.OrderBy != "" || f.RunIDPattern != "" || f.RunIDPrefixPattern != "" || f.RunType != "" ||
		f.StartDateGte != nil || f.StartDateLte != nil || f.EndDateGte != nil || f.EndDateLte != nil
}

// maxRunScan caps the in-memory scans of a DAG's runs.
const maxRunScan = 10000

// patchDagRunHandler implements PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}:
// the UI's mark-run-success/failed action and its note editor. It sets the run
// state (and audits the action with the acting user) and stores the note when
// the body carries one; update_mask, as in Airflow, limits the write to the
// fields it names.
func patchDagRunHandler(repo DagRunRepository, audit AuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body struct {
			State string          `json:"state"`
			Note  json.RawMessage `json:"note"`
		}
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		note, hasNote, err := optionalNote(body.Note)
		if err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		mask := updateMask(c)
		runID := c.Param("dag_run_id")
		if body.State != "" && mask.allows("state") {
			if !validRunState(body.State) {
				AbortProblem(c, http.StatusBadRequest, "bad request", "state must be queued, success, or failed")
				return
			}
			if !applyPatchedRunState(c, repo, audit, runID, body.State) {
				return
			}
		}
		if hasNote && mask.allows("note") {
			if nerr := repo.SetDagRunNote(c.Request.Context(), tenantOf(c), c.Param("dag_id"), runID, note); nerr != nil {
				handleRepoError(c, nerr)
				return
			}
		}
		run, err := repo.GetDagRun(c.Request.Context(), tenantOf(c), c.Param("dag_id"), runID)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, toDagRunDTO(run))
	}
}

// fieldMask is a PATCH's update_mask: the fields the write is limited to, or
// every field when the request names none.
type fieldMask []string

// updateMask reads the update_mask query parameter, repeated or comma separated.
func updateMask(c *gin.Context) fieldMask {
	return fieldMask(parseQueryStrings(c, "update_mask"))
}

// allows reports whether the mask lets the PATCH write field.
func (m fieldMask) allows(field string) bool {
	if len(m) == 0 {
		return true
	}
	for _, f := range m {
		if f == field {
			return true
		}
	}
	return false
}

// optionalNote reads a PATCH body's note: whether the body carries one at all,
// and its text, nil for null or an empty string (both clear the note).
func optionalNote(raw json.RawMessage) (note *string, present bool, err error) {
	if len(raw) == 0 {
		return nil, false, nil
	}
	if err := json.Unmarshal(raw, &note); err != nil {
		return nil, false, fmt.Errorf("note must be a string or null")
	}
	if note != nil && *note == "" {
		note = nil
	}
	return note, true, nil
}

// applyPatchedRunState stores the state a valid PATCH asked for and audits it,
// reporting false when it already answered with an error. A PATCH to running
// stores queued (see patchedRunState), except on a run already running, which
// it leaves as is, as 0.5.3 did. When the stored state differs from the one
// asked for, the audit entry carries requested_state.
func applyPatchedRunState(c *gin.Context, repo DagRunRepository, audit AuditWriter, runID, requested string) bool {
	ctx, tenant, dagID := c.Request.Context(), tenantOf(c), c.Param("dag_id")
	state := requested
	if domain.DagRunState(requested) == domain.DagRunStateRunning {
		current, err := repo.GetDagRun(ctx, tenant, dagID, runID)
		if err != nil {
			handleRepoError(c, err)
			return false
		}
		if current.State == domain.DagRunStateRunning {
			recordTaskAudit(c, audit, "dagrun.mark."+requested, runID, "", 0)
			return true
		}
		state = patchedRunState(requested)
	}
	if err := repo.SetDagRunState(ctx, tenant, dagID, runID, state); err != nil {
		handleRepoError(c, err)
		return false
	}
	if state == requested {
		recordTaskAudit(c, audit, "dagrun.mark."+state, runID, "", 0)
		return true
	}
	if audit == nil {
		return true
	}
	userID := ""
	if u, ok := UserFromContext(c); ok {
		userID = u.ID
	}
	if err := audit.RecordRunActionAudit(ctx, tenant, userID, "dagrun.mark."+state, dagID, runID,
		map[string]string{"requested_state": requested}); err != nil {
		// The run id comes from the URL, so it stays out of the log line
		// (go/log-injection); the action is built from a validated state.
		slog.Warn("recording run audit", "action", "dagrun.mark."+state, "error", err)
	}
	return true
}

// validRunState reports whether s is a state the PATCH accepts: queued,
// success or failed, Airflow 3.2's DAGRunPatchStates, plus running, which
// 0.5.3 accepted and a patch release keeps accepting (ADR 0068); see
// patchedRunState.
func validRunState(s string) bool {
	switch domain.DagRunState(s) {
	case domain.DagRunStateQueued, domain.DagRunStateRunning, domain.DagRunStateSuccess, domain.DagRunStateFailed:
		return true
	default:
		return false
	}
}

// patchedRunState is the state a valid PATCH stores on a run that is not
// running. Running is stored as queued: only the scheduler starts a run, under
// the paused hold and the max_active_runs cap, so a PATCH cannot start one
// past either (#1766).
func patchedRunState(s string) string {
	if domain.DagRunState(s) == domain.DagRunStateRunning {
		return string(domain.DagRunStateQueued)
	}
	return s
}

func listDagRunsHandler(repo DagRunRepository, versions DagVersionLister) gin.HandlerFunc {
	return func(c *gin.Context) {
		// "~" is Airflow's wildcard for "all DAGs"; the UI home and the Dag
		// Runs page poll GET /api/v2/dags/~/dagRuns for a global run view,
		// served across the tenant's DAGs (#1929). A store without that query
		// answers an empty collection (200) rather than 404, which would
		// resolve "~" as a missing DAG.
		if c.Param("dag_id") == "~" {
			if lister, ok := repo.(TenantDagRunLister); ok {
				listTenantDagRuns(c, lister)
				return
			}
			c.JSON(http.StatusOK, dagRunCollectionDTO{DagRuns: []dagRunDTO{}, TotalEntries: 0})
			return
		}
		limit, offset := pagination(c)
		filter, ferr := parseDagRunFilter(c, limit, offset)
		if ferr != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", ferr.Error())
			return
		}
		states := filter.States
		keysetOK := !narrowsBeyondState(filter)
		offset, done := runListCursor(c, repo, versions, filter, keysetOK, offset)
		if done {
			return
		}
		filter.Offset = offset
		runs, total, err := repo.ListDagRunsWithFilter(c.Request.Context(), tenantOf(c), c.Param("dag_id"), filter)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := dagRunCollectionDTO{DagRuns: make([]dagRunDTO, 0, len(runs)), TotalEntries: total}
		pinned := pinnedDagVersions(c, versions)
		for _, r := range runs {
			dto := toDagRunDTO(r)
			pinned.name(&dto, r)
			out.DagRuns = append(out.DagRuns, dto)
		}
		setPaginationLinks(c, total, limit, offset)
		_, keyset := repo.(DagRunPageReader)
		keyset = keyset && keysetOK
		more := len(runs) > 0 && offset+len(runs) < total
		if keyset && more {
			setNextCursor(c, runCursor(runs[len(runs)-1], total), false)
		}
		if cursorMode(c) {
			if more {
				// The keyset cursor keeps deep forward pages cheap; a store
				// without keyset paging moves by offset.
				next := encodeOffsetCursor(offset + len(runs))
				if keyset && len(states) == 0 {
					next = encodeKeysetCursorAt(runCursor(runs[len(runs)-1], total), offset+len(runs))
				}
				out.NextCursor = &next
			}
			out.PreviousCursor = previousOffsetCursor(offset, limit)
		}
		c.JSON(http.StatusOK, out)
	}
}

func getDagRunHandler(repo DagRunRepository, versions DagVersionLister) gin.HandlerFunc {
	return func(c *gin.Context) {
		r, err := repo.GetDagRun(c.Request.Context(), tenantOf(c), c.Param("dag_id"), c.Param("dag_run_id"))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		dto := toDagRunDTO(r)
		pinnedDagVersions(c, versions).name(&dto, r)
		c.JSON(http.StatusOK, dto)
	}
}

// pinnedVersions resolves runs to the registered versions they are pinned to,
// by label. The Airflow 3.3 Clear dialogs read a run's dag_versions: an empty
// list means "carried over from Airflow 2", which forces and locks the "Run
// with latest bundle version" control. A run whose label no longer resolves
// keeps the empty list.
type pinnedVersions struct {
	dagID   string
	byLabel map[string]domain.DagVersion
	// newest is the DAG's newest version, nil when it lists none.
	newest *domain.DagVersion
}

// pinnedDagVersions reads the DAG's versions once, for one run or a page of them.
func pinnedDagVersions(c *gin.Context, versions DagVersionLister) pinnedVersions {
	return pinnedDagVersionsOf(c.Request.Context(), tenantOf(c), c.Param("dag_id"), versions)
}

// pinnedDagVersionsOf is pinnedDagVersions for a read that runs outside the
// request, such as the shared read of a cached grid (#2737).
func pinnedDagVersionsOf(ctx context.Context, tenant, dagID string, versions DagVersionLister) pinnedVersions {
	p := pinnedVersions{dagID: dagID}
	if versions == nil {
		return p
	}
	vs, err := versions.ListDagVersions(ctx, tenant, p.dagID)
	if err != nil {
		return p
	}
	p.byLabel = make(map[string]domain.DagVersion, len(vs))
	if len(vs) > 0 {
		p.newest = &vs[0] // ListDagVersions is newest-first.
	}
	for _, v := range vs {
		if best, ok := p.byLabel[v.Version]; !ok || v.VersionNumber > best.VersionNumber {
			p.byLabel[v.Version] = v
		}
	}
	return p
}

// name sets dto's dag_versions to the version run r is pinned to, when it resolves.
func (p pinnedVersions) name(dto *dagRunDTO, r domain.DagRun) {
	if r.Version == "" {
		return
	}
	if v, ok := p.byLabel[r.Version]; ok {
		dto.DagVersions = []any{toDagVersionDTO(p.dagID, v)}
	}
}

// applyDeclaredParams merges the DAG version's declared param defaults under the
// supplied conf (conf wins per key), validates each declared value against its
// JSON Schema, and returns the merged conf to persist. It returns ok=false with
// no change when the DAG declares no params (or the spec cannot be read): the
// trigger then proceeds with the raw conf, identical to a param-free DAG. On a
// schema violation it aborts the request with 400 and returns ok=false. Conf
// keys with no declared param are carried through unchanged (Airflow's
// dag_run_conf_overrides_params default).
func applyDeclaredParams(c *gin.Context, specs DagSpecReader, dagID string, conf map[string]json.RawMessage) (json.RawMessage, bool) {
	if specs == nil {
		return nil, false
	}
	spec, err := specs.GetCurrentSpec(c.Request.Context(), tenantOf(c), dagID)
	if errors.Is(err, ErrNotFound) {
		// No registered version yet: nothing to validate against; the create
		// path handles the missing DAG. Not a validation-skipping error.
		return nil, false
	}
	if err != nil {
		// A real spec-read failure must NOT silently skip param validation on a
		// DAG that may declare typed params: fail loud instead of fail open.
		// The read goes to storage, so the error is redacted like any other
		// (#961) and the cause is logged.
		AbortProblemCause(c, http.StatusInternalServerError, "internal error", detailInternal, err)
		return nil, false
	}
	if len(spec.Params) == 0 {
		return nil, false
	}
	merged := mergeParams(spec.Params, conf)
	if !validateMergedParams(c, spec.Params, merged) {
		return nil, false
	}
	out, merr := json.Marshal(merged)
	if merr != nil {
		AbortProblemCause(c, http.StatusInternalServerError, "internal error", detailInternal, merr)
		return nil, false
	}
	return out, true
}

// mergeParams overlays the supplied conf onto the declared param defaults (conf
// wins per key). A param with no default contributes nothing; undeclared conf
// keys are carried through.
func mergeParams(params map[string]domain.ParamSpec, conf map[string]json.RawMessage) map[string]json.RawMessage {
	merged := make(map[string]json.RawMessage, len(params)+len(conf))
	for name, p := range params {
		if len(p.Default) > 0 {
			merged[name] = p.Default
		}
	}
	for k, v := range conf {
		merged[k] = v
	}
	return merged
}

// validateMergedParams enforces required params (a declared param with no
// default must be supplied) and validates each declared value against its JSON
// Schema. It aborts the request with 400 on the first violation and returns
// false; true means the merged conf is valid to persist.
func validateMergedParams(c *gin.Context, params map[string]domain.ParamSpec, merged map[string]json.RawMessage) bool {
	for name, p := range params {
		if len(p.Default) != 0 {
			continue
		}
		if _, ok := merged[name]; !ok {
			AbortProblem(c, http.StatusBadRequest, "bad request",
				fmt.Sprintf("conf param %q is required (the DAG declares it with no default)", name))
			return false
		}
	}
	for name, p := range params {
		if len(p.Schema) == 0 || string(p.Schema) == "{}" {
			continue
		}
		val, present := merged[name]
		if !present {
			continue
		}
		if verr := validateParamValue(p.Schema, val); verr != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request",
				fmt.Sprintf("conf param %q: %s", name, verr.Error()))
			return false
		}
	}
	return true
}

// validateParamValue checks one conf value against a param's JSON Schema,
// returning an error describing the first violation.
func validateParamValue(schema, value json.RawMessage) error {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schema))
	if err != nil {
		return fmt.Errorf("parsing schema: %w", err)
	}
	comp := domain.NewTenantSchemaCompiler()
	loc := domain.TenantSchemaURL("param_schema.json")
	if aerr := comp.AddResource(loc, doc); aerr != nil {
		return fmt.Errorf("loading schema: %w", aerr)
	}
	compiled, err := comp.Compile(loc)
	if err != nil {
		return fmt.Errorf("compiling schema: %w", err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(value))
	if err != nil {
		return fmt.Errorf("value is not valid JSON: %w", err)
	}
	return compiled.Validate(inst)
}

func createDagRunHandler(repo DagRunRepository, specs DagSpecReader, audit AuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body struct {
			DagRunID    string          `json:"dag_run_id"`
			LogicalDate *time.Time      `json:"logical_date"`
			Note        string          `json:"note"`
			Conf        json.RawMessage `json:"conf"`
		}
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		// conf becomes the run's params; it must be a JSON object so it maps to
		// keyed values, not an array or scalar. Absent conf leaves the run at the
		// persisted empty-object default.
		var conf map[string]json.RawMessage
		if len(body.Conf) > 0 {
			if err := json.Unmarshal(body.Conf, &conf); err != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request", "conf must be a JSON object: "+err.Error())
				return
			}
			// A JSON null unmarshals into a nil map without error; treat it as
			// absent so the run defaults to the empty object rather than
			// persisting a literal null (conf is contractually never null).
			if conf == nil {
				body.Conf = nil
			}
		}
		// Merge the DAG version's declared param defaults under the supplied conf
		// (conf wins per key), validate each declared value against its schema, and
		// persist the merged result so defaults are materialized into the run. A DAG
		// that declares no params (or no Specs reader wired) leaves conf untouched:
		// behavior identical to the pre-params conf pipeline.
		if merged, ok := applyDeclaredParams(c, specs, c.Param("dag_id"), conf); ok {
			body.Conf = merged
		} else if c.IsAborted() {
			return
		}
		logical := time.Now().UTC()
		if body.LogicalDate != nil {
			logical = *body.LogicalDate
		}
		runID := body.DagRunID
		if runID != "" {
			// A caller-supplied run id becomes a path segment in the log sink.
			if err := domain.ValidateRunID(runID); err != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
				return
			}
		}
		if runID == "" {
			// Airflow-style identifier; also avoids an empty/duplicate run_id,
			// which dag_runs forbids via UNIQUE (dag_id, run_id).
			runID = "manual__" + logical.Format(time.RFC3339)
		}
		run := domain.DagRun{
			RunID:       runID,
			LogicalDate: logical,
			State:       domain.DagRunStateQueued,
			RunType:     "manual",
			QueuedAt:    time.Now().UTC(),
			Note:        body.Note,
			Conf:        body.Conf,
		}
		created, err := repo.CreateDagRun(c.Request.Context(), tenantOf(c), c.Param("dag_id"), run)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		// Audit the trigger (run-level: no task) with the acting user as owner.
		recordTaskAudit(c, audit, "dagrun."+run.RunType+".trigger", created.RunID, "", 0)
		// 200, as Airflow 3.3 and the OpenAPI spec answer a trigger (#2868).
		c.JSON(http.StatusOK, toDagRunDTO(created))
	}
}

func listTaskInstancesHandler(repo TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit, offset := pagination(c)
		if raw := c.Query("cursor"); raw != "" {
			// Task instances page by offset only, so the only cursors this
			// list issues are offset cursors.
			cur, err := decodeListCursor(raw)
			if err != nil || cur.Keyset != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request", errBadCursor.Error())
				return
			}
			offset = cur.Offset
		}
		states := c.QueryArray("state")
		if len(states) == 0 {
			states = c.QueryArray("states")
		}
		prefix := c.Query("task_id_prefix_pattern")
		pattern := c.Query("task_id_pattern")
		pool := c.Query("pool")
		filter := domain.TaskInstanceFilter{
			States:              states,
			TaskIDPrefixPattern: prefix,
			TaskIDPattern:       pattern,
			Pool:                pool,
			Limit:               limit,
			Offset:              offset,
		}
		// "~" wildcards "all runs"; the UI overview polls
		// dagRuns/~/taskInstances?state=failed for its failed tasks, served
		// across the DAG's runs (#1929). "~" for the DAG too is the Task
		// Instances page and the home dashboard's task counts, served across
		// every DAG of the tenant. A store without the query answers empty
		// (200) rather than 404, which would resolve "~" as a missing run.
		if c.Param("dag_run_id") == "~" {
			if c.Param("dag_id") == "~" {
				if lister, ok := repo.(TenantTaskInstanceLister); ok {
					listTenantTaskInstances(c, lister, versions, filter)
					return
				}
			} else if lister, ok := repo.(CrossRunTaskInstanceLister); ok {
				listCrossRunTaskInstances(c, lister, versions, filter)
				return
			}
			c.JSON(http.StatusOK, taskInstanceCollectionDTO{TaskInstances: []taskInstanceDTO{}, TotalEntries: 0})
			return
		}
		tis, total, err := repo.ListTaskInstancesWithFilter(c.Request.Context(), tenantOf(c), c.Param("dag_id"), c.Param("dag_run_id"), filter)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		// All instances in a run share the run-derived fields and DAG version, so
		// resolve them once rather than per task instance.
		logical, version := resolveRunContext(c, runs, versions)
		out := taskInstanceCollectionDTO{TaskInstances: make([]taskInstanceDTO, 0, len(tis)), TotalEntries: total}
		for _, ti := range tis {
			dto := toTaskInstanceDTO(ti)
			dto.LogicalDate, dto.RunAfter, dto.DagVersion = logical, logical, version
			out.TaskInstances = append(out.TaskInstances, dto)
		}
		setPaginationLinks(c, total, limit, offset)
		if cursorMode(c) {
			if len(tis) > 0 && offset+len(tis) < total {
				next := encodeOffsetCursor(offset + len(tis))
				out.NextCursor = &next
			}
			out.PreviousCursor = previousOffsetCursor(offset, limit)
		}
		c.JSON(http.StatusOK, out)
	}
}

// markStateRequest is the body of the task instance PATCH: the state of the
// mark-success/failed action, the note of the note editor, or both.
type markStateRequest struct {
	NewState string          `json:"new_state"`
	Note     json.RawMessage `json:"note"`
}

// patchTaskInstanceHandler implements the UI's mark-success/failed PATCH on
// .../taskInstances/{task_id}[/{map_index}][/dry_run]. The catch-all action is
// the trailing path after the task_id; a "dry_run" segment previews without
// changing state. It returns the (would-be) updated task instance as a
// one-entry collection, the affected set Airflow answers with.
func patchTaskInstanceHandler(repo TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister, audit AuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		// #271 diagnostic: timing the mark-state mutation so we can prove the
		// backend write is instant when the user reports "marking a task as
		// failed takes forever". The wall-clock here is the server's share
		// of the latency; anything slower than ~50ms here is a real server
		// regression, while anything beyond that on the UX side belongs to
		// the SPA's cache invalidation (see #271 update).
		t0 := time.Now()
		action := strings.Trim(c.Param("action"), "/")
		// The task state store PATCH shares this catch-all; it must never
		// reach the mark below.
		if taskStateStoreAction(action) {
			abortNotAvailable(c, featureStateStore)
			return
		}
		if action == "xcomEntries" || strings.HasPrefix(action, "xcomEntries/") {
			abortNotAvailable(c, featureUpdateXCom)
			return
		}
		dryRun := action == "dry_run" || strings.HasSuffix(action, "/dry_run")
		patch, ok := readTaskInstancePatch(c)
		if !ok {
			return
		}
		dagID, runID, taskID := c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id")
		if refuseDagCallbackTaskID(c, taskID) {
			return
		}
		if !dryRun && !applyTaskInstancePatch(c, repo, action, patch) {
			return
		}
		writeMs := time.Since(t0).Milliseconds()
		dto, ok := findTaskInstanceDTO(c, repo, runs, versions, runID, taskID)
		if !ok {
			AbortProblem(c, http.StatusNotFound, "not found", "task instance not found")
			return
		}
		// A dry run lists the affected instance in its current state, as
		// Airflow 3.3 does (the Mark-as dialog names the target itself).
		if !dryRun && patch.setState {
			recordTaskAudit(c, audit, "taskinstance.mark."+patch.state, runID, taskID, dto.TryNumber)
		}
		slog.Info("PATCH /taskInstances mark-state",
			"tenant", logSafe(tenantOf(c)), "dag", logSafe(dagID), "run", logSafe(runID), "task", logSafe(taskID),
			"new_state", logSafe(patch.state), "dry_run", dryRun,
			"write_ms", writeMs, "total_ms", time.Since(t0).Milliseconds())
		// Airflow declares TaskInstanceCollectionResponse for the PATCH and its
		// dry_run (the affected set). The 3.3 UI's Mark-as dialog reads
		// task_instances.length from the preview, so a bare instance crashed it.
		c.JSON(http.StatusOK, taskInstanceCollectionDTO{TaskInstances: []taskInstanceDTO{dto}, TotalEntries: 1})
	}
}

// taskInstancePatch is what a task instance PATCH asks to write: the state,
// the note or both.
type taskInstancePatch struct {
	setState bool
	state    string
	setNote  bool
	note     *string
}

// readTaskInstancePatch reads and validates the body and update_mask of a
// task instance PATCH, reporting false when it already answered with an
// error. A body with no note is a state write, so it needs a valid new_state.
func readTaskInstancePatch(c *gin.Context) (taskInstancePatch, bool) {
	var body markStateRequest
	if err := c.ShouldBindJSON(&body); err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return taskInstancePatch{}, false
	}
	note, hasNote, err := optionalNote(body.Note)
	if err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return taskInstancePatch{}, false
	}
	mask := updateMask(c)
	p := taskInstancePatch{
		setState: (body.NewState != "" || !hasNote) && mask.allows("new_state"),
		state:    body.NewState,
		setNote:  hasNote && mask.allows("note"),
		note:     note,
	}
	if p.setState && !validMarkState(p.state) {
		AbortProblem(c, http.StatusBadRequest, "bad request", "new_state must be success, failed, or skipped")
		return taskInstancePatch{}, false
	}
	return p, true
}

// applyTaskInstancePatch writes what a task instance PATCH asked for, the
// state, the note or both, reporting false when it already answered with an
// error. The note goes to the map index the path or the map_index query names,
// or to every map index when neither does, as the state write does.
func applyTaskInstancePatch(c *gin.Context, repo TaskInstanceRepository, action string, p taskInstancePatch) bool {
	ctx, tenant := c.Request.Context(), tenantOf(c)
	dagID, runID, taskID := c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id")
	if p.setState {
		if err := repo.SetTaskInstanceState(ctx, tenant, dagID, runID, taskID, p.state); err != nil {
			handleRepoError(c, err)
			return false
		}
	}
	if p.setNote {
		mapIndex, err := patchMapIndex(c, action)
		if err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return false
		}
		if err := repo.SetTaskInstanceNote(ctx, tenant, dagID, runID, taskID, mapIndex, p.note); err != nil {
			handleRepoError(c, err)
			return false
		}
	}
	return true
}

// patchMapIndex is the map index a task instance PATCH names, in its path
// (.../{task_id}/{map_index}) or, as the 3.3 SPA sends it, in the map_index
// query parameter; nil when it names none. A map index that is not a number
// is an error, so a typo never widens the write to every map index.
func patchMapIndex(c *gin.Context, action string) (mapIndex *int, err error) {
	raw := strings.TrimSuffix(action, "/dry_run")
	if raw == "" || raw == "dry_run" {
		raw = c.Query("map_index")
	}
	if raw == "" {
		return mapIndex, err // none named: every map index
	}
	n, aerr := strconv.Atoi(raw)
	if aerr != nil {
		return nil, fmt.Errorf("map_index must be an integer, got %q", raw)
	}
	return &n, nil
}

// validMarkState reports whether s is a state the UI may set a task to directly.
func validMarkState(s string) bool {
	return s == string(domain.TaskStateSuccess) || s == string(domain.TaskStateFailed) || s == string(domain.TaskStateSkipped)
}

// findTaskInstanceDTO loads one task instance (map_index -1) for the run, enriched.
func findTaskInstanceDTO(c *gin.Context, repo TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister, runID, taskID string) (taskInstanceDTO, bool) {
	tis, _, err := repo.ListTaskInstances(c.Request.Context(), tenantOf(c), c.Param("dag_id"), runID, 1000, 0)
	if err != nil {
		return taskInstanceDTO{}, false
	}
	for _, ti := range tis {
		if ti.TaskID == taskID {
			dto := toTaskInstanceDTO(ti)
			enrichTaskInstance(c, &dto, runs, versions)
			return dto, true
		}
	}
	return taskInstanceDTO{}, false
}

// taskInstanceActionHandler dispatches the catch-all under
// /taskInstances/{task_id}/* : "logs/{try}" streams the attempt's logs, while a
// bare "{map_index}" returns the single task instance (TaskInstanceResponse).
func taskInstanceActionHandler(tasks TaskInstanceRepository, logs LogReader, xcoms XComReader, runs DagRunRepository, versions DagVersionLister, specs DagSpecReader, ephemeralLogs bool, externalLog string, taskState TaskStateStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		action := strings.Trim(c.Param("action"), "/")
		if try, ok := strings.CutPrefix(action, "externalLogUrl/"); ok {
			serveExternalLogURL(c, externalLog, try)
			return
		}
		if rest, ok := strings.CutPrefix(action, "logs/"); ok {
			try, err := strconv.Atoi(rest)
			if err != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request", "try_number must be an integer")
				return
			}
			serveLogs(c, logs, tasks, try, ephemeralLogs)
			return
		}
		if serveXComAction(c, xcoms, action) {
			return
		}
		if taskStateStoreAction(action) {
			serveTaskStateStore(c, taskState, action)
			return
		}
		if action == "links" {
			// The task Details view reads g.extra_links and calls Object.keys on it,
			// so the response must carry an extra_links object (a bare {} or a 400
			// crashes the view). We serve the operator's UI deep-link buttons from the
			// "_extra_links" XCom the agent stored (#375); empty when the task exposed
			// none or the store has no entry.
			serveExtraLinks(c, xcoms)
			return
		}
		// The SPA also addresses sub-resources under an explicit map_index, e.g.
		// "{map_index}/tries", the attempts list for one instance, requested right
		// after a Clear (captured live from the 3.2 UI). The leading integer is the
		// map_index (-1 for the single unmapped instance); route the sub-resource.
		// TODO(#103): serveTaskTries ignores the map_index. Correct while tasks
		// are unmapped (map_index always -1); filter by map_index before dynamic
		// task mapping lands.
		if serveTaskSubresource(c, tasks, runs, versions, withoutMapIndex(action)) {
			return
		}
		if action == "" {
			// A bare path is the single (unmapped) instance.
			serveSingleTaskInstance(c, tasks, runs, versions, specs, -1)
			return
		}
		mapIndex, err := strconv.Atoi(action)
		if err != nil {
			// Not a map_index and not a known sub-resource. Say so honestly: the old
			// "map_index must be an integer" 400 was misleading for an action that
			// was never a map_index (e.g. a sub-resource the UI added).
			AbortProblem(c, http.StatusNotFound, "not found",
				fmt.Sprintf("unsupported task instance action %q", action))
			return
		}
		serveSingleTaskInstance(c, tasks, runs, versions, specs, mapIndex)
	}
}

// withoutMapIndex drops a leading "{map_index}/" from a task instance
// sub-resource path; any other action comes back unchanged.
func withoutMapIndex(action string) string {
	if slash := strings.IndexByte(action, '/'); slash > 0 {
		if _, err := strconv.Atoi(action[:slash]); err == nil {
			return action[slash+1:]
		}
	}
	return action
}

// serveTaskSubresource answers the attempts list ("tries", "tries/{n}") and
// the blocking dependencies ("dependencies") of a task instance, and reports
// whether sub was one of them. The dependencies are Airflow's "Dependencies
// blocking this task" panel, polled by every task instance page: Dexaflow
// does not report blocking reasons yet, so the list is empty, which the SPA
// shows as no panel.
func serveTaskSubresource(c *gin.Context, tasks TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister, sub string) bool {
	switch {
	case sub == "tries" || strings.HasPrefix(sub, "tries/"):
		serveTaskTries(c, tasks, runs, versions, strings.TrimPrefix(sub, "tries"))
	case sub == "dependencies":
		c.JSON(http.StatusOK, gin.H{"dependencies": []any{}})
	default:
		return false
	}
	return true
}

// serveXComAction answers the xcomEntries list and value reads of the task
// instance catch-all, and reports whether action was one of them.
func serveXComAction(c *gin.Context, xcoms XComReader, action string) bool {
	if xcoms == nil {
		return false
	}
	if action == "xcomEntries" {
		if lister, ok := xcoms.(TenantXComLister); ok && anyXComWildcard(c) {
			serveTenantXComEntries(c, lister)
			return true
		}
		serveXComEntries(c, xcoms)
		return true
	}
	if key, ok := strings.CutPrefix(action, "xcomEntries/"); ok {
		serveXComValue(c, xcoms, key)
		return true
	}
	return false
}

// serveSingleTaskInstance returns one task instance (TaskInstanceResponse) by
// map_index, enriched with run-derived fields and the spec's rendered_fields.
func serveSingleTaskInstance(c *gin.Context, tasks TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister, specs DagSpecReader, mapIndex int) {
	tis, _, err := tasks.ListTaskInstances(c.Request.Context(), tenantOf(c),
		c.Param("dag_id"), c.Param("dag_run_id"), 1000, 0)
	if err != nil {
		handleRepoError(c, err)
		return
	}
	for _, ti := range tis {
		if ti.TaskID != c.Param("task_id") || ti.MapIndex != mapIndex {
			continue
		}
		dto := toTaskInstanceDTO(ti)
		enrichTaskInstance(c, &dto, runs, versions)
		// Populate rendered_fields from the spec of the version the run ran, so
		// the Rendered Templates tab shows the fields this attempt used.
		if spec, ok := taskInstanceSpec(c, specs, dto.DagVersion); ok {
			dto.RenderedFields = renderedFieldsFor(spec, ti.TaskID)
		}
		c.JSON(http.StatusOK, dto)
		return
	}
	AbortProblem(c, http.StatusNotFound, "not found", "task instance not found")
}

// taskInstanceSpec is the spec of the DAG version a task instance's run was
// created with (#2894). It falls back to the DAG's current spec when the run's
// version is unknown or the store cannot read old versions.
func taskInstanceSpec(c *gin.Context, specs DagSpecReader, dv *dagVersionDTO) (domain.DAGSpec, bool) {
	if specs == nil {
		return domain.DAGSpec{}, false
	}
	ctx, tenant, dagID := c.Request.Context(), tenantOf(c), c.Param("dag_id")
	if sources, ok := specs.(DagSourceReader); ok && dv != nil && dv.VersionNumber > 0 {
		if _, spec, err := sources.GetDagVersionSpec(ctx, tenant, dagID, dv.VersionNumber); err == nil {
			return spec, true
		}
	}
	spec, err := specs.GetCurrentSpec(ctx, tenant, dagID)
	return spec, err == nil
}

// enrichTaskInstance fills the run-derived fields (logical_date, run_after) and
// the DAG version object, so the task panel shows them rather than null.
func enrichTaskInstance(c *gin.Context, dto *taskInstanceDTO, runs DagRunRepository, versions DagVersionLister) {
	logical, version := resolveRunContext(c, runs, versions)
	dto.LogicalDate, dto.RunAfter, dto.DagVersion = logical, logical, version
}

// resolveRunContext looks up a run's logical date and its DAG version once,
// for sharing across the task instances of a single run. Either result is
// nil when the source repository is absent or the lookup fails.
func resolveRunContext(c *gin.Context, runs DagRunRepository, versions DagVersionLister) (*time.Time, *dagVersionDTO) {
	return resolveRunContextFor(c, runs, versions, c.Param("dag_run_id"))
}

// resolveRunContextFor is resolveRunContext for an explicit run id (clear posts
// the run in its body rather than the path).
func resolveRunContextFor(c *gin.Context, runs DagRunRepository, versions DagVersionLister, runID string) (*time.Time, *dagVersionDTO) {
	return resolveRunContextOf(c, runs, versions, c.Param("dag_id"), runID)
}

// resolveRunContextOf is resolveRunContextFor for an explicit DAG.
func resolveRunContextOf(c *gin.Context, runs DagRunRepository, versions DagVersionLister, dagID, runID string) (*time.Time, *dagVersionDTO) {
	var logical *time.Time
	var pinned string
	if runs != nil && runID != "" {
		if run, err := runs.GetDagRun(c.Request.Context(), tenantOf(c), dagID, runID); err == nil {
			logical = &run.LogicalDate
			pinned = run.Version
		}
	}
	return logical, runDagVersion(c, versions, dagID, pinned)
}

// runDagVersion is the dag_version of a run's task instances: the version the
// run is pinned to by label, complete as the dagVersions listing serves it.
// After a rollback that is not the DAG's newest version, and the UI's Code tab
// of a task instance opens on its version_number. A label that no longer
// resolves keeps the DAG's newest id and number with the run's label as
// bundle_version, and nil when the DAG lists no version.
//
// The bundle_version is always the RUN's pinned label, never the newest
// version's. The single-task clear dialog of the embedded Airflow 3.2 UI
// offers "Run with latest bundle version" when it computes (cQt) any of:
//
//	run.dag_versions is empty (the run's version is missing),
//	latest_dag_version.version_number != dag_version.version_number
//	  and details.bundle_version is set,
//	details.bundle_version is set, dag_version.bundle_version is set,
//	  and the two differ,
//
// where details is the DAG's (bundle_version is its current label in
// Dexaflow) and dag_version is this one. A null bundle_version here hides
// the last case, and the newest version's label would make it compare the
// wrong version.
func runDagVersion(c *gin.Context, versions DagVersionLister, dagID, pinned string) *dagVersionDTO {
	return pinnedDagVersionsOf(c.Request.Context(), tenantOf(c), dagID, versions).version(pinned)
}

// version is runDagVersion over versions already read.
func (p pinnedVersions) version(pinned string) *dagVersionDTO {
	if p.newest == nil {
		return nil
	}
	if v, ok := p.byLabel[pinned]; ok && pinned != "" {
		dto := toDagVersionDTO(p.dagID, v)
		return &dto
	}
	return &dagVersionDTO{
		ID: p.newest.ID, VersionNumber: p.newest.VersionNumber, DagID: p.dagID,
		BundleName: "leoflow", BundleVersion: strPtrOrNil(pinned), CreatedAt: p.newest.CreatedAt, DagDisplayName: p.dagID,
	}
}

// serveTaskTries answers the task try-history endpoints the UI's task Details
// tab reads: "tries" returns the collection of attempts for the task, and
// "tries/{n}" (suffix "/{n}") returns a single attempt by try_number.
//
// Returns one entry per attempt: the current task_instances row plus every
// archived task_instance_history row for the same (run, task), oldest first.
// The UI renders one navigable tab per entry; clicking a tab loads the
// matching <try_number>.log via the separate logs endpoint (Lima bug #241).
func serveTaskTries(c *gin.Context, tasks TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister, suffix string) {
	tis, err := tasks.ListTaskInstanceAttempts(c.Request.Context(), tenantOf(c),
		c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id"))
	if err != nil {
		handleRepoError(c, err)
		return
	}
	matches := make([]taskInstanceDTO, 0, len(tis))
	for _, ti := range tis {
		dto := toTaskInstanceDTO(ti)
		enrichTaskInstance(c, &dto, runs, versions)
		matches = append(matches, dto)
	}
	if single := strings.TrimPrefix(suffix, "/"); single != "" {
		if len(matches) == 0 {
			AbortProblem(c, http.StatusNotFound, "not found", "task instance not found")
			return
		}
		// Match by try_number when parseable; fall back to the latest attempt so
		// a malformed suffix doesn't 404 (the UI sometimes lazily polls).
		if n, perr := strconv.Atoi(single); perr == nil {
			for _, m := range matches {
				if m.TryNumber == n {
					c.JSON(http.StatusOK, m)
					return
				}
			}
		}
		c.JSON(http.StatusOK, matches[len(matches)-1])
		return
	}
	c.JSON(http.StatusOK, taskInstanceCollectionDTO{TaskInstances: matches, TotalEntries: len(matches)})
}

// notConfigured answers a route whose store this server was built without:
// the feature exists in Dexaflow, this server just has nothing behind it.
func notConfigured(feature string) gin.HandlerFunc {
	return func(c *gin.Context) {
		AbortProblem(c, http.StatusNotImplemented, "not implemented", feature+" is not configured on this server")
	}
}

// registerResources mounts the /api/v2 resource routes whose repositories are
// configured. Routes for nil repositories are omitted.
func registerResources(r gin.IRouter, deps Dependencies) {
	if deps.Stores.Dags != nil {
		g := r.Group("/api/v2/dags")
		g.GET("", RequireDeployRead(), listDagsHandler(deps.Stores.Dags))
		g.GET("/:dag_id", RequireDeployRead(), getDagHandler(deps.Stores.Dags))
		g.GET("/:dag_id/details", RequireDeployRead(), dagDetailsHandler(deps.Stores.Dags, deps.Stores.DagVersions, deps.Stores.Specs, deps.Stores.Favorites))
		// Pause and unpause are run control (ADR 0067). A change that lets this
		// route set more than is_paused must revisit its scope.
		g.PATCH("/:dag_id", RequireScopedPermission("write", "dag", auth.ScopeRun), patchDagHandler(deps.Stores.Dags))
		g.DELETE("/:dag_id", RequireUndeployPermission(deps.Issuers.DeployViaIssuer), deleteDagHandler(deps.Stores.Dags, deps.Stores.Audit))
	}
	if deps.Stores.DagRuns != nil {
		g := r.Group("/api/v2/dags/:dag_id/dagRuns")
		g.GET("", RequirePermission("read", "dag_run"), listDagRunsHandler(deps.Stores.DagRuns, deps.Stores.DagVersions))
		g.POST("", RequireScopedPermission("execute", "dag", auth.ScopeRun), createDagRunHandler(deps.Stores.DagRuns, deps.Stores.Specs, deps.Stores.Audit))
		g.GET("/:dag_run_id", RequirePermission("read", "dag_run"), getDagRunHandler(deps.Stores.DagRuns, deps.Stores.DagVersions))
		g.PATCH("/:dag_run_id", RequireScopedPermission("write", "dag_run", auth.ScopeRun), patchDagRunHandler(deps.Stores.DagRuns, deps.Stores.Audit))
		g.DELETE("/:dag_run_id", RequirePermission("write", "dag_run"), deleteDagRunHandler(deps.Stores.DagRuns, deps.Stores.Audit))
	}
	if deps.Stores.Tasks != nil {
		r.GET("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances",
			RequirePermission("read", "task_instance"), listTaskInstancesHandler(deps.Stores.Tasks, deps.Stores.DagRuns, deps.Stores.DagVersions))
		// The "logs/:try_number" and ":map_index" routes share the :task_id
		// parent; gin cannot mix a static and a wildcard child there, so one
		// catch-all dispatches both (single task instance vs its logs). The
		// bare-path twin is registered next to it (#291): the Airflow SPA
		// fetches `/taskInstances/:task_id` (no trailing slash) and gin's
		// auto-redirect would otherwise emit a 301 with no Cache-Control
		// header, leaving a cacheable hop the browser can short-circuit. With
		// RedirectTrailingSlash disabled in server.go and both routes
		// registered, every hit reaches the handler through the no-store
		// middleware.
		actionH := taskInstanceActionHandler(deps.Stores.Tasks, deps.Stores.Logs, deps.Stores.Xcoms, deps.Stores.DagRuns, deps.Stores.DagVersions, deps.Stores.Specs, deps.Stores.EphemeralLogs, deps.UI.ExternalLogURL, deps.Stores.TaskState)
		r.GET("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id",
			RequirePermission("read", "task_instance"), actionH)
		r.GET("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/*action",
			RequirePermission("read", "task_instance"), actionH)
		// Mark-success/failed: PATCH the task instance. The UI hits both the bare
		// path and one carrying optional /{map_index} and /dry_run segments.
		patchTI := patchTaskInstanceHandler(deps.Stores.Tasks, deps.Stores.DagRuns, deps.Stores.DagVersions, deps.Stores.Audit)
		r.PATCH("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id", RequireScopedPermission("write", "task_instance", auth.ScopeRun), patchTI)
		r.PATCH("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/*action", RequireScopedPermission("write", "task_instance", auth.ScopeRun), patchTI)
		r.POST("/api/v2/dags/:dag_id/clearTaskInstances",
			RequireScopedPermission("write", "task_instance", auth.ScopeRun), clearTaskInstancesHandler(deps.Stores.Tasks, deps.Stores.DagRuns, deps.Stores.DagVersions, deps.Stores.Specs, deps.Stores.Audit))
		if deps.Stores.DagRuns != nil {
			r.POST("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/clear",
				RequireScopedPermission("write", "task_instance", auth.ScopeRun), clearDagRunHandler(deps.Stores.Tasks, deps.Stores.DagRuns, deps.Stores.DagVersions, deps.Stores.Specs, deps.Stores.Audit))
		}
	}
	if deps.Stores.Versions != nil {
		admission := specAdmission{
			unit:               unitGate{deps.Execution.ResourceUnit, deps.Execution.UnitMisfits, deps.Observability.Logger},
			digest:             digestGate{deps.Execution.RequireDigest, deps.Execution.UnpinnedImages, deps.Observability.Logger},
			sourceModeImage:    deps.Execution.SourceModeImage,
			sourceModePrevious: deps.Execution.SourceModePrevious,
			sourcePackages:     deps.Execution.SourcePackages,
			policy:             deps.Execution.ExecutionPolicy,
			secretScoping:      deps.Execution.SecretScoping,
			maxBody:            registerBodyLimit(deps.Server.MaxUploadBodyBytes),
		}
		execution := executionReporter{policy: deps.Execution.WarmPolicy, pools: deps.Execution.WarmPools, absent: deps.Execution.WarmWorkersAbsent}
		r.POST("/api/v2/dags/:dag_id/versions", RequireDeployPermission(deps.Issuers.DeployViaIssuer), registerVersionHandler(deps.Stores.Versions, admission, execution))
		// The dry run of a register (#1705): the same permission and scope,
		// so it answers a deploy what the register would.
		r.POST("/api/v2/dags/:dag_id/versions/dry_run", RequireDeployPermission(deps.Issuers.DeployViaIssuer), dryRunVersionHandler(deps.Stores.Versions, admission, execution,
			taskPodReporter{settings: deps.Execution.TaskPods, logger: deps.Observability.Logger}))
		// Making a registered version live again is a deploy decision: the same
		// permission and scope as registering one (#1702).
		r.PUT("/api/v2/dags/:dag_id/currentVersion", RequireDeployPermission(deps.Issuers.DeployViaIssuer), setCurrentVersionHandler(deps.Stores.Versions, admission))
	}
	if deps.Stores.Xcoms != nil {
		r.GET("/api/v2/xcoms/:dag_id/:dag_run_id/:task_id/:key", RequirePermission("read", "xcom"), xcomHandler(deps.Stores.Xcoms))
	} else {
		r.GET("/api/v2/xcoms/:dag_id/:dag_run_id/:task_id/:key", RequirePermission("read", "xcom"), notConfigured("XCom retrieval"))
	}
}
