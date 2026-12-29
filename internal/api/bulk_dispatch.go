package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// itemRequests replays each item of a bulk call on the route that serves the
// item alone (#2909): a bulk mark of runs is one PATCH of each run, a bulk
// delete one DELETE of each, a bulk clear one clear of each. Each goes through
// the whole engine with the caller's own credentials, so it meets the same
// authentication, role, scope, DAG limit, tenant, request limits and audit as
// the single action, and a bulk call can never do what the caller could not
// do one item at a time.
type itemRequests struct {
	engine http.Handler
}

// itemResult is the answer of one replayed item.
type itemResult struct {
	status int
	body   []byte
}

// ok reports whether the item was applied.
func (r itemResult) ok() bool {
	return r.status >= http.StatusOK && r.status < http.StatusMultipleChoices
}

// detail is what the item's refusal says: its problem detail, or its title,
// or the status text when the body carries neither.
func (r itemResult) detail() string {
	var p Problem
	if json.Unmarshal(r.body, &p) == nil {
		if p.Detail != "" {
			return p.Detail
		}
		if p.Title != "" {
			return p.Title
		}
	}
	return http.StatusText(r.status)
}

// itemError is the result entry Airflow's bulk services report for an item
// that was refused.
func (r itemResult) itemError() map[string]any {
	return map[string]any{"error": r.detail(), "status_code": r.status}
}

// itemRequestKey marks a replayed item's context, so a bulk route reached
// from one refuses instead of fanning out again.
type itemRequestKey struct{}

// isItemRequest reports whether the request is an item a bulk call replayed.
func isItemRequest(c *gin.Context) bool {
	return c.Request.Context().Value(itemRequestKey{}) != nil
}

// refuseNestedBulk answers 400 when a bulk route is reached from an item of
// another bulk call, reporting whether it did. No item route is a bulk one,
// so this only guards against a future route that would be.
func refuseNestedBulk(c *gin.Context) bool {
	if !isItemRequest(c) {
		return false
	}
	AbortProblem(c, http.StatusBadRequest, "bad request", "a bulk action cannot be part of another bulk action")
	return true
}

// itemPath joins escaped path segments under /api/v2, so an id with a space,
// a colon or a plus reaches its route as the id it is.
func itemPath(segments ...string) string {
	var b strings.Builder
	b.WriteString("/api/v2")
	for _, s := range segments {
		b.WriteByte('/')
		b.WriteString(url.PathEscape(s))
	}
	return b.String()
}

// do replays one item: method on path (built by itemPath) with query and a
// JSON body (none when body is nil), carrying the caller's headers.
func (ir itemRequests) do(c *gin.Context, method, path string, query url.Values, body any) itemResult {
	var payload []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return itemResult{status: http.StatusInternalServerError, body: problemBody("could not encode the item")}
		}
		payload = b
	}
	target, err := url.Parse(path)
	if err != nil {
		return itemResult{status: http.StatusBadRequest, body: problemBody("the item's identifiers do not form a valid path")}
	}
	target.RawQuery = query.Encode()
	ctx := context.WithValue(c.Request.Context(), itemRequestKey{}, true)
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(payload))
	if err != nil {
		return itemResult{status: http.StatusBadRequest, body: problemBody("the item's identifiers do not form a valid path")}
	}
	req.Header = c.Request.Header.Clone()
	req.Header.Del("Content-Length")
	req.Header.Del("Accept-Encoding") // the item's answer is read here, never compressed
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	} else {
		req.Header.Del("Content-Type")
	}
	req.Host = c.Request.Host
	req.RemoteAddr = c.Request.RemoteAddr
	rec := &itemRecorder{header: http.Header{}, status: http.StatusOK}
	ir.engine.ServeHTTP(rec, req)
	return itemResult{status: rec.status, body: rec.body.Bytes()}
}

// problemBody is the JSON of a problem with detail, for an item refused
// before it reached its route.
func problemBody(detail string) []byte {
	b, err := json.Marshal(Problem{Type: "about:blank", Title: "bad request", Detail: detail})
	if err != nil {
		return nil
	}
	return b
}

// itemRecorder is the http.ResponseWriter an item answers into.
type itemRecorder struct {
	header      http.Header
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

// Header returns the item's response headers.
func (r *itemRecorder) Header() http.Header { return r.header }

// WriteHeader records the item's status.
func (r *itemRecorder) WriteHeader(status int) {
	if r.wroteHeader {
		return
	}
	r.status, r.wroteHeader = status, true
}

// Write records the item's body.
func (r *itemRecorder) Write(b []byte) (int, error) {
	r.wroteHeader = true
	return r.body.Write(b)
}

// registerBulkActions mounts the bulk actions of the runs and task instances
// lists and the task instance delete (#2909). Each needs the store its
// single routes need; without it the route answers 501, as before.
func registerBulkActions(r *gin.Engine, deps Dependencies) {
	items := itemRequests{engine: r}
	runs, tasks := deps.Stores.DagRuns, deps.Stores.Tasks
	if runs != nil {
		// "Mark Dag Runs as..." and "Delete Dag Runs": every run takes its own
		// PATCH or DELETE, which check the caller's rights on it again.
		r.PATCH("/api/v2/dags/:dag_id/dagRuns", RequireScopedPermission("write", "dag_run", auth.ScopeRun), bulkDagRunsHandler(items, runs))
	} else {
		r.PATCH("/api/v2/dags/:dag_id/dagRuns", notAvailable(featureBulkRuns))
	}
	if runs != nil && tasks != nil {
		r.POST("/api/v2/dags/:dag_id/clearDagRuns", RequireScopedPermission("write", "task_instance", auth.ScopeRun), clearDagRunsHandler(items, runs))
	} else {
		r.POST("/api/v2/dags/:dag_id/clearDagRuns", notAvailable(featureBulkRuns))
	}
	if tasks != nil {
		r.PATCH("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances", RequireScopedPermission("write", "task_instance", auth.ScopeRun), bulkTaskInstancesHandler(items, tasks))
	} else {
		r.PATCH("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances", notAvailable(featureBulkTaskInstances))
	}
	if deleter, ok := tasks.(TaskInstanceDeleter); ok {
		r.DELETE("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id", RequirePermission("write", "task_instance"), deleteTaskInstanceHandler(deleter, deps.Stores.Audit))
	} else {
		r.DELETE("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id", notAvailable(featureDeleteTaskInstance))
	}
}
