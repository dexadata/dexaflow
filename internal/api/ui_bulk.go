package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"
)

// bulkBody is Airflow's BulkBody: the request of PATCH /api/v2/variables and
// PATCH /api/v2/connections, which the Variables page's Import dialog and the
// bulk delete of both pages send (#2909).
type bulkBody struct {
	Actions []bulkAction `json:"actions"`
}

// bulkAction is one create, update or delete action of a bulkBody. A delete
// names its entities by key, or by an object carrying the key.
type bulkAction struct {
	Action               string            `json:"action"`
	Entities             []json.RawMessage `json:"entities"`
	ActionOnExistence    string            `json:"action_on_existence"`
	ActionOnNonExistence string            `json:"action_on_non_existence"`
	UpdateMask           []string          `json:"update_mask"`
}

// bulkActionResult is Airflow's BulkActionResponse: the keys an action
// applied and the errors it met.
type bulkActionResult struct {
	Success []string         `json:"success"`
	Errors  []map[string]any `json:"errors"`
}

// bulkResponse is Airflow's BulkResponse; an action kind the request did not
// name is null.
type bulkResponse struct {
	Create *bulkActionResult `json:"create"`
	Update *bulkActionResult `json:"update"`
	Delete *bulkActionResult `json:"delete"`
}

// bulkResource is what a bulk endpoint needs from one kind of resource. Every
// write goes through the same path as its single-resource route, so masked
// secrets, encryption and the audit log behave the same.
type bulkResource struct {
	noun     string // "variables", "connections": named in error messages
	keyField string // the entity field holding the key: "key", "connection_id"
	idName   string // how messages name the keys: "keys", "connection_ids"
	exists   func(c *gin.Context, key string) (bool, error)
	create   func(c *gin.Context, entity json.RawMessage) error
	update   func(c *gin.Context, entity json.RawMessage, mask fieldMask) error
	delete   func(c *gin.Context, key string) error
}

// bulkHandler applies a bulkBody as Airflow's BulkService does: actions run
// in order, and an action whose existence rule fails ("fail", the default)
// applies none of its entities and reports one error with the status Airflow
// gives (409 for existing keys on create, 404 for missing ones on update and
// delete). "skip" leaves those entities out; "overwrite" lets a create replace
// an existing one.
func bulkHandler(res bulkResource) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body bulkBody
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		entities := 0
		for _, a := range body.Actions {
			entities += len(a.Entities)
		}
		if entities > maxListItems {
			AbortProblem(c, http.StatusBadRequest, "bad request", fmt.Sprintf("a bulk request takes at most %d entities", maxListItems))
			return
		}
		for _, a := range body.Actions {
			if a.Action != "create" && a.Action != "update" && a.Action != "delete" {
				AbortProblem(c, http.StatusBadRequest, "bad request",
					fmt.Sprintf("action must be create, update or delete, not %q", a.Action))
				return
			}
		}
		var out bulkResponse
		for _, a := range body.Actions {
			result := out.slot(a.Action)
			if err := res.apply(c, a, result); err != nil {
				handleRepoError(c, err)
				return
			}
		}
		c.JSON(http.StatusOK, out)
	}
}

// slot returns the result of an action kind, creating it on first use, so
// two actions of one kind share it as on Airflow.
func (r *bulkResponse) slot(action string) *bulkActionResult {
	field := map[string]**bulkActionResult{"create": &r.Create, "update": &r.Update, "delete": &r.Delete}[action]
	if *field == nil {
		*field = &bulkActionResult{Success: []string{}, Errors: []map[string]any{}}
	}
	return *field
}

// apply runs one action into result. It returns only an error of the store
// that is no answer for one entity, which fails the request.
func (res bulkResource) apply(c *gin.Context, a bulkAction, result *bulkActionResult) error {
	keys, bad := res.entityKeys(a)
	if bad != nil {
		// An entity without a key is this action's error, not the request's.
		result.Errors = append(result.Errors, map[string]any{"error": bad.Error(), "status_code": http.StatusBadRequest})
		return nil //nolint:nilerr // reported in the action's errors, as Airflow does
	}
	found := make(map[string]bool, len(keys))
	for _, key := range keys {
		ok, err := res.exists(c, key)
		if err != nil {
			return err
		}
		found[key] = ok
	}
	skip, refusal := res.existenceRule(a, keys, found)
	if refusal != nil {
		result.Errors = append(result.Errors, refusal)
		return nil
	}
	for i, key := range keys {
		// A skipped entity is an existing one on create, a missing one otherwise.
		if skip && found[key] == (a.Action == "create") {
			continue
		}
		if err := res.write(c, a, a.Entities[i], key); err != nil {
			result.Errors = append(result.Errors, map[string]any{"error": err.Error(), "status_code": bulkErrorStatus(err)})
			continue
		}
		result.Success = append(result.Success, key)
	}
	return nil
}

// entityKeys reads the key of every entity of the action.
func (res bulkResource) entityKeys(a bulkAction) ([]string, error) {
	keys := make([]string, len(a.Entities))
	for i, raw := range a.Entities {
		key, err := res.entityKey(raw, a.Action == "delete")
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	return keys, nil
}

// existenceRule applies the action's existence rule: whether it skips the
// entities the rule names, or the error that refuses the whole action.
func (res bulkResource) existenceRule(a bulkAction, keys []string, found map[string]bool) (skip bool, refusal map[string]any) {
	var existing, missing []string
	for _, key := range keys {
		if found[key] {
			existing = append(existing, key)
		} else {
			missing = append(missing, key)
		}
	}
	if a.Action == "create" {
		switch {
		case a.ActionOnExistence == "skip":
			return true, nil
		case a.ActionOnExistence == "overwrite" || len(existing) == 0:
			return false, nil
		default:
			return false, res.existenceError(existing, "already exist", http.StatusConflict)
		}
	}
	if a.ActionOnNonExistence == "skip" {
		return true, nil
	}
	if len(missing) > 0 {
		return false, res.existenceError(missing, "were not found", http.StatusNotFound)
	}
	return false, nil
}

// write applies one entity of the action.
func (res bulkResource) write(c *gin.Context, a bulkAction, entity json.RawMessage, key string) error {
	switch a.Action {
	case "create":
		return res.create(c, entity)
	case "update":
		return res.update(c, entity, fieldMask(a.UpdateMask))
	default:
		return res.delete(c, key)
	}
}

// entityKey reads the key of an entity: its keyField, or, for a delete, the
// entity itself when it is a plain string.
func (res bulkResource) entityKey(raw json.RawMessage, bare bool) (string, error) {
	var key string
	if bare && json.Unmarshal(raw, &key) == nil && key != "" {
		return key, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err == nil {
		if json.Unmarshal(obj[res.keyField], &key) == nil && key != "" {
			return key, nil
		}
	}
	return "", fmt.Errorf("every entity needs a %s", res.keyField)
}

// existenceError is the error Airflow reports when an action's existence rule
// fails, naming the keys in its own words.
func (res bulkResource) existenceError(keys []string, what string, status int) map[string]any {
	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	quoted := make([]string, len(sorted))
	for i, k := range sorted {
		quoted[i] = "'" + k + "'"
	}
	return map[string]any{
		"error":       fmt.Sprintf("The %s with these %s: {%s} %s.", res.noun, res.idName, strings.Join(quoted, ", "), what),
		"status_code": status,
	}
}

// bulkErrorStatus is the status an entity write error carries in the result.
func bulkErrorStatus(err error) int {
	var bad bulkEntityError
	var forbidden bulkEntityForbidden
	switch {
	case errors.As(err, &forbidden):
		return http.StatusForbidden
	case errors.As(err, &bad):
		return http.StatusBadRequest
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
	}
}

// bulkEntityError is an entity the bulk body cannot apply as sent.
type bulkEntityError string

func (e bulkEntityError) Error() string { return string(e) }

// bulkEntityForbidden is an entity the caller may not change, such as a DAG
// outside its credential's DAG limit (dag_ids, #2817).
type bulkEntityForbidden string

func (e bulkEntityForbidden) Error() string { return string(e) }
