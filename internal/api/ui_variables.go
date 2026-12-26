package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// VariableStore reads and writes Airflow-style Variables for the Admin UI.
type VariableStore interface {
	ListVariables(ctx context.Context, tenant string, limit, offset int) ([]domain.Variable, int, error)
	ListVariablesFiltered(ctx context.Context, tenant, pattern, prefixPattern string, limit, offset int) ([]domain.Variable, int, error)
	GetVariable(ctx context.Context, tenant, key string) (domain.Variable, error)
	SetVariablePatch(ctx context.Context, tenant string, p domain.VariablePatch) error
	DeleteVariable(ctx context.Context, tenant, key string) error
}

// sensitiveKeyParts mark a variable whose value is masked in API responses, so
// secrets are not echoed back to the UI (mirrors Airflow's default).
var sensitiveKeyParts = []string{
	"secret", "password", "passwd", "passphrase", "token",
	"apikey", "api_key", "access_key", "private_key", "authorization", "credential",
	// keyfile covers a service-account JSON (BigQuery keyfile_dict / keyfile_json).
	"keyfile",
}

// isSensitiveKey reports whether a key name looks like it holds a secret, so its
// value is masked in API responses (variables and connection `extra`).
func isSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	for _, part := range sensitiveKeyParts {
		if strings.Contains(lower, part) {
			return true
		}
	}
	return false
}

// maskedValue returns the mask when the key looks sensitive, else the value.
func maskedValue(key, value string) string {
	if isSensitiveKey(key) {
		return secretMask
	}
	return value
}

// buildVariablePatch maps the tri-state variable body to a VariablePatch (#887),
// applying the masked round-trip rule: a value equal to the mask for a
// sensitive-looking key is treated as "unchanged". Because the `value` column is
// NOT NULL it cannot be preserved at the SQL layer, so "preserve" is resolved
// here to the stored value (available on update). On create there is nothing to
// preserve, so an absent or masked value becomes an explicit empty string (fail
// closed — never persist a literal mask as the real value). An explicit "" for a
// non-mask value always clears.
func buildVariablePatch(key string, value, desc *string, stored domain.Variable, isCreate bool) domain.VariablePatch {
	p := domain.VariablePatch{Key: key, Description: desc}
	switch {
	case value != nil && (!isSensitiveKey(key) || *value != secretMask):
		p.Value = value // explicit set (including "" to clear)
	case isCreate:
		empty := ""
		p.Value = &empty // nothing to preserve on create → empty
	default:
		v := stored.Value // update: absent or masked → preserve the stored value
		p.Value = &v
	}
	return p
}

// variableDTO is the Airflow 3.2.1 VariableResponse. is_encrypted reports whether
// the value is sealed at rest (variable_encryption, #507); there are no teams.
type variableDTO struct {
	Key         string  `json:"key"`
	Value       string  `json:"value"`
	Description *string `json:"description"`
	IsEncrypted bool    `json:"is_encrypted"`
	TeamName    *string `json:"team_name"`
	// ValueUnreadable marks a variable whose stored value no configured secret
	// key opens (#507); its value is masked. Omitted otherwise, so a readable
	// variable renders exactly as Airflow's VariableResponse.
	ValueUnreadable bool `json:"value_unreadable,omitempty"`
}

type variableCollectionDTO struct {
	Variables    []variableDTO `json:"variables"`
	TotalEntries int           `json:"total_entries"`
}

func toVariableDTO(v domain.Variable) variableDTO {
	value := maskedValue(v.Key, v.Value)
	if v.Unreadable {
		value = secretMask
	}
	return variableDTO{
		Key:             v.Key,
		Value:           value,
		Description:     strPtrOrNil(v.Description),
		IsEncrypted:     v.Encrypted,
		TeamName:        nil,
		ValueUnreadable: v.Unreadable,
	}
}

// listVariablesHandler implements GET /api/v2/variables.
func listVariablesHandler(store VariableStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit, offset := pagination(c)
		prefixPattern := c.Query("variable_key_prefix_pattern")
		pattern := c.Query("variable_key_pattern")
		vars, total, err := store.ListVariablesFiltered(c.Request.Context(), tenantOf(c), pattern, prefixPattern, limit, offset)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := variableCollectionDTO{Variables: make([]variableDTO, 0, len(vars)), TotalEntries: total}
		for _, v := range vars {
			out.Variables = append(out.Variables, toVariableDTO(v))
		}
		setPaginationLinks(c, total, limit, offset)
		c.JSON(http.StatusOK, out)
	}
}

// getVariableHandler implements GET /api/v2/variables/{variable_key}.
func getVariableHandler(store VariableStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		v, err := store.GetVariable(c.Request.Context(), tenantOf(c), c.Param("variable_key"))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, toVariableDTO(v))
	}
}

// createVariableHandler implements POST /api/v2/variables.
func createVariableHandler(store VariableStore, audit ResourceAuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body struct {
			Key         string  `json:"key"`
			Value       *string `json:"value"`
			Description *string `json:"description"`
		}
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		if body.Key == "" {
			AbortProblem(c, http.StatusBadRequest, "bad request", "key is required")
			return
		}
		if err := upsertVariable(c, store, audit, body.Key, body.Value, body.Description); err != nil {
			handleRepoError(c, err)
			return
		}
		dto, err := effectiveVariableDTO(c, store, body.Key)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusCreated, dto)
	}
}

// upsertVariable sets a variable, creating it when it does not exist, and
// records the write. POST is an upsert (`dexaflow variables set`), so it merges
// against any existing variable: a masked value for an existing sensitive key
// then preserves the stored value, exactly as on PATCH. A genuinely new key
// (not found) is a create, where a masked value has nothing to preserve, so it
// becomes empty (fail closed).
func upsertVariable(c *gin.Context, store VariableStore, audit ResourceAuditWriter, key string, value, desc *string) error {
	stored, gerr := store.GetVariable(c.Request.Context(), tenantOf(c), key)
	isCreate := errors.Is(gerr, ErrNotFound)
	if gerr != nil && !isCreate {
		return gerr
	}
	patch := buildVariablePatch(key, value, desc, stored, isCreate)
	if err := store.SetVariablePatch(c.Request.Context(), tenantOf(c), patch); err != nil {
		return err
	}
	action := "variable.update"
	if isCreate {
		action = "variable.create"
	}
	recordResourceAudit(c, audit, action, "variable", key,
		map[string]string{"fields": setFields(map[string]bool{"value": value != nil, "description": desc != nil})})
	return nil
}

// updateVariableHandler implements PATCH /api/v2/variables/{variable_key}.
func updateVariableHandler(store VariableStore, audit ResourceAuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := c.Param("variable_key")
		if _, gerr := store.GetVariable(c.Request.Context(), tenantOf(c), key); gerr != nil {
			handleRepoError(c, gerr)
			return
		}
		var body struct {
			Value       *string `json:"value"`
			Description *string `json:"description"`
		}
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		if err := patchVariable(c, store, audit, key, body.Value, body.Description, updateMask(c)); err != nil {
			handleRepoError(c, err)
			return
		}
		dto, err := effectiveVariableDTO(c, store, key)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, dto)
	}
}

// patchVariable updates an existing variable and records the write. A field
// outside the update mask keeps its stored value, as in Airflow: the edit form
// sends every field and names the changed ones.
func patchVariable(c *gin.Context, store VariableStore, audit ResourceAuditWriter, key string, value, desc *string, m fieldMask) error {
	stored, gerr := store.GetVariable(c.Request.Context(), tenantOf(c), key)
	if gerr != nil {
		return gerr
	}
	if !m.allows("value") {
		value = nil
	}
	if !m.allows("description") {
		desc = nil
	}
	patch := buildVariablePatch(key, value, desc, stored, false)
	if err := store.SetVariablePatch(c.Request.Context(), tenantOf(c), patch); err != nil {
		return err
	}
	recordResourceAudit(c, audit, "variable.update", "variable", key,
		map[string]string{"fields": setFields(map[string]bool{"value": value != nil, "description": desc != nil})})
	return nil
}

// variableBulkResource serves PATCH /api/v2/variables (#2909): the Variables
// page's Import dialog creates through it and its bulk delete deletes.
func variableBulkResource(store VariableStore, audit ResourceAuditWriter) bulkResource {
	return bulkResource{
		noun: "variables", keyField: "key", idName: "keys",
		exists: func(c *gin.Context, key string) (bool, error) {
			_, err := store.GetVariable(c.Request.Context(), tenantOf(c), key)
			if errors.Is(err, ErrNotFound) {
				return false, nil
			}
			return err == nil, err
		},
		create: func(c *gin.Context, raw json.RawMessage) error {
			key, value, desc, err := decodeBulkVariable(raw)
			if err != nil {
				return err
			}
			return upsertVariable(c, store, audit, key, value, desc)
		},
		update: func(c *gin.Context, raw json.RawMessage, m fieldMask) error {
			key, value, desc, err := decodeBulkVariable(raw)
			if err != nil {
				return err
			}
			return patchVariable(c, store, audit, key, value, desc, m)
		},
		delete: func(c *gin.Context, key string) error {
			if err := store.DeleteVariable(c.Request.Context(), tenantOf(c), key); err != nil {
				return err
			}
			recordResourceAudit(c, audit, "variable.delete", "variable", key, nil)
			return nil
		},
	}
}

// decodeBulkVariable reads a bulk VariableBody. As on Airflow, a value that is
// not a string (an imported JSON object or number) is stored as its JSON text.
func decodeBulkVariable(raw json.RawMessage) (key string, value, desc *string, err error) {
	var body struct {
		Key         string          `json:"key"`
		Value       json.RawMessage `json:"value"`
		Description *string         `json:"description"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return "", nil, nil, bulkEntityError(err.Error())
	}
	if len(body.Value) > 0 && string(body.Value) != "null" {
		var s string
		if json.Unmarshal(body.Value, &s) != nil {
			s = string(body.Value)
		}
		value = &s
	}
	return body.Key, value, body.Description, nil
}

// effectiveVariableDTO re-reads the variable after a write so the response
// reflects the merged result (preserved + cleared + set fields), with a
// sensitive-keyed value masked — never an echo of the request body.
func effectiveVariableDTO(c *gin.Context, store VariableStore, key string) (variableDTO, error) {
	v, err := store.GetVariable(c.Request.Context(), tenantOf(c), key)
	if err != nil {
		return variableDTO{}, err
	}
	return toVariableDTO(v), nil
}

// deleteVariableHandler implements DELETE /api/v2/variables/{variable_key}.
func deleteVariableHandler(store VariableStore, audit ResourceAuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := store.DeleteVariable(c.Request.Context(), tenantOf(c), c.Param("variable_key")); err != nil {
			handleRepoError(c, err)
			return
		}
		recordResourceAudit(c, audit, "variable.delete", "variable", c.Param("variable_key"), nil)
		c.Status(http.StatusNoContent)
	}
}

// registerUIVariables mounts the Admin Variables CRUD when a store is set;
// otherwise the empty stub stands in so the Admin page still renders. audit,
// when set, records every accepted write (#2228).
func registerUIVariables(r gin.IRouter, store VariableStore, audit ResourceAuditWriter) {
	if store == nil {
		r.GET("/api/v2/variables", apiEmptyCollection("variables"))
		r.PATCH("/api/v2/variables", notAvailable(featureBulkVariables))
		return
	}
	r.GET("/api/v2/variables", RequirePermission("read", "variable"), listVariablesHandler(store))
	r.GET("/api/v2/variables/:variable_key", RequirePermission("read", "variable"), getVariableHandler(store))
	r.POST("/api/v2/variables", RequirePermission("write", "variable"), createVariableHandler(store, audit))
	r.PATCH("/api/v2/variables/:variable_key", RequirePermission("write", "variable"), updateVariableHandler(store, audit))
	r.DELETE("/api/v2/variables/:variable_key", RequirePermission("write", "variable"), deleteVariableHandler(store, audit))
	r.PATCH("/api/v2/variables", RequirePermission("write", "variable"), bulkHandler(variableBulkResource(store, audit)))
}
