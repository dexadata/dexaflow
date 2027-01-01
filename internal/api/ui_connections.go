package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// secretMask is the placeholder a read API returns in place of a secret
// (a connection password/extra value, a sensitive-keyed variable). On write it
// is treated as "unchanged": a field equal to it preserves the stored value
// rather than overwriting it, so a round-tripped GET (Admin UI re-submitting a
// connection it read) never persists the mask over the real secret (#874, #887).
const secretMask = "***"

// redactExtra masks secret-bearing values in a connection's free-form `extra`
// before it is returned by the read API (#11). The extra is where provider
// secrets live: Databricks `client_secret`/`token`, Snowflake/`private_key`,
// BigQuery `keyfile_dict`, so echoing it verbatim leaks credentials on a plain
// GET. Non-sensitive keys (host, http_path, account, warehouse, schema, method)
// are preserved so the UI/operator can still read the connection's shape.
//
// Keys are matched by name via isSensitiveKey, which also covers Airflow's
// prefixed form (extra__<type>__client_secret). If the extra is not a JSON
// object (unexpected), it is redacted wholesale: fail closed rather than risk
// echoing a secret. A masked value written straight back is treated as
// "unchanged" by the write path (unmaskExtra restores it from the stored blob),
// so a round-tripped GET never persists the mask over the real secret (#874).
func redactExtra(extra string) string {
	if extra == "" {
		return extra
	}
	n, err := parseOrderedJSON(extra)
	if err != nil || n.kind != '{' {
		return secretMask // not a JSON object → fail closed rather than echo a possible secret
	}
	n.redact()
	// Written back as Airflow's ConnectionResponse does, with Python's
	// json.dumps (#3112): keys in their stored order, ", " and ": ".
	var b bytes.Buffer
	n.writePython(&b)
	return b.String()
}

// redact masks, to secretMask, every value whose key is sensitive, recursing
// into nested objects and arrays so a secret nested under a non-sensitive key
// (extra is free-form) is still caught, not just top-level ones.
func (n *jsonNode) redact() {
	for i, v := range n.values {
		if n.kind == '{' && isSensitiveKey(n.keys[i]) {
			n.values[i] = &jsonNode{kind: 's', text: secretMask}
			continue
		}
		v.redact()
	}
}

// ConnectionStore reads and writes Airflow-style Connections for the Admin UI.
// Password is encrypted at rest by the store (ADR 0019) and never returned.
type ConnectionStore interface {
	ListConnections(ctx context.Context, tenant string, limit, offset int) ([]domain.Connection, int, error)
	ListConnectionsFiltered(ctx context.Context, tenant, pattern, prefixPattern string, limit, offset int) ([]domain.Connection, int, error)
	GetConnection(ctx context.Context, tenant, connID string) (domain.Connection, error)
	SetConnectionPatch(ctx context.Context, tenant string, p domain.ConnectionPatch) error
	DeleteConnection(ctx context.Context, tenant, connID string) error
}

// connectionDTO is the Airflow 3.2.1 ConnectionResponse. The password is
// write-only: like Airflow, a stored password is shown as the mask and a
// connection without one as null, never the value. The edit form opens with
// the mask and sends it back unchanged, which keeps the stored password.
type connectionDTO struct {
	ConnectionID string  `json:"connection_id"`
	ConnType     string  `json:"conn_type"`
	Description  *string `json:"description"`
	Host         *string `json:"host"`
	Login        *string `json:"login"`
	Password     *string `json:"password"`
	Schema       *string `json:"schema"`
	Port         *int    `json:"port"`
	Extra        *string `json:"extra"`
	// ExtraUnreadable marks a connection whose stored extra no configured
	// secret key opens (#1677); its extra is then null, as for a connection
	// with no extra. Omitted otherwise, so a readable connection renders
	// exactly as Airflow's ConnectionResponse.
	ExtraUnreadable bool `json:"extra_unreadable,omitempty"`
	// TeamName is Airflow 3.3's team; Dexaflow has no teams, so it is null.
	TeamName *string `json:"team_name"`
}

type connectionCollectionDTO struct {
	Connections  []connectionDTO `json:"connections"`
	TotalEntries int             `json:"total_entries"`
}

// toConnectionDTO renders a connection for the read API with its extra
// redacted. An unreadable extra (#1677) is served as null, not as the mask: the
// Airflow edit form JSON.parses extra, and "***" is not JSON, so the mask
// crashed the page. With null the form opens with "{}" and saves with extra
// omitted, and a write to the connection is refused anyway while its extra
// cannot be decrypted (the update reads the stored connection first).
func toConnectionDTO(c domain.Connection) connectionDTO {
	extra := strPtrOrNil(redactExtra(c.Extra))
	if c.ExtraUnreadable {
		extra = nil
	}
	var password *string
	if c.HasPassword || c.Password != "" {
		password = strPtrOrNil(secretMask)
	}
	return connectionDTO{
		ConnectionID:    c.ConnID,
		ConnType:        c.ConnType,
		Description:     strPtrOrNil(c.Description),
		Host:            strPtrOrNil(c.Host),
		Login:           strPtrOrNil(c.Login),
		Password:        password,
		Schema:          strPtrOrNil(c.Schema),
		Port:            c.Port,
		Extra:           extra,
		ExtraUnreadable: c.ExtraUnreadable,
	}
}

// connectionBody is the POST/PATCH payload; password is accepted (write-only).
// Every optional field is a pointer so the write path is tri-state (#887): a key
// omitted from the JSON is nil (preserve the stored value), a key present with
// "" clears the field, and a value sets it. ConnType is required on every write.
type connectionBody struct {
	ConnectionID string  `json:"connection_id"`
	ConnType     string  `json:"conn_type"`
	Description  *string `json:"description"`
	Host         *string `json:"host"`
	Login        *string `json:"login"`
	Password     *string `json:"password"`
	Schema       *string `json:"schema"`
	Port         *int    `json:"port"`
	Extra        *string `json:"extra"`
}

// auditFields names the fields the body set, for the audit entry of the
// write: the password and extra are named, never recorded.
func (b connectionBody) auditFields() map[string]string {
	return map[string]string{"fields": setFields(map[string]bool{
		"conn_type": b.ConnType != "", "description": b.Description != nil, "host": b.Host != nil,
		"login": b.Login != nil, "password": b.Password != nil, "schema": b.Schema != nil,
		"port": b.Port != nil, "extra": b.Extra != nil,
	})}
}

// applyUpdateMask drops every field the PATCH update_mask leaves out, so it
// keeps its stored value, as Airflow does. The Airflow edit form sends all
// fields and names the changed ones in the mask. conn_type outside the mask
// keeps the stored type. An empty mask leaves the body as sent.
func (b *connectionBody) applyUpdateMask(m fieldMask, stored domain.Connection) {
	if len(m) == 0 {
		return
	}
	if !m.allows("conn_type") {
		b.ConnType = stored.ConnType
	}
	for field, value := range map[string]**string{
		"description": &b.Description, "host": &b.Host, "login": &b.Login,
		"password": &b.Password, "schema": &b.Schema, "extra": &b.Extra,
	} {
		if !m.allows(field) {
			*value = nil
		}
	}
	if !m.allows("port") {
		b.Port = nil
	}
}

// toDomain flattens the tri-state body to a plain domain.Connection (absent
// fields become ""). It is used only by the non-persisting "test" probe, which
// validates the posted connection's structure and has no stored value to merge.
func (b connectionBody) toDomain(connID string) domain.Connection {
	return domain.Connection{
		ConnID: connID, ConnType: b.ConnType, Host: strVal(b.Host), Schema: strVal(b.Schema),
		Login: strVal(b.Login), Password: strVal(b.Password), Port: b.Port,
		Extra: strVal(b.Extra), Description: strVal(b.Description),
	}
}

// toPatch builds a tri-state ConnectionPatch from the body, applying the
// secret-mask rule (#874): a password equal to the mask is treated as absent
// (preserve), and each masked value inside extra is restored from the stored
// blob rather than overwriting the real secret. stored is the current connection
// (extra decrypted) on update, or the zero value on create. Non-secret fields
// pass through unchanged, so an omitted key preserves and an explicit "" clears.
func (b connectionBody) toPatch(connID string, stored domain.Connection) domain.ConnectionPatch {
	p := domain.ConnectionPatch{
		ConnID: connID, ConnType: b.ConnType,
		Host: b.Host, Login: b.Login, Schema: b.Schema,
		Port: b.Port, Description: b.Description,
	}
	// Password: absent preserves; the mask means "unchanged" → also preserve.
	if b.Password != nil && *b.Password != secretMask {
		p.Password = b.Password
	}
	// Extra: absent preserves; present is unmasked against the stored extra so a
	// round-tripped GET (secrets shown as the mask) never persists the mask. If
	// the unmask cannot cleanly resolve every mask, the whole field is preserved
	// (fail closed) rather than risking a literal mask overwriting a real secret.
	if b.Extra != nil {
		if merged, preserve := unmaskExtra(*b.Extra, stored.Extra); !preserve {
			p.Extra = &merged
		}
	}
	return p
}

// unmaskExtra reconciles an incoming extra against the stored extra for the
// masked round-trip (#874). It returns the extra to persist and whether the
// whole field should instead be preserved (left NULL):
//   - incoming exactly the mask → the GET redacted the whole blob (extra was not
//     a JSON object); preserve.
//   - incoming a JSON object → every value (recursively) equal to the mask is
//     replaced by the stored value at the same key; a masked key with no stored
//     counterpart is dropped. If any mask survives (e.g. a mask buried in an
//     array the stored side cannot supply), preserve the whole field: fail
//     closed rather than persist a literal mask.
//   - otherwise (not the mask, not an object; includes "") → persist as-is, so
//     an explicit "" still clears the field.
func unmaskExtra(incoming, stored string) (result string, preserve bool) {
	if incoming == secretMask {
		return "", true
	}
	var in map[string]any
	if err := json.Unmarshal([]byte(incoming), &in); err != nil {
		return incoming, false
	}
	var st map[string]any
	if err := json.Unmarshal([]byte(stored), &st); err != nil {
		st = nil // stored may be "" or a non-object → merge against an empty map
	}
	unmaskMap(in, st, true)
	if containsMask(in) {
		return "", true // a mask we could not resolve remains → preserve, fail closed
	}
	b, err := json.Marshal(in)
	if err != nil {
		return "", true // cannot re-encode → preserve rather than risk a bad write
	}
	return string(b), false
}

// unmaskMap replaces, in place, every masked value in in with the value at the
// same key in stored, recursing into nested objects AND arrays (mirroring
// jsonNode.redact, which masks secrets nested under arrays too). topLevel
// governs what happens to a masked string with no stored counterpart: at the top
// level it is deleted (a spurious masked key is dropped, never persisted as a
// literal mask), but deeper it is LEFT in place so containsMask forces the whole
// field to be preserved (fail closed) rather than silently editing a nested
// structure whose secret we cannot restore.
func unmaskMap(in, stored map[string]any, topLevel bool) {
	for k, v := range in {
		switch tv := v.(type) {
		case string:
			if tv == secretMask {
				if sv, ok := stored[k]; ok {
					in[k] = sv
				} else if topLevel {
					delete(in, k)
				}
				// deeper: leave the mask → containsMask preserves the whole field
			}
		case map[string]any:
			var sub map[string]any
			if sv, ok := stored[k].(map[string]any); ok {
				sub = sv
			}
			unmaskMap(tv, sub, false)
		case []any:
			var sub []any
			if sv, ok := stored[k].([]any); ok {
				sub = sv
			}
			unmaskSlice(tv, sub)
		}
	}
}

// unmaskSlice restores masked values inside an array by aligning with the stored
// array by index, mirroring jsonNode.redact's array recursion. A masked string element
// is restored from the stored element at the same index when present; map and
// nested-array elements are recursed. Anything a mask cannot be resolved from
// (a shorter/absent stored array, a type mismatch) is left as the mask, so
// containsMask forces the whole field to be preserved: never a silent drop that
// would shift array indices.
func unmaskSlice(in, stored []any) {
	for i, v := range in {
		var s any
		if i < len(stored) {
			s = stored[i]
		}
		switch tv := v.(type) {
		case string:
			if tv == secretMask && s != nil {
				in[i] = s
			}
			// else leave the mask → containsMask fails closed
		case map[string]any:
			var sub map[string]any
			if sm, ok := s.(map[string]any); ok {
				sub = sm
			}
			unmaskMap(tv, sub, false)
		case []any:
			var sub []any
			if ss, ok := s.([]any); ok {
				sub = ss
			}
			unmaskSlice(tv, sub)
		}
	}
}

// containsMask reports whether the mask survives anywhere in v (as a value in a
// map, an element of an array, or a bare string), so unmaskExtra can fail closed
// on anything it could not resolve.
func containsMask(v any) bool {
	switch t := v.(type) {
	case string:
		return t == secretMask
	case map[string]any:
		for _, e := range t {
			if containsMask(e) {
				return true
			}
		}
	case []any:
		for _, e := range t {
			if containsMask(e) {
				return true
			}
		}
	}
	return false
}

// strVal dereferences an optional string, returning "" for nil.
func strVal(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func listConnectionsHandler(store ConnectionStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit, offset := pagination(c)
		prefixPattern := c.Query("connection_id_prefix_pattern")
		pattern := c.Query("connection_id_pattern")
		conns, total, err := store.ListConnectionsFiltered(c.Request.Context(), tenantOf(c), pattern, prefixPattern, limit, offset)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := connectionCollectionDTO{Connections: make([]connectionDTO, 0, len(conns)), TotalEntries: total}
		for _, conn := range conns {
			out.Connections = append(out.Connections, toConnectionDTO(conn))
		}
		setPaginationLinks(c, total, limit, offset)
		c.JSON(http.StatusOK, out)
	}
}

func getConnectionHandler(store ConnectionStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		conn, err := store.GetConnection(c.Request.Context(), tenantOf(c), c.Param("connection_id"))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, toConnectionDTO(conn))
	}
}

func createConnectionHandler(store ConnectionStore, audit ResourceAuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body connectionBody
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		if body.ConnectionID == "" || body.ConnType == "" {
			AbortProblem(c, http.StatusBadRequest, "bad request", "connection_id and conn_type are required")
			return
		}
		if err := upsertConnection(c, store, audit, body); err != nil {
			var bad bulkEntityError
			if errors.As(err, &bad) {
				AbortProblem(c, http.StatusBadRequest, "bad request", bad.Error())
				return
			}
			handleConnWriteError(c, err)
			return
		}
		dto, err := effectiveConnectionDTO(c, store, body.ConnectionID)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusCreated, dto)
	}
}

// upsertConnection sets a connection, creating it when it does not exist, and
// records the write. POST is an upsert (`dexaflow connections set`), so it
// merges against any existing connection: a masked field then preserves the
// stored secret, exactly as on PATCH. When the connection does not exist yet,
// stored is the zero value and a masked field has nothing to preserve, so
// toPatch drops it (fail closed) rather than persisting the literal mask.
func upsertConnection(c *gin.Context, store ConnectionStore, audit ResourceAuditWriter, body connectionBody) error {
	stored, gerr := store.GetConnection(c.Request.Context(), tenantOf(c), body.ConnectionID)
	if gerr != nil && !errors.Is(gerr, ErrNotFound) {
		return gerr
	}
	if gerr == nil {
		if err := secretReentry(body, stored); err != nil {
			return err
		}
	}
	patch := body.toPatch(body.ConnectionID, stored)
	if err := store.SetConnectionPatch(c.Request.Context(), tenantOf(c), patch); err != nil {
		return err
	}
	action := "connection.update"
	if errors.Is(gerr, ErrNotFound) {
		action = "connection.create"
	}
	recordResourceAudit(c, audit, action, "connection", body.ConnectionID, body.auditFields())
	return nil
}

func updateConnectionHandler(store ConnectionStore, audit ResourceAuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		connID := c.Param("connection_id")
		if _, gerr := store.GetConnection(c.Request.Context(), tenantOf(c), connID); gerr != nil {
			handleRepoError(c, gerr)
			return
		}
		var body connectionBody
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		if err := patchConnection(c, store, audit, connID, body, updateMask(c)); err != nil {
			var bad bulkEntityError
			if errors.As(err, &bad) {
				AbortProblem(c, http.StatusBadRequest, "bad request", bad.Error())
				return
			}
			handleConnWriteError(c, err)
			return
		}
		dto, err := effectiveConnectionDTO(c, store, connID)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, dto)
	}
}

// patchConnection updates an existing connection and records the write. A
// field outside the update mask keeps its stored value.
func patchConnection(c *gin.Context, store ConnectionStore, audit ResourceAuditWriter, connID string, body connectionBody, m fieldMask) error {
	stored, gerr := store.GetConnection(c.Request.Context(), tenantOf(c), connID)
	if gerr != nil {
		return gerr
	}
	body.applyUpdateMask(m, stored)
	if body.ConnType == "" {
		return bulkEntityError("conn_type is required")
	}
	// An edit never writes a blank password: the form sends one back when
	// the user did not touch the field, and saving it wiped the stored
	// secret. Setting the connection again (POST) still clears it.
	if body.Password != nil && *body.Password == "" {
		body.Password = nil
	}
	if err := secretReentry(body, stored); err != nil {
		return err
	}
	// Merge the tri-state body over the stored connection so an omitted field
	// preserves, an explicit "" clears, and a masked secret is left unchanged.
	patch := body.toPatch(connID, stored)
	if err := store.SetConnectionPatch(c.Request.Context(), tenantOf(c), patch); err != nil {
		return err
	}
	recordResourceAudit(c, audit, "connection.update", "connection", connID, body.auditFields())
	return nil
}

// connectionBulkResource serves PATCH /api/v2/connections (#2909), the
// Connections page's bulk delete among them.
func connectionBulkResource(store ConnectionStore, audit ResourceAuditWriter) bulkResource {
	decode := func(raw json.RawMessage) (connectionBody, error) {
		var body connectionBody
		if err := json.Unmarshal(raw, &body); err != nil {
			return body, bulkEntityError(err.Error())
		}
		if body.ConnectionID == "" || body.ConnType == "" {
			return body, bulkEntityError("connection_id and conn_type are required")
		}
		return body, nil
	}
	return bulkResource{
		noun: "connections", keyField: "connection_id", idName: "connection_ids",
		exists: func(c *gin.Context, key string) (bool, error) {
			_, err := store.GetConnection(c.Request.Context(), tenantOf(c), key)
			if errors.Is(err, ErrNotFound) {
				return false, nil
			}
			return err == nil, err
		},
		create: func(c *gin.Context, raw json.RawMessage) error {
			body, err := decode(raw)
			if err != nil {
				return err
			}
			return upsertConnection(c, store, audit, body)
		},
		update: func(c *gin.Context, raw json.RawMessage, m fieldMask) error {
			body, err := decode(raw)
			if err != nil {
				return err
			}
			return patchConnection(c, store, audit, body.ConnectionID, body, m)
		},
		delete: func(c *gin.Context, key string) error {
			if err := store.DeleteConnection(c.Request.Context(), tenantOf(c), key); err != nil {
				return err
			}
			recordResourceAudit(c, audit, "connection.delete", "connection", key, nil)
			return nil
		},
	}
}

// effectiveConnectionDTO re-reads the connection after a write so the response
// reflects the merged result (preserved + cleared + set fields), with secrets
// masked: never an echo of the request body, which would show empty for every
// field the caller left the store to preserve.
func effectiveConnectionDTO(c *gin.Context, store ConnectionStore, connID string) (connectionDTO, error) {
	got, err := store.GetConnection(c.Request.Context(), tenantOf(c), connID)
	if err != nil {
		return connectionDTO{}, err
	}
	return toConnectionDTO(got), nil
}

func deleteConnectionHandler(store ConnectionStore, audit ResourceAuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := store.DeleteConnection(c.Request.Context(), tenantOf(c), c.Param("connection_id")); err != nil {
			handleRepoError(c, err)
			return
		}
		recordResourceAudit(c, audit, "connection.delete", "connection", c.Param("connection_id"), nil)
		c.Status(http.StatusNoContent)
	}
}

// handleConnWriteError reports a missing encryption key as a clear 503 rather
// than a generic 500 (writes are refused without a key: ADR 0019).
func handleConnWriteError(c *gin.Context, err error) {
	if err.Error() == "no encryption key configured" {
		AbortProblem(c, http.StatusServiceUnavailable, "encryption unavailable",
			"set DEXAFLOW_SECRET_KEY to manage connections (secrets are never stored in plaintext)")
		return
	}
	handleRepoError(c, err)
}

// registerUIConnections mounts the Admin Connections CRUD when a store is set;
// otherwise an empty-collection stub keeps the Admin page rendering.
func registerUIConnections(r gin.IRouter, store ConnectionStore, tester ConnectionTester, audit ResourceAuditWriter) {
	if tester == nil {
		tester = defaultConnectionTester{}
	}
	// The panel's "Test" button (POST /api/v2/connections/test) tests the posted
	// body without persisting; available even when no store is configured.
	r.POST("/api/v2/connections/test", RequirePermission("write", "connection"), testConnectionHandler(tester))
	if store == nil {
		r.GET("/api/v2/connections", apiEmptyCollection("connections"))
		r.PATCH("/api/v2/connections", notAvailable(featureBulkConnections))
		return
	}
	r.GET("/api/v2/connections", RequirePermission("read", "connection"), listConnectionsHandler(store))
	r.GET("/api/v2/connections/:connection_id", RequirePermission("read", "connection"), getConnectionHandler(store))
	r.POST("/api/v2/connections", RequirePermission("write", "connection"), createConnectionHandler(store, audit))
	r.PATCH("/api/v2/connections/:connection_id", RequirePermission("write", "connection"), updateConnectionHandler(store, audit))
	r.DELETE("/api/v2/connections/:connection_id", RequirePermission("write", "connection"), deleteConnectionHandler(store, audit))
	r.PATCH("/api/v2/connections", RequirePermission("write", "connection"), bulkHandler(connectionBulkResource(store, audit)))
}

// endpointExtraKeys are the keys of extra that say where a connection sends
// its requests, next to host and port.
var endpointExtraKeys = []string{"endpoint_url", "bigquery_endpoint", "endpoint", "host", "uri", "url"}

// secretReentry refuses a write that would keep a stored secret while
// changing where the connection points: its host, port, conn_type or an
// endpoint key of extra. Such a write must send the password, and every
// masked extra secret, again, so a stored secret only ever reaches the
// destination it was entered for. stored is the current connection. The
// error names the fields and never a value.
func secretReentry(body connectionBody, stored domain.Connection) error {
	moved := movedFields(body, stored)
	if len(moved) == 0 {
		return nil
	}
	kept := keptSecrets(body, stored)
	if len(kept) == 0 {
		return nil
	}
	return bulkEntityError(fmt.Sprintf(
		"changing %s needs %s sent again: a stored secret is kept only while the connection points where it did",
		strings.Join(moved, ", "), strings.Join(kept, " and ")))
}

// movedFields names the fields of the write that point the connection at
// another destination than stored.
func movedFields(body connectionBody, stored domain.Connection) []string {
	var moved []string
	if body.Host != nil && destinationOf(*body.Host) != destinationOf(stored.Host) {
		moved = append(moved, "host")
	}
	if body.Port != nil && (stored.Port == nil || *body.Port != *stored.Port) {
		moved = append(moved, "port")
	}
	if body.ConnType != "" && body.ConnType != stored.ConnType {
		moved = append(moved, "conn_type")
	}
	if body.Extra != nil {
		moved = append(moved, movedEndpointKeys(*body.Extra, stored.Extra)...)
	}
	return moved
}

// keptSecrets names the stored secrets the write would keep instead of
// sending them again: the password (omitted, blank or the mask) and the
// masked secrets of extra.
func keptSecrets(body connectionBody, stored domain.Connection) []string {
	var kept []string
	hasPassword := stored.HasPassword || stored.Password != ""
	if hasPassword && (body.Password == nil || *body.Password == "" || *body.Password == secretMask) {
		kept = append(kept, "password")
	}
	if keepsExtraSecret(body.Extra, stored.Extra) {
		kept = append(kept, "the masked secrets of extra")
	}
	return kept
}

// destinationOf is the server a host field names: the lowercase host name,
// with the port when the field gives one. A URL counts by its host and port,
// so a new path on the same server (a webhook of another space) is the same
// destination.
func destinationOf(host string) string {
	h := strings.TrimSpace(host)
	if u, err := url.Parse(h); err == nil && u.Host != "" {
		h = u.Host
	}
	return strings.ToLower(strings.TrimSuffix(h, "."))
}

// movedEndpointKeys names the endpoint keys whose value differs between the
// incoming and the stored extra. An extra that is not a JSON object has no
// keys to compare.
func movedEndpointKeys(incoming, stored string) []string {
	var in, st map[string]any
	if json.Unmarshal([]byte(incoming), &in) != nil {
		return nil
	}
	if json.Unmarshal([]byte(stored), &st) != nil {
		st = nil
	}
	var moved []string
	for _, k := range endpointExtraKeys {
		iv, iok := in[k]
		sv, sok := st[k]
		if iok && (!sok || destinationOf(fmt.Sprint(iv)) != destinationOf(fmt.Sprint(sv))) {
			moved = append(moved, "extra."+k)
		}
	}
	return moved
}

// keepsExtraSecret reports whether the write keeps a secret of the stored
// extra: the whole extra preserved (omitted or sent as the mask) while it
// holds a sensitive key, or a masked value the write path would restore.
func keepsExtraSecret(incoming *string, stored string) bool {
	if stored == "" {
		return false
	}
	if incoming == nil || *incoming == secretMask {
		return extraHoldsSecret(stored)
	}
	var in map[string]any
	if json.Unmarshal([]byte(*incoming), &in) != nil {
		return false
	}
	return containsMask(in)
}

// extraHoldsSecret reports whether a stored extra holds a value the read API
// masks: a sensitive key at any depth, or an extra that is not a JSON object,
// which the read API masks whole. It compares keys, not redactExtra's text,
// since redactExtra also rewrites the spacing of an extra with no secret.
func extraHoldsSecret(extra string) bool {
	n, err := parseOrderedJSON(extra)
	if err != nil || n.kind != '{' {
		return true
	}
	return n.holdsSecret()
}
