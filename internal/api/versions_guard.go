package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DefaultRegisterBodyBytes caps the body of a register and its dry run when
// server.max_upload_body_bytes is 0 (#2818): a compiled spec is far smaller
// (a source mode dag.py is capped at domain.MaxSourceModeBytes), and without
// a cap the handler would read any body whole into memory. The dbt manifest
// route has a cap of its own (MaxDbtManifestBodyBytes).
const DefaultRegisterBodyBytes = 32 << 20

// currentVersionHeader carries, on the 409 of a register whose
// expected_current_version moved (#2816), the label of the version current
// now, so a client can name it without parsing the detail.
const currentVersionHeader = "Dexaflow-Current-Version"

// registerBodyLimit is the register body cap for server.max_upload_body_bytes
// configured: that value, or DefaultRegisterBodyBytes when it is 0.
func registerBodyLimit(configured int64) int64 {
	if configured > 0 {
		return configured
	}
	return DefaultRegisterBodyBytes
}

// readRegisterBody reads the register body, at most limit bytes (0 for no
// cap), and decodes the spec. unknown is the first field of the body the
// spec does not have, "" when there is none: the decode drops it, and the
// register warns (unknownFieldWarning). ok is false once the answer is
// written: 413 for a body over the limit, 400 for one that does not decode.
func readRegisterBody(c *gin.Context, limit int64) (spec domain.DAGSpec, unknown string, ok bool) {
	var body io.Reader = c.Request.Body
	if limit > 0 {
		body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			AbortProblem(c, http.StatusRequestEntityTooLarge, "Request body too large",
				fmt.Sprintf("the register body is larger than %d bytes, the limit server.max_upload_body_bytes sets (%d bytes when it is 0)", limit, DefaultRegisterBodyBytes))
			return domain.DAGSpec{}, "", false
		}
		AbortProblem(c, http.StatusBadRequest, "bad request", "reading the request body failed")
		return domain.DAGSpec{}, "", false
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return domain.DAGSpec{}, "", false
	}
	return spec, unknownField(raw), true
}

// unknownField returns the first field of the JSON document raw that
// domain.DAGSpec does not have, at any depth, or "" when it has them all.
func unknownField(raw []byte) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var strict domain.DAGSpec
	err := dec.Decode(&strict)
	const prefix = `json: unknown field "`
	if err == nil || !strings.HasPrefix(err.Error(), prefix) {
		return ""
	}
	return strings.TrimSuffix(strings.TrimPrefix(err.Error(), prefix), `"`)
}

// withUnknownField adds to warnings the register's warning for the spec field
// field the server does not know, when there is one ("" for none).
func withUnknownField(warnings []string, field string) []string {
	if field == "" {
		return warnings
	}
	return append(warnings, fmt.Sprintf("this server does not know the spec field %q (and may not know others the spec sets), so the version is registered without it: "+
		"the dag.json was compiled by a CLI of another version than the server (newer, or one that sets a field this server dropped); compile with a CLI of the server's version, or upgrade the control plane", field))
}

// expectedCurrent is the register's ExpectedCurrent from the
// expected_current_version query: nil when absent, else its value ("" means
// the client read no current version).
func expectedCurrent(value string, present bool) *string {
	if !present {
		return nil
	}
	return &value
}

// abortRegisterError answers a register's repository error. A moved current
// version (#2816) is a 409 that names the version current now, in the detail
// and in currentVersionHeader; anything else goes to handleRepoError.
func abortRegisterError(c *gin.Context, err error) {
	var moved *domain.CurrentVersionMovedError
	if errors.As(err, &moved) {
		c.Header(currentVersionHeader, moved.Current)
		AbortProblemCause(c, http.StatusConflict, "conflict", moved.Error(), err)
		return
	}
	handleRepoError(c, err)
}
