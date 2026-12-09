package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DbtManifestStore keeps the dbt manifest.json each dbt project of a DAG
// version was compiled from (ADR 0112, #570).
type DbtManifestStore interface {
	PutDbtManifest(ctx context.Context, tenant, dagID, version, group string, info domain.DbtManifestInfo, gz []byte) error
	ListDbtManifests(ctx context.Context, tenant, dagID, version string) ([]domain.DbtManifestInfo, error)
	DbtManifestBody(ctx context.Context, tenant, dagID, version, group string) ([]byte, error)
}

// MaxDbtManifestBytes caps an uploaded manifest.json, uncompressed. The
// manifests of large dbt projects are tens of MiB.
const MaxDbtManifestBytes = 256 << 20

// MaxDbtManifestBodyBytes caps the request body of an upload: the compressed
// manifest, or the plain one when the client does not compress. It applies
// whatever server.max_upload_body_bytes says, because the handler holds the
// body in memory until it is stored.
const MaxDbtManifestBodyBytes = 64 << 20

// dbtManifestSlots bounds how many manifest uploads and downloads hold a body
// in memory at once, so a few CI jobs pushing large projects together cannot
// take the control plane past its memory limit (about 2 x 64 MiB each).
const dbtManifestSlots = 2

// registerDbtManifests mounts the dbt manifest routes (#570).
func registerDbtManifests(r gin.IRouter, deps Dependencies) {
	store := deps.Stores.DbtManifests
	if store == nil {
		return
	}
	slots := make(chan struct{}, dbtManifestSlots)
	r.PUT("/api/v2/dags/:dag_id/versions/:version/dbtManifest", RequireDeployPermission(deps.Issuers.DeployViaIssuer), putDbtManifestHandler(store, slots))
	r.GET("/api/v2/dags/:dag_id/dbtManifests", RequireDeployRead(), listDbtManifestsHandler(store))
	r.GET("/api/v2/dags/:dag_id/dbtManifest", RequireDeployRead(), getDbtManifestHandler(store, slots))
}

// takeDbtManifestSlot waits for a free slot, or answers 503 when the request
// ends first. The returned func gives the slot back.
func takeDbtManifestSlot(c *gin.Context, slots chan struct{}) (func(), bool) {
	select {
	case slots <- struct{}{}:
		return func() { <-slots }, true
	case <-c.Request.Context().Done():
		AbortProblem(c, http.StatusServiceUnavailable, "busy", "too many dbt manifest transfers at once; retry")
		return nil, false
	}
}

// putDbtManifestHandler serves PUT
// /api/v2/dags/{dag_id}/versions/{version}/dbtManifest?group=: the body is a
// manifest.json, gzip-compressed when the request says Content-Encoding: gzip.
// The body is at most MaxDbtManifestBodyBytes and the manifest at most
// MaxDbtManifestBytes uncompressed; it is checked as it streams, so only the
// compressed bytes are ever held. A version keeps the manifest it was first
// given: the same one again is accepted, another one is a 409.
func putDbtManifestHandler(store DbtManifestStore, slots chan struct{}) gin.HandlerFunc {
	return func(c *gin.Context) {
		release, ok := takeDbtManifestSlot(c, slots)
		if !ok {
			return
		}
		defer release()
		body := http.MaxBytesReader(c.Writer, c.Request.Body, MaxDbtManifestBodyBytes)
		gzipped := strings.EqualFold(strings.TrimSpace(c.GetHeader("Content-Encoding")), "gzip")
		info, gz, err := readDbtManifest(body, gzipped)
		var tooLarge *http.MaxBytesError
		switch {
		case errors.As(err, &tooLarge):
			AbortProblem(c, http.StatusRequestEntityTooLarge, "dbt manifest too large",
				fmt.Sprintf("the request body is larger than %d MiB; send the manifest gzip-compressed", MaxDbtManifestBodyBytes>>20))
			return
		case err != nil:
			AbortProblem(c, http.StatusBadRequest, "invalid dbt manifest", err.Error())
			return
		}
		info.Group = c.Query("group")
		info.Version = c.Param("version")
		if err := store.PutDbtManifest(c.Request.Context(), tenantOf(c), c.Param("dag_id"), info.Version, info.Group, info, gz); err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, info)
	}
}

// readDbtManifest checks an uploaded manifest as it streams and returns what
// describes it and its gzip-compressed bytes. A gzip body is kept as sent; a
// plain one is compressed on the way. The uncompressed manifest is never held
// whole: it is counted, hashed and checked to be one JSON object token by
// token, so a small body that decompresses to gigabytes is refused at
// MaxDbtManifestBytes without being read further.
func readDbtManifest(body io.Reader, gzipped bool) (domain.DbtManifestInfo, []byte, error) {
	var stored bytes.Buffer
	var plain io.Reader
	var zw *gzip.Writer
	if gzipped {
		zr, err := gzip.NewReader(io.TeeReader(body, &stored))
		if err != nil {
			return domain.DbtManifestInfo{}, nil, notGzip(err)
		}
		defer func() { _ = zr.Close() }() //nolint:errcheck // a gzip reader's Close only reports an earlier error
		plain = zr
	} else {
		zw = gzip.NewWriter(&stored)
		plain = io.TeeReader(body, zw)
	}
	hash := sha256.New()
	counted := &countingReader{r: io.TeeReader(plain, hash), limit: MaxDbtManifestBytes}
	if err := checkJSONObject(counted); err != nil {
		return domain.DbtManifestInfo{}, nil, err
	}
	if zw != nil {
		if err := zw.Close(); err != nil {
			return domain.DbtManifestInfo{}, nil, fmt.Errorf("compressing the manifest: %w", err)
		}
	}
	info := domain.DbtManifestInfo{SHA256: hex.EncodeToString(hash.Sum(nil)), SizeBytes: counted.n}
	return info, stored.Bytes(), nil
}

// notGzip keeps a body-size error as it is and names any other.
func notGzip(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return err
	}
	return errors.New("the body is not gzip-compressed, though Content-Encoding says gzip")
}

// errDbtManifestTooLarge is a manifest past MaxDbtManifestBytes uncompressed.
var errDbtManifestTooLarge = fmt.Errorf("the manifest is larger than %d MiB uncompressed", MaxDbtManifestBytes>>20)

// countingReader counts what it reads and fails past limit.
type countingReader struct {
	r     io.Reader
	n     int64
	limit int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if c.n > c.limit {
		return n, errDbtManifestTooLarge
	}
	return n, err
}

// checkJSONObject reads r to its end and checks it is one JSON object and
// nothing else, holding no more than one scalar value at a time.
func checkJSONObject(r io.Reader) error {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	depth := 0
	for first := true; ; first = false {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if first || depth != 0 {
				return errors.New("the manifest is not JSON")
			}
			return nil
		}
		if err != nil {
			return manifestReadError(err)
		}
		if first && tok != json.Delim('{') {
			return errors.New("the manifest is not a JSON object")
		}
		if !first && depth == 0 {
			return errors.New("the manifest has data after its JSON object")
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
	}
}

// manifestReadError keeps a size or transport error as it is and calls any
// other a JSON error.
func manifestReadError(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.Is(err, errDbtManifestTooLarge) || errors.As(err, &tooLarge) {
		return err
	}
	if errors.Is(err, gzip.ErrChecksum) || errors.Is(err, gzip.ErrHeader) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errors.New("the gzip body does not decompress")
	}
	return errors.New("the manifest is not JSON")
}

// listDbtManifestsHandler serves GET /api/v2/dags/{dag_id}/dbtManifests
// ?version=: the manifests stored with that version, the current one by
// default.
func listDbtManifestsHandler(store DbtManifestStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		list, err := store.ListDbtManifests(c.Request.Context(), tenantOf(c), c.Param("dag_id"), c.Query("version"))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"dbt_manifests": list, "total_entries": len(list)})
	}
}

// getDbtManifestHandler serves GET /api/v2/dags/{dag_id}/dbtManifest
// ?version=&group=: the gzip-compressed manifest.json of one dbt project of
// that version (the current one by default), as application/gzip. group may
// be left out when the version has one manifest.
func getDbtManifestHandler(store DbtManifestStore, slots chan struct{}) gin.HandlerFunc {
	return func(c *gin.Context) {
		release, ok := takeDbtManifestSlot(c, slots)
		if !ok {
			return
		}
		defer release()
		ctx, tenant, dagID := c.Request.Context(), tenantOf(c), c.Param("dag_id")
		list, err := store.ListDbtManifests(ctx, tenant, dagID, c.Query("version"))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		info, msg := pickDbtManifest(list, c.Query("group"), c.Query("version"))
		if msg != "" {
			AbortProblem(c, http.StatusNotFound, "not found", msg)
			return
		}
		body, err := store.DbtManifestBody(ctx, tenant, dagID, info.Version, info.Group)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.Header("X-Dbt-Manifest-Sha256", info.SHA256)
		c.Header("X-Dag-Version", info.Version)
		c.Header("Content-Disposition", `attachment; filename="manifest.json.gz"`)
		c.Data(http.StatusOK, "application/gzip", body)
	}
}

// pickDbtManifest returns the manifest of group among a version's, or the
// only one when group is empty, and otherwise why there is none to serve.
func pickDbtManifest(list []domain.DbtManifestInfo, group, version string) (info domain.DbtManifestInfo, msg string) {
	which := "the current version"
	if version != "" {
		which = fmt.Sprintf("version %q", version)
	}
	if len(list) == 0 {
		return info, which + " has no dbt manifest. Either the DAG has no dbt project, or the upload did not reach the server: a CLI older than 0.6.1, or a proxy that refused the body (dexaflow push warns when it does). Push the version again"
	}
	if group == "" && len(list) == 1 {
		return list[0], ""
	}
	groups := make([]string, 0, len(list))
	for _, m := range list {
		if m.Group == group {
			return m, ""
		}
		groups = append(groups, fmt.Sprintf("%q", m.Group))
	}
	if group == "" {
		return info, fmt.Sprintf("%s has several dbt manifests; name one with ?group= (%s)", which, strings.Join(groups, ", "))
	}
	return info, fmt.Sprintf("%s has no dbt manifest for group %q (it has %s)", which, group, strings.Join(groups, ", "))
}
