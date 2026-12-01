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

// registerDbtManifests mounts the dbt manifest routes (#570).
func registerDbtManifests(r gin.IRouter, deps Dependencies) {
	store := deps.Stores.DbtManifests
	if store == nil {
		return
	}
	r.PUT("/api/v2/dags/:dag_id/versions/:version/dbtManifest", RequireDeployPermission(deps.Issuers.DeployViaIssuer), putDbtManifestHandler(store))
	r.GET("/api/v2/dags/:dag_id/dbtManifests", RequireDeployRead(), listDbtManifestsHandler(store))
	r.GET("/api/v2/dags/:dag_id/dbtManifest", RequireDeployRead(), getDbtManifestHandler(store))
}

// putDbtManifestHandler serves PUT
// /api/v2/dags/{dag_id}/versions/{version}/dbtManifest?group=: the body is a
// manifest.json, gzip-compressed when the request says Content-Encoding: gzip.
// It must be JSON and at most MaxDbtManifestBytes uncompressed. It replaces
// the manifest the version had for that group.
func putDbtManifestHandler(store DbtManifestStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", "reading the request body failed")
			return
		}
		gzipped := strings.EqualFold(strings.TrimSpace(c.GetHeader("Content-Encoding")), "gzip")
		info, gz, err := readDbtManifest(raw, gzipped)
		if err != nil {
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

// readDbtManifest checks an uploaded manifest and returns what describes it
// and its gzip-compressed bytes.
func readDbtManifest(raw []byte, gzipped bool) (domain.DbtManifestInfo, []byte, error) {
	plain := raw
	if gzipped {
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return domain.DbtManifestInfo{}, nil, errors.New("the body is not gzip-compressed, though Content-Encoding says gzip")
		}
		plain, err = io.ReadAll(io.LimitReader(zr, MaxDbtManifestBytes+1))
		if err != nil {
			return domain.DbtManifestInfo{}, nil, errors.New("the gzip body does not decompress")
		}
	}
	if len(plain) > MaxDbtManifestBytes {
		return domain.DbtManifestInfo{}, nil, fmt.Errorf("the manifest is larger than %d MiB uncompressed", MaxDbtManifestBytes>>20)
	}
	if !json.Valid(plain) {
		return domain.DbtManifestInfo{}, nil, errors.New("the manifest is not JSON")
	}
	sum := sha256.Sum256(plain)
	info := domain.DbtManifestInfo{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(plain))}
	if gzipped {
		return info, raw, nil
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(plain); err != nil {
		return domain.DbtManifestInfo{}, nil, fmt.Errorf("compressing the manifest: %w", err)
	}
	if err := zw.Close(); err != nil {
		return domain.DbtManifestInfo{}, nil, fmt.Errorf("compressing the manifest: %w", err)
	}
	return info, buf.Bytes(), nil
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
func getDbtManifestHandler(store DbtManifestStore) gin.HandlerFunc {
	return func(c *gin.Context) {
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
		return info, which + " has no dbt manifest: it was pushed by a CLI older than 0.6.1, or the DAG has no dbt project; push it again"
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
