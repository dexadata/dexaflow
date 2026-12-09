package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// dbtManifestMaxBody bounds the gzip-compressed manifest GetDbtManifest reads:
// the server refuses to store a request body larger than this (ADR 0112).
const dbtManifestMaxBody = 64 << 20

// DbtManifestInfo describes a dbt manifest stored with a DAG version (#570,
// ADR 0112).
type DbtManifestInfo struct {
	// Version is the DAG version the manifest belongs to.
	Version string `json:"version"`
	// Group is the dbt_group name, empty for a dbt-only DAG.
	Group string `json:"group"`
	// SHA256 is the sha256 of the uncompressed manifest, in hex.
	SHA256 string `json:"sha256"`
	// SizeBytes is the size of the uncompressed manifest.
	SizeBytes int64 `json:"size_bytes"`
}

// ListDbtManifests reads GET /api/v2/dags/{dag_id}/dbtManifests: the dbt
// manifests stored with version, the current version when version is empty.
// An answer other than 200 is a *StatusError. The route gets no generated
// method (see overlay.yaml).
func (c *Client) ListDbtManifests(ctx context.Context, dagID, version string, reqEditors ...RequestEditorFn) ([]DbtManifestInfo, error) {
	q := url.Values{}
	if version != "" {
		q.Set("version", version)
	}
	body, err := c.getHandWritten(ctx, "/api/v2/dags/"+url.PathEscape(dagID)+"/dbtManifests", q, 4<<20, reqEditors)
	if err != nil {
		return nil, err
	}
	var out struct {
		DbtManifests []DbtManifestInfo `json:"dbt_manifests"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("reading the dbt manifests of %s: %w", dagID, err)
	}
	return out.DbtManifests, nil
}

// GetDbtManifest reads GET /api/v2/dags/{dag_id}/dbtManifest: the
// gzip-compressed manifest.json of group ("" when the version has one) stored
// with version (the current version when empty), as served. An answer other
// than 200 is a *StatusError: a 404 is a version with no such manifest, or a
// server from before 0.6.1. The route gets no generated method (see
// overlay.yaml).
func (c *Client) GetDbtManifest(ctx context.Context, dagID, version, group string, reqEditors ...RequestEditorFn) ([]byte, error) {
	q := url.Values{}
	if version != "" {
		q.Set("version", version)
	}
	if group != "" {
		q.Set("group", group)
	}
	return c.getHandWritten(ctx, "/api/v2/dags/"+url.PathEscape(dagID)+"/dbtManifest", q, dbtManifestMaxBody, reqEditors)
}

// getHandWritten makes a GET for a route with no generated method, through
// the client's Doer, server URL and request editors, then reqEditors, and
// returns the body of a 200, at most limit bytes.
func (c *Client) getHandWritten(ctx context.Context, path string, q url.Values, limit int64, reqEditors []RequestEditorFn) ([]byte, error) {
	u := strings.TrimRight(c.Server, "/") + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("building the %s request: %w", path, err)
	}
	if eerr := c.applyEditors(ctx, req, reqEditors); eerr != nil {
		return nil, eerr
	}
	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }() //nolint:errcheck // read-only response
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &StatusError{Path: path, StatusCode: resp.StatusCode, Body: body}
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("%s answered more than %d MiB", path, limit>>20)
	}
	return body, nil
}
