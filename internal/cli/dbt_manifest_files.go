package cli

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/cli/httpclient"
)

// The compile keeps the manifest.json each dbt project was rendered from next
// to the compiled dag.json, gzip-compressed, so push and deploy can store it
// with the version (ADR 0112, #570): <dag>.dbt-manifest.json.gz for a dbt-only
// DAG, <dag>.dbt-manifest.<group>.json.gz for each dbt_group.

const dbtManifestInfix = ".dbt-manifest"

// dbtManifestPath is where the compile keeps the manifest of group ("" for a
// dbt-only DAG) next to the dag.json at output.
func dbtManifestPath(output, group string) string {
	base := strings.TrimSuffix(output, filepath.Ext(output))
	if group == "" {
		return base + dbtManifestInfix + ".json.gz"
	}
	return base + dbtManifestInfix + "." + group + ".json.gz"
}

// dbtManifestFiles returns the manifests kept next to the dag.json at output,
// by group.
func dbtManifestFiles(output string) (map[string]string, error) {
	base := strings.TrimSuffix(output, filepath.Ext(output)) + dbtManifestInfix
	matches, err := filepath.Glob(globEscape(base) + "*.json.gz")
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(matches))
	for _, m := range matches {
		rest := strings.TrimSuffix(strings.TrimPrefix(m, base), ".json.gz")
		switch {
		case rest == "":
			out[""] = m
		case strings.HasPrefix(rest, "."):
			out[rest[1:]] = m
		}
	}
	return out, nil
}

// globEscape escapes the glob metacharacters of a literal path prefix.
func globEscape(s string) string {
	r := strings.NewReplacer(`\`, `\\`, "*", `\*`, "?", `\?`, "[", `\[`)
	return r.Replace(s)
}

// clearDbtManifests removes the manifests an earlier compile kept next to the
// dag.json at output, so a push never sends one the DAG no longer has.
func clearDbtManifests(output string) error {
	files, err := dbtManifestFiles(output)
	if err != nil {
		return err
	}
	for _, f := range files {
		if rerr := os.Remove(f); rerr != nil && !os.IsNotExist(rerr) {
			return fmt.Errorf("removing %s: %w", f, rerr)
		}
	}
	return nil
}

// keepDbtManifest writes manifest, gzip-compressed with no timestamp so the
// same manifest makes the same file, next to the dag.json at output.
func keepDbtManifest(output, group string, manifest []byte) error {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(manifest); err != nil {
		return fmt.Errorf("compressing the dbt manifest: %w", err)
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("compressing the dbt manifest: %w", err)
	}
	path := dbtManifestPath(output, group)
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}

// uploadDbtManifests stores with the registered version the manifests the
// compile kept next to the dag.json at output (#570). registered is the
// register's answer, which names the version. A manifest that cannot be
// stored is a warning, not a failure: the version is registered and runs
// the same without it; only the Slim CI export and the dbt-aware views miss
// it. An older server answers 404 or 405 for the route.
func uploadDbtManifests(ctx context.Context, warn io.Writer, serverURL, token, dagID, output string, registered []byte) {
	files, err := dbtManifestFiles(output)
	if err != nil || len(files) == 0 {
		return
	}
	var answer struct {
		Version string `json:"version"`
	}
	if jerr := json.Unmarshal(registered, &answer); jerr != nil || answer.Version == "" {
		//nolint:errcheck // advisory
		fmt.Fprintln(warn, "warning: the server did not name the registered version, so the dbt manifest was not stored with it")
		return
	}
	groups := make([]string, 0, len(files))
	for g := range files {
		groups = append(groups, g)
	}
	sort.Strings(groups)
	for _, g := range groups {
		if uerr := putDbtManifest(ctx, serverURL, token, dagID, answer.Version, g, files[g]); uerr != nil {
			//nolint:errcheck // advisory
			fmt.Fprintf(warn, "warning: the dbt manifest%s was not stored with version %s: %v\n", groupSuffix(g), answer.Version, uerr)
		}
	}
}

func groupSuffix(group string) string {
	if group == "" {
		return ""
	}
	return " of dbt_group " + group
}

// dbtManifestUploadWaits are the pauses before each retry of an upload that
// failed in a way a moment can fix: a network error, a 5xx, or a 404 or 405
// from an older replica still answering during a rolling upgrade.
var dbtManifestUploadWaits = []time.Duration{time.Second, 3 * time.Second}

// putDbtManifest sends one kept manifest to
// /api/v2/dags/{dag_id}/versions/{version}/dbtManifest, retrying what may be
// transient.
func putDbtManifest(ctx context.Context, serverURL, token, dagID, version, group, path string) error {
	body, err := os.ReadFile(path) //nolint:gosec // written by the compile next to the dag.json
	if err != nil {
		return err
	}
	u := strings.TrimRight(serverURL, "/") + "/api/v2/dags/" + url.PathEscape(dagID) + "/versions/" + url.PathEscape(version) + "/dbtManifest"
	if group != "" {
		u += "?group=" + url.QueryEscape(group)
	}
	for attempt := 0; ; attempt++ {
		retry, err := putDbtManifestOnce(ctx, u, token, version, body)
		if err == nil || !retry || attempt >= len(dbtManifestUploadWaits) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(dbtManifestUploadWaits[attempt]):
		}
	}
}

// putDbtManifestOnce makes one upload and says whether a failure is worth
// another try.
func putDbtManifestOnce(ctx context.Context, u, token, version string, body []byte) (retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	// Large projects' manifests are tens of MiB compressed at worst, and CI
	// links can be slow.
	resp, err := httpclient.NewHTTP(10 * time.Minute).Do(req)
	if err != nil {
		return ctx.Err() == nil, err
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096)) //nolint:errcheck // only for the error message
	_ = resp.Body.Close()                                 //nolint:errcheck // read-only
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed:
		return true, fmt.Errorf("the server does not store dbt manifests (it is older than 0.6.1) or has no version %s", version)
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		return false, fmt.Errorf("the manifest (%d KiB compressed) was refused as too large (413). A proxy in front of the server may cap request bodies, such as ingress-nginx at 1 MiB by default: raise it (nginx.ingress.kubernetes.io/proxy-body-size) for this route. %w",
			len(body)>>10, apiStatusError(resp.StatusCode, raw))
	case resp.StatusCode >= http.StatusInternalServerError:
		return true, apiStatusError(resp.StatusCode, raw)
	case resp.StatusCode >= http.StatusMultipleChoices:
		return false, apiStatusError(resp.StatusCode, raw)
	}
	return false, nil
}
