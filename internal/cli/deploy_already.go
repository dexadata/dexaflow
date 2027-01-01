package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/dexadata/dexaflow/internal/cli/httpclient"
)

// deployedState is what the control plane already holds for a content label.
type deployedState int

const (
	// deployUnknown: not registered, or the check could not tell; build.
	deployUnknown deployedState = iota
	// deployCurrent: the label is the DAG's current version; nothing to do.
	deployCurrent
	// deployStale: the label is registered but another version is current.
	deployStale
)

// checkDeployed asks the control plane, before anything is built, what it
// holds for the content-derived default label of dagID.
//
// The default label changes exactly when the DAG's hashed inputs change, so
// the label being the DAG's current version means this content is already
// what runs. Rebuilding it anyway (a re-run CI job) produced a new image
// digest under the same label, which the server refuses with 409 after a full
// build and push. A label that is registered but not current is content the
// DAG ran before; registering it again would be refused too, and making it
// current again is a rollback (#1702).
//
// The current label is the bundle_version of GET /api/v2/dags/{dag_id}/details
// and the registered ones are the bundle_version of each entry of
// GET /api/v2/dags/{dag_id}/dagVersions, both Airflow-compatible reads; with
// no current label the DAG is treated as unknown. A 404 (a DAG never
// registered), a 403, a network error and a 5xx after one retry let the
// deploy proceed as it did before this check existed, with a note for all but
// the 404. A 401 stops the deploy with the usual sign-in hint, since the
// register would be refused the same way; any other answer stops it too,
// naming --force.
func checkDeployed(ctx context.Context, warn io.Writer, serverURL, token, dagID, label string) (deployedState, string, error) {
	c, err := inspectDeployed(ctx, warn, serverURL, token, dagID, label)
	return c.state, c.current, err
}

// deployCheck is what inspectDeployed learned: the state of the label, the
// current label, and the registered versions when they were read (for a
// stale label, which a revert needs).
type deployCheck struct {
	state    deployedState
	current  string
	versions []registeredVersion
	// read is true when the details were read, so current is what the
	// server said ("" for no current version), not a read that failed.
	read bool
	// dag is the DAG's state from the same read of its details, nil when
	// they were not read. A deploy that changes nothing prints its next
	// step from it instead of reading the details again.
	dag *dagState
}

// inspectDeployed is checkDeployed with the versions it read.
func inspectDeployed(ctx context.Context, warn io.Writer, serverURL, token, dagID, label string) (deployCheck, error) {
	if dagID == "" || label == "" {
		return deployCheck{}, nil
	}
	base := strings.TrimRight(serverURL, "/") + "/api/v2/dags/" + url.PathEscape(dagID)
	var details struct {
		BundleVersion *string `json:"bundle_version"`
		dagDetailsRead
	}
	found, ok, err := getControlPlaneJSONFound(ctx, warn, base+"/details", token, label, &details)
	if err != nil {
		return deployCheck{}, err
	}
	if !found {
		// No such DAG yet: no version is current, which the register then
		// expects, so of two first deploys the slower is refused (#2816).
		return deployCheck{read: true}, nil
	}
	if !ok {
		return deployCheck{}, nil
	}
	current := ""
	if details.BundleVersion != nil {
		current = *details.BundleVersion
	}
	if state := classifyLabel(label, current, nil); state != deployUnknown || current == "" {
		dag := dagStateFromDetails(dagID, details.dagDetailsRead)
		return deployCheck{state: state, current: current, read: true, dag: &dag}, nil
	}
	versions, err := listRegisteredVersions(base, func(u string, page any) (bool, error) {
		return getControlPlaneJSON(ctx, warn, u, token, label, page)
	})
	if err != nil || versions == nil {
		return deployCheck{current: current, read: true}, err
	}
	registered := make([]string, 0, len(versions))
	for _, v := range versions {
		registered = append(registered, v.Label)
	}
	return deployCheck{state: classifyLabel(label, current, registered), current: current, versions: versions, read: true}, nil
}

// registeredVersion is one entry of GET /api/v2/dags/{dag_id}/dagVersions.
// IsCurrent is nil from a server that does not report it (Airflow); Image
// and BuildInfo are empty from such a server too. Every field but the two
// pointers is a value, so listRegisteredVersions can compare entries.
type registeredVersion struct {
	Label     string     `json:"bundle_version"`
	Number    int        `json:"version_number"`
	CreatedAt *time.Time `json:"created_at"`
	IsCurrent *bool      `json:"is_current"`
	Image     string     `json:"image"`
	// BuildInfo is where the version was built (#1702): the commit is what
	// decideRevert compares the checkout with.
	BuildInfo registeredBuild `json:"build_info"`
}

// registeredBuild is the part of a version's build_info a revert reads: the
// commit, and whether the checkout it was built from had uncommitted
// changes.
type registeredBuild struct {
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
}

// versionsPageSize is the page size listRegisteredVersions asks for.
const versionsPageSize = 100

// maxVersionsPages bounds listRegisteredVersions against a server that
// never ends its list.
const maxVersionsPages = 1000

// listRegisteredVersions reads every page of the versions of the DAG at base
// (.../api/v2/dags/{dag_id}) with get, which decodes one URL into a page and
// reports ok=false when nothing more should be read; the result is then nil.
// It moves by limit and offset until total_entries versions are read, as
// Airflow pages the list (a page may hold fewer than asked for, under
// maximum_page_limit), and stops at a page that adds nothing, as from a
// server that serves the whole list whatever the offset (Dexaflow). Deploy
// and status both read the versions with it, so an older version on a later
// page is stale for both.
func listRegisteredVersions(base string, get func(u string, page any) (bool, error)) ([]registeredVersion, error) {
	all := []registeredVersion{}
	seen := map[registeredVersion]bool{}
	for range maxVersionsPages {
		var page struct {
			DagVersions  []registeredVersion `json:"dag_versions"`
			TotalEntries *int                `json:"total_entries"`
		}
		u := fmt.Sprintf("%s/dagVersions?limit=%d&offset=%d", base, versionsPageSize, len(all))
		if ok, err := get(u, &page); !ok || err != nil {
			return nil, err
		}
		added := 0
		for _, v := range page.DagVersions {
			key := v
			key.CreatedAt, key.IsCurrent = nil, nil
			if !seen[key] {
				seen[key] = true
				all = append(all, v)
				added++
			}
		}
		if added == 0 || page.TotalEntries == nil || len(all) >= *page.TotalEntries {
			break
		}
	}
	return all, nil
}

// classifyLabel says what a DAG whose current version is labeled current
// (empty when it has none) and whose registered labels are registered holds
// for a content label: deployCurrent when it is the current version,
// deployStale when it is another registered version, deployUnknown
// otherwise, and always deployUnknown with no current version, since nothing
// then says this content is stale. deploy and status both decide with it, so
// what status calls in sync is what deploy skips.
func classifyLabel(label, current string, registered []string) deployedState {
	switch {
	case current == "":
		return deployUnknown
	case current == label:
		return deployCurrent
	case slices.Contains(registered, label):
		return deployStale
	}
	return deployUnknown
}

// getControlPlaneJSON GETs u and decodes a 2xx body into out. It reports
// ok=false and no error when the deploy should simply proceed: a 404, a 403,
// a network or read error, or a 5xx that a single retry did not cure. It
// returns an error when the deploy should stop: a 401, any other status, or a
// 2xx body it cannot decode.
func getControlPlaneJSON(ctx context.Context, warn io.Writer, u, token, label string, out any) (ok bool, err error) {
	_, ok, err = getControlPlaneJSONFound(ctx, warn, u, token, label, out)
	return ok, err
}

// getControlPlaneJSONFound is getControlPlaneJSON that also says whether the
// server answered the read with 404 (found false).
func getControlPlaneJSONFound(ctx context.Context, warn io.Writer, u, token, label string, out any) (found, ok bool, err error) {
	note := func(reason string) {
		slog.DebugContext(ctx, "pre-deploy check skipped", "url", u, "reason", reason)
		termf(warn, "note: could not check whether %s is already deployed (%s); deploying\n", label, reason)
	}
	status, body, err := getOnce(ctx, u, token)
	if err == nil && status >= http.StatusInternalServerError {
		status, body, err = getOnce(ctx, u, token)
	}
	switch {
	case err != nil:
		note(err.Error())
		return true, false, nil
	case status == http.StatusUnauthorized:
		return true, false, fmt.Errorf("checking whether %s is already deployed: %w", label, apiStatusError(status, body))
	case status == http.StatusNotFound:
		return false, false, nil
	case status == http.StatusForbidden || status >= http.StatusInternalServerError:
		note(fmt.Sprintf("server returned %d", status))
		return true, false, nil
	case status >= http.StatusMultipleChoices:
		return true, false, fmt.Errorf("checking whether %s is already deployed: %w; pass --force to deploy without the check",
			label, apiStatusError(status, body))
	}
	if derr := json.Unmarshal(body, out); derr != nil {
		return true, false, fmt.Errorf("checking whether %s is already deployed: decoding %s: %w; pass --force to deploy without the check", label, u, derr)
	}
	return true, true, nil
}

// getOnce performs one authenticated GET and returns its status and body.
func getOnce(ctx context.Context, u, token string) (status int, body []byte, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return 0, nil, fmt.Errorf("building request: %w", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := httpclient.NewHTTP(15 * time.Second).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close() //nolint:errcheck // read-only response body
	body, err = io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("reading the response: %w", err)
	}
	return resp.StatusCode, body, nil
}
