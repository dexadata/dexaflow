package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A Lite task runs from a temporary directory that holds its version's
// dag.py (the subprocess executor's materializeWorkDir). The rest of what the
// task may read, helper modules, SQL files, templates, a dbt project, reaches
// it through the DAG's project view: domain.LiteProjectLink in the DAG's venv
// directory, whose top-level entries the executor links in beside dag.py.
//
// The view holds what an image built from the project would carry, no more,
// so a DAG that runs in Lite runs in the cluster too (#20): the include_paths
// entries and the dbt group projects of the generated Dockerfile. A project
// that ships its own Dockerfile copies what its COPY lines say, which Lite
// does not read, so its view is the whole project, as is the view of a
// project whose dbt group is the project itself (COPY . of the generated
// Dockerfile).
//
// The view is a symlink, swapped in one rename, to a directory under
// liteProjectViews built afresh on every reload, so a task that starts
// during a reload sees the old view or the new one, never none. The view lives in the venv
// directory so it goes away with the venv when the DAG is removed
// (removeDagVenv).

// liteProjectViews is the directory, in the DAG's venv directory, that holds
// the project views domain.LiteProjectLink points at.
const liteProjectViews = domain.LiteProjectLink + ".d"

// linkDagProject points the DAG's project view at what a build of the
// project at projectPath, configured by cfg, would ship beside dag.py.
func linkDagProject(home, dagID, projectPath string, cfg *domain.LeoflowConfig) error {
	if cfg == nil {
		cfg = &domain.LeoflowConfig{DagSource: "dag.py"}
	}
	abs, err := filepath.Abs(projectPath)
	if err != nil {
		return fmt.Errorf("resolving project %s: %w", projectPath, err)
	}
	venv := dagVenvDir(home, dagID)
	if merr := os.MkdirAll(filepath.Join(venv, liteProjectViews), 0o750); merr != nil {
		return fmt.Errorf("creating the project view of %s: %w", abs, merr)
	}
	target := abs
	if !shipsWholeProject(abs, cfg) {
		paths, perr := liteShippedPaths(cfg)
		if perr != nil {
			return perr
		}
		if target, err = writeProjectView(venv, abs, paths); err != nil {
			return err
		}
	}
	return swapProjectView(venv, target)
}

// shipsWholeProject reports whether the image of the project at dir carries
// all of it (a dbt group at "." makes the generated Dockerfile COPY .), or
// what a project Dockerfile the build honors (projectDockerfile) copies,
// which Lite does not read.
func shipsWholeProject(dir string, cfg *domain.LeoflowConfig) bool {
	return projectDockerfile(dir, cfg, "") != "" || slices.Contains(dbtGroupProjectDirs(cfg), ".")
}

// liteShippedPaths lists, relative to dir, what the generated Dockerfile
// copies besides the DAG source: the dbt group projects and the include_paths
// entries. A path under another one in the list is dropped, since the parent
// already carries it. A pattern entry is left out: the generated Dockerfile
// copies it to a destination named by the pattern itself
// (COPY lib/*.sql /home/leoflow/lib/*.sql), not to the paths it matches, so a
// task finds nothing at those paths in the image either.
func liteShippedPaths(cfg *domain.LeoflowConfig) ([]string, error) {
	groups := dbtGroupProjectDirs(cfg)
	copied := map[string]bool{filepath.Base(cfg.DagSource): true}
	for _, g := range groups {
		copied[g] = true
	}
	extra, err := extraIncludePaths(cfg, copied)
	if err != nil {
		return nil, err
	}
	paths := slices.Clone(groups)
	for _, p := range extra {
		if !strings.ContainsAny(p, "*?[") {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	var kept []string
	for _, p := range slices.Compact(paths) {
		if !slices.ContainsFunc(kept, func(k string) bool { return strings.HasPrefix(p, k+string(filepath.Separator)) }) {
			kept = append(kept, p)
		}
	}
	return kept, nil
}

// writeProjectView builds, under the venv's liteProjectViews, a new
// directory of links to each of paths in dir (a nested path keeps its parent
// directories). It is built again on every reload, so a path created since
// the last one appears. A path that does not exist is left out, as a task
// would not find it in an image either.
func writeProjectView(venv, dir string, paths []string) (string, error) {
	view, err := os.MkdirTemp(filepath.Join(venv, liteProjectViews), "view-")
	if err != nil {
		return "", fmt.Errorf("creating the project view of %s: %w", dir, err)
	}
	for _, p := range paths {
		if _, serr := os.Lstat(filepath.Join(dir, p)); serr != nil {
			continue
		}
		link := filepath.Join(view, p)
		if merr := os.MkdirAll(filepath.Dir(link), 0o750); merr != nil {
			_ = os.RemoveAll(view) //nolint:errcheck // best-effort cleanup of the unused view
			return "", fmt.Errorf("creating the project view of %s: %w", dir, merr)
		}
		if lerr := os.Symlink(filepath.Join(dir, p), link); lerr != nil {
			_ = os.RemoveAll(view) //nolint:errcheck // best-effort cleanup of the unused view
			return "", fmt.Errorf("linking %s into the project view: %w", p, lerr)
		}
	}
	return view, nil
}

// swapProjectView points domain.LiteProjectLink at target in one rename, then
// removes the views nothing points at any more.
func swapProjectView(venv, target string) error {
	link := filepath.Join(venv, domain.LiteProjectLink)
	if current, err := os.Readlink(link); err != nil || current != target {
		tmp := link + ".tmp"
		_ = os.Remove(tmp) //nolint:errcheck // a leftover from an interrupted reload, if any
		if err := os.Symlink(target, tmp); err != nil {
			return fmt.Errorf("linking the project view: %w", err)
		}
		if err := os.Rename(tmp, link); err != nil {
			_ = os.Remove(tmp) //nolint:errcheck // best-effort cleanup of the unused link
			return fmt.Errorf("linking the project view: %w", err)
		}
	}
	views := filepath.Join(venv, liteProjectViews)
	entries, err := os.ReadDir(views)
	if err != nil {
		return nil //nolint:nilerr // pruning old views is housekeeping; the view is in place
	}
	for _, e := range entries {
		if p := filepath.Join(views, e.Name()); p != target {
			_ = os.RemoveAll(p) //nolint:errcheck // housekeeping; a later reload tries again
		}
	}
	return nil
}
