package cli

import (
	"crypto/sha256"
	"encoding/hex"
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
// The view is a symlink, swapped in one rename, to a directory named by what
// it holds under liteProjectViews, so a task that starts during a reload
// sees the old view or the new one, never none. The view lives in the venv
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
		paths, perr := liteShippedPaths(abs, cfg)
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
// entries, a pattern expanded against dir as the COPY expands it.
func liteShippedPaths(dir string, cfg *domain.LeoflowConfig) ([]string, error) {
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
			continue
		}
		matches, gerr := filepath.Glob(filepath.Join(dir, p))
		if gerr != nil {
			return nil, fmt.Errorf("include_paths %q: %w", p, gerr)
		}
		for _, m := range matches {
			if rel, rerr := filepath.Rel(dir, m); rerr == nil {
				paths = append(paths, rel)
			}
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths), nil
}

// writeProjectView builds, under the venv's liteProjectViews, a directory of
// links to each of paths in dir (a nested path keeps its parent directories),
// named by its content so an unchanged view is reused. A path that does not
// exist is left out, as a task would not find it in an image either.
func writeProjectView(venv, dir string, paths []string) (string, error) {
	sum := sha256.Sum256([]byte(dir + "\x00" + strings.Join(paths, "\x00")))
	view := filepath.Join(venv, liteProjectViews, hex.EncodeToString(sum[:8]))
	if info, err := os.Stat(view); err == nil && info.IsDir() {
		return view, nil
	}
	tmp, err := os.MkdirTemp(filepath.Join(venv, liteProjectViews), ".new-")
	if err != nil {
		return "", fmt.Errorf("creating the project view of %s: %w", dir, err)
	}
	for _, p := range paths {
		if _, serr := os.Lstat(filepath.Join(dir, p)); serr != nil {
			continue
		}
		link := filepath.Join(tmp, p)
		if merr := os.MkdirAll(filepath.Dir(link), 0o750); merr != nil {
			_ = os.RemoveAll(tmp) //nolint:errcheck // best-effort cleanup of the unused view
			return "", fmt.Errorf("creating the project view of %s: %w", dir, merr)
		}
		if lerr := os.Symlink(filepath.Join(dir, p), link); lerr != nil {
			_ = os.RemoveAll(tmp) //nolint:errcheck // best-effort cleanup of the unused view
			return "", fmt.Errorf("linking %s into the project view: %w", p, lerr)
		}
	}
	if err := os.Rename(tmp, view); err != nil {
		_ = os.RemoveAll(tmp) //nolint:errcheck // best-effort cleanup of the unused view
		return "", fmt.Errorf("creating the project view of %s: %w", dir, err)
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
