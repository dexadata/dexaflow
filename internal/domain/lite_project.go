package domain

import "strings"

// LiteProjectLink is the name of the symlink `dexaflow lite` keeps inside each
// DAG's venv directory (<venvs root>/<dag_id>/), pointing at the DAG's project
// directory. The subprocess executor follows it to give a task the files
// beside dag.py (helper modules, SQL, templates) that a build would copy into
// the image, since Lite runs each task from a temporary directory that holds
// the version's dag.py.
const LiteProjectLink = "dexaflow-project"

// LiteDagDirName makes a dag_id safe to use as one path component of the
// per-DAG directories of Lite (its venv and project view, under
// <venvs root>/<name>/). Letters, digits, '_' and '-' pass through; anything
// else becomes '_'. An empty string maps to "_" so it never names the parent
// directory. `dexaflow lite`, which writes those directories, and the
// subprocess executor, which reads them, both name them with it.
func LiteDagDirName(dagID string) string {
	if dagID == "" {
		return "_"
	}
	var b strings.Builder
	b.Grow(len(dagID))
	for _, r := range dagID {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
