package cli

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const assessBashImport = "from airflow.sdk import DAG\nfrom airflow.providers.standard.operators.bash import BashOperator\n"

func writeDAGs(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// realParser points the command at this repository's parser.
func realParser(t *testing.T) string {
	t.Helper()
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}
	if exec.CommandContext(t.Context(), py, "-c", "import sys; sys.exit(sys.version_info < (3, 11))").Run() != nil { //nolint:gosec // G204: the interpreter LookPath found
		t.Skip("python3 is older than 3.11")
	}
	src, err := filepath.Abs("../../parser")
	if err != nil {
		t.Fatal(err)
	}
	stub := filepath.Join(t.TempDir(), "parser.sh")
	writeExecutable(t, stub, "#!/usr/bin/env bash\nPYTHONDONTWRITEBYTECODE=1 PYTHONPATH='"+src+"' exec '"+py+"' -m leoflow_parser \"$@\"\n")
	return stub
}

func TestAssessReportsEveryFileOfAFolder(t *testing.T) {
	dir := writeDAGs(t, map[string]string{
		"ok.py":          assessBashImport + "with DAG('ok'):\n    BashOperator(task_id='a', bash_command='true')\n",
		"team/old.py":    "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\nwith DAG('old'):\n    BashOperator(task_id='a', bash_command='true')\n",
		"rule.py":        assessBashImport + "with DAG('rule'):\n    BashOperator(task_id='a', bash_command='true', trigger_rule='one_done')\n",
		"exits.py":       "# airflow dag\nimport os\nos._exit(0)\n",
		"hangs.py":       "# airflow dag\nimport time\ntime.sleep(60)\n",
		"helpers.py":     "X = 1\n",
		".venv/lib.py":   "raise RuntimeError('airflow dag')\n",
		"notes/dag.text": "airflow dag",
	})
	parser := realParser(t)
	// A fresh home makes the command extract the bundled parser, and the notice
	// of that must not end up in the JSON document.
	t.Setenv("HOME", t.TempDir())
	out, _, err := run(t, "assess", dir, "--output", "json", "--timeout", "5s", "--parser-cmd", parser)
	if err != nil {
		t.Fatalf("assess: %v", err)
	}
	var rep assessReport
	if uerr := json.Unmarshal([]byte(out), &rep); uerr != nil {
		t.Fatalf("stdout is not one JSON document: %v\n%s", uerr, out)
	}
	got := map[string]string{}
	for _, f := range rep.Files {
		rel, rerr := filepath.Rel(dir, f.Source)
		if rerr != nil {
			t.Fatal(rerr)
		}
		got[filepath.ToSlash(rel)] = f.DAGs[0].Status
	}
	want := map[string]string{
		"ok.py": assessReady, "team/old.py": assessEdits, "rule.py": assessBlocked,
		"exits.py": assessUnreadable, "hangs.py": assessUnreadable,
	}
	if len(got) != len(want) {
		t.Errorf("assessed %v, want %v", got, want)
	}
	for name, status := range want {
		if got[name] != status {
			t.Errorf("%s is %q, want %q", name, got[name], status)
		}
	}

	out, _, err = run(t, "assess", filepath.Join(dir, "rule.py"), "--parser-cmd", parser)
	if err != nil {
		t.Fatalf("assess one file: %v", err)
	}
	for _, s := range []string{"Assessed 1 file(s)", "1 DAG(s), and 0 file(s)", "BLOCKED", "task a: ", "one_done"} {
		if !strings.Contains(out, s) {
			t.Errorf("report lacks %q:\n%s", s, out)
		}
	}
}

func TestAssessNamesAParserThatCannotAssess(t *testing.T) {
	dir := writeDAGs(t, map[string]string{"a.py": "# airflow dag\n"})
	t.Setenv("HOME", t.TempDir())
	stub := filepath.Join(t.TempDir(), "old-parser.sh")
	writeExecutable(t, stub, "#!/usr/bin/env bash\necho \"invalid choice: 'assess'\" >&2\nexit 2\n")
	_, _, err := run(t, "assess", dir, "--parser-cmd", stub)
	if err == nil || !strings.Contains(err.Error(), "invalid choice") {
		t.Fatalf("err = %v, want the parser's own message", err)
	}
}

func TestAssessRefusesBadInput(t *testing.T) {
	dir := writeDAGs(t, map[string]string{"a.py": "# airflow dag\n"})
	empty := t.TempDir()
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no DAG files":   {[]string{empty}, "no Airflow DAG files"},
		"missing folder": {[]string{filepath.Join(empty, "nope")}, "reading the DAGs folder"},
		"output":         {[]string{dir, "--output", "xml"}, "--output must be"},
		"timeout":        {[]string{dir, "--timeout", "0s"}, "--timeout must be"},
		"python path":    {[]string{dir, "--python-path", filepath.Join(empty, "nope")}, "is not a folder"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := run(t, append([]string{"assess"}, tc.args...)...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}
