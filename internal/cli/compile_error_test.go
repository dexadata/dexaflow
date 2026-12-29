package cli

import (
	"strings"
	"testing"
)

// TestParserErrorSummary covers #D9 from the Lite dogfood audit (#212): when
// the parser fails on a broken dag.py the user previously got only the raw
// Python traceback (with our internal parser paths in it) dumped to the
// terminal. parserErrorSummary lifts the meaningful `*Error: message` line
// out of the traceback so the compile/validate caller can lead with a clean,
// one-line summary before the bounded traceback tail.
func TestParserErrorSummary(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		stderr string
		want   string
	}{
		{
			name: "syntax error",
			stderr: `  File "/tmp/dag.py", line 1
    this_is_not_python
                     ^
SyntaxError: invalid syntax`,
			want: "SyntaxError: invalid syntax",
		},
		{
			name: "name error wraps deep traceback",
			stderr: `Traceback (most recent call last):
  File "parser/leoflow_parser/compiler.py", line 73, in compile
    user_module = importlib.import_module(...)
  File "/tmp/dag.py", line 8, in <module>
    do_stuff(undefined)
NameError: name 'undefined' is not defined`,
			want: "NameError: name 'undefined' is not defined",
		},
		{
			name: "import error",
			stderr: `Traceback (most recent call last):
  File "/tmp/dag.py", line 1, in <module>
    from nonexistent import thing
ImportError: No module named 'nonexistent'`,
			want: "ImportError: No module named 'nonexistent'",
		},
		{
			name: "compile refusal names its class without the module path",
			stderr: `Traceback (most recent call last):
  File "/tmp/dag.py", line 13, in <module>
    square.expand(x=make_items())
NotImplementedError: dynamic task mapping

The above exception was the direct cause of the following exception:

Traceback (most recent call last):
  File "parser/leoflow_parser/compiler.py", line 257, in _load_dag
    raise error.raise_as(source)
leoflow_parser.errors.UnsupportedConstructError: failed to import dag.py, line 13: dynamic task mapping`,
			want: "UnsupportedConstructError: failed to import dag.py, line 13: dynamic task mapping",
		},
		{
			name:   "no python error pattern → empty",
			stderr: "some non-python output\nrandom line",
			want:   "",
		},
		{
			name:   "empty input",
			stderr: "",
			want:   "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parserErrorSummary(tc.stderr)
			if got != tc.want {
				t.Errorf("parserErrorSummary mismatch\n got: %q\nwant: %q", got, tc.want)
			}
		})
	}
}

// TestParserErrorSummaryPrefersUserError pins the precedence: when both the
// user's dag.py file and an internal parser file appear in the traceback, the
// summary should reflect the *last* error line: that is the actual cause,
// not an intermediate wrapper.
func TestParserErrorSummaryPrefersUserError(t *testing.T) {
	t.Parallel()
	stderr := `Traceback (most recent call last):
  File "parser/wrapper.py", line 12, in run
    raise WrapError("inner") from None
WrapError: inner
During handling of the above exception, another exception occurred:
  File "/tmp/dag.py", line 3, in <module>
    1/0
ZeroDivisionError: division by zero`
	got := parserErrorSummary(stderr)
	if !strings.Contains(got, "ZeroDivisionError") {
		t.Errorf("expected ZeroDivisionError (the deepest cause); got: %q", got)
	}
}

// An exception dag.py raises while it is imported is summarized with the DAG
// file and line of its deepest frame there, as Python's traceback names them
// (#3084): the one-line summary dropped that frame, so a ValueError from the
// DAG's own code showed no line at all.
func TestParserErrorSummaryNamesTheDAGLine(t *testing.T) {
	t.Parallel()
	const source = "/work/proj/dag.py"
	cases := []struct {
		name, stderr, want string
	}{
		{
			name: "plain exception from dag.py",
			stderr: `Traceback (most recent call last):
  File "/opt/parser/leoflow_parser/compiler.py", line 420, in _load_dags_shim
    runpy.run_path(source, run_name="__leoflow_dag__")
  File "<frozen runpy>", line 88, in _run_code
  File "/work/proj/dag.py", line 4, in <module>
    raise ValueError("bad start_date")
ValueError: bad start_date`,
			want: "ValueError: bad start_date (dag.py, line 4)",
		},
		{
			name: "deepest dag.py frame wins over the shim below it",
			stderr: `Traceback (most recent call last):
  File "/work/proj/dag.py", line 3, in <module>
    with DAG("g", schedule=make()):
  File "/work/proj/dag.py", line 9, in make
    return parse(x)
  File "/opt/parser/leoflow_parser/_shim/airflow/sdk/__init__.py", line 50, in parse
    raise ValueError("bad schedule")
ValueError: bad schedule`,
			want: "ValueError: bad schedule (dag.py, line 9)",
		},
		{
			name: "a refusal that already names the line is left as is",
			stderr: `Traceback (most recent call last):
  File "/work/proj/dag.py", line 13, in <module>
    square.expand(x=make_items())
NotImplementedError: dynamic task mapping

The above exception was the direct cause of the following exception:

Traceback (most recent call last):
  File "/opt/parser/leoflow_parser/compiler.py", line 257, in _load_dag
    raise error.raise_as(source)
leoflow_parser.errors.UnsupportedConstructError: failed to import /work/proj/dag.py, line 13: dynamic task mapping`,
			want: "UnsupportedConstructError: failed to import /work/proj/dag.py, line 13: dynamic task mapping",
		},
		{
			name: "no frame in the DAG file",
			stderr: `Traceback (most recent call last):
  File "/opt/parser/leoflow_parser/compiler.py", line 249, in _load_config
    raise ValueError("bad config")
ValueError: bad config`,
			want: "ValueError: bad config",
		},
		{
			name: "a sibling module keeps its own name",
			stderr: `Traceback (most recent call last):
  File "/work/proj/dag.py", line 2, in <module>
    import helpers
  File "/work/proj/helpers.py", line 7, in <module>
    raise ValueError("no token")
ValueError: no token`,
			want: "ValueError: no token (dag.py, line 2)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parserErrorSummaryAt(tc.stderr, source); got != tc.want {
				t.Errorf("parserErrorSummaryAt\n got: %q\nwant: %q", got, tc.want)
			}
		})
	}
}
