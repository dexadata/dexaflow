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
			want: "SyntaxError: invalid syntax (dag.py, line 1)",
		},
		{
			name: "name error wraps deep traceback",
			stderr: `Traceback (most recent call last):
  File "parser/leoflow_parser/compiler.py", line 73, in compile
    user_module = importlib.import_module(...)
  File "/tmp/dag.py", line 8, in <module>
    do_stuff(undefined)
NameError: name 'undefined' is not defined`,
			want: "NameError: name 'undefined' is not defined (dag.py, line 8)",
		},
		{
			name: "import error",
			stderr: `Traceback (most recent call last):
  File "/tmp/dag.py", line 1, in <module>
    from nonexistent import thing
ImportError: No module named 'nonexistent'`,
			want: "ImportError: No module named 'nonexistent' (dag.py, line 1)",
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

// TestParserErrorSummaryNamesDAGLine covers #3084: when dag.py raises a plain
// exception while it is imported, the one-line summary kept only the
// `*Error: message` line and dropped the `File "dag.py", line N` frame, so the
// user got no line number. The summary now names the DAG file and line of the
// deepest frame in that file, stays one line, and leaves a message that
// already names the line as is.
func TestParserErrorSummaryNamesDAGLine(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		stderr string
		want   string
	}{
		{
			name: "exception raised in dag.py names its line",
			stderr: `Traceback (most recent call last):
  File "/home/user/.dexaflow/pysrc/parser/leoflow_parser/compiler.py", line 404, in _load_dags_shim
    runpy.run_path(source, run_name="__leoflow_dag__")
  File "<frozen runpy>", line 88, in _run_code
  File "dag.py", line 4, in <module>
    raise ValueError("bad start_date")
ValueError: bad start_date`,
			want: "ValueError: bad start_date (dag.py, line 4)",
		},
		{
			name: "syntax error frame without a function name",
			stderr: `  File "dag.py", line 4
    x = 1 +
          ^
SyntaxError: invalid syntax`,
			want: "SyntaxError: invalid syntax (dag.py, line 4)",
		},
		{
			name: "exception in an imported module names the dag.py frame that imported it",
			stderr: `Traceback (most recent call last):
  File "dag.py", line 1, in <module>
    import helper_mod
  File "/tmp/project/helper_mod.py", line 7, in <module>
    raise KeyError("k")
KeyError: 'k'`,
			want: "KeyError: 'k' (dag.py, line 1)",
		},
		{
			name: "deepest dag.py frame wins",
			stderr: `Traceback (most recent call last):
  File "dag.py", line 3, in <module>
    main()
  File "dag.py", line 9, in main
    1 / 0
ZeroDivisionError: division by zero`,
			want: "ZeroDivisionError: division by zero (dag.py, line 9)",
		},
		{
			name: "chained exception uses the frame of the final traceback",
			stderr: `Traceback (most recent call last):
  File "dag.py", line 2, in <module>
    boom()
ValueError: inner

The above exception was the direct cause of the following exception:

Traceback (most recent call last):
  File "/home/user/.dexaflow/pysrc/parser/leoflow_parser/compiler.py", line 70, in compile_dag
    raise RuntimeError("outer")
RuntimeError: outer`,
			want: "RuntimeError: outer",
		},
		{
			name: "no frame in the DAG file",
			stderr: `Traceback (most recent call last):
  File "/home/user/.dexaflow/pysrc/parser/leoflow_parser/cli.py", line 25, in main
    spec = compile_dag(args.source, args.config, args.image, args.dag_version)
OSError: [Errno 2] No such file or directory`,
			want: "OSError: [Errno 2] No such file or directory",
		},
		{
			name: "message that already names the line is left as is",
			stderr: `Traceback (most recent call last):
  File "dag.py", line 13, in <module>
    square.expand(x=make_items())
leoflow_parser.errors.UnsupportedConstructError: failed to import dag.py, line 13: dynamic task mapping`,
			want: "UnsupportedConstructError: failed to import dag.py, line 13: dynamic task mapping",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := parserErrorSummary(tc.stderr)
			if got != tc.want {
				t.Errorf("parserErrorSummary mismatch\n got: %q\nwant: %q", got, tc.want)
			}
			if strings.Contains(got, "\n") {
				t.Errorf("summary is not one line: %q", got)
			}
		})
	}
}
