#!/usr/bin/env bash
# selftest.sh: the case runner the self-tests of scripts/ share (#2985).
#
# Each gate under scripts/ keeps a self_test() behind --self-test. They used
# to carry their own copy of the same loop: run the gate, compare its exit
# code and a piece of its output with what the case expects, print "ok" or
# "FAIL", remember a failure. A self-test sources this file inside
# self_test(), so the gate itself runs without it:
#
#   self_test() {
#       local fail=0 tmp
#       . "$(dirname "${BASH_SOURCE[0]}")/selftest-harness.sh"
#       ...
#       st_expect "a clean tree passes" 0 "OK" check "$tmp/root"
#       st_summary
#   }
#
# st_expect and st_root_case set the caller's `fail` to 1 on a failed case
# (bash functions see their caller's locals), and st_summary turns it into the
# "self-test: PASS" or "self-test: FAIL" line and the exit code.
#
# Usage: scripts/selftest-harness.sh --self-test

# st_expect <name> <want-rc> <want-substring> <command...>: run the command,
# and pass when it exits <want-rc> and its output (stdout and stderr) holds
# <want-substring>. An empty substring matches any output.
st_expect() {
	local name="$1" want_rc="$2" want_msg="$3" rc=0 out
	shift 3
	out="$("$@" 2>&1)" || rc=$?
	if [ "$rc" != "$want_rc" ]; then
		printf '  FAIL %s (exit)\n    got:  %s\n    want: %s\n    out: %s\n' "$name" "$rc" "$want_rc" "$out"
		fail=1
		return 0
	fi
	case "$out" in
		*"$want_msg"*) printf '  ok   %s\n' "$name" ;;
		*) printf '  FAIL %s (message)\n    got: %q\n    want to contain: %q\n' "$name" "$out" "$want_msg"; fail=1 ;;
	esac
	return 0
}

# st_root_case <name> <want-rc> <want-substring> <mutator...>: the shape most
# gates test. It builds a passing fixture tree in "$tmp/case" with the
# caller's _mkroot <dir>, lets the mutator change it ("<mutator...> <dir>"),
# and expects `check <dir>` to answer as the case says.
st_root_case() {
	local name="$1" want_rc="$2" want_msg="$3" d="$tmp/case"
	shift 3
	rm -rf "$d"
	_mkroot "$d"
	"$@" "$d"
	st_expect "$name" "$want_rc" "$want_msg" check "$d"
}

# st_summary: print the verdict of the cases run so far and return 0 when none
# failed.
st_summary() {
	if [ "${fail:-0}" -eq 0 ]; then
		echo "self-test: PASS"
		return 0
	fi
	echo "self-test: FAIL"
	return 1
}

self_test() {
	local fail=0 tmp outer=0 got
	tmp="$(mktemp -d)"
	trap 'rm -rf "${tmp:-}"' RETURN
	_mkroot() { mkdir -p "$1"; printf 'good\n' >"$1/state"; }
	check() { grep -q good "$1/state" && echo "OK: good" && return 0; echo "FAIL: bad"; return 1; }
	_noop() { :; }
	_break() { printf 'bad\n' >"$1/state"; }
	_judge() { # <label> <want-fail> <runner...>: the runner's verdict, checked from outside
		local label="$1" want="$2"
		shift 2
		got="$( fail=0; "$@" >/dev/null; echo "$fail" )"
		if [ "$got" = "$want" ]; then printf '  ok   %s\n' "$label"; else printf '  FAIL %s: fail=%s, want %s\n' "$label" "$got" "$want"; outer=1; fi
	}
	_judge "a matching exit and message passes" 0 st_expect x 0 "hi" echo hi
	_judge "a wrong exit fails" 1 st_expect x 1 "hi" echo hi
	_judge "a missing message fails" 1 st_expect x 0 "bye" echo hi
	_judge "stderr counts as output" 0 st_expect x 0 "oops" sh -c 'echo oops >&2'
	_judge "an empty substring matches any output" 0 st_expect x 3 "" sh -c 'exit 3'
	_judge "st_root_case runs check on a fresh fixture" 0 st_root_case x 0 "OK: good" _noop
	_judge "st_root_case applies the mutator" 0 st_root_case x 1 "FAIL: bad" _break
	_judge "st_root_case rebuilds the fixture each time" 0 st_root_case x 0 "OK: good" _noop
	if got="$( fail=0; st_summary )" && [ "$got" = "self-test: PASS" ]; then
		printf '  ok   st_summary passes with no failure\n'
	else
		printf '  FAIL st_summary with no failure: %s\n' "$got"; outer=1
	fi
	if got="$( fail=1; st_summary )"; then
		printf '  FAIL st_summary exits 0 after a failure\n'; outer=1
	elif [ "$got" = "self-test: FAIL" ]; then
		printf '  ok   st_summary fails after a failure\n'
	else
		printf '  FAIL st_summary after a failure: %s\n' "$got"; outer=1
	fi
	fail="$outer"
	st_summary
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
	case "${1:-}" in
		--self-test) self_test ;;
		*) echo "usage: $0 --self-test (source it from a self_test())" >&2; exit 2 ;;
	esac
fi
