#!/usr/bin/env bash
# Run a network step of CI again when it fails, a bounded number of times.
#
# A tool install from the Go module proxy, a binary from a release CDN or a
# GitHub API read fails a whole job on one 5xx or reset, before any test runs,
# and on main that turns the branch red for a reason no code change caused
# (2026-11-05: a k3d 504, an empty API answer in the coverage badge job). The
# steps that still had no retry are listed in #2372; this wraps them.
#
# The command's stdout is held until it succeeds, so a caller that captures it
# (`x=$(ci-retry.sh gh api ...)`) never sees the partial output of a failed
# attempt. stderr passes through, so every failure stays in the log.
#
# Only for steps that are safe to repeat: a download, an install, a read.
#
# Usage:
#   scripts/ci-retry.sh [-n attempts] [-d first-delay-seconds] <command> [args...]
#   scripts/ci-retry.sh --self-test
#
# Defaults: 4 attempts, waiting 10, 20, then 30 seconds between them.
# CI_RETRY_DELAY overrides the first delay (tests use 0).
set -euo pipefail

retry() {
	local attempts=4 delay="${CI_RETRY_DELAY:-10}"
	while [ $# -gt 0 ]; do
		case "$1" in
		-n) attempts="$2"; shift 2 ;;
		-d) delay="$2"; shift 2 ;;
		--) shift; break ;;
		*) break ;;
		esac
	done
	[ $# -gt 0 ] || { echo "ci-retry: no command given" >&2; return 2; }
	[[ "$attempts" =~ ^[1-9][0-9]*$ && "$delay" =~ ^[0-9]+$ ]] || { echo "ci-retry: -n needs a positive count and -d a number of seconds" >&2; return 2; }
	local out i rc=0
	out="$(mktemp)"
	for ((i = 1; i <= attempts; i++)); do
		rc=0
		"$@" >"$out" || rc=$?
		if [ "$rc" = 0 ]; then
			cat "$out"; rm -f "$out"; return 0
		fi
		if [ "$i" -lt "$attempts" ]; then
			echo "ci-retry: attempt $i/$attempts of '$1' failed (exit $rc), retrying in $((delay * i))s" >&2
			sleep $((delay * i))
		fi
	done
	rm -f "$out"
	echo "ci-retry: '$1' failed $attempts times (last exit $rc)" >&2
	return "$rc"
}

self_test() {
	local fail=0 d c
	_eq() { [ "$1" = "$2" ] || { echo "FAIL: $3: got '$1', want '$2'"; fail=1; }; }
	d="$(mktemp -d)"
	# flaky <n>: fails (exit 7, with partial stdout) until its n-th call.
	c="$d/count"
	flaky() {
		local k; k=$(($(cat "$c" 2>/dev/null || echo 0) + 1)); echo "$k" >"$c"
		if [ "$k" -lt "$1" ]; then echo "partial $k"; return 7; fi
		echo "ok on $k"
	}
	export -f flaky; export c
	_eq "$(CI_RETRY_DELAY=0 retry flaky 3 2>/dev/null)" "ok on 3" "succeeds on the third attempt and prints only that attempt's stdout"
	rm -f "$c"
	local rc=0; CI_RETRY_DELAY=0 retry -n 2 flaky 5 >/dev/null 2>&1 || rc=$?
	_eq "$rc" 7 "gives up after -n attempts with the command's exit status"
	_eq "$(cat "$c")" 2 "runs exactly -n attempts"
	rm -f "$c"
	_eq "$(CI_RETRY_DELAY=0 retry flaky 1 2>/dev/null)" "ok on 1" "a first success runs once"
	_eq "$(cat "$c")" 1 "and does not run again"
	rc=0; retry >/dev/null 2>&1 || rc=$?
	_eq "$rc" 2 "no command is a usage error"
	rc=0; retry -n 0 true >/dev/null 2>&1 || rc=$?
	_eq "$rc" 2 "zero attempts is a usage error"
	rm -rf "$d"
	[ "$fail" = 0 ] && echo "ci-retry self-test: OK"
	return "$fail"
}

case "${1:-}" in
--self-test) self_test ;;
*) retry "$@" ;;
esac
