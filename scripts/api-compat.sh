#!/usr/bin/env bash
# Fail a pull request that breaks a public API without saying so.
#
# Three surfaces are public and versioned (AGENTS.md, principle 8): the agent
# gRPC protocol in proto/, the REST API described by docs/api/openapi.yaml, and
# the Go packages under pkg/ (the client generated from that document, and the
# packages that embed or extend the server, ADR 0099). buf.yaml has carried
# `breaking: FILE` for a long time and nothing ever ran `buf breaking`; there
# was no diff of the OpenAPI document and none of the Go client either, so a
# removed field, path or exported symbol reached main whenever a reviewer
# missed it (#1554).
#
# This compares each surface against the base branch:
#   - proto/          buf breaking, with the rules buf.yaml selects
#   - OpenAPI         oasdiff breaking, failing on ERR level changes
#   - every package under pkg/   apidiff, incompatible changes only; a
#     package the Experimental table of the stability page names (pkg/mcp)
#     is compared and its breaks are listed, but they do not fail the check,
#     since an Experimental surface may change in any minor (ADR 0133)
#   - the Helm values, dexaflow.yaml, the DAG schema, the CLI and the server
#     settings, which ADR 0133 also declares stable: scripts/surface-compat.py,
#     where a removed value, key, variable, command or flag is a break and
#     what the stability page marks Experimental is left out (#3074)
#
# It runs a second time against the last GA tag (API_COMPAT_AGAINST=ga), so a
# break that lands in two steps, or several breaks between a GA and the next
# minor, are seen together. There the question is what users of that GA will
# meet, not what this pull request does: a break passes when the head's
# pending changelog (its fragments, or the [Unreleased] section an rc folded)
# has an entry of kind Breaking, Changed or Removed. The label is per pull
# request, so it plays no part against the GA.
#
# A break is allowed when it is intended and announced: the pull request
# carries the `breaking-change` label AND adds a changelog fragment of kind
# Breaking, Changed or Removed (the fragment is what tells users; the label is what tells
# reviewers). Either one alone is not enough.
#
# A tool that cannot run is a failure, never a pass: a gate that did not look
# must not report that it found nothing.
#
# Not named check-*.sh on purpose: cut-release.sh runs every scripts/check-*.sh
# bare, with no base checkout and none of these tools.
#
# Usage:
#   BREAKING_CHANGE_LABEL=0|1 scripts/api-compat.sh <base-checkout-dir>
#       Run from the head checkout. <base-checkout-dir> is a checkout of the
#       base branch (CI makes one with `git worktree add`).
#   API_COMPAT_AGAINST=ga scripts/api-compat.sh <ga-checkout-dir>
#       The same checks against a checkout of the last GA tag.
#   scripts/api-compat.sh --self-test
#
# Locally, against main:
#   git worktree add /tmp/base origin/main
#   scripts/api-compat.sh /tmp/base
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LABEL="breaking-change"
OPENAPI="docs/api/openapi.yaml"
# The Go packages to compare: every package under pkg/ in the head, found by
# run() unless set (the self-test sets it). A package the base does not have
# yet is new, so it has nothing to break.
GO_PKGS=()
# The packages under pkg/ that the stability page marks Experimental, as
# ./pkg/<path>: set by run() from the base and the head (the self-test sets it).
GO_EXPERIMENTAL=()
FRAGMENT_DIR=".changes/unreleased"
ANNOUNCE_KINDS_RE='^(Breaking|Changed|Removed)$'

# fragment_kind <file>: the `kind:` of a changelog fragment, empty when none.
fragment_kind() {
	sed -nE 's/^kind:[[:space:]]*"?([A-Za-z]+)"?[[:space:]]*$/\1/p' "$1" 2>/dev/null | head -1
}

# new_fragment_kinds <head-dir> <base-dir>: the kind of every changelog
# fragment the head adds over the base, one per line.
new_fragment_kinds() {
	local head="$1" base="$2" f
	[ -d "$head/$FRAGMENT_DIR" ] || return 0
	for f in "$head/$FRAGMENT_DIR"/*.yaml "$head/$FRAGMENT_DIR"/*.yml; do
		[ -f "$f" ] || continue
		[ -e "$base/$FRAGMENT_DIR/$(basename "$f")" ] && continue
		fragment_kind "$f"
	done
}

# pending_announced <head-dir>: true when the head's pending changelog has an
# entry of kind Breaking, Changed or Removed: a fragment, or a heading of that
# kind in [Unreleased] (an rc folds the fragments there).
pending_announced() {
	local head="$1" f
	for f in "$head/$FRAGMENT_DIR"/*.yaml "$head/$FRAGMENT_DIR"/*.yml; do
		[ -f "$f" ] || continue
		[[ "$(fragment_kind "$f")" =~ $ANNOUNCE_KINDS_RE ]] && return 0
	done
	[ -f "$head/CHANGELOG.md" ] || return 1
	awk '/^## \[Unreleased\]/ { u = 1; next } u && /^## / { exit } u && /^### (Breaking|Changed|Removed)[[:space:]]*$/ { found = 1 } END { exit !found }' "$head/CHANGELOG.md"
}

# decide_ga <found-breaks:0|1> <announced:0|1>: the decision against the last
# GA tag. Returns 0 when the pull request may merge.
decide_ga() {
	if [ "$1" != 1 ]; then
		echo "OK: no breaking change to a stable surface since the last GA."
		return 0
	fi
	if [ "$2" = 1 ]; then
		echo "OK: the breaks above since the last GA are announced in the pending changelog."
		return 0
	fi
	echo "FAIL: since the last GA this branch breaks a stable surface (see above), and its pending changelog announces no break."
	echo "Restore compatibility, or add a changelog fragment of kind Breaking, Changed or Removed that names the break (make changelog)."
	return 1
}

# decide <found-breaks:0|1> <label:0|1> <new fragment kinds, newline separated>
# Returns 0 when the pull request may merge.
decide() {
	local breaks="$1" label="$2" kinds="$3" announced=0
	if [ "$breaks" != 1 ]; then
		echo "OK: no breaking change to a public API."
		return 0
	fi
	if grep -qE "$ANNOUNCE_KINDS_RE" <<<"$kinds"; then announced=1; fi
	if [ "$label" = 1 ] && [ "$announced" = 1 ]; then
		echo "OK: the breaking change above is intended (label '$LABEL') and announced in a changelog fragment."
		return 0
	fi
	echo "FAIL: this pull request breaks a public API (see above)."
	echo "If the break is a mistake, restore compatibility. If it is intended, it needs both:"
	[ "$label" = 1 ] || echo "  - the '$LABEL' label on the pull request (a maintainer applies it), and"
	[ "$announced" = 1 ] || echo "  - a changelog fragment of kind Breaking, Changed or Removed that names the break (make changelog)."
	return 1
}

# Each check prints what it found and returns 0 (nothing), 1 (a break) or
# 2 (the tool could not run).
proto_breaks() { # <base-dir>
	local out rc=0
	command -v buf >/dev/null 2>&1 || { echo "buf is not installed"; return 2; }
	[ -f "$1/buf.yaml" ] || { echo "base has no buf.yaml: no proto to compare"; return 0; }
	out=$(cd "$ROOT" && buf breaking --against "$1" 2>&1) || rc=$?
	printf '%s\n' "$out" | awk 'NF'
	# buf exits 100 when it reports annotations (breaks); anything else
	# non-zero is a tool or input error.
	case "$rc" in 0) return 0 ;; 100) return 1 ;; *) return 2 ;; esac
}

openapi_breaks() { # <base-dir>
	local out rc=0
	command -v oasdiff >/dev/null 2>&1 || { echo "oasdiff is not installed"; return 2; }
	[ -f "$1/$OPENAPI" ] || { echo "base has no $OPENAPI: nothing to compare"; return 0; }
	out=$(oasdiff breaking "$1/$OPENAPI" "$ROOT/$OPENAPI" --fail-on ERR --format text 2>&1) || rc=$?
	printf '%s\n' "$out" | awk 'NF'
	[ "$rc" -eq 0 ] && return 0
	# --fail-on ERR exits 1 on an ERR level change; an unreadable document
	# also exits non-zero, but says so without listing any change.
	if grep -qE '^error[[:space:]]' <<<"$out"; then return 1; fi
	return 2
}

go_breaks() { # <base-dir>
	local tmp pkg out found=0
	command -v apidiff >/dev/null 2>&1 || { echo "apidiff is not installed"; return 2; }
	tmp=$(mktemp -d)
	for pkg in "${GO_PKGS[@]}"; do
		if [ ! -d "$1/$pkg" ]; then
			echo "$pkg: not in the base, nothing to compare"; continue
		fi
		if ! (cd "$1" && apidiff -w "$tmp/old" "$pkg") >"$tmp/err" 2>&1; then
			cat "$tmp/err"; rm -rf "$tmp"; return 2
		fi
		if ! out=$(cd "$ROOT" && apidiff -incompatible "$tmp/old" "$pkg" 2>&1); then
			printf '%s\n' "$out"; rm -rf "$tmp"; return 2
		fi
		[ -n "$(printf '%s' "$out" | awk 'NF')" ] || continue
		if go_pkg_experimental "$pkg"; then
			printf '%s (Experimental on the stability page: listed, not counted):\n%s\n' "$pkg" "$out"
			continue
		fi
		printf '%s:\n%s\n' "$pkg" "$out"; found=1
	done
	rm -rf "$tmp"
	return "$found"
}

# go_pkg_experimental <./pkg/path>: true when the package, or a package it is
# under, is in GO_EXPERIMENTAL.
go_pkg_experimental() {
	local e
	for e in "${GO_EXPERIMENTAL[@]}"; do
		[ "$1" = "$e" ] || [[ "$1" == "$e"/* ]] && return 0
	done
	return 1
}

# experimental_go_pkgs <checkout>...: the pkg/ names the Experimental table of
# each checkout's stability page lists, as ./pkg/<path>, one per line.
experimental_go_pkgs() {
	local root
	for root in "$@"; do
		python3 "$ROOT/scripts/surface-compat.py" --experimental "$root"
	done | sed -nE 's#^(\./)?(pkg/[A-Za-z0-9_./-]+)$#./\2#p' | sed 's#/$##' | sort -u
}

surfaces_breaks() { # <base-dir>
	local out rc=0
	command -v python3 >/dev/null 2>&1 || { echo "python3 is not installed"; return 2; }
	out=$(python3 "$ROOT/scripts/surface-compat.py" "$1" "$ROOT" 2>&1) || rc=$?
	printf '%s\n' "$out" | awk 'NF'
	case "$rc" in 0) return 0 ;; 1) return 1 ;; *) return 2 ;; esac
}

# public_go_pkgs: every Go package under pkg/ in the head, as ./pkg/<path>,
# one per line. A failure to list them is a failure of the check.
public_go_pkgs() {
	(cd "$ROOT" && go list -f '{{.Dir}}' ./pkg/...) | sed "s#^$ROOT/#./#"
}

run() { # <base-dir>
	local base="$1" name out rc breaks=0 broken=0
	[ -d "$base" ] || { echo "FAIL: base checkout '$base' is not a directory" >&2; return 2; }
	base="$(cd "$base" && pwd)"
	if [ "${#GO_PKGS[@]}" -eq 0 ]; then
		mapfile -t GO_PKGS < <(public_go_pkgs) || true
		[ "${#GO_PKGS[@]}" -gt 0 ] || { echo "FAIL: no Go package found under pkg/" >&2; return 2; }
	fi
	if [ "${#GO_EXPERIMENTAL[@]}" -eq 0 ]; then
		mapfile -t GO_EXPERIMENTAL < <(experimental_go_pkgs "$base" "$ROOT") || true
	fi
	local against="${API_COMPAT_AGAINST:-base}" what="the base branch"
	# Against the GA a listed break is a warning: whether it fails depends on
	# the changelog, and decide_ga says so in the line that ends the run.
	local level=error
	[ "$against" = ga ] && { what="the last GA tag"; level=warning; }
	for name in proto openapi go surfaces; do
		rc=0; out=$("${name}_breaks" "$base" 2>&1) || rc=$?
		case "$rc" in
			0) echo "OK   ${name}: no breaking change" ;;
			1) echo "::${level}::${name}: breaking change against $what"; printf '%s\n' "$out" | sed 's/^/     /'; breaks=1 ;;
			*) echo "::error::${name}: the check could not run"; printf '%s\n' "$out" | sed 's/^/     /'; broken=1 ;;
		esac
	done
	[ "$broken" -eq 0 ] || { echo "FAIL: at least one API check could not run; fix the job, not the pull request."; return 2; }
	if [ "$against" = ga ]; then
		local announced=0
		pending_announced "$ROOT" && announced=1
		decide_ga "$breaks" "$announced"
		return
	fi
	decide "$breaks" "${BREAKING_CHANGE_LABEL:-0}" "$(new_fragment_kinds "$ROOT" "$base")"
}

self_test() {
	local tmp fail=0 out rc
	tmp=$(mktemp -d); trap 'rm -rf "$tmp"' RETURN
	_expect() { # <name> <want-rc> <want-substring> -- cmd...
		local name="$1" want="$2" msg="$3"; shift 4
		rc=0; out=$("$@" 2>&1) || rc=$?
		if [ "$rc" != "$want" ]; then printf '  FAIL %s: exit %s, want %s\n%s\n' "$name" "$rc" "$want" "$out"; fail=1; return; fi
		case "$out" in
			*"$msg"*) printf '  ok   %s\n' "$name" ;;
			*) printf '  FAIL %s: output lacks %q\n%s\n' "$name" "$msg" "$out"; fail=1 ;;
		esac
	}

	# The decision.
	_expect "no break passes" 0 "no breaking change" -- decide 0 0 ""
	_expect "a break with nothing fails" 1 "breaking-change" -- decide 1 0 ""
	_expect "a break with the label only fails" 1 "Breaking, Changed or Removed" -- decide 1 1 ""
	_expect "a break with a fragment only fails" 1 "label" -- decide 1 0 "Removed"
	_expect "a break with the label and a Fixed fragment fails" 1 "Breaking, Changed or Removed" -- decide 1 1 "Fixed"
	_expect "a break with the label and a Changed fragment passes" 0 "announced" -- decide 1 1 $'Fixed\nChanged'
	_expect "a break with the label and a Removed fragment passes" 0 "announced" -- decide 1 1 "Removed"
	_expect "a break with the label and a Breaking fragment passes" 0 "announced" -- decide 1 1 "Breaking"

	# Against the last GA: the pending changelog decides, not the label.
	_expect "ga: no break passes" 0 "since the last GA" -- decide_ga 0 0
	_expect "ga: an unannounced break fails" 1 "announces no break" -- decide_ga 1 0
	_expect "ga: an announced break passes" 0 "announced" -- decide_ga 1 1
	mkdir -p "$tmp/p1/$FRAGMENT_DIR" "$tmp/p2" "$tmp/p3"
	printf 'kind: Removed\nbody: x\n' >"$tmp/p1/$FRAGMENT_DIR/r.yaml"
	printf '# C\n\n## [Unreleased]\n\n### Changed\n\n- y\n\n## [1.0.0] - 2026-01-01\n' >"$tmp/p2/CHANGELOG.md"
	printf '# C\n\n## [Unreleased]\n\n### Fixed\n\n- y\n\n## [1.0.0] - 2026-01-01\n\n### Removed\n\n- old\n' >"$tmp/p3/CHANGELOG.md"
	_expect "ga: a pending Removed fragment announces" 0 "" -- pending_announced "$tmp/p1"
	_expect "ga: a Changed heading in [Unreleased] announces" 0 "" -- pending_announced "$tmp/p2"
	_expect "ga: a Removed heading of a dated section does not" 1 "" -- pending_announced "$tmp/p3"

	# Which fragments are new.
	mkdir -p "$tmp/h/$FRAGMENT_DIR" "$tmp/b/$FRAGMENT_DIR"
	printf 'kind: Fixed\nbody: old\n' >"$tmp/h/$FRAGMENT_DIR/old.yaml"
	cp "$tmp/h/$FRAGMENT_DIR/old.yaml" "$tmp/b/$FRAGMENT_DIR/old.yaml"
	printf 'kind: Removed\nbody: x\n' >"$tmp/h/$FRAGMENT_DIR/new.yaml"
	_expect "only fragments the head adds count" 0 "Removed" -- new_fragment_kinds "$tmp/h" "$tmp/b"
	[ "$(new_fragment_kinds "$tmp/h" "$tmp/b")" = "Removed" ] ||
		{ echo "  FAIL a fragment already on the base was counted"; fail=1; }

	# The checks themselves, against fixtures, wherever the tools are installed.
	# CI installs all three in the job that runs this gate; the self-test runner
	# has none of them, and the decision above is what it covers there.
	if command -v oasdiff >/dev/null 2>&1; then
		mkdir -p "$tmp/oa/b/docs/api" "$tmp/oa/h/docs/api"
		cat >"$tmp/oa/b/$OPENAPI" <<-'YAML'
		openapi: 3.0.3
		info: {title: t, version: "1"}
		paths:
		  /a:
		    get:
		      responses: {"200": {description: ok}}
		  /b:
		    get:
		      responses: {"200": {description: ok}}
		YAML
		sed '/^  \/b:/,$d' "$tmp/oa/b/$OPENAPI" >"$tmp/oa/h/$OPENAPI"
		_expect "oasdiff: a removed path is a break" 1 "/b" -- env ROOT="$tmp/oa/h" bash -c "$(declare -f openapi_breaks); OPENAPI=$OPENAPI; openapi_breaks $tmp/oa/b"
		_expect "oasdiff: an unchanged document is not" 0 "" -- env ROOT="$tmp/oa/b" bash -c "$(declare -f openapi_breaks); OPENAPI=$OPENAPI; openapi_breaks $tmp/oa/b"
	else
		echo "  skip oasdiff fixtures: oasdiff not installed"
	fi
	if command -v apidiff >/dev/null 2>&1 && command -v go >/dev/null 2>&1; then
		local d
		for d in b h; do
			mkdir -p "$tmp/go/$d/pkg/client"
			printf 'module example.test/m\n\ngo 1.22\n' >"$tmp/go/$d/go.mod"
		done
		printf 'package client\n\nfunc Keep() {}\n\nfunc Gone() {}\n' >"$tmp/go/b/pkg/client/c.go"
		printf 'package client\n\nfunc Keep() {}\n\nfunc Added() {}\n' >"$tmp/go/h/pkg/client/c.go"
		_expect "apidiff: a removed exported func is a break" 1 "Gone" -- env ROOT="$tmp/go/h" bash -c "$(declare -f go_breaks go_pkg_experimental); GO_PKGS=(./pkg/client); go_breaks $tmp/go/b"
		_expect "apidiff: an added func is not" 0 "" -- env ROOT="$tmp/go/b" bash -c "$(declare -f go_breaks go_pkg_experimental); GO_PKGS=(./pkg/client); go_breaks $tmp/go/b"
		mkdir -p "$tmp/go/h/pkg/extra/sub"
		printf 'package sub\n\nfunc New() {}\n' >"$tmp/go/h/pkg/extra/sub/s.go"
		[ "$(env ROOT="$tmp/go/h" bash -c "$(declare -f public_go_pkgs); public_go_pkgs" | tr '\n' ' ')" = "./pkg/client ./pkg/extra/sub " ] ||
			{ echo "  FAIL public_go_pkgs did not list every package under pkg/"; fail=1; }
		mkdir -p "$tmp/go/b/pkg/exp" "$tmp/go/h/pkg/exp"
		printf 'package exp\n\nfunc Gone() {}\n' >"$tmp/go/b/pkg/exp/e.go"
		printf 'package exp\n' >"$tmp/go/h/pkg/exp/e.go"
		_expect "apidiff: a break in an Experimental package is listed, not counted" 0 "listed, not counted" -- env ROOT="$tmp/go/h" bash -c "$(declare -f go_breaks go_pkg_experimental); GO_PKGS=(./pkg/exp); GO_EXPERIMENTAL=(./pkg/exp); go_breaks $tmp/go/b"
		_expect "apidiff: the same break in a stable package counts" 1 "Gone" -- env ROOT="$tmp/go/h" bash -c "$(declare -f go_breaks go_pkg_experimental); GO_PKGS=(./pkg/exp); GO_EXPERIMENTAL=(); go_breaks $tmp/go/b"
		_expect "apidiff: a package new in the head has nothing to break" 0 "not in the base" -- env ROOT="$tmp/go/h" bash -c "$(declare -f go_breaks go_pkg_experimental); GO_PKGS=(./pkg/extra/sub); go_breaks $tmp/go/b"
	else
		echo "  skip apidiff fixtures: apidiff not installed"
	fi
	if command -v buf >/dev/null 2>&1; then
		local d
		for d in b h; do
			mkdir -p "$tmp/pb/$d/proto"
			printf 'version: v2\nmodules:\n  - path: proto\nbreaking:\n  use:\n    - FILE\n' >"$tmp/pb/$d/buf.yaml"
		done
		printf 'syntax = "proto3";\npackage t.v1;\nmessage M {\n  string a = 1;\n  string b = 2;\n}\n' >"$tmp/pb/b/proto/t.proto"
		printf 'syntax = "proto3";\npackage t.v1;\nmessage M {\n  string a = 1;\n}\n' >"$tmp/pb/h/proto/t.proto"
		_expect "buf: a removed field is a break" 1 "deleted" -- env ROOT="$tmp/pb/h" bash -c "$(declare -f proto_breaks); proto_breaks $tmp/pb/b"
		_expect "buf: an unchanged proto is not" 0 "" -- env ROOT="$tmp/pb/b" bash -c "$(declare -f proto_breaks); proto_breaks $tmp/pb/b"
	else
		echo "  skip buf fixtures: buf not installed"
	fi

	# The Experimental pkg/ names come from the stability page.
	mkdir -p "$tmp/st/website/content/project"
	# shellcheck disable=SC2016 # the backticks are the page's, not a command
	printf '# s\n\n## Experimental\n\n| Feature | How | Record |\n|---|---|---|\n| MCP | `pkg/mcp` | x |\n| Tick | `scheduler.incremental_tick` | y |\n\n## Beta\n' >"$tmp/st/website/content/project/stability.md"
	[ "$(experimental_go_pkgs "$tmp/st" "$tmp/nope")" = "./pkg/mcp" ] ||
		{ echo "  FAIL experimental_go_pkgs did not read pkg/mcp from the stability page"; fail=1; }
	# shellcheck disable=SC2329 # _expect runs it
	go_pkg_experimental_check() { GO_EXPERIMENTAL=(./pkg/mcp); go_pkg_experimental "$1"; }
	_expect "a package under an Experimental one is Experimental" 0 "" -- go_pkg_experimental_check ./pkg/mcp/tools
	_expect "a package that only shares a prefix is not" 1 "" -- go_pkg_experimental_check ./pkg/mcpx
	GO_EXPERIMENTAL=()

	# A missing base is an error, never a pass.
	_expect "a missing base checkout fails" 2 "not a directory" -- run "$tmp/nope"

	if [ "$fail" -eq 0 ]; then echo "api-compat self-test: ok"; return 0; fi
	echo "api-compat self-test: FAIL"; return 1
}

if [ "${1:-}" = "--self-test" ]; then self_test; exit $?; fi
if [ $# -ne 1 ]; then
	sed -n '/^# Usage:/,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//' >&2
	exit 2
fi
run "$1"
