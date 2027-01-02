#!/usr/bin/env bash
# Cut a Dexaflow release: one repo-owned entrypoint for the whole flow so the
# steps are not re-invented (and re-broken) by hand each time (#879).
#
# It: preflights, prepares the chart/CHANGELOG bump on a release branch, opens the
# prepare PR, waits for CI green (re-running ONLY known-transient flakes, never
# hard-failing on them), squash-merges, waits for the base branch to go green on
# the merge commit, then (behind an explicit confirmation gate) tags and pushes,
# and watches the release workflows to PUBLISHED. A structured log is written for provenance.
#
# Usage:
#   scripts/cut-release.sh v0.4.4-rc.1            # interactive confirm before tag
#   scripts/cut-release.sh 0.4.4 --yes            # non-interactive (CI/automation)
#   scripts/cut-release.sh v0.4.4-rc.1 --dry-run  # preflight + print the plan, no mutation
#   scripts/cut-release.sh <version> --resume     # finish a cut that died after
#                                                 # the prepare PR merged
#   scripts/cut-release.sh 0.6.0 --rebuild-images # a GA that rebuilds its images (ADR 0109)
#   scripts/cut-release.sh --self-test            # pure-logic cases, no network
#   scripts/cut-release.sh 0.4.4 --force-queue    # tag even on a busy Actions queue
#   scripts/cut-release.sh 0.4.4 --allow-red="<reason>"
#                                                 # tag although a check the base
#                                                 # does not require is red
#
# Red CI blocks a release (RELEASING.md). Before anything is prepared, every
# required check of the base branch must pass on its tip
# (scripts/release-ci-gate.sh): a red one stops the cut, a running one is
# waited for. Before the tag, the merge commit must be green twice over: every
# run, after the transient reruns, and every required check. A required check
# has no override. A red check that the base does not require stops the cut
# too, unless --allow-red=<reason> is passed; the reason is written into the
# tag's annotation and .release-<tag>.log.
#
# Which branch a cut lands on follows from the version (ADR 0102, amending ADR
# 0062, and ADR 0118), and scripts/release-base.sh is the one place that
# decides it: X.Y.0-rc.1 is prepared and tagged on main, and so is every later
# candidate, the GA and every patch of the minor unless
# .github/patch-branches.txt on main maps the minor to release-X.Y, which must
# then exist. A minor's rc.1 opens that branch (RELEASING.md). The docs root
# promotion always targets main, whichever branch the tag came from.
#
# A `-rc.N` version keeps CHANGELOG `[Unreleased]`; a GA version (no `-rc`) moves
# `[Unreleased]` to `[X.Y.Z] - <date>` and opens a fresh `[Unreleased]`.
#
# Either way the cut first folds the pending `.changes/unreleased/*.yaml`
# fragments into `[Unreleased]` and deletes them (scripts/changelog-fold.sh).
#
# A patch GA cut from release-X.Y folds there, so main never sees that fold. Once the tag
# is pushed the cut opens `changelog: sync vX.Y.Z to main`
# (scripts/changelog-sync.sh), and before every cut it checks that main is in
# sync with every patch already tagged, so a minor cut from main cannot fold a
# shipped fragment a second time.
#
# Release-auth: the tag+push (the irreversible publish) NEVER happens without an
# explicit confirmation: the interactive prompt, or `--yes` passed deliberately.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHART="$ROOT/helm/dexaflow/Chart.yaml"
CHANGELOG="$ROOT/CHANGELOG.md"
REPO="dexadata/dexaflow"

# FLAKE_RE: the transient CI failures that are safe to rerun, shared with
# branch-red-watch.sh. The list and why each pattern is there: flake-patterns.sh.
# shellcheck source=scripts/flake-patterns.sh
. "$(dirname "${BASH_SOURCE[0]}")/flake-patterns.sh"

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33mwarn:\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }

# promote_docs_version and docs_promote_pr: the docs root promotion, shared
# with the Docs promote workflow (#1935). Next to this file, so it is always
# the copy of the same revision.
# shellcheck source=scripts/docs-promote.sh
. "$(dirname "${BASH_SOURCE[0]}")/docs-promote.sh"
# shellcheck source=scripts/manifest-diff.sh
. "$(dirname "${BASH_SOURCE[0]}")/manifest-diff.sh"

# ---- pure logic (unit-testable, no network) --------------------------------

# flake_verdict <log-text> -> prints "flake" | "real" | "unknown"
#
# "unknown" is a distinct answer on purpose. A job that dies in `Initialize
# containers`: the service-container pull, this repo's most frequent failure
# (#1007): has no step log, so `gh run view --log-failed` returns EMPTY. The
# caller used to grep that empty string, get no match, and conclude "not a
# flake", which disabled the rerun loop for the one failure it most needed to
# handle (#978). No evidence is not evidence of absence: for a cut, unknown
# means rerun, because a rerun is cheap and a stopped cut on a transient is not.
flake_verdict() {
  local lg="${1:-}"
  [ -n "$lg" ] || { echo unknown; return 0; }
  if printf '%s' "$lg" | grep -qE "$FLAKE_RE"; then echo flake; else echo real; fi
}


# normalize_tag: accept "0.4.4", "v0.4.4", "0.4.4-rc.1" -> "v0.4.4[-rc.1]".
normalize_tag() { local v="${1#v}"; printf 'v%s' "$v"; }
# chart_version: the SemVer the Helm chart carries (no leading v).
chart_version() { printf '%s' "${1#v}"; }
# is_rc: true when the version is a pre-release candidate.
is_rc() { case "$1" in *-rc.*) return 0 ;; *) return 1 ;; esac; }
# valid_version: X.Y.Z or X.Y.Z-rc.N (no leading v).
valid_version() { [[ "$1" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]]; }
# minor_of: "0.5.1-rc.2" -> "0.5".
minor_of() { local v="${1#v}"; v="${v%%-*}"; printf '%s' "${v%.*}"; }
# release_base: the branch a version is cut from (ADR 0102, ADR 0118). main,
# unless .github/patch-branches.txt maps the version's minor to its release
# branch and the version is not that minor's rc.1. scripts/release-base.sh owns the decision; a base it cannot
# answer for stops the cut rather than guessing.
release_base() {
  local b
  b="$(bash "$ROOT/scripts/release-base.sh" "$1")" && [ -n "$b" ] || die "scripts/release-base.sh could not name the base branch of $1"
  printf '%s' "$b"
}
# is_patch <version>: true for X.Y.Z with Z > 0, rc or GA.
is_patch() { local v="${1#v}"; v="${v%%-*}"; [ "${v##*.}" != 0 ]; }

# wants_changelog_sync <version>: true for a GA cut from release-X.Y, a patch
# or a minor (ADR 0118), the one kind of cut whose fold happens off main and
# never reaches it. An rc
# folds there too, but into [Unreleased], and its GA carries it on.
wants_changelog_sync() {
  is_rc "$1" && return 1
  [ "$(release_base "$1")" != main ]
}

# changelog_sync_script: path of origin/main's copy of changelog-sync.sh. Not
# $ROOT/scripts: by the time it runs, the cut has checked out release/<tag>,
# built on release-X.Y, which may predate the script, and the sync it performs
# is a change to main.
changelog_sync_script() {
  local f; f="$(mktemp)"
  if git -C "$ROOT" show origin/main:scripts/changelog-sync.sh >"$f" 2>/dev/null && [ -s "$f" ]; then printf '%s' "$f"; return 0; fi
  rm -f "$f"
  [ -f "$ROOT/scripts/changelog-sync.sh" ] && { printf '%s' "$ROOT/scripts/changelog-sync.sh"; return 0; }
  return 1
}

# sync_changelog_pr <version>: open the pull request that brings a patch's
# changelog back to main. Runs right after the tag push, before the release
# watch: the changelog is true once the tag exists, whatever the workflows do,
# unlike the docs root. It RETURNS on every failure, for the same reason
# promote_docs_version does: an exit here would strand a pushed tag with no
# watch and no un-draft. The script runs in its own process, so not even an
# exit inside it can reach this shell.
sync_changelog_pr() { # <version>
  local v="$1" script rc=0
  script="${CHANGELOG_SYNC_SCRIPT:-$(changelog_sync_script)}" || script=""
  if [ -z "$script" ]; then
    warn "changelog sync: scripts/changelog-sync.sh is on neither origin/main nor this checkout. Main still lacks the v$v changelog; once it is there, run: scripts/changelog-sync.sh $v --pr --fetch"
    return 0
  fi
  log "changelog: opening the sync of v$v to main"
  # --fetch: the cut last fetched main at preflight, possibly an hour ago, and
  # the pull request is built on origin/main.
  CHANGELOG_SYNC_REPO="$ROOT" bash "$script" "$v" --pr --fetch || rc=$?
  case "$rc" in
    0) ;;
    1) warn "changelog sync: the pull request needs a look; a fragment was kept for review (above)" ;;
    *) warn "changelog sync for v$v failed (exit $rc, above). The release is unaffected; main still lacks its changelog. Recover with: scripts/changelog-sync.sh $v --pr --fetch (RELEASING.md, \"How the changelog flows\")" ;;
  esac
  [ "$script" = "${CHANGELOG_SYNC_SCRIPT:-}" ] || [ "$script" = "$ROOT/scripts/changelog-sync.sh" ] || rm -f "$script"
  return 0
}

# tag_message <tag> [allow-red-reason]: the annotation of the release tag. An
# override of a red check is part of the release's record, so it travels with
# the tag, where the Release workflow and anyone running `git show <tag>` read
# it.
tag_message() { # <tag> [reason] [rebuild-images]
  printf 'leoflow %s' "$1"
  [ -n "${2:-}" ] && printf '\n\nRed-CI-override: %s' "$2"
  # ADR 0109: a GA publishes the images of its last green rc. This line, read
  # by scripts/release-image-plan.sh, makes the Release workflow rebuild them
  # instead, for a GA whose promotion itself is broken.
  [ "${3:-0}" = 1 ] && printf '\n\nRebuild-images: true'
  return 0
}

# ci_gate <sha> <base> <wait-seconds> <what>: the required checks of <base>
# on <sha> (scripts/release-ci-gate.sh). Dies on red and on undecided, with
# no override: a required check is the line the merge queue holds every
# change to, so a release does not get to cross it.
ci_gate() { # <sha> <base> <wait> <what>
  local rc=0
  bash "$ROOT/scripts/release-ci-gate.sh" "$1" "$2" --wait "$3" || rc=$?
  case "$rc" in
    0) return 0 ;;
    1) die "$4 ${1:0:8} is red on $2 (above): a release is never cut from a red branch. Turn it green first (RELEASING.md, \"Red CI blocks a release\")" ;;
    *) die "$4 ${1:0:8}: the required checks of $2 did not finish or could not be read (above), so nothing was judged. Wait for them, then re-run" ;;
  esac
}

# commit_prepare <tag>: commits what is staged as the prepare commit, signed off
# by its author (--signoff). The prepare PR runs the "DCO" check like every
# pull request, and the cut waits for that PR green, so an unsigned prepare
# commit stopped every cut once the check existed (#1575).
commit_prepare() {
  git commit -q --signoff -m "release: prepare $1"
}

self_test() {
  # A git hook exports these, and the fixture repositories below would follow
  # them to the repository being committed to.
  unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR GIT_PREFIX
  local fail=0
  # The real checkout, captured before any case overrides ROOT with a fixture.
  local REPO_ROOT="$ROOT"
  _eq() { [ "$1" = "$2" ] || { echo "FAIL: $3: '$1' != '$2'"; fail=1; }; }
  # flake_verdict: the three answers, and the one that used to be missing.
  _eq "$(flake_verdict 'Error: toomanyrequests: Rate exceeded')" "flake"   "rate limit is a flake"
  _eq "$(flake_verdict 'FAIL: TestFoo assertion failed')"        "real"    "a test failure is real"
  _eq "$(flake_verdict '')"                                      "unknown" "an unreadable log is UNKNOWN, not a non-flake (#978)"
  # The regression this locks: `Initialize containers` leaves no step log, so
  # --log-failed returns empty. Treating that as "real" stopped the cut on this
  # repo's most common transient. Assert the two are not the same answer.
  _eq "$([ "$(flake_verdict '')" = "$(flake_verdict 'FAIL: TestFoo assertion failed')" ] && echo same || echo different)" \
      "different" "empty and a genuine failure must not classify alike"

  # failed_runs_rerunnable and wait_sha_green with an empty --log-failed
  # (#2493): the v0.5.10-rc.6 cut stopped RED on a go proxy INTERNAL_ERROR that
  # a rerun cleared. An empty log is unknown, so the run is rerun.
  local ws; ws="$(mktemp -d)"
  _ws_gh() { # gh stub: $WS_LOG is what --log-failed prints; a rerun turns the run green
    case "$*" in
      "run view"*--log-failed*) printf '%s' "$WS_LOG" ;;
      "run rerun"*) : >"$ws/rerun" ;;
      "run list"*)
        if [ -e "$ws/rerun" ]; then c=success; else c=failure; fi
        printf '[{"databaseId":11,"status":"completed","conclusion":"%s","workflowName":"Security","createdAt":"2026-11-17T00:00:00Z"}]' "$c" ;;
    esac
  }
  _eq "$( (gh() { _ws_gh "$@"; }; WS_LOG=''; failed_runs_rerunnable 11) 2>/dev/null && echo rerun || echo stop)" rerun "an empty failed-step log is rerun"
  _eq "$( (gh() { _ws_gh "$@"; }; WS_LOG='stream error: stream ID 1047; INTERNAL_ERROR'; failed_runs_rerunnable 11) 2>/dev/null && echo rerun || echo stop)" rerun "a flake log is rerun"
  _eq "$( (gh() { _ws_gh "$@"; }; WS_LOG='FAIL: TestFoo'; failed_runs_rerunnable 11) 2>/dev/null && echo rerun || echo stop)" stop "a real failure stops"
  _eq "$( (gh() { _ws_gh "$@"; }; WS_LOG='FAIL: TestFoo'; gh() { case "$*" in *" 12 "*|*" 12") printf '' ;; *) _ws_gh "$@" ;; esac; }; failed_runs_rerunnable 12 11) 2>/dev/null && echo rerun || echo stop)" stop "one real failure among unknowns stops"
  _eq "$( (gh() { _ws_gh "$@"; }; sleep() { :; }; WS_LOG=''; wait_sha_green 0123456789abcdef) 2>/dev/null)" GREEN "wait_sha_green reruns a run whose log is empty and sees it green"
  rm -f "$ws/rerun"
  _eq "$( (gh() { _ws_gh "$@"; }; sleep() { :; }; WS_LOG='FAIL: TestFoo'; wait_sha_green 0123456789abcdef) 2>/dev/null)" RED "wait_sha_green stops on a real failure"
  rm -rf "$ws"

  _eq "$(normalize_tag 0.4.4)"      "v0.4.4"        "normalize bare"
  _eq "$(normalize_tag v0.4.4)"     "v0.4.4"        "normalize v"
  _eq "$(normalize_tag v0.4.4-rc.1)" "v0.4.4-rc.1"  "normalize rc"
  _eq "$(chart_version v0.4.4-rc.1)" "0.4.4-rc.1"   "chart strips v"
  if is_rc "0.4.4-rc.1"; then :; else echo "FAIL: is_rc rc"; fail=1; fi
  if is_rc "0.4.4"; then echo "FAIL: is_rc ga"; fail=1; fi
  for v in 0.4.4 0.4.4-rc.1 10.20.30 1.2.3-rc.15; do valid_version "$v" || { echo "FAIL: valid_version $v"; fail=1; }; done
  for v in v0.4.4 0.4 0.4.4-rc 0.4.4rc1 1.2.3-alpha; do valid_version "$v" && { echo "FAIL: valid_version accepted bad $v"; fail=1; }; done
  # release_base decides which branch a tag is cut from (ADR 0102): main,
  # unless .github/patch-branches.txt maps a patch's minor to its release
  # branch. scripts/release-base.sh owns the parsing and has its own cases;
  # these check that the cut asks it, mapped and unmapped.
  _eq "$(minor_of 0.5.1-rc.2)"        "0.5"          "minor_of drops patch and rc"
  _eq "$(minor_of 10.20.30)"          "10.20"        "minor_of multi-digit"
  local pbf; pbf="$(mktemp)"; printf '0.5 release-0.5\n10.20 release-10.20\n' >"$pbf"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.6.0)"      "main"          "an unmapped minor GA is cut from main"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.6.0-rc.3)" "main"          "an unmapped minor rc is cut from main"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.5.0-rc.1)" "main"          "a minor rc.1 is cut from main: it opens the branch (ADR 0118)"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.5.0-rc.3)" "release-0.5"   "a mapped minor's later rc is cut from its release branch"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.5.0)"      "release-0.5"   "a mapped minor's GA is cut from its release branch"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.5.1)"      "release-0.5"   "a mapped patch GA is cut from its release branch"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.5.1-rc.1)" "release-0.5"   "a mapped patch rc is cut from its release branch"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 10.20.3)"    "release-10.20" "multi-digit release branch"
  _eq "$(PATCH_BRANCHES_FILE="$pbf" release_base 0.6.2)"      "main"          "an unmapped patch is cut from main"
  if is_patch 0.5.10 && is_patch 0.5.1-rc.1 && ! is_patch 0.6.0 && ! is_patch 0.6.0-rc.2; then :; else echo "FAIL: is_patch"; fail=1; fi
  # FLAKE_RE decides whether a red run gets rerun or stops the cut, so both ways
  # of getting it wrong cost something real: too broad reruns past a genuine
  # regression, and a pattern that can never match does nothing while looking
  # like coverage. Both shipped in the first cut of this change; only a table
  # caught them. A positive marked [observed] is verbatim from a real failed
  # run, [ours] from our own scripts, and the rest are fixed strings from the
  # tool that emits them (Go net/http, http2, POSIX errno, curl, urllib, k3d).
  local -a POS=()
  _flake() { POS+=("$1"); printf '%s' "$1" | grep -qE "$FLAKE_RE" || { echo "FAIL: FLAKE_RE misses transient: $1"; fail=1; }; }
  _real()  { printf '%s' "$1" | grep -qE "$FLAKE_RE" && { echo "FAIL: FLAKE_RE masks real failure: $1"; fail=1; }; }

  # [observed] Docker Hub answering 500 to a manifest HEAD, 2026-09-07: five e2e
  # jobs across four PRs died inside one window with nothing of ours involved.
  _flake 'ERROR: failed to build: failed to solve: python:3.11-slim-bookworm: failed to resolve source metadata for docker.io/library/python:3.11-slim-bookworm: unexpected status from HEAD request to https://registry-1.docker.io/v2/library/python/manifests/3.11-slim-bookworm: 500 Internal Server Error'
  _flake 'toomanyrequests: You have reached your pull rate limit.'
  # [observed] #1007: public.ecr.aws throttling a service container pull.
  _flake 'Error response from daemon: toomanyrequests: Rate exceeded'
  _flake 'net/http: TLS handshake timeout'
  _flake 'dial tcp 140.82.121.4:443: i/o timeout'
  _flake 'write /home/runner/work/_temp/build: no space left on device'
  _flake 'curl: (56) Recv failure: Connection reset by peer'
  _flake 'rpc error: code = DeadlineExceeded desc = context deadline exceeded'
  _flake 'Get "https://proxy.golang.org/github.com/@v/list": context deadline exceeded (Client.Timeout exceeded while awaiting headers)'
  _flake 'http2: server sent GOAWAY: stream ID 15; INTERNAL_ERROR'
  # [ours] scripts/lite-redeploy.sh: the lite cold-start timing flake.
  _flake '::error::/readyz never responded after 60s, boot log tail:'
  # urllib phrasing: the index or a build backend answering 5xx mid-resolve.
  _flake 'ERROR: HTTP Error 504: Gateway Time-out'
  # k3d v5.7.4: cmd/cluster/clusterCreate.go and pkg/client/cluster.go.
  _flake 'Cluster creation FAILED, all changes have been rolled back!'
  _flake 'failed Cluster Creation: Failed Cluster Preparation'

  # A 5xx out of OUR OWN control plane is the commonest shape of a real
  # regression in this harness, which has 60 curl sites pointed at it. curl
  # reports it as an exit-22 message, so any "returned error: 5xx" alternative
  # is a bare non-zero exit in disguise.
  _real 'curl: (22) The requested URL returned error: 500'
  _real 'curl: (22) The requested URL returned error: 503'
  # Our own pyproject.toml breaking under `pip install -e ./parser` prints
  # metadata-generation-failed. It is the symptom of both a network fetch and a
  # first-party defect; the network cause always arrives on its own line and is
  # matched above, so matching the symptom only adds the false positive.
  _real 'error: metadata-generation-failed'
  # [observed] main, 2026-09-07: a real test defect that must reach a human.
  _real '--- FAIL: TestRegisterVersionDuplicateReturns409 (0.08s)'
  _real 'versions_conflict_integration_test.go:63: 409 body leaks raw pg internals ("23505")'
  _real 'Error: Process completed with exit code 1.'
  # Removed alternatives that matched real failures (#956). [observed] #979: a
  # draft release's assets 404, and treating it as a flake reran the deadlock.
  _real 'curl: (22) The requested URL returned error: 404'
  # git's catch-all exit status: a bad ref we introduce ourselves prints it.
  _real "Error: The process '/usr/bin/git' failed with exit code 128"
  # With a full base fetch (ci-heavy-gate.sh), a missing merge base reruns red.
  _real 'fatal: origin/main...HEAD: no merge base'
  # actions/cache prints this warning in jobs that then fail for a real reason.
  _real 'Warning: Failed to save: Unable to reserve cache with key go-Linux-x64, another job may be creating this cache.'
  # A module that does not exist fails go mod download every time.
  _real 'go: github.com/dexadata/missing@v1.0.0: reading github.com/dexadata/missing/go.mod at revision v1.0.0: unknown revision v1.0.0 (go mod download)'

  # Every alternative must earn its place by matching one of the lines above. A
  # pattern that matches nothing is not harmless: it is a transient class we
  # believe is covered and is not. This is what catches a bad escape: FLAKE_RE
  # is single-quoted, so a doubled backslash reaches grep as a literal
  # backslash and `curl: \\(22\\)` can never match the `curl: (22)` it was
  # written for. No alternative is exempt: #956 removed the six that had no
  # captured sample.
  local alt hit line
  while IFS= read -r alt; do
    [ -n "$alt" ] || continue
    hit=0
    for line in "${POS[@]}"; do
      printf '%s' "$line" | grep -qE -- "$alt" && { hit=1; break; }
    done
    [ "$hit" = 1 ] || { echo "FAIL: FLAKE_RE alternative matches no known transient: $alt"; fail=1; }
  done < <(printf '%s' "$FLAKE_RE" | tr '|' '\n')

  # run_verdict: the classification that decides whether the cut tags. Each
  # case is a real GitHub conclusion; the cancelled ones are why this exists.
  # Fixtures are shaped like `gh run list --json databaseId,status,conclusion`,
  # NOT like the REST API: gh's Run.Conclusion is a Go string, so a run with no
  # conclusion yet carries "" and never null. Modelling the API instead is how
  # the empty-conclusion case shipped returning GREEN: every fixture used
  # null, and null never reaches the conclusion logic because those runs are
  # status-driven.
  _eq "$(run_verdict '[]')" "NONE" "no runs for the sha yet"
  _eq "$(run_verdict '[{"status":"queued","conclusion":""}]')" "PENDING" "one run still queued"
  _eq "$(run_verdict '[{"status":"in_progress","conclusion":""}]')" "PENDING" "one run in progress"
  _eq "$(run_verdict '[{"status":"completed","conclusion":""}]')" "PENDING" "completed with no conclusion yet is not GREEN"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"success"},{"status":"completed","conclusion":""}]')" "PENDING" "one unconcluded run among successes"
  _eq "$(run_verdict '[{"status":"completed","conclusion":""},{"status":"completed","conclusion":"cancelled"}]')" "PENDING" "an empty conclusion never leaks into the BLOCKED list"
  # A conclusion that is not a string is not a pass. These lock the exit-status
  # guards on the two jq calls below the blank check: without them, jq errors on
  # `join` and on `any`, both results read as "nothing bad", and the payload
  # falls through to GREEN. Unreachable from gh, which marshals a Go string:
  # but it is the same shape as the "" bug, and the guards had no test.
  _eq "$(run_verdict '[{"status":"completed","conclusion":["success"]}]')" "PENDING" "an array conclusion is not a pass"
  _eq "$(run_verdict '[{"status":"completed","conclusion":{}}]')" "PENDING" "an object conclusion is not a pass"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"stale"}]')" "BLOCKED stale" "a stale run is never GREEN"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"action_required"}]')" "BLOCKED action_required" "action_required is never GREEN"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"success"}]')" "GREEN" "all success"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"success"},{"status":"completed","conclusion":"skipped"}]')" "GREEN" "success plus a skipped gate"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"neutral"}]')" "GREEN" "neutral counts as a pass"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"failure"}]')" "FAILED" "a plain failure reaches the flake path"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"cancelled"}]')" "BLOCKED cancelled" "a cancelled run is never GREEN"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"timed_out"}]')" "BLOCKED timed_out" "a timed-out run is never GREEN"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"startup_failure"}]')" "BLOCKED startup_failure" "a startup failure is never GREEN"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"success"},{"status":"completed","conclusion":"cancelled"}]')" "BLOCKED cancelled" "one cancelled among successes"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"failure"},{"status":"completed","conclusion":"cancelled"}]')" "BLOCKED cancelled" "BLOCKED outranks FAILED, so FLAKE_RE never sees it"
  # latest_runs: a guard re-run on the same commit (a label added) replaces the
  # cancelled run it superseded; an older run of ANOTHER workflow still counts.
  _eq "$(run_verdict "$(latest_runs '[{"workflowName":"CHANGELOG guard","createdAt":"2026-10-04T10:00:00Z","status":"completed","conclusion":"cancelled"},{"workflowName":"CHANGELOG guard","createdAt":"2026-10-04T10:00:01Z","status":"completed","conclusion":"success"},{"workflowName":"CI","createdAt":"2026-10-04T09:59:59Z","status":"completed","conclusion":"success"}]')")" "GREEN" "a guard run cancelled by its own re-run on the same commit is not judged"
  _eq "$(run_verdict "$(latest_runs '[{"workflowName":"CI","createdAt":"2026-10-04T10:00:00Z","status":"completed","conclusion":"cancelled"},{"workflowName":"Security","createdAt":"2026-10-04T10:00:01Z","status":"completed","conclusion":"success"}]')")" "BLOCKED cancelled" "the newest run of each workflow is still judged"
  _eq "$(run_verdict "$(latest_runs '[{"status":"completed","conclusion":"cancelled"},{"workflowName":"CI","createdAt":"2026-10-04T10:00:01Z","status":"completed","conclusion":"success"}]')")" "BLOCKED cancelled" "a run without a workflow name keeps the whole list judged"
  # Two runs of one guard started in the same second (the prepare PR opened with
  # its label): the cancelled one was replaced by its sibling. Shape taken from
  # v0.5.2's prepare PR #1510, where max_by picked the cancelled run.
  _eq "$(run_verdict "$(latest_runs '[{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"success"},{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"cancelled"},{"workflowName":"CI","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"success"}]')")" "GREEN" "a run cancelled by a sibling started in the same second is not judged"
  _eq "$(run_verdict "$(latest_runs '[{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"cancelled"},{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"cancelled"}]')")" "BLOCKED cancelled" "every tied run cancelled is still BLOCKED"
  _eq "$(run_verdict "$(latest_runs '[{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"success"},{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"failure"}]')")" "FAILED" "tied runs that both finished are both judged"
  _eq "$(run_verdict "$(latest_runs '[{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"completed","conclusion":"cancelled"},{"workflowName":"Docs guard","createdAt":"2026-10-08T16:30:32Z","status":"in_progress","conclusion":""}]')")" "PENDING" "a tied sibling still running keeps the cut waiting"
  _eq "$(run_verdict '[{"status":"completed","conclusion":"cancelled"},{"status":"in_progress","conclusion":""}]')" "PENDING" "PENDING outranks BLOCKED"
  # A GA must not date an empty [Unreleased] (#971).
  local cl; cl="$(mktemp)"
  printf '# Changelog\n\n## [Unreleased]\n\n## [0.5.7] - 2026-10-27\n\n### Added\n\n- old\n' >"$cl"
  if unreleased_has_entries "$cl"; then echo "FAIL: an empty [Unreleased] reads as having entries (#971)"; fail=1; fi
  printf '# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- new\n\n## [0.5.7] - 2026-10-27\n' >"$cl"
  unreleased_has_entries "$cl" || { echo "FAIL: [Unreleased] with entries reads as empty (#971)"; fail=1; }
  printf '# Changelog\n\n## [Unreleased]\n' >"$cl"
  if unreleased_has_entries "$cl"; then echo "FAIL: an empty last section reads as having entries (#971)"; fail=1; fi
  # The wiring: date_the_changelog itself refuses, and leaves the file alone.
  printf '# Changelog\n\n## [Unreleased]\n\n## [0.5.7] - 2026-10-27\n' >"$cl"
  if (CHANGELOG="$cl"; date_the_changelog 9.9.9) >/dev/null 2>&1; then echo "FAIL: a GA dated an empty [Unreleased] (#971)"; fail=1; fi
  grep -q '9.9.9' "$cl" && { echo "FAIL: the refused GA still wrote its section (#971)"; fail=1; }
  printf '# Changelog\n\n## [Unreleased]\n\n- new\n' >"$cl"
  (CHANGELOG="$cl"; date_the_changelog 9.9.9) >/dev/null 2>&1 || { echo "FAIL: a GA with entries was refused (#971)"; fail=1; }
  grep -q '^## \[9.9.9\] - ' "$cl" || { echo "FAIL: the GA did not date [Unreleased] (#971)"; fail=1; }

  # base_has_pending_changes: a base with nothing pending refuses the cut
  # before any branch exists; a fragment or an [Unreleased] entry lets it go.
  local bp; bp="$(mktemp -d)"
  (
    export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
    cd "$bp" && git -c init.defaultBranch=main init -q --bare origin.git &&
    git clone -q origin.git wt && cd wt &&
    git config user.email t@example.invalid && git config user.name tester &&
    printf '# Changelog\n\n## [Unreleased]\n\n## [0.5.10] - 2026-11-18\n\n- old\n' >CHANGELOG.md &&
    git add -A && git commit -qm empty && git push -q origin main
  ) >/dev/null 2>&1
  _bp() { (cd "$bp/wt" && git fetch -q origin && base_has_pending_changes main && echo pending || echo none); }
  _eq "$(_bp)" none "an empty [Unreleased] and no fragment is nothing to release"
  (cd "$bp/wt" && mkdir -p .changes/unreleased && printf 'kind: Fixed\n' >.changes/unreleased/x.yaml &&
    git add -A && git -c user.email=t@example.invalid -c user.name=t commit -qm frag && git push -q origin main) >/dev/null 2>&1
  _eq "$(_bp)" pending "a pending fragment is something to release"
  (cd "$bp/wt" && git rm -q -r .changes && printf '# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- new\n' >CHANGELOG.md &&
    git add -A && git -c user.email=t@example.invalid -c user.name=t commit -qm entry && git push -q origin main) >/dev/null 2>&1
  _eq "$(_bp)" pending "an [Unreleased] entry is something to release"
  rm -rf "$bp"
  rm -f "$cl"
  # The release watch judges the same way (#1028). Shape of v0.4.5-rc.3: one
  # tag push, two Release runs created in the same second, one cancelled.
  _eq "$(release_verdict '[{"databaseId":34382995877,"workflowName":"Release","createdAt":"2026-09-09T17:27:14Z","status":"completed","conclusion":"cancelled"},{"databaseId":34382995390,"workflowName":"Release","createdAt":"2026-09-09T17:27:14Z","status":"completed","conclusion":"success"}]')" "GREEN" "a release run cancelled beside a successful twin is not judged (#1028)"
  _eq "$(release_verdict '[{"databaseId":1,"workflowName":"Release","createdAt":"2026-09-09T17:27:14Z","status":"completed","conclusion":"cancelled"}]')" "BLOCKED cancelled" "a lone cancelled release run still blocks"
  # And the REST shape must not regress if anything ever feeds it in.
  _eq "$(run_verdict '[{"status":"completed","conclusion":null}]')" "PENDING" "a null conclusion is treated like an empty one"

  # promote_docs_version rewrites the file that decides which ref the published
  # docs root is built from. Getting it wrong ships the wrong docs for a
  # release, silently.
  local vt; vt="$(mktemp -d)"
  _versions() { printf '%s' "$1" >"$vt/versions.json"; }
  # promote_docs_version now renders website/hugo.toml too, so the fixture
  # carries the renderer and a block for it to rewrite. Without them the
  # function correctly returns 1 and every case below would fail for the wrong
  # reason.
  _fixture_docs() {
    # REPO_ROOT, not ROOT: the callers override ROOT to point at the fixture
    # before calling this, so reading ROOT here copies the file from the very
    # directory being populated.
    mkdir -p "$1/website/scripts/ci"
    cp "$REPO_ROOT/website/scripts/ci/render-version-config.py" "$1/website/scripts/ci/"
    mkdir -p "$1/scripts" && cp "$REPO_ROOT/scripts/check-stale-versions.sh" "$1/scripts/"
    printf '%s\n' '[params]' '  [[params.versions]]' '    version = "seed"' '    url = "https://example.invalid/"' > "$1/website/hugo.toml"
  }
  _promote() { ( ROOT="$vt" && _fixture_docs "$vt" && cp "$vt/versions.json" "$vt/website/scripts/ci/versions.json" && promote_docs_version "$1" >/dev/null && cat "$vt/website/scripts/ci/versions.json" ); }

  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"v1.0.0","subpath":"","label":"latest","archived":false},{"id":"v1.0.0","ref":"v1.0.0","subpath":"v1.0.0","label":"v1.0.0","archived":false}]}'
  local out; out="$(_promote v2.0.0)"
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="latest") | .ref')" "v2.0.0" "docs root repointed at the new GA"
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="v1.0.0") | .archived')" "true" "the superseded GA is archived"
  # The label carries the tag now. It used to be deliberately left as the bare
  # string "latest", which made the current GA the one release whose number the
  # menu never showed: an archived tag shows its number only after it has been
  # superseded. Pinning the new behavior rather than deleting the old assertion,
  # because a promotion that silently stopped updating the label would put the
  # menu back to naming a version the reader cannot identify.
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="latest") | .label')" "v2.0.0 (latest)" "the dropdown label names the release it points at"

  # The outgoing GA may have no archive leg yet: three of them do not, because
  # no cut has ever run this. One must be created rather than silently skipped.
  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"v1.0.0","subpath":"","label":"latest","archived":false},{"id":"dev","ref":"","subpath":"dev","label":"dev","archived":false}]}'
  out="$(_promote v2.0.0)"
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="v1.0.0") | .subpath')" "v1.0.0" "an archive leg is created for an outgoing GA that had none"
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="dev") | .ref')" "" "the dev leg is untouched"
  _eq "$(printf '%s' "$out" | jq -r '[.versions[].id] | join(",")')" "latest,v1.0.0,dev" "the new leg lands after latest"

  # ...and after `latest` specifically, not after whatever happens to be first.
  # The insertion used to be .[0:1] + [new] + .[1:], which is the same thing only
  # while latest sits at index 0, and nothing enforces that; the function only
  # checks there is exactly one. With dev first, the archive leg landed BEFORE
  # latest, and array order is the version dropdown's order
  # (render-version-config.py emits one [[params.versions]] per entry, in order).
  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"dev","ref":"","subpath":"dev","label":"dev","archived":false},{"id":"latest","ref":"v1.0.0","subpath":"","label":"latest","archived":false}]}'
  out="$(_promote v2.0.0)"
  _eq "$(printf '%s' "$out" | jq -r '[.versions[].id] | join(",")')" "dev,latest,v1.0.0" "the new leg lands after latest even when latest is not first"

  # Re-running a cut must not archive the version it is promoting.
  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"v2.0.0","subpath":"","label":"latest","archived":false}]}'
  out="$(_promote v2.0.0)"
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="latest") | .ref')" "v2.0.0" "promoting the current root is a no-op"

  # The promotion also bumps README.md's install pins (#1555): the docs guard
  # runs check-stale-versions.sh against the new latest leg, so a promotion
  # that left them behind would fail its own pull request.
  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"v1.0.0","subpath":"","label":"latest","archived":false}]}'
  printf '%s\n' 'helm install x oci://ghcr.io/dexadata/charts/dexaflow --version 1.0.0 \' '  --set image.tag=v1.0.0' 'Since v1.0.0 it is renamed.' >"$vt/README.md"
  _promote v2.0.0 >/dev/null
  _eq "$(sed -n 1p "$vt/README.md" | grep -o -- '--version [0-9.]*')" "--version 2.0.0" "promotion bumps the README chart pin"
  _eq "$(sed -n 2p "$vt/README.md")" "  --set image.tag=v2.0.0" "promotion bumps the README image pin"
  _eq "$(sed -n 3p "$vt/README.md")" "Since v1.0.0 it is renamed." "promotion leaves README history alone"
  rm -f "$vt/README.md"

  # With release branches a GA can be OLDER than the docs root: a security
  # patch on release-1.0 after v2.0.0 shipped. Promoting it would point the site
  # root back at the previous minor and archive the current one.
  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"v2.0.0","subpath":"","label":"v2.0.0 (latest)","archived":false}]}'
  out="$(_promote v1.0.5)"
  _eq "$(printf '%s' "$out" | jq -r '.versions[] | select(.id=="latest") | .ref')" "v2.0.0" "an older patch never takes the docs root"
  _eq "$(printf '%s' "$out" | jq -r '[.versions[] | select(.archived==true)] | length')" "0" "and archives nothing"

  # promote_docs_version must RETURN on a bad input, never die. It runs after
  # `git push origin <tag>`, so an `exit` there takes the whole script with it
  # and skips the provenance line, the entire release watch and the #862
  # un-draft: leaving a pushed tag, a possibly-draft release nobody is
  # watching, and no scripted way forward: re-invoking dies on "tag already
  # exists", and so does --resume. That is the state this PR exists to remove.
  #
  # Called here NOT in a subshell, deliberately: the subshell in _promote is
  # what makes the cases above blind to an exit, and the caller has no subshell.
  # If this regresses, --self-test aborts here; the EXIT trap below names it.
  local pdrc reached=0 oroot="$ROOT"
  _versions '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"v1.0.0","subpath":"","label":"latest"},{"id":"latest","ref":"v1.0.1","subpath":"","label":"latest"}]}'
  _fixture_docs "$vt" && cp "$vt/versions.json" "$vt/website/scripts/ci/versions.json"
  # >&3: the trap runs in the redirection context of the command that exited,
  # and that command carries >/dev/null 2>&1 to keep its warn out of the
  # transcript, so a plain echo here lands in /dev/null and the abort is silent
  # again, which is the one thing the trap exists to prevent. Measured: zero
  # lines without the fd, the FAIL line with it.
  exec 3>&2
  trap 'echo "  FAIL promote_docs_version exited (die) instead of returning: everything below here did not run" >&3' EXIT
  ROOT="$vt"; promote_docs_version v2.0.0 >/dev/null 2>&1 && pdrc=0 || pdrc=$?
  trap - EXIT
  reached=1; ROOT="$oroot"
  _eq "$pdrc" "1" "promote_docs_version returns 1 on a versions.json with two \`latest\` legs"
  _eq "$reached" "1" "and its caller keeps running: a die here strands a pushed tag"

  rm -f "$vt/website/scripts/ci/versions.json"
  ROOT="$vt"; promote_docs_version v2.0.0 >/dev/null 2>&1 && pdrc=0 || pdrc=$?
  reached=2; ROOT="$oroot"
  _eq "$pdrc" "1" "promote_docs_version returns 1 when versions.json is missing"
  _eq "$reached" "2" "and that path keeps running too"
  rm -rf "$vt"

  # resume_target is the only check between --resume and a tag on the wrong
  # commit, so both answers are driven against a real repository.
  # The fixture has commits AFTER the bump, because that is the shape that
  # broke: a chart version is a plateau, so the tip passes the version check
  # while being the wrong commit to tag.
  local rt; rt="$(mktemp -d)"
  (
    export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
    cd "$rt" && git -c init.defaultBranch=main init -q . &&
    git config user.email t@example.invalid && git config user.name tester &&
    mkdir -p helm/dexaflow && printf 'version: 9.9.8\nappVersion: "9.9.8"\n' >helm/dexaflow/Chart.yaml &&
    git add -A && git commit -qm base &&
    printf 'version: 9.9.9\nappVersion: "9.9.9"\n' >helm/dexaflow/Chart.yaml &&
    git add -A && git commit -qm "release: prepare v9.9.9" &&
    echo one >a.txt && git add -A && git commit -qm "unrelated one" &&
    echo two >b.txt && git add -A && git commit -qm "unrelated two" &&
    git update-ref refs/remotes/origin/main refs/heads/main
  ) >/dev/null 2>&1 || { echo "  FAIL resume_target: could not build the fixture"; fail=1; }
  local got rc want
  want="$( cd "$rt" && git rev-parse HEAD~2 )"   # the prepare commit
  got="$( cd "$rt" && resume_target 9.9.9 v9.9.9 2>/dev/null )" && rc=0 || rc=$?
  _eq "$rc" "0" "resume_target accepts a main that carries the version being cut"
  _eq "$got" "$want" "resume_target returns the commit that INTRODUCED the version, not the tip"
  _eq "$( cd "$rt" && resume_target 9.9.9 v9.9.9 2>&1 >/dev/null | grep -c 'unrelated' )" "2" "it names the commits it is excluding"
  got="$( cd "$rt" && resume_target 1.2.3 v1.2.3 2>&1 )" && rc=0 || rc=$?
  _eq "$rc" "1" "resume_target refuses a main that carries a different version"
  case "$got" in *"does not hold a prepared"*) echo "  ok   resume_target says why it refused" ;;
    *) printf '  FAIL resume_target message\n    got: %q\n' "$got"; fail=1 ;; esac

  # On a release branch the walk has to run against THAT branch: main carries
  # the next minor's history, and the prepare commit of a patch exists only on
  # release-X.Y. The fixture forks a release branch off the 9.9.9 prepare, bumps
  # it to 9.9.10 and adds an unrelated commit after, the same plateau shape.
  (
    export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
    cd "$rt" && git checkout -q -b rel HEAD~2 &&
    printf 'version: 9.9.10\nappVersion: "9.9.10"\n' >helm/dexaflow/Chart.yaml &&
    git add -A && git commit -qm "release: prepare v9.9.10" &&
    echo three >c.txt && git add -A && git commit -qm "unrelated three" &&
    git update-ref refs/remotes/origin/release-9.9 refs/heads/rel && git checkout -q main
  ) >/dev/null 2>&1 || { echo "  FAIL resume_target: could not build the release-branch fixture"; fail=1; }
  want="$( cd "$rt" && git rev-parse rel~1 )"
  got="$( cd "$rt" && resume_target 9.9.10 v9.9.10 release-9.9 2>/dev/null )" && rc=0 || rc=$?
  _eq "$rc" "0" "resume_target accepts a release branch that carries the patch being cut"
  _eq "$got" "$want" "resume_target walks the release branch, not main"
  got="$( cd "$rt" && resume_target 9.9.10 v9.9.10 2>&1 )" && rc=0 || rc=$?
  _eq "$rc" "1" "resume_target with the default base still judges main"

  # A shallow clone truncates rev-list, and the truncation is invisible. At
  # depth 1 the shallow root has no parents, so it is not TREESAME to anything
  # and gets listed even though it never touched Chart.yaml: intro lands on the
  # tip, the "main advanced" warn never fires, and the exact bug the walk above
  # exists to kill is back and silent. Deeper is worse, not better: a wrong sha
  # delivered with a confident exclusion list. This is CI's own clone shape:
  # actions/checkout defaults to fetch-depth 1 and the script-selftests job does
  # not override it, and --resume is advertised for automation.
  local sh; sh="$(mktemp -d)"
  if ( export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
       git clone --depth=1 -q "file://$rt" "$sh/c" ) >/dev/null 2>&1; then
    got="$( cd "$sh/c" && resume_target 9.9.9 v9.9.9 2>&1 )" && rc=0 || rc=$?
    _eq "$rc" "1" "resume_target refuses a shallow clone instead of tagging the tip"
    case "$got" in *shallow*) echo "  ok   it names the shallow clone as the reason" ;;
      *) printf '  FAIL shallow-clone message\n    got: %q\n' "$got"; fail=1 ;; esac
  else
    echo "  FAIL resume_target: could not build the shallow fixture"; fail=1
  fi
  rm -rf "$sh" "$rt"

  # The release-prep PR must carry skip-changelog. Without it the changelog
  # guard fails the prepare PR itself: on an rc it deliberately leaves
  # [Unreleased] alone, and wait_sha_green correctly refuses to call that a
  # flake, so the cut dies one step past the gates. Asserted against a stub
  # because the real call opens a pull request.
  local stubdir argv
  stubdir="$(mktemp -d)"
  printf '#!/bin/sh\nprintf "%%s\\n" "$@" > "$STUB_ARGV"\n' > "$stubdir/gh"
  chmod +x "$stubdir/gh"
  argv="$(
    export PATH="$stubdir:$PATH" STUB_ARGV="$stubdir/argv" REPO=o/r
    create_prepare_pr release/v9.9.9-rc.1 "release: prepare v9.9.9-rc.1" body >/dev/null 2>&1
    cat "$stubdir/argv" 2>/dev/null
  )"
  if printf '%s\n' "$argv" | grep -qx -- '--label' && printf '%s\n' "$argv" | grep -qx 'skip-changelog'; then
    echo "  ok   prepare PR carries --label skip-changelog"
  else
    echo "  FAIL prepare PR is missing --label skip-changelog; the changelog guard will fail it"; fail=1
  fi
  _eq "$(printf '%s\n' "$argv" | grep -cx 'release/v9.9.9-rc.1')" "1" "prepare PR heads the release branch"
  _eq "$(printf '%s\n' "$argv" | grep -A1 -x -- '--base' | tail -n1)" "main" "prepare PR targets main by default"
  argv="$(
    export PATH="$stubdir:$PATH" STUB_ARGV="$stubdir/argv" REPO=o/r
    create_prepare_pr release/v9.9.10 "release: prepare v9.9.10" body release-9.9 >/dev/null 2>&1
    cat "$stubdir/argv" 2>/dev/null
  )"
  _eq "$(printf '%s\n' "$argv" | grep -A1 -x -- '--base' | tail -n1)" "release-9.9" "a patch prepare PR targets its release branch"
  rm -rf "$stubdir"

  # promote_docs_pr had no coverage at all: every case above targets
  # promote_docs_version. That is how a seven-call-site
  # function shipped with one call site missing its argument and the whole gate
  # green: the one that lost it strands the operator on docs/promote-<tag>, and
  # nothing anywhere said so. Two invariants are locked, on BOTH the no-op and
  # the happy path: the function returns you to the ref you were on with a clean
  # tree, AND it did the work, because asserting only the restore passes when
  # promote_docs_pr does nothing at all. Measured: make `git checkout -b` fail so
  # the function returns at its first line, and a restore-only assertion still
  # reports "operator-branch||0". So the gh stub records its argv and the origin
  # is inspected: the no-op path must push nothing and open no PR, the happy path
  # must push the repointed root and merge it.
  #
  # Driven against a bare repo as origin, a gh stub, and a wait_sha_green
  # override, so it needs no network. Run in a subshell for the cd/PATH, and the
  # rc is asserted so a die inside cannot pass for a pass.
  local pp; pp="$(mktemp -d)"
  _pp_fixture() { # <latest-ref>  -> builds origin + a clone, operator on their own branch
    rm -rf "$pp/origin" "$pp/wt"; mkdir -p "$pp/origin"
    (
      export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
      cd "$pp/origin" && git -c init.defaultBranch=main init -q --bare . &&
      git clone -q "$pp/origin" "$pp/wt" && cd "$pp/wt" &&
      git config user.email t@example.invalid && git config user.name tester &&
      mkdir -p website/scripts/ci &&
      cp "$REPO_ROOT/website/scripts/ci/render-version-config.py" website/scripts/ci/ &&
      mkdir -p scripts && cp "$REPO_ROOT/scripts/check-stale-versions.sh" scripts/ &&
      printf '%s\n' "helm install x --version ${1#v}" > README.md &&
      printf '%s\n' '[params]' '  [[params.versions]]' '    version = "seed"' '    url = "https://example.invalid/"' > website/hugo.toml &&
      printf '{"root_url":"https://example.invalid/","versions":[{"id":"latest","ref":"%s","subpath":"","label":"latest","archived":false}]}\n' "$1" \
        >website/scripts/ci/versions.json &&
      git add -A && git commit -qm base && git push -q origin main &&
      git checkout -q -b operator-branch
    ) >/dev/null 2>&1
  }
  _pp_run() { # -> echoes "<branch after>|<porcelain after>|<rc>"
    local rc
    (
      export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
      export PATH="$pp/stub:$PATH" REPO=o/r ROOT="$pp/wt" GH_ARGV="$pp/ghargv"
      cd "$pp/wt" && wait_sha_green() { echo "$1" >"$pp/waited"; echo GREEN; } && promote_docs_pr v2.0.0
    ) >/dev/null 2>&1
    rc=$?
    printf '%s|%s|%s' \
      "$(cd "$pp/wt" && git rev-parse --abbrev-ref HEAD)" \
      "$(cd "$pp/wt" && git status --porcelain)" "$rc"
  }
  mkdir -p "$pp/stub"
  # The stub records its argv: without that, the cases below pass when
  # promote_docs_pr does NOTHING. Measured: make `git checkout -b` fail and the
  # function returns at its first line, yet both cases still report
  # "operator-branch||0". The restore invariant is real but it is not the whole
  # claim the comments make, so assert the work too.
  printf '#!/bin/sh\nprintf "%%s " "$@" >>"$GH_ARGV"; printf "\\n" >>"$GH_ARGV"\ncase "$*" in *"--json number"*) echo 7 ;; esac\nexit 0\n' >"$pp/stub/gh"
  chmod +x "$pp/stub/gh"

  # The no-op path: main already serves the tag, so promote_docs_version writes
  # nothing and the function returns early. This is the call site that lost its
  # argument, and it is reachable exactly after the manual recovery RELEASING.md
  # now documents.
  _pp_fixture v2.0.0 || { echo "  FAIL promote_docs_pr: could not build the no-op fixture"; fail=1; }
  rm -f "$pp/ghargv"
  _eq "$(_pp_run)" "operator-branch||0" "promote_docs_pr returns you to your branch when the root already serves the tag"
  _eq "$(cat "$pp/ghargv" 2>/dev/null)" "" "the no-op path opens no PR"
  _eq "$(git -C "$pp/origin" rev-parse -q --verify refs/heads/docs/promote-v2.0.0 >/dev/null 2>&1 && echo pushed || echo no)" "no" \
    "the no-op path pushes nothing"

  # The happy path: the file changes, the PR is opened and merged through the
  # stub, and gh's own branch switch never happens, so the restore is the only
  # thing bringing HEAD back.
  _pp_fixture v1.0.0 || { echo "  FAIL promote_docs_pr: could not build the happy-path fixture"; fail=1; }
  # main moved on origin after this checkout last fetched: the promotion must
  # build on origin's main, not on the stale copy.
  ( export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
    cd "$pp/wt" && git commit -q --allow-empty -m "later on main" && git push -q origin HEAD:main &&
    git reset -q --hard HEAD~1 && git update-ref refs/remotes/origin/main HEAD ) >/dev/null 2>&1
  rm -f "$pp/ghargv"
  _eq "$(_pp_run)" "operator-branch||0" "promote_docs_pr returns you to your branch after promoting"
  _eq "$(grep -c '^pr merge 7 ' "$pp/ghargv" 2>/dev/null)" "1" "the happy path actually merges the docs PR"
  _eq "$(cat "$pp/waited" 2>/dev/null)" "$(git -C "$pp/origin" rev-parse -q --verify refs/heads/docs/promote-v2.0.0 2>/dev/null)" \
    "it waits for CI on the head docs-promote.sh pushed"
  _eq "$(git -C "$pp/origin" log -1 --format=%s refs/heads/docs/promote-v2.0.0~1 2>/dev/null)" "later on main" \
    "and that head builds on origin's main as it is now, not on a stale fetch"
  _eq "$(git -C "$pp/origin" rev-parse -q --verify refs/heads/docs/promote-v2.0.0 >/dev/null 2>&1 && echo pushed || echo no)" "pushed" \
    "the happy path actually pushes the branch"
  _eq "$(git -C "$pp/origin" show refs/heads/docs/promote-v2.0.0:website/scripts/ci/versions.json 2>/dev/null | jq -r '.versions[] | select(.id=="latest") | .ref')" \
    "v2.0.0" "and what it pushed is the repointed root"
  _eq "$(git -C "$pp/origin" show refs/heads/docs/promote-v2.0.0:README.md 2>/dev/null)" \
    "helm install x --version 2.0.0" "and the bumped README pins ride the same commit"
  rm -rf "$pp"

  # promote_docs_version must leave BOTH version menus agreeing, which is the
  # only thing that matters about it: it rewrote versions.json alone and the
  # gate failed the docs promotion PR of every GA, so the release shipped with
  # its documentation root on the previous version. Asserting on the GATE, not
  # on file contents, is deliberate: the generator and the checker are then
  # bound to each other and neither can drift alone.
  local dv; dv="$(mktemp -d)"
  mkdir -p "$dv/website/scripts/ci"
  cp "$ROOT/website/scripts/ci/render-version-config.py" "$dv/website/scripts/ci/"
  cat > "$dv/website/scripts/ci/versions.json" <<'JSON'
{
  "root_url": "https://example.invalid/leoflow/",
  "versions": [
    {"id": "latest", "ref": "v9.9.8", "subpath": "", "label": "v9.9.8 (latest)", "archived": false},
    {"id": "dev", "ref": "", "subpath": "dev", "label": "dev (main, unreleased)", "archived": false}
  ]
}
JSON
  printf '%s\n' '[params]' '  [[params.versions]]' '    version = "v9.9.8 (latest)"' '    url = "https://example.invalid/leoflow/"' \
    '  [[params.versions]]' '    version = "dev (main, unreleased)"' '    url = "https://example.invalid/leoflow/dev/"' > "$dv/website/hugo.toml"
  ( ROOT="$dv"; promote_docs_version v9.9.9 >/dev/null 2>&1 )
  local menu_rc=0
  bash "$ROOT/scripts/check-docs-version-menu.sh" "$dv/website/scripts/ci/versions.json" "$dv/website/hugo.toml" >/dev/null 2>&1 || menu_rc=$?
  _eq "$menu_rc" "0" "promote_docs_version leaves both version menus agreeing"
  _eq "$(grep -c 'v9.9.9 (latest)' "$dv/website/hugo.toml")" "1" "the hugo fallback names the new release"
  _eq "$(grep -c '^    version = "v9.9.8"$' "$dv/website/hugo.toml")" "1" "and keeps the superseded one as an archived leg"
  rm -rf "$dv"

  # run_gates judges the stale-pin gate against the release being cut. Run
  # bare, check-stale-versions.sh reads versions.json, which before the tag
  # still names the GA being replaced (on release-X.Y, an even older one), so
  # v0.5.4 was tagged with pages pinning 0.5.3 (#1934).
  local gd; gd="$(mktemp -d)"
  mkdir -p "$gd/scripts"
  printf '#!/bin/sh\nprintf "%%s\\n" "$*" >"%s/stale.argv"\n' "$gd" >"$gd/scripts/check-stale-versions.sh"
  printf '#!/bin/sh\nprintf "%%s\\n" "$*" >"%s/other.argv"\n' "$gd" >"$gd/scripts/check-other.sh"
  printf 'check-stale-versions.sh\ncheck-other.sh\n' >"$gd/gates.txt"
  ( ROOT="$gd" GATES_MANIFEST="$gd/gates.txt" run_gates v9.9.9-rc.1 release-9.9 >/dev/null 2>&1 )
  _eq "$(cat "$gd/stale.argv" 2>/dev/null)" "--candidate v9.9.9-rc.1" "run_gates judges stale pins against the tag being cut"
  _eq "$(cat "$gd/other.argv" 2>/dev/null)" "" "and still runs every other gate bare"
  # The gate set is compared with the manifest by name, not a count (#982): a
  # rename keeps the count and must still stop the cut.
  mv "$gd/scripts/check-other.sh" "$gd/scripts/check-renamed.sh"
  local gerr grc=0
  gerr="$( ( ROOT="$gd" GATES_MANIFEST="$gd/gates.txt" run_gates v9.9.9-rc.1 release-9.9 ) 2>&1 >/dev/null)" || grc=$?
  _eq "$grc" "1" "a renamed gate stops the cut"
  _eq "$(grep -c 'missing check-other.sh; unexpected check-renamed.sh' <<<"$gerr")" "1" "and the message names both sides"
  rm -rf "$gd"

  # The changelog sync runs after a GA tagged off main and only then: a patch
  # or a minor GA (ADR 0118) cut from release-X.Y. A GA cut from main is dated
  # on main itself, and an rc leaves [Unreleased] for its GA to date.
  _ws() { if PATCH_BRANCHES_FILE="$pbf" wants_changelog_sync "$1"; then echo sync; else echo no; fi; }
  _eq "$(_ws 0.5.4)"       "sync" "a patch GA from a release branch syncs its changelog to main"
  _eq "$(_ws 0.5.10)"      "sync" "patch 10 is a patch"
  _eq "$(_ws 0.6.0)"       "no"   "an unmapped minor GA was dated on main already"
  _eq "$(_ws 0.5.0)"       "sync" "a mapped minor GA was dated on its branch and syncs to main"
  _eq "$(_ws 0.5.0-rc.2)"  "no"   "a mapped minor's later rc has nothing dated to sync"
  _eq "$(_ws 0.6.3)"       "no"   "a patch GA cut from main was dated on main already"
  _eq "$(_ws 0.5.4-rc.1)"  "no"   "an rc has nothing dated to sync"
  # sync_changelog_pr runs past the tag push, so it must return 0 whatever the
  # script does, and must pass the version and --pr through. Driven in this
  # shell, not a subshell, for the same reason as promote_docs_version above.
  local sd; sd="$(mktemp -d)"
  printf '#!/bin/sh\nprintf "%%s\\n" "$*" >"%s/argv"\nexit 2\n' "$sd" >"$sd/sync.sh"
  local scrc=0
  CHANGELOG_SYNC_SCRIPT="$sd/sync.sh" sync_changelog_pr 9.9.10 >/dev/null 2>&1 || scrc=$?
  _eq "$scrc" "0" "sync_changelog_pr returns 0 when the sync fails"
  _eq "$(cat "$sd/argv" 2>/dev/null)" "9.9.10 --pr --fetch" "sync_changelog_pr runs the sync with --pr on a fresh origin/main"
  _eq "$(CHANGELOG_SYNC_SCRIPT="$sd/sync.sh" sync_changelog_pr 9.9.10 2>&1 >/dev/null | grep -c 'changelog-sync.sh 9.9.10 --pr --fetch')" "1" "and prints the manual recovery"
  _eq "$(test -f "$sd/sync.sh" && echo kept)" "kept" "an operator-supplied script is never deleted"
  rm -rf "$sd"

  # promote_verdict: the watch's definition of PUBLISHED (ADR 0071).
  _eq "$(promote_verdict '[{"name":"Gate release","conclusion":"success"},{"name":"Promote (verify images, chart, py3.N, Latest)","conclusion":"success"}]')" "PROMOTED" "a successful promote job is PUBLISHED"
  _eq "$(promote_verdict '[{"name":"Gate release","conclusion":"success"},{"name":"Promote (verify images, chart, py3.N, Latest)","conclusion":"failure"}]')" "NOT failure" "a failed promote is not PUBLISHED"
  _eq "$(promote_verdict '[{"name":"Gate release","conclusion":"failure"},{"name":"Promote (verify images, chart, py3.N, Latest)","conclusion":"skipped"}]')" "NOT skipped" "a promote skipped behind a red gate is not PUBLISHED"
  _eq "$(promote_verdict '[{"name":"Promote (verify images, chart, py3.N, Latest)","conclusion":null}]')" "NOT pending" "a promote still running is not PUBLISHED"
  _eq "$(promote_verdict '[{"name":"Promote the rc images to the GA","conclusion":"skipped"},{"name":"Gate release","conclusion":"success"},{"name":"Promote (verify images, chart, py3.N, Latest)","conclusion":"success"}]')" "PROMOTED" "a GA whose rc image promotion was skipped is PUBLISHED when the promote job succeeded"
  _eq "$(promote_verdict '[{"name":"Promote the rc images to the GA","conclusion":"success"},{"name":"Promote (verify images, chart, py3.N, Latest)","conclusion":"failure"}]')" "NOT failure" "a green rc image promotion does not hide a failed promote job"
  _eq "$(promote_verdict '[{"name":"Promote the rc images to the GA","conclusion":"success"}]')" "LEGACY" "the rc image promotion alone is not the promote job"
  _eq "$(promote_verdict '[{"name":"Gate release","conclusion":"success"}]')" "LEGACY" "a run from before ADR 0071 has no promote job"
  _eq "$(promote_verdict 'not json')" "NOT unreadable" "an unreadable job list never reads as PUBLISHED"

  # queue_verdict and runs_started: the queue preflight and the watch clock (#1685).
  _eq "$(queue_verdict 3 2 25)"   "OK"      "a quiet queue lets the tag go"
  _eq "$(queue_verdict 20 5 25)"  "OK"      "the threshold itself is still OK"
  _eq "$(queue_verdict 200 6 25)" "BUSY"    "a PR wave refuses the tag"
  _eq "$(queue_verdict '' 6 25)"  "UNKNOWN" "an unreadable count is UNKNOWN, not OK"
  _eq "$(queue_verdict 3 x 25)"   "UNKNOWN" "a non-number is UNKNOWN"
  _eq "$(runs_started '[{"status":"queued"},{"status":"queued"}]')" "no" "queued runs have not started"
  _eq "$(runs_started '[{"status":"queued"},{"status":"in_progress"}]')" "yes" "one run with a runner starts the clock"
  _eq "$(runs_started '[{"status":"completed","conclusion":"success"}]')" "yes" "a finished run has started"
  _eq "$(runs_started '[]')" "no" "no runs yet is not started"
  _eq "$(runs_started 'garbage')" "no" "an unreadable payload is not started"
  # release_runs: the engine image workflow is not part of the cut (ADR 0126).
  _eq "$(release_runs '[{"workflowName":"Release","status":"completed","conclusion":"success"},{"workflowName":"Release engine image","status":"completed","conclusion":"failure"}]' | jq -c '[.[].workflowName]')" '["Release"]' "the engine image run is left out of the tag's runs"
  _eq "$(release_verdict "$(release_runs '[{"workflowName":"Release","createdAt":"2026-12-26T00:00:00Z","status":"completed","conclusion":"success"},{"workflowName":"Release engine image","createdAt":"2026-12-26T00:00:01Z","status":"completed","conclusion":"failure"}]')")" "GREEN" "a red engine image run does not make the release red"
  _eq "$(release_verdict "$(release_runs '[{"workflowName":"Release","createdAt":"2026-12-26T00:00:00Z","status":"completed","conclusion":"success"},{"workflowName":"Release engine image","createdAt":"2026-12-26T00:00:01Z","status":"in_progress","conclusion":""}]')")" "GREEN" "a running engine image run does not keep the watch waiting"
  _eq "$(runs_started "$(release_runs '[{"workflowName":"Release","status":"queued"},{"workflowName":"Release engine image","status":"in_progress"}]')")" "no" "an engine image run with a runner does not start the release clock"
  _eq "$(release_runs '[{"status":"completed","conclusion":"failure"}]' | jq -c 'length')" "1" "a run without a workflow name is kept and judged"
  _eq "$(release_runs 'garbage')" "garbage" "an unreadable payload is passed through for run_verdict to judge"
  _eq "$(sed -n 's/^name: //p' "$ROOT/.github/workflows/release-engine.yaml")" "$ENGINE_IMAGE_WORKFLOW" "ENGINE_IMAGE_WORKFLOW is the name of release-engine.yaml"

  # The prepare commit carries its author's DCO sign-off: the "DCO" check runs
  # on the prepare PR like on any other, and the cut waits for it green.
  local sp; sp="$(mktemp -d)"
  if (cd "$sp" && export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null &&
    git -c init.defaultBranch=main init -q . && git config user.name "Rel Ease" &&
    git config user.email rel@example.invalid && echo x >f && git add f &&
    commit_prepare v9.9.9) >/dev/null 2>&1; then
    _eq "$(git -C "$sp" log -1 --format=%s)" "release: prepare v9.9.9" "the prepare commit names the tag"
    _eq "$(git -C "$sp" log -1 --format=%B | git -C "$sp" interpret-trailers --parse | grep '^Signed-off-by:')" \
      "Signed-off-by: Rel Ease <rel@example.invalid>" "the prepare commit is signed off by its author (DCO)"
  else
    _eq "commit failed" "committed" "commit_prepare commits the staged changes"
  fi
  rm -rf "$sp"

  # Red CI blocks a release. The override of a red check that is not required
  # travels in the tag annotation; without one the annotation is the old line.
  _eq "$(tag_message v1.2.3)" "leoflow v1.2.3" "a tag without an override keeps the old annotation"
  _eq "$(tag_message v1.2.3 'coverage badge API 502' | tail -1)" "Red-CI-override: coverage badge API 502" "the override reason is in the annotation"
  _eq "$(tag_message v1.2.3 '' 1 | tail -1)" "Rebuild-images: true" "--rebuild-images is in the annotation"
  _eq "$(tag_message v1.2.3 '' 0)" "leoflow v1.2.3" "no rebuild line without --rebuild-images"
  # ci_gate: release-ci-gate.sh's exit status decides, and only 0 passes.
  # Driven through a stub of the script, the way the cut calls it.
  local cg; cg="$(mktemp -d)"; mkdir -p "$cg/scripts"
  local code
  for code in 0 1 2; do
    printf '#!/usr/bin/env bash\necho "$*" >"%s/args"\nexit %s\n' "$cg" "$code" >"$cg/scripts/release-ci-gate.sh"
    if ( ROOT="$cg"; ci_gate deadbeefcafe main 60 "main tip" ) >/dev/null 2>&1; then got=pass; else got=stop; fi
    _eq "$got" "$([ "$code" = 0 ] && echo pass || echo stop)" "ci_gate on release-ci-gate.sh exit $code"
  done
  _eq "$(cat "$cg/args")" "deadbeefcafe main --wait 60" "ci_gate passes the sha, the base and the wait"
  rm -rf "$cg"
  # --allow-red without a reason stops before anything else runs.
  # Asserted on the message: main dies later anyway in a test shell.
  _eq "$( ( main 0.0.1 --allow-red ) 2>&1 | grep -c 'needs a reason')" 1 "--allow-red without a reason is refused"
  _eq "$( ( main 0.0.1 '--allow-red=  ' ) 2>&1 | grep -c 'needs a reason')" 1 "--allow-red with a blank reason is refused"

  if [ "$fail" = 0 ]; then echo "self-test: PASS"; else echo "self-test: FAIL"; return 1; fi
}

# ---- CI waiter -------------------------------------------------------------

# run_verdict <runs-json>: classify a sha's runs. Pure (jq only, no network)
# so --self-test can table it. Echoes exactly one of:
#
#   NONE                    no runs for this sha yet: keep waiting
#   PENDING                 at least one run has not completed
#   GREEN                   every run completed in {success, skipped, neutral}
#   FAILED                  at least one `failure`, and nothing worse
#   BLOCKED <conclusions>   a completed run whose conclusion is neither a pass
#                           nor a plain failure
#
# BLOCKED is the whole point. A cancelled run has status "completed" and a
# conclusion that is not "failure", so it is neither pending nor failed, and
# the old form here returned GREEN for it. On the merge commit that is the last
# gate before `git tag`, so the cut would tag a sha whose CI never finished and
# the "main red: NOT tagging" guard would never fire. timed_out,
# startup_failure, stale and action_required have the same shape.
#
# BLOCKED outranks FAILED, and the reason is the rerun loop rather than
# FLAKE_RE: the old `failed=` list only ever collected conclusion=="failure",
# so a cancelled run was never a rerun candidate to begin with. What it did
# instead was survive. One transient failure plus one cancelled run meant
# FLAKE_RE matched the failure, the rerun ground it to success, and the next
# iteration found an empty `failed` list with the cancelled run still sitting
# there, so the loop laundered the sha and echoed GREEN. Ranking BLOCKED above
# FAILED is what stops that. It also would not converge if we tried: `gh run
# rerun --failed` has nothing to act on when a run's jobs concluded cancelled.
#
# PENDING outranks both: a sha still in flight is not judged at all.
run_verdict() { # <runs-json>
  local j="$1" n pend blank bad anyfail
  n=$(printf '%s' "$j" | jq 'length' 2>/dev/null); [[ "$n" =~ ^[0-9]+$ ]] || n=0
  [ "$n" -eq 0 ] && { echo NONE; return; }
  pend=$(printf '%s' "$j" | jq '[.[] | select(.status!="completed")] | length' 2>/dev/null)
  [[ "$pend" =~ ^[0-9]+$ ]] || pend=1
  # An unpopulated conclusion is a read-window artifact, not a verdict, so it
  # counts as PENDING: the loop re-polls, and the deadline still fails it
  # closed. It must be caught HERE and not by the `bad` line below, because
  # gh's Run.Conclusion is a Go string: an absent conclusion marshals to ""
  # and never to null, so jq's `//` never fires on it, and `[""] | join(",")`
  # is "" so a non-empty test on the result cannot see it either. That is the
  # shape that returned GREEN for a completed run with no conclusion.
  blank=$(printf '%s' "$j" | jq '[.[] | select(.status=="completed") | select((.conclusion // "") == "")] | length' 2>/dev/null)
  [[ "$blank" =~ ^[0-9]+$ ]] || blank=1
  if [ "$pend" -gt 0 ] || [ "$blank" -gt 0 ]; then echo PENDING; return; fi
  # jq's own failure must not read as "nothing bad": check the exit status
  # rather than overloading emptiness of the result, or a malformed payload
  # falls through to GREEN.
  bad=$(printf '%s' "$j" | jq -r '[.[] | .conclusion | select(. != null and . != "" and . != "success" and . != "skipped" and . != "neutral" and . != "failure")] | unique | join(",")' 2>/dev/null) || { echo PENDING; return; }
  [ -n "$bad" ] && { echo "BLOCKED $bad"; return; }
  anyfail=$(printf '%s' "$j" | jq -r 'any(.[]; .conclusion == "failure")' 2>/dev/null) || { echo PENDING; return; }
  [ "$anyfail" = "true" ] && { echo FAILED; return; }
  echo GREEN
}

# promote_verdict <jobs-json>: what the release run's `promote` job says about
# the public pointers (ADR 0071). Pure (jq only) so --self-test can table it.
# <jobs-json> is the `jobs` array of the release run. Echoes one of:
#
#   PROMOTED   the promote job concluded success: chart pushed, and for a GA of
#              the newest minor, Latest and py3.N moved
#   LEGACY     the run has no promote job: release.yaml at this tag predates
#              ADR 0071 (a patch cut from a release branch that has not picked
#              it up yet), so a green run is still the old meaning of PUBLISHED
#   NOT <c>    the promote job exists and did not succeed (skipped, failure,
#              cancelled, or not finished): nothing public moved
#
# The job is the one named "Promote (...)". The GA-only job "Promote the rc
# images to the GA" also starts with "Promote" and is skipped when the image
# plan builds instead of promoting, so a prefix of "Promote" alone read that
# skip as an unpublished GA and left the docs root unpromoted (v0.6.4).
#
# A green run implies a successful promote today, since a skipped job leaves
# the run green only when its `if` is false, and promote's `if` is false only
# when the gate failed, which turns the run red. This reads the job anyway: the
# watch used to infer "published" from the gate's `exit 1` in another file,
# and one job's own conclusion is a fact rather than an inference (#1684).
promote_verdict() { # <jobs-json>
  local c
  c=$(printf '%s' "$1" | jq -r '[.[]? | select((.name // "") | startswith("Promote ("))] |
        if length == 0 then "LEGACY" else (.[0].conclusion // "pending") end' 2>/dev/null) || { echo "NOT unreadable"; return; }
  case "$c" in
    LEGACY)  echo LEGACY ;;
    success) echo PROMOTED ;;
    ""|null) echo "NOT pending" ;;
    *)       echo "NOT $c" ;;
  esac
}

# queue_verdict <queued> <in-progress> <max>: whether the Actions queue is
# quiet enough to push a tag. Pure, for --self-test. Echoes OK, BUSY or UNKNOWN.
#
# GitHub Actions has no job priority, so the release jobs wait behind every PR
# run already queued. The v0.5.3 GA was tagged during a wave of 245 PR runs and
# its jobs sat queued for about 50 minutes while the chart and Latest had
# already moved (#1684, #1685). An unreadable count is UNKNOWN, which warns and
# proceeds: an API blip must not stop a cut that the operator already confirmed
# the rest of.
queue_verdict() { # <queued> <in-progress> <max>
  local q="${1:-}" p="${2:-}" max="${3:-25}"
  [[ "$q" =~ ^[0-9]+$ && "$p" =~ ^[0-9]+$ && "$max" =~ ^[0-9]+$ ]] || { echo UNKNOWN; return; }
  if [ $((q + p)) -gt "$max" ]; then echo BUSY; else echo OK; fi
}

# runs_started <runs-json>: "yes" once any run on the tag got a runner. The
# watch deadline counts from then, not from the tag push, so a long queue does
# not use up the time the jobs themselves need (#1685). Queue time has its own,
# longer cap. Pure, for --self-test.
runs_started() { # <runs-json>
  local r
  r=$(printf '%s' "$1" | jq -r 'if type == "array" and length > 0 then
        (any(.[]; (.status // "queued") as $s | ["queued","waiting","pending","requested"] | index($s) | not) | if . then "yes" else "no" end)
      else "no" end' 2>/dev/null) || r=no
  echo "${r:-no}"
}

# ENGINE_IMAGE_WORKFLOW: the `name:` of .github/workflows/release-engine.yaml,
# which publishes the Dexa Engine image on the same tag. The engine is
# experimental and must never delay a release (ADR 0126), so the cut does not
# watch that run: a red or slow engine image never drafts a release or keeps
# the watch waiting. The self-test checks the name against the workflow file.
ENGINE_IMAGE_WORKFLOW="Release engine image"

# release_runs <runs-json>: the tag's runs the cut judges, every run but the
# engine image's. A payload that is not a list is passed through unchanged, so
# run_verdict still reads it as unreadable. Pure, for --self-test.
release_runs() { # <runs-json>
  local r
  r=$(printf '%s' "$1" | jq -c --arg skip "$ENGINE_IMAGE_WORKFLOW" \
        'if type == "array" then [.[] | select((.workflowName // "") != $skip)] else . end' 2>/dev/null) || r="$1"
  printf '%s' "${r:-$1}"
}

# latest_runs <runs-json>: keeps the newest run of each workflow. A pull
# request's guards run again on the same commit when a label changes, and the
# concurrency group of a pull request cancels the older run, so the commit
# carries a cancelled run next to the one that replaced it. Judging both would
# read that commit as BLOCKED forever. A run without a workflow name leaves the
# list as it is, so a payload of an unexpected shape is still judged in full.
#
# createdAt has one-second resolution, and the prepare PR is opened with its
# label in the same call, so `opened` and `labeled` start two runs of a guard in
# the same second and one cancels the other. max_by alone then picks either
# (v0.5.2 picked the cancelled one and died on a green PR). Among the runs tied
# at the newest second, a cancelled run is the one its sibling replaced, so the
# tied runs that were not cancelled are judged, all of them; only when every
# tied run was cancelled is the cancellation the verdict.
latest_runs() { # <runs-json>
  printf '%s' "$1" | jq 'if all(.[]; (.workflowName // "") != "" and (.createdAt // "") != "")
    then [group_by(.workflowName)[]
          | (map(.createdAt) | max) as $newest
          | [.[] | select(.createdAt == $newest)]
          | ([.[] | select(.conclusion != "cancelled")]) as $live
          | if ($live | length) > 0 then $live[] else .[] end]
    else . end' 2>/dev/null || printf '%s' "$1"
}

# release_verdict <runs-json>: run_verdict over the newest run of each release
# workflow. One tag push can start two runs of the same workflow in the same
# second, and GitHub cancels one of them; judging that one warned "a release
# run did not finish" about a release its sibling had published (#1028).
release_verdict() { run_verdict "$(latest_runs "$1")"; }

# wait_sha_green <sha>: block until every run for <sha> is completed; rerun only
# transient flakes (bounded); echo GREEN or RED. Robust to the post-rerun window
# where gh briefly reports the prior conclusion (it waits for pending==0).
# wait_pr_merged <pr>: print the merge commit of <pr> once the merge queue
# lands it. Fails when the PR is closed unmerged, or after CUT_QUEUE_MERGE_DEADLINE
# seconds (default two hours: the queue runs the full CI for each entry).
wait_pr_merged() {
  local pr="$1" start=$SECONDS deadline="${CUT_QUEUE_MERGE_DEADLINE:-7200}" st
  while [ $((SECONDS - start)) -le "$deadline" ]; do
    st="$(gh pr view "$pr" --repo "$REPO" --json state,mergeCommit -q '"\(.state) \(.mergeCommit.oid // "")"' 2>/dev/null || true)"
    case "$st" in
      "MERGED "?*) printf '%s' "${st#MERGED }"; return 0 ;;
      CLOSED*)     return 1 ;;
    esac
    sleep 30
  done
  return 1
}

# failed_runs_rerunnable <run-id>...: succeeds when every failed run is worth a
# rerun, that is when flake_verdict reads its failed-step log as "flake" or
# "unknown". An empty log (no step log, #1007, or logs not published yet right
# after the run concludes) is unknown, and for a cut unknown means rerun (#978,
# #2493). Each verdict is logged so a stop says which run was judged real.
failed_runs_rerunnable() {
  local rid v ok=0
  for rid in "$@"; do
    v="$(flake_verdict "$(gh run view "$rid" --log-failed 2>/dev/null | tail -c 2000000 || true)")"
    warn "failed run $rid: $v"
    [ "$v" = real ] && ok=1
  done
  return "$ok"
}

wait_sha_green() {
  local sha="$1" reruns=0 j verdict failed rid isflake start=$SECONDS
  local deadline="${CUT_WAIT_DEADLINE:-5400}" # 90 min; a stuck-queued run must not hang the cut forever
  while :; do
    if [ $((SECONDS - start)) -gt "$deadline" ]; then
      warn "timed out after ${deadline}s waiting on CI for ${sha:0:8}, inspect: gh run list --commit $sha"
      echo RED; return 2
    fi
    # --commit filters SERVER-side. The old form listed the 40 most recent runs
    # repo-wide and filtered headSha here, but one push fans out to ~7 runs and
    # the changelog guard alone appears 4x per sha (its labeled/unlabeled
    # triggers), so 40 runs spans about 5 shas. Measured on this repo: the
    # release sha's 4 runs were outside the window and the query returned 0,
    # which run_verdict reports as NONE, spinning to the deadline before dying
    # RED on a green sha.
    j=$(gh run list --commit "$sha" --limit 100 --json databaseId,status,conclusion,workflowName,createdAt 2>/dev/null \
          | jq '[.[]]' 2>/dev/null)
    j="$(latest_runs "$j")"
    # run_verdict coerces jq's output itself, so a partial or `null` read keeps
    # the loop waiting rather than declaring a verdict.
    verdict="$(run_verdict "$j")"
    case "$verdict" in
      NONE)     sleep 25; continue ;;
      PENDING)  sleep 45; continue ;;
      GREEN)    echo GREEN; return 0 ;;
      BLOCKED*) warn "CI for ${sha:0:8} has a run that did not finish (${verdict#BLOCKED }), a run that was cancelled or timed out says nothing about the code, so it is not rerun-eligible; inspect: gh run list --commit $sha"
                echo RED; return 1 ;;
      FAILED)   ;; # falls through to the flake path below
      *)        warn "run_verdict returned an unhandled verdict '$verdict': failing closed"
                echo RED; return 1 ;;
    esac
    failed=$(echo "$j" | jq -r '.[] | select(.conclusion=="failure") | .databaseId')
    isflake=0
    # shellcheck disable=SC2086 # one run id per word
    failed_runs_rerunnable $failed && isflake=1
    if [ "$isflake" = 1 ] && [ "$reruns" -lt 8 ]; then
      reruns=$((reruns+1)); warn "transient flake -> rerun #$reruns ($failed)"
      for rid in $failed; do gh run rerun "$rid" --failed >/dev/null 2>&1; done
      sleep 90; continue
    fi
    echo RED; return 1
  done
}

# ---- prepare edits ---------------------------------------------------------

# resume_target <chart-version> <tag> [base]: echo the sha --resume should pick
# up at, or die. base is the branch the cut targets (release_base), main by
# default. Split out so --self-test can drive both answers against a throwaway
# repository; it is the only thing standing between --resume and a tag on the
# wrong commit.
resume_target() { # <chart-version> <tag> [base]
  local cv="$1" tag="$2" base="${3:-main}" tip on_tip c v intro=""
  # Every answer below comes out of `git rev-list`, which a shallow clone
  # truncates without saying so. At depth 1 the shallow root has no parents, so
  # it is not TREESAME to anything and is listed even though it never touched
  # Chart.yaml: intro lands on the tip, the "main advanced" warn never fires,
  # and the plateau bug this function exists to kill comes back silent. Deeper
  # is worse: a wrong sha with a confident exclusion list. Refuse instead:
  # actions/checkout defaults to fetch-depth 1, and --resume is advertised for
  # automation, so this is the clone shape CI would hand us.
  [ "$(git rev-parse --is-shallow-repository 2>/dev/null)" = false ] ||
    die "--resume: this is a shallow clone, rev-list is truncated here, so the walk would tag the wrong commit (at depth 1, silently the tip). Run: git fetch --unshallow"
  tip="$(git rev-parse "origin/$base" 2>/dev/null)" || die "--resume: cannot resolve origin/$base"
  on_tip="$(git show "${tip}:helm/dexaflow/Chart.yaml" 2>/dev/null | awk '/^version:/{print $2; exit}')"
  [ -n "$on_tip" ] || die "--resume: no Chart.yaml version at ${tip:0:8}"
  [ "$on_tip" = "$cv" ] || die "--resume: $base carries chart $on_tip, not $cv; $base does not hold a prepared $tag."

  # The tip is the WRONG answer, and it looks right. A chart version is a
  # plateau, not an edge: it stays equal to cv for every commit from the prepare
  # merge until the next cut, so anything merged in between passes the check.
  # Measured on this repo: three commits carried 0.4.5-rc.2, and the tip was two
  # unrelated PRs ahead of the prepare commit the tag belongs on. Walk back to
  # the commit that INTRODUCED cv: the same sha the non-resume path produces.
  for c in $(git rev-list "origin/$base" -- helm/dexaflow/Chart.yaml); do
    v="$(git show "${c}:helm/dexaflow/Chart.yaml" | awk '/^version:/{print $2; exit}')"
    [ "$v" = "$cv" ] || break
    intro="$c"
  done
  [ -n "$intro" ] || die "--resume: no commit on $base introduces chart $cv"
  if [ "$intro" != "$tip" ]; then
    warn "resume: $base advanced since $tag was prepared; tagging ${intro:0:8} and excluding:"
    git log --oneline "$intro..origin/$base" >&2
  fi
  printf '%s' "$intro"
}

# promote_docs_pr <tag>: land the docs promotion, AFTER the tag exists.
#
# This cannot ride in the prepare commit. versions.json lives under website/,
# which is in website-deploy.yml's push path filter, so the prepare merge would
# trigger a deploy whose `latest` leg checks out `ref: <tag>`, a tag the cut
# has not created yet, because it tags only after main is green on that very
# commit. The deploy fails, wait_sha_green sees red, and the cut dies at the
# merge-commit gate with no scripted way out: --resume cannot help either,
# since the sha stays red until the tag exists and the tag is what the red run
# is blocking. The GA would be unpublishable.
#
# Post-tag also happens to be the only ordering that WORKS: the deploy reads
# versions.json from the triggering ref (main), not from the tag, and a tag
# push does not trigger that workflow at all. So the promotion must arrive as
# its own push to main, after the tag is real.
#
# The pull request itself is scripts/docs-promote.sh's (promote_docs_version
# and docs_promote_pr, sourced above). The Docs promote workflow runs the same
# `--pr` when the release run of a GA goes green, so a tag pushed without this
# script still moves the root (#1935); whichever runs second finds the pull
# request the first opened. The cut then waits for it and merges it.
#
# docs_promote_pr runs in a scratch worktree of origin/main, so the operator's
# checkout is never switched, and in a command substitution, so nothing in it
# can exit this shell past the tag push.
#
# Failures here warn rather than die: the release is already published, and a
# stale docs root is recoverable by re-running the promotion by hand. Dying
# would tell the operator the cut failed when it did not.
promote_docs_pr() { # <tag>
  local tag="$1" ans pr sha
  if ! ans="$(DOCS_PROMOTE_REPO="$ROOT" DOCS_PROMOTE_SLUG="$REPO" docs_promote_pr "$tag" fetch)"; then
    warn "docs promotion for $tag failed (above). The release is published, but the docs root still serves the previous GA. Recover with: scripts/docs-promote.sh $tag --pr --fetch, or run the Docs promote workflow with tag $tag (RELEASING.md)"
    return 0
  fi
  if [ -z "$ans" ]; then log "docs: root already serves $tag or a newer GA"; return 0; fi
  pr="${ans%% *}"; sha="${ans#* }"
  log "docs promotion PR #$pr: waiting for CI"
  # Its own budget: wait_sha_green restarts the clock per call, so the default
  # 5400s would pin the operator's terminal for 90 minutes on a docs PR after
  # the release is already out. ci.yaml has no path filter, so this one-file PR
  # still drags the full suite: 30 minutes is generous for it. An operator who
  # exports CUT_WAIT_DEADLINE overrides this default and gets their own value,
  # whether it is larger or smaller.
  if [ "$(CUT_WAIT_DEADLINE="${CUT_DOCS_WAIT_DEADLINE:-${CUT_WAIT_DEADLINE:-1800}}" wait_sha_green "$sha")" = GREEN ]; then
    # Auto-merge: the PR merges once its required checks pass (through the
    # merge queue when the ruleset has it on; gh refuses --delete-branch then).
    gh pr merge "$pr" --repo "$REPO" --squash --auto >/dev/null 2>&1 &&
      log "docs promotion PR #$pr enqueued; the docs root serves $tag once it merges" || warn "docs promotion PR #$pr is green but could not be enqueued; enqueue it by hand"
  else
    warn "docs promotion PR #$pr is not green. The release is published, but the docs root still serves the previous GA. Fix and merge #$pr. If its checks never started, the workflow opened it with GITHUB_TOKEN, which starts no workflows: close and reopen it (RELEASING.md)."
  fi
}

read_chart_version() { awk '/^version:/{print $2; exit}' "$CHART"; }

bump_chart() { # <chart_version>
  local cv="$1"
  # version + appVersion move in lockstep (ADR 0028).
  perl -0pi -e "s/^version: .*/version: $cv/m; s/^appVersion: .*/appVersion: \"$cv\"/m" "$CHART"
}

# unreleased_has_entries <changelog>: true when the [Unreleased] section holds
# any non-blank line before the next release heading.
unreleased_has_entries() {
  awk '/^## \[Unreleased\]/{u=1; next} u && /^## \[/{exit} u && NF{found=1; exit} END{exit !found}' "$1"
}

# base_has_pending_changes <base>: true when origin/<base> has something to
# release, a fragment under .changes/unreleased/ or an entry already in its
# [Unreleased]. Checked before the prepare branch exists, on an rc as well as a
# GA: v0.5.11-rc.1 was tagged and built with nothing to say, because v0.5.10's
# GA had been cut from the same main the day before, and only the Release
# workflow's notes step noticed, after the assets were uploaded.
base_has_pending_changes() { # <base>
  local base="$1" cl
  git ls-tree --name-only "origin/$base" .changes/unreleased/ 2>/dev/null | grep -qE '\.ya?ml$' && return 0
  cl="$(mktemp)"
  git show "origin/$base:CHANGELOG.md" >"$cl" 2>/dev/null || { rm -f "$cl"; return 1; }
  unreleased_has_entries "$cl"; local rc=$?
  rm -f "$cl"
  return "$rc"
}

# date_the_changelog <chart_version>: GA only, move [Unreleased] to a dated
# section and open a fresh [Unreleased]. rc keeps [Unreleased] untouched.
date_the_changelog() {
  local cv="$1" today; today="$(date -u +%F)"
  grep -q '^## \[Unreleased\]' "$CHANGELOG" || die "CHANGELOG has no [Unreleased] section"
  # The fold has already run, so an empty section means this GA records
  # nothing it ships, and dating it would publish an empty release section
  # that no gate questions (#971).
  unreleased_has_entries "$CHANGELOG" || die "CHANGELOG [Unreleased] is empty after folding the fragments: a GA must record what it ships (add the missing entries, then re-run)"
  perl -0pi -e "s/^## \\[Unreleased\\]/## [Unreleased]\n\n## [$cv] - $today/m" "$CHANGELOG"
}

# create_prepare_pr: opens the release-prep PR. Extracted so --self-test can
# assert the argv against a gh stub.
#
# --label skip-changelog is load-bearing, not tidiness. changelog-guard.yaml
# triggers on every pull_request to main and exempts only that label, and on an
# rc the prepare PR touches Chart.yaml but deliberately leaves [Unreleased]
# alone, and it adds no fragment either: the fold consumes the pending ones
# rather than creating any. So the guard finds nothing recorded and fails the
# PR. FLAKE_RE does not match "records no changelog entry" (correctly: it is not
# a flake), so wait_sha_green returns RED and the cut dies. Release-prep is
# exactly the case the label documents. The guard runs on pull requests to
# release-* too, so a patch prepare PR needs the label just the same.
create_prepare_pr() { # <branch> <title> <body> [base]
  gh pr create --repo "$REPO" --base "${4:-main}" --head "$1" --title "$2" --body "$3" --label skip-changelog
}

run_gates() { # <tag> <base>
  local tag="$1" base="$2" s ok=0 out rc
  # nullglob: without it an empty glob leaves the literal pattern, bash exits
  # 127 on it, and the cut dies reporting "gate FAIL check-*.sh".
  shopt -s nullglob
  local -a gates=("$ROOT"/scripts/check-*.sh)
  shopt -u nullglob
  # A gate renamed out of check-*.sh silently leaves the cut's gate set with no
  # signal at all, so compare it with the committed manifest and name what
  # differs (#982). check-script-selftests.sh makes the same comparison on every
  # pull request; this one guards the cut itself.
  local diff_msg
  if ! diff_msg="$(for s in "${gates[@]}"; do basename "$s"; done | manifest_diff "${GATES_MANIFEST:-$ROOT/.github/ci/gates.txt}")"; then
    echo "gate set differs: $diff_msg" >&2
    return 1
  fi
  for s in "${gates[@]}"; do
    # Capture rather than discard: a bare "gate FAIL <name>" during a cut is
    # unrecoverable, since $logf does not exist until after the tag.
    # check-changelog-entry.sh compares [Unreleased] with its base, origin/main
    # by default. A patch cut builds on release-X.Y, whose [Unreleased] holds the
    # entries an earlier rc folded, while main's stays empty since fragments
    # replaced hand edits. Against main, a GA that dates [Unreleased] reads as
    # "no entry" (empty before, empty after), so the gate gets the cut's base.
    # check-stale-versions.sh judges against the release being cut: bare, it
    # reads versions.json, which still names the GA this cut replaces (on
    # release-X.Y an older one still), and v0.5.4 was tagged with pages
    # pinning 0.5.3 that way (#1934).
    if [[ "$s" == *chart-version-matches-tag* ]]; then out="$(bash "$s" "$tag" 2>&1)"
    elif [[ "$s" == *check-changelog-entry* ]]; then out="$(bash "$s" "origin/$base" 2>&1)"
    elif [[ "$s" == *check-stale-versions* ]]; then out="$(bash "$s" --candidate "$tag" 2>&1)"
    # A GA needs the validation record of one of its rcs (#1026).
    elif [[ "$s" == *check-rc-validation* ]]; then out="$(bash "$s" "$tag" 2>&1)"
    else out="$(bash "$s" 2>&1)"; fi
    rc=$?
    if [ "$rc" -ne 0 ]; then
      printf 'gate FAIL %s\n%s\n' "$(basename "$s")" "$out" >&2; ok=1
    elif [[ "$out" == *"gate skipped"* ]]; then
      # A gate that has no question to ask at cut time must not be reported as
      # a PASS: 6/6 PASS for 5 gates that ran is false confidence.
      log "gate SKIP $(basename "$s"): not applicable at cut time"
    else
      log "gate PASS $(basename "$s")"
    fi
  done
  return $ok
}

# check_queue <0|1|dry>: the queue preflight before the tag (#1685). Returns 1 on
# a busy queue unless forced; the counts are logged either way.
check_queue() { # <0 | 1 (--force-queue) | dry (report only)>
  local q p v max="${CUT_MAX_QUEUED:-25}"
  q=$(gh api "repos/$REPO/actions/runs?status=queued&per_page=1" --jq .total_count 2>/dev/null || true)
  p=$(gh api "repos/$REPO/actions/runs?status=in_progress&per_page=1" --jq .total_count 2>/dev/null || true)
  v="$(queue_verdict "$q" "$p" "$max")"
  case "$v" in
    OK)      log "actions queue: ${q} queued, ${p} in progress (max ${max})" ;;
    UNKNOWN) warn "could not read the Actions queue; tagging without the queue preflight" ;;
    BUSY)    warn "actions queue: ${q} queued, ${p} in progress, above CUT_MAX_QUEUED=${max}"
             [ "$1" = dry ] && { warn "the real cut refuses here unless --force-queue"; return 0; }
             [ "$1" = 1 ] && { warn "--force-queue: tagging anyway"; return 0; }
             return 1 ;;
  esac
}

confirm_tag() { # <tag>
  [ "${ASSUME_YES:-0}" = 1 ] && { log "confirmation: --yes"; return 0; }
  local ans
  printf '\033[1;33mTag and publish %s? This is irreversible. Type the tag to confirm: \033[0m' "$1"
  read -r ans
  [ "$ans" = "$1" ] || die "confirmation did not match (got '$ans'): aborting before tag"
}

# ---- main flow -------------------------------------------------------------

main() {
  # Initialize the confirmation flag HERE so an exported ASSUME_YES already in the
  # operator's shell or CI env can never silently bypass confirm_tag (M1). Only
  # --yes, parsed below, may set it.
  ASSUME_YES=0
  local arg version="" dry=0 resume=0 force_queue=0 allow_red="" rehearse=0
  REBUILD_IMAGES=0
  for arg in "$@"; do
    case "$arg" in
      --allow-red=*) allow_red="${arg#--allow-red=}"
                     [ -n "${allow_red// /}" ] || die "--allow-red needs a reason: --allow-red=\"<why the red check does not matter for this release>\"" ;;
      --allow-red) die "--allow-red needs a reason: --allow-red=\"<why the red check does not matter for this release>\"" ;;
      --self-test) self_test; exit $? ;;
      --dry-run)   dry=1 ;;
      --rehearse)  rehearse=1 ;;
      --yes)       ASSUME_YES=1 ;;
      --resume)    resume=1 ;;
      --force-queue) force_queue=1 ;;
      --rebuild-images) REBUILD_IMAGES=1 ;;
      -*)          die "unknown flag: $arg" ;;
      *)           version="$arg" ;;
    esac
  done
  [ -n "$version" ] || die "usage: cut-release.sh <version> [--dry-run | --rehearse] [--yes] [--resume] [--force-queue] [--allow-red=<reason>] [--rebuild-images]"
  # --rehearse runs the real cut up to its first effect outside this clone:
  # every preflight check refuses as it would for real (a dry run only warns),
  # then the prepare commit is built on a local throwaway branch, every gate
  # runs, and the branch is deleted. Nothing is pushed, opened or tagged. A
  # cut that passes it fails afterwards only on something remote (CI, the
  # queue, the network), never on a gate (#2617, #2618).
  if [ "$rehearse" = 1 ] && { [ "$dry" = 1 ] || [ "$resume" = 1 ]; }; then
    die "--rehearse cannot be combined with --dry-run or --resume"
  fi

  version="${version#v}"
  valid_version "$version" || die "invalid version '$version' (want X.Y.Z or X.Y.Z-rc.N)"
  local tag cv logf base; tag="$(normalize_tag "$version")"; cv="$(chart_version "$version")"
  logf="$ROOT/.release-$tag.log"
  # Where this cut lands: main for X.Y.0 and its candidates, release-X.Y for
  # every later patch (ADR 0062). Derived from the version rather than taken
  # from the checkout, so a patch can never be cut from main by being on it.
  base="$(release_base "$version")"

  # helm and PyYAML are here because run_gates globs scripts/check-*.sh, and
  # check-migrate-pod-selection.sh renders the chart to compare selectors
  # against the migrate hook's pod labels. Without them the cut fails
  # mid-flight as "gate FAIL check-migrate-pod-selection.sh" rather than as a
  # named missing tool, which is the wrong place to learn it.
  for t in gh jq git helm-docs helm; do command -v "$t" >/dev/null || die "missing tool: $t"; done
  # The gates are bash 4+ and GNU scripts run through the `bash`, `sed` and
  # `date` on PATH. On macOS /bin comes first: its bash 3.2 has no mapfile
  # (check-runtime-data-lock.sh dies with rc 127) and spends hours at 100% CPU
  # in a self-test that takes a second on bash 5, and BSD sed and date fail the
  # `sed -i` and `date -d` self-tests. v0.5.9-rc.1 hung there with no message.
  local gate_bash_major
  gate_bash_major="$(bash -c 'echo "${BASH_VERSINFO[0]}"' 2>/dev/null || echo 0)"
  { [ "${BASH_VERSINFO[0]}" -ge 4 ] && [ "${gate_bash_major:-0}" -ge 4 ]; } ||
    die "bash 4 or newer is required on PATH (found $(bash -c 'echo $BASH_VERSION' 2>/dev/null)); on macOS put Homebrew's bash first, e.g. mkdir -p /tmp/cutbin && ln -sf /opt/homebrew/bin/bash /tmp/cutbin/bash && PATH=/tmp/cutbin:\$PATH"
  sed --version 2>/dev/null | grep -q GNU ||
    die "GNU sed is required on PATH; on macOS: brew install gnu-sed and prepend /opt/homebrew/opt/gnu-sed/libexec/gnubin to PATH"
  date -d @0 +%s >/dev/null 2>&1 ||
    die "GNU date is required on PATH; on macOS: brew install coreutils and prepend /opt/homebrew/opt/coreutils/libexec/gnubin to PATH"
  python3 -c 'import yaml' 2>/dev/null || die "missing python module: PyYAML (pip install pyyaml), several scripts/check-*.sh parse YAML"

  log "cutting $tag (chart $cv, $(is_rc "$version" && echo prerelease || echo GA)) from $base"
  # --tags explicitly: `git fetch origin main` does not follow tags, so a local
  # check alone passes in a clone that never saw a tag pushed from elsewhere:
  # which is exactly the --resume situation.
  git fetch origin --tags -q >/dev/null 2>&1 || warn "could not refresh tags: the 'tag already exists' check below is local-only"
  git rev-parse -q --verify "refs/tags/$tag" >/dev/null 2>&1 && die "tag $tag already exists"

  # A patch needs its release branch to exist. It is created once, from the
  # vX.Y.0 tag, by hand: creating it is a one-time decision about the minor,
  # not a step of every cut. Dry runs report rather than die, so the plan can
  # be previewed before the branch is made.
  local base_ok=1
  if [ "$base" != main ]; then
    git ls-remote --exit-code --heads origin "$base" >/dev/null 2>&1 || base_ok=0
    if [ "$base_ok" = 0 ] && [ "$dry" != 1 ]; then
      if is_patch "$version"; then
        die "$base does not exist on origin. Create it from the minor's GA tag first: git push origin v$(minor_of "$version").0^{commit}:refs/heads/$base"
      fi
      die "$base does not exist on origin. A minor's later candidates and its GA come from the branch its rc.1 opened: git push origin v$(minor_of "$version").0-rc.1^{commit}:refs/heads/$base (ADR 0118)"
    fi
  fi

  # A patch ships everything main gained since vX.Y.0 unless it was skipped on
  # purpose (scripts/release-gap.sh). Nothing carries a change across on its
  # own, so without this check a fix merged on main can miss the patch
  # silently. --resume skips it: the prepare half already passed it.
  if [ "$base" != main ] && [ "$base_ok" = 1 ] && [ "$resume" != 1 ]; then
    local gap_out gap_rc=0
    gap_out="$("$ROOT/scripts/release-gap.sh" "$version" --fetch 2>&1)" || gap_rc=$?
    if [ "$gap_rc" != 0 ]; then
      printf '%s\n' "$gap_out" >&2
      # 1 is a list of missing commits; anything else means the check did not
      # run, and nothing was verified, so even a dry run stops.
      [ "$gap_rc" = 1 ] || die "release-gap.sh could not run (exit $gap_rc, above), so nothing was checked against main"
      if [ "$dry" = 1 ]; then
        warn "$base is missing commits from main (above); the real cut will refuse until each is cherry-picked or listed in .github/release-skip.txt"
      else
        die "$base is missing commits from main (above): cherry-pick each one, or list it with a reason in .github/release-skip.txt on $base"
      fi
    fi
  fi

  # A release ships docs for every user-facing change it carries, or a
  # recorded reason why not (scripts/docs-gap.sh). The per pull request guard
  # judges each change once, when it is opened; this looks again over the whole
  # release, so a skip nobody justified, or a docs PR that never came, stops
  # the cut instead of reaching users. --resume skips it: the prepare half
  # already passed it.
  if [ "$base_ok" = 1 ] && [ "$resume" != 1 ]; then
    local docs_out docs_rc=0
    docs_out="$("$ROOT/scripts/docs-gap.sh" "$version" --fetch 2>&1)" || docs_rc=$?
    if [ "$docs_rc" != 0 ]; then
      printf '%s\n' "$docs_out" >&2
      [ "$docs_rc" = 1 ] || die "docs-gap.sh could not run (exit $docs_rc, above), so nothing was checked for docs"
      if [ "$dry" = 1 ]; then
        warn "user-facing changes on $base ship without docs (above); the real cut will refuse until each is documented, labelled skip-docs with a 'Skip-docs: <reason>' line, or listed in .github/docs-skip.txt on $base"
      else
        die "user-facing changes on $base ship without docs (above): document each one, label its pull request skip-docs with a 'Skip-docs: <reason>' line, or list it with a reason in .github/docs-skip.txt on $base"
      fi
    fi
  fi

  # main must already carry the changelog of every patch tagged so far
  # (scripts/changelog-sync.sh). A minor cut from main folds main's fragments,
  # so one that shipped in a patch and was never synced back would be
  # published again as new: that refuses. A patch cut builds on release-X.Y and
  # its notes are not affected, and the sync it opens after its tag repairs the
  # earlier ones too, so there it only warns. Read from origin/main, never from
  # this checkout.
  if [ "$resume" != 1 ]; then
    local sync_script sync_out sync_rc=0
    if sync_script="$(changelog_sync_script)"; then
      git fetch origin main -q >/dev/null 2>&1 || true
      sync_out="$(CHANGELOG_SYNC_REPO="$ROOT" bash "$sync_script" --check-all 2>&1)" || sync_rc=$?
      [ "$sync_script" = "$ROOT/scripts/changelog-sync.sh" ] || rm -f "$sync_script"
      if [ "$sync_rc" != 0 ]; then
        printf '%s\n' "$sync_out" | head -40 >&2
        if [ "$base" = main ] && [ "$dry" != 1 ]; then
          die "main does not carry the changelog of a patch already released (above), and this cut would fold its fragments again. Run scripts/changelog-sync.sh <that X.Y.Z> --pr, merge the pull request, then cut."
        fi
        warn "main does not carry the changelog of a patch already released (above); run scripts/changelog-sync.sh <that X.Y.Z> --pr. A minor cut refuses until it does."
      fi
    else
      warn "scripts/changelog-sync.sh is not on origin/main yet, so main was not checked for an unsynced patch changelog"
    fi
  fi

  # Red CI blocks a release: the base's tip must pass every check the base
  # requires before anything is prepared. A prepare PR built on a red tip
  # inherits the failure, and the cut used to learn that only at the merge
  # commit, an hour later. Running checks are waited for (CUT_TIP_WAIT_DEADLINE,
  # default 30 min); a dry run reports without waiting. --resume skips it: the
  # merge commit it picks up is judged below, by the same script.
  if [ "$base_ok" = 1 ] && [ "$resume" != 1 ]; then
    git fetch origin "$base" -q || die "cannot reach origin"
    local tip; tip="$(git rev-parse "origin/$base")"
    if [ "$dry" = 1 ]; then
      bash "$ROOT/scripts/release-ci-gate.sh" "$tip" "$base" || warn "$base tip ${tip:0:8} is not green (above); the real cut waits for running checks and refuses on a red one"
    else
      log "$base tip ${tip:0:8}: required checks"
      ci_gate "$tip" "$base" "${CUT_TIP_WAIT_DEADLINE:-1800}" "$base tip"
    fi
    # A GA rebuilds the data image of the rc it promotes, and the scan's answer
    # depends on the day's advisory database: v0.5.10's GA scan found eight
    # HIGH findings its rc's scan had not. Under ADR 0108 a fixable CRITICAL
    # stops a GA and a HIGH only warns. Scanning here, before anything is
    # prepared, catches a CRITICAL while it costs nothing; the scan runs again
    # right before the tag. The prepare commit changes neither the image nor
    # .trivyignore.yaml, so the tip answers for it.
    if ! is_rc "$version"; then
      log "data image of the promoted rc, scanned for $tag (ADR 0108)"
      if ! "$ROOT/scripts/release-data-image-scan.sh" "$tag" "$tip"; then
        [ "$dry" = 1 ] || die "the data image $tag would ship has a fixable CRITICAL or could not be scanned (above): nothing prepared. Fix it or accept it in .trivyignore.yaml on $base, then cut again"
        warn "the data image $tag would ship has a fixable CRITICAL or could not be scanned (above); the real cut stops here"
      fi
    fi
  fi

  if [ "$dry" = 1 ] && [ "$resume" = 1 ]; then
    log "DRY RUN (--resume): no tag, no push:"
    [ "$base_ok" = 1 ] || die "$base does not exist on origin, so there is nothing to resume"
    git fetch origin "$base" -q || die "cannot reach origin"
    local rsha; rsha="$(resume_target "$cv" "$tag" "$base")" || exit 1
    printf '  would tag:     %s at %s\n  chart there:   %s\n  skipped:       prepare, gates, PR, merge (already on %s)\n' \
      "$tag" "${rsha:0:8}" "$cv" "$base"
    exit 0
  fi

  if [ "$dry" = 1 ]; then
    log "DRY RUN: plan only, no branch/commit/PR/tag:"
    # The queue preflight the real cut runs before the tag, reported only.
    check_queue dry || true
    # The fragment count is part of the plan, not a detail. The cut CONSUMES
    # .changes/unreleased/, on an rc as well as a GA, and a plan that says
    # "unchanged" while two entries are about to move into the changelog is
    # wrong in the one place someone reads before authorising a release.
    local pending
    pending="$(ls "$ROOT"/.changes/unreleased/*.yaml "$ROOT"/.changes/unreleased/*.yml 2>/dev/null | wc -l | tr -d ' ')"
    # The fragments that matter are the ones on the base, not in this checkout.
    if [ "$base_ok" = 1 ] && git fetch origin "$base" -q 2>/dev/null; then
      pending="$(git ls-tree --name-only "origin/$base" .changes/unreleased/ 2>/dev/null | grep -cE '\.ya?ml$')"
    fi
    local base_note="" from_chart
    if [ "$base_ok" != 1 ]; then
      case "$version" in
        *.0|*.0-rc.*) base_note=" (MISSING on origin: create it from v$(minor_of "$version").0-rc.1 before the real cut)" ;;
        *) base_note=" (MISSING on origin: create it from v$(minor_of "$version").0 before the real cut)" ;;
      esac
    fi
    from_chart="$(git show "origin/$base:helm/dexaflow/Chart.yaml" 2>/dev/null | awk '/^version:/{print $2; exit}')"
    printf '  base:          %s%s\n  branch:        release/%s\n  tag:           %s\n  chart version: %s -> %s\n  kind:          %s\n  fragments:     %s\n  changelog:     %s\n  main sync:     %s\n' \
      "$base" "$base_note" "$tag" "$tag" "${from_chart:-$(read_chart_version)}" "$cv" \
      "$(is_rc "$version" && echo 'rc, keeps [Unreleased]' || echo 'GA, dates [Unreleased]')" \
      "$pending pending, folded into [Unreleased] and removed" \
      "$(is_rc "$version" && echo "[Unreleased] gains the $pending folded entry(ies)" || echo "[Unreleased] + $pending folded -> [$cv] - $(date -u +%F)")" \
      "$(wants_changelog_sync "$version" && echo "after the tag, a PR to main: changelog: sync $tag to main" || echo 'none (nothing folds outside main)')"
    exit 0
  fi

  if ! git diff --quiet || ! git diff --cached --quiet; then die "working tree not clean"; fi
  [ "$(git rev-parse --abbrev-ref HEAD)" = "$base" ] || warn "not on $base (on $(git rev-parse --abbrev-ref HEAD)); the cut builds on origin/$base regardless"
  # Unchecked, a stale origin/<base> feeds both the re-cut guard and the branch
  # this cut is built on. The --resume path already dies here; so should this.
  git fetch origin "$base" -q || die "cannot reach origin"

  local sha
  if [ "$resume" = 1 ]; then
    # A cut is a transaction with an irreversible middle: by the time it waits
    # on the merge commit, the prepare PR is merged, main carries the bump, and
    # gh deleted release/<tag>. If it dies there: #975 refusing to tag on a run
    # that did not finish is the way it dies: re-invoking hits the re-cut guard
    # below ("chart on main is already ..."), which cannot tell an interrupted
    # cut from an accidental re-cut of a released version. That left tagging by
    # hand as the only way forward, which is the manual step this script exists
    # to remove. It happened on v0.4.5-rc.2.
    #
    # The safety property that makes resuming safe already exists in the normal
    # path: main's Chart.yaml at the sha must carry exactly the version being
    # cut. If it does, the prepare half genuinely completed and only the tag is
    # missing. If it does not, this is not an interrupted cut and --resume is
    # the wrong tool. There is deliberately no override for that check.
    git fetch origin "$base" -q || die "--resume: cannot reach origin; refusing to judge $base from a stale clone"
    sha="$(resume_target "$cv" "$tag" "$base")" || exit 1
    log "resume: $base already carries $cv at ${sha:0:8}; picking up at the merge-commit gate"
  else
  # Re-cut guard: the target version must differ from what the base already
  # carries, so `--yes` with a fat-fingered or already-released version can't
  # silently re-cut the current line.
  local cur; cur="$(git show "origin/$base:helm/dexaflow/Chart.yaml" | awk '/^version:/{print $2; exit}')"
  [ "$cv" != "$cur" ] || die "chart on $base is already $cur, nothing to cut (re-cut of the same version?)"
  # A release branch carries one minor for its whole life. A chart of another
  # minor there means the branch was made from the wrong tag.
  if [ "$base" != main ] && [ "$(minor_of "$cur")" != "$(minor_of "$cv")" ]; then
    die "$base carries chart $cur, not a $(minor_of "$cv").x version. Was it created from the wrong tag?"
  fi
  # A patch cut from main ships everything main has. Once main's chart names
  # a later minor (its rc was cut), main is no longer that minor's line: the
  # patch needs release-X.Y (ADR 0102).
  if [ "$base" = main ] && is_patch "$version" && [ "$(minor_of "$cur")" != "$(minor_of "$cv")" ]; then
    die "main carries chart $cur, not a $(minor_of "$cv").x version, so a $cv patch cannot come from it. Create release-$(minor_of "$cv") from v$(minor_of "$cv")'s newest GA tag and map it in .github/patch-branches.txt (ADR 0102)"
  fi

  base_has_pending_changes "$base" ||
    die "origin/$base has nothing to release: no fragment under .changes/unreleased/ and an empty [Unreleased] in CHANGELOG.md. Everything merged since the last tag was skip-changelog work, so $tag would ship what the previous release already shipped. Check: git log --oneline \$(git describe --tags --abbrev=0 origin/$base)..origin/$base"

  local branch="release/$tag"
  # Safe re-run (M3): a prior failed cut can leave release/<tag> behind (local or
  # remote) + an open PR. Refuse with an explicit cleanup rather than mutating the
  # wrong tree or opening a duplicate PR.
  if git show-ref --verify --quiet "refs/heads/$branch" || git ls-remote --exit-code --heads origin "$branch" >/dev/null 2>&1; then
    die "branch $branch already exists (a prior cut?): clean it and re-run: git branch -D $branch 2>/dev/null; git push origin :$branch 2>/dev/null; and close/reopen its PR if any"
  fi
  if [ "$rehearse" = 1 ]; then
    branch="rehearse/$tag"
    git branch -D "$branch" -q 2>/dev/null || true
  fi
  log "prepare on $branch"
  git checkout -b "$branch" -q "origin/$base" || die "could not create $branch off origin/$base"
  bump_chart "$cv"
  # Fold the pending per-PR fragments into [Unreleased] BEFORE dating it (#1200).
  # Contributors write .changes/unreleased/<slug>.yaml instead of editing
  # CHANGELOG.md, so two PRs never touch the same bytes; the cut is where those
  # files become the changelog. On an rc they land in [Unreleased] and stay
  # there; on a GA the dating below carries them into the version section.
  bash "$ROOT/scripts/changelog-fold.sh" "$cv" || die "folding changelog fragments failed"
  is_rc "$version" || date_the_changelog "$cv"
  # A GA's row of the "what each release ships" table (#2836), from the pins
  # of this commit; the notes of a GA without it fail.
  if ! is_rc "$version"; then
    bash "$ROOT/scripts/release-notes.sh" --add-ships-row "$tag" || die "writing the release's row of website/data/releases.yaml failed"
  fi
  helm-docs --chart-search-root="$ROOT/helm" >/dev/null 2>&1 || die "helm-docs failed"
  run_gates "$tag" "$base" || die "mechanical gates failed: fix before cutting"

  # -A on .changes because the fold deletes the fragments it consumed, and a
  # plain `git add <dir>` stages additions but not removals: the prepare PR
  # would merge the entries into the CHANGELOG and leave every fragment behind,
  # to be folded in a second time at the next cut.
  git add helm/dexaflow/Chart.yaml helm/dexaflow/README.md CHANGELOG.md
  is_rc "$version" || git add website/data/releases.yaml
  git add -A .changes 2>/dev/null || true
  # A refused commit is not an empty one: the pre-commit hook runs on this
  # commit, and its failure used to surface as "nothing to commit", which hid
  # a failing test behind a message about the staging area.
  if git diff --cached --quiet; then
    die "nothing to commit (already prepared?)"
  fi
  commit_prepare "$tag" || die "the prepare commit was refused, most likely by the pre-commit hook (its output is above); run scripts/pre-commit in $ROOT to see it again"
  if [ "$rehearse" = 1 ]; then
    git checkout -q --detach "origin/$base" && git branch -D "$branch" -q
    log "REHEARSAL PASS: $tag preflight, prepare commit and every gate pass on origin/$base ($(git rev-parse --short=8 "origin/$base")); nothing was pushed"
    exit 0
  fi
  git push -u origin "$branch" -q || die "pushing $branch failed"

  local title body
  if is_rc "$version"; then title="release: prepare $tag"; body="Chart version/appVersion -> $cv (ADR 0028 lockstep). rc keeps [Unreleased]."; \
  else title="release: promote $tag GA"; body="CHANGELOG [Unreleased] -> [$cv] - $(date -u +%F); Chart version/appVersion -> $cv (ADR 0028 lockstep)."; fi
  create_prepare_pr "$branch" "$title" "$body" "$base" >/dev/null
  local pr; pr="$(gh pr view "$branch" --json number -q .number)"
  log "prepare PR #$pr: waiting for CI"
  [ "$(wait_sha_green "$(git rev-parse "$branch")")" = GREEN ] || die "PR #$pr CI red (non-flake): inspect and retry"

  if [ "$base" = main ]; then
    # main merges only through pull requests (protect-main), so the prepare PR
    # gets auto-merge and the cut waits for the commit it lands. With patches
    # cut from main (ADR 0102) this is the path of most cuts, not only X.Y.0.
    # The merge queue is off since 2026-12-12; this path works with it on too.
    #
    # No --delete-branch: gh refuses it while the merge queue is on ("Cannot
    # use -d or --delete-branch when merge queue enabled"), which stopped the
    # v0.5.9-rc.1 cut here. The branch is deleted after the merge instead.
    gh pr merge "$pr" --repo "$REPO" --squash --auto >/dev/null || die "could not enqueue PR #$pr"
    log "PR #$pr set to auto-merge; waiting for it to merge"
    sha="$(wait_pr_merged "$pr")" || die "PR #$pr did not merge (dequeued, closed or timed out): inspect it, then re-run with --resume once it merged"
    git push origin --delete "$branch" -q 2>/dev/null || warn "PR #$pr merged but $branch could not be deleted on origin; delete it by hand"
  else
    gh pr merge "$pr" --repo "$REPO" --squash --delete-branch --subject "$title" --body "$body" >/dev/null || die "merge failed"
    sleep 8; git fetch origin "$base" -q
    sha="$(git rev-parse "origin/$base")"
  fi
  log "PR #$pr merged"
  git fetch origin "$base" -q
  [ "$(git show "$sha:helm/dexaflow/Chart.yaml" | awk '/^version:/{print $2;exit}')" = "$cv" ] || die "guard: Chart at $sha is not $cv"
  fi

  log "$base CI on merge commit ${sha:0:8}"
  if [ "$(wait_sha_green "$sha")" != GREEN ]; then
    [ -n "$allow_red" ] || die "$base red on the merge commit: NOT tagging. If only a check that $base does not require is red and it does not matter for this release, re-run with --resume --allow-red=\"<reason>\""
    warn "$base is red on the merge commit; --allow-red: $allow_red"
  fi
  # Every required check passed on the merge commit, whatever --allow-red says.
  ci_gate "$sha" "$base" "${CUT_TIP_WAIT_DEADLINE:-1800}" "merge commit"

  # ADR 0108: right before a GA tag, the promoted rc's data image is scanned
  # again with a fresh database. The advisories keep landing while a prepare
  # waits in the queue, and a resume skipped the preflight scan. A CRITICAL
  # here still spends nothing, since no tag exists, but the fix cannot ride
  # this prepare commit.
  if ! is_rc "$version"; then
    log "data image of the promoted rc, scanned again before tagging $tag (ADR 0108)"
    "$ROOT/scripts/release-data-image-scan.sh" "$tag" "$sha" \
      || die "the data image $tag would ship has a fixable CRITICAL or could not be scanned (above): NOT tagging, so $tag is not spent. The prepare commit cannot carry the fix: revert it on $base, land the fix or the .trivyignore.yaml entry, and cut again"
  fi

  check_queue "$force_queue" || die "the Actions queue is busy: the release jobs would wait behind it while nothing is promoted. Hold PR pushes until it drains (RELEASING.md, release freeze), then re-run with --resume, or pass --force-queue"
  confirm_tag "$tag"
  git tag -a "$tag" "$sha" -m "$(tag_message "$tag" "$allow_red" "${REBUILD_IMAGES:-0}")" || die "creating tag $tag failed"
  git push origin "$tag" || die "pushing tag $tag failed: the tag is local only; 'git push origin $tag' when ready"
  log "tagged $tag @ ${sha:0:8}"
  # Provenance goes down the instant the push returns, never behind a fallible
  # step. The docs promotion used to run here and can spend half an hour on a
  # PR, so a failure there cost the .release-<tag>.log line for an irreversible
  # act AND starved the release watch below: including #862's un-draft, which
  # is what lets a retracted draft release recover on a rerun.
  { echo "tag=$tag sha=$sha date=$(date -u +%FT%TZ) kind=$(is_rc "$version" && echo rc || echo ga)"
    [ -z "$allow_red" ] || echo "red_ci_override=$allow_red"; } >>"$logf"

  # A patch GA folded its fragments on release-X.Y; bring that back to main
  # now, while the tag is fresh. It opens a pull request and does not wait on
  # it, so it costs the watch below a few seconds, and it never fails the cut.
  wants_changelog_sync "$version" && sync_changelog_pr "$cv"

  log "release workflows"
  sleep 15
  local reruns=0 j verdict failed rid isflake published=0 rstart=$SECONDS
  local rdeadline="${CUT_WAIT_DEADLINE:-5400}"
  # The deadline counts from the first job that got a runner, not from the tag
  # push: on v0.5.3 the jobs queued for about 50 minutes behind PR CI and the
  # watch could expire before the run started, skipping the docs root (#1685).
  # Queue time has its own, longer cap so a stuck queue still ends the watch.
  local qstart=$SECONDS started=no qdeadline="${CUT_QUEUE_DEADLINE:-14400}"
  while :; do
    if [ "$started" = no ] && [ $((SECONDS - qstart)) -gt "$qdeadline" ]; then
      warn "the $tag release jobs never got a runner in ${qdeadline}s; inspect: gh run list --branch $tag"
      break
    fi
    if [ "$started" = yes ] && [ $((SECONDS - rstart)) -gt "$rdeadline" ]; then
      warn "timed out after ${rdeadline}s of running $tag release workflows; inspect: gh run list --branch $tag"
      break
    fi
    # --branch filters server-side, same window problem as wait_sha_green.
    j=$(gh run list --branch "$tag" --limit 100 --json databaseId,status,conclusion,workflowName,createdAt 2>/dev/null \
          | jq '[.[]]' 2>/dev/null)
    j="$(release_runs "$j")"
    if [ "$started" = no ] && [ "$(runs_started "$j")" = yes ]; then
      started=yes; rstart=$SECONDS
      log "$tag release jobs started after $((SECONDS - qstart))s in the queue"
      echo "queue_wait_s=$((SECONDS - qstart))" >>"$logf"
    fi
    # Same classification as wait_sha_green, see run_verdict and release_verdict.
    verdict="$(release_verdict "$j")"
    case "$verdict" in
      NONE)     sleep 20; continue ;;
      PENDING)  sleep 45; continue ;;
      GREEN)    log "$tag PUBLISHED"; published=1; break ;;
      BLOCKED*) warn "a $tag release run did not finish (${verdict#BLOCKED }): the tag is already pushed, so inspect before announcing: gh run list --branch $tag"
                break ;;
      FAILED)   ;; # falls through to the flake path below
      *)        warn "run_verdict returned an unhandled verdict '$verdict': stopping the watch"
                break ;;
    esac
    failed=$(echo "$j" | jq -r '.[] | select(.conclusion=="failure") | .databaseId')
    # Un-draft BEFORE deciding whether this was a flake, not inside the flake
    # branch (#862 put it there; #979 is why that is not enough).
    #
    # Once the gate retracts, most smokes fail on install.sh's asset download
    # instead of on whatever failed first, and `curl -fsSL` prints nothing on a
    # 404, so install.sh only says "downloading <archive> failed", which matches
    # nothing in FLAKE_RE. isflake flips to 0, the watch stops at "non-flake",
    # and the un-draft below it never runs. The deadlock defends itself: the
    # symptom it creates is exactly what stops the recovery. Re-publishing first
    # costs nothing when the release is already published, and it means the next
    # verdict is computed against a release the smokes can actually download.
    # --latest=false: GitHub marks a release Latest by default when it leaves
    # draft, and only release.yaml's promote job may move Latest (ADR 0071).
    gh release edit "$tag" --repo "$REPO" --draft=false --latest=false >/dev/null 2>&1 || true
    isflake=1
    for rid in $failed; do
      # An unreadable log is NOT evidence of a non-flake. A job that dies in
      # `Initialize containers`: the service-container pull, this repo's most
      # frequent flake (#1007): has no step log, so `--log-failed` returns EMPTY
      # and the grep fails. That read "not a flake" and disabled this whole
      # rerun loop for the single failure it most needed to handle (#978).
      lg=$(gh run view "$rid" --log-failed 2>/dev/null || true)
      if [ -z "$lg" ]; then
        # The `|| true` on the GROUP is load-bearing under `set -o pipefail`:
        # the pipeline takes the status of the first failing command, so a `gh
        # api` that 404s makes the assignment nonzero and errexit kills the cut.
        # Measured: without it, a total API failure aborts the whole script.
        lg=$( { gh api "repos/$REPO/actions/runs/$rid/jobs" --jq '.jobs[]|select(.conclusion=="failure")|.id' 2>/dev/null \
                | while read -r jid; do gh api "repos/$REPO/actions/jobs/$jid/logs" 2>/dev/null || true; done; } || true )
      fi
      # Still nothing to read: treat it as UNKNOWN, which for a cut means rerun
      # rather than stop. A rerun is cheap; a stopped cut on a transient is not.
      [ "$(flake_verdict "$lg")" = "real" ] && isflake=0
    done
    if [ "$isflake" = 1 ] && [ "$reruns" -lt 8 ]; then
      reruns=$((reruns+1)); warn "release flake -> rerun #$reruns"
      for rid in $failed; do gh run rerun "$rid" --failed >/dev/null 2>&1; done
      sleep 60; continue
    fi
    # A real failure leaves the release drafted, as the gate's runbook says. The
    # un-draft above is only for the flake path: without this, a release whose
    # gate retracted it (v0.5.10-rc.1, a data image scan finding) stayed public
    # as a prerelease without the image that failed.
    gh release edit "$tag" --repo "$REPO" --draft=true >/dev/null 2>&1 \
      || warn "could not put $tag back to draft; run: gh release edit $tag --repo $REPO --draft=true"
    warn "release workflows red (non-flake): $tag left as a draft; inspect the run + gate, fix, and cut the next tag"; break
  done
  # PUBLISHED means the release run's promote job moved the pointers, not only
  # that every run is green (ADR 0071): read that job's own conclusion.
  if [ "${published:-0}" = 1 ]; then
    local relrun jobs="" pv
    relrun=$(gh run list --branch "$tag" --workflow release.yaml --limit 1 --json databaseId -q '.[0].databaseId' 2>/dev/null || true)
    # An unreadable job list must never read as LEGACY (which keeps PUBLISHED),
    # so a failed lookup hands promote_verdict something it cannot parse.
    [ -n "$relrun" ] && jobs=$(gh api "repos/$REPO/actions/runs/$relrun/jobs?per_page=100" --jq '.jobs' 2>/dev/null || true)
    pv="$(promote_verdict "${jobs:-unreadable}")"
    case "$pv" in
      PROMOTED) log "$tag promoted: chart pushed; Latest and py3.N moved if this is a GA of the newest minor" ;;
      LEGACY)   log "$tag: release.yaml at this tag has no promote job (before ADR 0071); a green run is PUBLISHED" ;;
      *)        published=0
                warn "$tag release run is green but its promote job reports ${pv#NOT }, so the chart and Latest may not have moved; re-run promote (RELEASING.md)" ;;
    esac
  fi
  gh release view "$tag" --repo "$REPO" --json tagName,isDraft,isPrerelease,url \
    -q '"release \(.tagName) draft=\(.isDraft) prerelease=\(.isPrerelease) \(.url)"' 2>/dev/null | tee -a "$logf"

  # The docs root is repointed LAST, and only at a release that actually
  # published: the site root must never advertise a tag whose artifacts are red
  # or still draft. Everything above this line is already recorded, so a failure
  # here costs the docs root and nothing else.
  #
  # `published` tracks the workflow verdict and the promote job's own
  # conclusion (promote_verdict), not `isDraft`. A drafted release is always a
  # red run because release.yaml's retract step ends in `exit 1`, and promote
  # only runs after a green gate, so a run that reached PROMOTED has passed
  # every gate whatever that step does.
  if ! is_rc "$version"; then
    if [ "${published:-0}" = 1 ]; then
      promote_docs_pr "$tag"
    else
      warn "docs root NOT promoted: the $tag release workflows never reached PUBLISHED, and the root must not point at a release with no artifacts. The tag is pushed: once the release is good, promote by hand (RELEASING.md)."
    fi
  fi
  # ADR 0102: the minor's patches are cut from main until main takes a change
  # that may not ship in one. Only then is release-X.Y created, from the
  # minor's newest GA tag, and mapped in .github/patch-branches.txt.
  log "done: log at $logf"
}

main "$@"
