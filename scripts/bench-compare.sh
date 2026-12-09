#!/usr/bin/env bash
# Runs the baseline Go benchmarks on a base checkout and on this one, on the
# same machine, and compares them with benchstat (#1578).
#
# Every performance PR quotes the rows of test/load/BASELINE.md it changes,
# before and after (ADR 0062), but nothing in CI ran a benchmark: a regression
# in the scheduler tick or the projection was caught only when someone thought
# to measure it. The Benchmarks workflow runs this on pull requests that touch
# the measured packages and puts the comparison in the job summary.
#
# Noise control. Each package's test binary is built once per side, then the
# runs alternate between the two sides, one count at a time, with the order
# flipped every round. A runner that slows down halfway (a noisy neighbour,
# thermal throttling) then slows both sides alike instead of only the second.
# The comparison is a report: no threshold fails the job until the noise on
# hosted runners is known (ADR 0062 records the decision).
#
# A package or benchmark the base does not have is reported for the head only:
# benchstat shows it without a delta.
#
# Usage: scripts/bench-compare.sh <base-checkout> [out-dir]
#   BENCH_COUNT    runs per side (default 6)
#   BENCH_PATTERN  -bench regular expression (default: the BASELINE.md set)
#   BENCH_PKGS     packages, space separated (default: the BASELINE.md set)
#   BENCHSTAT      benchstat binary (default: benchstat on PATH)
# Writes base.txt, head.txt and benchstat.txt to out-dir (default ./bench-out)
# and appends a summary to $GITHUB_STEP_SUMMARY when it is set.
set -euo pipefail

usage() { sed -n '/^# Usage:/,/^# and appends/p' "$0" | sed 's/^# \{0,1\}//'; }

[ $# -ge 1 ] || { usage >&2; exit 2; }
case "$1" in -h | --help) usage; exit 0 ;; esac

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BASE="$(cd "$1" && pwd)"
OUT="${2:-$ROOT/bench-out}"
COUNT="${BENCH_COUNT:-6}"
PATTERN="${BENCH_PATTERN:-PlanRunFanOut|StepSteadyState|StepQueueFanOut|ActiveRunProjection|TopoSortFanOut|StaticHandlerBundle|WarmPoolTick}"
read -r -a PKGS <<<"${BENCH_PKGS:-./internal/scheduler ./internal/storage ./internal/api ./internal/ui ./internal/executor}"
BENCHSTAT="${BENCHSTAT:-benchstat}"

mkdir -p "$OUT/bin"
: >"$OUT/base.txt"
: >"$OUT/head.txt"
notes=()

# build <tree> <side> <pkg>: compiles the package's test binary into
# $OUT/bin/<side>-<name>.test. Fails quietly when the tree has no such package
# or it does not build there, so a new package is still measured on the head.
build() {
	local tree="$1" side="$2" pkg="$3" bin
	bin="$OUT/bin/$side-$(basename "$pkg").test"
	[ -d "$tree/$pkg" ] || return 1
	(cd "$tree" && go test -c -o "$bin" "$pkg") >"$OUT/bin/$side-$(basename "$pkg").log" 2>&1 || return 1
	[ -x "$bin" ]
}

# run_one <tree> <side> <pkg>: one count of the benchmarks, from the package
# directory of that tree so test data resolves as under `go test`.
run_one() {
	local tree="$1" side="$2" pkg="$3"
	local bin
	bin="$OUT/bin/$side-$(basename "$pkg").test"
	[ -x "$bin" ] || return 0
	(cd "$tree/$pkg" && "$bin" -test.run '^$' -test.bench "$PATTERN" -test.benchmem -test.count 1) >>"$OUT/$side.txt"
}

echo "==> building test binaries (base: $BASE)"
for pkg in "${PKGS[@]}"; do
	build "$ROOT" head "$pkg" || { cat "$OUT/bin/head-$(basename "$pkg").log" >&2; echo "FAIL: $pkg does not build on the head" >&2; exit 1; }
	build "$BASE" base "$pkg" || notes+=("$pkg has no benchmarks on the base (missing or does not build there); head only")
done

for round in $(seq 1 "$COUNT"); do
	echo "==> round $round of $COUNT"
	for pkg in "${PKGS[@]}"; do
		if [ $((round % 2)) -eq 1 ]; then
			run_one "$BASE" base "$pkg"
			run_one "$ROOT" head "$pkg"
		else
			run_one "$ROOT" head "$pkg"
			run_one "$BASE" base "$pkg"
		fi
	done
done

# label=file names the columns "base" and "head" instead of the file paths.
"$BENCHSTAT" "base=$OUT/base.txt" "head=$OUT/head.txt" >"$OUT/benchstat.txt"
cat "$OUT/benchstat.txt"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
	{
		echo "## Benchmarks: base vs head"
		echo
		echo "$COUNT runs per side on the same runner, alternating. A report only:"
		echo "nothing here fails the check. A \`~\` means no significant change"
		echo "(p > 0.05); compare with \`test/load/BASELINE.md\` before quoting a delta."
		echo
		for n in "${notes[@]+"${notes[@]}"}"; do echo "- $n"; done
		[ ${#notes[@]} -eq 0 ] || echo
		echo '```'
		cat "$OUT/benchstat.txt"
		echo '```'
	} >>"$GITHUB_STEP_SUMMARY"
fi
