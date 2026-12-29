#!/usr/bin/env bash
# Shared start of the lite-*.sh scripts, which run a Lite control plane on the
# runner against a local Postgres. Source it from a lite-*.sh script:
#
#   # shellcheck source=test/e2e/lib-lite.sh
#   . "$(dirname "${BASH_SOURCE[0]}")/lib-lite.sh"
#
# It brings the helpers of lib.sh, pass and fail, e2e_knob, lite_db_url and
# lite_build. A script that needs a different pass or fail defines its own
# after sourcing this file.

# shellcheck source=test/e2e/lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# e2e_knob <NAME> [default] prints the test setting DEXAFLOW_E2E_<NAME>, else
# the name from before the rename, LEOFLOW_E2E_<NAME>, else the default. The
# workflows and local runs may set either name.
e2e_knob() {
  local new="DEXAFLOW_E2E_$1" old="LEOFLOW_E2E_$1"
  if [ -n "${!new:-}" ]; then
    printf '%s\n' "${!new}"
  elif [ -n "${!old:-}" ]; then
    printf '%s\n' "${!old}"
  else
    printf '%s\n' "${2:-}"
  fi
}

# lite_db_url prints the database the Lite scripts reset and run on: the
# DB_URL knob, else the Postgres service of the CI jobs (and of
# docker-compose.dev.yaml).
lite_db_url() {
  e2e_knob DB_URL "postgres://leoflow:leoflow@localhost:5432/leoflow_dev?sslmode=disable"
}

# lite_build <dir> [binary...] builds the named binaries from cmd/ into <dir>,
# by default dexaflow, dexaflow-server and dexaflow-agent, the three a Lite
# run needs. `dexaflow lite` finds the other two beside itself.
lite_build() {
  local dir="$1" bin
  shift
  [ "$#" -gt 0 ] || set -- dexaflow dexaflow-server dexaflow-agent
  for bin in "$@"; do
    go build -o "$dir/$bin" "./cmd/$bin" || return 1
  done
}

# pass <message> prints a passed check.
pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }

# fail <message> [log] prints a failed check (backslash escapes such as \n in
# the message are expanded), the last LITE_FAIL_TAIL lines of the log when one
# is given (60 by default), runs the script's cleanup when it defines one, and
# exits 1. The explicit cleanup matters inside $(...), where the EXIT trap of
# the script does not run.
fail() {
  printf '  \033[31mFAIL\033[0m %b\n' "$1"
  if [ -n "${2:-}" ]; then tail -n "${LITE_FAIL_TAIL:-60}" "$2"; fi
  if declare -F cleanup >/dev/null; then cleanup; fi
  exit 1
}
