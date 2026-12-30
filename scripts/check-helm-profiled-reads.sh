#!/usr/bin/env bash
# check-helm-profiled-reads.sh: a value handed to dexaflow.profiled must not be
# read with `get`.
#
# dexaflow.profiled renders the value an operator set, else the cluster
# profile's default when the value is unset, and "unset" means nil. The chart
# documents those knobs as `null` in values.yaml. Helm 3 keeps a null key, so
# `get $map "key"` answers nil. Helm 4 drops null keys while it loads the
# values, and sprig's `get` answers "" for a missing key, which profiled takes
# for a value the operator set: under Helm 4 the cluster profile rendered no
# dispatch buffer and no Kubernetes client limits at all, and the server ran
# with synchronous dispatch and client-go's QPS 5 / burst 10.
#
# `index $map "key"` answers nil for a missing key under both, so read with
# index (or a field path). helm unittest runs Helm 3's engine and cannot see
# this class, hence this script.
set -euo pipefail

cd "$(dirname "$0")/.."

hits=$(grep -rnE 'dexaflow\.profiled[^}]*"value"[[:space:]]*\(get[[:space:]]' helm/*/templates || true)
if [ -n "$hits" ]; then
  echo "FAIL: a value for dexaflow.profiled is read with get, which answers \"\" for a key Helm 4 dropped (read it with index):"
  echo "$hits"
  exit 1
fi
echo "OK: every value handed to dexaflow.profiled is read so that a missing key is nil."
