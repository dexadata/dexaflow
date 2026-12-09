# Cluster overlays of the soak DAGs

The cluster soak (`test/soak/cluster/soak-cluster.sh`) runs the same seven DAG
ids as the Lite soak, with the same schedules, so the monitor's cadence,
punctuality and slot checks apply unchanged. Four of them run as they are.
Three are replaced by the files in this directory, because on a cluster every
task is its own pod and the Lite versions share state through the local disk:

| DAG | Lite version | Cluster version |
|---|---|---|
| `soak_ingest` | DuckDB writes a Parquet file that `verify` reads back | stdlib `sqlite3` in memory; `verify` recomputes from the same seed and compares checksums through XCom |
| `soak_fanout` | partitions write Parquet files the reducer reads | each partition returns its sum through XCom; the reducer checks the closed form |
| `soak_flaky` | attempt counter in a file | the attempt number the control plane hands the task (`try_number`) |

All three run on the source-mode runtime image with no `dependencies`, which is
what lets the whole battery deploy without building an image. `soak_operators`
and `soak_token` keep their `connectors:` (the data runtime image carries those
providers): `dexaflow deploy` refuses `connectors` in source mode and refuses
the operators without them, so the harness registers those two by the
documented by-hand route (`dexaflow compile --image`, `dexaflow push`, unpause).

The shapes the monitor measures are kept: `soak_fanout` still has 8 siblings
behind `max_active_tasks=4`, `soak_flaky` still retries twice and ends one
branch failed with an `upstream_failed` task.
