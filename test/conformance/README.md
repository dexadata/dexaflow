# Conformance with Apache Airflow

Apache Airflow is the reference for how a DAG behaves. This suite runs one set
of DAGs and scenarios on Apache Airflow and on Dexaflow Local, through the same
`/api/v2/` calls, and checks that Dexaflow does what Airflow does. Where it
does not yet, the difference is a **known gap** of Dexaflow, listed with its
reason in [`known-gaps.toml`](known-gaps.toml). That file is the list of our
gaps, kept true by the suite: a new difference fails it, and so does a gap that
closed while its entry stayed.

It compares behaviour, never speed.

## What is compared

For every scenario the harness records, after the run (and after each action
of the scenario):

- the run and its state;
- every task instance as the API returns it (`state`, `try_number`,
  `max_tries`, `operator`, `rendered_fields` and the rest), its tries, and
  every XCom it stored, with its value;
- what a task sees: `ctx_python` returns the template context keys and the
  values a run fixes (`ds`, `ts`, `run_id`, params, `dag_run.conf`,
  `try_number`, `max_tries`), and `ctx_templates` and `bash_templates` return
  rendered Jinja;
- the answers of the main reads and actions: clear a run, clear a task with
  its downstream, mark a task and a run, notes, `order_by`, connection,
  variable and pool edits with `update_mask`, and a task reading the edited
  connection.

Values that depend on the clock or the host (dates, durations, ids, hosts,
pids) are compared only for whether they are set. A field that Airflow does
not return is not a difference (an Airflow client ignores it), except an extra
XCom or an extra try.

The DAG set (`dags/`, one DAG per file, named after its `dag_id`) covers
branching and short circuit, trigger rules, the run state, retries and
`max_tries`, sensors that time out in poke and reschedule mode,
`AirflowFailException`, `execution_timeout`, BashOperator output, exit codes
and templates, the template context, XCom of several types and pulls,
`LatestOnlyOperator`, task groups, the task state store across a clear, a task instance while it waits for its retry, and the actions above. Each December 2026
compatibility fix has a DAG here: a sensor timeout is not retried
(`rt_sensor_timeout`, `rt_sensor_reschedule_timeout`), `max_tries`
(`rt_retry_then_ok`, `rt_exhausted`), Bash XCom (`bash_xcom`), a run clear
reruns its tasks (`act_clear_run`), a connection edit keeps the password
(`conn_reader`), and actions that answer 2xx have their effect checked by the
snapshot after them.

## Files

| file | what it is |
| --- | --- |
| `dags/` | the DAG set, plain Airflow DAG files |
| `harness.py` | drives the scenarios (`run`) and compares two records (`compare`); standard library only |
| `harness_test.py` | self-test of the normalization, the diff rules and the gap list |
| `reference/airflow-<version>.json` | the reference, recorded on that Apache Airflow release |
| `known-gaps.toml` | known gaps of Dexaflow, each with its reason and issue |
| `reference-noise.toml` | differences between two recordings of the same Airflow that come from Airflow's timing |
| `run-dexaflow.sh` | runs the set on Dexaflow Local and compares with the reference |
| `run-airflow.sh` | records the reference on Apache Airflow |

## Running it

On Dexaflow Local, against the committed reference (about six minutes; one venv
per DAG is built on the first run):

```bash
docker compose -f docker-compose.dev.yaml up -d postgres
PYTHONPATH=parser bash test/conformance/run-dexaflow.sh
```

The observations, the report, the Local log and the task logs land in
`.conformance-out/` (`DEXAFLOW_CONFORMANCE_OUT` moves them).
`DEXAFLOW_CONFORMANCE_ONLY=xc_*` runs only the matching scenarios while
working on one area (the comparison then reports the others as missing).

Recording the reference needs Apache Airflow in a venv, installed with its
constraints file, and a Postgres database it may reset:

```bash
python3.12 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow[postgres]==3.3.2" \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt
createdb -O airflow airflow   # role airflow, password airflow
bash test/conformance/run-airflow.sh   # writes reference/airflow-3.3.2.json
```

## When it runs

`.github/workflows/airflow-conformance.yaml` runs the Dexaflow side every night
and on every `v*-rc.*` tag, and its run on the tag is the evidence for the
conformance line of review 4 in `AGENTS.md`. On rc tags, and by hand with
`record`, a second job records the reference again on a live Apache Airflow
and compares it with the committed one under `reference-noise.toml`, so a
reference that went stale fails there.

## Changing it

- **A difference that is a real gap:** add an entry to `known-gaps.toml` with
  the narrowest `paths` that cover it, a reason that says what Dexaflow does
  and what Airflow does, and the issue that tracks it. Describe it as our gap.
- **Closing a gap:** delete its entry in the pull request that closes it; the
  suite fails while the entry stays.
- **A new DAG or scenario, or a new Airflow release:** record the reference
  again with `run-airflow.sh` and commit it with the change. A recording
  differs from the previous one only by what you changed; check with
  `harness.py compare old.json new.json --gaps test/conformance/reference-noise.toml`.
- **A difference in Airflow itself** (a behaviour the harness shows that looks
  like a bug there): report it to the Apache Airflow project, and note it in
  `reference-noise.toml` if it makes the reference vary.
