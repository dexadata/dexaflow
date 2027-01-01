# Changelog

All notable changes to Dexaflow (called Leoflow before the rename) are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project aims to
adhere to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The 0.4 series and older are in docs/changelog/, one file per series: [0.4](docs/changelog/0.4.md), [0.3](docs/changelog/0.3.md), [0.2](docs/changelog/0.2.md), [0.1](docs/changelog/0.1.md).

## [Unreleased]

## [0.6.5] - 2026-12-30

### Changed

- **The Lite edition is called Local** (#2870). The command is `dexaflow local`, the UI pill reads LOCAL and the docs say Dexaflow Local. Every Lite name keeps working: `dexaflow lite` and `dexaflow dev` run the same command, the `lite_executor` and `lite_port` config keys are read (the new `local_executor` and `local_port` win when both are set), `ui.edition: lite` means `local`, and `DEXAFLOW_LITE_VENVS_ROOT` is still read. Nothing changes on disk, so an existing install needs nothing.
- **Files that still said Leoflow are written under the Dexaflow name** (#2980): `dexaflow local backup` writes `dexaflow-backup-<time>.tar.gz` with `dexaflow_version` in its manifest (restore reads `leoflow_version` archives too), the zero-config dbt warehouse is `dexaflow_local.duckdb` (a project that has `leoflow_local.duckdb` keeps it), the Local banner offers `dexaflow.local` (or `leoflow.local` when only that resolves), and the authoring schema is published as `docs/api/dexaflow-yaml-schema.json` (the old file stays as a copy) with a `$id` under `dexaflow.dexadata.ai`. The names kept on purpose (the `leoflow.agent.v1` protobuf package, the `leoflow.io/` pod label prefix, the Local datastore's Docker project) are now listed in the configuration reference.

### Fixed

- **The cluster profile renders every default under Helm 4.** Installed or upgraded with Helm 4, the chart's `cluster` profile rendered no dispatch buffer (`config.scheduler.dispatch.bufferSize` 512, `workers` 16) and no Kubernetes client limits (`executor.kubeClient.qps` 50, `burst` 100, maintenance 100 / 200), so the server ran with synchronous dispatch and client-go's QPS 5 / burst 10 and logged that `scheduler.dispatch.buffer_size is 0`. Helm 4 drops the `null` keys of `values.yaml`, and the chart read those two groups in a way that took a missing key for a value set. Helm 3 rendered them, and the other profile defaults rendered under both. Upgrade the release with this chart to get them; a value set by hand is unchanged.

- A run created by a `TriggerDagRunOperator` now reports `triggered_by: operator`, as Airflow does, instead of `rest_api`. Other manual runs still read `rest_api`. (#2868)
- Every task now has Airflow's `AIRFLOW_CTX_DAG_ID`, `AIRFLOW_CTX_TASK_ID`, `AIRFLOW_CTX_DAG_RUN_ID`, `AIRFLOW_CTX_LOGICAL_DATE`, `AIRFLOW_CTX_TRY_NUMBER` and `AIRFLOW_CTX_DAG_OWNER` environment variables, plain bash tasks included, so code that reads the run's identity from the environment works as on Airflow. A DAG image built before this release keeps its older agent and gets them once rebuilt. (#2905)
- **Warm workers resolve external secrets** (#3001): with `secrets.backend` set (ADR 0060) and warm pools on, a task placed on a warm worker resolved its Connections and Variables from the Dexaflow vault only, because the warm pod got no `LEOFLOW_SECRETS_BACKEND` pair and the warm agent no resolver; a required name only the backend holds failed there and nowhere else. The warm pod now carries the backend and every attempt resolves external backend, vault, env, as on a dedicated pod. A malformed backend config stops the warm worker at start (fail closed), as it fails a task pod.
- The bulk actions of the Dag Runs and Task Instances lists work instead of answering 501 (#2909): "Clear Dag Runs" with its preview, and "Mark as" and "Delete" on selected runs or task instances, also across DAGs. Each run or task instance goes through its own route, so it is checked and audited as the single action is. Delete Task Instance works on a finished run (409 while the run or the task instance is still active), and a later clear of the run brings the task back. Reparse Dag answers 409 with how a Dag changes in Dexaflow, which the UI's toast now says, instead of 501.
- **`dexaflow local restore` puts the projects of an archive with no workspace where Dexaflow Local reads them** (#2980): the fallback was `~/leoflow-projects`, which nothing reads; it is now the workspace `dexaflow local` uses (`~/dexaflow`, or `~/leoflow` when only that exists).
- **An absolute sqlite or duckdb path in a connection's schema reads back whole in the task**: the `AIRFLOW_CONN_<ID>` URI was `sqlite:///var/lib/app/db.sqlite`, which Airflow's `Connection.from_uri` reads as the relative `var/lib/app/db.sqlite`, so a hook that read `conn.schema` opened a file under the task's working directory. It is now `sqlite:////var/lib/app/db.sqlite`, the form `from_uri` and SQLAlchemy read as the absolute path; `urlparse(uri).path` returns `//var/lib/app/db.sqlite`, which `sqlite3.connect` opens as the same file. A schema without a leading slash is delivered as before.
- **UI details that differed from Airflow** (#2915): the XComs page lists the XCom entries of every DAG (`~` for the DAG, run or task, with Airflow's filters) instead of an empty list; the trigger form lists params in the order the DAG declares them (new `param_order` in `dag.json`, so a DAG with two or more params registers a new version on its first deploy from this CLI); the Mark as dialog previews the task instances in their current state; Generate Token hands out a new token instead of the session's own, and with authentication off says that no token is needed (409); the Clear Dag history dialog names the run history and its button; the Backfill option's tooltip says Dexaflow runs no backfills; the Code view labels the bundle version.
- **Local tasks get what a task pod gets from its image and spec**: the directory holding `dag.py` is first on `PYTHONPATH`, so a process a task starts (`python scripts/x.py` in a `BashOperator`) imports the project's modules as it does in a pod, where it failed with `ModuleNotFoundError`; a DAG with `staging.enabled` gets a per-run directory in `DEXAFLOW_STAGING_DIR`, shared by the run's tasks and freed on the staging volume's lifecycle, where the variable was unset; a declared `termination_grace_period_seconds` sets the stop grace `on_kill` gets, as on a pod; and an external `secrets.backend` read from the server's config file reaches the task, where only one set in the environment did.
- **The Audit Log tabs of a run and a task instance list only their entries** (#2911): `GET /api/v2/eventLogs` reads Airflow's filters (`run_id`, `task_id`, `try_number`, `map_index`, `owner`, `event`, `included_events`, `excluded_events`, `before`, `after` and the pattern and prefix searches), where it read only `dag_id`, so a run's tab listed every entry of its DAG. Dexaflow keeps its event names; an Airflow event name in a filter (`trigger_dag_run`, `patch_dag`, ...) also matches the Dexaflow events of the same action, listed on the audit log page.
- **BashOperator pushes its last line and honors its own arguments** (#2996): a `BashOperator` or `@task.bash` task now pushes the last line of its output (stderr now goes to stdout, one stream as on Airflow; trailing whitespace removed) as its `return_value` XCom, as on Airflow, so `bash_task.output` and `ti.xcom_pull` downstream get it. Exit code 99 (`skip_on_exit_code`, an int, a container or `None`) leaves the task skipped instead of failing it. `env` replaces the environment (keeping the `AIRFLOW_CTX_*` variables) unless `append_env=True` (`env={**os.environ, ...}` is refused, since dag.json would store the compiling machine's environment), `cwd` sets where the command runs, both may be templates, and `output_processor` transforms the line. `output_encoding` other than UTF-8 is refused at compile, and `do_xcom_push=False`, which every task kind accepted and dropped, now keeps the return value out of the XCom store. A DAG compiled before this change keeps the old behavior until it is compiled again.
- **The Rendered Templates tab shows the operator's fields under Airflow's names** (#2894): a task instance's `rendered_fields` carries `bash_command`, `env` and `cwd` for a bash task, `templates_dict`, `op_args` and `op_kwargs` for a python task and the captured arguments of a provider operator, read from the DAG version of the run, where it listed Dexaflow spec keys (`entrypoint`, `depends_on`, `retries`) of the newest version. `GET /api/v2/dags/{dag_id}/tasks` lists the same names as `template_fields`. The values are the compiled ones, not rendered.
- **The chart's cluster profile caps list pages at 1000 rows and JSON request bodies at 32 MiB.** Before, one list request could ask for a whole table and hold it in the API's memory. A larger `limit` is served as 1000 rows, paged by `total_entries` and the links as on Airflow; set `config.maxPageLimit` or `config.maxRequestBodyBytes` to change either, `0` for no cap. The `legacy` profile renders neither. The chart also gains `retention.dagRunsDays`, `retention.auditLogDays` and `retention.dryRun`, which render nothing unless set.

  **Boot names the defaults a Kubernetes server runs without the chart's cluster profile.** A release installed before 0.5.10 keeps the `legacy` profile on every upgrade, so it ran without lease fencing, with synchronous dispatch, with no pending timeout for task pods and, in a multi-tenant install, without the alert egress guard, and nothing said so. The server now logs one warning per value, naming the key and `profile: cluster`. An upgraded install that keeps permissive secret scoping, where a DAG that declares nothing receives every secret of its tenant, is now a warning too instead of an info line. The warnings change no behavior.
- **A late buffered dispatch failure no longer fails a task an operator cleared meanwhile.** The worker reports a failed pod create after the tick moved on; a clear in that window started a new attempt, and the report failed it as `dispatch_failed`. The report now carries the attempt epoch its dispatch claimed, and storage applies it only to that attempt.

  **With `database.agentMaxConns` set, the agent handlers' XCom pushes and reads run on the agent pool.** Before, they shared the main pool with the API and the UI, so API traffic could block a task's XCom. Size the agent pool for them: `8` serves a few hundred running tasks that push XCom.

  **Boot warns when `database.statement_timeout_ms` is set while the scheduler shares the main pool** (no lease fencing, no `database.schedulerMaxConns`), since its tick and reaper queries are then canceled at the API's bound.
- Metrics and tracing fixes. The task, cold start, Pending, pod creation and dispatch duration histograms have buckets that reach their range instead of stopping at 10 s (#3053). Every role serves the Go runtime and process metrics (#3050). The API request span is a server span with the stable HTTP attribute names and a 5xx marks it failed (#3054). Tracing on with no endpoint now warns at boot that spans go to `localhost:4317` (#3051). The chart's `observability.logFormat: console` gives readable logs instead of JSON (#3055), and the chart gains `observability.otel.sampleRatio`, `observability.otel.skipProbeSpans` and `metrics.dropLegacyNames` (#3056). The metrics reference maps Airflow's metrics to Dexaflow's (#3059), and a new Tracing page says what is traced (#3067).
- **TaskFlow tasks and EmptyOperator show their Airflow operator name** (#2912). A task compiled from `@task`, `@task.branch`, `@task.short_circuit`, `@task.bash` or `@task.sensor` showed `PythonOperator` in the graph, the task list and `/tasks`, and an `EmptyOperator` showed `BashOperator`, the no-op it runs as. The compiler now records `operator_name` in `dag.json`, and the server shows that name with the `class_ref` Airflow serves for it. Display only; the task runs as before. Deploy DAGs compiled with this CLI once every replica runs this release, since older registrations refuse the new field.
- **A parser error names the dag.py line** (#3084). When `dag.py` raised an exception while it was imported, such as a `ValueError` from the DAG's own code, `dexaflow compile` and `dexaflow deploy` led with only `ValueError: <message>`. The summary now ends with the DAG file and the line of its deepest frame there, as in `ValueError: bad start_date (dag.py, line 4)`. A compile refusal already named its line and is unchanged.

### Security

- **The data runtime image ships pyarrow 26.0.1.** The `py3.11-data` task image locked pyarrow 26.0.0, affected by CVE-2026-111497 (critical, fixed in 26.0.1). The lock moves to 26.0.1 and nothing else changes. Rebuild DAG images based on the data image to pick it up.

- **An image allowlist prefix no longer admits a sibling repository** (#2827). An `execution_allowlist.images` entry that ends in `*` in the middle of a path component, such as `ghcr.io/acme*`, was a plain string prefix, so it also admitted `ghcr.io/acme-evil/x`. The `*` now stands for the rest of that path component only: `ghcr.io/acme/app` and `ghcr.io/acme-tools:v1` still pass, `ghcr.io/acme-evil/x` is refused. Entries ending in `/*`, `:*` or `@*`, exact references and the lone `*` match as before. Check the boot warnings before upgrading: an image the list now refuses fails at register.

## [0.6.4] - 2026-12-28

### Upgrade

- **A rollback below 0.6.4 needs one start with `DEXAFLOW_SECRET_CIPHERTEXT_FORMAT=v1` first** (#2808): 0.6.4 rewrites stored secrets in the `v2` format, which 0.6.3 cannot read. Setting `v1` and starting every replica once rewrites them back; then roll the binary back. Rollback: binary swap, after that start. See [Upgrading to 0.6.4: secrets are bound to their row](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-064-secrets-are-bound-to-their-row).
- **`dexaflow deploy --plan` now contacts the server** (#2824): it checks that the server answers and the token may deploy, and exits 1 when a DAG would be refused. A CI job that ran `--plan` without the server or a deploy token, for example on pull requests from forks, now fails: give it the same server and token as the deploy, or drop the step. `--skip-build --rebuild` is now an error instead of being accepted, and `--force` keeps reusing an image the registry holds for the content label instead of rebuilding (pass `--rebuild` to build again). `dexaflow rollback` prints a `server:` line first on stdout, like `deploy`; scripts that read its output should use `--output json`.

### Added

- **Source mode carries the files beside `dag.py`** (ADR 0125): with `execution.source_mode.packages` on (Helm `execution.sourceMode.packages`, off by default), a source-mode version may carry a source package, a gzip compressed tar of the DAG source with the `include_paths` entries a build would copy, such as local modules and SQL files, under the same 128 KiB cap. `dexaflow deploy` in source mode sends one when `GET /api/v2/deployDefaults` answers `source_mode_packages: true` and the project lists `include_paths`, instead of refusing them; the version label hashes the same files, symbolic links and credential-looking files are refused, and anything else that needs a build is still refused. The register and the task pod's agent run the same checks (regular files only, clean ASCII paths, no case clashes, caps on file count and decompressed size), the agent checks the digest from its environment, extracts with `os.Root` into `$TMPDIR` and runs the task from there, and package versions always run on dedicated pods. Turn it on only with a runtime image from 0.6.4 or later.
- **Deploy credentials limited to some DAGs** (#2817): `dexaflow auth create-token --scope deploy --dag-ids 'team_a_*,report'` (`dag_ids` in `POST /api/v2/apiTokens`) and `dag_ids` on a CI OIDC rule limit a deploy token or a CI session to the DAGs whose `dag_id` matches one of the patterns. Registering, dry running, switching and deleting any other DAG of the tenant answers `403` with auth reason `dag_outside_credential`; reads are unchanged. Before this, every deploy credential of a tenant could replace any DAG of it, so one team's pipeline could overwrite another team's DAGs. A pattern that matches every DAG is refused, and a token is never wider than the credential that creates it. Migration 075 adds the column; its down migration revokes the tokens that carry a limit, since an older release cannot enforce it.
- **A DAG history clear can keep the schedule's place** (#2872): `dexaflow dags delete <dag_id> --keep-schedule` (`reset_schedule=false` on `DELETE /api/v2/dags/{dag_id}`) clears the runs and lets the scheduler continue after the newest cleared run, instead of starting over: with `catchup=False` the latest slot no longer runs again, with `catchup=True` the history is not backfilled again, and `@once` does not run again. `dag_clear_keeps_schedule: true` makes that the default, and `--reset-schedule` starts over on purpose. The default is unchanged: a clear starts the schedule over, as on Airflow. A deregister always starts over. Migration 076 adds the column; a rollback drops it.
- **Each release says what it ships** (#2836): the release notes open with a "Ships with" block naming the embedded Airflow UI bundle, the Task SDK and the Airflow core it requires, and the Python lines of the runtime images and of the data variant, each linking its Airflow release notes or PyPI page. The compatibility page gains a "What each release ships" table, one row per GA from 0.6.4 on, written from the pins at the cut.
- **Dexa Engine Bash pilot, off by default** (#2943, ADR 0126): with `DEXAFLOW_ENGINE_BASH=1` in the agent's environment and the `dexaflow-engine` binary on its `PATH` (or named by `DEXAFLOW_ENGINE_BINARY`), a `bash` task runs through the engine. The engine renders `{{ ds }}`, `{{ ds_nodash }}`, `{{ ts }}`, `{{ ts_nodash }}`, `{{ ts_nodash_with_tz }}`, `{{ run_id }}` and string or integer `{{ params.key }}` natively, byte for byte like the Python runtime, then replaces itself with `bash -c`, so exit codes, logs, SIGTERM and the stop grace are the task's own. Any other template runs on the Python runtime as today. Without the flag, or without the binary, nothing changes. No image ships the binary yet, so in a cluster the flag only logs a warning and keeps today's path until the engine image is wired into task images. Experimental: it may change without notice.
- **Dexa Engine image** (#2944): every release now also publishes `ghcr.io/dexadata/dexaflow-engine` at `vX.Y.Z` and `X.Y.Z`, the experimental native runtime of ADR 0126, for linux/amd64 and linux/arm64. It is scanned, signed and attested (provenance and SPDX SBOM) like the other release images, by its own workflow, so a failure there never holds back a release. Nothing uses it yet: no chart value or default points at it.
- Metrics and alerts for the Postgres datastore: `dexaflow_xcom_sweep_failures_total`, `dexaflow_xcom_swept_rows_total` and `dexaflow_xcom_table_bytes` for the XCom sweep and the size of the XCom tables, `dexaflow_log_tail_listen_reconnects_total` and `dexaflow_log_tail_notify_queue_usage` for the live tail, with the `DexaflowXComSweepFailing` and `DexaflowLogTailNotifyQueueFilling` alerts and their runbooks. An XCom sweep that fails on one partition now goes on with the others.

### Changed

- A compile refusal now names the `dag.py` line that caused it (`failed to import dag.py, line 13: ...`) and raises a class that says why: `UnsupportedConstructError`, `UnsupportedOperatorError`, `MissingModuleError` or `ProviderNotAvailableError`, each with a fixed `code` string. They derive from `ValueError`, so code that catches `ValueError` keeps working. The one-line summary of `dexaflow compile` shows the class.
- **One vocabulary for executor, runtime and task kind** (#2939): the docs now use three words for three layers. The executor is where a task's pod runs (Kubernetes, or a host subprocess in Lite), the runtime is what executes the task inside the pod (the Python runtime), and the task kind is what the task does (`python`, `bash`, `airflow_operator`, and the kinds the scheduler settles with no pod). The glossary and core concepts define them, the architecture page draws them as separate layers with the path of one task, and `dexaflow setup` and `dexaflow lite --executor` describe themselves in the same terms. No behavior change.
- On the Postgres datastore an XCom value is written once, to the partitioned XCom table, instead of also to the older table that only 0.6.2 and earlier read, halving the XCom bytes in the database, its WAL and its backups. Values earlier releases pushed are still read until they expire. Rolling back straight to 0.6.2 or earlier loses the values 0.6.4 pushed.

### Fixed

- **`deploy --follow` guards** (#2821, #2825): a bare `dexaflow deploy --trigger --follow` at a workspace root, which deploys every DAG, is now refused as `--all --follow` is, before anything is deployed; `deploy --all` keeps the exit code a failed deploy carries instead of turning it into `1`, and Ctrl-C stops it, listing the projects not started instead of failing each on the canceled context (#2830); and off a terminal (a CI job) `deploy --trigger --follow` with no `--timeout` refuses a paused DAG before triggering, naming `--active`, the unpause command and `--timeout`, instead of waiting forever for a run that cannot start. On a terminal the follow still waits for the unpause.
- **Deploy register retries, and one deploy per project folder** (#2820, #2819): the register is sent again on no answer or a `502`/`503`/`504`, three retries over about seven seconds, and when no attempt gets a clean answer the deploy reads the DAG back and reports success if its version is current with the pushed image, so a rolling restart or a lost answer after the commit no longer fails a deploy after its build and push; a retry answered "already registered" for that current version is reported as this deploy's register. A second `dexaflow deploy` from the same project folder while one runs (parallel pipelines from one checkout, or `deploy --watch` next to a manual deploy) is now refused with a message instead of sharing the first one's `dag.json` and generated build files.
- **Register guards** (#2816, #2818): `dexaflow deploy` sends the current version its check read as `expected_current_version`, and the register refuses with `409` (the version current now in the `Dexaflow-Current-Version` header and the detail) when another deploy made a version current in between, so of two deploys of one DAG the slower one no longer replaces the newer one; the CLI says which version won and how to deploy again. A register or dry run whose spec has a field the server does not know (from a newer CLI) now says so in `warnings`, naming the field, instead of dropping it silently. With `server.max_upload_body_bytes` at `0` the register and its dry run read at most 32 MiB, refused with `413` naming the setting.
- **The task network policy also applies to warm workers** (#2886): warm
  worker pods (`execution.warmPoolsEnabled`) carry `leoflow.io/warm-worker`
  rather than the `leoflow.io/run-id` label the task egress NetworkPolicy
  selects on, so the policy did not cover them. The chart now renders
  `<release>-warm-workers` with the same rules for those pods.
- **`dexaflow deploy --plan` runs the read-only preflight, and deploy flag combinations say what they do** (#2824, #2823): `--plan` checks that the server answers and the token may deploy, and with `--skip-build` that the registry holds the image, and exits with an error when a DAG would be refused. `--force` skips the "already deployed" check but keeps reusing an image the registry holds for the content label, instead of building a new digest that the register refuses with `409`. `--rebuild` on content that is already current says it builds nothing. `--skip-build` refuses `--rebuild`, notes that `--builder` and `--no-source-mode` do nothing, and reads the tag's digest once for the dry run and the register. **`dexaflow rollback` checks before it switches** (#2826): it prints the server it changes and where that came from, refuses a version whose pinned image the registry no longer holds (`--skip-image-check` for an image reachable another way), asks on a terminal before it changes a remote server (`--yes` skips the question), and takes `--output json`. The `--server` help of every control plane command now names `DEXAFLOW_TARGET` and `DEXAFLOW_SERVER_URL` in the order they are read.
- **`dexaflow deploy` no longer builds the Dockerfile `dexaflow lite` left in a project** (#2822): the k3d mode of Lite writes a `Dockerfile` `FROM` its local `leoflow-base` image and keeps it for its next build. `deploy`, `build` and `compile --build` now recognize that file (Lite marks it on its first line, and older ones start `FROM leoflow-base:`), build with the generated Dockerfile instead with a note, and leave it out of the content label. Naming it in `build.dockerfile` still builds from it. **Boot warns about deploy settings that refuse or admit more than they read as** (#2827, #2830): an `executor.defaults.execution_allowlist.images` entry that ends in `*` with no `/`, `:` or `@` before it (so `ghcr.io/acme*` also admits `ghcr.io/acme-evil/x`), global or per tenant; a `deploy.defaults.registry` no allowlist entry admits, which refuses every image pushed there at register; and `auth.ci_oidc.issuers` under `auth.trusted_issuer.deploy_audience`, which refuses every CI OIDC deploy. **Deploy loose ends** (part of #2830): `deploy --trigger` names its run `manual__<nanoseconds>`, so two triggers in one second no longer collide, and escapes the DAG id in the URL, as the register does; an error quotes at most 2 KiB of a server's response body and says how much it left out; a register whose label already holds other content answers a `409` that says so, and the CLI no longer adds the label explanation to a `409` about something else, such as a DAG deleted while its version was registered.
- **The deploy journey says what deploy does** (#2828): every deploy prints the DAG's page in the UI (`ui:`, and `ui_url` under `--output json`), with or without `--follow`; `dexaflow deploy --help` explains the deploy, how the target and the server are chosen, and shows examples; the README shows `dexaflow deploy` instead of `compile` and `push` alone, which built no image; and the first cluster DAG guide no longer says `--all` falls back to the git repository.
- A project whose `python_version` is newer than the configured parser falls back to the configured parser again when a module is missing on the declared minor (#1095). The fallback had stopped matching since the missing-module message changed in 0.5.11.
- **Register and deploy loose ends** (#2830): first registers of new DAGs racing at a tenant's `max_dags` no longer take it past the limit. The register answer says whether its content is the current version (`current`, `current_version`), and a deploy whose content is an older, not current version fails and names `dexaflow rollback` instead of exiting 0. A register that changes nothing no longer counts the unit misfit and unpinned image metrics, and a deploy skips the push check of a reused image only when the registry holds it for every platform it builds.
- Clearing a whole DAG run ("Clear Dag Run" with "Clear existing tasks", or `POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear` with `only_failed: false`) now resets every task instance of the run, successes included, as Airflow does. It used to reset none of them: the preview listed every task, the run was re-opened, and it settled again in a tick without running anything. A `TriggerDagRunOperator` with `reset_dag_run=True` had the same gap, since its reset goes through the same clear.
- The Task Instances page (the tab next to Dags and Dag Runs) and the task counts of the home dashboard now list the task instances of every DAG. `GET /api/v2/dags/~/dagRuns/~/taskInstances` answered an empty list, so the page showed nothing and a click on "16 success" on the dashboard opened an empty table. It takes the per-DAG filters plus `dag_id_pattern` and the `run_after` range.
- Every task instance page polled `GET .../taskInstances/{task_id}/{map_index}/dependencies` and got a 404, which the browser console logged on each poll. It now answers an empty `dependencies` list: Dexaflow does not report blocking reasons yet, and the page shows no "Dependencies blocking this task" panel, as Airflow does when nothing blocks the task.
- A DAG's `doc_md` was accepted and dropped, so the DAG page never showed its "Dag Docs" button, and the `owner` in the DAG's `default_args` was ignored, so the DAG list showed `airflow`. The compile now carries both: `doc_md` is served in the DAG details, and the `default_args` owner is the DAG's owner when `dexaflow.yaml` names none. A DAG that sets `doc_md` is refused by a server older than 0.6.4.
- The Import Variables dialog failed silently, and selecting several variables or connections to delete answered an error toast: both send `PATCH /api/v2/variables` or `PATCH /api/v2/connections`, which answered `501`. These bulk calls now create, update and delete as on Airflow, with `action_on_existence` and `action_on_non_existence`, through the same path as the single-entity routes, so masked secrets and the audit log behave the same.
- **A sensor that times out, or a task that raises `AirflowFailException`, fails at once** (#2926): both were retried like any other failure, so a sensor with `timeout=3600` and eight retries kept its run going for about a day before it alerted. As in Airflow, `AirflowFailException` and `AirflowSensorTimeout` (in `poke` and `reschedule` mode) now fail the task on that attempt, whatever its `retries`, run its `on_failure_callback` and fail the run. A clear gives the retries back, and every other error, `execution_timeout` included, still spends them. Needs the agent and runtime of this release in the DAG's image.
- With the live log tail on Redis, closing the last log view of a task could leave the task marked as followed for up to 30 seconds, so its agent kept publishing lines nobody read. A renewal of the mark decided just before the view closed no longer lands after its removal.
- On the Postgres datastore, clearing a task while it pushed an XCom key it had pushed before could leave the clear and the push both waiting on each other until the request was cancelled. A push now waits on the clear instead, and the clear finishes.
- On the Postgres datastore, a failing or slow check for live log followers no longer makes every log stream publish each line as a database notification, which loaded the database when it was already under strain, and no longer holds the task's log stream while it waits for a connection. The check now gives up after 250 ms and keeps its last answer.
- The connection count named when Postgres refuses a connection for lack of slots, and the one the chart's install notes print on the Postgres datastore, now include the live tail's listening connection. Datastore profiles gains a sizing section for the Postgres profile: XCom on the main pool, API request limits shared per replica, and sign-in counters written on the primary.

### Security

- **Encrypted secrets are bound to their row** (#2808): connection secrets and encrypted Variable values are written in a `v2` format that carries their table, column, tenant and row as AES-GCM additional data. A ciphertext copied in the database to another connection, column or tenant no longer decrypts there, so a writer with database access but no key cannot move a credential to where another tenant's tasks read it. Values written before keep working and are rewritten as `v2` by the startup sweep.

## [0.6.3] - 2026-12-24

### Highlights

- **A new Cluster install runs on Postgres alone.** Redis is now optional: XCom, the live log tail and the sign-in rate limits run on Postgres, and an upgrade that keeps its `redis.*` values keeps Redis until you move with `datastore: postgres`.
- **Per-tenant and per-token API request limits**, and admins can change a local user's roles, password and active state.
- **More Airflow operators run as written:** `TriggerDagRunOperator`, `ExternalTaskMarker`, the date and weekday branch operators, your own `BaseBranchOperator` subclass and `BranchSQLOperator`, and a stopped task runs its operator's `on_kill`.
- **OpenLineage events** for runs and tasks, with the datasets of dbt tasks.
- **The server can be served under a path prefix**, and the UI shows the calendar, the DAG dependencies view, the tenant-wide Dag Runs page and Pools in the cluster edition.

### Upgrade

- **Every DAG gets a new version label once** (ADR 0122): the default `--dag-version` becomes `c-<content hash>`, so the first deploy after upgrading the CLI pushes one code layer and registers one new version per DAG, and `dexaflow status` and `dexaflow sync` show every DAG as drift until then. Nothing changes for a DAG deployed with an explicit `--dag-version`. See [Upgrading to 0.6.3: the default version label names the content only](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-063-the-default-version-label-names-the-content-only).

### Added

- **Sign-in rate limits shared through Postgres without Redis** (#2734): a Cluster server with no Redis configured counts the sign-in rate limits of every API replica in the `UNLOGGED` table `rate_limit_counters` (migration 070), so the configured limit holds across replicas; Redis installs are unchanged and Lite still counts in process.
- **Live log tail on Postgres without Redis** (#2733): a Cluster server with no Redis configured streams the live tail over Postgres `LISTEN/NOTIFY`, so a follower on any API replica sees the lines an agent stream sends to any other. Each replica holds one listening connection of its own, batches are split under the 8,000 byte `NOTIFY` limit, and the on_demand probe reads the `UNLOGGED` table `log_tail_followers` (migration 070). `logs.tail.publish` defaults to `on_demand` there and `always` is refused, since every `NOTIFY` takes the commit lock. Lite keeps the in-process tail.
- **`datastore: postgres` runs the Cluster edition without Redis** (#2735, ADR 0117): the new `datastore` setting (Helm `datastore`, `DEXAFLOW_DATASTORE`) is `redis`, `postgres`, or unset, which keeps choosing by whether `redis.*` is configured. With `postgres` the chart renders without Redis, XCom, the live tail and the sign-in rate limits live in Postgres and the dashboard cache in each replica's memory. Set it with `redis.*` still configured to move an install off Redis: XCom reads fall back to Redis for the values pushed before, nothing else uses Redis, and Redis no longer counts toward `/readyz`; remove `redis.*` after one XCom TTL (7 days). New page: Datastore profiles.
- **Per-tenant and per-token API request limits** (#2739): `server.rate_limit.per_tenant`, `.per_token` and `.writes` (`rate` per second and `burst`) bound the authenticated `/api/` and `/ui/` requests of one tenant, one credential, and one tenant's writes; off by default. A request over a budget gets `429` with `Retry-After`, counted in `dexaflow_api_requests_limited_total`. A request spends from all its budgets or none, so a credential over its own budget leaves its tenant's budget to the others. With Redis configured every replica spends one shared set of token buckets (one Lua call per request); without it, or while Redis fails, each replica enforces `1/server.rate_limit.replicas` of each budget, with no database write. Sign-in and health routes are not limited.
- **`TriggerDagRunOperator`** (#2343): the scheduler creates the run of `trigger_dag_id` in the same tenant itself, with no pod, with `conf`, `logical_date` (a literal, or the source run's own with `"{{ logical_date }}"`), `trigger_run_id`, `reset_dag_run`, `skip_when_already_exists` and `fail_when_dag_is_paused`, and with `wait_for_completion` waits in `deferred` until the run ends. Without `trigger_run_id` the run id is derived from the source run and task, so a retry or a scheduler failover never starts a second run. The operator was refused at compile before; a subclass still is. Upgrade every replica before deploying a DAG that uses it: an older version does not know the task type.
- **DAG dependencies view** (#2344): the UI's dependencies graph (`/ui/dependencies`) shows the DAGs of the tenant tied by `ExternalTaskSensor` and `TriggerDagRunOperator`, read from the current version of each active DAG, instead of an empty graph.
- **ExternalTaskMarker** (#2344): the marker compiles (it runs `true`), and clearing it, from the task instance clear or the run clear, also clears the task it names and its downstream in the other DAG's runs at the same logical date, recursively up to `recursion_depth`. The dry run lists the other DAGs' task instances too. A subclass stays refused.
- **OpenLineage events** (#760, ADR 0059): with `lineage.enabled`, the scheduler posts a `START` and a `COMPLETE` or `FAIL` RunEvent for each DAG run, and a `COMPLETE` or `FAIL` for each task instance that ran, to `lineage.url` (OpenMetadata, Marquez or any OpenLineage HTTP endpoint). Sent from a queue off the tick, counted in `dexaflow_lineage_events_total`. Off by default; datasets come next.
- **Admins change a local user's roles and password** (#2229): `PATCH /api/v2/users/{user_id}` now also takes `roles`, which replaces the user's roles, and `password`, which sets a new one and ends the user's sessions, next to `is_active`. Each part is audited (`user.roles_set`, `user.password_set`). Roles and passwords of a single sign-on or trusted issuer user come from the identity provider and are refused, and no change may leave a tenant without an active admin. `dexaflow auth update-user` does the same from the command line, naming the user by `--id` or `--email`.
- **`BranchDateTimeOperator` and `BranchDayOfWeekOperator` are supported** (#2349): they compile to a `time_branch` task that the scheduler decides with no pod, following `follow_task_ids_if_true` or `follow_task_ids_if_false` as Airflow does, a task group id included. Time bounds are read in the DAG's timezone, and `use_task_logical_date` decides on the run's logical date. Register a DAG that uses them only once every replica runs 0.6.3. A subclass of either stays refused.
- **The server can be served under a path prefix** (#1145). Set
  `server.base_path` (Helm `config.basePath`), such as `/dexaflow`, to share a
  host by path with other tools. The UI and the API answer under the prefix,
  every redirect, cookie path and page link follows it, and `/healthz` and
  `/readyz` still answer at the root for the probes. The chart refuses an
  ingress path outside the prefix. `server.public_url`,
  `auth.oidc.redirect_url` and the redirect URL registered at the identity
  provider must include it. Empty (default) serves at the root as before.
- **Your own `BaseBranchOperator` subclass and `BranchSQLOperator` are supported, and a branch may return a task group id** (#2349): the runtime calls the subclass's `choose_branch` after rendering its template fields, `BranchSQLOperator` runs as a provider operator whose choice becomes the branch decision, and a group id follows the group's root tasks, as in Airflow. These need the agent and runtime of 0.6.3 in the DAG's image, and every replica on 0.6.3 before such a DAG is registered. A subclass that overrides `execute`, `do_branch` or `skip_all_except` is refused.
- **The UI's behavior switches are settings, and the Admin menu lists Pools in the cluster edition** (#1930): `ui.hide_paused_dags_by_default`, `ui.require_confirmation_dag_change`, `ui.default_wrap`, `ui.dashboard_alert` (home page banners), `ui.rerun_with_latest_version` and `ui.external_log_url` with `ui.external_log_name`, a button in the log view that opens the attempt's logs in another system such as Kibana or Grafana. Helm: `ui.hidePausedDagsByDefault`, `ui.requireConfirmationDagChange`, `ui.defaultWrap`, `ui.dashboardAlerts`, `ui.rerunWithLatestVersion` and `ui.externalLog`. Every default keeps the UI as it was. Pools shows in the menu for a user who may read pools when the server serves real pools.
- **MCP monitoring reads and an authoring guide**: `dexaflow-mcp` gains `list_runs` (a DAG's runs newest first, filtered by state, with duration and the version each ran), `get_dag` (one DAG's schedule, next run, paused flag, import errors, latest run and current version in one call) and `list_dag_versions` (whether a deploy reached the control plane, or a rollback happened). `list_dags` now carries each DAG's schedule, next run, import errors and tags, and filters by `paused`. The `dexaflow://authoring-guide` resource and the `dag_authoring` prompt teach a model to write a `dag.py` and `dexaflow.yaml` that compile, check them with `dexaflow validate` and `dexaflow compile`, and hand the deploy to `dexaflow deploy` or CI: the server still never writes, compiles or deploys a DAG (ADR 0050 D5 and D6).
- **Warm pods carry the executor policy, which can now force labels and
  annotations, and the chart exposes it** (#1479, ADR 0063 Amendment A).
  `executor.policy` and `execution.warm_pools_enabled` may now be set together:
  every warm pod gets the forced runtime class, service account, node selector,
  tolerations, labels and annotations, so a task that sets no placement of its
  own runs on a warm worker exactly as on a dedicated pod (one that does takes
  a dedicated pod, as before). `force.labels` and `force.annotations` are new,
  merged over the task's with the policy winning, so a NetworkPolicy or an
  admission policy can select every task pod, warm or dedicated, by one label.
  The chart's new `executor.policy` value is written into the mounted server
  config file.
- **OpenLineage events of dbt tasks carry their datasets** (#760, ADR 0059 Amendment C): when `lineage.enabled` is on, a dbt task that succeeds reports the tables and views its run read and wrote, read by the agent from the run's own `run_results.json` and `manifest.json`, so the names carry the database and schema the task wrote to. Namespaces follow the OpenLineage naming conventions for Postgres, Redshift, Trino, MySQL, Snowflake, BigQuery, Databricks and DuckDB, from the task's managed connection. The list is stored as the task's `_lineage` XCom.
- **The task state store: a resumable operator reattaches to its job on a retry instead of submitting it again** (#2854, [ADR 0124](https://dexaflow.dexadata.ai/project/adrs/0124-task-state-store/)): `context["task_state_store"]` is now provided, as on Airflow 3.3. Operators built on the Task SDK's `ResumableJobMixin`, such as `BigQueryInsertJobOperator`, logged "task_state_store not available, crash recovery is disabled" and every retry, after a Spot preemption for example, submitted and paid for the same job again. The values survive a task's retries, are wiped when it is cleared, expire after `retention.task_state_store_days` (30 days by default), and only the running attempt may write them. Migration 074 creates the table; a rollback drops it.

### Changed

- **XCom on Postgres is fit for the Cluster edition** (#2732): the Postgres XCom store (Lite, and a Cluster server without Redis) writes each value to `xcom_values` (migration 070), which carries the tenant with the row security policy of ADR 0104 on the table and each partition, is partitioned by expiry day so the sweep truncates a slot whose values all expired instead of deleting rows, and commits the value together with its index row, so a failed index write leaves no orphan value. Pushes of one key take turns, so a retried push never leaves two copies. Until a later contract step every value is also written to `xcom_store`, which the previous release reads, so a `helm rollback` keeps every value of the runs in flight; reads take the newest copy. A server with `database.row_level_security` keeps booting: the migration turns row security on for the new tables when it is on for `xcom_index`, and `dexaflow-migrate rls` skips a table the database does not have yet.
- **Grid polls share one read** (#2737): the grid's task summaries of one DAG and run set are shared by every open grid for `ui.grid_cache_ttl` (default 1s), in the dashboard cache's store (Redis when configured, process memory otherwise), so fifty tabs on one DAG cost one read per TTL instead of fifty. The auth chain still runs on every poll and the key names the tenant. A browser that just wrote reads past the cache, so it sees its own change at once; other viewers see it about one TTL later. `0` turns it off. Counted in `dexaflow_aggregate_cache_lookups_total` with `kind="grid_summaries"`.
- **The live log tail on Redis uses Streams instead of pub/sub** (#2738): each followed attempt has a stream of about its last 500 lines that expires 2 minutes after its last line, so a follower whose replica loses its Redis connection resumes where it stopped instead of missing the lines in between. Each replica reads all its followers with at most eight blocking reads on a Redis client of its own, so followers no longer take connections from XCom, and `logs.tail.publish: on_demand` checks for followers with one `ZCOUNT` that a Redis Cluster answers from one node. During a rolling upgrade from 0.6.2 or older, a follower on a replica of the other version may see no live lines until the rollout ends; the full log stays in the log sink.
- **`pkg/client`: `PatchUserRequest.IsActive` is now a `*bool`**, and the type gained `Roles` and `Password` (#2229): a body may now change any of the three, so each is optional. Go code that built the request with `IsActive: false` sets a pointer instead.
- **Every refused sign-in and request names its reason for the operator**
  (#655). The request log line carries `auth_reason` (for example
  `token_expired`, `token_user_inactive`, `api_token_revoked`,
  `missing_permission`,
  `unknown_user`, `wrong_password`), password and break-glass audit entries
  carry the `reason` and `request_id`, and the OIDC and IAP denial log lines
  carry the `request_id`. The client still hears only the generic answer, now
  with the request id: in the `request_id` field of every error body, and as a
  reference on the sign-in page a refused single sign-on lands on. An inbound
  `X-Request-Id` that is not 1 to 128 letters, digits, `.`, `_`, `:` or `-` is
  replaced. The reasons and what to change for each are on the new page
  Operate > Auth refusals.
- **A single sign-on session renews for 8 hours, not a day** (#2687). The
  identity provider is asked only at sign-in, so a user disabled there kept
  renewing until `auth.jwt.max_lifetime_seconds`. Tokens minted after an OIDC,
  IAP, CLI device or trusted-issuer sign-in now carry an `sso` claim, and such
  a session renews only up to the new `auth.jwt.sso_max_lifetime_seconds`
  (default 28800, Helm `auth.ssoSessionMaxLifetimeSeconds`), or the general
  ceiling when that is shorter. Users signed in with single sign-on sign in
  again after 8 hours, also where `auth.jwt.max_lifetime_seconds` is 0; set
  the new value to 0 to keep the old behavior. Password
  sessions are unchanged, and sessions from before the upgrade keep the general
  ceiling until they lapse.
- **Smaller costs found by the performance audit** (#1620): reopening a log stream in the segmented object layout lists the attempt's segments once instead of fetching every stored segment; the parsed DAG spec cache releases the current version of a DAG not read for an hour, so it no longer keeps one for every DAG ever read; and a control-plane process warns at boot when twice its database pools (`database.max_open_conns` plus `database.scheduler_max_conns` and `database.agent_max_conns`) do not fit the server's connection slots.
- **`pkg/client`: `ClientInterface` and `ClientWithResponsesInterface` gained `GetExternalLogUrl`** (#1930), for the new external log link endpoint. Go code that implements either interface itself (a fake in a test, for example) adds the method.
- **The default version label names the content only, and a revert makes the older version current again** (ADR 0122): without `--dag-version`, the label is `c-` and 16 hex digits of the content hash, with no `git describe` in it, so a commit that leaves a DAG unchanged no longer rebuilds and re-registers it, and a shallow CI clone labels it as a laptop does with the same CLI version. When the content equals an older registered version, the current version is the newest one, and the checkout contains the clean commit of every version above the older one (a `git revert`), `dexaflow deploy` and `dexaflow sync` make that version current again with nothing built, after checking its image is still in the registry; `--plan` shows it as a `current` step and the JSON status is `reverted`. A rollback in effect is not undone. An older checkout, a shallow clone without the commit or its history, a version built with uncommitted changes (the new `build_info.dirty`) or one with no commit recorded is still refused, now with the reason, and the current version is read again right before the switch. Pin dependencies: an unrelated commit no longer rebuilds an image that would pick up a new release of an unpinned one.
- **PostgreSQL 18 is the one tested version** (#2572): CI no longer runs the integration tests on PostgreSQL 16, and the compatibility page lists every major other than 18 as best effort. Nothing in the binary changes; move a Cluster datastore to 18 with your provider's major version upgrade, and a Lite install still on 16 with `dexaflow lite postgres upgrade`. `make dev-up` now starts PostgreSQL 18 on a new volume.
- **A new Cluster install runs without Redis** (#2736, ADR 0117): with `datastore` unset and no `redis.*` set, the Helm chart now renders the Postgres datastore (XCom, the live tail and the sign-in counters in Postgres) instead of refusing to install. An install whose values set `redis.url`, `redis.existingSecret`, `redis.sentinel` or `redis.cluster` keeps Redis on upgrade, with the same rendered env. See the 0.6.3 upgrade notes.
- **A single-tenant install names the multi-tenant settings it ignores** (#2762 follow-up): under `tenancy.mode: single` with one tenant, the chart's install notes and the server's boot log warn when `auth.trusted_issuer.allowed_tenants` lists a tenant other than `default` or `auth.trusted_issuer.host_pattern` is set. Nothing is refused. The Multitenancy page lists every setting that only matters with several tenants, and the chart values say which ones they are.
- **A deploy stops when it cannot read the cluster's deploy defaults.** Any
  answer to `GET /api/v2/deployDefaults` other than a usable object or a 404
  (an error status, a timeout, a body or value no deploy could use) used to
  print a warning and let the deploy go on with the local settings, so a
  single failed read could build for the wrong platform or base image, skip
  source mode or the remote builder, and register that image as current. The
  deploy now stops before compiling and says why: at once for an unusable
  answer (`--plan` included), and right after the preflight for a read that
  got no answer from a server that then answers (`--plan` only warns). A
  server from before the route (404) deploys as before. `dexaflow sync` stops
  too (it could skip a DAG as in sync, or roll one back with `--rollback`, by
  a label computed without the defaults); `status`, `build --push` and
  `doctor` keep warning, since they register nothing.
- **A stopped task now runs its operator's `on_kill`, so the job it started elsewhere is cancelled** (#2854, [ADR 0123](https://dexaflow.dexadata.ai/project/adrs/0123-a-stopped-task-gets-sigterm-and-a-grace/)): the agent killed a stopped task at once, so a BigQuery or Dataproc job, a Databricks or EMR run, a dbt Cloud job or a KubernetesPodOperator pod kept running, and billing, after its pod was deleted or preempted, its `execution_timeout` fired, or it was marked failed or cleared. The agent now sends the task SIGTERM and kills its process group once a grace has passed (10 s by default, the pod's `termination_grace_period_seconds` less 20 s when the DAG declares one, `DEXAFLOW_TASK_STOP_GRACE_SECONDS`), and the runtime calls `on_kill` once, as on Airflow. Marking a running task failed or clearing it now cancels its external job too.
- **`run_id` in the task context is the Airflow run_id** (#2839): `context["run_id"]`, `ti.run_id`, `dag_run.run_id` and `{{ run_id }}` in tasks, task callbacks and DAG callbacks hold the run's `run_id` (`manual__...`, `scheduled__...`), the value the API returns as `dag_run_id`, instead of the internal run id. A DAG that stored values built from `run_id` sees the new form from its first run with the 0.6.3 agent: on upgrade with the subprocess executor (Lite), once the DAG image is built on the 0.6.3 runtime base on Kubernetes. See [Upgrading to 0.6.3: run_id in the task context is the Airflow run_id](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-063-run_id-in-the-task-context-is-the-airflow-run_id).

### Fixed

- **The Scheduler health badge goes red when no replica leads** (#2770): a replica that runs the scheduler but does not lead reported it healthy on its own say, so an install where no replica held leadership showed green while nothing was scheduled. A follower now asks the database whether a live session holds the leadership lock, as the split `api` role already did, and reports the scheduler unhealthy once no leader was seen for 30 seconds, so a normal failover does not flash red. `/api/v2/monitor/health` no longer sends `dag_processor` (Dexaflow has none; the Home page drops that badge, and `dexaflow admin health` no longer lists it), and the Triggerer badge now reads "Triggerer (via Scheduler)", since it shows the scheduler status.
- **A Lite agent no longer retries its reports for a day after the server is
  gone** (#2630). The subprocess executor tells each agent which server started
  it. Once that server has exited and no server has answered for ten minutes,
  the agent stops retrying its report and exits; a server restarted within that
  window still receives the report. The soak harness also stops the agents and
  their tasks on teardown.
- **The calendar tab, the Dag Runs page and the failed tasks of the DAG overview show data** (#1929): they were always empty. The calendar counts a DAG's runs by state per day or hour of their logical date, `GET /api/v2/dags/~/dagRuns` lists the runs of every DAG of the tenant with the usual filters plus `dag_id_pattern` and a `run_after` range, and `GET /api/v2/dags/{dag_id}/dagRuns/~/taskInstances` lists a DAG's task instances across its runs. The Jobs and Providers pages stay hidden; the UI compatibility page says why.
- **A DAG image built without a daemon no longer installs a very old provider in silence** (#2831): the dependency layer resolves with every package of the runtime base pinned, and a dependency whose newer releases need another version of one of them fell back, with no error, to an old release (`connectors: [google]` installed `apache-airflow-providers-google` 6.0.0, a release for Airflow 2 that fails to import). A dependency not pinned to one version that the base holds back now keeps the whole build, where pip moves the package of the base, and the `builder:` line names the dependency and both versions. The runtime base also pins `tenacity` 9.1.4, under the cap of `google-genai`, so the Google connector stays on the faster path.
- **A Lite task sees the files its image would carry beside `dag.py`** (#2837): helper modules, SQL files and templates listed in `include_paths`, and the dbt group projects, or the whole project when the project ships its own Dockerfile. Before, a Lite task, and the callbacks that import the DAG again, got `dag.py` alone and failed with `ModuleNotFoundError` or `FileNotFoundError` on a DAG that ran in the cluster. A file left out of `include_paths` now fails in Lite too, as it does in the cluster. A DAG whose `dag_id` holds a character outside letters, digits, `_` and `-` also gets its own venv in Lite again instead of the first DAG's.
- **DAG-level callbacks run in Lite** (#2838): the database session `dexaflow lite` keeps for the key-migration lock carried no release name, so the callback gate took it for a control plane of an older release and never opened; a DAG's `on_failure_callback` and `on_success_callback` never ran in Lite.
- On the Postgres datastore, a server split into `server.role: api` and `server.role: scheduler` processes outside the Cluster edition now runs the live log tail on Postgres, so following a running task's log from an api process shows its lines. Before, each process kept the tail in its own memory and the follow showed nothing.
- **The graph and the task instance panel name the operator class, as Airflow
  does** (#2847). A node showed the Dexaflow task type (`airflow_operator`,
  `external_wait`) under its name; it now shows the class, such as
  `BigQueryInsertJobOperator` or `ExternalTaskSensor`, and task instances carry
  the same class in `operator` and `operator_name`. Task instances recorded
  before the upgrade show the class where their type implies one; a captured
  provider operator from those runs keeps showing `airflow_operator`.
- **The Gantt view shows a task that failed and then passed its retry as one red try and one green try** (#2851): an earlier try was reported as `up_for_retry`, which the UI draws as still in progress up to the current time, so a yellow bar covered the successful retry while the grid showed success. An archived try that ended in a state that is not terminal now reads as `failed`, as on Airflow, in the Gantt and in the task's tries, also for runs recorded before the upgrade.
- **The graph draws a dependency between task groups through join nodes, as
  Airflow does** (#2848). `stage >> stats` showed an edge from every task of
  `stage` to every task of `stats`; the graph now runs it through
  `stage.downstream_join_id` and `stats.upstream_join_id`, and the same holds
  for a task wired to a group or a group to a task. Each task group in
  `dag.json` records the groups and tasks wired straight to it; a DAG gets the
  join nodes once it is redeployed with a 0.6.3 CLI, and registering one needs
  every replica on 0.6.3.
- **An operator task no longer logs "execute cannot be called outside of the Task Runner!", and an operator built with `allow_nested_operators=False` runs instead of failing** (#2853): the runtime called `execute` without the Task SDK's `ExecutorSafeguard` tracker. It now runs `execute` the way the Task SDK's task runner does.
- **Task logs keep the level and source of the records Airflow and its providers log through structlog** (#2852): they reached the log as plain INFO lines carrying a second timestamp, a warning only named its level in its text, and a message of several lines (such as the SQL a BigQuery operator logs) became one line each. Each is now one entry, as in the Airflow log viewer, with extra fields after the message as `key=value`.
- **A connection whose host is a whole URL reaches the task intact** (#2860): the `AIRFLOW_CONN_<ID>` a task receives is now written byte for byte as Airflow's `Connection.get_uri` writes it. A webhook URL in the host (Google Chat, Slack, Teams), a Databricks `https://` host and an IPv6 host were misread by the Task SDK, and a webhook connection looked up from a callback failed with "conn_id isn't defined". Lite seeding, the dbt profile mapper and the dbt lineage reader now read a connection URI the way Airflow's `from_uri` does, Lite also accepts Airflow's JSON form, and the `alerts:` block takes a webhook connection whose URL is in its host when its password is empty. An alert connection must now hold an `http://` or `https://` URL: a deploy whose `alerts:` rule names an existing connection without one is refused, and so is a write that would leave an active DAG's alert connection without one.
- **Editing a connection in the UI no longer wipes its password** (#2863). The read API returns a stored password as `***` (and `null` when there is none), as Airflow does, and connections, variables and pools PATCH honor `update_mask`, so a field the edit form did not change keeps its stored value. An empty password on an edit keeps the stored one; set the connection again (`dexaflow connections set <id> --conn-type <type> --password '`) to clear it. A pool PATCH limited to `slots` no longer clears the description.
- **A PythonSensor whose callable takes the context no longer fails with
  RecursionError.** The runtime now executes the copy of the operator that
  Airflow's task runner executes (`prepare_for_execution`), so an operator that
  assigns one of its template fields inside `execute` or `poke` works in poke
  and reschedule mode, as on Airflow 3.3.2.
- **`max_tries` reads as on Airflow** (#2866). The REST API, the UI and
  `ti.max_tries` in a task or callback reported the whole attempt budget
  (`retries + 1`); they now report Airflow's value, the retries on top of the
  first try (`try_number + retries` after a clear). Code that tests
  `ti.try_number <= ti.max_tries` for "a retry follows" now gets the right
  answer on the last try.
- **A task the scheduler settles without running it reads as on Airflow**
  (#2867). An `upstream_failed` task, or one skipped by a trigger rule, now
  reports try 0 and carries the moment of that decision as its start and end,
  with no duration. The grid shows its time and the Gantt its mark, and a clear
  no longer counts tries for a task that never ran.
- **Deleting a DAG says what it does and refuses running work** (#2871): the UI's DAG trash action, which clears the run history and keeps the DAG registered (ADR 0020), is labeled "Clear Dag history" in every locale, with a warning that the schedule starts over and how to remove a DAG. `DELETE /api/v2/dags/{dag_id}` and `DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` answer `409` while a task instance is running, as Airflow does, instead of deleting the rows under it; `deregister` is read as a boolean and any other value is a `400` instead of a silent clear; the `Dexaflow-Dag-Delete` header names the operation; clearing or deregistering deletes the runs' stored XCom values. Both routes are in the OpenAPI spec, and the docs say how to remove a DAG in Lite and in a cluster.
- **A run reports what triggered it, and a trigger answers 200** (#2868). A
  run's `triggered_by` reads as on Airflow (`timetable`, `backfill`, `asset`,
  `rest_api`) instead of null. `POST /api/v2/dags/{dag_id}/dagRuns` answers
  200, as Airflow 3.3 and the OpenAPI spec do, so the generated client reads
  the new run. A script that checked for 201 should accept any 2xx.
- **The runtime's coverage gate is green again** (#2852). Tests that need
  neither Airflow nor structlog cover the structlog takeover, and the Go
  reference pages match the Gantt fix of #2851.
- **Provider operators run in their DAG, with its default_args** (#2850): a captured operator was built without a DAG, so `self.dag_id` read `adhoc_airflow` (BigQuery jobs were labeled `airflow-dag: adhoc_airflow` and their ids started `airflow_adhoc_airflow_`), and the DAG's `default_args` (`gcp_conn_id`, `location`, `owner`, ...) never reached it. The operator now carries the DAG id and gets the DAG's default_args, keeping the ones it accepts, with a task group's default_args layered over the DAG's, as on Airflow. A template field naming a file of the operator's template extension (a `.sql` query file) is now read from the DAG folder and rendered instead of failing. A DAG whose default_args name a connection or location its operators did not use before now runs with them.
- **A `.sh` or `.bash` `bash_command` runs the script, rendered** (#2840): a `BashOperator` whose `bash_command` names a script file ran the path as a command, so it failed with `Permission denied` when the file was not executable and ran `{{ ds }}` unrendered when it was. As on Airflow, `dexaflow compile` now reads the script from the DAG folder into the task and it is rendered with the run context before it runs, in Lite and in the cluster. A missing script fails the compile, and every `.sh`/`.bash` file of the project is an input of the version label; a trailing space (`"run.sh "`) still runs the path as a command.
- **`include_paths` patterns copy the files they match** (#2845): an entry such as `lib/*.sql` was written into the generated Dockerfile as its own destination (`COPY lib/*.sql /home/leoflow/lib/*.sql`), so one match landed at a path literally named `lib/*.sql`, several failed the build, and a matched directory had its contents copied instead of itself. A pattern is now expanded against the project and each match is copied to its own path, in the image, in Lite and in the version label. A match the build excludes (`.dockerignore`, `exclude_paths`) is left out, as Docker's wildcard leaves it out. A pattern that matches nothing, a malformed one and one with `**` fail the compile, naming it. A project whose pattern matched files gets a new version label once, since the label now covers those files.
- **`dexaflow compile` warns about imports the image will not carry** (#2841): a `dag.py` that imported a module of the project not listed in `include_paths` (a `helpers.py` beside it, say) compiled, built and deployed, then failed in its pod with `ModuleNotFoundError`, since the parser runs where the file is. The compile now names each such module and the `include_paths` entry to add. A project with its own Dockerfile, or a dbt group at the project root, is left alone.

### Security

- **More sign-in and agent hardening** (#2690). User and agent tokens without
  an expiry are refused; Dexaflow never mints one, so only a token signed
  outside it is affected. An attempt that is no longer live can no longer
  push XCom under `auth.secret_liveness_mode: enforce` (the default), and
  `observe` records it. An agent token exchange whose pod resolves to an
  attempt or a warm worker is now an `auth.token_exchange` audit entry. A
  bootstrap admin password shorter than eight characters logs a warning at
  boot.
- **The token exchange checks a signature on the pod's identity** (#2688).
  Under `auth.agent_token_transport: exchange`, the control plane signs the
  name, signing time and identity of each task pod and warm pod it creates
  with a key derived from `auth.jwt.secret`, and the exchange refuses a pod
  whose signature does not verify, so a pod created or edited by anyone else
  in the task namespace can no longer claim an identity of its own choosing
  or reuse another pod's signature. An unsigned pod created before the
  control plane process started is still accepted with a warning during an
  upgrade (a warm pod only for its first 15 minutes); one created after it is
  refused.
- **Break-glass entries can name their tenant, and a trusted issuer handoff is
  accepted once across replicas** (#2690). An entry of
  `auth.oidc.break_glass_emails` or `auth.iap.break_glass_emails` written as
  `tenant/address` admits that address's password login in that tenant only; a
  bare address keeps working as before, and a `tenancy.mode: multi` install
  warns at boot about each bare one. A trusted issuer handoff token's `jti` is
  now checked through the counter the API replicas already share for the
  sign-in rate limits (Redis, or Postgres without it), so a token opens one
  session across every replica instead of one per replica; when that counter
  cannot be reached the sign-in answers 503 and the issuer mints a new token.
  An agent started without `LEOFLOW_AGENT_INSECURE` logs that it dials in
  plaintext, because that default becomes TLS in v1.0.0; Lite now sets the
  value itself.
- **`--help` no longer prints the control plane token or a password.** The `--token` flag of
  `deploy`, `push`, `rollback`, `status`, `sync`, `runs`, `dags`, `variables`,
  `connections`, `admin` and `auth create-user` took its default from
  `LEOFLOW_TOKEN` (which `DEXAFLOW_TOKEN` is mirrored into), so `--help` showed
  the token as `(default "...")`, and a CI step that printed the help wrote
  it to the job log. The flag now has no default and the variables are read
  when the command runs. `--password` and `--username` of `auth login`,
  `auth create-token` and `auth create-user` had the same defaults from
  `LEOFLOW_PASSWORD` and `LEOFLOW_USERNAME` and are fixed the same way. With
  both names set, the `DEXAFLOW_` one now wins over the legacy `LEOFLOW_`
  one, as for every other setting.

## [0.6.2] - 2026-12-19

### Upgrade

- **Runs with the same logical date order by run_id** (#1620): the DAG list,
  its last-run filter, the dashboard counts and the recent runs of each DAG
  now pick the same newest run when two runs share a logical date. Migration
  064 builds `idx_dag_runs_dag_logical_run` concurrently, so on a large
  `dag_runs` table the migration Job runs longer than usual. See [Upgrading to
  0.6.2: a new index on
  dag_runs](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-062-a-new-index-on-dag_runs).
  Rollback: schema step.
- **Migrations 065 and 066 add DAG-level callbacks** (#2568): two columns, a
  small table and an index that is empty on upgrade, so they are quick.
  Callbacks start only once every scheduler and API replica runs this
  release and no session of an earlier release is connected to the database
  (this release names its sessions `dexaflow/<release>;caps=dag_callbacks`),
  and a DAG's image must be rebuilt on this release's base image to run
  them. Rolling back requires running the down migrations to 063 first;
  see the [version notes](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-062-dag-level-callbacks).
  Rollback: restore.
- **A Lite server that listens beyond loopback needs a JWT secret of at least
  32 bytes** (#2723), the minimum every other server already had, for
  `auth.jwt.secret` and each `auth.jwt.previous_secrets` entry. Lite makes its
  own 64-character secret, so only a short secret set by hand is refused; set
  a random one with `openssl rand -hex 32`. See the [version notes](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-062-a-lite-others-can-reach-needs-a-32-byte-jwt-secret).
  Rollback: binary swap.
- **An install runs one tenant by default** (#2762). The new `tenancy.mode`
  (Helm `tenancy.mode`, `DEXAFLOW_TENANCY_MODE`) is `single` unless you set it
  to `multi`, and under `single` the operator service API answers `403` to the
  creation of a tenant besides `default`. An install that already has other
  tenants keeps them and can still create more, with no change. Set `multi`
  if your automation is yet to create its first one; see the
  [version notes](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-062-one-tenant-by-default).

### Added

- **Rollback and Known issues in every release body** (#2671): the GitHub Release page now says how to undo the upgrade, as a binary swap (no new migration), a schema step (run the down migrations, then `helm rollback`) or a restore of the pre-upgrade backup, and lists the open issues labeled `regression`, or "None known.".
- `allow_baked_files` in `dexaflow.yaml` acknowledges a credential-shaped
  file the image needs on purpose, such as a `.env` read by `load_dotenv()`:
  the build stops warning about it and the file still ships (#1063). Before,
  only `exclude_paths` silenced the warning, which removed the file.
- **`depends_on_past`, `wait_for_downstream` and `ignore_first_depends_on_past`** (#2350): a task that sets them, or inherits them from `default_args`, waits in `none` until its instance in the previous run of the DAG succeeded or was skipped, and with `wait_for_downstream` until its direct downstream tasks there did too, following Airflow's rules for which run is the previous one (manual runs are passed over under `catchup=True`). They were refused at compile before. `wait_for_past_depends_before_skipping=True` stays refused: a skip or `upstream_failed` never waits. Upgrade every scheduler replica before deploying a DAG that sets these flags: an older scheduler starts the task without waiting.
- **Per-tenant ServiceAccount and image allowlist** (#2686): `executor.defaults.execution_allowlist.tenants` maps a tenant name to the `service_accounts` and `images` its DAGs may use, with `"*"` for every tenant without an entry, on top of the global lists. A DAG of one tenant can no longer name another tenant's ServiceAccount (and with it the cloud identity that account carries) when tenants share an install, and so one task namespace. It is checked at push and at dispatch, including a ServiceAccount an admission hook sets. Read only from a YAML or JSON config file (`DEXAFLOW_CONFIG`) for now; the Helm value is a follow-up.
- **A `plan_changes` feed of the planner writes** (ADR 0115, #2332): migration 068 adds a switch table, the feed table ordered by `xid8`, and row triggers on `task_instances`, `dag_runs`, `dags`, `pools` and `tenants` that record the key of a run, DAG, pool or tenant only when a column the planner reads changes and only while the leader keeps the switch set; the switch stays off under the default `scheduler.incremental_tick: off`, whose leader clears it and empties the feed once per leadership. `dexaflow_scheduler_plan_feed_xmin_age_seconds`, `dexaflow_scheduler_plan_feed_rows` and the `DexaflowPlanFeedXminStuck` and `DexaflowPlanFeedRowsHigh` alerts (thresholds `planFeedXminAgeSeconds`, `planFeedRows`) report the feed while the incremental tick reads it.
- **The scheduler can plan only what changed** (ADR 0115, #2332): `scheduler.incremental_tick` takes `off` (default, every tick reads and plans every active run as before), `shadow` and `on`, and anything but `off` requires `scheduler.lease_fencing`. In `on` the leader keeps its view of active runs between ticks and plans only the runs the `plan_changes` feed or a due timer names, reading the feed, the named runs and every `scheduler.resync_interval` (60 s) a full resync in one snapshot; a difference the resync finds is logged, counted in `dexaflow_scheduler_resync_drift_total{field}` and repaired. In `shadow` the leader also reads every run, counts each run the two ticks plan differently in `dexaflow_scheduler_shadow_drift_total{kind}` and applies the full tick, so run `shadow` until that counter stays at zero before turning `on`. The leader reads in full until older transactions end (`view_not_ready`), loads its view again when the transaction counter goes backwards, or the current timeline (read from the WAL file name of the current WAL position) or the server's start time changes, which a promotion or a restart does (`database_failover`), and then also clears the pod sweep's memory of settled pods. See [The incremental tick](https://dexaflow.dexadata.ai/operate/scheduler-resilience/#the-incremental-tick).
- **A DAG's `on_failure_callback` and `on_success_callback` run once per
  settled run** (#2568). They were refused at compile. When a run settles in
  that state, the scheduler starts the run's callback attempt in the DAG's
  image, which calls every callable with Airflow 3.2's callback context:
  the task context of the failed (or succeeded) task instance that ended
  last plus `reason`, or `dag`, `run_id` and `reason` when there is none. It
  never changes the run's state and is not retried. A `callbacks:` block in
  `dexaflow.yaml` scopes its connections and variables and sets its
  `start_within` and `timeout` deadlines. A clear of the run runs it again on
  the next settle; the task id `__dag_callback__` is reserved.
  `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks` lists its tries
  with their state, timestamps and log.
- Sign-in behind Google Identity-Aware Proxy on GKE (`auth.provider: iap`,
  Helm `auth.iap.*`, ADR 0120, #2721). The server signs in the person IAP
  authenticated from the assertion Google signs for this backend, so people
  sign in once with Google and IAM decides who gets in. Every authenticated
  request must keep carrying an assertion for the same person, break-glass
  password accounts stay, and the chart renders the GKE `BackendConfig`.
  The CLI reaches a server behind IAP with `DEXAFLOW_IAP_TOKEN`.
- **Alerts post to Google Chat, Microsoft Teams and Discord** (#424): an `alerts:` rule in `dexaflow.yaml` takes `type: google_chat`, `teams` or `discord` next to `slack` and `webhook`, and the scheduler sends each channel the body its webhook expects (`teams` sends an Adaptive Card to a Teams Workflows webhook; the retired Office 365 connector webhooks no longer post, so a `webhook` rule pointed at Teams never worked). Upgrade the control plane before deploying a DAG that uses a new type: an older server refuses its `dag.json`.
- **`auth.oidc.link_by_email`** (#1166): a first SSO login binds to the existing account of the tenant that holds its verified address, compared without case, instead of being refused as `email_in_use`, so users created beforehand with `dexaflow auth create-user` can sign in with SSO, and `jit_provisioning` may stay off. Off by default (Helm: `auth.oidc.linkByEmail`). The link removes the account's local password, ends its sessions and revokes its API tokens, and the login replaces its roles with the mapped ones; it never links an inactive account, one that already has an SSO identity, one with administrative permissions, or an address in `break_glass_emails`. Each link is audited as `oidc.link`.

### Changed

- A batched XCom fetch authorizes from the attempt's cached spec, like a
  single fetch, instead of reloading the whole task spec on every call
  (#1620).
- A grid summaries poll answered with 304 no longer groups every task
  instance before comparing the ETag (#1620).
- **A token exchange bootstrap costs one Kubernetes API call instead of two** (#1623): under `auth.agent_token_transport=exchange`, the control plane reads the reviewed pod from its task pod and warm pod informers when they hold it with the UID the TokenReview bound the token to, and only GETs it otherwise. The exchange's own client can be given its own rate limits with `executor.kube_client.exchange_qps` and `exchange_burst` (`DEXAFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_QPS`, Helm `executor.kubeClient.exchangeQps` and `exchangeBurst`); unset, it keeps the dispatch client's limits as before.
- **The standard time sensors wait without a pod.** `TimeDeltaSensor`,
  `WaitSensor`, `TimeSensor` and `DateTimeSensor` (and their `...Async`
  variants) used to start a pod that polled the clock (#2345). They now compile
  to a `time_wait` task that the scheduler holds in `deferred` until its target
  time, computed once as the provider computes it, and marks `success` on the
  first tick past it: no pod, no polling, no try consumed. A target further
  than the sensor's `timeout` from the start of the wait fails the task at
  once (or skips it with `soft_fail=True`) instead of after the timeout.
  Recompile a DAG to get the new task type. A sensor with a Jinja
  `target_time` or `delta` keeps running in its pod.
- **The chart refuses alert requests to private addresses under the `cluster` profile.** `config.alerts.blockPrivateDestinations` is now unset by default and follows the install profile: on under `cluster` (every fresh install), off under `legacy`. An on-failure alert whose endpoint sits on a private network is refused after the upgrade of a `cluster` release; list its range in `config.alerts.allowedCIDRs`, or set `blockPrivateDestinations: false` to keep the previous behavior. With the block on, alert requests do not go through `HTTP_PROXY`/`HTTPS_PROXY`.
- **The pod sweep stops re-settling pods it already settled and collects finished pods on its own client within a budget** (ADR 0115, #1610): the reconciler remembers by pod UID the finished pods it settled under the current leadership and skips their database call; finished pods past the grace period are deleted oldest first on `executor.pod_gc_workers` workers (4) within `executor.pod_gc_share` (0.6) of what the maintenance client refills per 30 s sweep; `executor.kube_client.maintenance_qps` and `maintenance_burst` now default to 100 and 200 (the chart's `cluster` profile too), so maintenance has its own token bucket, and 0 still shares the dispatch client with a warning at start; `executor.collect_settled_run_pods` defaults to true and the chart grants `deletecollection` on pods to match; `dexaflow_executor_finished_pods` and the `DexaflowFinishedPodsBacklog` alert show a backlog. A database failover the incremental tick detects clears that memory of settled pods, and in every mode a remembered pod is settled once more right before it is deleted, so the memory never decides a delete. See [Upgrading to 0.6.2: the pod sweep collects on its own client](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-062-the-pod-sweep-collects-on-its-own-client).
- **`pkg/client`: `ClientInterface` and `ClientWithResponsesInterface` gain the DAG run callbacks method** (#2568): `ListDagRunCallbacks` and `ListDagRunCallbacksWithResponse` are new methods of the generated interfaces, for the new `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks`. Code that only calls the client is unaffected; a type of your own that implements one of these interfaces (a hand-written mock, for example) must add the new methods, or embed the interface, to keep compiling.
- `GET /api/v2/dags` and `GET /api/v2/dags/{dag_id}` answer every field of
  Airflow 3.3's `DAGResponse`, as the UI list and the details route do, and
  keep `is_active`, `schedule_interval`, `catchup` and a string `description`.
  `owners` is `["airflow"]` when the DAG declares no owner, and each tag also
  carries `dag_id` and `dag_display_name` (#2756).

### Fixed

- One XCom entry in Redis that cannot be decoded no longer fails every value
  of a batched pull: the other values are served and only the pull of that
  entry fails (#1620). A backend registered
  with `pkg/server` gets the same by wrapping `xcomstore.ErrCorruptEntry`.
- The UI's static assets are no longer gzipped for a client that sends
  `gzip;q=0`, and a gzipped asset now carries its `Content-Length` (#1620).
- **A warm worker that never starts no longer fills the pool** (#1622): a warm pod stuck unschedulable or in `ImagePullBackOff` counted toward `min_idle_workers` forever, so the pool looked full and every task went to a dedicated pod. A pod whose worker has not started is now deleted and replaced, 5 minutes after its creation when its image cannot be pulled or its container config is wrong and 20 minutes after it otherwise, and a pod being deleted no longer counts as idle. A worker image that crashes on start is no longer recreated on every reconcile: creates for that DAG version back off from 30 seconds, doubling up to 10 minutes, with a `warm worker failed to start` warning naming the reason and the `warm_pool_start_failure` and `warm_pool_start_backoff` decision metrics.
- A warm attempt whose terminal report could not reach the control plane
  is no longer run a second time (#1610). The warm worker keeps the
  outcome and re-sends it on its control stream until the control plane
  writes it, an infra mark on the attempt waits for the worker's
  evidence, and a late SUCCESS report of an attempt lands over its own
  infra mark. A held FAILED outcome written over such a mark counts the
  try. The
  worker side takes effect once a task image is rebuilt on this runtime;
  an older worker keeps nothing and its marks are confirmed as before.
- The grid and the graph nest task groups again, with each group's aggregated
  state and child state counts, as Airflow 3.3 shows them (#2753).
- Run and task instance notes typed in the UI are stored. The run PATCH used to
  answer 200 and drop the note, and the task instance PATCH refused a body with
  a note and no state (#2755).
- An unscheduled DAG reports a `null` `timetable_summary` and "Never, external
  triggers only" as its `timetable_description`, so the Trigger dialog no longer
  offers it a data interval (#2757).
- The DAG routes report the next scheduled run in `next_dagrun_logical_date`,
  `next_dagrun_run_after` and the next data interval, instead of `null` (#2758).
- Task logs keep the level, logger and source of each Python logging record,
  and a task that fails shows its error as one entry with a folded traceback
  of the user's code, as the Airflow log viewer shows them. Records used to
  read as plain text at the level of their stream, and a traceback as one
  error line per frame, runtime frames included (#2754).
- A login refused by the rate limit, and every other per-address limit of the API, now answers `429` with a `Retry-After` header naming the seconds until the budget is whole again (#2726).
- `dexaflow lite restore` no longer writes the workspace into the home the backup was taken under (#2725). A workspace under that home moves to the same place under the current one and the restored `config.yaml` names it; any other path outside the current home is refused unless `--workspace <dir>` says where to restore it. An archive entry that points outside the workspace is refused.
- The upgrade docs name the managed Lite datastore at `~/.dexaflow/pgdata` and point the PostgreSQL 18 note at `dexaflow lite postgres upgrade` (#2724).
- Runs make progress again with row level security on (ADR 0104). The
  scheduler created a run's task instances with `COPY FROM`, which Postgres
  refuses to a role the policies hold, so after `dexaflow-migrate rls on` no
  task of a new run started, and a clear onto a version that adds tasks
  failed (0.5.10 to 0.6.1). Both now use one batched `INSERT`. Row level security is off by default; installs that never turned
  it on were not affected.
- `dexaflow deploy` in source mode on the data runtime image (`dexaflow-runtime:py3.11-data-*`) accepts `connectors` whose providers that image installs, so a DAG of provider operators registers without a build (#2628). Before, source mode refused `connectors` and compile refused the operators without them. A connector the image lacks still needs a build and is named.

### Security

- **Lite keeps its local listeners on loopback**: the Docker Postgres that `dexaflow lite` starts (and the Redis of the same compose) publishes its port on 127.0.0.1 only, the metrics endpoint listens on 127.0.0.1 whatever `--host` the UI uses, and with the subprocess executor the agent gRPC listener does too. Cluster mode still listens on every interface for gRPC, since its task pods dial the Docker bridge, and every agent call there needs a token signed with that run's secret. An existing Lite picks the new compose up on its next start unless the compose file under `~/.dexaflow` was edited by hand. To reach the Lite database from another machine, publish the port yourself in your own compose file (`--compose`).
- **A task can no longer run as the control plane's ServiceAccount or carry its selector label.** `executor.defaults.execution_allowlist.denied_service_accounts` and `denied_labels` list ServiceAccounts and `key=value` pod labels no DAG may use; they apply even when no allowlist is set, at registration (400) and at dispatch. When task pods run in the release namespace (the chart default), the chart fills them with the control plane's own ServiceAccounts and `app.kubernetes.io/instance=<release>`, so a task cannot take the control plane's cloud identity and is never selected by its NetworkPolicy or Service. A DAG that names one of them is refused; move it to the task ServiceAccount.
- **The server warns at boot when the Redis URL carries no password.** Redis holds the XCom values and live logs of every tenant, and task pods share its network. The Redis requirements page now says how to keep task pods from reaching it: a password, `taskNetworkPolicy.extraExcept` for a managed Redis, or a NetworkPolicy on an in-cluster one.
- **Deploying no longer hands a DAG secrets it does not already receive.** New permissions `use:variable` and `use:connection` (held by `editor`, `operator` and `admin`, not by `deployer`): a register or rollback by a principal without them may give the DAG's tasks only the secrets its current version receives, or answers 403 naming the secret. Under `permissive`, such a version that would newly receive the whole vault (a new DAG that declares nothing) receives only what it declares. `auth.secret_scoping` is now unset by default (the chart no longer stamps `permissive`): the server takes the install default migration 069 records, `enforce` for an install with no DAG registered yet and `permissive` for one that has, so an upgrade keeps delivering what it delivered. Lite stays `permissive`. Set `auth.secretScoping` explicitly to pin a policy, and grant `use:*` to a custom CI role that must add secrets to DAGs.

## [0.6.1] - 2026-12-14

### Breaking

- **A weak JWT secret stops the server from starting, and declared secrets now limit what a task receives.** Before upgrading a Helm install, check that `auth.jwtSecret` (or the `jwtSecret` key of `auth.existingSecret`) is at least 32 bytes; generate one with `openssl rand -hex 32` (changing it signs every user out; the short secret cannot be kept in `auth.jwt.previous_secrets`, which is held to the same minimum). Every server except a loopback Lite refuses the example secrets `dev-secret-change-me` and `dev-insecure-jwt-secret-change-me`, so the compose demo now needs `DEXAFLOW_AUTH_JWT_SECRET` exported. Under the default `auth.secret_scoping: permissive`, a task whose DAG declares some Variables receives only those Variables, and likewise for Connections: reading a name of that kind it did not declare now returns nothing. A task that declares nothing of a kind still receives every secret of that kind, and the `secret.scope_warning` audit events name those DAGs. `auth.secret_liveness_mode` defaults to `enforce`; set it back to `observe` only if a task must read secrets after its attempt ended. A `helm upgrade --reuse-values` keeps the values of the previous release, so it keeps `observe` until you set `auth.secretLivenessMode` yourself.
- **A new API token lives 90 days at most by default** (#2683), down from 365
  days, so a short session cannot mint year-long access. A script or CI job
  that asks for a longer token, such as `--ttl 180d`, now gets `400` until
  you raise the limit.
  `auth.api_tokens.max_ttl` (Helm `auth.apiTokens.maxTtl`, from `1h` to
  `8760h`) sets the limit, and a create above it answers `400`. Tokens created
  before keep their expiry. See [Upgrading to 0.6.1: API tokens live 90 days at
  most](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-061-api-tokens-live-90-days-at-most).

### Upgrade

- **The live log tail is published on demand by default** (#2356): a server
  with Redis defaults `logs.tail.publish` to `on_demand`, as the chart's
  `cluster` profile has since 0.5.10, so a log line costs a Redis `PUBLISH`
  only while someone follows the attempt. `logs.tail.replay_budget_bytes` now
  defaults to 64 MiB per process. Lite and the chart under `legacy` keep
  `always`. Set `logs.tail.publish:
  always` to keep publishing every line. See [Upgrading to 0.6.1: the live log
  tail is published on demand by
  default](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-061-the-live-log-tail-is-published-on-demand-by-default).

### Added

- Branching: `@task.branch`, `BranchPythonOperator`, `@task.short_circuit` and `ShortCircuitOperator` compile and run as in Airflow, skipping the downstream tasks the branch did not follow ([#2347](https://github.com/dexadata/dexaflow/issues/2347), ADR 0064). Other branch operators and subclasses stay refused at compile. Upgrade to 0.6.0 before 0.6.1; see [Upgrading to 0.6.1: branching is accepted](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-061-branching-is-accepted).
- `max_active_tis_per_dag` caps how many instances of a task are queued or running at once across the DAG's runs, on a task or in `default_args`, and `max_active_tis_per_dagrun` is accepted ([#2428](https://github.com/dexadata/dexaflow/issues/2428)). Both were refused at compile since 0.5.10.
- A provider hook imported at the top of the DAG file compiles when it is used only inside a task's callable, as Airflow code for Composer and MWAA does; using it while the file is compiled is refused with the hook's name ([#2567](https://github.com/dexadata/dexaflow/issues/2567)).
- **Task groups compile.** `TaskGroup` and `@task_group` were refused at
  compile (#2338). A task in a group now gets the group id as a prefix
  (`sales.load`), a group on either side of `>>` or `chain()` stands for its
  first or last tasks, and a group's `default_args` apply to its tasks.
  Groups built by a helper function, nested groups and tasks declared inside
  that function compile and run. `dag.json` carries each task's group and the
  DAG's `task_groups`; a group changes nothing in how its tasks run.
- **`ExternalTaskSensor` waits without a pod.** It was refused at compile
  (#2342). It now compiles to an `external_wait` task that the scheduler
  evaluates against its own tables in the same tenant (ADR 0103): the task sits
  in `deferred` with no pod and no slot, honors `external_task_id(s)` (or the
  whole run), `allowed_states`, `failed_states`, `skipped_states`,
  `execution_delta`, `check_existence`, `poke_interval` and `timeout`, and ends
  on the tick after its target settles. `mode` and `deferrable` are accepted.
  `execution_date_fn`, templates, `external_task_group_id` and `soft_fail` are
  refused at compile, naming the field. A `poke_interval` under 30 seconds
  waits 30, and durations are capped at ten years.
- **Compile a DAG that sets `deferrable=True` without editing it.**
  `compat: {deferrable: synchronous}` in `dexaflow.yaml` compiles each task
  that sets `deferrable=True` with `deferrable=False`, and a sensor also with
  `mode="reschedule"`, so the wait runs in the task's pod (a sensor frees the
  pod between pokes) instead of in a triggerer, which Dexaflow does not have.
  `dexaflow compile` prints one line per task it changed, and the compiled
  task records it. The default, `refuse`, keeps the compile error, which now
  names this setting (#2444).
- **`ti.log_url` and a visible failing callback** (#2565): an `on_failure_callback` can link its alert to the failed try's log with `context["ti"].log_url`, built from the new `server.public_url` setting (`DEXAFLOW_SERVER_PUBLIC_URL`, Helm `config.publicUrl`); it is an empty string while the setting is unset, where it used to raise and stop the alert. The task instance also carries `hostname`, `operator`, `start_date`, `end_date`, `duration` and `state`. A callback that raises now logs its traceback at error level, and the task's failure reason names it ("its alert was not sent") instead of a single ignored log line.
- **`CronTriggerTimetable` compiles** (#2351): `schedule=CronTriggerTimetable("0 3 * * *", timezone="Europe/Lisbon")`, imported from `airflow.sdk`, becomes the DAG's cron schedule read in that zone, which wins over the `start_date`'s zone as in Airflow. Its `interval` and `run_immediately` arguments are refused, since Dexaflow runs have no data interval; every other timetable stays refused, now with a message naming the supported forms. An import from `airflow.timetables`, which is not in the task image, is refused with the `airflow.sdk` spelling.
- **`PythonSensor`, `@task.sensor` and `timedelta` operator arguments compile** (#2339). The sensor's function runs as the standard provider's `PythonSensor` in the task pod, read off the task in `dag.py`, so `poke_interval`, `timeout` and `mode="reschedule"` behave as on Airflow, and a `PokeReturnValue` sets the return value. A `timedelta` argument of any operator, at any depth, is carried as seconds, so `TimeDeltaSensor` and `WaitSensor` compile. Before, each was refused with `cannot carry in dag.json`.
- **`dexaflow lite postgres upgrade` moves a Lite datastore from PostgreSQL 16 to 18** (#2571), on the managed and the Docker backend. It refuses while a Lite server runs, dumps the Lite database with the 16 tools, restores it into a new 18 cluster or volume, and switches only after the schema version and the row count of every table match. The 16 data is kept (`~/.dexaflow/pgdata-pg16`, or the `leoflow_pgdata` volume), and an interrupted run finishes when run again. `dexaflow lite` says on every start when it still runs 16.
- `LatestOnlyOperator` compiles and runs as in Airflow: the scheduler answers it from the run and the DAG's schedule, with no pod, and skips its direct downstream on every run but the latest ([#2348](https://github.com/dexadata/dexaflow/issues/2348)). A subclass stays refused at compile. Register DAGs that use it once every replica runs 0.6.1; see [LatestOnlyOperator is a new task type](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#latestonlyoperator-is-a-new-task-type).
- **Scheduler traces link each dispatch to the tick that decided it.** With
  OpenTelemetry export on, the scheduler leader starts a `scheduler.tick` trace
  for each tick that has active runs. With the buffered dispatcher, each task's
  dispatch is a `scheduler.dispatch` span under it, although the pod is created
  after the tick has ended (#2517); on Lite the dispatch runs inside the tick
  span. A failed dispatch records its error and disposition on the span. An idle tick starts no trace, and
  `observability.otel.sample_ratio` applies to these traces as to requests.
- **A retried dbt group resumes where it failed.** A fused dbt group
  (`granularity: level` or `folder`) keeps dbt's run results on the run's
  staging volume (or, in Lite, a directory per run), and its retry runs
  `dbt retry`, so only the nodes that failed or were skipped run again.
  `resume_retries: false` restores the full rebuild (#569, ADR 0112). See
  [Retrying a fused
  group](https://dexaflow.dexadata.ai/author-dags/dbt/#retrying-a-fused-group-resumes-it).
- **The MCP server reads dbt.** For a failed dbt task, `diagnose_run` names the
  dbt nodes its log reports as failed and the models they held back, from the
  manifest stored with the run's DAG version, and reads the spec of that version
  rather than the current one. The new `dbt_lineage` tool returns what a dbt model
  reads and feeds and the task that runs it (#576). See
  [dbt](https://dexaflow.dexadata.ai/mcp/#dbt).
- **XCom values can be stored in Redis without base64.** The new
  `redis.xcom_format: binary` (Helm `redis.xcomFormat`) stores each value as is
  in a compact envelope, so a 200 KiB value takes about 200 KiB in Redis
  instead of about 273 KB, and pushes and pulls skip the base64 step (#2360).
  The default stays `json`, the envelope every earlier release reads; turn on
  `binary` once no replica, and no release a rollback would return to, is
  older than this one. Both formats are always read, so no migration is
  needed.
- **The dashboard's aggregates are shared across requests and replicas.** The
  home dashboard's DAG counters and state counts, the slowest read the API
  makes on a large install, are kept for `ui.dashboard_cache_ttl` (2 seconds by
  default) in Redis, or in process on Lite, and concurrent polls on one replica
  share one query (#2359). Fifty open tabs now cost the primary one query per
  key every two seconds instead of one per tab. A Redis that fails is skipped.
  `0` turns the cache off; `dexaflow_aggregate_cache_lookups_total` counts
  hits and misses.
- **A read replica for the list pages and the dashboard.** With
  `database.read_url` (Helm `database.readUrl`) the API reads the DAG and run
  lists, the task instance lists of the grid and the dashboard, the audit log
  and the dashboard counts from a replica of the primary (#2331). Every write,
  the reads of a request that writes or of a browser that wrote in the last 5
  seconds, and every read of one resource stay on the primary. A replica that
  cannot be reached, at boot or later, does not stop the API: its reads go to
  the primary, and `dexaflow_db_replica_fallbacks_total` counts them. Unset,
  nothing changes. See [A read replica for the list
  pages](https://dexaflow.dexadata.ai/operate/control-plane-ha/#a-read-replica-for-the-list-pages).
- **A cap on how many runs of one tenant a scheduler tick advances.** With
  `scheduler.max_runs_per_tenant_per_tick` the scheduler plans, writes and
  dispatches at most that many active runs of each tenant per tick and takes
  the rest in turns over the next ticks, so a tenant with thousands of active
  runs no longer makes every tick slower for the others (#2327). Runs whose
  tasks have all finished still end on time. Off by default. With a cap, the
  counters `dexaflow_scheduler_tenant_plan_seconds_total` and
  `dexaflow_scheduler_tenant_task_instances_planned_total` show which tenant
  the tick time goes to. See [Per-tenant
  limits](https://dexaflow.dexadata.ai/operate/multitenancy/#per-tenant-limits).
- **The deployed dbt manifest can be exported.** `dexaflow push` and
  `dexaflow deploy` store the `manifest.json` each dbt project was compiled from
  with the DAG version, and `dexaflow dags dbt-manifest <dag_id>` (or
  `GET /api/v2/dags/{dag_id}/dbtManifest`) exports it, the state dbt's Slim CI
  compares against (#570, ADR 0112). The compile keeps it next to `dag.json` as
  `dag.dbt-manifest.json.gz`. Migration 062 adds the tables that hold it, each
  distinct manifest once per tenant. A version keeps the manifest it was pushed
  with. An upload is at most 64 MiB compressed; a proxy such as ingress-nginx
  (1 MiB by default) may need a higher body limit. A version pushed before has
  no manifest; push it again. An older server warns and registers the version
  without it.
- **Slim CI for dbt DAGs.** `dbt.state` (and each `dbt_groups` entry's) names a
  directory in the project with the deployed `manifest.json`, which
  `dexaflow dags dbt-manifest` exports. The compile then renders only the nodes
  `dbt.select` picks against it (`state:modified+` by default) and runs every
  task with `--defer --state`, so a model that was not rendered is read from the
  deployed relation (#570, ADR 0112). See [Slim
  CI](https://dexaflow.dexadata.ai/author-dags/dbt/#slim-ci).
- **UI plugins.** A directory set in `ui.plugins_dir` declares plugins for the
  bundled Airflow UI, one `plugin.yaml` per plugin: `react_apps` (JavaScript
  modules the UI renders as a page or as a tab on a DAG, run, task or task
  instance) and `external_views` (links and framed pages). The server lists them
  at `GET /api/v2/plugins`, where the UI discovers them, serves their files to
  signed-in users at `/ui/plugins/<plugin>/`, and lists a plugin that does not
  validate at `GET /api/v2/plugins/importErrors`. The Helm chart mounts any
  volume as the directory with `ui.plugins.volume` (#1456).
- **A skipped schedule slot shows as a failed run.** A DAG with `catchup=False`
  runs only its latest due slot when the scheduler falls behind (a restart, a
  leader change, `max_active_runs`, a tenant limit). Each older slot it skipped
  is now recorded as a failed run with a note saying why, the DAG's on-failure
  alerts fire once for the gap, and clearing the run runs its slot. Slots while
  the DAG was paused, before a schedule change, or before a run was deleted by
  hand are not recorded. Late is acceptable, silently skipped is not (#2631).
  See [missed schedule
  slots](https://dexaflow.dexadata.ai/concepts/core-concepts/#late-runs-and-missed-schedule-slots).
- **A task can skip itself with `AirflowSkipException`.** A task, or an
  operator's `execute`, that raises it (or a subclass, such as a sensor's
  `soft_fail` timeout) now ends `skipped` instead of `failed`, as on Airflow,
  and its downstream tasks follow their trigger rules (#2347). No
  `on_failure_callback` runs and no return value is delivered. A skip whose
  report was lost is recovered from the pod's outcome record. Rebuild the
  DAG's image on 0.6.1 to get it; an older image keeps failing the task.
- **A warning when an ingress is not a trusted proxy** (#2682): `helm install` notes warn when `ingress.enabled` is on and `config.trustedProxies` is empty, and the server logs one WARN the first time a private-address peer sends an `X-Forwarded-For` it ignores. Behind such an ingress every client shares its address, and the per-address login limits lock everyone out after a few failed logins.
- **The server warns at boot about a CI OIDC rule that admits more jobs than it
  likely means to** (#2685): a GitHub rule that pins neither `ref` nor
  `environment` to an exact value, a GitLab rule that pins neither an exact
  `ref` nor `ref_protected: "true"`, a rule that names its repository only with
  a wildcard pattern and no id claim, and a Cloud Build rule whose `email` is a
  pattern with no exact `sub`. Each problem logs a `WARN` naming the entry and
  the rule; the server still starts. The credentials page recommends the id claims over the names.
- **The JWT secret can be rotated without signing everyone out** (#2689).
  `auth.jwt.previous_secrets` (Helm `auth.jwtPreviousSecrets`, or the
  `jwtPreviousSecrets` key of `auth.existingSecret`) lists secrets that only
  verify: user sessions, task agent tokens and CI sessions they signed keep
  working, and every new or renewed token is signed with `auth.jwt.secret`.
  The users, roles and tokens page has the rotation steps.

### Changed

- **PostgreSQL 18 is the tested version for Cluster installs.** CI runs every
  integration and end-to-end job on PostgreSQL 18, and the integration tests
  also on 16 in the merge queue, so both are tested; 17 is supported between
  them (#2572). Nothing changes for a database on 16. The chart README, the
  compatibility page, the production profile, the GKE scripts and the examples
  name 18, and the upgrade notes cover moving a database to 18 (MD5 passwords
  deprecated, data checksums on by default). Lite keeps PostgreSQL 16.
- **`ti.xcom_pull` reads any ancestor in the same run** (#2566): a task can pull the return value of every task it depends on, directly or through others, as in Airflow, not only its direct upstreams. In `run >> check >> report`, `report` now reads what `run` returned instead of raising `XComNotDeliveredError`. A task that is not an ancestor (a sibling branch, which may still be running) is still refused, and the message now says it must be an ancestor. Needs a control plane and an agent of this release; with an older control plane the agent delivers the direct upstreams only.
- **Dexaflow Lite installs PostgreSQL 18 for new installs** (#2570). The managed backend pins the 18.7.0 self-contained build on macOS and on glibc 2.36 and later, and the 18.3.0 linked build on older glibc and musl; the Docker backend starts `postgres:18` on a new `dexaflow_pgdata` volume. An existing install keeps PostgreSQL 16: the managed backend picks its binaries by the major in `pgdata/PG_VERSION`, and the Docker backend keeps running 16 on the `leoflow_pgdata` volume, stopping the container an earlier binary left running. `dexaflow uninstall --purge` removes either volume.
- **The agent ships task logs in batches.** A chatty task cost the control
  plane one gRPC message per log line. The agent now sends up to 100 lines or
  256 KiB per message on the new `StreamLogBatches` RPC, and a line waits at
  most 200 ms before it is sent, so a live tail still follows within that
  (#2328). Stored lines are also encoded without reflection, which helps
  older agents too. In an in-process benchmark of a chatty task a line costs
  1.1 us instead of 3.9 us: 2.9 us from the encoder alone, the rest from the
  batches. An agent
  against a control plane older than this release, and an older agent against
  this one, keep shipping line by line on `StreamLogs`, and a stream that ends
  mid-task resumes on either RPC.
- **The data image ships dbt-core 1.12.8**, the latest 1.12 patch (was
  1.12.6). A new weekly CI job checks what Dexaflow relies on from dbt against
  dbt v2 (`dbt-oss`) with DuckDB, and the dbt page and the compatibility page
  now say which dbt versions are supported and what to know before bringing
  dbt v2 (#2616).

### Fixed

- A file beside the DAG named like a standard library module (`email.py`, `queue.py`, `logging.py`) no longer replaces that module, in the compile and in the task pod: the standard library comes first, as in Airflow, and the compile warns about the file ([#2564](https://github.com/dexadata/dexaflow/issues/2564)).
- **Deleting a run deletes its XCom values.** Deleting a run, and purging it
  with `retention.dag_runs_days`, removed its XCom index rows but left the
  stored values in Redis until their 7 day TTL (#2360). They now go with the
  run. A run delete is refused, and can be retried, when Redis cannot delete
  the values; retention purges the rows anyway and leaves those values to
  their TTL.
- A reschedule-mode sensor on a node whose clock is off from the control plane's no longer counts that offset as run time: the agent measures the node's offset when it registers and hands the sensor its first reschedule time on the node's clock, so a node clock minutes ahead no longer fails the sensor's `timeout` early ([#2649](https://github.com/dexadata/dexaflow/issues/2649)).
- **A tenant whose pool slots exceed the namespace quota no longer starves the
  others.** When the task namespace's ResourceQuota refused pods, every
  refused task was re-offered with no regard to its tenant, so one tenant with
  many pool slots kept the namespace full and the others' tasks waited
  (#2646). For 30 seconds after a refusal, the task pods are now shared evenly
  between the tenants with active runs, and a tenant at its share waits for
  its own pods to finish. The docs now say to keep the sum of the tenants'
  pool slots under the namespace quota.
- **A Redis outage no longer takes every control-plane replica out of the
  Service.** `/readyz` failed on Redis, which every replica shares, so an
  outage made them all not ready at once and stopped work that never touches
  Redis, such as agents registering (#2637). Redis now degrades readiness:
  `/readyz` answers 200 with `"status": "degraded"` and names it, and the
  calls that need Redis (XCom, the live log tail) fail until it is back.
  Postgres still decides readiness. The Redis page says what an outage does.
- **A short Redis outage no longer fails a task that is storing its XCom.**
  The agent retried the output pushes for 2 minutes, so a Redis outage of a
  few minutes failed every task without retries that finished in it, after its
  code had already run (#2638). The outputs now wait up to 10 minutes for the
  control plane and its Redis; the heartbeats keep the attempt alive meanwhile.
- **SSO provisioning no longer creates a second account for an address that
  already has one.** With `auth.oidc.jit_provisioning` on, a first SSO login
  whose verified email matched an existing user of the tenant (for example one
  created with `dexaflow auth create-user`) failed as `jit_failed` when the case
  matched, and created a silent duplicate account when the identity provider
  sent the address in another case (#1166). Both are now refused and audited as
  `email_in_use`, and provisioned addresses are stored lowercased. A login that
  loses a provisioning race now gets the same inactive and tenant checks as a
  returning user.

### Security

- **Binaries and images are built with Go 1.26.12, and `golang.org/x/net` is
  0.64.0.** They fix GO-2026-7052, GO-2026-7051, GO-2026-7049, GO-2026-7039
  and GO-2026-7037, which govulncheck reaches from Dexaflow code. The standard
  library fixes cover `net/http` (an HTTPS proxy connection that could be
  reused for direct requests to the target host, and excessive CPU or memory
  on crafted hostnames and headers) and `mime/multipart` (header parameters
  that could hold or allocate memory out of proportion to the request). The
  API server parses HTTP requests and multipart forms, so the fixes apply.
  `golang.org/x/crypto` moves to 0.60.0, which `x/net` 0.64.0 requires.
- **Safer authentication and secret-delivery defaults**: a Lite server running without an admin login (`auth.dev_no_auth`) now answers only requests addressed to `localhost` or a loopback address and refuses a state-changing request sent from another site's page. Every server except Lite refuses an `auth.jwt.secret` under 32 bytes, every server but a loopback Lite refuses the example secrets printed in this repository, and only Lite trusts the claims of a token for its dev subject. Under the default `auth.secret_scoping: permissive` a task whose DAG declares secrets receives only those. `auth.secret_liveness_mode` now defaults to `enforce`, so the token of a finished or superseded attempt reads no secrets. The compose demo publishes its ports on 127.0.0.1 only.
- **Password sign-in attempts are counted before the password check** (#2681): concurrent failed logins from one address can no longer exceed `auth.login_rate_limit_per_minute` by arriving together, an IPv6 client is limited by its /64, and at most two password checks per CPU run at once, so a burst of sign-ins cannot take every core of the API. The CI token exchange and the SSO endpoints count the same way.
- **A change sent from another origin is not authorized by the session cookie** (#2680): a POST, PUT, PATCH or DELETE that only the browser session cookie authenticates is refused with 403 when the browser reports it came from another origin (`Sec-Fetch-Site: same-site` or `cross-site`). `SameSite=Lax` already kept the cookie off cross-site requests, but not off those from a sibling subdomain. A request with the token in the `Authorization` header is unaffected.
- **A password change ends the sessions opened under the old password**
  (#2684). When the bootstrap admin's password changes at boot, or through
  `dexaflow lite reset-password`, a session or renewal issued before is
  refused. A restart with the same password ends nothing. The chart's
  `bootstrap.password` description now says it is reconciled on every start,
  not only on the first install.
- **The projected token exchange checks more of the pod it resolves** (#2688).
  Under `auth.agent_token_transport: exchange`, a token whose ServiceAccount is
  outside the task namespace is refused before any pod is read, and the
  exchanged token's attempt origin is the pod's creation time, so exchanging
  again no longer restarts the `auth.max_attempt_credential_lifetime` ceiling,
  and an exchange for an attempt already past that ceiling is refused.
- **Small sign-in hardening** (#2690). A password sign-in for an address that
  does not exist, is inactive or has no password now runs the same password
  check as a wrong password, so the answer time no longer tells which
  addresses exist. Sign-in
  and renewal refuse a body over 8 KiB with `413`. Auth audit records carry
  the client address and the User-Agent, and keep at most 254 bytes of the
  username; the error code an identity provider sends back is reduced to an
  OAuth error code before it is logged. Creating a user with a password over 72
  bytes answers `400` instead of `500`. The operations page now says what
  signing out does and does not end.

## [0.6.0] - 2026-12-08

### Breaking

- A cron schedule is now read in the time zone of the DAG's `start_date`, as Airflow does ([#2453](https://github.com/dexadata/dexaflow/issues/2453)). `schedule="0 6 * * *"` with `start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")` runs at 06:00 in Sao Paulo (09:00 UTC), where it ran at 06:00 UTC before; daylight saving time is followed on the wall clock, as in Airflow. `dexaflow compile` writes the zone to `dag.json` as `schedule_timezone`, so a DAG moves at its next compile and deploy. DAGs whose `start_date` is UTC, naive or unset do not change. To keep the old time, use a UTC `start_date` or move the hour in the cron. See [Upgrading to 0.6.0: cron schedules run in the DAG's time zone](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-cron-schedules-run-in-the-dags-time-zone).

### Upgrade

- Source mode keeps running versions deployed on a previous runtime image listed in `execution.sourceMode.previousImages` (`DEXAFLOW_EXECUTION_SOURCE_MODE_PREVIOUS_IMAGES`). Before, moving `execution.sourceMode.image` on an upgrade made every DAG deployed on the old digest start its Python tasks without `dag.py`, runs in flight included. If you use source mode and the upgrade to 0.6.0 moves the runtime image, list the old digest there, deploy your source-mode DAGs again, then remove it.

- **The chart refuses unknown or mistyped values** (#2320): it now ships a `values.schema.json`, so `helm install`, `helm upgrade` and `helm template` fail on a key the chart does not have, or a value of the wrong shape, where they used to ignore it and install without the setting the operator believed was on. A values file that carries a typo or a stale key now stops the upgrade before anything changes and names the key: remove or fix it. See [Upgrading to 0.6.0: the chart refuses unknown values](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-the-chart-refuses-unknown-values).
- **The task-pod network policy is on by default** (#539): `taskNetworkPolicy.enabled` now defaults to `true`, so a release that left it unset gets a NetworkPolicy that denies ingress to task pods and blocks their egress to the cloud metadata range `169.254.0.0/16`. Tasks that get keyless credentials from GKE Workload Identity or EKS Pod Identity need `taskNetworkPolicy.allowMetadataEgress` set before the upgrade; `taskNetworkPolicy.enabled: false` keeps the old behavior. See [Upgrading to 0.6.0: the task-pod network policy is on](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-the-task-pod-network-policy-is-on).
- **Server defaults use the dexaflow names** (#2155): `executor.task_namespace` defaults to `dexaflow`, `database.url` to `postgres://dexaflow:dexaflow@localhost:5432/dexaflow`, `logs.dir` to `/var/log/dexaflow`, `executor.task_secret_mount_path` to `/etc/dexaflow/secrets`, `executor.agent_path` to `dexaflow-agent`, and the task `User-Agent` to `dexaflow/<server version>`. An install outside the chart that relied on the old task namespace or database URL must pin them before upgrading (`DEXAFLOW_EXECUTOR_TASK_NAMESPACE=leoflow`, `DEXAFLOW_DATABASE_URL`). The old logs directory and agent binary are still used, with a warning, when they are the only ones present, and the task Secret is also mounted at `/etc/leoflow/secrets` while the mount path is the default. See [Upgrading to 0.6.0: server defaults use the dexaflow names](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-server-defaults-use-the-dexaflow-names).

### Added

- **Service level objectives.** A new Operate page states the objectives of
  the production profile (schedule punctuality, task start, platform-caused
  failures, API availability, leadership, outcome durability) with their
  queries. With `metrics.prometheusRule.enabled`, the chart now also renders
  a `dexaflow-slo` group: the error ratio of each objective over 5m, 30m, 1h
  and 6h, and two alerts on its 30 day error budget,
  `DexaflowErrorBudgetFastBurn` (critical) and `DexaflowErrorBudgetSlowBurn`
  (warning). The objectives are values under
  `metrics.prometheusRule.slo.objectives`; `slo.enabled: false` leaves the
  group out. `test/load/slo_check` judges the objectives from `/metrics`
  scrapes of a soak, and the release checklist holds a GA candidate to them
  (#2314).
- **Redis through Sentinel or as a Redis Cluster, with explicit client
  timeouts.** The server reached Redis at one URL with the client library's
  defaults, so a self-managed Sentinel or a Redis Cluster could not be used
  (#2358). `redis.sentinel.master` and `redis.sentinel.addrs` reach a
  Sentinel-managed master and follow its failover; `redis.cluster.addrs` reaches
  a Cluster, where XCom reads of several keys go as one pipelined batch per
  node, so keys keep their format. `redis.dial_timeout`, `redis.read_timeout`,
  `redis.write_timeout` and `redis.pool_size` bound the client, and keep its
  defaults when unset. The chart has the same values under `redis`. A URL alone
  behaves as before.
- Scheduler leadership takes a new lease term on every acquisition, and a leader steps down as soon as another replica holds a newer one (`term_superseded`). With `scheduler.lease_fencing` on (Helm `config.scheduler.leaseFencing`, on under the `cluster` profile), the scheduler writes through a dedicated pool whose sessions carry the term, a new leader ends the sessions of older terms, and the database refuses writes to runs and task instances from an older term, so a deposed leader cannot change them after a failover. With it on, a dispatch worker also drops a pod create once a newer term holds the lease, and the reapers, the reconciler and the warm pool and staging collection act only on the current term. Task pods name their term in the `leoflow.io/leader-term` annotation. Migration 060 adds the `scheduler_lease` table and the fence triggers. ADR 0106. ([#2329](https://github.com/dexadata/dexaflow/issues/2329))
- **Chart values for SSO sign-out** (#1165, ADR 0110): `auth.oidc.logout` (`idp` by default, or `local`) and `auth.oidc.postLogoutRedirectUrl` render `DEXAFLOW_AUTH_OIDC_LOGOUT` and `DEXAFLOW_AUTH_OIDC_POST_LOGOUT_REDIRECT_URL` while `auth.oidc.enabled` is on. Any other `logout` value is refused at render.

### Changed

- **The CLI image (`ghcr.io/dexadata/dexaflow-cli`) ships uv 0.13.9** (#2478), used by the daemonless dependency layer of `dexaflow deploy`. Its Python stays on 3.13, the newest line the bundled parser supports.
- **The chart renders DEXAFLOW_* variables** (#2156): every control-plane variable the chart sets, on every Deployment and the migration Job, now uses its `DEXAFLOW_*` name instead of `LEOFLOW_*`, so a fresh install shows the new name in `kubectl describe`. An `extraEnv` entry under a `LEOFLOW_*` name is rendered under its `DEXAFLOW_*` name and still wins over the chart's own entry; with both names listed, the `DEXAFLOW_*` one is rendered. Tooling that reads a `LEOFLOW_*` name from the pod spec must read the new one. See [Upgrading to 0.6.0: the chart renders DEXAFLOW_* variables](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-the-chart-renders-dexaflow_-variables).
- Trigger rules follow Airflow 3, and `none_failed`, `none_failed_min_one_success`, `none_skipped` and `always` are accepted ([#2346](https://github.com/dexadata/dexaflow/issues/2346), ADR 0064). `one_success` and `one_failed` now start a task as soon as one upstream qualifies instead of waiting for every upstream; an `upstream_failed` upstream counts as a failure, so an `all_failed` or `one_failed` task runs after one instead of being marked `upstream_failed`; a `one_success` task whose upstreams all finished without a success is `upstream_failed` (was `skipped`); and `all_failed` skips as soon as one upstream succeeds or is skipped. See [Upgrading to 0.6.0: trigger rules follow Airflow 3](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-trigger-rules-follow-airflow-3).
- **The log view shows why an attempt failed** (#945): when the control plane recorded a failure reason, the attempt's logs in the UI start with an error-level `Failure reason: ...` line, above the lines the task wrote. Before, the reason reached the UI only for an attempt with no logs at all, so a task that wrote logs and then failed showed its logs without the cause.
- **SSO sign-out ends the identity provider session** (#1165, ADR 0110): under `auth.provider: oidc`, sign-out now sends the browser to the issuer's `end_session_endpoint` with the login's ID token as `id_token_hint`, so the sign-in button no longer signs the user straight back in. The ID token is kept in an HttpOnly cookie scoped to the sign-out route. `auth.oidc.post_logout_redirect_url` sets where the IdP returns the browser, and `auth.oidc.logout: local` keeps the local-only sign-out. An issuer that publishes no `end_session_endpoint` (Google, Cognito) keeps the local sign-out, with a warning at boot. See [Upgrading to 0.6.0: SSO sign-out ends the identity provider session](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-sso-sign-out-ends-the-identity-provider-session).
- **Failed task pods settle within seconds.** The leader now settles a task
  pod that failed as soon as its pod watch sees it, instead of at the next 30
  second reconcile sweep: an `OOMKilled` container, an eviction or a pod the
  cluster stopped is usually recorded, and retried or re-placed, within
  seconds. The sweep keeps running and settles any event that was missed, the
  change adds no request to the Kubernetes API, each such settle counts as
  `pod_event_settled` in `dexaflow_scheduler_decisions_total`, and
  `executor.pod_event_settle: false` turns it off (#2330).
- **A GA publishes the container images its last rc validated** (#878, ADR 0109): when nothing an image is built from changed since the rc, the GA images carry the rc's layers byte for byte instead of a rebuild, so what the rc checks ran on is what ships. Their binaries report the GA version, and `--version` adds the rc they were built as.
- **Chart defaults use the dexaflow paths** (#1580): `config.logsDir` defaults to `/var/log/dexaflow`, `taskSecret.mountPath` to `/etc/dexaflow/secrets` and the example ingress host to `dexaflow.local`, and the files the chart mounts into the control plane live under `/etc/dexaflow/`. The database CA bundle is also mounted at `/etc/leoflow/db-ca` and the task Secret at `/etc/leoflow/secrets`, so a DSN or connection pinned to the old path keeps working. `taskServiceAccount.name` keeps `leoflow-task`. See [Upgrading to 0.6.0: chart defaults use the dexaflow paths](https://dexaflow.dexadata.ai/operate/upgrades/version-notes/#upgrading-to-060-chart-defaults-use-the-dexaflow-paths).

### Fixed

- The agent-lost reaper measures a heartbeat's age on the database's clock, which records it. A leader whose node clock ran more than about 90 s ahead saw every live task as silent and failed healthy tasks as `agent_lost` until their infra budget ran out. It now logs one warning per episode and counts `agent_lost_clock_skew` in `dexaflow_scheduler_decisions_total`.
- A task log whose final write to the object store fails is kept and retried in the background for up to 30 minutes, instead of being dropped. Before, every attempt that ended while the bucket was unreachable lost the lines not yet stored, often its whole log, while the task was recorded as a success.

- The per-architecture images (`dexaflow-server`, `dexaflow-mcp` and `dexaflow-cli` under `vX-amd64` and `vX-arm64`) are signed with cosign like the multi-architecture lists, so they verify on their own and a GA can promote them.

- **Task pods that never start are bounded.** A pod the scheduler could not
  place (a `node_selector` no node matches, a missing toleration, a request
  larger than any node) left its task `queued` forever, holding its pool slot,
  and a failing image pull failed the task on first sight, spending a retry on
  a registry 429 (#1609). The reconciler now leaves a failing pull to the
  kubelet's back-off for 5 minutes, then fails the attempt as
  `image_pull_failed` on the infra rail, which re-places it without spending a
  retry. The new `executor.pending_timeout_seconds` (Helm
  `executor.pendingTimeoutSeconds`, default `0`, off; `900` under the chart's
  `cluster` profile) fails a task whose pod stayed unschedulable that long,
  with `unschedulable:` and the scheduler's message; it matters under the
  `exchange` agent credential transport, since under `envvar` the
  `start_expired` bound re-places a Pending pod after 8 minutes. Both bounds
  settle an attempt only before it started and delete the pod when they
  settle its task. Behavior change: a release on the `cluster` profile gets
  the 15 minute bound on upgrade; raise `executor.pendingTimeoutSeconds` above
  the slowest node your cluster autoscaler adds, or set it to `0`.
- An attempt that a verdict ended (a run or task instance marked `failed` or `success` through the API, a stopped tenant) now stops even when its agent cannot reach the control plane ([#2430](https://github.com/dexadata/dexaflow/issues/2430)). Before, only the agent's next heartbeat stopped it, so a partitioned agent ran its task to the end or its `execution_timeout`, overlapping the next attempt and holding a pool's external resource twice. On Kubernetes the scheduler leader now stops the pod of an attempt that stayed ended for 90 seconds, in place so its outcome record survives, metered as `abandoned_pod_teardown`. As a backstop for a pod the leader cannot reach, the agent stops its task once its heartbeats have gone unanswered for as long as the attempt's credential lives (10 minutes), as Airflow's supervisor does after `max_failed_heartbeats`.
- `dexaflow lite --postgres managed` starts on Ubuntu 26.04 ([#2540](https://github.com/dexadata/dexaflow/issues/2540)). Ubuntu 26.04 ships only the `libxml2.so.16` soname, so the managed PostgreSQL, which linked `libxml2.so.2` from the host, stopped with "system libraries are missing" and no package could fix it. On glibc 2.36 and later (Debian 12, Ubuntu 24.04 and 26.04) Lite now downloads a self-contained PostgreSQL 16.16 build that carries its own libxml2, Kerberos, OpenSSL and ICU, so a bare host or container needs no package. Older glibc (Ubuntu 22.04, RHEL 9), musl and macOS keep the PostgreSQL 16.13 build. Both are PostgreSQL 16, so an existing data directory carries over when the build changes.

### Security

- The data runtime image (`dexaflow-runtime:py3.11-data-<tag>`) ships OpenTelemetry 1.45.3 (`opentelemetry-api` and its family), which fixes GHSA-mf5v-w3w3-f6cg: a crafted `traceparent` header made parsing take quadratic time.

## [0.5.12] - 2026-11-24

### Added

- **Retry backoff** (#2454): `retry_exponential_backoff` and `max_retry_delay`, on a task or in `default_args`, now compile into dag.json and the scheduler waits as Airflow 3 does: `retry_delay` times the multiplier to the power of the failed try minus one, plus a deterministic jitter, capped by `max_retry_delay` and by one day. `True` is a multiplier of 2. 0.5.11 refused both at compile. The task details in the UI now show the task's own `retry_delay` and multiplier instead of a fixed 300 seconds.

### Changed

- **The CI/CD and upgrade guides are split into shorter pages** (#2152): "CI/CD & deploy" keeps the deploy itself and gains pages for change, rollback and promotion, credentials and the CLI in CI, the `dexaflow ci init` pipelines, and the Argo, Tekton, Jenkins, buildah and kaniko recipes; "Upgrades" keeps the procedure and moves the per-release notes to "Version notes". Old links, including links to a moved section, land on the page that now holds it.

### Fixed

- **Large XCom values reach the task** (#2455): an upstream value over 96 KiB, bound to an argument or pulled with `ti.xcom_pull`, used to fail the exec with "argument list too long" (Linux caps one environment variable at 128 KiB) or be refused by `ti.xcom_pull`. The agent now writes it to a file in the attempt's scratch, readable by the task only, and the runtime reads it from there; smaller values still ride in the environment. A task image built with an older runtime does not read the file, so rebuild it with `dexaflow build`.

### Security

- **Go dependencies updated** (#2476): golang.org/x/crypto 0.59.0, go-jose 4.1.9, grpc 1.85.0, pgx 5.13.0, client-go 0.37.2, the AWS and Google Cloud SDKs and their transitive modules. Bearer tokens from an external issuer are now parsed only in the JWS compact serialization, which is the only form a JWT takes; a JSON-serialized JWS is refused as malformed. pflag stays on 1.0.10, because 1.1.0 changes how every boolean flag prints in `--help`.

## [0.5.11] - 2026-11-20

### Changed

- **Release tooling.** `scripts/cut-release.sh` refuses a version with nothing
  to release (no changelog fragment and an empty `[Unreleased]`) before it
  opens the prepare pull request, and reruns a failed check whose log is empty
  instead of stopping (#2493). The Release workflow composes the release notes
  in its preflight, before any image or asset is built, and a rerun of its
  publish job replaces the assets an earlier attempt uploaded instead of
  failing on them. Before a GA is prepared, the cut scans the promoted rc's
  data image with the GA rule of ADR 0108 (#2488).

## [0.5.10] - 2026-11-18

### Added

- **`dexaflow compile` accepts `EmptyOperator`, `chain`, `cross_downstream`,
  `Label`, a top-level `Variable` import and `@task.bash`.** These failed with
  an opaque error, so a typical start and end style DAG did not compile.
  `EmptyOperator` compiles to a bash task that runs `true`. `chain` and
  `cross_downstream` wire edges as on Airflow, and an edge `Label` wires its
  edge and drops the text. `from airflow.sdk import Variable` compiles; calling
  `Variable.get` at module level is refused with a message that says to call it
  inside the task. A `@task.bash` function runs in the pod and the command it
  returns runs with bash, rendered with the run context. A list on the left of
  `>>` (`[a, b] >> c`), which raised a `TypeError`, now wires both edges.
  `from airflow.sdk import EmptyOperator` is refused with the right module,
  since Airflow has no such name and the task image could not import it (#2337).

- **Build and queue wait metrics.** `dexaflow_build_info` carries the version,
  commit, Go version and role of every process, so a rollout that left a
  replica on another version shows (#2299). `dexaflow_task_queue_wait_seconds`
  is the wait of each attempt from queued to its first running report, by
  tenant, and `dexaflow_task_oldest_waiting_seconds` the age of the oldest
  attempt still scheduled or queued, by tenant, set by the scheduler leader
  every 15 seconds (#2300). Both feed the start latency alerts.
- **Alert rules and runbooks.** With `metrics.prometheusRule.enabled`, the chart
  now renders a `dexaflow-page` group (schema not ready, no scheduler leader,
  reaper valves open, task queue wait, API 5xx ratio, database pool canceled
  acquires, Redis failures, a disabled resilience backstop) and a
  `dexaflow-ticket` group (leader step-downs, lost attempts, TLS reload
  failures, failed alert dispatches, usage events lag, oldest queued task,
  mixed versions). Every alert links a runbook under Operate, Runbooks, and
  its thresholds are values under `metrics.prometheusRule.thresholds`. The
  schema alert moved from the `dexaflow-schema` group to `dexaflow-page`,
  unchanged otherwise (#2298).
- **Chart value for the attempt credential ceiling.** The chart now has
  `auth.maxAttemptCredentialLifetime` (default `24h`, `0` disables the
  ceiling) and always stamps `LEOFLOW_AUTH_MAX_ATTEMPT_CREDENTIAL_LIFETIME`,
  so the setting no longer needs `extraEnv`. An `extraEnv` entry for the same
  variable still wins, and a value that is not a duration fails the render
  (#955).
- **The audit log records admin writes.** Creating, changing and deleting a
  connection, a variable or a pool, deleting a DAG, clearing its history,
  deleting a run, and a password sign-in while OIDC is off now each write an
  entry (`connection.*`, `variable.*`, `pool.*`, `dag.delete`,
  `dag.history.clear`, `dagrun.delete`, `auth.login`). An entry names the
  resource and the fields the request set, never a secret value (#2228).
- **Redis eviction policy check.** The control plane reads `maxmemory_policy`
  from `INFO memory` at boot and every 30 seconds. A policy other than
  `noeviction`, which lets Redis delete the XCom values of running DAGs under
  memory pressure, logs a warning that names the risk;
  `redis.require_noeviction` (Helm `redis.requireNoEviction`) refuses to boot
  instead. New gauges `dexaflow_redis_eviction_policy_safe`,
  `dexaflow_redis_used_memory_bytes` and `dexaflow_redis_evicted_keys`, and
  two chart alerts with runbooks: `DexaflowRedisEvictingKeys` (page) and
  `DexaflowRedisEvictionPolicyUnsafe` (ticket) (#2354).
- **Grafana dashboard in the chart.** `metrics.grafanaDashboard.enabled`
  installs an overview dashboard as a ConfigMap the Grafana sidecar of
  kube-prometheus-stack loads: scheduler loop and schedule delay, leader
  step-downs, task queue wait and failure ratio, dispatch, API traffic and
  errors, database pool and Redis. The JSON is also in the chart's
  `dashboards/` directory for a manual import, and a test holds every metric
  and label it and the alert rules query to what the server registers (#1577).
- **Executor policy.** `executor.policy.force` in the server's YAML or JSON
  config file sets the runtime class, service account, node selector and
  tolerations of every task pod, whatever the DAG or an admission hook set
  (ADR 0063). It runs after the admission hooks, so neither can undo it, and
  a field it sets does not count against the execution allowlist. Boot fails
  on an invalid policy, on a policy together with warm pools, and on a forced
  service account the allowlist does not list. Without a policy nothing
  changes (#1372).
- **A scheduler standby in split mode.** `split.scheduler.replicaCount: 2` runs
  a leader and a standby that waits on the same leader lock, with a
  PodDisruptionBudget of its own, so the restricted API identity of the split no
  longer costs dispatch failover (ADR 0105). The default stays `1`. Charts
  before 0.5.10 ignored the value; any value other than `1` or `2` now fails the
  render instead of being ignored, so check it before upgrading (#2316).
- **Row level security as a second tenant barrier.** Migration 059 creates a
  tenant policy on every table with a `tenant_id` column, enforced by none
  until `dexaflow-migrate rls on`. With `database.row_level_security: true`
  the server then binds each connection an API request uses to the request's
  tenant, and Postgres hides every other tenant's rows from it even from a
  query that forgets its tenant predicate. The scheduler and other paths
  that serve no single tenant are not bound and read as before. Boot fails
  with the setting on when a table does not enforce its policy or the
  server's role bypasses row level security. `rls status` and `rls off`
  report and undo it (ADR 0104, #2180).
- **Skip-version upgrades are tested and supported.** A new workflow upgrades a
  database seeded at 0.5.0 with 1 million runs and 5 million task instances
  straight to the candidate, weekly and on every release candidate, and checks
  each migration's time, that no index is left invalid, that the schema equals
  a fresh install's and that a DAG runs afterwards. The upgrade guide now
  states the supported range: one `helm upgrade` may go from 0.5.0 or later to
  any 0.5.x or 0.6.x (#2311).

### Changed

- **A Python task's arguments are rendered as Jinja templates, as on Airflow.**
  The literal arguments of a `@task` call and a `PythonOperator`'s `op_args`
  and `op_kwargs` reached the function as written, so
  `op_kwargs={"day": "{{ ds }}"}` passed the text `{{ ds }}`. They are now
  rendered with the run context before the call, inside lists and dicts too,
  and a value that cannot render fails the attempt with the argument named
  (#2447). A literal string that contains `{{` or `{%` and was meant as plain
  text needs a `{% raw %}` block.
- **`ti.xcom_pull` raises for a value Dexaflow does not deliver, and works in
  Python tasks.** A `PythonOperator` or `@task` callable that pulled an
  upstream with `ti.xcom_pull` always got `None`; it now gets the upstream's
  return value, as a provider operator did. A pull of a task that is not an
  upstream, of a custom key, of another DAG, or of an upstream value too large
  for the environment raised nothing and returned `None`; it now raises
  `XComNotDeliveredError` naming the fix (#2452).
- **Common Airflow 3 imports compile, and the rest say what to do (#2451).**
  `import pendulum`, the exceptions in `airflow.exceptions` and
  `airflow.sdk.exceptions`, `TriggerRule`, `BaseSensorOperator`, `BaseHook`,
  `Context`, `ObjectStoragePath` and the other names a DAG file imports for its
  structure or its type hints now compile, as do `op.output` and the pre-3
  modules `airflow.models.dag` and `airflow.hooks.base`. Decorators and
  operators Dexaflow does not run (`@task.virtualenv`, `@task.short_circuit`,
  `@task.sensor`, `ShortCircuitOperator`, `.expand_kwargs` and others), assets,
  timetables, Cosmos and custom operator classes are refused with a message
  that names the construct, the workaround and the tracking issue. A module
  missing from the Python that compiles the DAG is reported as such.
- **Airflow arguments and operators Dexaflow cannot honor are refused at
  compile, no longer dropped (#2448, #2449, #2450).** Refused when set to
  anything but their default, on a task or in `default_args`: `email`,
  `executor_config`, `resources`, `queue`, `executor`, `run_as_user`,
  `weight_rule`, `retry_exponential_backoff`, `max_retry_delay`,
  `retry_policy`, `sla`, `end_date`, `pre_execute`, `post_execute`, `inlets`,
  `outlets`, `on_execute_callback` and `on_skipped_callback`. On the DAG:
  `schedule=timedelta(...)`, `schedule="@continuous"`, `end_date`,
  `on_failure_callback`, `on_success_callback`, `sla_miss_callback`,
  `fail_fast`, `deadline`, `access_control`, `allowed_run_types` and the
  template options (`render_template_as_native_obj`, `user_defined_macros`,
  `user_defined_filters`, `template_searchpath`, `template_undefined`,
  `jinja_environment_kwargs`). Operators: `KubernetesPodOperator` and the
  other pod operators, `DockerOperator`, the human in the loop operators,
  `@task.docker` and `@task.kubernetes`, and a subclass of a provider operator,
  which ran as its parent. Upgrade note: a DAG that compiled before with one
  of these now fails `dexaflow compile` with a message naming the argument and
  what to do instead; it was running without it. A test now walks every
  argument of the pinned Task SDK, so a new one cannot be dropped again.

- **A followed task's log stream no longer waits for Redis on every line.**
  Each log stream now publishes its live-tail lines from a queue of its own,
  up to 256 lines per pipelined Redis round trip, instead of one `PUBLISH`
  inside the receive loop per line. On a local Redis the cost of a line with
  a follower drops from about 48 us to 1.3 us, the same as with nobody
  following; against a managed Redis the gain is larger. The queue is bounded
  (1,024 lines and 1 MiB per stream) and never drops a line. The chart's
  `cluster` profile now also renders `logs.tail.publish: on_demand` when the
  value is unset, so lines are published only while someone follows the
  attempt; `legacy` keeps `always`. See the upgrade notes for 0.5.10. (#2356)
- **Release notes open with what to do before upgrading.** The release body now
  starts with Highlights (when the release has them), Breaking changes and
  Action required, the last two saying "None." when there is nothing, followed
  by a link to the upgrades guide; the per kind lists follow. Three changelog
  kinds feed them: `Highlights`, written for the release, and `Breaking` and
  `Upgrade`, written by the pull request that needs them. A `Breaking` fragment
  also announces an intended API break to the API compatibility check. (#1557)
- **`dexaflow compile` refuses what used to fail at run time or run with other
  semantics.** `ExternalTaskSensor`, `ExternalTaskMarker`,
  `TriggerDagRunOperator` and `LatestOnlyOperator`, subclasses included, need
  the Airflow metadata database a task pod does not have; they compiled and
  failed on their first attempt, and are now refused with what to do instead.
  Any `BaseBranchOperator` subclass is refused as branching whatever its name.
  `depends_on_past=True`, `wait_for_downstream=True` and a `priority_weight`
  other than 1, on a task or in `default_args`, were silently ignored and are
  now refused; their default values still compile. Setup and teardown tasks
  and task groups fail with a message that says what to do instead of an
  opaque `AttributeError` or `cannot import name 'TaskGroup'`. A DAG that
  compiled before and uses one of these needs the change the message names.
- **Cluster install profile for new Helm installs.** A new chart value,
  `profile`, makes a fresh install render buffered dispatch (512 slots, 16
  workers), Kubernetes client QPS 50 / burst 100 with a separate maintenance
  client at 20 / 40, and `GOMEMLIMIT` at 80 percent of the memory limit, the
  defaults the scheduler design assumes (ADR 0031). `helm upgrade` keeps the
  profile of the live release, so releases installed before 0.5.10 keep their
  values; `helm template`, ArgoCD and Flux cannot see the live release and
  render the new profile, so set `profile: legacy` there to keep the earlier
  defaults. Every governed value that is set wins over the profile (#2323).
- **Smaller pod informer caches.** The task pod and warm pod informers now
  store pods without `metadata.managedFields`, which nothing in the control
  plane reads and which is often the largest part of a cached pod, so the
  control plane's memory per task pod drops (#2326).
- **A lighter scheduler tick read.** The tick now reads only the twelve task
  instance columns planning uses, without the server-side sort that spilled to
  disk on large installs, into a result sized from the previous tick. At 200
  active runs of 500 tasks (100,000 task instances) the read takes 140 ms
  instead of 555 ms and allocates 90 MiB instead of 555 MiB per tick. Planning
  decisions do not change (#2325).
- **Weekly chaos run.** The runtime chaos scenarios (a scheduler killed mid-run,
  a task pod deleted, an agent or the control plane killed between the outcome
  record and the report) now run every week against main on a k3d cluster, in
  the Chaos weekly workflow; a failure on main opens the "CI is red on main"
  issue like any other red workflow. Patch reviews cite its last green run
  instead of recording the rows as not run (#2306).
- **Rolling upgrade gate.** Every release candidate now upgrades the previous
  GA chart and images to the candidate on kind with two replicas, a
  PodDisruptionBudget and tasks in flight, and fails when the Service loses
  every ready endpoint, a task fails, a cron run is created twice or the schema
  is not ready on the new version. Pull requests that change the chart, the
  migrations or the server boot path run it too (#2305).
- **A manual trigger at the `max_active_runs` cap is queued instead of refused
  with 409**, as in Airflow
  ([#2426](https://github.com/dexadata/dexaflow/issues/2426)). The run waits in
  `queued` and the scheduler starts it when a slot frees, oldest logical date
  first, so `max_active_runs: 1` works as a serial queue for event driven
  triggers, and `dexaflow deploy --trigger` or a scripted backfill no longer
  fails on a busy DAG. Scheduled creation still stops at the cap, and the
  tenant's `max_runs_per_day` still refuses with 403. A caller that relied on
  the 409 to drop triggers while the DAG was busy now queues them; see
  [the upgrade note](https://dexaflow.dexadata.ai/operate/upgrades/#upgrading-to-0511-a-trigger-at-max_active_runs-is-queued).
- **More unhonored arguments are refused at compile.** `max_active_tis_per_dag`
  and `max_active_tis_per_dagrun` on a task or in `default_args`, and
  `dagrun_timeout` and `max_consecutive_failed_dag_runs` on a DAG, were
  dropped from `dag.json` without a word, so the DAG ran without the cap, the
  timeout or the auto-pause it asked for. `dexaflow compile` now refuses a
  value other than the default, as it does for `depends_on_past` since #2336.
  A DAG that sets one of them stops compiling until it removes it (#2336,
  #2428).
- **`max_active_tasks` set in a `dag.py` is enforced, per DAG run as in Airflow
  3** ([#2427](https://github.com/dexadata/dexaflow/issues/2427)). The compiler
  used to drop it, so a DAG that set it ran without a cap, and the scheduler
  counted the cap across all runs of the DAG, the Airflow 2 meaning. Now each
  run may have that many task instances queued or running at once, and two
  runs each get the full cap. A value that is not a positive integer is refused
  at compile, and so is `concurrency`, the Airflow 2 name Airflow 3 removed,
  with a message naming `max_active_tasks`. The UI and the DAG details API show
  the DAG's own value, or nothing when it sets none, instead of a constant 16.
  A DAG that set either argument needs a compile and a deploy; see
  [the upgrade note](https://dexaflow.dexadata.ai/operate/upgrades/#upgrading-to-0511-max_active_tasks-is-compiled-per-dag-run).
- **A callback in the DAG's `default_args` is honored or refused, no longer
  dropped (#2441).** `on_failure_callback` in `default_args` now arms every task
  that does not set its own, as in Airflow, and runs on the task's final failed
  attempt; `on_failure_callback=None` on a task opts it out. Before, it was
  dropped at compile and never ran. A bash task that inherits it fails the
  compile, since bash leaves no Python to call it: pass
  `on_failure_callback=None` on that task or use an `alerts:` block.
  `on_success_callback` and `on_retry_callback` in `default_args` are refused,
  as they already were on a task. A DAG that compiled before with one of these
  needs the change the message names.

### Fixed

- **`get_current_context()` works inside a task body.** The runtime now sets the
  Task SDK's current context around a `@task` function and an operator's
  `execute()`, as Airflow's task runner does, so a task that calls
  `get_current_context()` instead of taking `**context`, or provider code that
  does, no longer fails with "no context was found".

- **`BigQueryInsertJobOperator`, `GCSToBigQueryOperator` and
  `BigQueryToGCSOperator` work.** They name their job from
  `dag_run.start_date`, which the task context did not carry, so they failed
  before submitting it with "the DAG run has no attribute 'start_date'". The
  context's `dag_run` now carries `start_date`, `run_after` (which
  `WorkflowsCreateWorkflowOperator` reads), `state` and `end_date`, and the
  runtime's tests compare `dag_run` with the pinned Task SDK's `DagRun`, so a
  field a new Task SDK adds is either provided or listed as not provided. The
  error for an attribute Dexaflow does not provide now links the docs section
  that lists them (#2473, #2474).

- **An `EmptyOperator` no longer fails the compile of a DAG whose
  `default_args` set `on_failure_callback`.** In v0.5.10-rc.2 the inherited
  callback was refused on every bash task, and an `EmptyOperator` compiles to
  one, so the common Airflow shape of a callback in `default_args` and an
  `EmptyOperator` start task did not compile. An `EmptyOperator` cannot fail,
  so it now simply does not take the inherited callback. A callback set on the
  `EmptyOperator` itself is still refused, and a `@task.bash` that inherits one
  names the `on_failure_callback=None` opt-out.

- **A task receives the run's data interval.** No run stored
  `data_interval_start` or `data_interval_end`, so every task saw `None` for
  both, and a template such as `WHERE ts >= '{{ data_interval_start }}'`
  rendered the text `None`, while the REST API showed the logical date. A run
  now stores the logical date at both ends, Airflow 3's default for a cron
  schedule, and a run created before the upgrade gets the same values when its
  tasks start (#2446).
- **`trigger_rule` in the DAG's `default_args` is applied (#2448).** A task that
  does not set its own trigger rule now takes the one in `default_args`, as in
  Airflow. Before, it was dropped and every task ran as `all_success`. A
  `start_date` in `default_args` is now the DAG's start date when the DAG sets
  none, and a PythonOperator's or `@task`'s `templates_dict` is carried to the
  task (#2447).

- **Grid duration axis label.** The DAG grid labelled its duration axis with a
  floating point remainder, such as `00:00:08.2.0000000000009095`, whenever the
  longest run had a fractional duration: the Airflow UI hands dayjs a
  fractional number of seconds and prints the remainder of the conversion to
  milliseconds, against Airflow as well. The grid runs view now sends whole
  seconds (at least 1 for a run that started), which the axis prints exactly;
  the run page and the runs list keep the exact duration (#2366).
- **Healthy tasks reaped as `agent_lost` when the API saturates the main
  pool.** Heartbeats are written through the main database pool, which the API
  shares, while with `database.scheduler_max_conns` set the agent-lost reaper
  runs on its own pool: API traffic that held every main connection silenced
  every heartbeat, and the reaper failed healthy attempts as lost. Two fixes
  (#1624). The heartbeat reaper now holds when at least 10 running attempts,
  and at least half of those that heartbeat, go silent in the same window,
  which is the signature of failed heartbeat writes rather than lost agents,
  and keeps holding until fewer than 5 or under a quarter are silent; it
  meters `agent_lost_mass_silence_hold`, reaps anyway after 10 minutes
  (`agent_lost_mass_silence_valve_open`), and the chart's new
  `DexaflowAgentLostReapingHeld` alert pages on both. And the new
  `database.agent_max_conns` (Helm `database.agentMaxConns`, default `0`,
  off) gives the writes that prove a task alive (heartbeats, state reports,
  reschedules) a pool of their own; set it together with
  `database.scheduler_max_conns`.
- **Sign-in rate limits hold across API replicas.** With Redis configured, the
  failed login limit (`auth.login_rate_limit_per_minute`) and the limits of
  token renewal, SSO, CLI device sign-in and the CI token exchange now count
  in Redis, so N API replicas, or the HPA, allow the configured limit and not
  N times it. If Redis fails, each replica falls back to its own count; Lite
  keeps counting in process (#2357).
- **Marking a run failed or success settles its tasks.** `PATCH
  .../dagRuns/{run_id}` with `state=failed` used to change only the run: its
  running task kept running outside `max_active_runs`, `max_active_tasks` and
  every pool, so the next run started beside it, and the tasks not started
  stayed `none`. As in Airflow 3, `failed` now fails the running tasks and
  skips the rest, and `success` sets every unfinished task to success, in the
  same transaction as the run. The running attempt is stopped on its next
  heartbeat, at most 15 seconds later (#2425).
- **A dag.json cannot register a count the database cannot read back.**
  Registration now refuses `max_active_tasks` above 2147483647 and
  `min_idle_workers` above 100, the bound `dexaflow.yaml` already had. A
  larger value, sent as a dag.json instead of through the compiler, made the
  tenant's DAG list fail, and for `min_idle_workers` the warm pool reconcile
  of every tenant, with "out of range for type integer".

### Security

- **The `data` runtime image ships ray 2.60.0.** ray bundles its own copy of
  aiohttp for the runtime-env agent, and 2.60.0 moves it from 3.14.3 to 3.14.4,
  which fixes CVE-2026-128124 and CVE-2026-128126 through CVE-2026-128132
  (aiohttp, published after v0.5.10-rc.5) along with CVE-2026-111064,
  CVE-2026-111066, CVE-2026-123817 and GHSA-2g87-pp6c-29x5, which were accepted
  until now. The site-packages aiohttp that task code imports was already on
  3.14.5.

- **The `data` runtime image ships dnspython 2.9.2 and soupsieve 4.1.** They fix
  CVE-2026-128089 (excessive memory and CPU use in dnspython, pulled in by
  email-validator) and CVE-2026-126190 and CVE-2026-126191 (denial of service
  in soupsieve selector matching and compilation, pulled in by beautifulsoup4).
  The lock is now compiled for Python 3.11.5 or later, so the resolver no longer
  skips releases that require it.

- **Binaries and images are built with Go 1.26.11.** It fixes GO-2026-6859
  (CVE-2026-97054) in `net/http`: when a `MaxBytesReader` limit was exceeded,
  the server set `Connection: close` without synchronization, so a handler
  reading the request body while writing response headers could crash the
  process. The Dexaflow API caps request bodies with `MaxBytesReader`, so the
  fix applies.

## [0.5.9] - 2026-11-06

### Added

- **Deactivate a user through the API.** `PATCH /api/v2/users/{user_id}` with
  `{"is_active": false}` deactivates an account of the caller's tenant, and
  `true` reactivates it; it needs `write:user` (admin). A deactivated user's
  sessions and API tokens stop working at their next request, their token
  renewal is refused and they cannot sign in. Deactivating ends those
  credentials for good: the user's API tokens are revoked, and a session it had
  stays refused after a reactivation, so the user signs in again (migration
  058 adds `users.sessions_valid_after`). The change and a
  `user.deactivate` or `user.activate` audit entry are written in one
  transaction. An admin cannot deactivate their own account, and a user of
  another tenant answers 404. Until now deactivation was a direct database
  change (#960); changing roles and passwords through the API is #2229.
- **`dexaflow init --dbt` scaffolds a DAG with an embedded dbt project.** It
  writes the hybrid shape the dbt guide teaches: a `dag.py` with Python tasks
  around `dbt_group("transform")`, a `dexaflow.yaml` that declares the group
  and installs `dbt-core` and `dbt-duckdb`, and a small duckdb project with
  no `profiles.yml`, so `dexaflow lite` runs it with no warehouse to set up
  (#1002). The same project ships as `examples/dbt_hybrid` (#1003), and the
  Python reference now documents the `dexaflow` authoring package with
  `dbt_group` (#1004).
- **`compile --build` names the base image it resolved.** With `base_image`
  unset, the base depends on the CLI running the build: a release pins its
  own versioned base, a development build takes the moving line. The build
  now prints which one it took and why, or the file `base_image` came from
  (#1255).
- **`dexaflow build` checks the whole workspace first and has `--dry-run`.**
  An invalid `dexaflow.yaml` in any project now fails the run before anything
  is built, instead of after every project before it. `--dry-run` prints each
  dag id with the image it would be built as and stops. A blank registry `url`
  is now treated as no registry, as `deploy` already did (#1121).
- **`pkg/admission`: the dispatch admission hook contract (ADR 0100).** The
  public types of a hook that sees each task attempt after the server's own
  checks and before its agent token is minted, and admits, changes, holds or
  refuses it. The server already runs such hooks and counts their outcomes in
  `dexaflow_dispatch_admission_total{outcome}`; the way to install one (the
  webhook and its configuration, or an embedding server) follows in a later
  release. (#2177)
- **Admission webhook.** Set `execution.admission.webhook.url` (Helm
  `execution.admission.webhook.url`) and every task attempt is sent to your
  endpoint before it gets a credential or a pod. The endpoint admits it,
  changes its node selector, tolerations, priority class, labels or
  annotations, holds it, or refuses it with a reason the task shows. A broken
  endpoint holds attempts (up to 15 minutes) unless
  `execution.admission.fail_open` is on. See
  [Admission hooks](/operate/admission-hooks/). (#2177)
- **Add MCP tools of your own without forking the server.** The new public Go
  package `pkg/mcp` is the core `dexaflow-mcp` is built from: it serves the
  stock tools, resources and prompts, and `mcp.AddTool` registers a tool
  declared with the official MCP Go SDK types. The handler receives the
  control-plane client of the caller (the request's bearer on HTTP, the
  process token on stdio), so an added tool keeps the stock tools' blast
  radius. A new `dexaflow://capabilities` resource reports the server version,
  its transport, which tool groups are on and every tool it serves. The
  `dexaflow-mcp` binary keeps its flags and behavior (#2178).
- **A versioning and support policy.** The new Project, Versioning and support
  page states what a 0.x patch may contain (ADR 0068), that the previous minor
  gets security fixes for 8 weeks after the next minor ships, that a
  deprecated feature is removed no earlier than two minors later and never in
  a patch, and that the names from before the rename keep working with no
  removal date. SECURITY.md and RELEASING.md now say the same. (#1556)
- **`pkg/server` runs the control plane from your own Go program** (ADR 0099,
  #2176). `server.Run(ctx)` behaves exactly as `dexaflow-server`: it mirrors the
  `DEXAFLOW_*` and `LEOFLOW_*` names, reads `DEXAFLOW_CONFIG` and the
  environment, and serves until `ctx` is done; `server.ExitCode` keeps the
  binary's exit codes. The shipped binary is now a thin caller of it. Options
  to replace a component (log sink, XCom backend, authenticator, trusted
  issuer, UI, admission hook) follow in later releases. A program that imports
  the module reports the module version it requires as its version.
- **`server.WithAdmission` installs an admission hook compiled into your own
  binary** (ADR 0099, ADR 0100, #2176, #2177). A program built on `pkg/server`
  registers any number of `pkg/admission` hooks; they run in registration
  order, before the webhook `execution.admission.webhook.url` configures, under
  the same timeout, fail mode, change checks and breaker.
- **`server.WithLogSink` stores task logs with a sink of your own** (ADR 0099,
  #2176). The new public package `pkg/logsink` holds the contract (`Sink`,
  `LogWriter`, `Ref`, `Event` and the optional `LineWriter`, `Resumer` and
  `MarkerSink`); a program built on `pkg/server` passes its sink and the
  `logs.backend` keys are ignored. The sink also serves every read of a task
  log.
- **`server.WithXComBackend` keeps XCom values in a store of your own**
  (ADR 0099, #2176). The new public package `pkg/xcomstore` holds the contract
  (`Backend`, `Entry`, `ErrNotFound` and the optional `BatchBackend`); a
  program built on `pkg/server` passes its backend, which replaces Redis or
  the embedded Postgres store for values while Redis keeps the live log tail.
- **`server.WithUIServer` serves a web UI of your own** (ADR 0099, #2176). A
  program built on `pkg/server` passes a `server.UIServer`, which the server
  mounts in place of the embedded UI, behind the same session check and
  sign-in redirect.
- **`server.WithAuthenticator` and `server.WithTrustedIssuer` plug your own
  sign-in into the control plane** (ADR 0099, #2176). The new public package
  `pkg/authn` holds the contracts (`Authenticator`, `User`, `Credentials`,
  `TrustedIssuer`, `Identity` and their errors). Password sign-in goes to the
  authenticator from options while the sessions Dexaflow mints keep working,
  and the server clears the scope and deploy-audience fields of the users it
  returns. A trusted issuer from options takes the handoff from the origins it
  lists.
- **`server.WithConfigFile` names the config file of a control plane run from
  your own program** (ADR 0099, #2176), in place of `DEXAFLOW_CONFIG`; the
  `DEXAFLOW_*` environment still applies on top of it.

### Changed

- The bundled UI refreshes DAG, run and task-instance state every 5 seconds
  instead of 30 when `ui.autoRefreshIntervalSeconds` is unset. Set it to `30`
  to keep the old cadence; see the upgrade note (#1196).
- **New runs and task instances get time-ordered UUIDv7 keys.** Migration 057
  makes `dexaflow_uuidv7()` the default of `dag_runs.id` and
  `task_instances.id` instead of the random `gen_random_uuid()`. New keys
  append to the end of the primary key index. On a large table Experiment 9
  measured the random key at a third fewer inserts per second, a third more
  WAL per row and a 27% larger index. Existing ids, the column type and the foreign keys are
  unchanged, and the down migration restores the old default. A UUIDv7 id
  carries the millisecond its row was created. (#525, ADR 0098)
- **`pkg/client`: `ClientInterface` and `ClientWithResponsesInterface` gain
  the user update methods.** `PatchUser`, `PatchUserWithBody` and their
  `WithResponse` variants are new methods of the generated interfaces. Code
  that only calls the client is unaffected; a type of your own that implements
  one of these interfaces (a hand-written mock, for example) must add the new
  methods, or embed the interface, to keep compiling. (#960)
- **Every Go package under `pkg/` now follows the public API compatibility rule**
  (ADR 0099, #2176): no breaking change in a patch release, and a removal only
  in a minor after a deprecation of one minor. The API compatibility check runs
  `apidiff` on all of them, not only `pkg/client` and `pkg/dagspec`.
- golang.org/x/crypto moves to v0.58.1-0.20261009181718-2f1f834330b2, the
  first revision that carries the fix for GO-2026-5932 (x/crypto/openpgp).
  Dexaflow does not import that package; the bump keeps the filesystem
  vulnerability scan green.

### Fixed

- An attempt's cached XCom spec no longer outlives the attempt when one of its
  XCom calls was loading the spec at the moment the attempt reported its end:
  the load's result is no longer put back in the cache after the end dropped
  the entry (#1616).
- **A task's `pool` in `dag.py` now reaches the engine** (#2227). The compiler
  dropped it, so on a cluster with pools on every task was admitted against
  `default_pool`, whatever pool it named. `pool` is now captured from the
  operator, from `@task(pool=...)` and from `default_args`, like `pool_slots`.
  Once a DAG is redeployed, its tasks that name a pool are gated by that pool;
  a pool the tenant has not defined does not gate them (under
  `server.pools_read_only` they fall back to `default_pool`). Tasks in
  `default_pool` produce the same `dag.json` as before.
- **`install.sh` installs the MCP server.** The release archive has carried
  `dexaflow-mcp` since the MCP server shipped, but the installer copied only
  the CLI, server and agent, so a `curl | sh` install had no MCP server and
  said nothing about it. It now installs `dexaflow-mcp` (with its
  `leoflow-mcp` link) whenever the archive holds it (#976).
- **The leader-settling gate reads when a sweep started, not when it ended.**
  A pod reconciler sweep whose pod list was taken before a re-acquisition of
  leadership, but which finished after it, could open the reapers' settling
  gate with data from before the new leadership. The sweep is now stamped
  with its start (#917).
- **The OpenAPI spec documents the `503` every protected route can return.**
  Since the control plane answers `503` with `Retry-After` when a credential
  cannot be checked during a store outage, a client generated from the spec
  had no way to model it. Every operation that takes a bearer token now lists
  the shared `AuthUnavailable` response, and `pkg/client` carries it (#1098).
- **GKE Workload Identity behind the task NetworkPolicy: the docs now name
  both metadata addresses** (#1089). The guides told you to re-allow only
  `169.254.169.254/32`, which is what GKE Dataplane V2 needs; a cluster with
  network policy enforcement reaches the metadata server on the node at
  `169.254.169.252` port 988, so tasks there got no token. External secrets,
  the cluster validation guide, the installation guide and the
  `taskNetworkPolicy.allowMetadataEgress` value now list both, each still a
  single host. No chart behavior changed.
- **Task NetworkPolicy on Cilium: the node's own link-local addresses were not
  blocked** (GHSA-38p3-564h-jxp7). On GKE Dataplane V2 the task policy's
  `169.254.0.0/16` block did not cover addresses served by the task pod's own
  node, so a task reached the node's metadata server at `169.254.169.252:988`
  and got a Workload Identity token even with `allowMetadataEgress` empty. GKE
  with Calico was not affected. On Cilium set
  `taskNetworkPolicy.blockPrivateNetworks=true`, which closes that path, and
  re-allow the internal services your DAGs call with
  `taskNetworkPolicy.extraEgress`. The install NOTES now warn when the chart
  sees Cilium and that setting is off; the docs say the same.
- **Clicking a task in the grid opened the task page instead of the task
  instance, so its logs could not be reached** (#2295). The Airflow 3.3 grid
  and graph open a task instance only when the grid summary carries the run's
  `dag_version_number`, which the server did not send, so every click landed
  on the run-less task page, which has no Logs tab. The summaries now carry it,
  the grid runs carry their `dag_versions` (the grid's version markers show
  again), and the DAG details carry `is_favorite`, so the star in the DAG page
  header shows whether the DAG is starred.
- **The docs name the operators that compile but cannot run.**
  `ExternalTaskSensor`, `ExternalTaskMarker`, `TriggerDagRunOperator` and
  `LatestOnlyOperator` need the Airflow metadata database, which a task pod
  does not have, so they fail on their first attempt. The operators page now
  lists them with the error each one raises and a workaround, the DAG
  authoring list of unsupported constructs names `TaskGroup`, and the
  connector compatibility planning note no longer says sensors are rejected.
- **The DAG authoring list of unsupported Airflow constructs is complete and
  current.** It now names `EmptyOperator`, `chain()`, `Label`, setup and
  teardown tasks, a module-level `Variable` import, `@task.bash`,
  `PythonSensor`, `timedelta` operator arguments, timetables and the trigger
  rules Dexaflow refuses, says that `depends_on_past`, `wait_for_downstream`
  and `priority_weight` are ignored today, gives a workaround for each, and
  links the issue that plans its support. It no longer says deferrable
  operators fail at run time (they are refused at compile), that Jinja is
  never rendered (operator template fields are), or that `default_args` is
  ignored (scheduling fields are read from it).

### Security

- **oauthlib 4.0.1 in the data runtime image.** The `py3.11-data` image moves
  oauthlib from 4.0.0 to 4.0.1, which fixes CVE-2026-49272
  (GHSA-3jp2-3mrg-2vxc, HIGH): the device code grant of oauthlib's OAuth 2.0
  provider issued a bearer token for any `device_code` sent with a known
  client ID. The image only uses oauthlib as a client library (through
  requests-oauthlib and databricks-sql-connector) and runs no OAuth provider,
  so DAGs on earlier images were not exposed; the bump keeps the release scan
  of the data image clean. Nothing else in the lock changes.

- **klauspost/compress 1.20.2.** The control plane moves the indirect
  dependency from 1.19.2 to 1.20.2, which fixes GO-2026-6865, a panic on
  two-block frames. The object store log sink reaches the affected zstd and
  huff0 code when it writes and reads task logs.

## [0.5.8] - 2026-11-01

### Added

- **Database pool exhaustion is visible on `/metrics`.** Since readiness got
  its own pool (#1046), a request pool that is fully lent out leaves `/readyz`
  green while every API call queues. The server now exports the pgxpool
  statistics of its main, health and (when `database.scheduler_max_conns` is
  set) scheduler pools, labelled `pool`: `dexaflow_db_pool_acquired_conns`,
  `dexaflow_db_pool_idle_conns`, `dexaflow_db_pool_total_conns`,
  `dexaflow_db_pool_max_conns`, and the counters
  `dexaflow_db_pool_empty_acquires_total` (a caller had to wait for a
  connection), `dexaflow_db_pool_canceled_acquires_total` (a caller gave up)
  and `dexaflow_db_pool_empty_acquire_wait_seconds_total`, each also published
  under its `leoflow_` name (#1049).
- **A disabled credential ceiling shows on `/metrics`, not only in the boot
  log.** A scheduler process now exports
  `dexaflow_resilience_backstop_disabled{config_key="auth.max_attempt_credential_lifetime"}`,
  `1` when it booted with the ceiling disabled and `0` otherwise, so an alert
  can ask whether any replica is running without the backstop for as long as
  it runs. The boot `WARN` also carries a stable
  `event=resilience_backstop_disabled` attribute to match on (#941).
- **Each reaper meters the terminal pods its teardown preserves.** The
  agent-lost, dispatch-lost, orphan-run and pod-lost reapers now record
  `<reaper>_terminal_pod_preserved` (and `start_expired_terminal_pod_preserved`)
  on `dexaflow_scheduler_decisions_total`, once per pod left in place for the
  reconciler because it had already finished, so a climbing preserve rate is a
  series instead of a log search (#933).
- `server.max_request_body_bytes` and `server.max_upload_body_bytes` cap request
  bodies on the API and UI listener, the second on the routes that take a DAG's
  code or spec; a larger body is refused with `413`. Both default to `0`, no
  limit, as before (#1613).
- `logs.tail.replay_budget_bytes` bounds what the `on_demand` live-tail gates of
  all log streams hold for replay together, dropping the held lines of the
  stream silent the longest first; `dexaflow_log_tail_replay_bytes` and
  `dexaflow_log_tail_replay_evictions_total` report what is held and dropped.
  The default, `0`, sets no budget, as before (#1621).
- **A metrics reference page.** `reference/metrics` lists every Prometheus family
  the control plane exports, with its type, labels and meaning, including the 25
  that no page described (the HTTP, XCom, Redis, task duration and cold start
  families among them). The table is generated from the registered collectors
  (`make gen-metrics-reference`), and `go test ./internal/tools/metricsref/` fails
  while the page is stale.
- **An operator can suspend a tenant without touching its DAGs.** With
  `auth.service_token` set, `PUT /api/v2/service/tenants/{tenant}/suspension`
  with `{"mode": "hold", "reason": "..."}` stops new runs for the tenant,
  manual and scheduled: a trigger answers `409` with the reason, and the
  scheduler leaves the tenant's DAGs out. Queued and running work finishes,
  each DAG keeps its own paused flag, and `DELETE` on the same path restores
  exactly what the tenant had. `GET` reads it; every change is audited.
  Migration 052 adds the columns. `drain` and `stop` modes are not applied
  yet. (#2181)
- A public Go package, `pkg/dagspec`, validates a compiled `dag.json` with the
  rules the engine applies at registration (schema, task graph, params,
  placement, resource quantities and schedule), checks it against the tenant
  limits `min_schedule_interval_seconds` and `max_task_pool_slots`, and serves
  the `dag.json` JSON Schema, so a service that registers DAGs through the API
  can refuse a bad one before it sends it (#1877).
- The service API's tenant suspension applies the `drain` and `stop` modes.
  `drain` also dispatches no task of the tenant and starts none of its queued
  runs; `stop` also fails its queued and running task instances, whose attempts
  terminate on their next heartbeat as after a mark failed. Lifting the
  suspension dispatches the tasks left scheduled (#2181).
- **`scheduler.pools.enabled` turns named pools on or off (#2173, ADR 0097).**
  Pools no longer depend on `ui.edition` alone: set the key to `false` to run
  the cluster edition without pools, or to `true` to use them on another
  edition. Unset, it follows the edition as before, so nothing changes for an
  install that does not set it.
- **The database can record one usage event per finished task attempt.**
  With `usage.events.enabled` on, every write that finishes an attempt also
  writes a row to `usage_events` in the same transaction: the tenant, the
  run, the task, the try, the attempt epoch, a revision for a later re-mark,
  the state, the size and the times (ADR 0096). Migration 055 adds the table
  and the trigger; recording is off by default and the scheduler leader
  applies the setting. The service API route that reads the events comes
  next. (#2174)
- **An opt-in liveness check for a stalled scheduler leader (#539).**
  `server.liveness_scheduler_stall` (for example `2m`) makes `/healthz` answer
  `503` while the process leads the scheduler and its loop has not started an
  iteration for that long, so the kubelet restarts the pod and another replica
  takes the lease. A database outage does not trip it. It is `0s` by default,
  which keeps `/healthz` unconditional, and a value under twice the scheduler
  step timeout fails boot.
- **The retention janitor deletes usage events after 30 days.** While
  `usage.events.enabled` is on, events recorded more than
  `retention.usage_events_days` ago (default 30, `0` keeps them) are deleted
  oldest first, in the order the service API serves them, and counted under
  `table="usage_events"` in `dexaflow_retention_rows_deleted_total`.
  Migration 056 adds the row that marks the newest deleted event, so a
  consumer that fell behind is told it lost events. (#2174)
- **The operator service API serves the usage events.**
  `GET /api/v2/service/usage?after=<cursor>&limit=<n>` returns the recorded
  task attempt events of every tenant in an order where a later page never
  brings an event before a cursor already returned, with the attempt and
  revision a consumer dedupes on. It answers `404` while
  `usage.events.enabled` is off and `410` with the oldest complete cursor to a
  consumer that fell behind retention. `dexaflow_usage_events_lag_seconds`
  shows how long a long transaction holds events back. (#2174)
- **Load Experiment 9 measures the primary key order (#525).**
  `test/load/uuid_keys` compares a random UUIDv4 key, the default of every
  table, with a time-ordered UUIDv7 on a table of the width of a task
  instance. At 5 million rows the random key inserts a third slower once its
  index outgrows the cache, writes a third more WAL per row and builds a key
  index 27% larger; `test/load/BASELINE.md` records the numbers. No schema
  changes.
- **Per-tenant usage counters, and a page on reading usage.** With
  `observability.usage_metrics` on (off by default, one series per tenant),
  the scheduler leader exports `dexaflow_task_attempts_total{tenant,state}`
  and `dexaflow_task_slot_seconds_total{tenant}` from the usage events, so
  they and the service API never disagree. The new operate page "Read usage
  per tenant" covers turning recording on, the event key, a consumer loop,
  the lag and the counters. (#2174)

### Changed

- `/readyz` bounds its dependency checks at `server.probe_budget`, which the Helm
  chart renders as `probes.readiness.timeoutSeconds` minus one second, so raising
  the readiness timeout for a slow metadatabase now gives the server the same
  room instead of failing at a fixed 2s. The default timeout of 3 keeps the 2s
  budget (#1050).
- **Messages name Dexaflow and the `DEXAFLOW_*` variables.** `dexaflow setup` prints
  the Dexaflow wordmark and "Dexaflow Lite setup", the `dexaflow lite` banner reads
  "DEXAFLOW LITE", the server and MCP start logs say `dexaflow-server` and
  `dexaflow-mcp`, and every error, warning and API problem detail that names an
  environment variable (`DEXAFLOW_SECRET_KEY`, `DEXAFLOW_AUTH_JWT_SECRET`,
  `DEXAFLOW_CONFIG`, `DEXAFLOW_USERNAME`, `DEXAFLOW_PASSWORD`, the gRPC TLS and
  insecure-secrets switches) gives its current name. The `LEOFLOW_*` names keep
  working; only the text changed. Install examples in the docs and the chart
  README use a `dexaflow` namespace and database.
- **The Helm edition is now called `cluster`.** `ui.edition` accepts `cluster`
  for the Kubernetes edition delivered by the Helm chart, next to `lite` for the
  installable binary. `pro`, the earlier name, keeps working exactly as before
  and means the same thing, so no install has to change. Everything the edition
  turns on (named pools, the OIDC provider, the TLS boot guards on the agent
  channel and the edition badge, which now reads CLUSTER) behaves the same under
  either name. The chart switches to `cluster` in a later release, after every
  supported server accepts it, and `pro` gets a deprecation warning then. The
  documentation now calls the Helm edition Cluster. (#2173)
- **The scheduler reads only the DAGs that may be due on each tick.** It now
  stores when each scheduled DAG is next due, at most an hour ahead, and lists
  the DAGs whose time has come instead of every scheduled DAG, so a tick's read
  grows with the DAGs that are due, not with all of them. Registering a version
  or deleting a run clears the stored time. Migrations 053 and 054 add the
  column and its index; the first tick after the upgrade computes every time.
  New histogram `dexaflow_scheduler_schedule_delay_seconds`: the time from a
  slot to the creation of its run. (#2175)

### Removed

- **The `scheduler_loops`, `replicas` and `task_state_history` tables are
  dropped.** Migration 051 removes them, with their indexes, sequences and the
  `trim_scheduler_loops()` function. They were created for observability and
  audit and no release ever wrote a row to them, so the schema suggested data
  that does not exist; the scheduler tick is measured by
  `dexaflow_scheduler_loop_duration_seconds` and a task instance's attempts
  are in `task_instance_history`. A row someone wrote to them by hand is
  deleted by the upgrade. No release since 0.5.5 touches them, so the previous release keeps
  running against the new schema during a rollout or after a rollback; the
  down migration recreates them for a rollback to 0.5.4 with retention on. See
  [Three unused tables are
  dropped](https://dexaflow.dexadata.ai/operate/upgrades/#three-unused-tables-are-dropped).
  (#1186)
- **The `py3.10` task base image is no longer published.** Python 3.10
  reaches upstream end-of-life in October 2026 and its slim base stops
  receiving OS security updates, so releases cut after 2026-10-31 build no
  `dexaflow-runtime:py3.10` image. `python_version: "3.10"` is now refused by
  `validate`, `compile`, `deploy` and `lite` with a message that names
  `3.11` as the replacement. Tags already published stay pullable, so a
  `base_image` pin to a `py3.10` tag still builds, and `compile` warns that
  the base gets no security updates. The runtime package now requires
  Python 3.11 or later (#1447).

### Fixed

- **Task log reads on S3-compatible stores and canceled requests behave.** A
  store that answers a missing log object with a 404 other than the modeled
  `NoSuchKey` (no body, `NotFound`, or a store-specific code) now reads as "no
  logs" instead of a server error; a missing bucket still fails loudly. A log
  read now runs its object store calls under the request's context, so a
  client that goes away cancels its in-flight GETs, and the server closes the
  GCS client at shutdown (#647).
- **The XCom schema cache is bounded by size, not only by count.** It kept up
  to 256 compiled schemas keyed by their full text, so 256 large schemas could
  hold any amount of control plane memory. It now keys by a hash of the schema
  and keeps the schemas it holds under 8 MiB of schema text, evicting the least
  recently used; a schema larger than that still validates and is not cached
  (#1613).
- Cursor pages of `GET /api/v2/dags/{dag_id}/dagRuns` and `GET /api/v2/eventLogs`
  no longer count the whole filtered list on every page: the cursor carries the
  total its first page counted. Migration 050 adds an index on
  `audit_log (tenant_id, resource_id, occurred_at, id)`, so the event log
  filtered to one DAG no longer reads every entry of the tenant (#1612).
- **A server booting while the last migration finishes no longer stops.** The
  boot gate read the schema version, then checked whether a migrator held its
  lock. A migration of this binary's latest version that finished between the
  two reads left the gate with a stale "dirty at the latest" and no lock, the
  one fatal verdict, so the server exited instead of starting. The gate now
  reads the version again before it gives that verdict.
- A task that asks for a secret right after its dispatch no longer gets a
  "not live" refusal when its instance has not turned `queued` yet: a
  `scheduled` instance now counts as live for a token that carries the attempt
  epoch the dispatch claimed. Tokens without an epoch keep the old rule (#2201).
- `GET /api/v2/dags` and `GET /ui/dags` answer `400` for a `last_dag_run_state`
  that is not a run state (queued, running, success or failed) instead of a
  `500` from the database cast, so a client mistake no longer counts toward the
  5xx alert (#2202).
- **The pod informers no longer reopen their watch every 10 seconds (#1621).**
  The 10 s per-call timeout of the Kubernetes client also cut the long-lived
  watches of the task pod and warm pod informers, so each one reopened its
  watch every 10 s. They now watch through a client of their own with the
  same rate limits and no per-call timeout; the apiserver ends each watch
  after the few minutes the reflector asks for. The informer's attempt
  lookup is indexed instead of filtering every task pod, and the agent's
  attempt spec cache evicts without scanning all of its entries.

### Security

- **pyasn1 0.6.5 in the data runtime image.** The `py3.11-data` image moves
  pyasn1 from 0.6.4 to 0.6.5, which fixes four denial of service findings in
  its decoder (CVE-2026-119194, CVE-2026-119195, CVE-2026-119196 and
  CVE-2026-119197). The release scan of the data image stopped v0.5.8-rc.1 on
  them; nothing else in the lock changes.

- **go-jose is updated to 4.1.6 (CVE-2026-116587), golang.org/x/net to 0.62.0
  (CVE-2026-78661, CVE-2026-97045) and the data runtime image to litellm 1.103
  (CVE-2026-114612).** Earlier go-jose versions could spend
  unbounded time parsing a JWK set that contains RSA keys; the server parses
  the key set it downloads from a configured token issuer, such as an OIDC
  identity provider or a CI provider, before it verifies a token. The
  `py3.11-data` runtime image carried litellm 1.96.2, pulled by the Google
  provider; the advisory is in the litellm proxy, which the image never runs.
  The x/net fixes are in its HTML parser and renderer.
- **The data runtime image is scanned before it is published.** The release
  now scans `dexaflow-runtime:py3.11-data-<tag>` before tagging and signing it,
  and stops on a fixable HIGH or CRITICAL finding in its Python packages or
  the jars they bundle that `.trivyignore.yaml` does not accept. Pull requests
  that change `runtime/data/` or `runtime/Dockerfile` run the same scan. The
  litellm finding of `py3.11-data-v0.5.7` (CVE-2026-114612) is fixed by the
  litellm 1.103 override already on this release. The jackson, guava and aiohttp
  copies that ray 2.59.0 bundles have no fixed ray release yet; they are
  accepted with an expiry, since the image has no JVM and nothing starts ray's
  runtime-env agent (#2247).

## [0.5.7] - 2026-10-27

### Added

- **Structured task placement fields are now validated at DAG registration.**
  Task placement fields (`execution.tolerations`, `execution.affinity`,
  `execution.topology_spread_constraints`, `execution.resource_claims`, and
  `resources.claims`) are now strictly validated when a DAG is registered.
  Malformed keys or invalid types now fail loudly at registration time rather
  than being silently dropped at pod build. (#628)
- **The Helm chart can show a maintenance page while no server pod is ready.**
  Set `ingress.maintenancePage.enabled: true` to deploy a small unprivileged
  nginx (`<release>-maintenance`) that answers with `503`, `Retry-After` and a
  page that reloads by itself, and to point ingress-nginx's `default-backend`
  at it, with `custom-http-errors: "502,504"`. The server's own 503 responses
  still reach clients. The message, an operator note and a status link are
  configurable and rendered escaped. (#1998)
- **A data variant of the task runtime image.** Each release also publishes
  `dexaflow-runtime:py3.11-data-<tag>`, signed and scanned like the base. It is
  the base plus the Airflow providers for Postgres, MySQL, Amazon, Google,
  Databricks, Snowflake, HTTP and common SQL, and dbt with its Postgres,
  Snowflake, BigQuery and Databricks adapters, all pinned with hashes in
  `runtime/data/requirements.txt`. It gives source mode, where a DAG runs on
  the runtime image with no build, a runtime that can reach databases and
  warehouses.
- **Source-mode versions can run on warm workers.** With the new
  `execution.source_mode.warm_pools` (Helm: `execution.sourceMode.warmPools`,
  default `false`) and warm pools on, a source-mode version gets a warm pool:
  the control plane sends its `dag.py` and SHA-256 with each warm assignment,
  and the worker checks it, runs the attempt from it and removes it afterwards.
  The runtime image needs an agent from 0.5.7 or later; a warm worker on an
  older agent is never given a source-mode attempt, which then takes a
  dedicated pod, and is counted in
  `dexaflow_scheduler_decisions_total{decision_type="warm_worker_no_source_delivery"}`
  (ADR 0095). (#2159)

### Changed

- **Expand/contract migration discipline documented and verified in CI.** Schema
  migrations follow an expand/contract sequence per ADR 0090: a release only adds
  nullable or defaulted columns, new tables, or new indexes. Removals, renames,
  and NOT NULL constraints without defaults happen in a contract phase at least
  one minor release later. Helm CI now verifies rollback to the previous release
  against the newer schema to ensure compatibility. (#1994)
- **`helm install` and `helm upgrade` warn when `database.url` points at an
  in-cluster Postgres Service.** The release notes say that a Postgres on
  emptyDir loses every DAG version, run, secret and user when its pod moves,
  and point at the upgrade guide. The backup guide now describes a regular
  restore drill for Lite and for Helm, which the repository also runs every
  week and on each release candidate. (#1995)

### Removed

- **The unused 4.1 MB legacy logo.png and scripts/gen_assets.py were removed from the repository root.**
  Brand logos and icons are now exclusively located under `website/static/assets/`, reducing
  initial checkout size for contributors and CI pipelines. (#1939)

### Fixed

- **Saving a variable, connection or pool no longer fails after its tenant was
  recreated or the database restored under a running server.** The server
  caches each tenant's id; such a write failed with a foreign-key violation
  against `tenants` (SQLSTATE 23503) until a restart. It now drops the stale
  id and retries once. Other queries still need the restart the backup guide
  describes. (#1614)
- **Resource unit calculations now prevent int64 integer overflow on astronomical quantities.**
  When calculating units for quantities near MaxInt64 (such as memory requests in Exabytes
  or large CPU values), the previous division algorithm overflowed into negative values,
  passing the refuse check and erroneously admitting oversized tasks into pool slots. The
  calculation now computes ceilings without intermediate sum overflow and returns math.MaxInt
  when value boundaries are reached. (#1608)
- **Secret scoping in permissive and observe mode now warns when a task declares no secrets.**
  Previously, scope gap detection only flagged strict non-empty subsets, remaining silent
  when a task declared zero secrets. Under `secret_scoping: enforce`, undeclared tasks receive
  zero secrets; the observation phase now emits a warning and audit record with `declared=0`
  so operators can measure their migration backlog before turning on enforcement. That
  warning is recorded once per DAG version and kind on each control plane replica, not on
  every attempt. (#800)
- **DAG list search, sort, tags, and favorites filters are now forwarded and
  evaluated by the server, and `/api/v2/dagTags` serves distinct registered tags.**
  Previously, `/ui/dags` only respected `paused` and `last_dag_run_state`,
  ignoring search substrings, prefixes, order by, tags, and favorites filters,
  and `/api/v2/dagTags` was a static empty stub leaving UI tag filters empty.
  The server now evaluates all DAG filter parameters in database queries,
  sorts by latest run state and start date (DAGs with no run last), and serves
  distinct tenant DAG tags as plain strings, narrowed by `tag_name_pattern` or
  `tag_name_prefix_pattern`. (#1927)
- **The search boxes and filters of the Airflow 3.3 UI now filter the list
  endpoints.** `/api/v2/connections`, `/api/v2/variables`, a DAG's
  `dagRuns`, a run's `taskInstances` and `/api/v2/importErrors` read only
  their paging parameters before, so a search returned the unfiltered page.
  They now apply the `*_pattern` and `*_prefix_pattern` searches (SQL `LIKE`,
  case-insensitive), the run state, type and date bounds, the task instance
  state and pool, and `filename` and `bundle_name` for import errors, in SQL,
  with `total_entries` counting the filtered set. A date bound that is not
  RFC 3339 answers `400`. A run's task instances are now paged by
  `limit`/`offset` (default 100) like every other list, instead of always
  returning the whole run. The "DAG deactivated" banner no longer shows the
  import error of another file. (#1928)
- **Staging GC now sweeps unrecorded orphan PVCs by label and continues on delete errors.**
  When a persistent volume claim was created in Kubernetes but failed to record in the
  metadatabase, the volume was never reclaimed because the collector only read tracked
  runs. The garbage collector now sweeps PVCs carrying the `leoflow.io/staging` label
  whose age exceeds the TTL. In addition, when deleting a PVC fails, the collector logs
  the error, increments the `staging_pvc_delete_error` decision metric, and continues
  reclaiming subsequent volumes instead of halting the entire cycle. The chart's executor
  Role now also grants `list` on `persistentvolumeclaims`; an install that manages its own
  Role must add it, or the sweep of unrecorded claims logs a 403 every cycle. (#1615)
- **A dbt run summary line printed to stderr is no longer mislabeled as ERROR when there are no errors.**
  dbt prints its end-of-run summary (e.g. `Done. PASS=24 WARN=0 ERROR=0 SKIP=0`) to stderr
  in some environments, which caused the log level refiner to label successful tasks as ERROR
  due to the presence of the `ERROR=0` substring. The refiner now recognizes dbt summary patterns,
  coloring runs with `ERROR=0` as info (or warning when warnings are present) instead of forcing
  them to error. (#870)
- **Airflow 3.3 UI actions degrade to 501 or empty collections instead of 404.**
  Actions on the embedded UI screens answered 404 "API route not found" when
  Dexaflow does not serve the underlying feature. Under ADR 0018, unserved writes
  (bulk task instances, delete task instance, bulk variables and connections,
  XCom mutations, and file reparsing) now answer 501 with a descriptive toast
  message, while unserved list reads (upstream asset events and queued asset
  events) answer empty collections (#1926).
- **`dbt parse` now writes into an ephemeral scratch directory instead of polluting the working tree.**
  Compiling a dbt project previously ran `dbt parse` directly in the project directory without
  redirecting outputs, writing `target/` and `logs/` into the user's working tree. The compiler now
  sets `DBT_TARGET_PATH` and `DBT_LOG_PATH` to a temporary directory that is wiped after the manifest
  is read, keeping the author's project tree untouched. (#1060)
- **An empty log view now says when task logs were on ephemeral storage.** With
  `logs.persistence.enabled=false` and `logs.sink.provider=disk`, task logs live in
  the control-plane pod's emptyDir, so a pod restart drops them. For an attempt that
  ran and has no stored log, the log view now adds a warning saying so, instead of
  only "No logs available for this attempt". The chart NOTES warn about this setup
  on a single replica too, and the server logs a startup warning. (#1024)
- **The web UI keeps its session renewed while it is open.** The session expired
  after `auth.jwt.token_ttl_seconds` (one hour by default) with no renewal. The UI
  now renews it every 15 minutes and when its tab is shown again, up to
  `auth.jwt.max_lifetime_seconds`. `POST /api/v2/auth/token/renew` accepts the
  session cookie on same-origin requests and rewrites it. "Generate token" in
  the user menu reports the time the token really has left, the login page says
  when authentication is unavailable instead of "Invalid credentials", the web
  editor sends an expired session to the login page instead of showing an empty
  workspace, and logging in again returns to the page you were on. (#1127)
- An `on_failure_callback` on a provider operator now runs on the final failed attempt; it compiled but never fired (#484). The runtime reads it from the task in `dag.py`, so DAGs compiled by an older CLI need a new compile and deploy.
- **The platform resource defaults now fill each dimension a task leaves
  empty.** `executor.defaults.resources.cpu` and `.memory` used to apply only
  to a task that declared no `resources` at all, so a task that set only an
  `ephemeral_storage` limit, or only cpu, ran with no request or limit on the
  rest and could land in BestEffort. The dispatcher now fills each of cpu,
  memory and ephemeral storage that a task sets neither a request nor a limit
  for, and leaves a dimension the task sets at all to the task. Tasks that
  declare part of their resources on a cluster with these defaults request
  more after the upgrade: see the 0.5.7 upgrade note. (#802)
- **The CLI says when the saved session expired.** A command whose saved
  token had already expired, unused past its lifetime or renewed up to the
  session's max lifetime, failed with a bare `server returned 401`, though the
  CLI holds the token's expiry. It now adds `hint: the saved session expired at
  <time>` with the `dexaflow auth login --server <server>` line to run. The
  chart's `auth.tokenTtlSeconds` comment no longer says it sets the agent token
  lifetime: task agents use their own per-attempt lifetime. (#1127)
- **`dexaflow compile` parses `dag.py` on the declared `python_version`.** The
  parser executes `dag.py`, and it ran on whatever interpreter `dexaflow setup`
  found, so a project declaring `python_version: "3.13"` on a host whose setup
  picked 3.11 got a `SyntaxError` for 3.12+ syntax (`type X[T] = ...`) that the
  cluster runs fine. When the setup parser is older than the declared minor and
  that minor is installed, `compile` and `validate --parse` now parse on it. If
  `dag.py` imports a module installed only for the setup interpreter, the parse
  runs once more there and keeps that result, with a warning naming the module
  and both interpreters. A custom `parser_cmd` of any other shape runs as
  configured. (#1095)
- **A plain `dexaflow lite` after `dexaflow lite restore` starts the restored
  data on a host with Docker.** The restore pins the install to the managed
  Postgres it replayed into, and `--postgres auto` follows that pin instead of
  starting an empty Docker Postgres. An explicit `--postgres docker` or
  `--postgres managed` pins the install the same way; installs without a pin
  keep the old auto rule (ADR 0094). (#1997)
- **A cleared and re-run run keeps its staging volume.** When a run succeeded, GC
  freed its staging PVC and marked the volume deleted. Clearing and re-running the
  run recreated the same PVC, but the volume stayed marked deleted, so the
  unrecorded staging sweep added in this release (#1615) took the live claim for an
  orphan and deleted it 24 hours after it was created, while the run could still be
  using it. Recording the volume again now marks it active with a fresh creation
  time. (#1615)
- **An `@every` schedule with `catchup: false` runs once per interval again.**
  Since 0.5.5 a DAG on `@every 1h` with catchup off, the default, got a new run
  on every scheduler tick, held back only by `max_active_runs`. Its slots are
  now the steps of the interval after the last run (or the start_date), and the
  scheduler creates the latest one that is due, as it does for a cron
  expression. (#2187)

## [0.5.6] - 2026-10-23

### Added

- **A Pro release tells a replaced database from a fresh one, and can migrate
  itself on boot.** The migration Job now records an installation id in the
  database (migration 049) and in a `<release>-installation` ConfigMap it
  creates itself, running as its own `<release>-migrate` ServiceAccount with a
  Role on that ConfigMap. A database that was emptied, restored from another
  installation or repointed (another id, none, or no schema) is no longer
  migrated into an empty, healthy control plane: the Job fails with exit code
  8, a booting server waits not ready with `database replaced` on `/readyz` and
  in `dexaflow_schema_ready`, and a server that was serving exits with code 3
  so no cache outlives the old database. Restore the right database, or accept
  this one once by setting the new `installation.id` value (to the id it
  carries, or to a new id for an emptied one). The upgrade to 0.5.6 records an
  id for the existing installation once. New `migrations.onBoot` (default
  `false`) lets the `all` role, or the scheduler in split mode, apply the
  embedded migrations at boot when the schema is absent or behind, never on a
  replaced, dirty or ahead schema (#1846, ADR 0090).
- **The bootstrap admin and the insecure-secrets escape hatch are config keys.**
  `dexaflow-server` read `LEOFLOW_BOOTSTRAP_EMAIL`,
  `LEOFLOW_BOOTSTRAP_PASSWORD`, `LEOFLOW_BOOTSTRAP_PASSWORD_HASH` and
  `LEOFLOW_AGENT_ALLOW_INSECURE_SECRETS` straight from the environment. They
  now load with the rest of the configuration as `bootstrap.email`,
  `bootstrap.password`, `bootstrap.password_hash` and
  `agent.allow_insecure_secrets`, from the config file or from
  `DEXAFLOW_*` and `LEOFLOW_*` alike, and are listed in the
  [configuration reference](/reference/configuration/). Defaults and meanings
  are unchanged: no bootstrap admin without a credential, and the escape hatch
  turns on only for the exact value `true`. With a credential set, boot now
  fails on a password hash that is not bcrypt, a password longer than the 72
  bytes bcrypt accepts, and an email with a space or a control character; the
  credentials are redacted when the configuration is formatted or logged.
  (#1952)

### Changed

- **A Pro control plane waiting for its schema names this release's own
  recovery command.** The reason on `/readyz` and in the boot log said
  `helm upgrade <release> ... -n <namespace> --version <chart version>
  --reuse-values` with placeholders, and offered `dexaflow db migrate` for
  Lite on a Helm install. The chart now passes the release name, namespace,
  chart version, `migrations.enabled` and the migrate image to the pods
  (`LEOFLOW_HELM_*`), so the reason reads `helm upgrade dexaflow
  oci://ghcr.io/dexadata/charts/dexaflow -n dexaflow --version 0.5.6
  --reuse-values` for that release; with `migrations.enabled: false`, which
  runs no Job, it names your own migration step and the `dexaflow-migrate`
  image tag instead, and on Lite it names `dexaflow db migrate`. A pod that
  was already serving logs the same command when its readiness finds the
  schema absent or behind. A new operate page, database lost, restored or
  repointed, says what the release reports and what to run in each case, on
  Helm and on Lite, and the interrupted-migration table of the upgrade guide
  gains its missing 047 row (#1846, #1619, ADR 0090).

### Fixed

- **A task is no longer failed as `dispatch_failed` by a second Kubernetes API
  blip.** After one blip (a 503 while an apiserver restarts), a task that then
  waited on ResourceQuota backpressure, or had a create rejected, kept the
  start of that outage, so the next blip, 15 minutes or more later, failed it
  at once as `dispatch_failed` with its retries spent, although the API had
  answered every create in between. The 15-minute unavailable window now
  counts only consecutive unavailable answers: a create the API answers ends
  the outage, and the next blip starts a new window.

- **The bootstrap admin can no longer be left without the admin role.** Startup
  created the admin user and granted it the admin role in two separate steps, so
  a server killed between them left an admin that could log in but had no role.
  Every later boot only reset the admin's password and returned, so the admin
  stayed role-less with no way to recover short of editing the database. The
  create and the grant now run in one transaction, and every boot (including one
  that loses a concurrent create to another replica) also grants the admin role
  of the admin's own tenant when it is missing, which repairs an admin left in
  that state by an earlier release. (#513)
- **A task failed as `dispatch_failed` no longer spends the user's retries.**
  Once the dispatch budget ran out, the planner moved the failed task to
  `up_for_retry` and dispatched it again on a new try, so an infrastructure
  failure consumed `retries` and each retry started a fresh dispatch budget.
  `dispatch_failed` is now terminal, on the synchronous path and in the
  buffered dispatch workers, as ADR 0031 and ADR 0051 describe it; a clear
  restores the retry budget as usual.
- **A binary upgrade now refreshes the compose Lite writes under
  `~/.dexaflow`.** A binary-only install wrote `docker-compose.yaml` once, on
  its first `dexaflow lite`, and every later binary kept starting that first
  definition, so a change to the shipped compose never reached an upgraded
  install. Lite now records a checksum beside the file and, on each start,
  replaces a file nobody edited and prints `↻ refreshed the managed compose
  (binary upgrade)`. A file the operator edited is kept: the new compose is
  written beside it as `docker-compose.yaml.new` with a one-time warning. A
  file from a binary that predates the checksum is kept the same way unless it
  already equals the shipped compose. `~/.leoflow` installs behave the same.
  (#981)
- **An authentication outage now tells clients how long to wait.** The `503
  authentication temporarily unavailable` answers, given when the user store
  (or a trusted issuer's keys) could not be reached to check a credential, carry
  `Retry-After: 5`: on any protected route, on `POST /auth/token`, on `POST
  /api/v2/auth/token/renew` and on the trusted-issuer handoff. Without it a
  client had no number to back off on and retried at once, against the
  dependency that was already down. A `401` still carries none. The CLI's
  transparent token renewal honors it: on a `503` with a `Retry-After` of at
  most 10 seconds it waits that long and renews once more, and otherwise goes
  ahead with the current token as before. (#1100)
- **`dexaflow lite restore` works on a new machine right after `dexaflow
  setup`.** The restore replayed its dump with the managed `psql`, which only
  the first `dexaflow lite` downloads and initializes, so on a fresh install it
  failed with `managed psql not found`; and the overwrite guard refused any
  non-empty `~/.dexaflow`, which `dexaflow setup` always leaves, so it also
  needed `--force`. The restore now provisions the managed Postgres through the
  same path `dexaflow lite` uses, creates the Lite database, logs each phase
  (decoding the manifest, provisioning Postgres, applying the dump, restoring
  the workspace) and stops the cluster again when it started it. The guard now
  refuses only a home that holds a datastore (the managed `pgdata`, or a Docker
  datastore a Lite run used). On a host where Docker runs, the closing line
  says to start with `dexaflow lite --postgres managed`, since the archive
  holds a managed datastore. (#154)
- **The UI shows an outage page instead of the sign-in page when the database
  is down.** When the control plane could not reach its user store to check a
  browser's session, the UI gate sent the browser to `/api/v2/auth/login`,
  whose sign-in failed for the same reason, with nothing saying why. It now
  answers `503` with `Retry-After`, `Cache-Control: no-store` and a static
  page saying Dexaflow is temporarily unavailable and to reload in a few
  seconds. The page carries no app, no script and no data, and the session
  cookie is kept, so reloading after the outage opens the UI. The gate tells an
  unreachable store apart from a missing or invalid session with the same rule
  the API uses since #1097, and still serves the UI only for a session it
  verified: no session or an invalid one is sent to sign in as before. The
  sign-in page itself no longer reads an outage as a wrong password: when
  `POST /auth/token` answers `503` it says sign-in is temporarily unavailable
  and to try again shortly, instead of "Invalid credentials" (a `401` still
  says "Invalid credentials"). (#1099)
- **A short Kubernetes API outage no longer fails the tasks due during it**
  (#1606). A pod create that failed with a 503, a 504, a 500 (such as a
  fail-closed admission webhook that is down), a connection refused or reset,
  or the client deadline spent one of the six dispatch attempts, so an outage
  longer than about 2m35s (a managed control plane upgrade, an etcd leader
  change) failed every task due in it as `dispatch_failed`. Those failures no
  longer count: the task is re-offered with a hold that grows from 5 seconds
  to 1 minute, and fails as `dispatch_failed: Kubernetes API unavailable for
  <duration>` only after 15 minutes. Requests the apiserver refused (400, a
  403 that is not quota, 404, 422) keep the six attempts. Migration 048 adds
  the nullable `task_instances.dispatch_unavailable_since` column (catalog
  only); see the 0.5.6 upgrade notes. ADR 0093 records the decision.
- **Ctrl-C during `dexaflow compile --build` no longer leaves the generated
  Dockerfile and a merged `.dockerignore` in the project.** The CLI had no
  signal handler, so Ctrl-C or SIGTERM during a `docker build` ended it before
  its cleanups ran. It now catches the first Ctrl-C or SIGTERM: the build tool
  is interrupted (and killed if it has not exited 10 seconds later), the
  generated `.leoflow.generated.Dockerfile` is removed, the `.dockerignore` is
  restored, and the command exits with code `130`. A second Ctrl-C ends the CLI
  at once. Commands with their own Ctrl-C handling (`lite`, `deploy --watch`,
  `runs --follow`) behave as before. (#1061)
- **`dexaflow db reset` no longer drops Lite's database while
  `DEXAFLOW_DATABASE_URL` names another one.** When port 5432 was taken,
  `dexaflow lite` suggested `--no-up` with your own `LEOFLOW_DATABASE_URL`, but
  Lite always ran on its own database, and `db reset --yes` dropped Lite's
  `leoflow_dev` while the operator believed it acted on the database they had
  named. Lite owns its database and does not run on another one: the message now
  says so and offers `--postgres managed`, `db reset` refuses and drops nothing
  while `DEXAFLOW_DATABASE_URL` or `LEOFLOW_DATABASE_URL` names a different host,
  port or database, and its confirmation names the database it drops. An
  exported `DEXAFLOW_DATABASE_URL` no longer reaches the Lite server (where it
  beat Lite's own URL), and `dexaflow lite` and `dexaflow lite backup` print a
  note when the variable names another database. (#1185)
- **`dexaflow lite` no longer fails with a raw docker usage error when the
  Docker Compose v2 plugin is missing.** The default `--postgres auto` checked
  only that the Docker daemon answered, then started the Docker Postgres with
  `docker compose`, which a docker CLI without the plugin rejects with
  `unknown shorthand flag: 'f' in -f` and its usage text. Lite now probes
  `docker compose version` as well: without the plugin, auto uses the managed
  Postgres, as it does when the daemon does not answer, and says why, and an
  explicit `--postgres docker` stops with what to do (install the Compose v2
  plugin, or use `--postgres managed`). (#759)
- **The Helm migration Job says what is wrong, and stops retrying what a retry
  cannot fix.** A fresh install against a database that did not exist failed
  with `Job Failed. failed: 4/1`, and the pod log held only the raw driver
  error (`pq: database "x" does not exist`). The `dexaflow-migrate` image now
  runs Dexaflow's own wrapper over the golang-migrate library, on pgx like the
  control plane, and its log names the cause and the value to change: a
  missing database (`database "x" does not exist on host:5432. Dexaflow does
  not create the database ...`, with the `CREATE DATABASE` line), a refused
  user or password, an unusable `database.url`, a `sslrootcert` file that is
  not mounted (checked before connecting, naming `database.caConfigMap`), a
  dirty schema (pointing at the interrupted-migration runbook), and a server
  not reachable yet. The driver's own error follows on a second line. Each
  failure a retry cannot fix exits with a code of its own, and on Kubernetes
  1.31 or newer the Job's new `podFailurePolicy` fails it on the first pod
  instead of spending `backoffLimit`; on older clusters the Job retries as
  before. A `database.url` with `sslrootcert=system`, which started the server
  but failed the old Job, now migrates too. The image keeps the golang-migrate
  CLI's `up`, `version`, `force N` and `goto N` with the same flags, so the
  Job's arguments and the upgrade guide's recovery steps are unchanged (#1020).
- **A Pro control plane whose database lost its schema waits, not ready,
  instead of crash-looping.** When the schema was absent or behind at boot
  (an `emptyDir` Postgres moved to another node, a restore into a fresh
  instance, a changed `database.url`), the server exited and the pods sat in
  `CrashLoopBackOff` until someone ran `helm upgrade`. The server now stays
  up: `/healthz` answers 200, `/readyz` answers 503 with the reason
  (`schema absent`, `schema behind v40, requires v46`, `schema dirty at vN`)
  and what to run, and every other request is a 503, so nothing is written
  before the schema is current. It logs one line per change of reason, checks
  again every 1 to 30 seconds, and starts serving without a restart once the
  migration Job or `dexaflow db migrate` has run. A schema dirty at the
  version the binary requires still stops boot. New metrics
  `dexaflow_schema_ready{reason}` and `dexaflow_schema_wait_seconds`, and an
  optional chart alert (`metrics.prometheusRule.enabled`) when a pod has
  waited 5 minutes (#1842, ADR 0090).
- **A clear that re-opens a run while the scheduler is finalizing it is no
  longer overwritten.** The tick reads every active run, then advances them in
  turn, and the write that moves a finished run to `success` or `failed` had no
  guard on the state the tick had read. A clear landing in between, while the
  tick was dispatching another run's tasks, was overwritten: the run showed
  `success` or `failed` over task instances reset to `none`, its cleared tasks
  never ran, and a `failed` finalize could send an on-failure alert for a
  failure the clear had already dismissed. The finalize now only moves a run
  still in the state the tick read, and a run that moved on is left alone and
  not alerted on. (#2047)
- **The api role no longer reports the scheduler healthy because of another
  install's leader on the same Postgres server.** In the split api role,
  `/api/v2/monitor/health` looks for the scheduler leadership lock in
  `pg_locks`, which lists the locks of every database on the server. A
  scheduler leading another Dexaflow install whose database lives on the same
  server counted as this install's leader, so a stopped scheduler showed as
  healthy. The check now counts only a lock held in this install's database.
  Leader election itself was not affected. (#2049)
- **`dexaflow lite --postgres managed` names the libraries a bare host is
  missing, and how to install them.** The managed Postgres links libxml2,
  Kerberos, OpenSSL 3, zstd and lz4 from the host. On a fresh Ubuntu 24.04
  (no libxml2, no Kerberos) or 22.04 (no libxml2) it stopped with `it needs
  system libraries (ICU, Kerberos) that are missing here` and suggested
  `apt-get install libicu-dev libgssapi-krb5-2`, which left libxml2 missing, so
  the managed Postgres looked unusable on Ubuntu 24.04 whatever ICU was
  installed. It now lists each missing library (`system libraries are missing:
  libgssapi_krb5.so.2, libxml2.so.2`) and, on Debian, Ubuntu and Alpine, the
  command that installs them (`sudo apt-get install -y libgssapi-krb5-2
  libxml2`); after it, Lite starts. The glibc build does not use ICU, so the
  host's ICU release never mattered. A new CI gate boots Lite on bare Ubuntu
  22.04 and 24.04 containers. (#279)

## [0.5.5] - 2026-10-22

### Added

- **API tokens can be turned off.** `auth.api_tokens.disabled` (Helm
  `auth.apiTokens.disabled`, `false` by default) set to `true` stops serving
  `/api/v2/apiTokens` and the API tokens screen, and refuses every `dxf_`
  token with `401`, one created before included. It is for a platform in
  front of Dexaflow that decides at each sign-in who may reach it, so no
  Dexaflow credential outlives that decision; deploys go through CI OIDC or
  the trusted issuer's deploy audience instead (#2056).

- **Fuzz targets for the parsers of untrusted input.** `dexaflow.yaml`, `dag.json`
  and its schedule, the scheduler's slot planning, the agent's bearer token and
  termination message, and the API's cursor and paging parameters now have
  native Go fuzz targets. `make test` replays their seeds and committed failing
  inputs; `make fuzz` and a nightly Fuzz workflow run them open-ended. (#1571)
- **Deploys through the trusted issuer only.** With
  `auth.trusted_issuer.deploy_audience` (Helm:
  `auth.trustedIssuer.deployAudience`) set, registering a DAG version, its dry
  run, setting the current version and deleting a DAG accept only a bearer the
  trusted issuer minted for that audience alone with the `dexaflow:deploy`
  scope, on top of the role check. A UI session, a password login, an API token (deploy-scoped ones
  included) and a bearer of another audience get `403` with a detail saying
  deploys go through the issuer, and `dexaflow deploy` explains it. The audience
  must differ from `audience` and every `bearer_audiences` entry, or the server
  refuses to start. Reads and run control are unchanged; empty (the default)
  changes nothing. (#1773)
- **`dexaflow deploy` in source mode, with no build.** A target in
  `dexaflow.workspace.yaml` or in the CLI config file may set
  `source_mode_image` (`dexaflow target add --source-mode-image`), and an
  operator can advertise the cluster's own runtime image with the Helm value
  `deploy.defaults.sourceMode` (server key `deploy.defaults.source_mode`,
  `DEXAFLOW_DEPLOY_DEFAULTS_SOURCE_MODE`, which requires source mode on), served
  as `source_mode_image` on `GET /api/v2/deployDefaults`. The target wins over
  the workspace defaults, which win over the cluster; the cluster's image
  applies only when no local source set a registry, a local image that
  differs from the cluster's is refused naming both, and
  `source_mode_image: none` or `--no-source-mode` (on `deploy` and `status`)
  builds instead. The server refuses `deploy.defaults.source_mode_image` at
  boot. The deploy prints where the image came from. With one set, `dexaflow deploy <dag_id>`
  compiles `dag.json` with exactly that image, checks that it carries
  `source` of at most 131072 bytes, and registers it with no build, no push
  and no registry, under a content label that hashes the runtime image;
  `--plan` and `--watch` work too. A DAG that needs a build (a
  `requirements.txt`, a `Dockerfile`, other Python modules or packages beside
  `dag.py`, or `dependencies`, `connectors`, `system_packages`,
  `include_paths`, `base_image`, `build.dockerfile`, a `build.context` other
  than `.` or dbt in `dexaflow.yaml`) is refused with every reason, before
  any network call when the setting is local; other files a build would have
  copied get a warning; `--dockerfile` is refused, and an image not pinned by
  a full digest or not a valid reference is refused too. Every request the
  CLI sends to a control plane, from any command, now carries
  `User-Agent: dexaflow-cli/<version>`, and `X-Dexaflow-CI: true` when `CI`,
  `GITHUB_ACTIONS` or `GITLAB_CI` is set, and `deploy` prints any `links`
  object (`http` and `https` only) and `checks` list a server or a platform
  in front of it adds to the register or dry run answer, without control or
  format characters (also in `--output json`). `pkg/client.DeployDefaults` gains `SourceModeImage`
  (#1772).
- **`dexaflow deploy` checks what the task pods will run as, before the
  build.** The register dry run now reports, in a new `task_pods` field,
  whether the server runs task pods as non-root and, for each ServiceAccount
  a task pod would run as, whether it exists in the task namespace and how
  many `imagePullSecrets` it carries. A ServiceAccount that does not exist,
  or whose name is not a valid ServiceAccount name, stops the deploy, naming
  its tasks and the fix; one with no pull secret is a note. When the project
  builds from its own Dockerfile, the deploy reads the `USER` its final
  stage ends with, as BuildKit reads the file (heredoc bodies are content,
  and the `escape` parser directive is honored): on a server that runs task
  pods as non-root, root or a user name stops the deploy and names a numeric
  non-root id such as `USER 65532:65532`. Both used to fail only when a task
  pod started. An older server reports nothing, and root or a name is then a
  note. (#1889)
- **`macros` and `logical_date` in the task context.** Templates and `@task`
  functions can use `{{ macros.ds_add(ds, 1) }}`, `macros.ds_format`,
  `macros.datetime` and the rest of the Task SDK's macros, and `{{ logical_date }}`,
  the run's logical date as a timezone-aware datetime (`None` on a run without
  one). Before, `macros` raised `UndefinedError` and `logical_date` rendered as
  an empty string (#1843).
- **The local daemon builder pushes several platforms with docker buildx,
  podman and nerdctl, and takes the digest from its own push.** With buildx,
  docker builds and pushes in one `docker buildx build --push --metadata-file`;
  podman builds several platforms into a manifest list and pushes it with
  `podman manifest push --all --digestfile`; nerdctl pushes with
  `--all-platforms`. The digest a deploy registers is the one the tool reports
  for the push (the metadata file, the digest file, the last line of
  `docker push`), so another push of the same tag right after cannot change
  which image is registered, and a multi-platform push is checked in the
  registry at that digest. A tool that reports no digest (nerdctl) is read at
  the tag, as before, with a note. (#1885)
- **The cluster advertises its remote builder, task service account and warm
  pools to `dexaflow deploy`.** `deploy.defaults.remote_builder.cloud_build.*`
  (Helm: `deploy.defaults.remoteBuilder.cloudBuild.*`) names the Cloud Build
  remote builder a deploy and `build --push` use when the project, its target
  and its workspace name none; the `builder:` line says it came from the
  cluster. `deploy.defaults.task_service_account` and `deploy.defaults.warm_pools`
  (Helm: `taskServiceAccount`, `warmPools`), off by default, serve the server's
  own `executor.task_service_account` and warm pool settings, and the deploy
  prints which ServiceAccount tasks that set none run as and how many idle
  warm workers the DAG gets, from its own `min_idle_workers` or the cluster's,
  capped at the pool size. Neither is written into `dag.json`. The fields are
  added to `GET /api/v2/deployDefaults` (`remote_builder`,
  `task_service_account`, `warm_pools`); an older CLI ignores them and a new
  CLI deploys as before against a server that does not send them. The server
  and the chart refuse an unusable remote builder, and the service account
  switch without a task ServiceAccount, at boot and at render. (#1890)
- **Build args, build secrets and a private package index in
  `dexaflow.yaml`.** `build.args` reach the `ARG` lines of your own
  Dockerfile on every builder. `build.secrets` (`{id, env}`) reach its
  `RUN --mount=type=secret` lines as `--secret id=<id>,env=<variable>`, so
  the value is read from the environment and never lands in the command
  line, the build log, `dag.json` or a layer. `build.package_index`
  (`url`, `username_env`, `password_env`) replaces PyPI for uv on the
  daemonless path and for the generated Dockerfile's `pip install`, which
  mounts it as a build secret. Args and the index URL are part of the
  content label. A build with secrets or a package index runs on your
  machine, never on Cloud Build. (#1884)
- **CI recipes for Argo Workflows, Tekton, Jenkins, buildah and kaniko.** The
  CI/CD page shows how to run the script `dexaflow ci init generic` writes in
  the `dexaflow-cli` image on Argo Workflows (a `WorkflowTemplate`), Tekton (a
  `Task` and its `TaskRun`) and Jenkins (a `Jenkinsfile` on the Kubernetes
  plugin, comparing with the last successful build), and how to build a DAG
  that needs a real image build in the cluster: `--builder buildah` with the
  Dockerfile the CLI generates, or kaniko for a project that ships its own
  Dockerfile, registered with `dexaflow push --image` at the digest kaniko
  pushed. A test parses every recipe and its shell steps. (#1887)
- **`dexaflow registry login` signs in to GHCR, Docker Hub and any registry
  no cloud owns without docker.** For `ghcr.io` it exchanges the `gh` CLI's
  session; otherwise it takes `--username` and a token on stdin
  (`--password-stdin`). The credential is checked with the registry, then
  stored in the docker config or its `credsStore`/`credHelpers` helper, where
  the CLI's registry client and docker, podman and nerdctl read it. The
  deploy preflight, `dexaflow doctor`, `promote` and a refused push now name
  it instead of `docker login` for those registries. (#1891)
- **API tokens are listed and revoked in the UI.** **User > API tokens** shows
  the tokens `dexaflow auth tokens list` shows (name, scope, owner, created,
  expires, last used, never the token) and revokes one after a confirmation,
  through the same `GET` and `DELETE /api/v2/apiTokens` routes and role checks:
  a user sees and revokes its own tokens, an admin (`write:user`) those of its
  tenant, and nobody a token of another tenant. A revoke is audited as
  `api_token.revoke`. The screen is served at `/dexaflow/api-tokens` and reaches
  the UI's menu as an external view of a built-in `dexaflow` plugin in
  `GET /api/v2/plugins`, which listed no plugin before. (#1886)
- **More of the Airflow task context, checked against the Task SDK.** Templates,
  `@task` functions and operators now get `ds_nodash`, `ts_nodash`,
  `ts_nodash_with_tz`, `task_instance_key_str`, `try_number`, `task`, `dag`, and
  a `dag_run` with `conf`, `run_id`, `run_type`, `logical_date` and the data
  interval, where it was `None`. An `on_failure_callback` gets the error as
  `context["exception"]`. `BashOperator(params=...)` and `@task(params=...)`
  now reach `{{ params.x }}`, layered like an operator's params. An attribute
  Dexaflow does not provide raises an error that names it. A test compares the
  context with the pinned Task SDK, so an upgrade that adds a key fails until it
  is provided or listed with a reason (#1843). A `@task` parameter named after
  one of the new keys, such as `task` or `dag`, now receives it, as on Airflow.
- **The release checklist measures a code-only deploy and the warm-up after
  it.** `go run ./test/load/deploy_p50` drives the real `dexaflow deploy`:
  it scaffolds a project with pinned dependencies, deploys it once cold, then
  times deploys that each change only `dag.py`, fails when one of them does
  not take the `code-layer` path, and prints the p50 against the 30 s target
  with the registry requests of each deploy. `--local-registry` measures with
  an in-memory loopback registry and no container daemon; `--warm` also times,
  on a cluster with warm pools on, the first Ready warm worker of each new
  version and its image pull. Rows I1 and I2 of
  `test/release/perf-reliability-checklist.md` run it, and
  `test/load/BASELINE.md` records a p50 of 0.33 s with 34 registry requests
  per deploy on the loopback (#1892).
- **The Helm chart can run an in-cluster image builder.** `builder.enabled`
  deploys rootless BuildKit in a namespace of its own (`builder.namespace`,
  which the chart refuses to share with the release or the task namespace):
  one pod running as uid 1000, not privileged, with every capability dropped
  but the two `newuidmap` needs and a read-only root filesystem. It listens
  on a unix socket only, so it has no port and no Service; a client reaches
  it with `buildctl --addr kube-pod://...` over `kubectl exec`, which a Role
  in that namespace allows for `builder.subjects` only. The ServiceAccount
  mounts no token, and a NetworkPolicy, on by default with the builder,
  denies ingress and the cloud metadata range. Off by default, so nothing
  changes for an existing install.
- **CI pipelines can deploy without a stored token.** A control plane can now
  trust CI providers (GitHub Actions, GitLab CI, Google Cloud Build, or any
  other OIDC issuer) under `auth.ci_oidc.issuers` (Helm
  `auth.ciOidc.issuers`): each entry names the provider's issuer, the
  audience and the tenant its jobs deploy to, and rules that map the job's
  claims (repository, branch, environment) to a role of that tenant. The
  tenant is the entry's, never a claim's. A job exchanges its provider's OIDC
  token at `POST /api/v2/auth/ciToken` (`dexaflow auth ci-token`) for a
  session that lasts `auth.ci_oidc.session_ttl_seconds` (one hour by
  default). `dexaflow ci init` writes the tokenless pipeline when the target
  control plane offers an issuer for the system, and keeps the deploy token
  otherwise (`--auth auto|oidc|token`). Exchanges are counted in
  `dexaflow_ci_oidc_exchange_total` and audited as `ci_oidc.exchange`.
  See ADR 0092. (#1882)
- **`dexaflow deploy` builds on the in-cluster builder.** `build.remote_builder.buildkit`
  (on a project, a target or the workspace `defaults`) names the namespace of
  the BuildKit builder the Helm chart runs, and optionally its pod selector and
  kubeconfig context. A build no daemonless path covers (a project
  `Dockerfile`, `system_packages`, a package without wheels) then runs there
  with `buildctl --addr kube-pod://...` over `kubectl exec` as the person who
  deploys, instead of a local container daemon; BuildKit pushes with the
  credentials of that person's docker config, and the deploy registers the
  digest it reports. With `builder.enabled`, the chart advertises the builder
  on `GET /api/v2/deployDefaults` (`remote_builder.buildkit`, server keys
  `deploy.defaults.remote_builder.buildkit.namespace` and `.pod_selector`)
  unless `builder.advertise` is false, and refuses it next to a Cloud Build
  default. A person without `buildctl`, `kubectl` or a binding in
  `builder.subjects` is passed over for the local daemon, and the builder line
  says why. One platform, the builder node's; a build with secrets or a
  package index stays on the local machine (#1883).
- **The Helm chart carries SLSA build provenance.** The release already
  attests every archive and image; now the `dexaflow` and `leoflow` charts get
  a GitHub build provenance attestation for the digest each release pushes
  (and the manual recovery workflow, `helm-release.yaml`, does the same), so
  `gh attestation verify oci://ghcr.io/dexadata/charts/dexaflow:<version>
  --repo dexadata/dexaflow` checks the chart like the images. The installation
  page shows the command (#1562).

### Changed

- **The configuration reference is generated from the code.** The tables of
  [Configuration](/reference/configuration/) are now written by
  `make gen-config-reference` from the server and CLI configuration structs, so
  they list every key with its config file path, type and real default, and a
  test fails when they go stale. The page now also lists the variables a binary
  reads outside the config file (`DEXAFLOW_BOOTSTRAP_*`, `DEXAFLOW_CONFIG`, the
  `dexaflow-mcp` and CLI variables, and the ones the control plane sets on task
  pods), and the CLI's own config keys (`DEXAFLOW_TOKEN`, `DEXAFLOW_LOG_LEVEL`,
  ...). The default the page had wrong for `observability.otel.enabled` is
  corrected: it is `false`. (#1570)
- **`dexaflow setup` uses the Python you already have instead of downloading
  one.** Setup used to accept only a host interpreter named `python3.11`, so a
  machine with just Python 3.12 or 3.13 downloaded a managed CPython 3.11 (about
  50 MB) on first run, and failed behind a proxy or offline. Setup now points the
  parser at the first of `python3.13`, `python3.12`, `python3.11` and `python3`
  that reports Python 3.11 to 3.13, and downloads the managed CPython only when
  none does. A managed CPython that is already installed still wins. A DAG that
  declares `python_version: "3.11"` (the default) on a host without 3.11 gets the
  same checksum-verified build lazily, when `dexaflow lite` first builds its
  venv, with an error naming the fixes if the download fails. The same build is
  used, with a line saying why, when the host Python cannot create a venv (a
  Debian or Ubuntu system Python without `python3-venv`). `dexaflow doctor`
  and `dexaflow setup --dry-run` report which interpreter setup will use and
  when a download will happen. Config keys, `leoflow.yaml`, `LEOFLOW_*` and
  `~/.leoflow` are unchanged (#1700).
- **A task whose templates cannot render now fails instead of running with
  unrendered text.** When a captured operator's `template_fields` or a templated
  `bash_command` fail to render (an undefined name such as `{{ nope.x }}`, a
  syntax error, an expression the sandbox refuses, or an image without Jinja2),
  the attempt fails before `execute()` or bash runs, and the task log names the
  field and the Jinja error. Before, the error was logged and the task ran with
  the raw `{{ ... }}` text, sending it to the external system (#1845). The
  attempt retries and runs `on_failure_callback` like any other failure. Bash
  values are still shell-quoted (#489). A bash command that carries literal
  braces for another tool, such as `docker ps --format '{{.Names}}'`, is now a
  template syntax error: wrap that part in `{% raw %}...{% endraw %}`, as on
  Airflow. See ADR 0084.
- **A clear on the latest version now moves a finished run with its task set,
  as Airflow 3.2 does.** With `run_on_latest_version`, a finished run (no task
  queued or running) moves to the DAG's current version even when that version
  adds or drops a task: the clear creates a task instance for each added task,
  which then runs, and marks the dropped tasks' task instances with the new
  `removed` state (kept with their history, not run, not counted in the run's
  outcome). A `removed` task that a later version brings back runs again. Both
  Clear routes no longer answer `409` for this. **A run that is still running
  keeps its DAG version:** the cleared tasks re-run on that version, and the
  response, dry run included, lists the run in the new field
  `run_on_latest_version_not_applied` with the reason; the Clear dialog does not
  show it. Before, such a run was moved to the current version when its tasks
  matched. To move it, let it finish (or mark it failed or success), then clear
  again. Migration 047 adds the `removed` task state; its down migration is a
  no-op. See ADR 0086. (#1894)
- **Cheaper warm pool tick.** With warm pools on, a steady reconcile tick of
  the warm pool allocates 69% to 79% fewer objects and 26% to 33% less
  memory than before (60 versions: 51 allocations and 50 KB per tick, down
  from 238 and 75 KB): grouping the fleet and classifying each version's workers
  no longer allocate per worker, and the prewarm pass of ADR 0082 allocates
  nothing while the per-tenant cap covers every floor. Behavior is unchanged.
  The tick now has benchmarks (`BenchmarkWarmPoolTick`) in the release
  benchmark gate (#1906).
- **Retention no longer deletes from `task_state_history`.** No release ever
  wrote a row to that table, so the janitor's delete always removed nothing.
  `dexaflow_retention_rows_deleted_total` and
  `dexaflow_retention_rows_eligible` no longer have a
  `table="task_state_history"` series, and the soak report no longer counts
  the table. 0.5.6 drops `task_state_history`, `scheduler_loops` and
  `replicas`, which nothing writes, in a migration; 0.5.5 runs against the
  schema before and after it. (#1186)
- **The GitLab job of `dexaflow ci init gitlab` runs in the `dexaflow-cli`
  image.** When no project needs a container daemon, the job runs in
  `ghcr.io/dexadata/dexaflow-cli` of the pinned release, by tag and digest,
  with `entrypoint: [""]`, instead of installing git, curl, the CLI and uv on
  `python:3.12-slim`. The command reads the digest from `ghcr.io` when it
  writes the file, and stops without writing when it cannot. The base commit
  lookup with `DEXAFLOW_GITLAB_API_TOKEN` now calls the GitLab API with
  `python3` instead of `curl`, which the image does not carry. A
  `--cli-version` older than `v0.5.4` keeps the `python:3.12-slim` job, and a
  project that needs Docker in Docker keeps the `docker:27` job. Run
  `dexaflow ci init gitlab --force` to pick up the new job. (#1895)

### Fixed

- **A DAG version with no warm-eligible task no longer keeps an idle warm
  pod.** The warm pool reconciler kept warm workers for every active or
  prewarmed version without looking at its tasks. With `executor.unit` set,
  a DAG whose tasks all declare `resources` or are all larger than size 1
  (or, without a unit, all above the default limits, all pinning another
  `service_account` or all setting a placement field) kept an idle warm pod
  next to the dedicated pod each of its tasks takes, using namespace pod
  quota. Such a version now gets no warm target, decided by the same check
  dispatch places an attempt with, and the register response reports its
  pool as `none` (#2065).
- **Task agents now reach the control plane under a service mesh (#2079).** The chart named the agent gRPC port `grpc` without an `appProtocol`, so Istio treated the agent's own TLS channel as plaintext gRPC, the agent never connected, and every task stayed `queued` with no error. The port now renders with `appProtocol: tcp`, so meshes pass the TLS through untouched.

- **The control plane now fails closed at boot when the Kubernetes executor has no Kubernetes client (#704).** A scheduler on `executor.type=kubernetes` (the default) that found neither an in-cluster config nor a kubeconfig logged a warning and booted with pod dispatch unwired, so `/readyz` stayed green while every task failed as undispatchable. It now refuses to start with an error naming the missing client, the same posture the `exchange` agent-token transport took in #700. A setup without a cluster sets `executor.type=subprocess`; the Compose demo stack and the clusterless e2e scripts now do.
- **A warm worker that does not confirm the `/tmp` and `/dev/shm` sweep is now reported, and can be refused (#1678).** Under `execution.warm_read_only_root_filesystem` the sweep between attempts is done by the agent in the task image, so a DAG image built on a runtime older than v0.5.1 ran with the read-only root while nothing emptied those paths, and nothing in the server or the worker log said so. The warm worker now states in its registration whether it does the sweep. With the read-only root on, a worker that does not confirm it logs a WARN with `reason=attempt_home_sweep_unconfirmed` and counts in `dexaflow_scheduler_decisions_total{decision_type="warm_worker_sweep_unconfirmed"}`, and keeps serving, since images built on runtimes from v0.5.1 sweep without being able to confirm it. The new `execution.warm_require_attempt_home_sweep` (Helm: `execution.warmRequireAttemptHomeSweep`, default `false`) refuses such a worker instead, so that DAG version's attempts run on dedicated pods (`decision_type="warm_worker_refused_no_sweep"`). With the read-only root off nothing changes.
- **A schedule that names a time zone and nothing else, or that never fires,
  no longer crashes registration or stalls the scheduler.** A `dag.json`
  schedule such as `TZ=UTC` or `CRON_TZ=Europe/Lisbon` (no cron expression
  after the zone) made the cron parser panic at registration and on every
  scheduler tick; it is now refused at registration with a validation error.
  A schedule that parses but never fires, such as `0 0 31 2 *`, made the tick
  loop forever once the DAG had a start date and a run (a manual trigger is
  enough), or create a run dated year 1 without a start date; it now simply
  has no due slot. Both were found by the new fuzz targets. (#1571)
- **After a long control-plane outage, the agent reconnects within about one
  heartbeat.** The agent's gRPC channel used grpc-go's default reconnect
  backoff, which grows to 120 s. A report or heartbeat on a channel that is
  down does not start a new connection, so after an outage of a few minutes
  the channel could stay disconnected for up to two minutes after the control
  plane came back, delaying the terminal report and the heartbeats (and the
  token renewal they carry). The reconnect backoff is now capped at the
  heartbeat interval (15 s), the same cap the report retry uses (#899).
- **Behind a load balancer or a service mesh, a task's final report now
  outlasts a control-plane outage.** There the outage reaches the agent as an
  HTTP 500 from the proxy or a stream reset mid-call, which gRPC reports as
  `Unknown` or `Internal` rather than `Unavailable`, and the agent gave up on
  the terminal report after one attempt, leaving the task to the slower
  recovery by the reconciler. The terminal report now retries these
  transport errors like `Unavailable`. An `Unknown` returned by the control
  plane itself is still not retried, and an `Internal` one is still retried
  for at most two minutes (#908).
- **A task's log keeps shipping after the control plane closes its log stream
  mid-task.** When the control plane shut down or the connection broke, the
  agent did not re-open the stream, so every line the task printed afterwards
  was lost. The agent now re-opens it against the next replica that answers,
  with the same capped backoff as its final report, keeping up to 4 MiB of
  output printed while no control plane was reachable. The re-opened stream
  continues the stored log instead of overwriting it: the object-store sink
  (`single` layout) reads the stored object back before it accepts the stream,
  and refuses the stream rather than overwrite a log it could not read. Against
  a control plane without this change the agent does not write to the
  re-opened stream (#912).
- **The control plane now says why it refused an agent's credential.** An agent RPC refused for its bearer was answered `Unauthenticated` with no server-side trace, so an attempt whose credential had lapsed was later reaped as `agent_lost` and read as a network fault. Every refusal now writes a WARN line, `rejected agent bearer token`, with a `reason` (`expired`, `wrong_audience`, `bad_signature`, `wrong_issuer`, `not_yet_valid`, `malformed`, `invalid` or `missing`), the RPC and the caller's address; for an expired credential it also names the attempt (`ti`, `run`, `task`, `try`, `epoch`) and when it lapsed. The token is never logged. The line is rate limited to ten per reason per minute, and the new counter `dexaflow_agent_token_rejections_total{reason}` counts every refusal. (#1125)
- **A task pod that starts too slowly no longer spends a retry on a dead credential.** Under the default env-var agent token transport the attempt credential is minted at dispatch with a 10 minute TTL, and the dispatch-lost reaper deferred on a `Pending` pod however long it waited. A pod still pulling a large image on a freshly provisioned node could start after its credential ran out: the agent was refused at registration, the attempt log stayed empty, and the failure consumed one of the task's retries (a task with `retries: 0` failed outright). A pod still `Pending` 8 minutes after its task was queued is now failed as `start_expired`, an infra failure the planner re-places with a fresh credential without spending a retry; the pod is deleted and `killed: start_expired ...` is appended to the attempt's log. A pod already `Running` is left alone, the credential's TTL is unchanged, and the `exchange` transport, whose credential is minted when the agent starts, is not affected. The server's startup ladder check now also requires the dispatch-lost threshold to fall inside that start deadline. (#1126)
- **A task failed as `pod_lost` no longer has a log that just stops.** When the
  pod-lost reaper failed a task whose pod had vanished, or the warm-worker-lost
  reaper failed the attempts a dead warm worker was serving, the task log ended
  wherever the pod died, with no sign that the platform had failed the task, so
  it read like a task that hung. Both reapers now append a final
  `killed: pod_lost (...)` line to the attempt's log, as the agent-lost reaper
  already does for `agent_lost`; the warm one names the worker that was lost.
  The marker is best effort: a log backend that cannot append it never blocks
  the reap. (#861)
- **The scheduler no longer overwrites a task state that changed during its
  tick.** The tick writes its plain transitions (`scheduled`, `skipped`,
  `upstream_failed` from `none`, `up_for_retry` from `failed`) in one batch after
  dispatching the run's ready tasks, and that write had no guard on the state
  the tick had read. A user's mark failed or clear landing while the tick was
  dispatching was overwritten and the task ran anyway; with two schedulers
  briefly leading at once, a `running` task could be moved back to `scheduled`,
  dispatched a second time, and the first attempt's result rejected. The batch
  now only moves a task still in the state the tick read, and counts only the
  tasks it moved. (#1605)
- **Rotating the agent gRPC certificate or CA no longer needs a restart, and a
  CA rotation no longer kills running tasks.** The control plane read the agent
  gRPC server certificate once at boot, so a cert-manager renewal was served
  only after the pod restarted; it now re-reads the pair on the next handshake
  after either file changes. Agents read `ca.crt` once at startup, so a task
  that reconnected after the CA changed failed verification and was reaped as
  agent lost; the agent now re-reads the CA bundle on every connection, and the
  bundle may hold the old and the new CA at once during a rotation. On both
  sides a file that fails to load keeps the last good certificate or bundle in
  use and is logged; on the server it is also counted on the new
  `dexaflow_tls_reload_failures_total{listener}` metric (which also covers the
  API listener). See
  [Rotate agent certificates](/operate/rotate-agent-certificates/). (#637)
- **A warm worker killed for memory is named as an OOM kill.** On cgroup v2 an
  out-of-memory task kills its whole warm-worker container, and the
  warm-worker-lost reaper then failed every attempt it was serving with the
  generic "task pod vanished" reason, so the operator saw a lost worker and
  never the OOM kill. When the dead worker is still listed and its container
  terminated `OOMKilled`, the failure message and the final log line now say so
  and point at the task's memory limit. Attribution is unchanged: the attempt
  is still an infra failure.
  (#1218)
- **Warm workers follow the leader after a step-down without a restart.** The
  warm assignment stream checked leadership only when it opened, so after a
  replica lost leadership and kept running as a follower, every warm worker
  stayed attached to it, where no placer runs. The new leader placed every task
  on a dedicated pod while its reconciler counted those workers as idle supply,
  so the pool was dark until `worker_idle_ttl` (5 minutes by default) recycled
  them. Open streams now re-check leadership about once a second: an idle
  worker is sent on with `FailedPrecondition` and re-dials toward the leader,
  and a busy one is sent on once its attempt is done. The warm-pool reconcile
  and staging GC cycles now run under a deadline of one interval and stop as
  soon as their replica steps down. A worker's budget of 10 not-leader
  reconnects now starts over whenever a leader accepts it, so a long-lived
  worker no longer exits after 10 leader changes. (#1602)
- **A warm attempt that cannot start no longer stays queued for up to an hour.**
  When a warm worker acked an attempt and then failed before any report reached
  the control plane (its task spec could not be fetched, or its command could
  not be built), it freed its slot and served the next assignment without
  reporting the first. That attempt stayed `queued` with the worker bound to it,
  holding its pool slot and `max_active_tasks` charge and keeping the worker
  counted busy, until the warm pod ended (`max_worker_lifetime`, 1 hour by
  default). The worker now reports such an attempt `failed` before it frees the
  slot, the same outcome a dedicated pod that fails that way already gets.
  (#1603)
- **Schedules that crashed or hung the scheduler.** A DAG schedule of `TZ=`
  with no zone after it made the cron parser panic, and a schedule that never
  fires made catchup loop forever and create runs dated year 1. A bare `TZ=`
  is now rejected as an invalid schedule, and a schedule with no next fire
  time produces no runs.
- **`{{ params.x }}` now sees task params and DAG param defaults on every run.**
  An operator's own `params=` reached the operator but not its template
  context, so `{{ params.table }}` rendered as an empty string without an error
  (#1841). DAG param defaults (`DAG(params=...)`) reached only manually
  triggered runs, so a scheduled run rendered them empty too (#1844). A task now
  gets the params Airflow gives it: the DAG's declared defaults, then the task's
  own params, then the run's `conf`, each winning per key.
- **On a machine set up for Lite, the CLI calls the Lite server when no server
  is set.** With no `--server`, `--target`, `DEXAFLOW_SERVER_URL` (or
  `LEOFLOW_SERVER_URL`) or `server_url`, commands such as `dexaflow dags list`
  and `dexaflow deploy` went to `http://localhost:8080`, while `dexaflow setup`
  writes `lite_port: 8088` and `dexaflow lite` serves there, so they failed with
  connection refused. When the config file (`~/.dexaflow/config.yaml`, or
  `~/.leoflow/config.yaml` from before the rename) is set up for Lite, the
  implicit server is now `http://localhost:<lite_port>`, or port 8088 when the
  file names none, and `dexaflow deploy --plan` says it came from `lite_port`.
  The hint of a refused deploy names the Lite default port too. (#1912)
- **A control-plane outage that outlasts the agent's start retries no longer
  spends the task's retries.** When the control plane, its Postgres or its
  Redis stayed unavailable past the agent's 2-minute retry budget at task start
  (registering, reading the task spec or upstream XComs, or reporting
  `running`), the attempt was settled as the task's own failure although the
  task's code never ran, so a task with the default `retries: 0` failed. On a
  dedicated Kubernetes pod the agent now writes an outcome record marked as
  infra, with no exit code and a fixed reason, and reports nothing; the pod
  reconciler settles it on the infra rail as `control_plane_unavailable`, and
  the task is re-placed on the infra budget without spending a retry. On Lite
  the unreported attempt is settled as `dispatch_lost`, on the same rail. A
  refusal from the control plane, an external secret backend failure and a
  warm-pool attempt keep their previous settle. (#1594)
- **A warm worker killed for memory is named as an OOM kill even after its pod
  is deleted.** The warm-worker-lost reaper named an OOM kill only while the
  dead worker was still listed, but after a cgroup v2 OOM the pod is usually
  already gone (the reconciler deletes terminal warm workers), so the attempt
  kept the generic `pod_lost` text. The server now remembers, for 10 minutes,
  the terminated reason of each warm worker it saw terminate: from its own
  listings and, with `execution.warm_pool_event_refill` on, from the warm-pod
  informer's update and delete events. The reaper uses that reason for a worker
  that is no longer listed. Attribution is unchanged: the attempt is still an
  infra failure. With no remembered reason it keeps the `pod_lost` text.
  (#1835)
- **A run's warm idle floor is served before a prewarmed pool when busy workers
  hold the tenant cap.** When busy workers had consumed part of a tenant's
  `max_warm_pods_per_tenant` budget, the room left went to the tenant's warm
  versions by version id, so a prewarmed pool (a DAG's current version with no
  run) could take it ahead of a version with an active run. The versions with an
  active run now take it first, then the prewarmed pools, each by version id.
  The Helm `maxWarmPodsPerTenant` description no longer says run floors are
  always created above the cap: busy workers can hold one back until a later
  reconcile. (#1905)
- **A DAG with `catchup=False` now schedules only its most recent interval, as
  in Airflow.** When the `start_date`, or the last run, lay more than 100
  slots in the past, the scheduler stopped at the 100th slot of its per-tick
  backfill cap and created a run for that slot instead of the latest one, so
  each tick walked history 100 slots further. A `* * * * *` DAG with a
  `start_date` months back created one run every tick, 100 minutes apart from
  its `start_date`, until `max_active_runs` stopped it. The scheduler now
  finds the latest slot at or before now directly and skips the older missed
  slots. `catchup=True` keeps backfilling every missed slot, oldest first.
  (#1919)
- **Two concurrent clears on the latest version of the same finished run no
  longer bring back a task the current version dropped.** When both named that
  task with `only_failed=false`, the clear that waited for the other one used
  the run's version as read before its transaction: it reset the task instance
  the first clear had marked `removed` back to `none`, and applied the old
  version's retries, pool and size. Nothing planned that task instance, so the
  run never counted as settled, and retention and the orphan reaper skipped
  it. The waiting clear now reads the run again inside its transaction and
  applies on the version the run executes. (#2046)

### Security

- **The system trust store of the task runtime image no longer trusts emSign
  ECC Root CA - G3 on any Python line.** The image now upgrades Debian's
  ca-certificates to 20250419+deb13u1 (DSA-6572-1) itself instead of keeping
  the one its slim base image was built with: the py3.10 image still held
  20250419, because the 3.10 base image is no longer rebuilt. `ssl`, `urllib`
  and pip read this store; the certifi pins already covered `requests` and
  `httpx`. Rebuild DAG images on the new base to pick it up. (#2067)

- **The certifi CA bundles in the task runtime image no longer trust emSign
  ECC Root CA - G3.** Its intermediates were compromised
  (GHSA-6q48-6c7w-9gw2), and the certifi bundle that `requests` and `httpx`
  verify a task's HTTPS calls against still held it: 2026.7.22 in
  site-packages and 2026.6.17 inside pip 26.2.1. The image now pins certifi
  2026.10.19 and pip 26.2.2, which vendors it. Clients that read the system
  trust store (`/etc/ssl/certs`) are not changed by this pin. Rebuild DAG
  images on the new base to pick it up. (#2067)

- **The control plane's Role in the task namespace gains `get` on
  `serviceaccounts`.** The register dry run reads the ServiceAccount each task
  pod would run as, so `dexaflow deploy` can stop before the build when it does
  not exist and note when it carries no pull secret. One read verb: no `list`,
  and nothing on Secrets; only the number of pull secrets is reported. The rule
  renders only when `split.enabled` is off: the API role of a split control
  plane keeps no access to the cluster, and its dry run reports the accounts
  unchecked. A Role managed outside the chart needs the verb, or each deploy
  prints a note. See ADR 0085. (#1889)
- **Binaries and images are built with Go 1.26.10.** It fixes GO-2026-6809
  (CVE-2026-111943) in `crypto/x509`: `Certificate.Verify` now refuses known
  intermediate certificates that are no longer trusted, for hosts whose system
  trust store was not updated. Dexaflow verifies TLS certificates on its
  outbound connections (object storage, OIDC, registries), so the fix applies.

## [0.5.4] - 2026-10-16

### Added

- **Event-driven warm-pool refill.** With `execution.warm_pool_event_refill`
  (Helm: `execution.warmPoolEventRefill`) on, the warm-pool reconciler reads the
  warm fleet from a dedicated pod informer instead of listing pods every 30
  seconds, reacts at once when a warm pod is deleted, fails, or is claimed by an
  attempt (at most once a second), and creates replacement pods in parallel
  (up to 4 at a time). Creates the informer has not shown yet count against
  the version's target and the tenant's `max_warm_pods_per_tenant`, and the
  fleet is re-read live when a create is never observed and every 5 minutes,
  then kept live until the informer holds every pod that read returned, so a
  hung watch cannot drive extra creates. The 30-second tick stays as a backstop,
  and the failover reapers and every GC anchor delete still read the cluster
  live. The informer uses the maintenance Kubernetes client, like the warm-pod
  client. Off by default: today's polling refill is unchanged.
- **An opt-in retention janitor for finished runs and the audit log.** Set
  `retention.dag_runs_days` to delete settled runs, with their task instances,
  state and attempt history and XCom index rows, that ended more than that many
  days ago, and `retention.audit_log_days` to delete older audit entries. Both
  are `0` (off) by default, so nothing is deleted unless configured. The janitor
  runs on the scheduler leader only, per tenant, in batches of
  `retention.batch_size` rows (default 1000) with a `retention.batch_pause`
  (default 100ms) between them and at most `retention.max_rows_per_cycle`
  (default 100000) rows per `retention.interval` (default 1h), with tenants
  and the audit log taking turns. A run's task instances are deleted all
  together, so a run larger than a batch never ends up re-opened by a clear
  with part of its tasks missing. Active runs, runs with a task instance that
  is not settled (including one a clear just reset, even while the batch is
  running: the batch locks and re-checks the task instances before it
  deletes), runs with a live staging volume and the newest run of each DAG,
  which the scheduler reads its last logical date from, are never touched. The
  janitor uses the scheduler's database pool (`database.scheduler_max_conns`)
  when one is set, not the API pool.
  Each audit purge writes a `retention.purge` audit entry. `retention.dry_run`
  only counts, at most 10000 runs and 10000 audit rows per tenant. New metrics:
  `dexaflow_retention_rows_deleted_total`, `dexaflow_retention_rows_eligible`
  and `dexaflow_retention_cycle_duration_seconds`. See
  [Retention](https://dexaflow.dexadata.ai/reference/configuration/#retention-retention).
- **Opt-in eager promotion for the scheduler (`scheduler.eager_promotion`).**
  By default a task that becomes ready is scheduled on one tick and queued on
  the next, and the scheduler only looks again when its interval elapses, so
  each hop of a DAG costs up to two loop intervals after its upstream finishes.
  With `DEXAFLOW_SCHEDULER_EAGER_PROMOTION=true` (or `LEOFLOW_...`, or
  `scheduler.eager_promotion: true` in `dexaflow.yaml`), a ready task is queued
  in the same tick, skips and upstream failures cascade down the DAG within the
  tick (a bounded number of passes per run), and a task's final state report
  triggers an early tick on the replica that receives it, spaced at least
  100 ms, or twice the previous tick's duration when that is longer, from the
  previous tick; `dexaflow_scheduler_woken_ticks_total` counts them. The loop
  interval stays the upper bound, max active tasks and pool limits still
  apply, and only the leader schedules. A chain of five instant
  tasks at the default 1 s interval finishes in about 1.5 s instead of 11 s.
  Off by default. See [Configuration
  settings](https://dexaflow.dexadata.ai/reference/configuration/).
- **Operators can restrict which task placement fields DAG authors may set
  (#629).** The new `executor.defaults.execution_allowlist` (Helm
  `executor.defaults.executionAllowlist`) lists the `execution` fields a DAG may
  set (`priority_class_name`, `node_selector`, `affinity`, `tolerations`,
  `topology_spread_constraints`, `runtime_class_name`, `resource_claims`,
  `termination_grace_period_seconds`, `labels`, `annotations`) and, optionally,
  the only priority classes it may use. A DAG that goes outside the list is
  refused at push with a 400 naming the task and the field, and a DAG registered
  before the list changed fails that task once at dispatch, without creating a
  pod. An explicitly empty `fields` list allows no field, in a server config
  file as in Helm. The default allows everything, so existing installs are
  unchanged. See the Placement allowlist page.
- **The session cookie can be renamed, with `__Host-` support.** Set
  `auth.session_cookie_name` (Helm: `auth.sessionCookieName`) to a name such as
  `__Host-dexaflow` on a deployment that serves several hosts under one parent
  domain: the browser then refuses a session cookie that a page on a sibling
  host tries to plant, which closes a session fixation path. Sign-in, sign-out,
  the API and the UI shell all use the configured name. Boot fails on a name a
  browser would not accept, and on a `__Host-` or `__Secure-` name together with
  `auth.session_cookie_insecure`. The default stays `_token`; changing it signs
  every browser out once. (#1405)
- **Operators can restrict which ServiceAccounts and images DAGs may use
  (#537).** `executor.defaults.execution_allowlist` gains `service_accounts`
  and `images` (Helm `serviceAccounts` and `images`). With `service_accounts`
  set, a task may only name a listed `execution.service_account` (a task that
  names none still runs as the operator's task ServiceAccount). With `images`
  set, a DAG may only use a listed image, given as an exact reference or a
  prefix ending in `*`. A DAG outside either list is refused at push with a 400
  naming the value, and at dispatch for a DAG registered earlier; a version on
  a disallowed image also gets no warm workers. Both are empty by default, so
  existing installs are unchanged.
- **Browser sessions can be bound to their tenant's host.** For an operator
  that serves each tenant on its own host in front of one Dexaflow, set
  `auth.trusted_issuer.host_pattern` (Helm: `auth.trustedIssuer.hostPattern`),
  for example `{tenant}.example.com`. A trusted-issuer handoff is then accepted
  only on the host of the token's tenant (`403` and an `issuer.login.failure`
  audit event with reason `host_tenant_mismatch` otherwise), and a session
  cookie only on the host of the session's tenant (`401` and the cookie
  cleared otherwise). A token in the `Authorization` header is not bound. The
  host comes from `X-Forwarded-Host` only when the peer is in
  `server.trusted_proxies`. Off by default. (#1463)
- **Guidance: keep secrets out of bash command strings.** ADR 0070 (proposed)
  records that a secret reaches task code by environment reference
  (`$AIRFLOW_VAR_*`, `$AIRFLOW_CONN_*`, a `secretKeyRef`) and is never rendered
  into a command line, where `ps`, `/proc/<pid>/cmdline` and logs can expose it.
  The DAG authoring and Variables and Connections pages now show the
  environment variable form for bash tasks. No behavior changes. See [DAG
  authoring](https://dexaflow.dexadata.ai/author-dags/dag-authoring/).
- **Default CPU and memory limits for task pods.** `executor.defaults.limits_cpu`
  and `executor.defaults.limits_memory` (Helm: `executor.defaults.limits.cpu` and
  `.memory`) fill the limit of each dimension on every task pod whose resources
  leave it empty, including a task that declares requests only, which until now
  ran with no limit. A declared limit is never changed, and a request above the
  default raises the filled limit to that request. Where the request is empty
  too, Kubernetes sets it to the limit, as a `LimitRange` default does. With
  warm pools on and no `executor.unit`, the same limits size the warm worker
  pods, and a task whose own limit would be larger takes a dedicated pod. Both are
  empty by default, so nothing changes until an operator sets them, and they are
  not used together with `executor.unit`, which already sets both limits.
- **Optional HTTPS on the API listener.** With `server.http_tls_cert` and
  `server.http_tls_key` (`DEXAFLOW_SERVER_HTTP_TLS_CERT`/`_KEY`; Helm:
  `httpTLS.enabled` and `httpTLS.secretName`), the API and UI port serves TLS
  with your own certificate, so a load balancer can re-encrypt the hop to the pod
  (ALB or GKE HTTPS backends). The certificate is re-read when its files change,
  setting only one of the two fails boot, and the chart probes over HTTPS. Plain
  HTTP stays the default. The chart also gains `networkPolicy.grpcFrom`, which
  gives the agent gRPC port its own allowed sources (empty keeps today's single
  rule). See [In-transit
  encryption](https://dexaflow.dexadata.ai/operate/in-transit-encryption/), which
  also covers the service mesh mTLS path and the create-user password on the wire.
- **`dexaflow validate --parse` imports `dag.py` the way `compile` does.**
  `validate` checks `dexaflow.yaml` and the syntax of `dag.py` without importing
  it, so a DAG that is valid Python but raises when it runs (an
  `AttributeError`, a missing import) was reported as valid and only failed at
  `compile` (#1680). With `--parse`, `validate` runs the DAG through the parser
  into a scratch file and applies compile's checks to the result, failing with
  the interpreter's error. It needs the parser and the DAG's dependencies on the
  host, so it is opt-in: plain `validate` keeps its static checks and exit codes,
  and its help now says what it does not check. `--parser-cmd` overrides the
  parser command, as on `compile`.
- **The Helm chart turns on Pro source mode.** `execution.sourceMode.enabled` and `execution.sourceMode.image` render `LEOFLOW_EXECUTION_SOURCE_MODE_ENABLED` and `LEOFLOW_EXECUTION_SOURCE_MODE_IMAGE` on every control-plane Deployment, so source mode no longer needs `extraEnv`. Off by default, and an install that leaves it off renders exactly what it did before. The chart refuses to render source mode on with an image that is not pinned by a full sha256 digest, the same check the server makes at boot. See Source mode. (#1540)
- **Releases carry SLSA build provenance and attested SBOMs.** From this release on, every archive and every image the release workflow pushes (`dexaflow-server`, `dexaflow-mcp`, `dexaflow-migrate`, each `dexaflow-runtime:py3.N-<tag>`, and the `leoflow-*` names sharing their digests) has a GitHub build provenance attestation, checkable with `gh attestation verify ... --repo dexadata/dexaflow`. Each archive's SPDX SBOM is attested against that archive, each image carries an SPDX SBOM as a cosign attestation (`cosign verify-attestation --type spdxjson`), and the archive provenance is published on the release as `dexaflow_<version>.intoto.jsonl` for offline checks. The installation page shows the commands, and the image signature example now uses the exact signer identity. (#1562)
- **Roll a DAG back to a registered version, and see who registered each
  version.** `dexaflow rollback <dag_id>` makes the version before the current
  one current again, and `--to` takes a label or a version number; nothing is
  rebuilt, the version runs the image digest it was registered with. New runs
  use it from the next scheduler tick, its schedule and DAG settings apply in
  the same transaction, runs already created keep their version, and the pause
  state does not change. The version must still pass the checks a register of
  it would pass today (execution policy, tenant limits, declared Variables and
  Connections). `dexaflow dags versions <dag_id>` lists the versions with a
  marker on the current one, when each was registered, the id of the user
  who registered it, and its short image digest. Behind them, `PUT /api/v2/dags/{dag_id}/currentVersion`
  (same permission and `dexaflow:deploy` scope as registering a version,
  audited as `dag.version.set_current` with the user and the from and to
  versions) is new, and `GET /api/v2/dags/{dag_id}/dagVersions` gains the
  additive fields `image`, `spec_hash`, `is_current` and `created_by` (a
  user id, not an email). A
  register now records the authenticated user as the version's creator (none
  when the user no longer exists in the tenant) and
  puts the version, image and spec hash in its audit entry. `deploy` of code
  that matches an earlier version now suggests the `dexaflow rollback`
  command instead of saying rollback is unsupported. The OpenAPI spec and
  `pkg/client` now also describe `POST /api/v2/dags/{dag_id}/versions`.
  (#1702)
- **Workspaces and named targets in the CLI.** `dexaflow workspace init [dir]`
  creates a workspace (`dexaflow.workspace.yaml`, `dags/`, `.gitignore`, and
  `git init` with `--git`; git is optional), and `dexaflow new <dag_id>`
  scaffolds a DAG under its `dags/` without ever overwriting a file unless
  `--force` is given; its next steps name the target a deploy would go to.
  `dexaflow init` is unchanged. `dexaflow target add|use|list|remove` names
  control planes: inside a workspace they are shared in the workspace file,
  outside one (or with `--global`) they live in `~/.dexaflow/config.yaml`.
  Every server command takes the global `--target` flag and
  `DEXAFLOW_TARGET` (or `LEOFLOW_TARGET`). `dexaflow auth login --target
  <name>` saves one token per server URL in the config file, and a token is
  only ever sent to the server it was issued for; the existing `server_url`
  and `token` keys keep working. A workspace or a target can supply the
  registry (the image name then defaults to the `dag_id`), platforms and base
  image a project leaves unset, with the order `--registry`,
  `DEXAFLOW_REGISTRY`, `dexaflow.yaml`, the target, the workspace defaults,
  then the config file; `deploy` prints the registry and where it came from.
  `deploy <dag_id>` now looks the id up in the workspace around the current
  folder (else its git repository) instead of failing with `lstat ~/dexaflow`
  inside a repository; `deploy --all` reads the workspace, or the current
  project, and refuses inside a repository with no workspace file rather than
  deploy all of it; a bare `deploy` at a workspace root deploys its DAGs; and
  `dexaflow lite` serves the workspace around the current folder, keeping
  `~/dexaflow` only when there is none. A workspace file owned by another user
  is ignored with a warning, unless its folder is listed in
  `DEXAFLOW_TRUSTED_WORKSPACES` (or `*`, for CI containers) or in
  `trusted_workspaces` in the config file. `--registry` is accepted by `compile`, `build` and
  `deploy`, and deploy prints the server, registry, platforms and base image
  it uses with their sources; `auth login` prints the server before it reads a
  password.
  `leoflow.workspace.yaml` is read like `dexaflow.workspace.yaml` (#1704,
  #1102).
- **Follow a run from the CLI.** `dexaflow deploy --trigger --follow` and
  `dexaflow runs trigger <dag_id> --follow` follow the run they start: they
  print the link to the run in the UI, each task state change, and the logs of
  each attempt as it finishes, then exit with the run's result: 0 when it
  succeeded, 2 when it failed (the error names the failed tasks and those left
  `upstream_failed`), 3 when `--timeout` elapsed first, 130 after Ctrl-C.
  Ctrl-C and `--timeout` stop following and never cancel the run. When the DAG
  is paused, `deploy --trigger` and `runs trigger`, with or without
  `--follow`, say that the run waits in `queued` until you unpause the DAG and
  print `dexaflow admin dags unpause <dag_id>`. A run still queued after two
  minutes gets a note: the pause when the DAG is paused, otherwise where to
  look. `dexaflow runs logs <dag_id>` now prints the logs of every
  task of the latest run, `runs logs <dag_id> <run_id>` every task of that run,
  and `-f` without a task follows the run; with a task_id the command behaves
  as before. A command error that carries no run result still exits 1.
  Task logs printed by these commands no longer carry terminal control
  characters (escape sequences, carriage returns), which a task could use to
  rewrite the terminal or its clipboard (#1705).
- **Deploy tokens and a deployer role for CI.** `dexaflow auth create-token
  --scope deploy --name <name> --ttl 90d` creates a long-lived API token
  (`dxf_...`) owned by the signed-in user: it registers DAG versions, sets the
  current version and reads DAGs and their versions, and is refused everything
  else, other reads included (it carries `dexaflow:deploy` alone, which now
  also opens the DAG list, a DAG, its details and its versions, for any
  token that carries it, trusted-issuer tokens included). The token is
  shown once; the server stores only its SHA-256 hash. Tokens expire (90 days
  by default, one hour to 365 days), record when they were last used, and are
  listed and revoked with `dexaflow auth tokens list` and `dexaflow auth tokens
  revoke <id>` (an admin sees and revokes every token of the tenant), or
  through `POST`, `GET /api/v2/apiTokens` and `DELETE
  /api/v2/apiTokens/{token_id}`. A token never does more than its owner's
  current roles allow, stops working when its owner is deactivated, cannot
  create, list or revoke tokens, and works only from the `Authorization`
  header, never as a session cookie. A new built-in `deployer` role, created in
  every tenant and assigned to no one, grants `read:dag` and the new
  `deploy:dag` permission: it registers versions and rolls back, and cannot
  delete, pause or trigger a DAG. Registering a version and setting the
  current version accept `deploy:dag` or `write:dag`, so existing roles keep
  deploying. `dexaflow auth create-token` without `--scope` is unchanged.
  Migration `044_deployer_role_and_api_tokens` adds the `api_tokens` table, the
  permission and the role; its down drops the table, which revokes every
  token. The CI/CD guide now uses a deploy token. ADR 0074. (#1708)
- `dexaflow deploy` says where it goes and what happens next, and gains
  `--paused`, `--active`, `--plan` and `--output json`. Every deploy prints its
  server (and target) and ends with a line that says whether the DAG is active,
  with its next run, or paused, with what unpausing does (the catchup runs
  since `start_date`, or one run for the latest tick). `--paused` and
  `--active` leave the DAG in that state after this deploy, new or not; the
  register endpoint takes a new optional `is_paused` query parameter
  (`POST /api/v2/dags/{dag_id}/versions?is_paused=true|false`) and sets it in
  the same transaction (it needs `write:dag`, and a scoped token
  `dexaflow:run`, as for the PATCH), and its answer now reports `dag_created` and `is_paused`. A change of
  `is_paused`, by a register or by the Airflow `PATCH /api/v2/dags/{dag_id}`
  (the UI switch, `dexaflow admin dags pause`), is now audited as `dag.pause`
  or `dag.unpause` with the acting user. `--plan` says per DAG what would be
  built, pushed and registered and why, from the content label and the
  server's current version, without running the parser, the builder or the
  register. `--output json` prints one JSON document on stdout (dag_id,
  status, version, image, digest, spec_hash, created, is_paused, server and
  target) and moves the human lines to stderr. (#1705)
- **`--platform` on `deploy`, `compile` and `build`, and the builder named in
  the output.** `--platform linux/arm64` (repeatable or comma-separated)
  chooses the image platform over `build.platforms` in `dexaflow.yaml`, the
  target and the workspace defaults. `compile --build` and `build` now print
  `platforms:` with the value's source, as `deploy` already did, and every
  build prints a `builder:` line naming how the image is built. Today that is
  always the local container daemon (`docker`, or `podman`/`nerdctl` with
  `--builder`), as before, and the line says it is the fallback: ADR 0073
  decides the daemonless builders that come first. A malformed platform, from
  the flag, `dexaflow.yaml`, a target or the workspace defaults, is refused
  with its source named before anything is parsed, built or sent to the
  control plane, and `build` checks every project before it builds any. This
  also applies to `compile` without `--build` and to `dexaflow lite`: a
  malformed `build.platforms` that used to be ignored there now fails early.
  A list of platforms still reaches the tool as before, but the push is now
  checked with `<tool> manifest inspect` to be a manifest list holding every
  requested platform, so a tool that pushes a partial image (podman without
  `--manifest`) fails the build instead of having a digest registered that
  does not cover the platforms; a tool without `manifest inspect` can no
  longer push several platforms. A failed multi-platform build says how to
  build one platform (#1706).
- **deploy reuses an image already in the registry for the same content.**
  When the image tag is the default content label (`tag_strategy: version`)
  and the registry already holds an image under it for every requested
  platform, `dexaflow deploy` pins and registers that image without building
  or pushing, and prints `builder: skip`. This covers a deploy to a second
  target that shares the registry, an image a CI job already pushed, and a
  retry after a failed register. `--rebuild` builds anyway; an explicit
  `--dag-version`, a git-based tag (unless it fell back to the version label)
  or `--force` never reuses. `deploy --plan`
  reads the registry and says when the image would be reused. Because the
  tag is predictable, push access to the image repository decides what a
  reusing deploy registers: limit it to the deploy identity and enable tag
  immutability (#1706, ADR 0076).
- **A redeploy that changed only DAG code pushes one layer, with no container
  daemon.** A pushed build of the generated Dockerfile is now a dependency
  image (base, `system_packages`, Python dependencies) stored as
  `<repo>:deps-<key>` in the DAG's repository, plus one deterministic layer
  with the DAG code. When the registry holds the dependency image for the
  key, the code layer is appended through the registry API and the output
  says `builder: code-layer`; otherwise the local daemon builds and pushes the
  dependency image first, from an empty directory. `--rebuild` (on `deploy`,
  and new on `compile` and `build`) builds the dependency image again. The path needs every Python dependency pinned
  (`name==version`; a connector's package can be pinned in `dependencies`),
  the generated Dockerfile and a push; any other build stays whole, and the
  builder line says why (#1706, ADR 0077).
- **A deploy the server or the registry would refuse now fails in seconds,
  before the build.** `dexaflow deploy` checks first that the control plane
  answers and that the token may deploy, then that the registry accepts a push
  to the image's repository with the credentials of the docker config, and,
  once `dag.json` is compiled, has the server run every check of the register
  on it without registering anything. A refusal (an expired token, a token
  without the deploy scope, a registry that refuses the docker credential, an unknown
  connection or variable, an image outside the allowlist, a tenant limit)
  stops the deploy and names what to fix; the server's warnings are printed.
  A new route, `POST /api/v2/dags/{dag_id}/versions/dry_run`, runs those
  checks and writes nothing, audit included, answering 200 with what the
  register would do, or the register's own refusal. A server that predates the
  route answers it with 404 and registers nothing, so the deploy goes on with
  a note and its checks run at the register as before. `dexaflow doctor` runs
  the control plane and registry checks for the target in use. (#1705)
- **The dependency image is built from wheels, with no container daemon,
  when `uv` is on `PATH` with a Python it can find.** When a split build (ADR 0077) finds no dependency
  image for its key, the CLI resolves the Python dependencies with uv for
  each target platform, installs the wheels on the host, packs them as one
  deterministic layer on the runtime base and pushes the dependency image
  through the registry; the output says `builder: dependency-layer (uv
  <version>), then code-layer`. The key covers the resolved versions and
  hashes, so dependencies with a range (`pandas>=2`) take the split too, and
  a new release that matches the range gives a new dependency image.
  `system_packages`, a platform other than `linux/amd64` or `linux/arm64`, a
  URL, path or VCS dependency, a base that is not a Dexaflow runtime base or
  that configures pip (`PIP_INDEX_URL`, `/etc/pip.conf`, ...), Windows and a
  dependency without a wheel keep the daemon, and the builder line says why;
  a wheel install that fails falls back to the daemon for pinned
  dependencies (#1706, ADR 0078).
- **`deploy --all --changed-since <ref>` deploys only the DAG projects that
  changed.** A project counts as changed when a file its image or its version
  label is built from differs between the git ref and the working tree
  (uncommitted and untracked files included): the DAG source,
  `include_paths`, dbt directories, `dexaflow.yaml`, `.dockerignore` or its
  own Dockerfile. A change to the workspace file counts for every project,
  and a project built from a file git ignores always counts as changed.
  The other projects are skipped before they are compiled and listed with
  the reason (`status: skipped` in `--output json`); a project removed since
  the ref is reported under `removed`, not deregistered, and a moved one
  is reported as moved (`moved` in `--output json`). A ref missing from a
  shallow clone stops the deploy with a message to fetch the history
  (`fetch-depth: 0`). The flag is refused with a `dag_id` or a path (#1708).
- **Registry credentials from your cloud CLI, with no separate `docker login`.**
  `deploy`, `compile --push` and `doctor` read the registry credential from the
  docker config and its credential helpers first and then, for an Artifact
  Registry, GCR, ECR or ACR host the docker config holds nothing for, from the
  session of the `gcloud`, `aws` or `az` CLI (`gcloud auth print-access-token`,
  `aws ecr get-login-password`, `az acr login --expose-token`). No cloud SDK is
  linked and nothing is stored (ADR 0080). `registry.auth_method` is now read:
  `auto` (the new default) is that order, `docker_config` keeps the previous
  behavior, and `cloud` reads only the cloud CLI for a registry a cloud owns
  (the docker config for any other). `env` and `iam` still load, with a
  warning, and read as `auto`. No content label moves. The deploy preflight, `doctor` and a refused push
  of the local daemon name the login command of the detected registry
  (`gcloud auth configure-docker <host>`, `aws ecr get-login-password --region
  <region> | docker login ...`, `az acr login --name <name>`,
  `docker login <host>`) and say where a credential came from. Refs #1704,
  #1705.
- **Cluster deploy defaults.** An operator can set the registry prefix,
  build platforms and base image once for the whole cluster, in the Helm
  values `deploy.defaults.registry`, `deploy.defaults.platforms` and
  `deploy.defaults.baseImage` (server keys `deploy.defaults.*`,
  `DEXAFLOW_DEPLOY_DEFAULTS_*`). The server serves them on the new
  Dexaflow route `GET /api/v2/deployDefaults` to users who may read DAGs and
  to tokens with the `dexaflow:read` or `dexaflow:deploy` scope; they are the
  same for every tenant and are not secrets. The chart and the server refuse
  a value no deploy could use. `dexaflow deploy` reads them once per command
  from the server it deploys to and uses each one only for what the flags,
  the environment, the project's `dexaflow.yaml`, the target, the workspace
  defaults and the CLI config file leave unset, so a repository needs no
  `registry:` block when the cluster advertises one; the deploy prints each
  value with its source (`from the deploy defaults of <server>`). Unset, the
  cluster advertises nothing and every deploy resolves as before. A server
  without the route answers 404 and the deploy proceeds silently with its
  local settings; any other failure to read them prints a warning and does
  the same. `build --push` reads them the same way from the server a
  deploy would go to, so it pushes the content label `deploy --skip-build`
  looks up; `compile` and a `build` without `--push` never ask a server.
  With `deploy --output json`, a missing registry or an invalid workspace
  file is now reported under the DAG's `dag_id` instead of an empty one.
  `pkg/client` gains
  `Client.GetDeployDefaults` and `ErrDeployDefaultsNotServed` for the route
  (#1704).
- **The server can require images pinned by digest.** The new setting
  `deploy.require_digest` (`DEXAFLOW_DEPLOY_REQUIRE_DIGEST`, Helm
  `deploy.requireDigest`) decides what the control plane does with an image
  that is not `<repository>@sha256:<64 hex>`, when a DAG version is registered
  and when one is made current again: `off`, the default, accepts it as
  before; `warn` accepts it with a warning in the answer, which `dexaflow
  push`, `dexaflow deploy` and `dexaflow rollback` print, a log line, a count
  in `dexaflow_unpinned_image_total` and `require_digest` and `image_pinned`
  in the audit entry; `enforce` refuses it with a 400 that names the setting
  and the way out. The dry run of a register answers the same and records
  nothing. A CLI that registers a tag, such as one that predates digest
  pinning on `dexaflow compile --build --push` followed by `dexaflow push`, is
  refused under `enforce`; start with `warn`. A register and a rollback now
  also return the warnings they give, in a `warnings` field. (#1703)
- **`dexaflow deploy --watch` redeploys on save.** After the first deploy the
  command keeps running and, each time a file of a project is saved (its
  `dexaflow.yaml`, its DAG source, the workspace file, or any file its content
  label covers), redeploys that project and no other, through the same
  preflight, dry run, content label, cluster deploy defaults and image reuse
  as any deploy. A burst of saves is one redeploy; a save that leaves the
  content label as it is prints one line and registers nothing once the
  server confirms that label is still its current version. Going back to
  content an earlier save registered is refused as for any deploy, with
  `dexaflow rollback <dag_id> --to <label>` as the way out. A failed
  deploy prints its error and the watch goes on; Ctrl-C stops it with exit
  code 0. The confirmation for a remote server is asked once, before the
  first deploy. `--paused` and `--active` apply to the first deploy only, so a
  redeploy never changes `is_paused`. `--watch` refuses `--trigger`,
  `--follow`, `--timeout`, `--output json`, `--plan`, `--changed-since`, `--dag-version`,
  `--skip-build` and `--force`. The watch loop is the one `dexaflow lite`
  uses, whose behavior is unchanged. (#1705)
- **`dexaflow status` shows what a target runs and whether the workspace
  matches it.** For each DAG of the workspace (or the DAGs named by `dag_id`
  or project folder) on the target in use, it reports the current version
  (label, number and when it was registered), whether the local content
  label is that version (`in sync`), an older registered version
  (`behind: local equals <label>`) or neither
  (`drift: local changes not deployed`), `is_paused`, and the last run, or
  `not deployed` for a DAG the server does not know. The local label is
  computed by the same code as `dexaflow deploy`, with the target's,
  workspace's and cluster's deploy defaults, so right after a deploy the DAG
  is in sync. `--all-targets` reports every target of the workspace, each
  with its own server and saved token, and an unreachable target is an error
  line while the others are still reported. `--output json` prints one
  stable JSON document. The exit code is 0 when every DAG is in sync, 1 when
  one drifted, is behind or is not deployed, and 2 when something could not
  be read. It only uses Airflow-compatible reads and never builds, pushes,
  registers or prompts. (#1704)
- **`dexaflow auth login` signs in with the cluster's single sign-on.** With
  no username or password given, it asks the server whether single sign-on is
  on (`GET /api/v2/auth/methods`) and, when it is, opens the browser on the
  server's own sign-in, or prints the URL with `--no-browser`. The server runs
  the same OIDC flow, tenant pin and role mapping as the UI, then asks
  "Sign in the Dexaflow CLI?" on a page naming the account and the port.
  Only that click sends the browser back to a loopback port the CLI listens
  on (`127.0.0.1` or `[::1]` only) with a one-time code. The CLI exchanges it, with a PKCE (S256)
  verifier only it holds, on `POST /api/v2/auth/cli/token` for the same token
  a password login saves for that server. The code works once per replica
  and expires after 60 seconds, every refusal is the same 400, the consent
  and the exchange are audited, and both share the rate limit of the OIDC
  routes. No IdP configuration changes. `--sso`
  asks for single sign-on explicitly and `--timeout` bounds the wait; the
  command says which method it chose and why. A username or password, or a
  server without single sign-on, keeps the password login, which now refuses
  plain `http://` to a host that is not loopback unless
  `--allow-insecure-password` is given. `pkg/client` gains `GetAuthMethods` and
  `ExchangeCLILoginCode`. (#1704)
- **A deploy says which tasks run on a warm worker and which on a dedicated
  pod, and why.** The register answer and its dry run
  (`POST /api/v2/dags/{dag_id}/versions` and `.../versions/dry_run`) carry an
  `execution` object: per task its `mode` (`warm` or `dedicated`) and, for a
  dedicated pod, the `reason` (`warm pools off`, `staging enabled`,
  `source mode`, `service_account set`, `node_selector set` and the other
  placement fields, a size larger than a warm pod, no idle warm workers kept
  for this DAG, or a server that runs no warm workers), plus the state of the
  version's warm pool (`off`, `none` or `on`, the idle workers kept and the
  cap, and the previous version's pool draining). The server decides it with
  the same function dispatch places an attempt with, from the same settings,
  so a task reported dedicated is never placed on a warm worker. `dexaflow deploy` prints it as one
  `execution` line ("2 tasks warm-eligible; load on a dedicated pod:
  node_selector set", or "every task runs on a dedicated pod: warm pools off")
  and a `warm pool` line, and `--output json` carries the object.
  `pkg/client` gains `ExecutionReport`, `TaskExecution` and `WarmPoolReport`.
  The warm pools page no longer says that `minIdleWorkers: 0` provisions a pod
  on demand: with it no warm worker is created. (#1707)
- **`dexaflow sync <dir>` makes a target run the DAGs of a workspace folder.**
  It compares every DAG project under `<dir>` with the DAGs registered on the
  target in use (`--target`, `--server` and the workspace's targets resolve
  as for a command run in `<dir>`) and, per DAG, does nothing when it is in
  sync, and deploys it through the same code as `dexaflow deploy --all` when
  its content label is not registered. A DAG whose label is an older
  registered version (the target was deployed from a newer commit) is
  reported as `behind` and left alone; `--rollback` makes that version
  current again. DAGs the target holds and the workspace does not are
  reported, and with `--prune` paused; nothing is ever deleted. `--prune`
  applies nothing while a project cannot be read (a `dexaflow.yaml` that does
  not parse hides its `dag_id`) or when it would pause more DAGs than
  `--max-prune` (by default the number of projects), and needs `--yes`
  without a terminal. The comparison is the one `dexaflow status` makes, with
  the same content label as `deploy`. `--dry-run` builds, pushes and changes
  nothing, so it works as a CI check or an Argo CD hook. The exit code is 0
  when the target matches (or every change was applied), 1 when a dry run
  found something to change or a behind DAG was left alone, and 2 when
  something could not be read, a change failed or was refused.
  `--output json` prints one stable JSON document. (#1708)
- **`dexaflow promote` moves a version between targets without a build.**
  `dexaflow promote <dag_id> --from <target> --to <target> [--version <v>]`
  reads the source's current version (or the one `--version` names, a label
  first, then a version number) and registers the same `dag.json`, with the
  same image digest, on the destination. An image that is not pinned by digest
  is refused. When the destination pulls from another registry (`--registry`,
  the `--to` target's registry, or its cluster's `deploy.defaults.registry`),
  the image is copied there by digest, layers and platforms included, before
  the register. The destination registers it through the same
  `POST /api/v2/dags/{dag_id}/versions` as a deploy, after its dry run, so its
  admission checks and the paused-at-creation rule apply and an existing DAG
  keeps `is_paused`. `--dry-run` says what would be copied and registered,
  `--output json` prints one JSON document, and each control plane gets its
  own token (`--from-token`, `--to-token`, else the session saved for its
  server). The register takes `promoted_from` (a target name) and
  `promoted_from_server`, recorded as the caller's claim in its
  `dag.version.register` audit entry, and
  `GET /api/v2/dags/{dag_id}/dagVersions/{version_number}/spec` serves the
  `dag.json` of any registered version to a caller with read on dags (an API
  token with the `read` scope), which the source side of a promote needs; the
  destination side needs only a deploy token. A copy keeps the repository
  path under the destination registry and never moves an existing tag. (#1708)
- **`dexaflow auth login --device` signs in with single sign-on from a machine
  with no browser**, such as an SSH session or a container. The command prints
  a page and a short code; you open the page in a browser on any device, sign
  in through the cluster's own OIDC flow (the same tenant pin, role mapping and
  audit as the UI), then enter the code and approve on a page that shows it
  and asks you to confirm it matches your terminal. The CLI polls
  `POST /api/v2/auth/cli/token` with the device grant (`authorization_pending`,
  `slow_down`, `access_denied`, `expired_token`, as in RFC 8628) and saves the
  same token as any other login. The flow is served by Dexaflow, so the IdP
  needs no device endpoint and no change. With no flag, `auth login` picks it
  by itself when the server serves it and the session has no browser
  (`SSH_CONNECTION`, or Linux with no display); `--sso` keeps the browser
  sign-in. The approval page shows when and from which address the sign-in
  started. Codes are stored only as keyed hashes in a new table (migration
  045) shared by every replica and are swept about 20 minutes after they
  start; codes are entered only after the sign-in and wrong ones are limited
  per account, starts and polls are rate limited per address (IPv6 by /64),
  an address holds at most five sign-ins in progress, each is approved once
  and redeemed once, and no token is stored. `GET /api/v2/auth/methods` gains `device`, and
  `pkg/client` gains `StartCLIDeviceLogin` and `PollCLIDeviceLogin`. (#1704)
- **A DAG version records where it was built.** `dexaflow deploy` and
  `dexaflow push` send the git commit and repository of the project, the CI
  pipeline run (GitHub Actions, GitLab CI, Jenkins, Buildkite, CircleCI), the
  builder, the base image and the CLI version with the register, as the new
  optional `build_commit`, `build_repo`, `build_pipeline_url`,
  `build_builder`, `build_base_image` and `build_cli_version` query
  parameters of `POST /api/v2/dags/{dag_id}/versions` (and its dry run). The
  server validates them (bounded sizes, http or https URLs without
  credentials, no control characters), stores them with the version it
  creates (migration 046 adds the nullable `dag_versions.build_info`) and
  records them in the `dag.version.register` audit entry.
  `GET /api/v2/dags/{dag_id}/dagVersions`, `.../dagVersions/{n}` and the
  rollback answer return them as `build_info`, next to Airflow's fields, `dexaflow dags versions` shows the commit, and
  `dexaflow promote` forwards them to the destination. Build info is not part
  of `dag.json`: it changes neither the spec hash nor the version label, and a
  re-push of registered content keeps the first build info. (#1702)
- **`dexaflow ci init <github|gitlab|cloudbuild|generic>` writes a deploy
  pipeline for the workspace.** It writes `.github/workflows/dexaflow-deploy.yaml`,
  `.gitlab-ci.yml` or `cloudbuild.yaml` at the top of the repository, and
  `ci/dexaflow-deploy.sh`, which every pipeline runs (`generic` writes the
  script alone). On each push to `--branch` (`main` by default) the pipeline
  installs this CLI's release (or `--cli-version`) with `install.sh`, and uv
  so dependency images are built from wheels, logs in to the workspace's
  registries the way the CI system does natively, and runs
  `dexaflow deploy --all --changed-since <base> --yes --output json`, or
  every DAG when there is no base. On GitHub the base is the commit of the
  workflow's last successful run on the branch, so a failed or cancelled run
  is caught up by the next one; on GitLab it is the last successful push
  pipeline when the job has a `read_api` token (`DEXAFLOW_GITLAB_API_TOKEN`),
  else the commit before the push. The GitHub job runs in an environment
  (`--environment`, `production` by default), only from the deploy branch,
  installs the CLI with the setup-dexaflow action of the same release, and
  pins every action by commit SHA; the GitLab and Cloud Build images
  are pinned by digest, and uv is installed with `--require-hashes`. The control plane comes from
  `DEXAFLOW_SERVER_URL`, or from the workspace target (`--target`, else
  `default_target`), and the token from the CI secret `DEXAFLOW_TOKEN`, a
  deploy token from `dexaflow auth create-token --scope deploy`. A Markdown
  summary of the deploy goes to the GitHub job summary, to GitLab artifacts,
  or to the log. Docker is used only when a project needs a real build and
  no remote builder is configured: the GitLab job then runs Docker in Docker,
  and says which projects need it. An existing file is never overwritten
  without `--force`; `--stdout` prints the files instead. The CI recipes of
  the CI/CD page are now the files this command writes, checked by a test.
  (#1708, #1709)
- **Builds that need a real Dockerfile build run on Google Cloud Build.**
  With `build.remote_builder.cloud_build.project` in `dexaflow.yaml` (or
  `remote_builder` on a target or in the workspace `defaults`), a build no
  daemonless path covers goes to Cloud Build instead of a local container
  daemon: a project that ships its own `Dockerfile`, and the dependency image
  of a split build that cannot come from wheels (`system_packages`, a package
  without a wheel, uv missing), after which the DAG code is appended through
  the registry as before. The CLI lists the build context with your
  `.dockerignore` and `exclude_paths` applied, packs it with the Dockerfile,
  and runs `gcloud builds submit --async` with the project, and the optional
  region, private worker pool and service account, streams the build log
  (or names the `gcloud logging read` command for a build with its own
  service account), and cancels the build on Ctrl-C. Cloud Build pushes the
  image to Artifact Registry or GCR; the digest the deploy registers is read
  from the registry and must match the one the build reports. No Docker and
  no `docker login` are needed, only `gcloud auth login` and the roles the
  builders page lists. The archive stays in the project's Cloud Build source
  bucket, and secret-looking files in it are warned about. `linux/amd64`
  only; another platform, a build that is not pushed, or gcloud missing
  while the daemon's tool is on `PATH` keeps the local daemon, and the
  `builder:` line says why. When the registry refuses this machine's push
  credential, only a whole build on Cloud Build goes on, with a note. The
  block is not part of the content label (#1706, ADR 0083).
- **`min_idle_workers` in `dexaflow.yaml`.** A DAG declares the idle warm
  workers it wants kept for its current version with a top-level
  `min_idle_workers: N` (0 to 100), and the compile copies it into `dag.json`,
  where the warm pool reconciler reads it. With warm pools on, an unpaused DAG
  that declares it is prewarmed as soon as a version becomes current; the
  server clamps it to `execution.max_pool_size`, and with warm pools off it
  does nothing. Changing it changes the version label, so it makes a new
  version whose pool replaces the previous one. A server older than 0.5.4
  accepts the key but applies it only while a run of the version is active.
  Before, the key was refused by the authoring schema, so only a
  hand-made `dag.json` could reach the prewarm. A DAG with `staging.enabled`
  cannot be warm, so the compile refuses the key on one. A legacy
  `leoflow.yaml` accepts it too. (#1707)
- **A `setup-dexaflow` GitHub Action and a `dexaflow-cli` image install the CLI
  in a pipeline without piping `install.sh` into a shell.**
  `uses: dexadata/dexaflow/.github/actions/setup-dexaflow@v0.5.4` with
  `version: v0.5.4` (`latest` is refused) installs that release for the
  runner's OS and architecture. On every run, cached or not, it verifies the
  cosign signature of `checksums.txt` against the release workflow at that
  tag with a pinned cosign, and the archive against `checksums.txt`; it
  caches the release files per version, puts `dexaflow` on `PATH`, exports
  `server-url` as `DEXAFLOW_SERVER_URL` and outputs the installed version. Every release now also publishes
  `ghcr.io/dexadata/dexaflow-cli:<tag>` for `linux/amd64` and `linux/arm64`,
  signed like the other images: the CLI with Python 3.13, git and uv, and no
  Docker, so GitLab CI, an Argo CD hook or a Flux Job runs `dexaflow deploy`
  or `dexaflow sync` with the daemonless builders and no install step. The
  CI/CD page uses the action in its GitHub recipes and documents the image.
  (#1708)

### Changed

- **The split `api` pods no longer mount a ServiceAccount token.** The api role
  never calls the Kubernetes API and its ServiceAccount was already bound to no
  Role, so the Helm chart now sets `automountServiceAccountToken: false` on the
  `api` Deployment. The `scheduler` Deployment, and the single Deployment when
  split mode is off, keep the token because they create the task pods. Cloud
  identity for the object log sink (IRSA, EKS Pod Identity, GKE Workload
  Identity) does not use this mount. A sidecar that reads the default token mount
  can get it back with `split.api.automountServiceAccountToken: true`.
- **The task base image runs pip 26.2.1 on every Python line.** The 3.10, 3.11
  and 3.12 images used to keep the pip their slim base shipped with (23.0.1,
  24.0 and 25.0.1), which carried six or seven fixable findings each, including
  CVE-2025-8869; all four lines now upgrade to the same pinned pip before
  installing anything. A DAG image installs its `requirements:` with this pip, so
  builds on 3.10 to 3.12 now resolve with pip 26, as 3.13 already did. The
  urllib3, msgpack and setuptools copies that pip vendors are still at versions
  Trivy flags as HIGH (no pip release vendors fixed ones yet); they are reachable
  only while pip runs at image build time and are accepted in `.trivyignore.yaml`
  until the end of 2026, scoped to those vendored versions (#1299).
- **Helm: `taskNamespace` now defaults to the release namespace (#1682).** The
  chart used to default it to the literal `leoflow`, so `helm install -n dexaflow`
  without `--set taskNamespace=...` rendered the executor Role, RoleBinding and
  agent CA ConfigMap into a `leoflow` namespace (failing the install when it did
  not exist) and sent task pods there. An unset value now means the release
  namespace on a fresh install. On `helm upgrade` an unset value keeps the
  namespace the running control plane already uses, read from its Deployment,
  so existing installs that relied on the old default keep their task pods and
  RBAC in `leoflow`. An explicit `taskNamespace` always wins. `helm template`,
  ArgoCD and Flux cannot read the live release: if task pods run in `leoflow`
  today under a different release namespace, set `taskNamespace: leoflow` before
  upgrading. The server's own `executor.task_namespace` default is unchanged.
  See "Upgrading to 0.5.4: the task namespace default" in the upgrade guide.
- **A task pod the cluster stopped no longer spends the task's retries.** When the
  kubelet shut a node down gracefully (a spot or preemptible reclaim), evicted a
  pod under node pressure, the scheduler preempted it, or the kubelet refused it
  at admission, the pod reconciler settled the task as a task failure, so it
  consumed one of the task's `retries` and a task with `retries: 0` failed its
  run. A pod that vanished with its node was already an infra failure, so the
  outcome depended on how the node died. The reconciler now reads the pod's
  `DisruptionTarget` condition and its reason (`Evicted`, `Shutdown`,
  `NodeShutdown`, `Terminated`, `OutOfcpu`, `OutOfmemory`,
  `UnexpectedAdmissionError`) and settles such a pod on the infra rail of ADR
  0051, with an `error_message` starting `pod_disrupted:`: the task is re-placed
  on the infra budget without spending a retry. A durable SUCCESS or RESCHEDULE
  record still wins, and an `OOMKilled` task container is still a task failure,
  as is a pod evicted for exceeding a limit of its own (a container or pod
  ephemeral-storage limit, or an emptyDir `sizeLimit`); only a node-pressure
  eviction counts as infra (#1595).
- **A release moves its public pointers only after it passed every check.** The
  Helm chart used to be pushed about 30 seconds after the tag, before any image
  it references existed, and a GA became the Latest GitHub release (what
  `install.sh` installs without a pinned version) before the install and upgrade
  smokes ran; on v0.5.3 `helm upgrade` failed on `ImagePullBackOff` for over an
  hour. A tag now publishes only versioned artifacts and a release that is not
  Latest. A final promote step, which runs once the smokes, image builds and
  signature checks are green, verifies with cosign that every referenced image
  exists and is signed, then pushes the chart, re-points the moving
  `dexaflow-runtime:py3.N` tags and marks the release Latest. A release
  candidate gets its chart but never moves `py3.N` or Latest, and neither does a
  patch of an older minor. Pinned versions (`vX.Y.Z`, `py3.N-vX.Y.Z`) can still
  be pulled as soon as they are built. (#1684)
- **The embedded web UI is now the Apache Airflow 3.3.2 UI (was 3.2.1).** The
  bundle is still the unmodified upstream SPA, rebranded nav links only. The
  control plane serves what the 3.3 UI reads: `GET .../dagRuns` and `GET
  .../dagRuns/{dag_run_id}/taskInstances` name `next_cursor` and
  `previous_cursor` in the body when the request carries `cursor` (the 3.3 runs
  and task instance tables page that way and send no offset; requests without
  `cursor` get the same body as before); the task instance Mark-as PATCH and its
  `dry_run` answer the `TaskInstanceCollectionResponse` Airflow declares (the
  bare instance crashed the 3.3 Mark-as dialog); `POST
  .../dagRuns/{dag_run_id}/clear` clears a whole run (`only_new` is refused with
  400); `GET /ui/gantt/{dag_id}/{run_id}` serves every attempt of the run;
  `GET .../dagRuns` and `GET .../dagRuns/{dag_run_id}` name each run's pinned
  version in `dag_versions`, so the Clear dialogs no longer force "run with
  latest bundle version"; and grid runs carry `has_note`, runs `partition_date` (null), the
  dashboard counts `awaiting_input` and the lower-bound flags. The 3.3 calls
  Dexaflow does not serve yet (the runs table bulk Clear, Mark and Delete, task
  group marking, partition clearing, the asset and task state stores, pending
  partitioned runs) answer `501` "not available in Dexaflow yet" instead of
  `404`, and their list reads answer empty; a state store PATCH no longer
  reaches the task instance Mark-as handler. Mark as failed
  and Clear were re-verified in a browser against the new bundle: the state
  badge updates without a reload and the page stays responsive
  (apache/airflow#67883, #67884), and each attempt tab after a Clear loads its
  own log (#241). (#835)
- **One wide fan-out no longer stalls scheduling for every tenant.** With
  synchronous dispatch (the default) and the default Kubernetes client limit of
  5 requests a second, a run with thousands of ready tasks spent every tick's
  30 s step timeout creating pods: no other run of any tenant advanced and no
  cron run was created, so with `catchup: false` those slots were lost. A tick
  now spends at most `scheduler.dispatch.tick_budget` (default `5s`) on
  dispatch; the remaining ready tasks stay `scheduled` with no dispatch attempt
  charged, and the next tick starts at the run after the one that was cut. Due
  cron runs are created before the tick dispatches. A pod create the client
  rate limiter refuses before sending it is now treated like a full dispatch
  buffer (offered again next tick) instead of a failed dispatch, so it no longer
  counts toward the attempts that end in `dispatch_failed`. The new
  `scheduler.dispatch.max_per_tenant_per_tick` (default `0`, no cap) bounds how
  many tasks one tenant dispatches in a tick. Set `tick_budget` to `0s` for the
  previous behavior.
- **A short control plane, Postgres or Redis outage no longer fails a task as
  the user's failure.** The agent used to read its task spec once and push its
  return value once, and the control plane answered every store error with gRPC
  `Internal`, which the agent did not retry. A Postgres failover, a Redis
  restart or a rolling restart of a single control-plane replica therefore
  failed every task that started or finished inside it, spending the task's
  retries (none by default). The agent now retries `GetTaskSpec`, the variable,
  connection and XCom reads and `PushXCom` with jittered backoff for up to 2
  minutes of wall time per phase (all the reads before the task runs share one
  budget, all the output pushes another, and the time inside each try counts),
  retries an `Internal` answer to its state report for up to 2 minutes of
  backoff, and the control plane answers a store outage with `Unavailable`.
  The status message the task sees is unchanged and still redacted. An outage
  longer than 2 minutes fails the attempt as before. Refs #1594.
- **The agent notices a silent control plane in seconds instead of minutes.**
  The agent's gRPC channel had no keepalive and its calls had no deadline, so a
  control plane that stopped answering without closing the connection (a lost
  node, a hung process, a partition) froze the agent: one heartbeat never
  returned, the heartbeat loop stopped and the healthy task was reaped as
  `agent_lost` after 90 seconds, and a warm worker waiting for work held its
  pod until the kernel gave up on the socket. The agent now pings an idle
  channel after 20 seconds and drops it when a ping goes unanswered for 10
  seconds, and every unary call has a deadline (10 seconds for a heartbeat, 30
  seconds for the rest). The control plane's keepalive enforcement already
  permits these pings and still sends none of its own. Fixes #946.
- **The default DAG version label follows the DAG's content.** Without
  `--dag-version`, `dexaflow compile`, `deploy` and `build` now label a DAG
  `<git describe --tags --always>-<hash>`, or `dev-<hash>` outside git, where
  the hash covers the DAG source, `include_paths`, the dbt project and
  `dbt.manifest`, a project Dockerfile and its `.dockerignore`, the resolved
  `dexaflow.yaml` and the CLI version. Deploying edited code again, from a
  dirty tree or from a folder outside git, no longer fails with `409` after a
  full build and push, and each DAG of a workspace gets its own label. Before
  building, `deploy` now asks the control plane for the DAG's versions: when
  the label is the current version it prints `already deployed as <label>` and
  skips the build, push and register (`--trigger` still runs), so re-running a
  CI job on unchanged sources succeeds; when the label belongs to an older
  version it stops before building, since rolling back is not supported yet
  (#1702). A `401` on that check stops the deploy, a `403`, a network error or
  a `5xx` after one retry lets it proceed, and the new `--force` flag skips the
  check. A deploy that registers content the server already holds now warns
  that nothing new was registered. The label is a valid image tag, so a git tag like
  `release/v1` or `v1+build` no longer breaks `tag_strategy: version`. With
  that default strategy a tagged release is now pushed as `:v1.2.3-<hash>`
  instead of `:v1.2.3`; set `tag_strategy: git_tag` to keep the plain release
  tag. `git_tag` now tags with the git tag on the project's `HEAD` and `custom`
  with the version label; both used to act as `git_sha`. A `409` on `deploy` or
  `push` now explains which way out applies. An explicit `--dag-version` is
  used unchanged and never checked. (#1703)
- Behavior change: **New DAGs are now paused at creation, as in Airflow.** A DAG registered for
  the first time starts paused, so its schedule creates no run, catchup
  included, until someone unpauses it (UI switch or `dexaflow admin dags
  unpause <dag_id>`); a manual trigger is accepted and its run waits in
  `queued` until the unpause. Until now a new DAG started
  active and a scheduled one began creating runs right after its first deploy.
  The server setting `dags_are_paused_at_creation`
  (`DEXAFLOW_DAGS_ARE_PAUSED_AT_CREATION`; on Helm the chart value
  `config.dagsArePausedAtCreation`)
  defaults to `true`; set it to `false` to register new DAGs active as before.
  A DAG can decide for itself with Airflow's `is_paused_upon_creation`
  argument, which the parser now compiles into `dag.json` and which wins over
  the setting. Both apply only on creation: a redeploy never pauses or
  unpauses an existing DAG, so DAGs that exist before the upgrade keep their
  state; a DAG deleted and deployed again comes back paused. A DAG that
  already passes `is_paused_upon_creation` now compiles into a different
  `dag.json`, so its spec hash changes: redeploy it under a new
  `--dag-version`, since the same version label is refused with 409.
  `dexaflow lite` registers new DAGs active, so a DAG run locally keeps
  its schedule from the first save. The DAG details API now reports the DAG's
  real `is_paused_upon_creation` (null when unset) instead of a constant
  `false`. (#1705)
- Behavior change: **a run of a paused DAG now waits in `queued` until the DAG
  is unpaused, as in Airflow 3.** Until now only scheduled run creation
  checked the pause: a manual trigger (UI, `POST /api/v2/dags/{id}/dagRuns`,
  `dexaflow runs trigger`, `dexaflow deploy --trigger`) or a cleared run of a
  paused DAG started at once. The scheduler now leaves a queued run of a
  paused DAG alone: no task instance is created and nothing is dispatched.
  The API is unchanged and still answers with the queued run. A waiting run
  still counts toward `max_active_runs`, and when a clear puts a running run
  back in `queued`, its tasks that are still running keep counting toward
  `max_active_tasks` and their pool's slots. Unpausing the DAG (UI switch or
  `dexaflow admin dags unpause <dag_id>`) starts the waiting runs on the next
  scheduler tick; the unpause does not hold back queued runs past
  `max_active_runs`. Runs in `running` keep going when their DAG is paused.
  A run that a clear put back in `queued` waits like any queued run, even
  while some of its tasks run: those tasks finish, and nothing downstream or
  retried starts until the unpause. Since new DAGs are paused at creation, a first
  `dexaflow deploy --trigger` now leaves its run queued until you unpause the
  DAG. `dexaflow lite` registers new DAGs active, so the local loop is
  unaffected. (#1705)
- The MCP `unpause_dag` tool now plans first whenever the paused DAG has
  queued runs waiting for the unpause (runs triggered or cleared while it was
  paused), even when the DAG has no schedule, and the plan says how many
  queued runs will start. `apply_plan` refuses an unpause plan when more runs
  are queued than the plan showed. The `clear_task` description says that a
  clear on a paused DAG waits until the unpause. (#1705)
- **`pkg/client`: `ClientInterface` and `ClientWithResponsesInterface` gain
  the API token methods.** `CreateAPIToken`, `CreateAPITokenWithBody`,
  `ListAPITokens` and `RevokeAPIToken` (and their `WithResponse` variants) are
  new methods of the generated interfaces. Code that only calls the client is
  unaffected; a type of your own that implements one of these interfaces (a
  hand-written mock, for example) must add the new methods, or embed the
  interface, to keep compiling. (#1708)
- Behavior change: `dexaflow deploy` no longer goes to `http://localhost:8080`
  when no server is set anywhere (no `--server`, `--target`,
  `DEXAFLOW_SERVER_URL` or `server_url`). It stops before building and says
  how to set one; a pipeline that relied on the default passes
  `--server http://localhost:8080`. A machine set up for Lite (`dexaflow
  setup`) keeps the local default. Other commands are unchanged. (#1705)
- Breaking change in the Go client `pkg/client`: the register operation gained
  the optional `is_paused` query parameter, so `RegisterDagVersion`,
  `RegisterDagVersionWithBody`, their `WithResponse` variants, the matching
  `ClientInterface` and `ClientWithResponsesInterface` methods, and
  `NewRegisterDagVersionRequest` / `NewRegisterDagVersionRequestWithBody` now
  take a `*RegisterDagVersionParams` argument. Callers pass `nil` to keep
  today's behavior. The HTTP API itself is unchanged for existing callers:
  the parameter is optional, and the answer only gains the `dag_created` and
  `is_paused` fields. (#1705)
- **Task logs print `[dexaflow]` lifecycle lines, and the scaffold and first
  tutorial start from a workspace.** The lines the task runtime writes around
  your code (`loading`, `pulled`, `returned`, `running on_failure_callback`)
  now start with `[dexaflow]` instead of `[leoflow]`; a log search or alert
  that matches the old prefix needs the new one for images built with this
  release. The `dag.py` that `dexaflow init` and `dexaflow new` scaffold has a
  plain docstring, and "Build your first DAG" now starts with
  `dexaflow workspace init` and `dexaflow new`, the layout you deploy from
  (#1709).
- **deploy reads the image digest from the registry.** After the container
  tool builds and pushes, `dexaflow deploy` (and `compile --build --push`
  for a multi-platform build) reads what the tag names from the registry
  itself, with the credentials `docker login` or your cloud's credential
  helper already wrote, instead of asking the tool with `inspect` and
  `manifest inspect`. `deploy --skip-build` therefore registers an image any
  tool pushed (a CI job, a cloud builder, another machine) without a container
  tool or a local copy of the image, so the `docker pull` the split pipeline
  recipe needed is gone. Only a registry on `localhost`, a `*.localhost` name
  (as k3d names its registries) or a loopback address may answer over plain
  HTTP; every other one, private addresses included, is read over verified
  TLS. `*.localhost` names are never sent through a proxy (#1706, ADR 0075).
- **`dexaflow deploy` with no registry names the right sign-in for each kind of
  registry.** The error used to end with `docker login ghcr.io` for everyone. It
  now lists the cloud CLI session the CLI reads for Artifact Registry and GCR
  (`gcloud auth login`), ECR (`aws sso login`, `aws configure`, environment
  credentials or an instance role) and ACR (`az login`), `docker login
  <registry>` for any other registry, and that a build by a local container
  tool pushes with that tool's own login, which the deploy preflight names.
- **A new install's bootstrap admin is `admin@dexaflow.local`.** A first
  `dexaflow setup` proposes it, and a server started with a bootstrap password
  and no `DEXAFLOW_BOOTSTRAP_EMAIL` creates it. An existing install keeps
  `admin@leoflow.local` and logs in as before: the server resolves the default
  address to that admin when it exists and the new one does not (or when only
  the old one holds the admin role), and logs that it kept it, so no second
  admin is created and the user is never renamed. The same resolution covers a
  Lite reinstall over a kept datastore, the `dexaflow lite` ready banner,
  `dexaflow lite reset-password` and the login hint. The Google SSO Helm example
  now lists `admin@dexaflow.local` in `breakGlassEmails`; an older install keeps
  listing `admin@leoflow.local`. (#1709)
- **`dexaflow compile --build --push` and `dexaflow push` register the image
  by digest.** `compile --build --push` now writes the pushed image as
  `<repository>@sha256:<digest>` into `dag.json`, from the read of the pushed
  digest that `dexaflow deploy` already makes, and prints it in its summary.
  When only that read fails (the push succeeded), the compile keeps the tag
  and warns with the reason and the fix; `deploy` still stops there.
  `dexaflow push` resolves an image `dag.json` names by tag to its digest in
  the registry before registering it, with the credentials `deploy` reads and
  the `registry.auth_method` of the project (the dag.json's directory, the
  working directory, or the new `--project <dir>`), and takes `--image <ref>`
  to register another image: a tag that must resolve, or a pinned reference
  used as given; an invalid reference is refused before anything is read.
  When the registry cannot be read for a tag from `dag.json`, `push`
  registers the tag with a warning that says why, and a server under
  `deploy.require_digest: enforce` refuses it with an error naming the reason
  and the fix. The split pipeline therefore passes `enforce` and its versions
  can be promoted. (#1703)
- **With warm pools on, a deploy drains the previous version's warm pool, and
  a DAG that declares `min_idle_workers` gets the new version's pool before its
  first run.** The warm pool reconciler keeps a pool for the version of an
  active run only while that version is its DAG's current one. When another
  version becomes current (`dexaflow deploy`, `dexaflow promote`,
  `dexaflow rollback` or `PUT /api/v2/dags/{dag_id}/currentVersion`), the
  previous version's idle workers are deleted at the next reconcile, and a
  worker serving an attempt finishes it first; runs already in flight keep
  their version, and their later attempts take dedicated pods. The current
  version of an unpaused DAG that declares `min_idle_workers` gets that many
  idle workers (up to `execution.max_pool_size`) as soon as it is current,
  even with no run, within `execution.max_warm_pods_per_tenant`: prewarmed
  pools share what the cap leaves after the idle floors of the tenant's
  versions with an active run, by DAG id; a pool whose share drops shrinks
  with `execution.worker_idle_ttl`, and a run's idle floor is created at
  once on top of those workers until they retire (counted as
  `warm_pool_run_floor_over_retiring_prewarm`); a tenant whose prewarm
  floors do not fit is logged and counted as `warm_pool_prewarm_rationed`
  when that set changes. The operator floor `execution.min_idle_workers`
  prewarms nothing: it still applies from a version's first run, as before.
  The server
  logs each prewarm and drain and counts them in
  `dexaflow_scheduler_decisions_total` (`warm_pool_prewarm_started`,
  `warm_pool_drain_started`). The deploy's `warm pool` line now says the
  workers are warming, start when the DAG is unpaused, or start with the
  version's first run, and that the previous pool is draining. Warm pools
  stay off by default. (#1707)
- **`compile --build` and `deploy` warn when a project Dockerfile shadows
  `dexaflow.yaml`.** A project Dockerfile is built as-is (ADR 0003), so
  `base_image`, `dependencies`, `connectors`, `system_packages` and
  `include_paths` do not reach the image. The build now prints a warning naming
  each of them the project's own `dexaflow.yaml` (or legacy `leoflow.yaml`)
  sets, instead of building an image without them in
  silence. `build.context` (other than `.`) and `build.labels`, accepted and
  applied by nothing, now earn a warning from `validate`, `compile` and
  `deploy`, and the JSON schema describes both as ignored. (#1709)

### Fixed

- **A trusted-issuer outage no longer reads as failed browser sign-ins.** When
  the issuer's JWKS cannot be downloaded, the handoff at `POST
  /api/v2/auth/session` now answers `503` (or sends the browser to the
  external sign-in with `error=server_error`) and writes no
  `issuer.login.failure` audit row, as the bearer path already did. A request
  waiting for another request's JWKS download now gives up when its own
  deadline or cancellation arrives instead of waiting for the download's
  timeout. (#1588)
- **`@task(...).override(...)` compiles.** A DAG that names its fanned-out
  TaskFlow tasks with `estimate.override(task_id=f"estimate_{n:02d}")(n)`, the
  standard Airflow 3 spelling, failed `dexaflow compile` and Lite with
  `AttributeError: 'function' object has no attribute 'override'`. The parser now
  supports `.override(**kwargs)` with Airflow's semantics: the arguments are the
  ones `@task(...)` takes (`task_id`, `retries`, `retry_delay`,
  `execution_timeout`, `trigger_rule`, `pool_slots`, ...), merged over the
  decorator's, the original task is left unchanged, and the call can be chained.
  Each overridden task runs the decorated function under its own task_id.
  `on_failure_callback` in `.override(...)` is refused with a clear error (the
  runtime reads it from the decorator), and `.override(...).expand(...)` stays
  refused like any dynamic task mapping. (#1681)
- **Lite accepts a workspace whose DAGs pin different versions of the same
  package.** `dexaflow lite` refused to start when two projects pinned, for
  example, `pandas==1.5.3` and `pandas==2.2.3`, with "a shared venv cannot host
  conflicting versions". That check was left over from the single shared venv:
  Lite already provisions one venv per DAG under
  `~/.dexaflow/dev/venvs/<dag_id>/` and runs each task with its own DAG's
  interpreter, so the pins never meet. The workspace now resolves and each DAG
  installs its own pins, as the local dev loop docs describe. A dependency entry
  that is not a pip specifier is still reported with its project before any venv
  is built (#1679).
- **A lost task attempt is no longer hidden behind 100 live ones.** The pod-lost
  and dispatch-lost reapers always listed the 100 oldest candidates and deferred
  every one whose pod was alive, so with 100 or more older attempts running or
  Pending (long tasks, or a capacity shortage) a newer attempt whose pod vanished
  before its first heartbeat, or whose create never happened, was never examined:
  it kept its pool slot and its `max_active_tasks` charge and its run never
  finished. Both lists now page by keyset and keep their place across reaper
  cycles, so such an attempt is reaped within one extra 30 s cycle per 100
  candidates ahead of it. The dispatch-lost threshold is now applied in the query,
  like the pod-lost grace, so rows inside it never take a slot. The Lite passes
  over running attempts page the same way (#1597).
- **Task ids that differ only by case, `_` or `.` no longer share a pod
  teardown.** The `leoflow.io/task-id` pod label is lowercased and maps `_` and
  `.` to `-`, so two tasks of one run such as `load_a` and `load-a` got the same
  label. Tearing down one stopped the other's live pod, and the presence read of
  a task with no pod saw its sibling's pod, so its pod-lost and dispatch-lost
  reaps deferred forever. Task pods now carry their exact task id in a
  `leoflow.io/raw-task-id` annotation, and the teardown, the pod-presence check
  (live and cached) and the reconciler's infra confirmation filter on it. Pods
  created before this release have no annotation and keep matching on their
  labels (#1598).
- **A scheduler leader cut off from its database now steps down.** The leadership check and the campaign attempt ran with no deadline on a session with no statement timeout, so when the database host disappeared without a TCP reset (a failover that moved its address, a partition, a lost node) the leader waited on the dead socket for about 15 minutes without stepping down, while a follower on the new primary could take the lock: two schedulers at once. Each check and attempt now runs under a deadline of one check interval (5 s), a check that cannot confirm the lock in time counts as failed, and the leader steps down after 3 of them. The leader session also asks Postgres for TCP keepalives and a 60 s `tcp_user_timeout`, so the server frees the lock of a vanished leader within about a minute instead of about two hours. (#1599)
- **One connection no key can decrypt no longer empties the connections list.** A connection whose `extra` no configured secret key opens (after a key rotation that dropped the old key, for example) made `GET /api/v2/connections` answer 500 for every connection of the tenant, so the Admin Connections page showed nothing. The list now returns every connection and shows that one with its `extra` set to `null` and `extra_unreadable: true`, logging a warning, so the Admin page can still open it; reading or updating it alone answers 500 with a message that names the connection and how to recover (add the old key back as a later `DEXAFLOW_SECRET_KEY` entry, or delete the connection and set it again). Variables got the same treatment in 0.5.4. (#1677)
- **A clear moves a task to the pool its new version names, and task instances
  report their real pool and size.** A clear that re-runs a task on a newer
  version (`run_on_latest_version`) took the task's `pool_slots` from that
  version but kept the pool the task had before, so a task the new version
  moved to another pool was still charged to the old one: the pools API counted
  it there while the admission gate charged the new pool. The clear now
  re-binds the pool together with the size; a task moved back to the default
  pool is charged to `default_pool`, and a task the version no longer declares
  keeps its pool. Task instance responses (the list, the single instance and
  its tries) reported `pool: default_pool` and `pool_slots: 1` for every task;
  they now report the pool and size the instance is charged, and the task
  definition endpoints report the pool and size the spec declares. (#1589)
- **A reclaimed warm attempt is no longer failed as `dispatch_lost` the moment
  it is re-dispatched.** With warm pools on, an attempt a warm worker was
  handed but will not run is moved back to scheduled and dispatched again. That
  re-place kept the first episode's `queued_at`, so when the attempt had already
  waited past the 3 minute dispatch-lost threshold the reaper failed it as
  soon as it was queued again, spending an infra attempt. The re-place now
  clears `queued_at`, the way a buffered re-offer already did, so the
  re-dispatched attempt starts a fresh dispatch-lost clock.
- **A slow dispatch buffer no longer has its tail failed as `dispatch_lost`.**
  With buffered dispatch on (`scheduler.dispatch.buffer_size` above 0), a task
  is recorded `queued` when the buffer accepts it, so the 3 minute
  dispatch-lost clock ran while the request still waited in memory. A buffer
  that took longer than that to drain (512 requests at the default client QPS
  with garbage collection sharing it) had its tail reaped although nothing was
  lost, spending infra attempts and wasting pods. A request that waited in the
  buffer more than half the dispatch-lost threshold (90 s) is now not
  dispatched: its task goes back to scheduled with no dispatch attempt charged
  and a fresh `queued_at`, and is offered again on a later tick. The warning
  `dispatch request waited in the buffer past its bound` is logged for each.
- **Scheduler loop and dispatch metrics are now written.**
  `dexaflow_scheduler_loop_duration_seconds` was registered and scraped but
  nothing in the loop observed it, so every dashboard built on it showed an
  empty histogram that read as healthy. Every leader tick now observes it. The
  scheduler also counts released retries in `dexaflow_task_retries_total`,
  buffered dispatch observes `dexaflow_dispatch_latency_seconds`, the
  `dexaflow_dispatch_queue_depth` gauge falls back to 0 as workers drain the
  queue (it used to keep its last high value), and every task pod create is
  counted in `dexaflow_pods_created_total` with its latency in
  `dexaflow_task_pod_creation_duration_seconds`. The legacy `leoflow_*` names
  carry the same values.
- **Operators built on the Task SDK's resumable jobs run without `durable=False`.**
  `BigQueryInsertJobOperator` and any other operator using `ResumableJobMixin`
  (Airflow 3.3) read `ti.stats_tags` before submitting their job, and the task
  instance the runtime hands operators had no such attribute, so the task failed
  before doing any work unless the DAG passed `durable=False`. The task instance
  now carries `stats_tags` (`dag_id` and `task_id`). The job is still submitted
  fresh on each attempt, as with `durable=False`: Dexaflow does not keep the task
  state store yet, and the operator logs that crash recovery is disabled. (#1710)
- **A running warm-pool attempt is no longer failed as `pod_lost` because its
  binding was missed.** A warm attempt whose worker binding did not land ran
  unbound, so the pod-lost reaper failed it as `pod_lost` 60 s after it started
  and killed the running task, and the reconciler could scale its worker down.
  The binding was missed when the worker acked before the tick recorded the task
  `queued` (the default synchronous dispatch), when the write hit a database
  error, or when the ack arrived after the 30 s lease. An ack now binds while the
  task is still `scheduled`, a failed binding write is retried with backoff, and
  a late ack still binds the attempt for up to 5 minutes after its lease expired.
  A worker whose lease expired is also no longer offered a second assignment
  while its ack can still arrive. (#1600)
- **The warm-pool reconciler no longer deletes a worker that took an attempt
  during its check.** The reconciler read which warm workers were busy once, at
  the start of a check, and then issued its creates and deletes at the
  Kubernetes client's rate limit, which takes minutes on a large pool. A worker
  that was assigned an attempt in the meantime still counted as idle and could
  be deleted as excess, killing the attempt. Every delete of a check now runs
  before any create, and the reconciler re-reads the busy workers right before
  each delete and keeps any worker that is busy, or every worker when that read
  fails. (#1601)
- **Version and image tags come from the project's own git repository.** The
  `git describe` and commit sha behind the default version label and
  `tag_strategy: git_sha` ran in the directory the CLI was started from, so
  `dexaflow deploy ../etl` labeled the DAG with another repository's commit.
  They now run in the project directory. `tag_strategy: git_sha` outside git
  tagged the image `repo:` with an empty tag; it now falls back to the version
  label with a warning. (#1703)
- **Registering a DAG version is one transaction, and a refused or no-op
  register no longer changes the live schedule.** Register used to rewrite the
  DAG's schedule, catchup, start date, max active runs, description, owner and
  tags before deciding whether the version was accepted, outside a
  transaction. A push refused with 409, a re-push of an older `dag.json` that
  is already registered, or a failure between statements left the rejected
  spec's schedule live while the previous version stayed current, and
  concurrent pushes of one DAG could interleave. Register now runs in one
  transaction that locks the DAG's row, decides on the version first and
  updates the DAG's settings only when the new version becomes current. A
  re-push of already registered content writes nothing; the same content
  pushed concurrently registers once and the other pushes answer
  `created: false`. (#1702)
- **The examples deploy from any builder.** Every example shipped a `Dockerfile`
  `FROM leoflow-base:py3.11`, an image that exists only on a host that ran
  `dexaflow lite`, and a shipped Dockerfile is built verbatim, so `dexaflow
  deploy examples/<name>` failed on CI runners and cluster builders, and the
  provider packages that `connectors:` declares never reached the images of the
  Google Cloud examples. The examples now ship `dag.py` and `dexaflow.yaml`
  only, and the image is generated from the yaml on the published runtime base.
  The deploy and CI/CD pages now match the CLI: the Dockerfile-free build is the
  main path, the platform comes from `build.platforms` (there is no `deploy
  --platform`), the server variable is `DEXAFLOW_SERVER_URL`, CI mints a token per
  job because tokens expire after an hour, only `deploy` pins the image by
  digest, and rollback is documented as it works today. A test now fails when a
  `dexaflow ...` command written in a code block or inline code span of the docs
  or examples uses a flag or subcommand the CLI does not have (#1709).
- **Reusing the name of an expired API token is now recorded in the audit log.**
  `dexaflow auth create-token --name` with the name of an expired token retires
  that token by revoking it, and wrote no audit record, so the old token read as
  revoked with no trace of who or what revoked it. The create now writes an
  `api_token.retire_expired` audit record in the same transaction, with the old
  token's id and name, when it expired and the id of the token that took its
  name. (#1768)
- **The UI's Code tab shows the source of the version it names after a
  rollback.** `GET /api/v2/dagSources/{dag_id}` ignored `version_number` and
  always served the current version's source labelled as version 1, so after
  `dexaflow rollback` the Code tab showed the rolled-back source under the newer
  version's label. It now follows Airflow 3.2: `version_number` selects the
  version, without it (or with 0) the newest version is served, and an unknown
  version is a 404. The Go client reaches a given version with
  `client.WithDagSourceVersion(n)`, and the MCP `dag://source` resource keeps
  serving the current version's source. The DAG details' `latest_dag_version`
  now carries every field of that version (`bundle_version`, `image`,
  `spec_hash`, `is_current`, `created_by`) as the versions listing does, and a
  task instance's `dag_version` is the version its run was created with instead
  of the DAG's newest one. (#1741)
- **The Pools page no longer shows "(undefined)" after each pool name.** The
  pool responses of `/api/v2/pools` now carry `"team_name": null`, as Airflow
  3.2.1's `PoolResponse` does. The bundled Airflow UI appends the team in
  parentheses unless the field is `null`, so a response without it rendered
  "etl_pool (undefined)". Dexaflow has no teams, so the value is always `null`,
  like the one variables already carry.
- **Queued runs start under `max_active_runs`, as in Airflow.** The scheduler
  now moves a queued run to `running` only while fewer than `max_active_runs`
  runs of its DAG are running, oldest logical date first (close to Airflow's
  `run_after` order); the others stay `queued`, with nothing dispatched, until
  a slot frees. Until now the cap applied only when a run was created, so runs
  re-queued by clears all ran at once, and unpausing a DAG started every run
  waiting for it. A run that a clear re-queued now goes back to `running`, with
  a new start date, when it starts, instead of staying `queued` while its tasks
  ran. The start is written only if the run is still queued, so a run a user
  marks in the meantime keeps the user's state. `PATCH
  /api/v2/dags/{dag_id}/dagRuns/{run_id}` with `"state": "running"`, which let
  a run skip the pause and the cap, now stores `queued` (and answers with it;
  the audit entry records `requested_state: running`), except on a run already
  running, which it leaves as is; a PATCH to `queued` clears the run's start
  date. The new scheduler
  decision `max_active_runs_start_cap` counts each queued run the cap holds,
  once per tick. Rolling back to 0.5.3 starts every queued run at once. (#1766)
- **A clear onto a version with other tasks is refused instead of leaving the
  run half re-bound.** Clearing with `run_on_latest_version` re-binds the run to
  the DAG's current version, but kept only the task instances the run already
  had: a task that version added got no task instance, so the run finished
  without running it, and a task it removed kept its task instance with no task
  behind it. Airflow creates the missing task instances and marks the dropped
  ones `removed`; until Dexaflow does the same, both Clear routes
  (`clearTaskInstances` and `dagRuns/{dag_run_id}/clear`) answer `409` when the
  current version adds or removes a task, with a `detail` that names the tasks
  and the ways out (clear without `run_on_latest_version`, or trigger a new
  run). The dry run answers the same and nothing is cleared. The UI's Clear
  dialog shows an empty preview for it, without the reason, which the API
  response carries. A clear across several runs (`include_past`,
  `include_future`) checks every run before clearing any and is refused as a
  whole, saying how many runs differ; a version registered during that clear
  can still refuse a later run. An unknown `dag_run_id` answers `404`. A
  version with the same tasks re-binds as before. (#1702)

### Security

- **Variables can be encrypted at rest** (#507). Set
  `DEXAFLOW_VARIABLE_ENCRYPTION=on` (`variable_encryption: on`) to encrypt every
  Variable value with `DEXAFLOW_SECRET_KEY`, the AES-256-GCM key connections
  already use; the server also encrypts the Variables stored in plaintext at
  startup, and key rotation and `dexaflow lite migrate-key` move encrypted
  Variables with the connection secrets. The API reports `is_encrypted` for
  each Variable. The default stays `off`, so 0.5.4 stores Variables exactly as
  0.5.3 does: turn it on once every replica runs 0.5.4, and before rolling back
  to 0.5.3 set it to `decrypt` and restart, which restores the plaintext. `on`
  and `decrypt` refuse to start without a usable key. A Variable value can no
  longer start with `dexaflow:enc:v1:`, the tag of an encrypted value. A
  Variable no configured key opens is listed with its value masked and
  `value_unreadable: true` instead of failing the whole list.
- **Run, task instance, XCom and log reads check the tenant in SQL.** The
  queries behind the run list and detail, the task instance list and its
  attempts, the XCom lookup, the log reader's attempt range and the run delete
  now carry a `tenant_id` predicate of their own. Until now they trusted the
  caller to have resolved the internal DAG or run id inside the right tenant
  first, so tenant isolation rested on a convention that every code path had to
  follow. With a single tenant nothing changes. The remaining queries keyed by
  internal ids are tracked in #508.
- **Agent calls check the token's tenant in SQL.** The task spec read, the
  heartbeat, the state report, the reschedule and the liveness check behind a
  task's secret reads used to find the task instance by the run id in the agent
  token alone. They now also filter on the token's `tenant_id`, so a token can
  only reach task instances of its own tenant. Every task token already carries
  the tenant, so running tasks are unaffected. Part of #508.
- **Run, task instance and DAG version writes check the tenant in SQL.** Marking
  a run or a task's state, clearing tasks (with their XCom), re-opening a run,
  clearing a DAG's history, and registering a DAG version wrote by internal ids
  that the caller had resolved inside its tenant. Each of those writes now
  carries a `tenant_id` predicate of its own; a DAG version, which has no tenant
  column, is checked through its DAG. With a single tenant nothing changes.
  Completes #508.
- **`install.sh` verifies the release signature when cosign is installed.** Before, it only checked the archive against `checksums.txt` from the same release, so a tampered release passed. With cosign v2 or later on `PATH`, it now verifies the keyless signature of `checksums.txt` against the exact release workflow and tag (`dexadata/dexaflow`, or `neochaotic/leoflow` for releases before v0.5.0) and refuses to install on any failure. Without cosign it installs as before and prints one line saying the signature was not checked. `DEXAFLOW_INSTALL_REQUIRE_SIGNATURE=1` makes a missing cosign fatal, and `DEXAFLOW_INSTALL_SKIP_SIGNATURE=1` skips the check for a machine that cannot reach Sigstore (both also as `LEOFLOW_*`). The installation docs now give the exact signer identity instead of a pattern that matched any workflow on any ref. (#1563)
- **The saved token is only sent to the server it was saved for.** The token
  `dexaflow auth login` stored next to `server_url` in `~/.dexaflow/config.yaml`
  was sent to whatever control plane `--server`, `--server-url` or
  `DEXAFLOW_SERVER_URL` named, so pointing a command at another server handed
  it your token. It is now withheld from any other server; the call then fails
  with a `401` that names both servers and the login command to run. A token
  saved without a `server_url`, and tokens given with `--token` or
  `DEXAFLOW_TOKEN`, are unchanged. The config file is also rewritten
  atomically at `0600`, keeping the order and comments of its other keys
  (#1102).

## [0.5.3] - 2026-10-12

### Added

- **An optional cap on list page sizes.** Every list endpoint accepted any
  `limit`, and `/ui/dags` any `dag_runs_limit`, so one request could ask the
  database for an unbounded page. `server.max_page_limit`
  (`DEXAFLOW_SERVER_MAX_PAGE_LIMIT`, or the legacy `LEOFLOW_` name) serves a
  larger request as that many rows, like Airflow's `[api] maximum_page_limit`.
  The default `0` keeps today's behavior: no cap. A negative value fails boot.

  Unrelated to the setting, the grid's run columns and the DAG header's latest
  run no longer count every run of the DAG on each request: they never used the
  total.
- **Opt-in gzip for API and UI JSON.** Every JSON and NDJSON response went out
  uncompressed: a `/ui/dags` page of 100 DAGs with their recent runs is about
  210 KB per poll. With `server.gzip_responses: true`
  (`DEXAFLOW_SERVER_GZIP_RESPONSES`, or the legacy `LEOFLOW_` name) the server
  gzips JSON and NDJSON bodies of 1 KB or more on `/api/v2/*` and `/ui/*` for
  clients that accept it; that page shrinks to about 18 KB for under 1 ms of
  CPU. Log routes and anything that streams (a live log tail flushes before
  1 KB) are never compressed, so lines still arrive as they are written.
  Routes that return secrets, tokens or code (variables, connections, XComs,
  auth and the UI session token, IDE files, DAG sources, a single task
  instance) are never compressed either, as a BREACH mitigation. Only full
  `200` and `201` bodies are compressed, every eligible response carries
  `Vary: Accept-Encoding`, and `gzip;q=0` is honored. The default keeps every body uncompressed.
- **Optional read and idle timeouts for the HTTP listeners.** The API and
  metrics listeners only bounded reading request headers, so a client could
  hold a connection by trickling a request body, and idle keep-alive
  connections were never closed. `server.read_timeout` and
  `server.idle_timeout` (`DEXAFLOW_SERVER_READ_TIMEOUT`,
  `DEXAFLOW_SERVER_IDLE_TIMEOUT`, or the legacy `LEOFLOW_` names; Go durations
  such as `60s`) set them. The read timeout covers reading the request only:
  live log tails and other long responses keep streaming, and no write timeout
  is set. Set it above your slowest legitimate upload; a read timeout shorter
  than 10 seconds also bounds reading the headers. Both default to `0s`, no
  limit, as before; an idle timeout of `0s` stays off even when a read timeout
  is set.
- Trace sampling is configurable. `observability.otel.sample_ratio` (default `1`, every request traced) keeps that share of request traces (an incoming `traceparent` header is not propagated, so every request is sampled on its own), and `observability.otel.skip_probe_spans` (default `false`) stops recording spans for `/healthz`, `/readyz` and `/static/*`. Both also read the legacy `LEOFLOW_*` names.
- **A trusted issuer's tokens can authenticate API requests as a bearer.** Set
  `auth.trusted_issuer.bearer_audiences` (Helm:
  `auth.trustedIssuer.bearerAudiences`) and a token the trusted issuer signed
  for one of those audiences is accepted in the `Authorization: Bearer` header
  of any `/api/v2` request, reused until it expires, so a remote MCP client
  behind your platform needs no engine signing secret (ADR 0050 D9). The user
  linked to the token's subject is reloaded on every request with the roles
  Dexaflow holds, so deactivating it ends access at once. Lifetime is capped by
  `bearer_max_lifetime_seconds` (900 unless set, at most 3600). A handoff
  token is never a bearer, nor the reverse. The issuer's JWKS is downloaded
  again at most once every 30 seconds, so forged tokens cannot make Dexaflow
  call the issuer on every request, and an unreachable JWKS answers 503. Off
  by default. (#1468)
- **The HTTP MCP server can tell OAuth clients where to sign in.** With
  `--resource` and `--authorization-servers` (`DEXAFLOW_MCP_RESOURCE`,
  `DEXAFLOW_MCP_AUTHORIZATION_SERVERS`, and optionally `DEXAFLOW_MCP_SCOPES`),
  `dexaflow-mcp --transport http` serves OAuth protected resource metadata
  (RFC 9728) under `/.well-known/oauth-protected-resource` and answers a
  request to `/mcp` without a bearer with `401` and a `WWW-Authenticate`
  header pointing at it, as the MCP authorization specification requires.
  MCP clients that sign in with OAuth, such as claude.ai connectors and
  ChatGPT, can then connect. Off unless both flags are set. (#1470)
- **MCP answers can link straight into the UI.** With `--ui-base-url`
  (`DEXAFLOW_MCP_UI_BASE_URL`) set to the Dexaflow UI's address,
  `dexaflow-mcp` adds a `web_url` to every DAG, run, task and log line in its
  tool and resource results, and tells models on initialize to link what they
  mention with it. Two read-only prompts are new:
  `diagnose_latest_failure` (optional `dag_id`) finds the most recent failed
  run and asks for its diagnosis, and `pipeline_health_today` summarizes
  today's runs by state and lists the failures. (#1471)
- **Trusted-issuer bearer tokens can be limited by scope.** A bearer token's
  `scope` claim narrows what it may do: `dexaflow:read` for reads,
  `dexaflow:run` to trigger, clear, mark and pause, and `dexaflow:deploy` to
  register a DAG version. The role check still applies. A token without a
  `scope` claim may only read, and every other write is refused to bearer
  tokens, as is every route that checks no permission of its own. Dexaflow
  tokens and browser sessions are unchanged. (#1473, ADR 0067)
- **The MCP server can trigger, clear, pause and unpause, behind a flag.** With
  `--run-control` (`DEXAFLOW_MCP_RUN_CONTROL=true`), `dexaflow-mcp` registers
  `trigger_run`, `clear_task`, `pause_dag`, `unpause_dag` and `apply_plan`,
  each acting with the caller's token. A clear over more than one task
  instance, or an unpause of a scheduled DAG, only returns a plan; `apply_plan`
  carries it out after the user agrees, within 10 minutes, for the same caller,
  and only if nothing changed since. The http transport needs
  `--plan-key-file`, shared by every replica. Off by default. (#1474, ADR 0067)
- **Pro can run a DAG from its source, with no image build.** With `execution.source_mode.enabled` and an `execution.source_mode.image` pinned by a full `@sha256:` digest (also read from the legacy `LEOFLOW_EXECUTION_SOURCE_MODE_*` variables), a version whose image is that runtime image runs from the `dag.py` it was registered with: the task pod gets the source in an annotation, projected read only as `dag.py` through a downward API volume, and runs from there. Registering such a version answers `400` when its source is empty or over 128 KiB. A version registered on that image before the mode was turned on is checked again at dispatch, and an attempt over the cap fails once with the same message. The control-plane pod cache drops the source annotation; exclude it in your log shipper too. Source-mode versions never use warm workers. Off by default; every other version runs as before. See the Source mode operate page. (ADR 0067, #1475)
- **The MCP server ships as a signed image.** Every release now publishes `ghcr.io/dexadata/dexaflow-mcp`, tagged `<version>` and `v<version>` for amd64 and arm64 and signed with cosign keyless like the server image, so a platform that runs `dexaflow-mcp --transport http` beside the control plane can pin it by digest instead of building its own. The release gate verifies its signature. See Published images.

### Changed

- **A refused trusted-issuer sign-in now returns the browser to your external
  sign-in page instead of a raw JSON error.** With `auth.external_signin_url`
  set, every refusal of `POST /api/v2/auth/session` (origin not allowed, missing
  or rejected token, unlinked, inactive or mismatched user, rate limit, server
  error) answers `303 See Other` to that URL with a stable `error` code appended
  to its query, such as `error=user_not_linked`, so your page can explain what
  went wrong. Nothing else from the request goes into the URL, the audit event
  and server log are unchanged, and a client whose `Accept` asks for JSON and
  not HTML still gets the problem response. Without the URL, responses are
  exactly as before.
- **The control-plane container now runs with a read-only root filesystem.**
  The chart sets `securityContext.readOnlyRootFilesystem: true` and mounts an
  `emptyDir` at `/tmp` for the Go temp dir, which with the logs volume is all
  the server writes. Set `securityContext.readOnlyRootFilesystem: false` if you
  add a sidecar or plugin that writes elsewhere in the image (#1225).

### Fixed

- **A warm pool's GC anchor no longer leaks when its workers were never created.** The reconciler creates a dag_version's anchor ConfigMap (`leoflow-pool-<dag_version>`) before its warm workers, and only drained versions that still had a warm pod. When every create was refused (an admission policy or webhook on the task namespace, for example) the version had an anchor and no pod, so once it went inactive its anchor stayed forever. The reconciler now also lists the anchors and deletes the one of any version that is neither active nor has a warm pod left; no pod references it, so nothing is cascaded. If the anchors cannot be listed it does nothing that tick and records `warm_pool_anchor_list_error`. The chart's executor Role now grants `list` on ConfigMaps for this; an install with its own RBAC needs the same grant, or the sweep stays off and only that error is recorded. (#1500)
- **Lite now stops an attempt that outlives `auth.max_attempt_credential_lifetime`.**
  With the subprocess executor an attempt past the ceiling was only failed as
  `credential_ceiling` once its task process exited, so a task that never exits
  kept running with a credential that was no longer renewed, and the try log
  showed `task succeeded` right before the `killed: credential_ceiling` line.
  The Lite reaper now fails a live attempt that has been `running` longer than
  the ceiling as `credential_ceiling` (a task failure, so its retry policy
  applies) and then stops its task: `SIGTERM` to the task's process group, up to
  10 s, then `SIGKILL`. This is the Lite counterpart of the task pod's
  `activeDeadlineSeconds` floor. The `killed: credential_ceiling` line is written
  once the task and its agent are gone, so it is the last line of the try log.
  A task that ends on its own first keeps the outcome it reported, and a
  non-positive ceiling still disables the check. (#1511)
- **`PATCH /api/v2/dags/{id}` no longer unpauses a DAG when the body omits
  `is_paused`.** The route only pauses and unpauses, but a body without the
  field (`{}`, `{"is_paused": null}`, or another field alone) was read as
  `is_paused: false` and unpaused the DAG, which for a scheduled DAG can start
  a catch-up. Such a body is now refused with `400`, which the OpenAPI spec
  documents. (#1473)
- **The pools API and the Pools screen count slots, not tasks.** Since tasks
  can take more than one slot (ADR 0066), the admission gate charges each
  queued or running task its `pool_slots`, but `/api/v2/pools` still counted
  task instances: a pool of 8 slots holding two running tasks of size 4 showed
  2 occupied and 6 open while the gate admitted nothing more. `occupied_slots`,
  `open_slots`, `running_slots`, `queued_slots`, `scheduled_slots` and
  `deferred_slots` now sum each task's size, so that pool shows 8 occupied and
  0 open. Each task instance records its size in a new column, written when the
  run starts and refreshed by a clear from the version the re-run executes
  (migration 042, `task_instances.pool_slots`, `INTEGER NOT NULL DEFAULT 1`
  with a `>= 1` check). The default is a constant, so Postgres adds the column
  without rewriting the table; the check is validated after the column is
  added, without blocking reads or writes. Task instances created before the
  upgrade, or by a server of the previous release during a rolling upgrade,
  count as 1 slot each, so the sized tasks of a run that started before the
  upgrade are under-reported until they settle or are cleared; the gate itself
  is unaffected. (#1499)
- **The Helm chart's same-namespace example for `networkPolicy.ingressFrom`
  allowed every namespace.** It suggested `[{namespaceSelector: {}}]`, and an
  empty namespace selector matches all namespaces. The values documentation now
  gives `[{podSelector: {}}]`, plus a namespace selector for `taskNamespace` when
  task pods run elsewhere, and says that an empty list allows traffic from
  anywhere (#1076).

### Security

- **Token renewal is rate-limited, and its session ceiling has a chart value
  (#801).** `POST /api/v2/auth/token/renew` had no rate limiter, unlike login
  and the OIDC routes, so one address could drive the user reload every renewal
  performs as fast as it liked. It now answers `429` past 60 requests a minute
  per client IP, on a limiter of its own: renewal traffic never spends the
  password-login budget of the address. A client renews about once per token
  TTL, so normal use stays far below the limit. `auth.jwt.max_lifetime_seconds`,
  the ceiling on how long a renewed session may live, is now reachable from the
  chart as `auth.sessionMaxLifetimeSeconds` (default `86400`, `0` disables the
  ceiling) instead of only through `extraEnv`. Renewal already refused a
  deactivated or deleted user since 0.4.5; that is
  unchanged.
- **`dexaflow validate` and plain `dexaflow compile` now refuse a value the
  generated Dockerfile cannot carry.** The checks that refuse a line break, a
  vertical tab or a form feed in `base_image`, `dag_source`, `dbt.project`,
  `dbt_groups.*.project`, `include_paths`, `exclude_paths`, `dependencies` and
  `system_packages`, whitespace in `base_image`, and `'`, `"`, `\`, `$`, `<` or a
  leading `--` in a copied path ran only while `compile --build` was rendering the
  Dockerfile. `validate` and `compile` without `--build` called such a project
  valid, and the refusal first appeared on the machine about to build the image.
  They are now part of validating `dexaflow.yaml` (or a legacy `leoflow.yaml`),
  so every command that reads it refuses the project and names the field, and
  both Dockerfile generators run the same check. A project carrying one of these
  values now fails `validate`, `compile` and the `dexaflow lite` boot, even when
  it ships its own Dockerfile or runs only on Lite, where it used to pass; rename
  the path or value to upgrade. (#1268)
- **`dexaflow lite reset-password` now signs out the browser sessions signed
  before it (#413).** Lite sessions are tokens checked by signature, not by
  password, so a browser holding a session from before the reset stayed signed
  in. The command now also rotates the per-install session secret in
  `~/.dexaflow/config.yaml` (or a pre-rename `~/.leoflow/config.yaml`); the
  connection encryption key is carried forward untouched. When Lite is stopped
  the old sessions are gone at once; when it is running the command says so and
  asks you to restart `dexaflow lite`, because a running server keeps the secret
  it started with. The file watcher's own token follows the server and needs
  nothing. An install with no `config.yaml` has no per-install secret to rotate,
  and the command says that its sessions were not signed out.
- **`base_image` now refuses `'`, `"`, `\` and `$`.** Docker runs the `FROM`
  operand through the same lexer as a `COPY` path, which strips quotes, eats
  backslashes and expands `$VAR`. Measured with a real build,
  `ghcr.io/example/runtime:v1$SUFFIX` pulled `ghcr.io/example/runtime:v1` behind
  only an undeclared-argument warning, and `runtime:v'1'` or `runtime:v\1`
  pulled `runtime:v1` with no warning at all, so the DAG image was built on a
  different base than the one named, and that base runs every task. No image
  reference can contain these characters, so `dexaflow validate`, `compile` and
  the Dockerfile generators now refuse them and name `base_image`. (#1271)
- **The docs now say what connection encryption protects on Lite (#486).**
  The Variables and Connections pages said "encrypted at rest" without
  qualification. On Lite the per-install key lives in `~/.dexaflow/config.yaml`
  next to the datastore, so it protects a copy of the datastore on its own but
  not a copy of the whole home directory or a `dexaflow lite backup` archive,
  and an install created before 0.5.0 stays on the key published in this
  repository until `dexaflow lite migrate-key` moves it. The pages now say so
  and link to the migration. No behavior changes.
- **`build.dockerfile` can no longer point outside the project.** The value was
  joined onto the project directory as written, so `../../other/Dockerfile`
  built the image from a file outside the project, which nobody reviewed with
  `dexaflow.yaml`, and skipped every check the generated Dockerfile gets: the
  one documented way around them. `dexaflow validate` and `compile` now refuse
  an absolute `build.dockerfile` or one that escapes the project through `..`,
  naming the entry, as `include_paths` and `dbt.project` already did, and
  `compile --build` also refuses one that a symlink leads out of the project.
  A relative path inside the project, a symlink that stays inside it, and a
  project directory reached through a symlink keep working, and a missing file
  still falls back to the generated Dockerfile. The `--dockerfile` flag is not
  affected. (#1272)
- **Builds use Go 1.26.9 and `golang.org/x/net` v0.60.0.** Go 1.26.6's
  `net/http` and x/net v0.58.0's HTTP/2 carry advisories that govulncheck
  reaches through the agent gRPC server, the API server and the HTTP clients,
  and the image scans flag them in the server and migrate images.
- **A missing UI asset no longer writes request headers to the INFO log.** Every
  404 under the public `/static/` path logged the client's `Referer` and
  `User-Agent` at INFO, so an anonymous client could fill the server log with
  text of its choosing. The line is now DEBUG and carries only the requested
  path (#506).
- **IDE errors no longer show host paths.** A failed read, write, delete or
  tree listing in the browser IDE returned the filesystem error to the caller,
  absolute workspace path included. The response now carries a fixed message
  and the full error goes to the request log. A path refused as unsafe still
  echoes the caller's own relative path (#1072).
- **A task can no longer have its own text served as the platform's failure
  reason by writing an unmarked outcome record.** The task runs in the agent's
  container and can write the termination message the reconciler reads, so any
  string it put in a failure record's `reason` was shown as the platform's own
  `failure_reason`, indistinguishable from an agent diagnosis. The agent now
  marks the reasons it classifies, and a failure record whose reason lacks the
  mark still settles the task as failed but is described from the exit code
  (or the pod's OOMKilled), with the task's text appended quoted and labeled,
  for example `task failed (exit 3) [task-provided: "..."]`. The mark is a
  declaration of authorship, not an authentication: a task that writes the mark
  itself is still believed, as documented in ADR 0052. During a rolling upgrade,
  a timeout or bootstrap diagnosis written by an older agent is shown with the
  same task-provided label. (#948)
- **A task that sets its own placement or pod metadata never runs on a warm
  worker.** Warm workers are created before any task is known and carry none of
  a task's `execution` block, but the dispatcher placed any task on them except
  staging tasks and tasks pinning another ServiceAccount. A task that set
  `runtime_class_name` (for example gVisor) ran unsandboxed on a plain warm pod,
  and one that set `node_selector`, `tolerations`, `affinity`,
  `topology_spread_constraints`, `priority_class_name`,
  `termination_grace_period_seconds`, `resource_claims`, `labels` or
  `annotations` ran on the wrong node, without its device, or outside the
  NetworkPolicy its labels select, with no error. Such a task now always takes a
  dedicated pod, which applies those fields. Only installs with warm pools on are
  affected; tasks without an `execution` block keep using warm workers.
- **A warm worker identity now holds only one assignment stream at a time.**
  A second registration under a worker identity whose stream was still
  connected used to replace it, so anything holding a copy of that worker's
  credential could take over its assignments, and with them the attempt
  tokens meant for the real worker. The control plane now refuses a second
  registration with `AlreadyExists` while the first stream is connected and
  heartbeating; warm workers send that heartbeat on their stream every 15
  seconds. A reconnect after the previous stream ended is accepted as before,
  and a stream silent for 60 seconds is replaced and closed. Tests now also pin
  that the warm pod mounts its bootstrap token read only, in the warm container
  only, and that the task process never inherits its location (#1546).

## [0.5.2] - 2026-10-08

### Added

- **A task can take more than one slot of its pool.** `pool_slots` (Airflow's
  name, default 1) is now how many slots of its pool a task takes while it is
  queued or running, and the pool gate counts slots instead of tasks, so a pool
  can budget compute rather than task count (ADR 0066, #1466). Set it with
  `@task(pool_slots=N)` or an operator's `pool_slots=N` in `dag.py`, or as
  `size` in `dexaflow.yaml` (`tasks.<id>.size` and `defaults.size`, 1 to 1024).
  A task that does not fit waits for enough free slots and never fails for it.
  DAGs that do not set it plan exactly as before. Pro only; Lite has no pools.
  A migrated Airflow DAG that already sets `pool_slots` above 1 starts being
  weighted the next time it is pushed. An explicit `pool_slots=1` in `dag.py`
  does not override `defaults.size`, and the pools API still reports occupied
  slots as a task count (#1466).
- **`executor.unit` sizes task pods by their pool slots.** An operator can set
  the CPU and memory one pool slot stands for (`executor.unit.cpu` and
  `executor.unit.memory`, Helm `executor.unit`). With a unit, a task that
  declares no cpu or memory gets `pool_slots x unit` as requests and limits;
  one that declares some keeps its values, with a missing request following
  the declared limit and a missing limit set to `pool_slots x unit`, so
  requests never end up above limits. A task that declares more than that is refused at
  registration, with a 400 naming the `size` it needs, and at dispatch for a
  DAG registered before the unit was set. Together with weighted pool slots a
  pool then budgets CPU and memory instead of task count (ADR 0066, #1466).
  A refused task fails once, without dispatch retries or its own `retries`.
  `executor.unit.enforce: warn` accepts such tasks and counts them in
  `dexaflow_unit_misfit_total` so a
  unit can be rolled out before it refuses anything, and
  `executor.unit.max_size` (default 64) bounds a task's pool slots. With warm
  pools on, a warm pod is one unit and only takes tasks of size 1 without
  resources. Unset by default, which changes nothing.
- **A large task no longer starves in a weighted pool.** With weighted pool
  slots, tasks of 1 slot could keep taking a pool's space as it freed while a
  larger task waited forever. Now, once a scheduled task of more than one slot
  that does not fit its pool has waited longer than
  `scheduler.pool_starvation_threshold` (default 60s, `0s` disables), the pool
  is reserved for it and admits nothing else until it fits. Tasks of size 1
  never reserve, so pools without sized tasks admit exactly as before. One
  reservation per pool, the oldest waiter first; a task larger than its whole
  pool is never reserved for and is logged once instead. The state lives in the
  scheduler leader's memory (ADR 0066, #1466).
- **Per-tenant ceiling on a task's size.** The service API
  (`PUT /api/v2/service/tenants/{tenant}`) accepts `max_task_pool_slots`, stored
  in a new `tenants` column (migration 041, constant default 0, no table
  rewrite). When set, registering a DAG with a task whose `pool_slots` (its
  `size`) is above it answers `403` naming the task, its size and the limit.
  `0`, the default, is unlimited. A platform that sizes each tenant's default
  pool sets it to the same number, so a task that could never fit is refused
  when it is pushed instead of waiting forever (ADR 0066, #1466).

### Changed

- **The control plane image now runs on Debian 13.** `leoflow-server` moves from
  `gcr.io/distroless/static-debian12:nonroot` to
  `gcr.io/distroless/static-debian13:nonroot`, the base the migration image and
  the task runtime already use, so every shipped image is on one Debian release
  for CVE triage (#1400). The server binary is static, so behavior is unchanged:
  the image still carries only the CA bundle, tzdata and the `nonroot` user
  (uid 65532), and the chart needs no change. Debian 13's tzdata drops the
  `posix/` zoneinfo tree, so a control plane started with `TZ=posix/<Zone>`
  falls back to UTC; use the plain zone name instead.
- **A release refuses to cut while a user-facing change ships without docs.**
  `scripts/docs-gap.sh X.Y.Z` lists every commit the release carries since the
  previous GA that changes a chart value, the authoring schema, a CLI command,
  a server setting, a migration, the OpenAPI document, or adds a changelog
  fragment of kind Added, Changed, Deprecated or Removed, and edits nothing
  under `website/content/`. `scripts/cut-release.sh` runs it before every rc
  and GA. A change passes with docs, with the `skip-docs` label and a
  `Skip-docs: <reason>` line in its pull request description, or with a line
  in `.github/docs-skip.txt` on the branch being cut. The docs guard on pull
  requests applies the same rule, now covers server settings, migrations, the
  OpenAPI document and changelog fragments as well, and accepts the
  `skip-docs` label only with that reason line.
- **An attempt that outlives `auth.max_attempt_credential_lifetime` now fails
  instead of re-running.** Past the ceiling the control plane stops renewing the
  attempt's credential, and once the last token ran out the silent agent was
  failed as `agent_lost`, an infra loss that re-places the task with a new epoch
  and a fresh credential without using a retry. A task longer than the ceiling
  plus the 10 minute attempt token TTL was therefore re-run from the start
  instead of failing. The heartbeat reaper now fails such an attempt with
  `credential_ceiling: attempt outlived auth.max_attempt_credential_lifetime` as
  a task failure, so the task's retry policy applies; it is not re-placed and a
  durable SUCCESS record does not override it. This also covers attempts ended
  at the ceiling by the warm pool attempt watchdog when their silence reaches
  the reaper; a task pod stopped by its `activeDeadlineSeconds` floor is settled
  as a task failure by the pod reconciler. A task that
  finishes before the ceiling plus the token TTL, an attempt that goes silent
  before the ceiling (judged by its last heartbeat, not by when it is reaped),
  and a non-positive ceiling (disabled) behave as before.
  `make soak-credential-ceiling` now uses an 11m ceiling, a 25 minute
  `soak_token` body and a 40 minute run, so it can boot and settle. (#1461)

### Fixed

- **A task that finished during a control plane outage is no longer run
  again.** When the agent-lost, pod-lost or dispatch-lost reaper marked a task
  as an infrastructure failure while it was in fact finishing, its durable
  SUCCESS record could not settle it any more, so the task was re-placed and
  ran a second time. On Kubernetes the reconciler now settles that record as
  `success` while the mark is still provisional (unconfirmed, within 2 minutes,
  run still running), for exactly the attempt the pod names, and says so in the
  attempt's log and in `dexaflow_reconcile_infra_override_total{mark}`. A
  FAILED record never overrides a mark. Marking a task `failed` from the UI or
  API now clears its infrastructure failure kind, so a user's verdict is never
  re-placed or overridden. Such a task is not terminal, though: if it has tries
  left, it goes through the normal retry, so its try number goes up and its
  `retry_delay` applies (before, it was re-placed on the same try without using
  a retry). (#1124, #900)
- **A reaped task pod that was still running is now stopped in place instead
  of deleted, so its outcome record survives.** The reapers' teardown lowers
  the pod's `activeDeadlineSeconds` to 1 second: the containers stop with the
  normal termination grace, and the pod object stays with the task container's
  termination message, which the reconciler reads and then collects. A pod that
  never started is still deleted. The chart's executor Role gains `patch` on
  pods; with a Role that does not grant it, the teardown deletes the pod as
  before and meters `reap_teardown_delete_fallback`. (#900)
- **A task's durable outcome record now names the execution that wrote it.**
  The record on a task pod's termination message gains an optional
  `attempt_epoch`, and the reconciler treats a record whose epoch differs from
  the pod's `leoflow.io/attempt-epoch` label as no record at all, settling the
  pod by its phase. Records written by older agents, and records of epoch 0,
  carry no epoch and are read as before; the record version stays 1, so an
  older reader still decodes a new record.
- **Lite ran every DAG in the same Python venv.** In the subprocess executor
  each DAG has its own venv under `~/.dexaflow/dev/venvs/<dag_id>/`, but every
  task ran with the interpreter of the venv the session started with, so a DAG
  whose `dependencies` were not also installed there failed with
  `ModuleNotFoundError`. The server copies its own `LEOFLOW_PYTHON` onto
  `DEXAFLOW_PYTHON` at startup and the agent prefers `DEXAFLOW_PYTHON` when the
  two differ, while the per-DAG override only set `LEOFLOW_PYTHON`. It now sets
  both, and each task runs in its own DAG's venv again.
- **A tenant schema error revealed the server's working directory.** DAG param
  schemas and `xcom_schema` were compiled under a bare file name, so a relative
  `$ref` (refused, nothing was read) and even a plain validation failure named
  the schema as `file:///<server working directory>/...` in the error returned
  to the caller. Tenant schemas are now compiled under a `dexaflow://tenant/`
  base, and their errors never name a local path.

### Security

- **A failed alert no longer writes its webhook URL to the server log.** When
  posting an on-failure alert failed (a refused connection, a timeout, a
  malformed URL), the logged error carried the full URL of the alert
  connection, and for a Slack incoming webhook that URL is the credential. The
  error now names the endpoint by scheme and host only.
- **A DAG can no longer put `leoflow.io/` labels or annotations on its pods.**
  `execution.labels` and `execution.annotations` only protected the keys the
  executor had already set on that pod, so a DAG could add others, for example
  `leoflow.io/warm-worker: "true"` with a `leoflow.io/dag-version-id` on its own
  task pod. Under the `exchange` agent token transport with warm pools enabled,
  the token exchange then resolved that task pod as a warm worker of the named
  DAG version, and the warm-pool reconciler listed it as one. The executor now
  drops every DAG-declared key under `leoflow.io/` and logs it with the pod it
  came from, and `dexaflow.yaml` validation, `dexaflow compile` and DAG
  registration reject a task that declares one. Move
  any such custom key to a prefix of your own before upgrading.
- **Request paths with an encoded slash or backslash are refused.** The server routes on the decoded path, so `/auth%2Ftoken` was served as `/auth/token`, while a reverse proxy or load balancer in front of it matches its rules on the raw path. A rule written at the edge for `/auth/token`, `/api/v2/service/` or `/api/v2/auth/session` could be skipped by encoding a slash. Every endpoint reached that way still required its own credentials. The server now answers 400 to any path that contains `%2F` or `%5C`, in any case, so the edge and the server read the same path. The XCom key in the task instance route keeps accepting an encoded slash, since the UI percent-encodes the key and a key may hold one. (GHSA-qc9m-2jm5-rccc)

## [0.5.1] - 2026-10-06

### Added

- **Opt-in revalidation for the grid's task summaries.** The grid computes an
  `ETag` for `/ui/grid/ti_summaries/*`, but every UI response carried
  `Cache-Control: no-store`, so the browser never kept a copy to revalidate and
  every poll paid for the full body. With `ui.etag_revalidation: true`
  (`DEXAFLOW_UI_ETAG_REVALIDATION`, or the legacy `LEOFLOW_` name) that route
  answers `private, no-cache` with `Vary: Authorization, Cookie`, so an
  unchanged grid gets `304 Not Modified`. Each revalidation still goes through
  authentication and authorization, so a revoked session gets `401`, never a
  cached grid. The browser does keep the last grid body in its private cache
  after logout, revalidated before any use. The default keeps `no-store`
  everywhere.

  The ETag fingerprint itself is now an order-independent hash computed in one
  pass with no allocation (it used to build, sort and join one string per task
  instance: 13 ms and 4 MB per poll at 25,000 rows, now 1.6 ms and none), and it
  also covers the try number and the start and end times that reach the body.
- **An opt-in to serve metrics under their `dexaflow_*` names only.** `/metrics`
  publishes every `dexaflow_*` family twice, once under its pre-rename
  `leoflow_*` name, so dashboards and alerts written against either name work.
  That copy is made on every scrape and doubles the scrape size. Operators who
  do not need the `leoflow_*` names may set
  `observability.metrics.drop_legacy_names: true`
  (`DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES`, or the legacy `LEOFLOW_`
  name) to serve each family once. The default is `false` and keeps both names.
- **Segmented task-log uploads for the object-store log backend.** With
  `logs.sink.layout: segmented` (`DEXAFLOW_LOGS_SINK_LAYOUT`, Helm
  `logs.sink.layout`), the s3 and gcs log sinks write each attempt as
  numbered segments under `{try}.log.d/` and a flush uploads only the open
  segment (up to 4 MiB) instead of the whole accumulated log, cutting the
  bytes uploaded for a long log from about 8.8x its size to 2.5x and the
  control-plane memory per attempt from the whole log to one segment. The
  default stays `single`. Both layouts are always readable, so turning the
  setting on or off never hides a stored log; enable it only once every
  replica runs this version. Before downgrading to an older version,
  switch back to `single`: attempts already written as segments stay
  unreadable by older versions. On S3, `segmented` needs `s3:ListBucket`
  on the bucket so that a missing segment answers not-found. Independently of the layout, a flush no longer
  holds the buffer lock during the upload, so a slow bucket no longer stalls
  the task's log stream.
- **A read-only root filesystem for warm workers.** With
  `execution.warm_read_only_root_filesystem` (Helm:
  `execution.warmReadOnlyRootFilesystem`) on, every warm worker pod mounts its
  root filesystem read only, each attempt gets its own `HOME` and XDG dirs inside
  the scratch the worker wipes between attempts, and the `/tmp` emptyDir and
  the pod's `/dev/shm` are emptied before each attempt and again as soon as it
  ends. A file one attempt writes (a module on the working
  directory, a `~/.local` package, a generated dbt profile) can no longer be read
  or run by the next attempt on the same worker. Off by default: a task that
  writes outside `$HOME`, `$TMPDIR`, `/tmp` and `/dev/shm` fails with it on.
  It takes effect on warm pods created after it is turned on; running warm pods
  keep their spec until they recycle. Dedicated task pods are not affected. See [Warm worker
  pools](https://dexaflow.dexadata.ai/operate/warm-pools/#isolation-between-attempts).
- **Configurable Kubernetes client rate limits, with a separate client for
  maintenance work.** The control plane talked to Kubernetes through client-go's
  default limits (QPS 5, burst 10), which paces a large fan out: creating 1,000
  task pods takes over three minutes. `executor.kube_client.qps` and
  `executor.kube_client.burst` (Helm: `executor.kubeClient.qps` / `.burst`) now
  set the limits of the dispatch client, and the agent token exchange's own
  client uses the same values. Setting `executor.kube_client.maintenance_qps`
  (and `maintenance_burst`) gives the pod informer, reconciler, reapers, staging
  GC and warm pool reconciler their own client and token bucket, so maintenance
  cannot starve pod creation. The defaults keep today's limits on one shared
  client; raise `qps` together with `maintenance_qps` (for example 50/100 and
  20/40) on a busy cluster.
- **Opt-in on-demand live log publishing.** With `logs.tail.publish:
  on_demand` (`DEXAFLOW_LOGS_TAIL_PUBLISH`, Helm `logs.tail.publish`), the
  control plane publishes task log lines for the live tail only while a
  follower is subscribed to that attempt, instead of one Redis round trip per
  line for every attempt (checked with `PUBSUB NUMSUB` at most once per second
  per running log stream; any pattern subscriber keeps every attempt
  publishing). A follower that subscribes between two checks still receives
  the lines that arrived after it subscribed: up to 1024 lines or 1 MiB held
  since the last check are replayed first, and the follow view skips the
  replayed lines it already read from the stored log. A new follower can see
  its first live lines up to about a second late. The default stays
  `always`, which publishes every line as before; enable `on_demand` once every
  API replica runs this version. Independently of the setting, each line is
  now encoded once for storage and publishing.
- **Buffered dispatch can be turned on from Helm.** `config.scheduler.dispatch.bufferSize`
  and `config.scheduler.dispatch.workers` set `scheduler.dispatch.buffer_size`
  and `scheduler.dispatch.workers`. With a buffer, the scheduler tick only
  enqueues task pods and a pool of workers creates them, so a large fan out no
  longer stretches the tick by every Kubernetes API call. The default stays 0
  (synchronous dispatch inside the tick) and renders nothing, so an upgrade
  changes nothing. A starting point for a busy cluster is a buffer of 512 with
  16 workers. A pod create that fails inside a dispatch worker is handled
  like a synchronous one (see the buffered dispatch fix in this release).
- **Database pool tuning: a scheduler pool, an API statement timeout and
  connection lifetime jitter.** Three settings, all off by default so nothing
  changes until you set them. `database.scheduler_max_conns` (Helm:
  `database.schedulerMaxConns`) gives the scheduler loop, its reapers and its
  janitors a pool of their own, so API traffic that holds every main pool
  connection can no longer stall a scheduler tick; it is opened in addition to
  `max_open_conns`, and only by a process that runs the scheduler. `database.statement_timeout_ms` (Helm:
  `database.statementTimeoutMs`) sets `statement_timeout` on the main pool,
  which serves the API; about 30000 bounds a runaway query. It never reaches
  the leader election connection, the health checks, the scheduler pool or
  migrations, and deleting a DAG, clearing its history and the XCom janitor
  lift it for their own transaction; without a scheduler pool the scheduler
  shares the main pool and its timeout, so set both together. It is applied
  with `SET` after connecting, so it works through PgBouncer in session mode;
  in transaction mode set it on the database role instead. `database.conn_max_lifetime_jitter_ms` (Helm:
  `database.connMaxLifetimeJitterMs`) spreads connection recycling so replicas
  started together do not reconnect at once. Each is also read from the
  matching `DEXAFLOW_DATABASE_*` or `LEOFLOW_DATABASE_*` variable. See
  [Database](https://dexaflow.dexadata.ai/reference/configuration/#database-database).
- Helm: `goMemLimit.enabled` (default `false`) renders `GOMEMLIMIT` on the control-plane container as `goMemLimit.percent` (default `80`) of `resources.limits.memory`, so the Go GC collects harder near the container limit instead of being OOM-killed. Any Kubernetes byte quantity is read, including decimals (`1.5Gi`), the `P`/`Pi`/`E`/`Ei` suffixes and decimal exponents (`1e9`); the render fails when the limit is missing or uses a sign or a sub-byte suffix (`m`, `u`, `n`).
- **Keyset pagination for DAG runs and the event log.** `GET
  /api/v2/dags/{dag_id}/dagRuns` and `GET /api/v2/eventLogs` accept an optional
  opaque `cursor` query parameter in place of `offset`, and every page with a
  successor names its cursor in the `Dexaflow-Next-Cursor` response header. A
  cursor page costs the same as the first page however deep it is (0.4 ms
  instead of 180 ms at offset 150000 of a DAG's runs, 0.2 ms instead of 500 ms
  at offset 700000 of the event log). Without a cursor the endpoints answer
  exactly as before, with the same body for Airflow 3.2 clients; runs that
  share a logical date are now ordered by run id, so offset pages are stable.
- **Collect a settled run's task pods in one call (opt-in).** With
  `executor.collect_settled_run_pods` (Helm: `executor.collectSettledRunPods`)
  the reconciler deletes a settled run's finished pods as soon as every outcome
  is recorded and none of its tasks is still pending, in one `DeleteCollection`
  by the run's and tenant's labels limited to finished phases, instead of one
  delete per pod after the 10 minute grace period: one apiserver call per run
  instead of one per pod, at most 50 runs per sweep. Off by default. The chart's
  executor Role grants `deletecollection` on pods only when the value is on;
  without the verb the server falls back to per-pod deletes.
- **The service API can size a new tenant's default pool.**
  `PUT /api/v2/service/tenants/{tenant}` accepts an optional
  `default_pool_slots`, which sets the slot cap of the tenant's `default_pool`
  on creation and re-sizes it on a later call. Without it a new tenant still
  copies the `default` tenant's size (128 by default), so every tenant on a
  shared engine could run that many unpooled tasks at once.
  It is the pool's starting size, not a tenant-wide limit: a tenant role
  that may write pools can resize it or add pools. Pro edition only.
- **Pools can be made read-only for tenants with `server.pools_read_only`.**
  On an engine shared by many tenants the platform operator sizes each
  tenant's pools, but a tenant `operator` holds `write:pool` and a tenant
  `admin` can grant itself anything, so either could raise its own slot budget
  through `/api/v2/pools`. With the option on, create, resize and delete on
  that API answer `403` with a stable detail for every tenant role, admin
  included, and list and get keep working. Pools are then changed only out of
  band by the platform. A task that names a pool its tenant has not defined is
  then admitted against `default_pool` instead of running unlimited, so DAGs
  using such names start sharing it. Off by default, so nothing changes on
  upgrade; in the chart set `config.poolsReadOnly: true` (#646).
- **Operators can cap what each tenant schedules.** The operator service API
  (`PUT /api/v2/service/tenants/{tenant}`) accepts optional `max_dags`,
  `max_runs_per_day` and `min_schedule_interval_seconds` (0 or absent means
  unlimited; a field left out keeps its value). Registering a DAG past
  `max_dags`, or one whose schedule fires more often than the minimum
  interval, and triggering a run past the tenant's daily cap (manual and
  scheduled runs together, per UTC day) answer `403` naming the limit. A
  scheduled run past the daily cap is skipped with one warning per tenant and
  day and created once the day turns. Existing tenants are unlimited.
  Migration 040 adds the columns to `tenants`. (#1420)

### Changed

- **The UI bundle is compressed once instead of on every request.** The static
  handler used to read and gzip each file per request, so every cache-cold
  browser cost the server about half a second of CPU for the 5 MB main bundle.
  Each file is now gzipped once (in the background at startup, or on its first
  request) and the gzipped copy is served from memory; uncompressed responses
  stream straight from the bundle embedded in the binary. Both carry a strong
  `ETag`, so a conditional request is answered with `304 Not Modified`, and
  `Range` requests get `206 Partial Content`. The cache policy is unchanged:
  hashed assets stay immutable for a year and the HTML shell is never cached.
  The compressed copies add about 3 MB of memory per API replica.
- **Faster DAG list state filter and dashboard DAG counters.** Filtering the
  DAG list by latest run state, its total, and the dashboard's failed, running
  and queued DAG counters now look up each DAG's newest run through an index
  instead of reading every run in the database. On a tenant with 1,000 DAGs
  and 1,000,000 runs they went from 380 to 510 ms to under 7 ms. Results are
  unchanged.
- **Faster DAG deletion and cheaper task instance writes.** Migrations 027 to
  031 add an index on `dag_runs.dag_version_id`, which takes deleting a DAG
  with 51 versions on a database with 1,000,000 runs from 5.4 s to about
  60 ms, and drop three `task_instances` indexes that were redundant
  (`idx_ti_run`, `idx_ti_task`) or blocked HOT updates
  (`idx_ti_running_heartbeat`), about 330 MB at 5,000,000 task instances.
  `task_instances` now keeps 15% of each new page free (`fillfactor` 85), so
  task heartbeats rewrite no index entries. Every index change runs
  `CONCURRENTLY` and does not block traffic. If the migration job is
  interrupted while building `idx_dag_runs_version`, drop the INVALID index it
  leaves (`DROP INDEX CONCURRENTLY IF EXISTS idx_dag_runs_version`), run
  `migrate force 26` and retry; the migration files describe the same steps
  for the others. The `fillfactor` change waits at most 5 s for its table
  lock; if that wait times out, run `migrate force 30` and retry.
- **The scheduler reads task instances for all active runs in one query.**
  Each tick used to load task instances with one query per active run, so the
  database work of a tick grew with the number of runs in flight. It is now a
  single query per tick whatever the number of runs. With 1,000 active runs of
  20 tasks the read went from 1,001 queries to 2 and from about 200 ms to
  about 110 ms on a local Postgres 16. Scheduling decisions are unchanged.
- **Faster pool occupancy and staging volume cleanup.** The pool occupancy
  behind `/api/v2/pools` and the pools page now reads a new partial index of
  active task instances (migration 035, `idx_ti_active_tenant`, built
  `CONCURRENTLY`) instead of every task instance of the tenant, and the
  staging volume GC that runs every minute finds each volume's run by primary
  key. On a database with 5,000,000 task instances and 1,000,000 runs they went
  from about 260 ms and 375 ms to under 2 ms each. Results are unchanged. If
  the migration job is interrupted while building the index, drop the INVALID
  index it leaves (`DROP INDEX CONCURRENTLY IF EXISTS idx_ti_active_tenant`),
  run `migrate force 34` and retry.
- **Wide fan-outs dispatch in linear time.** The scheduler looked each queued
  task up by scanning the run's task list, so promoting a fan-out of N tasks in
  one tick cost time proportional to N squared: 5,000 ready tasks took about
  117 ms of planning per tick before any dispatch work. Each DAG version's
  tasks are now indexed once, the first time the scheduler plans a run of it,
  and the planner works on that index. The same 5,000-task tick takes about 2.4 ms, and a
  steady tick over 1,000 runs of 20 tasks drops from about 4.4 ms to 2.5 ms.
  Scheduling decisions are unchanged.
- **Agents spread their report retries.** When a task pod cannot deliver a state
  report it retries with a backoff of 1s, 2s, 4s, 8s and then the heartbeat
  interval. Every pod that failed during the same control plane outage used to
  retry on exactly that schedule, so they came back in synchronized bursts. Each
  delay is now drawn at random between half and all of the step, never longer,
  so a large fan out reaches a recovering control plane spread out instead of
  all at once. The warm worker's reconnect backoff keeps the same jitter it
  already had.
- **Agents read their upstream XCom values in one call.** A task with several
  upstream values (inputs, fan-in members, a captured operator's
  `depends_on`) now fetches them with one `FetchXComBatch` RPC per 256
  upstreams instead of one `FetchXCom` per value, and the control plane reads
  them from Redis or Postgres in chunks of 16 keys, stopping once a 3 MiB
  response budget is used; values past it are fetched one by one as before.
  Mixed versions keep working: an agent talking to an older control plane
  falls back to one `FetchXCom` per value, and an older agent never calls the
  new RPC.
- **Every execution of a task instance now carries its own attempt epoch.**
  Migration 038 adds `attempt_epoch` to `task_instances` and
  `task_instance_history` (expand only: the previous release keeps working on
  the migrated schema, during a rolling upgrade and after a rollback). Every
  rail that can start a new execution (retry, clear, infra re-place, reschedule
  re-dispatch, warm requeue, dispatch-failure backoff) bumps it, and the
  dispatcher claims a fresh value each time it dispatches a task, so two
  executions of one try are no longer indistinguishable. A
  dispatch that reaches a task which is already running or settled is refused
  instead of starting a second execution. This change lays the groundwork for
  the fences of ADR 0051's amendment and does not change any of them yet.
  (ADR 0051, #1130)
- **Agent credentials now name the exact execution they were minted for.** The
  task-scoped agent token carries an `attempt_epoch` claim, taken from the
  epoch the dispatcher claims, and so does the pod identity annotation that
  the token exchange reads. Renewal keeps the claim as it is, and a token
  minted before this release stays without it, so no running attempt is
  affected by the upgrade. `TaskSpec` and `WorkAssignment` gain an additive
  `attempt_epoch` field, and agent binaries need no change. Nothing is enforced
  yet: the report and heartbeat fences that use the claim ship next. (ADR 0051,
  #911)
- **Cheaper DAG version registration.** Migrations 032 to 034 index
  `dag_versions` by `(dag_id, spec_hash)`, the lookup every bundle push runs,
  drop the `spec_hash` index it replaces and drop the GIN index on `spec`,
  which no query used and which every version insert had to update. Every
  change runs `CONCURRENTLY` and does not block registration. If the migration
  job is interrupted while building `idx_dag_versions_dag_hash`, drop the
  INVALID index it leaves (`DROP INDEX CONCURRENTLY IF EXISTS
  idx_dag_versions_dag_hash`), run `migrate force 31` and retry. If it is
  interrupted in 033 or 034, re-run that file's single `DROP INDEX
  CONCURRENTLY` statement by hand, then `migrate force 33` or `migrate force
  34`.
- **Going back from 0.5.1 to 0.5.0, and restoring a backup.** 0.5.1 adds
  migrations 027 to 035, and the 0.5.0 migrate job refuses a database that is
  ahead of it ("no migration found for version 35"). To go back, use `helm
  rollback`, or install 0.5.0 with `migrations.enabled=false`: the 0.5.0
  server runs on the newer schema. On a large `task_instances` table the index
  builds can outlast Helm's default 5 minute hook timeout, so pass a larger
  `--timeout` to the upgrade. After restoring a Postgres backup into a running
  installation, restart the control plane: it caches tenant ids for its
  lifetime.
- **The 0.5.1 upgrade notes now carry the schema migration runbook.** The
  upgrade page describes what migrations 027 to 039 do (and 040 when it ships),
  how the chart's pre-upgrade Job applies them, why a `CONCURRENTLY` index build
  or drop waits for every open transaction in the database (so the hook can
  take longer than before and should run in a window without long-running
  transactions, with the query that finds them), how to recover from an
  interrupted migration (the dirty version, the INVALID index, the
  `migrate force` value each migration file names, and the shipped migrate
  image to run it with), how a rollback to 0.5.0 behaves on Pro (`helm
  rollback` keeps the schema, which 0.5.0 accepts) and on Lite (whose drift
  check refuses it, so the snapshot or a down migration to 026 is needed) and
  what a rollback loses, which behaviour changes ship without a flag, and the
  new opt-in settings with their defaults. The chart's install notes point at
  the runbook.

### Fixed

- **Tenants created through the service API get the same built-in role grants as `default`.**
  Built-in role changes made by migrations, such as the role ladder, reached the
  `default` tenant only. A new migration brings the built-in roles of every other
  tenant in line with `default`: it adds the roles and grants a tenant is missing
  and removes grants `default` no longer has. Custom roles and user role
  assignments are not touched. If you edited built-in role grants by hand with
  SQL, the upgrade overwrites those edits in every tenant other than `default`,
  and copies any hand edit made to `default`'s built-in roles to every tenant;
  move such grants to a custom role before upgrading. (#1305)
- **A full dispatch buffer no longer counts as a failed dispatch.** With
  buffered dispatch on (`scheduler.dispatch.buffer_size` above 0), a task
  offered while the queue was full was charged a dispatch attempt and backed
  off, and a large fan out could exhaust the budget and fail tasks as
  `dispatch_failed` although nothing had been sent to Kubernetes. A full (or
  draining) buffer is now treated as backpressure: the task stays scheduled
  and is offered again on the next tick, with no attempt charged and no
  backoff. `dexaflow_dispatch_at_capacity_total` still counts each refusal.
  After the first refusal the tick stops offering dispatches, and the next
  tick starts at the run after the one that was refused, so one large run
  cannot take every freed buffer slot tick after tick.
- **`dexaflow_pods_running` no longer reports a constant 0.** The gauge was
  registered but nothing ever set it, so every scrape served
  `dexaflow_pods_running 0` (and its `leoflow_` twin) whatever was running, a
  value a dashboard reads as a real measurement. It is removed, together with
  three gauges that were declared and never written, so they never produced a
  series: `dexaflow_scheduler_leader`, `dexaflow_active_dag_runs` and
  `dexaflow_queued_tasks`. A panel built on `dexaflow_pods_running` now shows no
  data instead of a wrong zero; count task pods with kube-state-metrics instead.
- **A task that prints a very long line no longer loses the rest of its log.**
  The agent buffered output with no newline (progress bars, binary dumps)
  without limit, and a line past the control plane's 4 MiB gRPC message limit
  ended the whole log stream, so every later line of the attempt was dropped.
  The agent now sends a line longer than just under 4 MiB in pieces, cut on a
  UTF-8 boundary, and logs a warning with the number of extra lines. Lines
  that were deliverable before are sent unchanged.
- **Tasks with long DAG, task or run ids no longer fail to dispatch.** Task pods
  and staging volumes carry the DAG, task, run and tenant ids as Kubernetes
  labels, and Kubernetes rejects a label value longer than 63 characters, so a
  deeply nested task group or a long run id failed every dispatch attempt and
  ended as `dispatch_failed`. A value that does not fit is now cut to a prefix
  plus a hash of the full id, which keeps it valid and distinct; values that
  already fit are unchanged, so pods created before the upgrade are still found
  by the reapers and the GC.
- **Buffered dispatch retries cluster backpressure instead of failing the
  task, and no longer overwrites a task's outcome with `queued`.** With
  `scheduler.dispatch.buffer_size` above 0, a pod create that failed inside a
  dispatch worker failed the task at once, so a namespace at its
  ResourceQuota (a 403) or an apiserver shedding load (a 429) failed tasks
  that the synchronous path holds and re-offers. Worker failures are now
  handled like synchronous ones: backpressure puts the task back to
  `scheduled` and re-offers it without spending the dispatch budget, and any
  other error (a 5xx, a timeout, a rejection) is re-offered with a growing
  backoff until the dispatch budget is spent, then fails the task as
  `dispatch_failed`. Separately, the scheduler's `queued` write could land
  after a fast worker had already failed the task or the agent had reported
  it running, leaving the task stuck `queued`; that write now only applies to
  the scheduled slot it was planned for. Synchronous dispatch (the default,
  `buffer_size: 0`) keeps its failure handling.
- **Lite now reaps runs whose agent died.** Lite ran no reaper at all, so a run whose agent subprocess died without reporting sat `running` forever. Lite now runs the orphan-run, agent-lost and dispatch-lost reapers every 30 s on the leader, behind the same post-election settling grace as Pro. Agent-lost and dispatch-lost act only once the attempt's agent process is gone (checked by its recorded PID), so a live agent is never re-placed beside a second one. The task's own process group counts as well: an agent killed outright leaves its task running, so the agent records the task's process group and the attempt reads alive while any process of it exists; once the agent is confirmed dead, the reaper stops that orphaned group (SIGTERM, then SIGKILL, only for a group this server recorded and could verify) before it re-places the attempt, so two copies of a task never run on one try. A TI whose agent died after reporting RUNNING but before its first heartbeat is also failed as agent_lost in Lite, once it has run past the agent-lost threshold and only when its agent and task process group are both gone. (#916)
- **Two replicas on a small managed Postgres boot at the chart defaults, and
  running out of connections names the setting.** At boot each control-plane
  pod opens its pool floor, `database.maxIdleConns`, plus 3 (health checks and
  the scheduler leader lock), and nothing scales that by the replica count. At
  the old floor of 5, `replicaCount: 2` and the migration Job asked for 17
  connections at once, more than the smallest managed tiers (Cloud SQL
  `db-f1-micro`, the smallest RDS and Azure Flexible sizes cap
  `max_connections` near 25 and reserve several) had left, and the pods never
  became ready. The chart now defaults `database.maxIdleConns` to 2, so two
  replicas boot with 11. `database.maxOpenConns` stays at 20, the ceiling each
  pool grows to under load; v0.6.0 may revisit that default alongside the
  separate scheduler pool (#1339). Values you set yourself are kept. The install
  notes warn when the boot total exceeds 20 and, with more than one pod, print
  the peak total (`pods x (maxOpenConns + 3)`, plus 1 for the migration Job) so
  you can size `max_connections` or lower `database.maxOpenConns`. When Postgres
  refuses a connection with SQLSTATE 53300 at boot, the error now names
  `database.max_open_conns`, its value, the per-replica arithmetic and the role
  or database `CONNECTION LIMIT` instead of only "remaining connection slots
  are reserved". (#1088)
- **The orphan-run reaper no longer fails a run that is waiting on a retry or a
  sensor reschedule.** It treated a run as abandoned when none of its task
  instances was `scheduled`, `queued` or `running`, so a run whose only pending
  task sat in `up_for_retry` (a `retry_delay` of 5 minutes or more) or
  `up_for_reschedule` (a reschedule-mode sensor with a `poke_interval` of 5
  minutes or more) was failed as `orphaned` before the retry or the next poke
  could happen. Any task instance that is neither settled nor `none` now keeps
  its run out of the reaper; a run whose tasks are all settled or never started
  is still reaped after 5 minutes. Two narrower windows with the same effect
  are closed too. Sending a task back for another attempt (a retry, a sensor
  re-poke, an infra re-place, an operator clear) now counts as activity, so a
  run is no longer reaped in the scheduler tick between that release and the
  task being scheduled (for a sensor poking every minute that happened more
  often than not within an hour). And the reap re-checks the orphan rule atomically, so a run that
  resumes between the reaper's list and its reap is left alone, pods included,
  and counted as `orphan_reap_noop`. Adds migration 036
  (`task_instances.released_at`).
- **Clearing a task gives it back its retries, its infra tolerance and a clean
  XCom slate** (#1131). A clear bumped `try_number` but never touched
  `max_tries`, so one clear spent every retry for the rest of the task's life
  and the UI showed "try 4 of 3". A clear now sets `max_tries` from the task's
  `retries` in the version the re-run executes, as Apache Airflow does. It also
  resets `infra_attempts`, so a task that had used up its infra re-placements
  can survive a lost agent again, and it deletes the XCom of the attempts it
  clears, so a downstream task can no longer read a value the new attempt did
  not write. The clear is now a single transaction: if the XCom values cannot
  be deleted, nothing is cleared and the request fails. The agent now reads
  the attempt budget from the task instance instead of the DAG spec, so
  `on_failure_callback` fires only on the final attempt of a cleared task, and
  a task that inherits `default_args.retries` no longer fires it on its first
  failure.
- **A retried, cleared or re-placed task is no longer failed as `agent_lost`
  before its first heartbeat.** The reset rails left the previous attempt's
  `last_heartbeat_at` on the row, and the new attempt reports `running` one
  heartbeat interval before it beats. A maintenance sweep in that window read
  the inherited value as stale and failed the new attempt, spending an infra
  re-place on a task that was never lost. It hit the infra re-place after an
  `agent_lost`, an ordinary clear-and-rerun of a task that ran before, and a
  retry whose `retry_delay` exceeds about 75 seconds. Every rail that starts a
  new execution now clears the heartbeat. (#1391)
- **A superseded task agent can no longer report over the attempt that
  replaced it.** After an infra re-place, a reschedule poke or a repeated
  dispatch, the old and new executions shared a try number, so the old agent's
  `running` report (on Lite, a detached subprocess that kept retrying) could
  land on the replacement and start the task twice. State reports, reschedule
  reports, warm-worker bindings and requeues now match the attempt epoch in the
  agent's token, and a stale one is told to terminate. The reschedule report
  also gains the try-number check it was missing. A token minted before the
  upgrade is read as epoch 0 for reports. Heartbeats and secret liveness
  accept such a token on its try number alone, so a running task whose token
  an old replica renewed during a rolling upgrade is not killed mid-run. Such
  tokens are counted in `dexaflow_agent_legacy_attempt_token_total`. See the
  upgrade notes for 0.5.1. (#911)
- **A superseded task pod can no longer settle or tear down the attempt that
  replaced it.** Task pods now carry a `leoflow.io/attempt-epoch` label. The
  reconciler settles a finished pod's outcome only against the attempt its
  labels name, so a leftover pod's `success` record no longer marks a
  re-placed task succeeded without running it (#1130). Reaper teardown, the pod
  presence checks and the reapers' marks are pinned to the same attempt, and
  each delete names the listed pod and its UID, so reaping an old execution no
  longer deletes its replacement's pod (#901). Pods created before the upgrade
  have no epoch label and count as epoch 0.
- **A re-placed task no longer overwrites the log of the execution it
  replaced.** When the control plane re-placed a task after an infrastructure
  failure, or re-poked a reschedule-mode sensor, every execution of that try
  wrote the same log object, so only the last one survived. Each execution now
  writes its own object at `{try}.e{epoch}.log` (logs written before the
  upgrade keep `{try}.log` and are still served; the segmented layout writes
  `{try}.e{epoch}.log.d/`), and the log endpoint serves all of a try's
  executions in order, each introduced by one system line. It lists the stored
  executions in one call where the store allows it (the disk sink, or S3 and
  GCS with list permission), opens one stream at a time, and serves at most the
  256 most recent executions of a try, plus a log written before the upgrade,
  saying so in a system line when it leaves older ones out. The tries list
  still shows each try once, with its latest execution's state.
  Tooling that reads log objects or files directly must expect the new name,
  and a control plane rolled back to 0.5.0 does not show logs written by 0.5.1
  (see the upgrade notes). (#863)
- **On Kubernetes, a task the reapers marked as an infrastructure failure is
  no longer re-placed while it may still have succeeded.** The agent-lost,
  pod-lost and dispatch-lost marks are now provisional until the reconciler
  confirms them: it does so once the attempt has no pod left, or its task
  container exited without a SUCCESS record. Until then the planner neither
  re-places the task nor fails its downstream tasks. If no confirmation arrives
  within 2 minutes the planner acts anyway and meters
  `infra_confirm_valve_open`. Lite confirms at mark time and is unchanged.
  Adds the `task_instances.infra_confirmed_at` column (migration 039); marks
  made before the upgrade count as confirmed.
- **Buffered dispatch no longer fails or doubles a re-offered task, and invalid
  UTF-8 in task output no longer ends the log stream.** A task the dispatch
  worker re-offered (quota backpressure, a retriable error) kept the `queued_at`
  of its first queued episode, so once that was older than the dispatch-lost
  threshold the reaper failed the task as `dispatch_lost` as soon as it was
  queued again; a re-offer now clears it. A dispatch accepted into the buffer
  with an expired tick context (an overrun tick, a lost leadership) was sent to
  the cluster while its queued write failed, so the next tick dispatched the
  same try again; such a request is now deferred. On the agent, one line of
  task output that was not valid UTF-8 failed the gRPC marshal and closed the
  whole log stream, losing that line and every later one; invalid bytes are now
  replaced with U+FFFD.
- **Segmented object logs no longer lose or cut short a stored log when the
  bucket refuses a probe.** With `logs.sink.layout: segmented`, the sink finds
  where an attempt's log ends by asking the bucket for a segment that should
  not exist. On a bucket that answers that request with an error instead of
  not-found (S3 without `s3:ListBucket` answers `AccessDenied`; a transient
  `503` does the same for a moment), a reconnecting agent's second log stream
  started over at segment zero and erased the first stream's lines, and every
  read of a segmented attempt ended in `reading log segment: api error
  AccessDenied` right after its last line. The probe is now retried with a
  short backoff; when it still fails, the new stream is refused (the task keeps
  running, and the lines already stored stay intact) and a warning says why, a
  read serves every segment it got and ends at the first one it cannot reach,
  and a read that reaches nothing reports the bucket's error instead of
  showing "no logs". The server now also checks at startup that the bucket
  answers a missing key with not-found and refuses to start otherwise, naming
  the permission to grant. Separately, a log line carrying a timestamp outside
  years 1 to 9999 is rejected instead of being stored unencoded, where a
  newline in its message became a second log line of the sender's own making;
  the encoder now always produces one JSON object per line and stamps such a
  line with the current time.
- **With `logs.tail.publish: on_demand`, a follower of a fast-logging task no
  longer misses lines.** The control plane checked for followers at most once a
  second and kept at most 1024 lines or 1 MiB for a follower it had not noticed
  yet, so a follower that subscribed right after a check lost the oldest lines
  of a task producing more than that before the next check (the stored log
  still had them). It now checks again as soon as the lines kept since the last
  check reach half of either bound, so a follower receives every line that
  arrived after it subscribed whatever the task's output rate, and the checks
  come at most once a second, or once per 512 lines or 512 KiB of output when
  the task logs faster than that. A single line larger than 1 MiB is still
  never kept for a replay: a follower already there receives it live, and one
  that subscribes later reads it from the stored log. The default `always` is
  unaffected.

### Security

- **The Python 3.10 and 3.11 task base images no longer ship a vulnerable
  setuptools.** Those `python:3.x-slim` images preinstall setuptools 79.0.1,
  whose vendored `jaraco.context` 5.3.0 (CVE-2026-23949) and `wheel` 0.45.1
  (CVE-2026-24049) were fixable HIGH findings in the image scan. The base image
  now upgrades setuptools to 80.10.2 where the base already has it; the 3.12 and
  3.13 images, which ship no setuptools, are unchanged. 80.10.2 still provides
  `pkg_resources`, but its import warning is now a `UserWarning` (shown by
  default) instead of a `DeprecationWarning` (hidden by default when a library
  imports it), so a task whose dependencies import `pkg_resources` logs one new
  warning line, and a warnings filter that turns `UserWarning` into an error now
  fails on it. (#1299)
- **Warm workers no longer let a process from one attempt run into the next.**
  A task could detach a child with `setsid`, escape the process-group kill at the
  end of its attempt, and keep running, with that attempt's environment and
  secrets, while the next attempt ran on the same warm worker. After every
  attempt the worker now kills every process descended from it and checks that
  none is left before it accepts another assignment; if one cannot be killed the
  worker exits and the pool replaces the pod. The warm agent is also no longer
  dumpable, so a task cannot read the worker's credentials from
  `/proc/<agent>/environ` or its memory; as a consequence a crashing warm agent
  leaves no core dump. Only warm pools are affected; dedicated
  task pods are unchanged.
- **Tenant JSON Schemas can no longer read the control plane's local files.**
  A DAG's `xcom_schema` (compiled when a task pushes a value) and its param
  schemas (compiled at registration and when a run is triggered with `conf`)
  were compiled with the schema library's default loader, which reads local
  files: a `$ref` to a `file://` URL, or a relative one resolved against the
  server's working directory, made the control plane read that JSON file, and
  the validation error returned to the task or the API caller could quote its
  content. These schemas now resolve only references into themselves (such as
  `#/$defs/...`) and the standard JSON Schema meta-schemas; any other `$ref`
  is refused, so the push, the registration or the trigger fails with a
  schema error.
- **Scheduled DAGs outside the default tenant now fire, in their own tenant.**
  The scheduler created every cron run with a fixed `default` tenant, so a
  scheduled DAG registered in any other tenant never ran, and a DAG with the
  same `dag_id` in the default tenant received its runs instead. Runs are now
  created in the tenant that owns the DAG, and the per-DAG `max_active_runs`
  and `max_active_tasks` caps are counted per (tenant, `dag_id`), so two
  tenants that both own an `etl` DAG no longer share one budget. (#209)

  On upgrade, scheduled DAGs outside the default tenant start firing. One with
  `catchup: true` and a `start_date` backfills its missed slots, bounded per
  tick and by `max_active_runs`; pause it or set `catchup: false` first if you
  do not want that backfill.
- **On-failure alerts can be kept off the control plane's own network.** An
  alert is posted to the URL, with the headers, of a connection the DAG's
  tenant manages, so on an engine shared by tenants that do not trust each
  other that URL could name loopback, a private service, or the cloud metadata
  endpoint. Set `scheduler.alerts.block_private_destinations: true` (chart
  `config.alerts.blockPrivateDestinations`) to refuse loopback, private,
  link-local (including `169.254.169.254`), shared, unspecified, multicast and
  broadcast destinations. The check runs on the address actually dialed, after
  DNS resolution and on every redirect, so DNS rebinding does not get past it.
  `scheduler.alerts.allowed_cidrs` exempts a range you trust. Off by default.
- **A principal that names no tenant is refused instead of falling back to the
  default tenant.** Every tenant-scoped API handler resolved its tenant from
  the authenticated principal and, when that was empty, used `default`. A
  user loaded from the database always carries its tenant, so this only
  reached tokens trusted from their signed claims (the local dev token, or a
  server with no user store), but nothing stopped such a token from naming no
  tenant. The authenticator now rejects it, at login, on every request and on
  renewal, with a `401` whose server log says why; and a handler reached
  without a tenant resolves to no tenant at all, so it finds nothing. The
  loopback-only `auth.dev_no_auth` mode names the default tenant explicitly and
  is unchanged.
- **An existing Lite install can now move off the encryption key published in
  this repository.** Stop Lite and run `dexaflow lite migrate-key` (try
  `--dry-run` first): it records a new per-install key next to the old one in
  `~/.dexaflow/config.yaml` before it touches a row, re-encrypts every stored
  connection secret in one transaction per datastore that commits only after
  every value was verified under the new key alone, scans both the managed and
  the Docker datastore when an install has both, and drops the old key only
  after a re-check of every datastore. An interrupted run is finished by
  running the same command again. `dexaflow lite` now reports, from a
  read-only scan at boot, whether the install is still on the published key,
  has a migration that has not finished, has secrets under the published key it
  cannot read, or has secrets under no recorded key. The Lite server no longer
  re-encrypts at startup, takes its keys from `config.yaml` only (an exported
  `DEXAFLOW_SECRET_KEY` or `LEOFLOW_SECRET_KEY` is ignored), holds a lock that
  keeps a migration and a running server apart, and exits if it loses that
  lock. `dexaflow lite restore` now replays the datastore before it writes
  `config.yaml`, so a failed replay keeps the current key, and keeps the
  replaced config as `config.yaml.pre-restore` until the next successful boot.
  The Pro boot-time rotation logs "complete" only when it moved every row.
  (#1263, #486)

## [0.5.0] - 2026-10-02

### Added

- **A reference page for every image and chart a release publishes**, and the
  tag scheme for each: [Published
  images](https://dexaflow.dexadata.ai/reference/published-images/).
  The only page that named `leoflow-server`, `leoflow-migrate` and
  `leoflow-runtime` together was a maintainer page about scanning them, so an
  operator asking what Dexaflow publishes and how it is tagged had nowhere to
  read.

  It also writes down a rule that lived only in the code: when `base_image` is
  unset, a **released** `dexaflow` pins `dexaflow-runtime:py<ver>-v<X.Y.Z>`, which
  is immutable, while a **development** build falls back to
  `leoflow-runtime:py<ver>`, a line every release republishes. Two people
  compiling the same project can therefore end up on different bases, and
  nothing said so. The configuration reference now says it where a reader is
  already deciding whether to pin.
- **An optional link from the UI back to the platform you serve it from**
  (#1290). Operators who run Dexaflow inside an internal portal or a hosting
  console can set `ui.home_link.label` and `ui.home_link.url` (Helm:
  `ui.homeLink`), and every UI page shows a small "back" pill at the
  bottom-left that opens the URL in the same tab. It is off by default. Boot
  fails on a URL that is not absolute `http://` or `https://`, or on a label
  without a URL, so a typo never renders a dead or script-bearing link.
- **Brand the UI by configuration** (#1289). `ui.theme` takes a JSON object in
  the shape of Airflow's `[api] theme` (Chakra `tokens` such as the brand
  palette and fonts, `globalCss`, `icon`, `icon_dark_mode`) and serves it in
  `/ui/config`, so the bundled UI applies it through its own theming instead of
  a patched bundle. `ui.favicon_url` replaces the favicon and
  `ui.stylesheet_urls` loads extra stylesheets such as web fonts. Helm:
  `ui.theme`, `ui.faviconUrl`, `ui.stylesheetUrls`. All off by default; boot
  fails on invalid theme JSON, an unknown theme key, or a URL that is not
  http(s) or root-relative. See [Branding the
  UI](https://dexaflow.dexadata.ai/reference/configuration/#branding-the-ui).
- **Hand sign-in and sign-out to the platform Dexaflow is served from**
  (#1288). With `auth.external_signin_url` set, a UI visitor without a session
  goes to that URL with the page they asked for in `next`, instead of
  Dexaflow's sign-in page, so deep links survive. `auth.external_signout_url`
  is where sign-out lands after clearing the session. Helm:
  `auth.externalSigninUrl`, `auth.externalSignoutUrl`. Off by default;
  `?local=1` and a refused single sign-on still reach Dexaflow's own page, and
  boot fails on anything but an absolute `http(s)` URL.
- **Open a UI session from a trusted issuer's token** (#1284). A platform that
  already signs its users in can now hand them to Dexaflow without Dexaflow
  storing a password and without the platform holding Dexaflow's signing
  secret: configure `auth.trusted_issuer` (issuer, JWKS URL, audience, tenant
  claim, allowed tenants, allowed origins; Helm: `auth.trustedIssuer`) and post
  a short-lived token the issuer signed to `POST /api/v2/auth/session` from a
  page on one of the allowed origins. Dexaflow verifies it
  against the issuer's public keys, signs in the existing active user linked
  to the token's subject in the token's tenant, and redirects to `next`. The
  token never creates users or grants roles, carries a `jti` and opens one
  session (a replayed `jti` is refused), and lives at most two minutes by
  default (`max_lifetime_seconds`, up to 600). Off by default, validated at boot,
  and keys are fetched on first use so an issuer outage cannot block boot. See
  [Trusted-issuer
  handoff](https://dexaflow.dexadata.ai/reference/configuration/#trusted-issuer-handoff).
- **An operator service API to create tenants and passwordless users**
  (#1283). With `auth.service_token` set (Helm: `auth.serviceToken` or
  `auth.serviceTokenExistingSecret`), `PUT /api/v2/service/tenants/{tenant}`
  creates a tenant with the same built-in roles, permissions and default pool
  as `default`, and `PUT /api/v2/service/tenants/{tenant}/users/{subject}`
  makes sure a user with no password exists there, linked to the trusted
  issuer under that subject, with exactly the roles given. Both are idempotent
  and authenticate with the service token, never a user session. Users are
  linked only in tenants the trusted issuer may sign in to, and every call is
  recorded in the audit trail. Off by default. The OIDC boot warning about a missing tenant now names the service
  API as the way to create one. See [Operator service
  API](https://dexaflow.dexadata.ai/reference/configuration/#operator-service-api).

### Changed

- **Leoflow is now Dexaflow.** Messages, the login and IDE pages, the UI navbar,
  the docs and the README use the new name and the `dexaflow` commands. The
  README and a new "The name" page tell where both names come from, and keep the
  dedication to Leonardo ([@leonardo-jas](https://github.com/leonardo-jas)),
  after whom Leoflow was named. Everything adopted under the old name keeps
  working; the configuration reference lists each one.
- **Images and the chart are published as `dexaflow-*` and `charts/dexaflow`,
  and every release is still published under the `leoflow` names.** Each
  release pushes `dexaflow-server`, `dexaflow-migrate` and `dexaflow-runtime`,
  and the same builds as `leoflow-server`, `leoflow-migrate` and
  `leoflow-runtime`: same tags, same digests, all signed. Values files,
  Dockerfiles and `FROM` lines that name `leoflow-*` keep receiving new
  releases without a change. The chart's image defaults and the runtime base
  `dexaflow compile` builds on are the `dexaflow-*` names.

  The chart is published twice from the same templates: `charts/dexaflow` for
  new installs and `charts/leoflow` for releases installed before the rename.
  The chart name decides the selector labels and every resource name, and a
  Deployment's selector cannot change in place, so an existing release is
  upgraded with `oci://ghcr.io/dexadata/charts/leoflow` (or with the
  `dexaflow` chart and `--set nameOverride=leoflow`, which renders the same
  resources). The CI upgrade guard now upgrades a released install exactly
  that way.
- **New installs keep their DAG projects in `~/dexaflow`.** An install from
  before the rename that has `~/leoflow` keeps using it as the default
  workspace, and a workspace recorded by `dexaflow setup` is used as is, so no
  project moves. The bundle installer copies its DAGs into the recorded
  workspace. Messages that still named the old `dev` command now say
  `dexaflow lite`.
- **DAGs import the authoring names from `dexaflow`, and `from leoflow import
  dbt_group` keeps working.** The package a `dag.py` imports at its top is now
  `dexaflow`, at parse time and inside task images and Lite venvs alike.
  `leoflow` is a re-export of it, not a copy: `leoflow.dbt_group is
  dexaflow.dbt_group`, so DAGs written before the rename compile and run
  unchanged, and the two can never drift apart.

  A Lite venv built before this release has no `dexaflow` package; the
  freshness check now probes for it, so the venv is rebuilt once on the next
  `dexaflow lite` instead of every `from dexaflow import ...` failing in the pod.

  The internal modules `leoflow_runtime` and `leoflow_parser` keep their names:
  agents in already built task images run `python -m leoflow_runtime`, and the
  `parser_cmd` in existing `config.yaml` files names `leoflow_parser`.
- **Metrics are named `dexaflow_*`, and every family is still published as
  `leoflow_*`.** The control plane's `/metrics` endpoint exposes each
  `dexaflow_*` family a second time under its pre-rename name, with the same
  help, type, labels and values, so dashboards, alerts and recording rules
  written against `leoflow_*` keep working without a change. Moving a dashboard
  to the new names is a rename of the metric, not of anything else. Each family
  appears twice in a scrape; series counts for these families double.

  The soak monitor reads either name and counts each family once, so it keeps
  working against control planes from before this release.
- **The documentation moves to its own domain, https://dexaflow.dexadata.ai/.**
  The site used to live at `https://neochaotic.github.io/leoflow/`, an address
  tied to the account that owns the repository, so moving the repository would
  have broken every link to the docs. Serving the site from a custom domain
  decouples the two. The `/leoflow/` path prefix goes away with it: the latest
  release is at the root, `main` at `/dev/`, and archived releases at
  `/vX.Y.Z/`, as before. Old `neochaotic.github.io/leoflow/...` links redirect
  to the same page on the new domain.

  The README's Pro install snippet also stops pointing `helm repo add` at the
  docs site, which never served a chart index. It now installs from the OCI
  chart in GHCR, where the chart is actually published.
- **The repository is now `github.com/dexadata/dexaflow`.** It moved from
  `neochaotic/leoflow` to the DexaData organization and took the new name. Old
  `github.com/neochaotic/leoflow` and `github.com/dexadata/leoflow` links,
  clones, remotes and raw URLs keep working through GitHub's redirect; new
  links, the install script and the release tooling use the new path. The
  one-line installer is
  `curl -fsSL https://raw.githubusercontent.com/dexadata/dexaflow/main/install.sh | sh`.

  Images and the Helm chart are published under `ghcr.io/dexadata`. Every
  earlier tag stays where it was, under `ghcr.io/neochaotic`, and keeps pulling;
  a pinned `ghcr.io/neochaotic/...` reference in your own values or Dockerfiles
  does not need to change until you upgrade.

  The Go module path is `github.com/dexadata/dexaflow`, so
  `go install github.com/dexadata/dexaflow/cmd/dexaflow@latest` works.
  Release signatures made under the old repository names still verify; the
  cosign commands in the docs accept both.
- **The binaries are now `dexaflow`, `dexaflow-server`, `dexaflow-agent` and
  `dexaflow-mcp`, and every `leoflow` name keeps working.** The installer puts
  the new binaries on your PATH together with `leoflow*` links to them, and
  `make build` does the same in `./bin`, so scripts, aliases and muscle memory
  that call `leoflow lite` or `leoflow compile` run exactly as before. Started
  as `leoflow` from an interactive terminal, the CLI prints a one-line note with
  its new name; piped or scripted output is unchanged. The old names are not
  scheduled for removal.

  The CLI finds its companion server and agent under either name, beside itself,
  in `~/.dexaflow/bin` or `~/.leoflow/bin`, on PATH or in `./bin`, so a mixed
  install (a new CLI next to an older `leoflow-server`) still starts. `version`
  now reports `dexaflow`. Release archives are named
  `dexaflow_<version>_<os>_<arch>.tar.gz`; the installer still installs earlier
  releases from their `leoflow_*` archives when pinned with `DEXAFLOW_VERSION`
  (or `LEOFLOW_VERSION`).

  Task images keep `leoflow-agent` as a link to `dexaflow-agent`: DAG images
  built before this release, and control planes that launch the agent by its old
  name (the `executor.agent_path` default), keep working without a rebuild. The
  control-plane image's entrypoint is now `/dexaflow-server`.
- **A project is configured by `dexaflow.yaml`, the environment uses
  `DEXAFLOW_*`, and per-user state lives in `~/.dexaflow`. The old names keep
  working.** `dexaflow init` scaffolds `dexaflow.yaml`; a project that only has
  `leoflow.yaml` is read from it as before, and a note on an interactive terminal
  says so. When a project has both, `dexaflow.yaml` wins and the note names the
  ignored file, so an edit to the stale one is not lost silently.

  Every binary mirrors `LEOFLOW_*` and `DEXAFLOW_*` onto each other at startup,
  so either spelling configures the same key and processes they start inherit
  both; when both are set and differ, the `DEXAFLOW_*` value wins and the
  conflict is logged. The two filters that keep the agent's own variables away
  from task code (the agent's secrets, the control-plane address) now cover both
  prefixes, so a mirrored `DEXAFLOW_AUTH_JWT_SECRET` or an author's
  `DEXAFLOW_CONTROL_PLANE_ADDR` is stripped exactly like its `LEOFLOW_*` twin.

  On a machine with an existing `~/.leoflow`, nothing is moved: `~/.dexaflow` is
  created as a link to it, so a running Lite, its Postgres data and its cluster
  mounts are untouched and both paths reach the same state. `uninstall` removes
  the data behind the link and the link itself.

  The control plane keeps passing `LEOFLOW_*` to task pods, since agents built
  before this release only read that prefix. Database names, the Lite cluster
  name and the `leoflow.io/*` pod labels keep their names.
- **Dependency refresh: nine modules updated, gRPC deliberately held back.**
  The AWS SDK, Google Cloud auth and storage, the MCP Go SDK and the Google API
  client all move up.

  `google.golang.org/grpc` stays at `v1.83.2`. The current release, `v1.84.0`,
  carries [GO-2026-6443](https://pkg.go.dev/vuln/GO-2026-6443), a server panic
  reachable through a missing authority or Host header, and our code calls that
  path. It is not a matter of waiting for the next release either: the fix is
  dated 2026-08-25 and `v1.84.0` shipped on 2026-09-17, so the release was cut
  from a line that did not carry it, and the only version with the fix is an
  unreleased commit. `v1.83.2` is a published release on the fixed side of its
  own range, which is a better place to sit than an untagged commit governing
  the agent gRPC channel.
- **The rule that decides whether a pull request needs the heavy Kubernetes
  jobs lives in one place, and is tested.** Four jobs asked that question and
  each carried its own copy of the same regex, with nothing reconciling them
  and no way to ask "would this file list run or skip?" short of opening a pull
  request and watching.

  That cost a cycle already. When changelog fragments landed, every pull
  request started carrying one, `.changes/` was not in the list, and the
  docs-only pull requests the rule exists to spare became the ones it stopped
  sparing. It was found by reading, because there was no test to fail.

  `scripts/ci-heavy-gate.sh` now holds the rule, answers `--decide` for a file
  list on stdin, and has twelve self-test cases. `test/README.md` documents
  every suite, what each proves and what it does not, and the self-test reads
  the skip list out of that page and fails when the prose and the gate
  disagree.
- Bumped `github/codeql-action` to v4.38.2 across all eleven steps in one
  change. Dependabot opens one pull request per sub-action and CodeQL requires
  them to match, so each of those pull requests fails its own CodeQL jobs;
  `scripts/check-codeql-action-pins.sh` refuses the mixed state.

### Fixed

- **`dexaflow setup` names the new commands in its closing summary.** The admin
  banner read `LEOFLOW LITE ADMIN` and the next-step hints suggested
  `leoflow lite`; they now say `DEXAFLOW LITE ADMIN` and `dexaflow lite`. The
  `leoflow` command keeps working.

- **`dexaflow compile <dir>` wrote `dag.json` into the directory you ran it from,
  silently clobbering one that was already there.** The `--output` flag defaulted
  to the bare name `dag.json`, which resolves against the current directory
  rather than the project the command was pointed at. So compiling a scratch
  project from a checkout overwrote that checkout's own tracked artifact: the
  compile succeeded, the path it printed was correct, and the damage was to a
  file the command was never asked to touch. It is recoverable through git when
  the target happened to be tracked, and not necessarily otherwise.

  The default is now `<project>/dag.json`, which is what `compile <dir>` reads
  like, what the success line already implied, and what `dexaflow deploy` and
  every e2e script had already been passing by hand. Compiling the directory you
  are standing in still writes `./dag.json`, so the common interactive case and
  every documented pipeline that reads the artifact back are unaffected; the
  change is confined to the case that was broken. An explicit `-o` is used
  verbatim, as before.

  Two consequences of moving the write into the source tree are handled with it.
  A project directory that is not writable, which used to succeed because the
  artifact went to the current directory instead, now fails with a message
  naming the directory and pointing at `-o`, rather than a `PermissionError`
  traceback out of the Python parser. And `dexaflow init` scaffolds a
  `.gitignore` covering `dag.json`, so the first `git add .` after the first
  compile does not stage a build artifact (#1084).
- **Two ways the wrong Python interpreter judged your DAG.**

  `dexaflow validate` checked `dag.py` under whatever interpreter it found,
  never consulting `python_version`. The failure was the annoying direction:
  `type X[T]` is a `SyntaxError` on 3.11, so validate **rejected** a DAG that
  compiles and runs correctly in the cluster, with a message that reads as a
  complaint about the author's code. It now asks the same question `dexaflow lite`
  asks, with the same exemptions (a defaulted version, `base_image` set, a
  deprecated version). When the declared interpreter is not installed the
  fallback is asymmetric, because Python's grammar grows: an interpreter at
  least as new accepts everything the declared minor accepts, so it is used
  and a syntax error from it is real; only an older one is refused, with a
  warning, since a check that cannot be trusted is worth less than no check
  (#1094).

  A per-DAG venv whose **interpreter went missing while its directory stayed**,
  from a partial delete or a `python` symlink into a build that was upgraded
  away, was recreated over the existing directory. The freshness markers live
  inside the venv and survived, so `.leoflow-deps` asserted that a brand-new
  interpreter already had the project's dependencies, and it never got them: a
  venv that looks provisioned and fails at import time. The markers are now
  dropped whenever the interpreter had to be created (#1096).
- **The last places that still said leoflow now say Dexaflow.** The UI's Docs
  and GitHub links pointed at the old `neochaotic.github.io/leoflow` site, which
  no longer exists; they now open https://dexaflow.dexadata.ai/ and the
  repository. The MCP server reports itself as `dexaflow`, CLI messages name
  `dexaflow`, and the docs use the `dexaflow*` binaries, a `dexaflow` release
  name for new Helm installs, and `charts/leoflow` for upgrading a release
  installed before the rename. The CI install snippets in the docs downloaded a
  release asset that never existed; they now use the installer.
- **Warm-pool tasks that run longer than the pod-lost grace period are no longer
  failed as `pod_lost` while they run.** A warm attempt runs in a shared warm
  pod with no per-task labels, so the pod-lost reaper always found "no pod" for
  it. That reaper now leaves warm attempts to the warm-worker-lost reaper, and
  applies its grace period before its per-tick limit, so recent attempts no
  longer crowd out the ones it can act on.

  **A warm worker can only register for the DAG version its token was minted
  for.** The pool in the worker's register message was trusted as sent, so a
  worker credential for one tenant's DAG version could register in another
  pool and receive its assignments. Such a registration is now refused with
  PermissionDenied.
- **The v0.4.8 release page shipped empty, and the build stayed green.** The
  previous fix composed the notes from `CHANGELOG.md` and handed them to
  GoReleaser with `--release-notes`. The notes were right, the flag was
  accepted, and the page carried nothing: every check passed because nothing
  downstream ever looked at the published release.

  The body is now written with `gh release edit` and then **read back**, and a
  body under 200 bytes, or with no entries or no sections, fails the release.
  Composing the right notes was never the goal; a page that carries them is,
  and only reading the page apart tells those two apart.

  The v0.4.8 page was repaired by hand when this was found, and now carries its
  17 entries.
- **Code scanning stopped running whenever Dependabot bumped part of it.**
  Every `github/codeql-action/*` step has to be pinned to the same commit:
  `init` writes a configuration file stamped with its own version and
  `autobuild` and `analyze` read it back, so a mixed set dies with `Loaded a
  configuration file for version '4.38.1', but running version '4.35.5'`.

  Dependabot treats each sub-action as its own dependency and opens one pull
  request per sub-action, so a workflow whose steps disagree is the normal state
  during a bump. The repository was already sitting at two versions before this,
  and the failure surfaces inside CodeQL, which reads as a code-scanning problem
  rather than a pinning one. The message even suggests the wrong remedy,
  replacing autobuild with custom build steps.

  All eleven steps across three workflows now share one commit, and
  `scripts/check-codeql-action-pins.sh` fails the build when they drift apart
  again. The gate found a fifth stale pin, in two workflows nobody had looked
  at, the first time it ran.
- **Every GA left the documentation root on the previous release.** The version
  menu is stated in two files: `website/scripts/ci/versions.json` drives the
  published Pages tree, and the `[[params.versions]]` block in
  `website/hugo.toml` is what a plain `hugo` build uses. The release cut
  rewrote the first and left the second, so `check-docs-version-menu.sh` failed
  the docs-promotion pull request of every release, and while that pull request
  sat unmerged the release was published with its documentation root still
  serving the version before it. v0.4.8 shipped into exactly that state.

  The cut now renders both, through the same script that renders the Pages
  overlay and from the same manifest, so the fallback cannot drift from what is
  published. A self-test runs the promotion against a fixture and then asserts
  the gate passes, which binds the generator to the checker rather than leaving
  each to discover the other's omission once per release.

### Security

- **Config values could add their own instructions to a generated Dockerfile.**
  #1066 gave `dependencies` and `system_packages` a line-break guard because a
  newline ends the `RUN` instruction. The same class lived in every other value
  the generator interpolates, and those reach `FROM` and `COPY`, where no shell
  is involved and no quoting helps: the newline IS the instruction separator.
  `base_image: "python:3.11-slim\nRUN <cmd>"` rendered as two instructions, and
  `dbt.project`, `dbt_groups.*.project`, `dag_source` and `include_paths` did the
  same in their `COPY` lines. So did `exclude_paths` in the generated
  `.dockerignore`, where an injected `!secrets.env` defeats the author's own
  exclusion of a credentials file.

  Whoever writes `leoflow.yaml` is usually whoever runs the build, so locally no
  boundary is crossed. What it means is that merge rights become arbitrary
  instruction injection into a published image, on a runner holding the deploy
  credentials.

  A line break, a vertical tab and a form feed are now refused in every
  interpolated value, naming the field and the value. Vertical tab and form feed
  are included because Docker splits a line on `[\t\v\f\r ]+`, so they are word
  separators exactly like a space. A `COPY` path additionally refuses `'`, `"`,
  `\` and `$`: after parsing, every `COPY` operand goes through a lexer that
  strips quotes, eats backslashes and expands `$VAR` whatever quoting the line
  used, so `COPY ["d'a't.py", ...]` would copy `dat.py`. A leading `--`, which
  Docker reads as a `COPY` flag, is refused too, and `base_image` refuses any
  whitespace, which `FROM` would read as a stage name. A path containing a space
  or starting with `[` is quoted rather than refused, so an existing project's
  generated Dockerfile is unchanged unless it held one of the refused characters.

  `dexaflow lite --executor=k8s` has its own Dockerfile generator, which had the
  whole class untouched plus the unquoted `pip install` of #1064. It now shares
  the same guards. It was the worse of the two places to have them: it writes
  `<project>/Dockerfile` and never removes it, and a project-supplied Dockerfile
  is afterwards honoured verbatim, so one run would have persisted a poisoned
  file that every later `compile --build` used (#1070).
- **A new Dexaflow Lite install no longer encrypts connection passwords with a
  key published in this repository.** Every Lite install shared the same
  constant, so anyone holding a Lite database file read every stored credential
  in it without work, while the documentation said "encrypted at rest" (#486). A
  database file travels far more easily than shell access does: a backup, a
  synced home directory, a support bundle, a resold laptop.

  `dexaflow setup` now generates a key for that install alone, and a fresh
  install never accepts the published one.

  **An install created before this is NOT migrated.** Its secrets stay under the
  shared key, and `dexaflow lite` says so on every start. Moving an existing
  install means re-encrypting every stored credential, and three security
  reviews of an attempt at it found ordering, interruption and privilege defects
  that each destroyed credentials, so it was pulled rather than shipped
  half-right. It is tracked on its own.

  `dexaflow uninstall` keeps your datastore but removes the config holding its
  key, so it now warns before doing that and tells you what to copy.

  **`DEXAFLOW_SECRET_KEY` accepts a comma-separated list for operators.** The
  first entry encrypts and decrypts, later entries only decrypt, and the control
  plane re-encrypts onto the first entry at startup and reports what it moved.
  Same rule as Airflow's `fernet_key`. This replaces ADR 0019's previous
  position, that a key change invalidates existing ciphertexts and connections
  are re-entered. A row no configured key can open is left untouched and
  reported, never overwritten, and a row another writer changed mid-pass is left
  to that writer.

  **Upgrade note:** because the value is split on commas and trimmed, a raw
  32-character passphrase containing a comma, or with leading or trailing
  whitespace, no longer parses. Hex and base64 keys are unaffected.

  Two ways to lose credentials were closed along the way. `dexaflow lite
  reset-password` read the key through the config loader, which overlays
  `LEOFLOW_*` environment variables, and wrote the result back: an operator with
  `DEXAFLOW_SECRET_KEY` exported would have had the shell value persisted over
  the real key. And every rewrite of `config.yaml` is now atomic, 0600 enforced
  and owner preserving: it previously left an existing world-readable file
  world-readable while adding an encryption key to it, and a crash mid-write
  could take the encryption key, the JWT secret and the admin hash together.
