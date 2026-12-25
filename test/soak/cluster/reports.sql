-- reports.sql: whole-run reports of the cluster soak, written by the driver.
--
-- psql -v start=<epoch> -v end=<epoch> -v outdir=<dir> -f reports.sql
--
-- The monitor judges each sample as it goes; these queries look at the run as a
-- whole, across monitor segments and driver restarts, and are what the release
-- notes quote. Every query reads; nothing here writes to the database.
--
-- Scheduled runs only: a manual trigger has no due instant to be late for.

\set ON_ERROR_STOP on
\pset footer off

-- The schedule of each soak DAG, as a literal for the reason the monitor keeps
-- one: an expectation read from the system under test would agree with it.
CREATE TEMP TABLE soak_expect (dag_id text PRIMARY KEY, period_min int NOT NULL);
INSERT INTO soak_expect VALUES
  ('soak_ingest', 5), ('soak_fanout', 5), ('soak_chain', 3), ('soak_operators', 5),
  ('soak_flaky', 7), ('soak_long', 15), ('soak_token', 60);

CREATE TEMP TABLE soak_window AS
SELECT to_timestamp(:start) + interval '10 minutes' AS t0,
       least(now(), to_timestamp(:end)) - interval '20 minutes' AS t1;

CREATE TEMP TABLE soak_runs AS
SELECT d.dag_id, r.run_id, r.logical_date, r.queued_at, r.started_at, r.ended_at, r.state::text AS state
FROM dag_runs r JOIN dags d ON d.id = r.dag_id
JOIN soak_expect e ON e.dag_id = d.dag_id
WHERE r.trigger = 'scheduled'
  AND r.logical_date >= to_timestamp(:start) - interval '2 hours';

-- 1. Every due slot of the run, reconciled. missed = no run and no earlier
--    run still active at the due instant to explain the skip (max_active_runs=1).
--    This is the hard gate: some delay is acceptable, a silent skip is not.
CREATE TEMP TABLE soak_slots AS
WITH due AS (
  SELECT e.dag_id, g AS due
  FROM soak_expect e, soak_window w,
       generate_series(date_trunc('minute', w.t0), w.t1, interval '1 minute') g
  WHERE (e.period_min >= 60 AND extract(minute FROM g) = 0)
     OR (e.period_min < 60 AND extract(minute FROM g)::int % e.period_min = 0)
)
SELECT due.dag_id, due.due,
       (SELECT run_id FROM soak_runs r
         WHERE r.dag_id = due.dag_id AND date_trunc('minute', r.logical_date) = due.due LIMIT 1) AS run_id,
       (SELECT run_id FROM soak_runs r
         WHERE r.dag_id = due.dag_id AND r.logical_date < due.due AND r.queued_at <= due.due
           AND (r.ended_at IS NULL OR r.ended_at > due.due)
         ORDER BY r.logical_date DESC LIMIT 1) AS active_run
FROM due;

\o :outdir/slots-summary.txt
SELECT dag_id,
       count(*) AS due,
       count(run_id) AS ran,
       count(*) FILTER (WHERE run_id IS NULL AND active_run IS NOT NULL) AS overrun_skips,
       count(*) FILTER (WHERE run_id IS NULL AND active_run IS NULL) AS missed
FROM soak_slots GROUP BY dag_id ORDER BY dag_id;
SELECT count(*) FILTER (WHERE run_id IS NULL AND active_run IS NULL) AS missed_total FROM soak_slots;
\o :outdir/slots-missed.csv
COPY (SELECT dag_id, due FROM soak_slots WHERE run_id IS NULL AND active_run IS NULL ORDER BY due) TO STDOUT WITH CSV HEADER;
\o :outdir/slots-overrun.csv
COPY (SELECT dag_id, due, active_run FROM soak_slots WHERE run_id IS NULL AND active_run IS NOT NULL ORDER BY due) TO STDOUT WITH CSV HEADER;

-- 2. Punctuality of each run: due -> queued (the scheduler noticed) and
--    due -> started (the run began), per DAG and per hour.
\o :outdir/punctuality-by-dag.csv
COPY (
  SELECT dag_id, count(*) AS runs,
         round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_p50_s,
         round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_p95_s,
         round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_p99_s,
         round(max(extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_max_s,
         round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - logical_date))::numeric, 2) AS started_p50_s,
         round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - logical_date))::numeric, 2) AS started_p95_s,
         round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - logical_date))::numeric, 2) AS started_p99_s,
         round(max(extract(epoch FROM started_at - logical_date))::numeric, 2) AS started_max_s
  FROM soak_runs, soak_window w
  WHERE logical_date BETWEEN w.t0 AND w.t1
  GROUP BY dag_id ORDER BY dag_id
) TO STDOUT WITH CSV HEADER;
\o :outdir/punctuality-by-hour.csv
COPY (
  SELECT date_trunc('hour', logical_date) AS hour, dag_id, count(*) AS runs,
         round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_p50_s,
         round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_p99_s,
         round(max(extract(epoch FROM queued_at - logical_date))::numeric, 2) AS queued_max_s,
         round(max(extract(epoch FROM started_at - logical_date))::numeric, 2) AS started_max_s
  FROM soak_runs, soak_window w
  WHERE logical_date BETWEEN w.t0 AND w.t1
  GROUP BY 1, 2 ORDER BY 1, 2
) TO STDOUT WITH CSV HEADER;

-- 3. Task dispatch by execution path: scheduled -> queued (the scheduler) and
--    queued -> running (the executor and the pod), native python/bash against
--    airflow_operator, per hour so a drift over the week shows.
\o :outdir/dispatch-by-path.csv
COPY (
  SELECT date_trunc('hour', ti.queued_at) AS hour,
         -- The task's type in its version spec: task_instances.operator holds
         -- the operator class, as in Airflow (#2855, #2895).
         CASE WHEN tt.type IN ('python', 'bash') THEN 'native' ELSE COALESCE(tt.type, 'unknown') END AS path,
         count(*) AS attempts,
         round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM ti.queued_at - ti.scheduled_at))::numeric, 2) AS sched_to_queued_p50_s,
         round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM ti.queued_at - ti.scheduled_at))::numeric, 2) AS sched_to_queued_p99_s,
         round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM ti.started_at - ti.queued_at))::numeric, 2) AS queued_to_running_p50_s,
         round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ti.started_at - ti.queued_at))::numeric, 2) AS queued_to_running_p95_s,
         round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM ti.started_at - ti.queued_at))::numeric, 2) AS queued_to_running_p99_s,
         round(max(extract(epoch FROM ti.started_at - ti.queued_at))::numeric, 2) AS queued_to_running_max_s
  FROM task_instances ti
  JOIN dag_runs r ON r.id = ti.dag_run_id
  JOIN dags d ON d.id = r.dag_id
  LEFT JOIN dag_versions v ON v.id = r.dag_version_id
  LEFT JOIN LATERAL (
    SELECT t->>'type' AS type FROM jsonb_array_elements(v.spec->'tasks') t
    WHERE t->>'task_id' = ti.task_id LIMIT 1
  ) tt ON true
  JOIN soak_expect e ON e.dag_id = d.dag_id
  CROSS JOIN soak_window w
  WHERE ti.queued_at BETWEEN w.t0 AND w.t1 + interval '20 minutes'
    AND ti.started_at IS NOT NULL AND ti.started_at >= ti.queued_at
  GROUP BY 1, 2 ORDER BY 1, 2
) TO STDOUT WITH CSV HEADER;

-- 4. Outcomes: what each DAG's runs and tasks ended as. soak_flaky ends failed
--    by design; never_runs must never have started.
\o :outdir/outcomes.csv
COPY (
  SELECT dag_id, state, count(*) AS runs FROM soak_runs GROUP BY 1, 2 ORDER BY 1, 2
) TO STDOUT WITH CSV HEADER;
\o :outdir/task-outcomes.csv
COPY (
  SELECT d.dag_id, ti.task_id, ti.state::text AS state, count(*) AS attempts, max(ti.try_number) AS max_try
  FROM task_instances ti
  JOIN dag_runs r ON r.id = ti.dag_run_id
  JOIN dags d ON d.id = r.dag_id
  JOIN soak_expect e ON e.dag_id = d.dag_id
  WHERE r.logical_date >= to_timestamp(:start)
  GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
) TO STDOUT WITH CSV HEADER;
\o
