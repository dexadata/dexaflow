#!/usr/bin/env node
//
// UI parity with Airflow 3.3.2, driven in a real browser (#2753 to #2758,
// and #2754 for the task logs).
//
// A side by side run of the same DAGs on Dexaflow and on Airflow 3.3.2 found
// the grid and graph flattening task groups (and, #2847 and #2848, naming the
// task type instead of the operator class and drawing a group dependency as
// every task to every task), notes typed in the UI dropped,
// the public DAG routes answering an older DAG shape, an unscheduled DAG
// reported as scheduled (so the Trigger dialog offered it a data interval) and
// next_dagrun_* always null. These steps keep each of those fixed.
//
// They drive the ui_parity fixture DAG (test/e2e/ui-parity), which the UI
// smoke job copies into the Lite workspace, and the scaffolded hello DAG
// (@daily). ui-smoke.js runs them as its own steps:
//
//   for (const s of paritySteps({ page, url, token })) await step(s.name, s.run);
//
// token() answers a fresh bearer token. Each run() throws on the first broken
// expectation.

const PARITY_DAG = 'ui_parity';

// The fields Airflow 3.3's DAGResponse requires (v2-rest-api-generated.yaml).
const DAG_RESPONSE_REQUIRED = [
  'dag_id', 'dag_display_name', 'is_paused', 'is_stale', 'last_parsed_time',
  'last_parse_duration', 'last_expired', 'bundle_name', 'bundle_version',
  'relative_fileloc', 'fileloc', 'description', 'timetable_summary',
  'timetable_description', 'timetable_partitioned', 'timetable_periodic', 'tags',
  'max_active_tasks', 'max_active_runs', 'max_consecutive_failed_dag_runs',
  'has_task_concurrency_limits', 'has_import_errors', 'next_dagrun_logical_date',
  'next_dagrun_data_interval_start', 'next_dagrun_data_interval_end',
  'next_dagrun_run_after', 'allowed_run_types', 'owners', 'is_backfillable', 'file_token',
];

function paritySteps({ page, url, token }) {
  const call = async (method, path, data) => {
    const opts = { headers: { Authorization: 'Bearer ' + (await token()) } };
    if (data !== undefined) opts.data = data;
    const res = await page.request.fetch(url + path, { method, ...opts });
    const text = await res.text();
    if (!res.ok()) throw new Error(`${method} ${path} answered ${res.status()}: ${text.slice(0, 200)}`);
    return text;
  };
  const getJSON = async (path) => JSON.parse(await call('GET', path));
  let runID = '';

  // finishedRun waits for the fixture DAG to register, triggers a run when it
  // has none and waits for that run to end. The run fails: work.boom raises.
  const finishedRun = async () => {
    if (runID) return runID;
    for (let i = 0; i < 60; i++) {
      try { await getJSON(`/api/v2/dags/${PARITY_DAG}`); break; } catch (e) {
        if (i === 59) throw new Error(`${PARITY_DAG} never registered: ${e.message}`);
        await page.waitForTimeout(3000);
      }
    }
    let runs = await getJSON(`/api/v2/dags/${PARITY_DAG}/dagRuns?limit=1&order_by=-logical_date`);
    if (!runs.dag_runs?.length) {
      await call('POST', `/api/v2/dags/${PARITY_DAG}/dagRuns`, {});
    }
    for (let i = 0; i < 90; i++) {
      runs = await getJSON(`/api/v2/dags/${PARITY_DAG}/dagRuns?limit=1&order_by=-logical_date`);
      const run = runs.dag_runs?.[0];
      if (run && (run.state === 'success' || run.state === 'failed')) {
        runID = run.dag_run_id;
        return runID;
      }
      await page.waitForTimeout(2000);
    }
    throw new Error(`the ${PARITY_DAG} run did not finish in 3 minutes`);
  };

  // openExpandedGraph opens the fixture DAG's graph view with every task
  // group expanded; backToGrid leaves the DAG page on the grid view again, the
  // view the other steps expect (the UI remembers the last one).
  const openExpandedGraph = async () => {
    await page.goto(`${url}/dags/${PARITY_DAG}`, { waitUntil: 'networkidle' });
    await page.getByRole('button', { name: /show graph/i }).first().click({ timeout: 8000 })
      .catch(() => { throw new Error('the DAG page has no "Show Graph" button'); });
    const expand = page.getByRole('button', { name: /expand all task groups/i }).first();
    await expand.waitFor({ timeout: 8000 })
      .catch(() => { throw new Error('the graph view has no "Expand all task groups" button'); });
    // The UI remembers open groups per DAG and disables the button once every
    // group is open.
    if (await expand.isEnabled()) await expand.click();
    // Airflow 3.4 draws only the nodes inside the viewport, so zoom the
    // canvas out until the whole DAG is on screen.
    const pane = page.locator('.react-flow__pane').first();
    await pane.waitFor({ timeout: 8000 });
    const box = await pane.boundingBox();
    if (box) {
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
      for (let i = 0; i < 5; i++) {
        await page.mouse.wheel(0, 400);
        await page.waitForTimeout(200);
      }
    }
  };
  const backToGrid = async () => {
    await page.getByRole('button', { name: /show grid/i }).first().click({ timeout: 8000 }).catch(() => {});
  };

  return [
    {
      name: 'parity: grid summaries aggregate each task group (#2753)',
      run: async () => {
        const rid = await finishedRun();
        const ndjson = await call('GET', `/ui/grid/ti_summaries/${PARITY_DAG}?run_ids=${encodeURIComponent(rid)}`);
        const rows = ndjson.trim().split('\n').flatMap((l) => JSON.parse(l).task_instances);
        const row = (id) => rows.find((r) => r.task_id === id);
        const work = row('work');
        const idle = row('idle');
        if (!work || !idle) throw new Error(`no group rows in ti_summaries: ${rows.map((r) => r.task_id).join(', ')}`);
        if (work.state !== 'failed' || work.child_states?.failed !== 1 || work.child_states?.success !== 1) {
          throw new Error(`work group = ${JSON.stringify(work)}, want failed with one failed and one success child`);
        }
        if (idle.state !== 'skipped') throw new Error(`idle group = ${JSON.stringify(idle)}, want skipped`);
        if (row('work.ok')?.child_states !== null) throw new Error('a task row carries child_states');
      },
    },
    {
      name: 'parity: grid and graph nest the task groups (#2753)',
      run: async () => {
        const grid = await getJSON(`/ui/grid/structure/${PARITY_DAG}`);
        const work = grid.find((n) => n.id === 'work');
        const kids = (work?.children || []).map((c) => `${c.id}=${c.label}`).sort().join(',');
        if (kids !== 'work.boom=boom,work.ok=ok') throw new Error(`grid work group children = "${kids}"`);
        if (grid.some((n) => n.id === 'work.ok')) throw new Error('work.ok is also at the top level of the grid');
        const graph = await getJSON(`/ui/structure/structure_data?dag_id=${PARITY_DAG}`);
        const gwork = graph.nodes.find((n) => n.id === 'work');
        const gworkTasks = (gwork?.children || []).filter((c) => c.type !== 'join');
        if (!gwork || gworkTasks.length !== 2 || gwork.tooltip !== 'the branch picks both') {
          throw new Error(`graph work node = ${JSON.stringify(gwork)}`);
        }
        // The grid shows the group by its own name, and no task by its full id.
        await page.goto(`${url}/dags/${PARITY_DAG}`, { waitUntil: 'networkidle' });
        await page.getByText('work', { exact: true }).first().waitFor({ timeout: 8000 })
          .catch(() => { throw new Error('the grid shows no "work" group row'); });
        if (await page.getByText('work.ok', { exact: true }).count()) {
          throw new Error('the grid shows the flat task id work.ok');
        }
      },
    },
    {
      name: 'parity: graph nodes name the operator class (#2847)',
      run: async () => {
        const graph = await getJSON(`/ui/structure/structure_data?dag_id=${PARITY_DAG}`);
        const nodes = {};
        const walk = (ns) => ns.forEach((n) => { nodes[n.id] = n; walk(n.children || []); });
        walk(graph.nodes);
        // A TaskFlow task shows its decorator, as Airflow's custom_operator_name (#2912).
        const want = { 'stage.probe': 'BashSensor', route: '@task.branch', 'stats.t1': '@task' };
        for (const [id, op] of Object.entries(want)) {
          if (nodes[id]?.operator !== op) throw new Error(`graph node ${id} operator = ${JSON.stringify(nodes[id]?.operator)}, want ${op}`);
        }
        const rid = await finishedRun();
        const ti = await getJSON(`/api/v2/dags/${PARITY_DAG}/dagRuns/${encodeURIComponent(rid)}/taskInstances/stage.probe`);
        if (ti.operator !== 'BashSensor' || ti.operator_name !== 'BashSensor') {
          throw new Error(`stage.probe task instance operator = ${ti.operator} / ${ti.operator_name}, want BashSensor`);
        }
        // The graph view draws the class under the task name.
        await openExpandedGraph();
        const probe = page.locator('.react-flow__node[data-id="stage.probe"]');
        await probe.waitFor({ timeout: 8000 }).catch(() => { throw new Error('the graph draws no stage.probe node'); });
        const text = await probe.innerText();
        if (!text.includes('BashSensor') || text.includes('airflow_operator')) {
          throw new Error(`the stage.probe graph node reads "${text}", want BashSensor`);
        }
        await backToGrid();
      },
    },
    {
      name: 'parity: group dependencies run through join nodes (#2848)',
      run: async () => {
        const graph = await getJSON(`/ui/structure/structure_data?dag_id=${PARITY_DAG}`);
        const edges = new Set(graph.edges.map((e) => `${e.source_id}->${e.target_id}`));
        // The edges Airflow 3.3.2 serves for this DAG around stage >> stats.
        for (const e of [
          'wrap_up->stage.upstream_join_id',
          'stage.upstream_join_id->stage.probe', 'stage.upstream_join_id->stage.copy',
          'stage.probe->stage.downstream_join_id', 'stage.copy->stage.downstream_join_id',
          'stage.downstream_join_id->stats.upstream_join_id',
          'stats.upstream_join_id->stats.t1', 'stats.upstream_join_id->stats.t2',
          'route->work.upstream_join_id', 'work.downstream_join_id->wrap_up',
        ]) {
          if (!edges.has(e)) throw new Error(`structure_data has no edge ${e}: ${[...edges].join(', ')}`);
        }
        for (const e of edges) {
          if (/^stage\.(probe|copy)->stats\./.test(e)) throw new Error(`structure_data still has the task edge ${e}`);
        }
        const stage = graph.nodes.find((n) => n.id === 'stage');
        const joins = (stage?.children || []).filter((c) => c.type === 'join').map((c) => c.id).sort().join(',');
        if (joins !== 'stage.downstream_join_id,stage.upstream_join_id') throw new Error(`stage join nodes = "${joins}"`);
        // With the groups expanded the graph draws the join nodes.
        await openExpandedGraph();
        for (const id of ['stage.downstream_join_id', 'stats.upstream_join_id']) {
          await page.locator(`.react-flow__node[data-id="${id}"]`).waitFor({ timeout: 8000 })
            .catch(() => { throw new Error(`the graph draws no ${id} node`); });
        }
        await backToGrid();
      },
    },
    {
      name: 'parity: run and task instance notes are stored and shown (#2755)',
      run: async () => {
        const rid = await finishedRun();
        const runNote = 'run note ' + Date.now();
        const tiNote = 'task note ' + Date.now();
        const runPath = `/api/v2/dags/${PARITY_DAG}/dagRuns/${encodeURIComponent(rid)}`;
        await call('PATCH', runPath, { note: runNote });
        const run = await getJSON(runPath);
        if (run.note !== runNote) throw new Error(`run note read back as ${JSON.stringify(run.note)}`);
        const tiPath = `${runPath}/taskInstances/work.boom`;
        await call('PATCH', `${tiPath}?map_index=-1`, { note: tiNote });
        const ti = await getJSON(tiPath);
        if (ti.note !== tiNote) throw new Error(`task note read back as ${JSON.stringify(ti.note)}`);
        if (ti.state !== 'failed') throw new Error(`a note PATCH changed the task state to ${ti.state}`);
        await page.goto(`${url}/dags/${PARITY_DAG}/runs/${encodeURIComponent(rid)}`, { waitUntil: 'networkidle' });
        await page.getByText(runNote).first().waitFor({ timeout: 8000 })
          .catch(() => { throw new Error('the run page does not show the run note'); });
        await page.goto(`${url}/dags/${PARITY_DAG}/runs/${encodeURIComponent(rid)}/tasks/work.boom`, { waitUntil: 'networkidle' });
        await page.getByText(tiNote).first().waitFor({ timeout: 8000 })
          .catch(() => { throw new Error('the task instance page does not show the task note'); });
      },
    },
    {
      name: 'parity: task logs keep levels, sources and the folded traceback (#2754)',
      run: async () => {
        const rid = await finishedRun();
        const logs = async (task) => {
          const res = await page.request.get(
            `${url}/api/v2/dags/${PARITY_DAG}/dagRuns/${encodeURIComponent(rid)}/taskInstances/${task}/logs/1`,
            { headers: { Authorization: 'Bearer ' + (await token()), Accept: 'application/x-ndjson' } });
          if (!res.ok()) throw new Error(`${task} logs answered ${res.status()}`);
          return (await res.text()).trim().split('\n').map((l) => JSON.parse(l));
        };
        const warn = (await logs('work.ok')).find((e) => e.event === 'parity warning from ok');
        if (!warn || warn.level !== 'warning' || warn.logger !== 'ui_parity' || !String(warn.filename).endsWith('dag.py')) {
          throw new Error(`warning record = ${JSON.stringify(warn)}`);
        }
        const boom = await logs('work.boom');
        const err = boom.find((e) => Array.isArray(e.error_detail));
        const detail = err?.error_detail?.[0];
        if (!detail || detail.exc_type !== 'RuntimeError' || !detail.frames.at(-1)?.filename.endsWith('dag.py')) {
          throw new Error(`error event = ${JSON.stringify(err)}`);
        }
        if (detail.frames.some((f) => f.filename.includes('leoflow_runtime'))) {
          throw new Error('the traceback still shows runtime frames');
        }
        if (boom.some((e) => e.level === 'error' && /^\s+File "/.test(e.event || ''))) {
          throw new Error('the traceback is still split into one error line per frame');
        }
        await page.goto(`${url}/dags/${PARITY_DAG}/runs/${encodeURIComponent(rid)}/tasks/work.boom`, { waitUntil: 'networkidle' });
        await page.getByTestId('summary-RuntimeError').first().waitFor({ timeout: 10000 })
          .catch(() => { throw new Error('the log viewer shows no folded RuntimeError traceback'); });
      },
    },
    {
      name: 'parity: Gantt shows a retried try as failed and the retry as success (#2851)',
      run: async () => {
        // Airflow archives a retried try as failed. Stored as up_for_retry, the
        // SPA drew that try as live up to now, over the green bar of the retry.
        const rid = await finishedRun();
        await page.goto(`${url}/dags/${PARITY_DAG}/runs/${encodeURIComponent(rid)}`, { waitUntil: 'networkidle' });
        const ganttRes = page.waitForResponse((r) => r.url().includes(`/ui/gantt/${PARITY_DAG}/`), { timeout: 8000 });
        await page.getByRole('button', { name: /Show Gantt/i }).click({ timeout: 5000 });
        const body = await (await ganttRes).json();
        const tries = (body.task_instances || []).filter((t) => t.task_id === 'flaky')
          .map((t) => `${t.try_number}:${t.state}`).join(',');
        if (tries !== '1:failed,2:success') throw new Error(`flaky tries in the Gantt = "${tries}", want "1:failed,2:success"`);
        const live = (body.task_instances || []).filter((t) => t.end_date && ['up_for_retry', 'running', 'queued', 'scheduled'].includes(t.state));
        if (live.length) throw new Error(`ended tries reported in a live state: ${JSON.stringify(live)}`);
        const api = await getJSON(`/api/v2/dags/${PARITY_DAG}/dagRuns/${encodeURIComponent(rid)}/taskInstances/flaky/tries`);
        const apiTries = (api.task_instances || []).map((t) => `${t.try_number}:${t.state}`).join(',');
        if (apiTries !== '1:failed,2:success') throw new Error(`flaky /tries = "${apiTries}", want "1:failed,2:success"`);
      },
    },
    {
      name: 'parity: unscheduled DAG trigger dialog offers no data interval (#2757)',
      run: async () => {
        const dag = await getJSON(`/api/v2/dags/${PARITY_DAG}`);
        if (dag.timetable_summary !== null || dag.timetable_description !== 'Never, external triggers only') {
          throw new Error(`summary ${JSON.stringify(dag.timetable_summary)}, description ${JSON.stringify(dag.timetable_description)}`);
        }
        await page.goto(`${url}/dags/${PARITY_DAG}`, { waitUntil: 'networkidle' });
        await page.getByRole('button', { name: /^trigger/i }).first().click({ timeout: 5000 });
        await page.getByRole('dialog').first().waitFor({ timeout: 5000 });
        await page.waitForTimeout(800);
        if (await page.getByRole('dialog').getByText(/data interval/i).count()) {
          throw new Error('the Trigger dialog offers a data interval to an unscheduled DAG');
        }
        await page.keyboard.press('Escape');
      },
    },
    {
      name: 'parity: DAG routes answer the Airflow 3.3 DAGResponse and the next run (#2756, #2758)',
      run: async () => {
        const shapes = {
          '/api/v2/dags/hello': await getJSON('/api/v2/dags/hello'),
          '/api/v2/dags list': (await getJSON('/api/v2/dags?dag_id_pattern=hello')).dags.find((d) => d.dag_id === 'hello'),
          '/ui/dags': (await getJSON('/ui/dags?dag_id_pattern=hello')).dags.find((d) => d.dag_id === 'hello'),
          details: await getJSON('/api/v2/dags/hello/details'),
        };
        for (const [where, d] of Object.entries(shapes)) {
          if (!d) throw new Error(`${where} has no hello DAG`);
          const missing = DAG_RESPONSE_REQUIRED.filter((k) => !(k in d));
          if (missing.length) throw new Error(`${where} lacks ${missing.join(', ')}`);
          if (d.timetable_summary !== '@daily' || d.timetable_periodic !== true) {
            throw new Error(`${where}: summary ${d.timetable_summary}, periodic ${d.timetable_periodic}`);
          }
          const next = Date.parse(d.next_dagrun_run_after);
          if (!(next > Date.now() - 60000) || d.next_dagrun_logical_date !== d.next_dagrun_run_after) {
            throw new Error(`${where}: next run ${d.next_dagrun_run_after}, logical ${d.next_dagrun_logical_date}`);
          }
        }
      },
    },
  ];
}

module.exports = { paritySteps, PARITY_DAG };
