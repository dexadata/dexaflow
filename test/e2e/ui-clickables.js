#!/usr/bin/env node
//
// Clickable controls of the UI, driven in a real browser (#2907 to #2914).
//
// A click-through of every control of the UI next to Airflow 3.3.2 found
// buttons that answered but did nothing, or answered an error: Clear on a
// whole run re-ran no task, the Task Instances page was always empty, the
// task page polled a dependencies read that answered 404, a DAG's doc_md and
// its default_args owner were dropped, and the Import Variables dialog and
// the bulk delete of variables and connections answered 501. These steps
// click each of them and check what the click did.
//
// They drive the ui_clickables fixture DAG (test/e2e/ui-clickables), which
// the UI smoke job copies into the Lite workspace. ui-smoke.js runs them as
// its own steps:
//
//   for (const s of clickableSteps({ page, url, token })) await step(s.name, s.run);
//
// token() answers a fresh bearer token. Each run() throws on the first broken
// expectation.

const DAG = 'ui_clickables';

function clickableSteps({ page, url, token }) {
  const call = async (method, path, data) => {
    const opts = { headers: { Authorization: 'Bearer ' + (await token()) } };
    if (data !== undefined) opts.data = data;
    const res = await page.request.fetch(url + path, { method, ...opts });
    return { status: res.status(), text: await res.text() };
  };
  const getJSON = async (path) => {
    const { status, text } = await call('GET', path);
    if (status !== 200) throw new Error(`GET ${path} answered ${status}: ${text.slice(0, 200)}`);
    return JSON.parse(text);
  };
  const dialog = () => page.locator('[role=dialog]:visible, [role=alertdialog]:visible').last();
  // until polls check every second until it answers a truthy value.
  const until = async (what, seconds, check) => {
    for (let i = 0; i < seconds; i++) {
      const got = await check().catch(() => null);
      if (got) return got;
      await page.waitForTimeout(1000);
    }
    throw new Error(`${what} did not happen in ${seconds}s`);
  };
  let runID = '';
  const runPath = () => `/api/v2/dags/${DAG}/dagRuns/${encodeURIComponent(runID)}`;

  // finishedRun waits for the fixture DAG to register, triggers a run when it
  // has none and waits for that run to succeed.
  const finishedRun = async () => {
    if (runID) return runID;
    await until(`${DAG} registering`, 180, () => getJSON(`/api/v2/dags/${DAG}`));
    let runs = await getJSON(`/api/v2/dags/${DAG}/dagRuns?limit=1&order_by=-logical_date`);
    if (!runs.dag_runs?.length) await call('POST', `/api/v2/dags/${DAG}/dagRuns`, {});
    const run = await until(`the ${DAG} run finishing`, 180, async () => {
      runs = await getJSON(`/api/v2/dags/${DAG}/dagRuns?limit=1&order_by=-logical_date`);
      const r = runs.dag_runs?.[0];
      return r && (r.state === 'success' || r.state === 'failed') ? r : null;
    });
    if (run.state !== 'success') throw new Error(`the ${DAG} run ended ${run.state}, want success`);
    runID = run.dag_run_id;
    return runID;
  };
  const tries = async () => {
    const tis = await getJSON(runPath() + '/taskInstances');
    return Object.fromEntries((tis.task_instances || []).map((t) => [t.task_id, t]));
  };

  return [
    {
      // #2910: the button shows only when details serves doc_md.
      name: 'clickables: Dag Docs shows the DAG doc_md',
      run: async () => {
        await finishedRun();
        await page.goto(`${url}/dags/${DAG}`, { waitUntil: 'networkidle' });
        await page.getByRole('button', { name: 'Dag Docs' }).first().click({ timeout: 8000 });
        await dialog().getByText('Docs for the UI clickable checks').waitFor({ timeout: 8000 });
        await page.keyboard.press('Escape');
      },
    },
    {
      // #2914: the owner comes from default_args when dexaflow.yaml names none.
      name: 'clickables: the DAG details show the default_args owner',
      run: async () => {
        const dag = await getJSON(`/api/v2/dags/${DAG}`);
        if (JSON.stringify(dag.owners) !== '["clickers"]') throw new Error('owners = ' + JSON.stringify(dag.owners));
        await page.goto(`${url}/dags/${DAG}/details`, { waitUntil: 'networkidle' });
        await page.getByText('clickers', { exact: true }).first().waitFor({ timeout: 8000 });
      },
    },
    {
      // #2908: the page lists the task instances of every DAG.
      name: 'clickables: the Task Instances page lists the fixture tasks',
      run: async () => {
        await finishedRun();
        await page.goto(`${url}/task_instances`, { waitUntil: 'networkidle' });
        await page.locator('table').getByText(DAG).first().waitFor({ timeout: 8000 });
      },
    },
    {
      // #2907: "Clear existing tasks", the default, must run every task again.
      name: 'clickables: Clear on the run re-runs every task',
      run: async () => {
        await finishedRun();
        const before = await tries();
        await page.goto(`${url}/dags/${DAG}/runs/${encodeURIComponent(runID)}`, { waitUntil: 'networkidle' });
        await page.getByRole('button', { name: /shift\+c to clear/i }).first().click({ timeout: 8000 });
        await dialog().getByRole('button', { name: /^Confirm/i }).last().click({ timeout: 8000 });
        await until('both tasks running again', 180, async () => {
          const now = await tries();
          return ['first', 'second'].every((t) => now[t] && now[t].try_number > before[t].try_number && now[t].state === 'success');
        });
      },
    },
    {
      // #2913: the Details tab of a task that has not started polls the
      // dependencies blocking it, which answered 404. second waits for
      // first, which sleeps, on a run of its own.
      name: 'clickables: a waiting task reads its blocking dependencies',
      run: async () => {
        await finishedRun();
        const { status, text } = await call('POST', `/api/v2/dags/${DAG}/dagRuns`, {});
        if (status !== 200) throw new Error(`triggering ${DAG} answered ${status}: ${text.slice(0, 200)}`);
        const waiting = JSON.parse(text).dag_run_id;
        const answers = [];
        const seen = (res) => { if (/\/dependencies(\?|$)/.test(res.url())) answers.push(res.status()); };
        page.on('response', seen);
        try {
          await page.goto(`${url}/dags/${DAG}/runs/${encodeURIComponent(waiting)}/tasks/second/details`, { waitUntil: 'domcontentloaded' });
          await until('the dependencies read', 12, async () => answers.length > 0);
        } finally {
          page.off('response', seen);
        }
        if (answers.some((s) => s !== 200)) throw new Error('dependencies answered ' + answers.join(', '));
      },
    },
    {
      // #2909: the dialog sends a bulk create, which answered 501.
      name: 'clickables: Import Variables creates the variables of the file',
      run: async () => {
        await page.goto(`${url}/variables`, { waitUntil: 'networkidle' });
        await page.getByRole('button', { name: 'Import Variables' }).first().click({ timeout: 8000 });
        await dialog().locator('input[type=file]').first().setInputFiles({
          name: 'variables.json', mimeType: 'application/json',
          buffer: Buffer.from(JSON.stringify({ clk_imp_a: 'one', clk_imp_b: { nested: 2 } })),
        });
        await dialog().getByRole('button', { name: /^Import/i }).last().click({ timeout: 8000 });
        await until('the imported variables', 15, async () => (await call('GET', '/api/v2/variables/clk_imp_b')).status === 200);
        const b = await getJSON('/api/v2/variables/clk_imp_b');
        if (b.value !== '{"nested":2}') throw new Error('clk_imp_b = ' + JSON.stringify(b.value));
      },
    },
    {
      // #2909: selecting rows and deleting them sends a bulk delete.
      name: 'clickables: deleting selected variables removes them',
      run: async () => {
        await page.goto(`${url}/variables`, { waitUntil: 'networkidle' });
        await bulkDelete(page, dialog, ['clk_imp_a', 'clk_imp_b']);
        await until('the variables gone', 15, async () => {
          const [a, b] = await Promise.all([call('GET', '/api/v2/variables/clk_imp_a'), call('GET', '/api/v2/variables/clk_imp_b')]);
          return a.status === 404 && b.status === 404;
        });
      },
    },
    {
      name: 'clickables: deleting selected connections removes them',
      run: async () => {
        for (const id of ['clk_conn_a', 'clk_conn_b']) {
          const { status, text } = await call('POST', '/api/v2/connections', { connection_id: id, conn_type: 'http', host: 'example.com' });
          if (status !== 201) throw new Error(`creating ${id} answered ${status}: ${text.slice(0, 200)}`);
        }
        await page.goto(`${url}/connections`, { waitUntil: 'networkidle' });
        await bulkDelete(page, dialog, ['clk_conn_a', 'clk_conn_b']);
        await until('the connections gone', 15, async () => {
          const [a, b] = await Promise.all([call('GET', '/api/v2/connections/clk_conn_a'), call('GET', '/api/v2/connections/clk_conn_b')]);
          return a.status === 404 && b.status === 404;
        });
      },
    },
  ];
}

// bulkDelete ticks the row of each key on the current list page, then deletes
// the selection from the action bar the selection opens.
async function bulkDelete(page, dialog, keys) {
  for (const key of keys) {
    await page.locator('tr', { hasText: key }).first().locator('input[type=checkbox]').first().check({ force: true, timeout: 8000 });
  }
  await page.getByRole('button', { name: 'Delete', exact: true }).first().click({ timeout: 8000 });
  await dialog().getByRole('button', { name: /Delete|Confirm|Yes/i }).last().click({ timeout: 8000 });
}

module.exports = { clickableSteps };
