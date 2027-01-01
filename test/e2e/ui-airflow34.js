#!/usr/bin/env node
//
// The Airflow 3.4 UI screens that read endpoints Dexaflow added for it,
// driven in a real browser: the run and task state counts of the Dags list,
// the user menu's display name, the pause toggle (which sends
// scheduling_state), the bulk pause of the Dags list and the version diff.
// Without those endpoints the counts stayed skeletons, the menu read
// "undefined", the toggle answered 400 and the bulk route fell on :dag_id.
//
// ui-smoke.js runs them as its own steps, on the scaffolded hello DAG:
//
//   for (const s of airflow34Steps({ page, url, user, token })) await step(s.name, s.run);
//
// token() answers a fresh bearer token. Each run() throws on the first broken
// expectation.

function airflow34Steps({ page, url, user, token }) {
  const call = async (method, path, data) => {
    const opts = { headers: { Authorization: 'Bearer ' + (await token()) } };
    if (data !== undefined) opts.data = data;
    const res = await page.request.fetch(url + path, { method, ...opts });
    const text = await res.text();
    if (!res.ok()) throw new Error(`${method} ${path} answered ${res.status()}: ${text.slice(0, 200)}`);
    return JSON.parse(text);
  };
  const paused = async () => (await call('GET', '/api/v2/dags/hello')).is_paused;

  return [
    {
      name: 'dags list: run and task state counts render (3.4)',
      run: async () => {
        await page.goto(`${url}/dags`, { waitUntil: 'networkidle' });
        for (const id of ['run-state-counts-hello', 'recent-task-state-counts-hello']) {
          await page.locator(`[data-testid="${id}"]`).first().waitFor({ timeout: 10000 })
            .catch(() => { throw new Error(`the Dags list never rendered ${id} (still loading?)`); });
        }
        const pills = await page.locator('[data-testid="run-state-counts-hello"]').first().innerText();
        if (!/\d/.test(pills)) throw new Error(`hello's run state counts read "${pills}"`);
      },
    },
    {
      name: 'user menu names the signed-in user (3.4)',
      run: async () => {
        await page.goto(`${url}/dags`, { waitUntil: 'networkidle' });
        await page.getByRole('button', { name: /^user$/i }).first().click({ timeout: 8000 });
        const item = page.getByText(/\(id: /).first();
        await item.waitFor({ timeout: 5000 });
        const text = await item.innerText();
        await page.keyboard.press('Escape');
        if (text.includes('undefined') || !text.includes(user)) throw new Error(`the user menu reads "${text}"`);
      },
    },
    {
      name: 'pause toggle sends scheduling_state and pauses (3.4)',
      run: async () => {
        if (await paused()) await call('PATCH', '/api/v2/dags/hello', { is_paused: false });
        await page.goto(`${url}/dags/hello`, { waitUntil: 'networkidle' });
        const sent = page.waitForRequest((r) => r.method() === 'PATCH' && /\/api\/v2\/dags\/hello(\?|$)/.test(r.url()), { timeout: 8000 });
        await page.locator('[data-testid="toggle-pause"]').first().click({ timeout: 8000 });
        // With unfinished runs the UI asks pause or drain; with confirmation
        // on it asks to confirm. Pausing now is the choice Dexaflow serves.
        const dialog = page.getByRole('dialog');
        if (await dialog.count()) {
          await dialog.getByRole('button', { name: /^(pause|confirm)/i }).first().click({ timeout: 5000 });
        }
        const req = await sent;
        if (!String(req.postData()).includes('scheduling_state')) throw new Error(`the toggle sent ${req.postData()}`);
        for (let i = 0; i < 10 && !(await paused()); i++) await page.waitForTimeout(500);
        if (!(await paused())) throw new Error('hello is not paused after the toggle');
      },
    },
    {
      name: 'bulk resume of the Dags list applies per DAG (3.4)',
      run: async () => {
        const out = await call('PATCH', '/api/v2/dags/bulk', {
          actions: [{
            action: 'update', action_on_non_existence: 'skip',
            entities: [{ dag_id: 'hello', scheduling_state: 'active' }, { dag_id: 'no_such_dag', scheduling_state: 'active' }],
          }],
        });
        if (JSON.stringify(out.update?.success) !== '["hello"]') throw new Error(`bulk update = ${JSON.stringify(out.update)}`);
        if (await paused()) throw new Error('hello is still paused after the bulk resume');
      },
    },
    {
      name: 'version diff answers its schema (3.4)',
      run: async () => {
        const diff = await call('GET', '/api/v2/dags/hello/dagVersions/diff?base_version_number=1&target_version_number=1');
        if (diff.mode !== 'observed_state' || !Array.isArray(diff.changes) || diff.total_changes !== 0) {
          throw new Error(`diff of a version with itself = ${JSON.stringify(diff).slice(0, 200)}`);
        }
      },
    },
  ];
}

module.exports = { airflow34Steps };
