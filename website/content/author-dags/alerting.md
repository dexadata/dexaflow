---
# --- AUTO redirect aliases (build_redirects.py) — do not edit by hand ---
aliases:
  - /alerting.html
# --- end AUTO redirect aliases ---
title: On-failure alerting
linkTitle: Alerting
weight: 50
description: "Notify on run failure from dexaflow.yaml: Slack, Google Chat, Microsoft Teams, Discord or a generic webhook, with no extra task and no Python."
---

Dexaflow can **notify you when a run fails** on Slack, Google Chat, Microsoft
Teams, Discord or any generic webhook, with no extra task and no Python. You
declare the rules in `dexaflow.yaml`; the **scheduler fires them in Go** the
moment a DagRun reaches the terminal `failed` state.

```yaml
# dexaflow.yaml
alerts:
  on_failure:
    - type: slack
      conn: slack_prod
      message: "🚨 {{dag}} run {{run_id}} failed on {{task}}"
    - type: google_chat
      conn: gchat_oncall
    - type: webhook
      conn: pagerduty
```

That's it. Compile and deploy as usual — when a run of this DAG fails, both the
Slack message, the Google Chat message and the PagerDuty webhook fire.

**Which DAGs.** The block works the same for every DAG a project compiles: an
Airflow `dag.py` (TaskFlow or classic operators) and a dbt project declared with
`dbt:` alike. `dexaflow compile` copies it into the compiled `dag.json`, so the
DAG's code needs no change and no import.

> **Native, not a task.** This runs in the control plane on the terminal failure —
> no task pod, no Python in the hot path, and it can't be skipped by an upstream
> failure the way a notify *task* can. For the task-based pattern (and its
> trade-offs) see [When to use a task instead](#when-to-use-a-task-instead).

## How it works

```mermaid
flowchart TB
  A["dexaflow.yaml<br/>alerts:"] -->|"compile<br/>(validate + overlay)"| B["dag.json<br/>(alerts baked in)"]
  B --> C["scheduler sees the run reach <code>failed</code>"]
  C -->|"off the tick, in a goroutine"| D["for each rule:<br/>resolve connection → endpoint URL,<br/>render the message, POST it"]
  D --> E["Slack, Google Chat, Teams, Discord, PagerDuty, Opsgenie"]
```

Three guarantees hold by design:

- 🔒 **The secret stays in the connection.** The webhook URL (which *is* a secret)
  lives encrypted in a managed connection — never in `dexaflow.yaml` and never in
  the compiled `dag.json`.
- 🛟 **Best-effort, retried.** A delivery that fails (a 500, a bad URL, a missing
  connection) is logged and can **never** fail the run, and one bad rule never
  stops the others. The scheduler tries the run's rules again every 2 minutes,
  up to 5 attempts in all, and logs `on-failure alert GAVE UP` when the last one
  fails too. A retry sends every rule again, so a rule that already landed may
  post twice: a duplicate beats a missed page.
- ⚡ **Off the tick path.** Alerts dispatch in a detached goroutine, so a slow
  endpoint can't stall the scheduler.

## Setting up the connection

An alert channel is an ordinary managed connection: there is no separate
kind of connection for alerts. Create it once, in any of three ways, then
reference it by id from any DAG:

- **The UI:** **Admin → Connections**, add a connection of type `http` (or
  `slack`) and paste the webhook URL in **Password**.
- **The CLI:** `printf %s "$WEBHOOK_URL" | dexaflow connections set gchat_oncall --conn-type http --password-stdin`
  (`--target prod` for a cluster; see
  [`dexaflow connections set`](/reference/cli/dexaflow_connections_set/)).
- **The API:** `POST /api/v2/connections`, as the tabs below show.

The URL goes in **Password** so it is encrypted at rest and never shown back.
A connection that already
keeps the whole URL in its **Host** and leaves the password empty, the shape
Cloud Composer and the Airflow provider docs use for webhook connections,
works too: the `alerts:` block falls back to a host that starts with
`http://` or `https://`. When both are set, the password wins.

{{% alert title="A URL in the host is not a secret" color="warning" %}}
The host is stored in clear and shown to everyone who can read connections,
in the UI and in `GET /api/v2/connections`, as in Airflow. A webhook URL
carries the token that lets anyone post to the channel, so prefer the
password. Keep the URL in the host only for a connection that must also
serve Airflow code reading `.host`, and treat its readers as holders of
the token.
{{% /alert %}}

**The URL is checked before a run needs it.** Only an `http://` or
`https://` URL is accepted. A deploy whose `alerts:` rule names an existing
connection without one is refused, and so is a write that would leave the
connection of an active DAG's alert without one; both errors name the DAG
and the connection, never the URL. A connection created after the DAG is
checked when it is written. A send that still finds no URL (the connection
was deleted, say) is logged by the scheduler and retried, as before.

{{< tabpane text=true >}}
{{% tab header="Slack" %}}

Create a [Slack incoming webhook](https://api.slack.com/messaging/webhooks)
and store its full URL:

```console
$ curl -X POST .../api/v2/connections -d '{
    "connection_id":"slack_prod","conn_type":"slack",
    "password":"https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXX"}'
```
{{% /tab %}}
{{% tab header="Google Chat" %}}

In the Google Chat space, open **Apps & integrations**, add a **webhook** and
copy its URL (it carries the `key` and `token` that authorize posting):

```console
$ curl -X POST .../api/v2/connections -d '{
    "connection_id":"gchat_oncall","conn_type":"http",
    "password":"https://chat.googleapis.com/v1/spaces/AAAA/messages?key=XXXX&token=YYYY"}'
```

Use `type: google_chat` in the rule.
{{% /tab %}}
{{% tab header="Microsoft Teams" %}}

Teams posts through a **Workflows** webhook: in the channel, open **Workflows**,
pick the template that posts to a channel when a webhook request is received,
and copy the URL it gives. The Office 365 connector webhooks Teams used before
are retired and no longer post.

```console
$ curl -X POST .../api/v2/connections -d '{
    "connection_id":"teams_oncall","conn_type":"http",
    "password":"https://prod-00.westus.logic.azure.com/workflows/..."}'
```

Use `type: teams` in the rule.
{{% /tab %}}
{{% tab header="Discord" %}}

In the Discord channel settings, open **Integrations**, create a **webhook** and
copy its URL:

```console
$ curl -X POST .../api/v2/connections -d '{
    "connection_id":"discord_oncall","conn_type":"http",
    "password":"https://discord.com/api/webhooks/000000000000000000/XXXXXXXX"}'
```

Use `type: discord` in the rule.
{{% /tab %}}
{{% tab header="Generic webhook" %}}

Any endpoint that accepts a JSON `POST` (PagerDuty Events v2, Opsgenie, your
own service):

```console
$ curl -X POST .../api/v2/connections -d '{
    "connection_id":"pagerduty","conn_type":"http",
    "password":"https://events.pagerduty.com/v2/enqueue"}'
```

An endpoint that wants a token outside the URL reads it from a `headers` object
in the connection's `extra`, for example
`"extra":"{\"headers\":{\"Authorization\":\"GenieKey abc\"}}"`.
{{% /tab %}}
{{< /tabpane >}}

> The webhook URL goes in `password` on purpose: Dexaflow encrypts it at rest and
> hands it straight to the sender at failure time. `login`, `schema` and `port`
> are ignored for alert connections, and `host` is read only when the password
> is empty.

## The message

`message` is optional. When set, these placeholders are substituted at failure
time; when omitted, Dexaflow sends a default one-line summary.

| Placeholder        | Becomes                                             |
| ------------------ | --------------------------------------------------- |
| `{{dag}}`          | the DAG id                                              |
| `{{run_id}}`       | the run id you see in the UI (`manual__2026-07-30T…`)   |
| `{{logical_date}}` | the run's logical date, RFC3339                         |
| `{{task}}`         | the first task that failed                              |
| `{{tasks}}`        | every failed task, comma-separated                      |

A placeholder with no value for this run renders `(none)` rather than an empty
string — `{{logical_date}}` on a manually triggered run, for example. An alert
reading `failed for logical date ` is indistinguishable from a truncated one, so
the marker is deliberate.

Anything else in `{{…}}` is a **compile error**, naming the offending placeholder
and listing what is available. A typo used to survive compile and reach the
alert verbatim, which meant discovering it in the message that was supposed to
explain an outage.

**What each channel receives:**

- **`slack`** and **`google_chat`**: the incoming-webhook shape both accept,
  `{"text": "<your message>"}`.
- **`teams`**: a message carrying one Adaptive Card whose only element is a
  wrapped text block with your message, the shape a Teams Workflows webhook
  posts to the channel.
- **`discord`**: `{"content": "<your message>"}`. Discord refuses a message
  longer than 2000 characters, so keep the template short.
- **`webhook`** → a structured JSON body, so your service can route on it:

  ```json
  {
    "dag_id": "sales",
    "run_id": "manual__2026-07-17T09:00:00Z",
    "logical_date": "2026-07-17T09:00:00Z",
    "failed_tasks": ["transform"],
    "message": "🚨 sales run … failed on transform"
  }
  ```

## When to use a task instead

The `alerts:` block is the right default. But if you need the notification to run
your **own code** (enrich the payload, hit an internal API, page via a provider
operator), add a notify **task** guarded by a failure trigger rule — it runs in a
pod with full operator fidelity:

```python
alert = SlackWebhookOperator(
    task_id="alert", slack_webhook_conn_id="slack",
    message="pipeline failed 🚨", trigger_rule="one_failed",
)
[extract, transform] >> alert
```

Trade-off: a task runs a pod and is itself a task in the graph (it can be skipped
if the whole run is torn down), whereas the native `alerts:` block always fires on
the terminal failure, in the control plane, for free.

## The Airflow `on_failure_callback`

If you already write Airflow, you can also use its native **per-task**
`on_failure_callback` — a Python callable set on the operator or `@task`. Dexaflow
runs it **in-process, inside the task's own pod**, on the task's **terminal**
failure:

```python
def alert(context):
    # your code: enrich, page, post — runs in the task pod on final failure
    print("failed:", context["task_instance"].task_id)

@task(on_failure_callback=alert, retries=2)
def transform(): ...
```

Set it in the DAG's `default_args` to arm every task of the DAG, as in Airflow.
A task that passes its own callback keeps it, and `on_failure_callback=None` on a
task opts that task out. A bash task cannot run a Python callback (bash replaces
the task's process), so a callback inherited by one fails the compile with the
task named: opt it out with `on_failure_callback=None`, or alert through the
`alerts:` block. An `EmptyOperator` is the exception: it cannot fail, so it
simply does not take the inherited callback. `on_success_callback` and `on_retry_callback` are refused at
compile, on a task or in `default_args`.

<!-- docs-example: skip (a fragment: the callback and the imports are elided) -->
```python
@dag(schedule="@daily", default_args={"on_failure_callback": alert, "retries": 2})
def sales(): ...
```

How it differs from the `alerts:` block:

| | `alerts:` block | `on_failure_callback` |
| --- | --- | --- |
| Scope | the whole **DagRun** | one **task** |
| Runs where | control plane (Go) | the task's **pod** (your Python) |
| Fires when | the run reaches `failed` | that task's **final** attempt fails |
| Needs a pod | no | yes (it's your task's pod) |
| Reads the connection | the server, in Go: `password`, or a URL `host` when the password is empty | your code, through Airflow (`BaseHook.get_connection`), from the `AIRFLOW_CONN_<ID>` the task receives: any field |

Both read the same managed connection, so one webhook connection can serve
both. A callback that reads it declares it, in the task's `connections:` or
the DAG's `callbacks:` block.

**Only the terminal attempt fires it.** The callback runs only once retries are
exhausted (`try_number > max_tries`, where `max_tries` is the retries on
top of the first try, as on Airflow), matching Airflow. With `retries: 2` a
`fail → fail → success` run fires it **zero** times; a `fail × 3` run fires it
**once**, on the last attempt. It's best-effort and anti-loop: a callback that
raises never changes the task's own `failed` outcome and can't re-trigger
itself. It does not fail silently either: its traceback goes to the task log at
error level, and the task's failure reason names it, for example
`task exited non-zero; on_failure_callback alert raised KeyError: 'slack_webhook' (its alert was not sent)`
([#2565](https://github.com/dexadata/dexaflow/issues/2565)).

**Linking the alert to the log.** `context["ti"].log_url` is the UI page of
the failed try's log, as in Airflow, when the control plane knows its own
address: set [`server.public_url`](/reference/configuration/) (Helm
`config.publicUrl`) to the URL your browser opens the UI at. Without it
`log_url` is an empty string. The task instance also carries `hostname`,
`start_date`, `end_date`, `duration` and `state` (`failed` in the callback);
the [run context](/author-dags/operators-sensors/#the-full-run-context) lists
the rest.

**Where it works — and where the compiler stops you.** It runs on any
Python-executed task: a provider **operator** or a **`@task`**. It **cannot** run
on the two task types that leave no Python to run it, and the compiler rejects
those **loudly** rather than dropping the callback silently:

- **`bash`**: the Python runtime, when it runs at all, `exec`s bash in place, so no Python is left.
- **`http_api`** — *removed (ADR 0047/0048).* `HttpOperator` now runs in a pod like
  any provider operator (declare `connectors: [http]`); the old inline path ran in
  the control-plane process and is being removed.

**On a provider operator**, the pod builds the operator from the arguments in
`dag.json`, which cannot carry a Python callable. So on the final failed attempt
the runtime imports your `dag.py` again, as Airflow loads it, and reads the
callback off the task with the same `task_id`. Top-level code in `dag.py` runs
once more in the pod on that attempt, as it does for every `@task`. Before 0.5.7
the callback on an operator never ran (#484); a DAG compiled by an older CLI
keeps that behavior until it is compiled and deployed again.

A task's `on_success_callback` and `on_retry_callback` aren't wired yet; they're
a loud compile error, never a silent drop. On the DAG itself, both
`on_failure_callback` and `on_success_callback` work: see the next section.

## DAG-level `on_failure_callback` and `on_success_callback`

An `on_failure_callback` or `on_success_callback` passed to the DAG (not in
`default_args`) runs **once per run**, when the run settles in that state, as
in Airflow ([#2568](https://github.com/dexadata/dexaflow/issues/2568)):

<!-- docs-example: skip (a fragment: the callback body and the tasks are elided) -->
```python
def page_oncall(context):
    ti = context.get("ti")  # the failed task that ended last; absent if none failed
    print(context["reason"], context["run_id"], ti.task_id if ti else None)

@dag(schedule="@daily", on_failure_callback=page_oncall, on_success_callback=[notify])
def sales(): ...
```

**How it runs.** When the run settles, the scheduler creates the run's
**callback attempt**, a short attempt in the DAG's own image that imports
`dag.py`, finds the DAG and calls every callable with Airflow 3.2's callback
context:

- `reason` is `"task_failure"` for a failed run and `"success"` for a
  successful one.
- With a relevant task instance (on failure, the failed task that ended last;
  on success, the succeeded one that ended last), the context is that task's
  full context (`ti`, `task`, `dag`, `dag_run`, `params`, `ds`, the data
  interval, `var`, `conn` and the rest) plus `reason`. `ti.xcom_pull` reads
  the return value of any task of the run. Two that ended at the same instant
  go to the one created first, as Airflow's pick does; task instances created
  in the same millisecond, or before 0.5.10 moved to time-ordered keys, are
  ordered by their key instead, which may pick another one than Airflow.
- The callback is the one the scheduler claimed when it settled the run: a run
  settled `failed` and then marked `success` by hand still runs its
  `on_failure_callback`.
- Without one (a failed run whose tasks all ended `upstream_failed`, say), the
  context is `dag`, `run_id` and `reason` only, as in Airflow: there is no
  `ti` key.

**What it never does.** It never changes the run's state, and it is not
retried: a callable that raises is logged with its traceback, the other
callables still run, and the callback attempt ends `failed` with the error as
its reason. It pushes no XCom. Clearing the run cancels a pending callback
attempt and runs the callback again when the run settles again; clearing or
marking the callback itself by its task id, `__dag_callback__`, is refused. A
DAG may not declare a task with that id.

**Its scope.** Without a `callbacks:` block, the callback gets the DAG's
`connections:` and `variables:` declaration, like a task that does not narrow
its own. A callback that needs a connection no task uses (a Slack or ticketing
connection) declares it in `dexaflow.yaml`, with its deadlines:

```yaml
callbacks:
  connections: [slack_alerts]
  variables: [oncall_channel]
  start_within: 30m   # fail the callback attempt if it has not started by then
  timeout: 10m        # its execution timeout
```

`start_within` and `timeout` take a number and `s`, `m` or `h`; the defaults
are 30 minutes and 10 minutes. A `callbacks:` block on a DAG that declares no
DAG-level callback is refused at compile, and a name the tenant does not know
is refused at registration, as for tasks.

**Where to see it.** The callback attempt has its own try and log, under the
reserved task id `__dag_callback__`; it is left out of the grid, the run's task
lists, its state rollup and the `/api/v2` task instance lists. Read it with
`GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks`: one entry per try,
with the callback the settle claimed (`kind`, on the current try), its state,
its timestamps, why it failed and the `log_url` of its log. The UI is
Airflow's own, which has no place for a DAG callback, so the run's page does
not show it; the endpoint is where to look.

**Upgrading.** A callback attempt runs the agent and Python runtime of the DAG's
image: rebuild the image on this release's base image, or the attempt fails
with "unsupported operator". Callbacks start only once every scheduler and API
replica runs this release and no session of an earlier release is connected to
the database; runs that settle before then get none. Rolling back
requires running the down migrations first; see the
[version notes](/operate/upgrades/version-notes/).

## Reference

| Field                      | Required | Notes                                              |
| -------------------------- | -------- | -------------------------------------------------- |
| `alerts.on_failure[].type` | yes      | `slack`, `google_chat`, `teams`, `discord` or `webhook` |
| `alerts.on_failure[].conn` | yes      | managed connection id; its secret = the endpoint URL |
| `alerts.on_failure[].message` | no    | templated (see above); empty → default summary     |

{{% alert title="Scope today" color="info" %}}
Two on-failure surfaces ship: the native `alerts:` block (this page's focus,
firing on the terminal **DagRun** failure) and Airflow's per-task
`on_failure_callback` (above), which runs in the task's pod on its terminal
failure. The DAG's own `on_failure_callback` and `on_success_callback` run
once per settled run (above). A task's `on_success` / `on_retry` callbacks and
SLA-miss alerts are not wired yet (a loud compile error, never a silent drop),
tracked in [#424](https://github.com/dexadata/dexaflow/issues/424).
{{% /alert %}}
