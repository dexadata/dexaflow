---
title: UI plugins
linkTitle: UI plugins
weight: 95
description: Add pages, task instance tabs and links to the bundled Airflow UI with plugins declared in a directory.
---

The bundled UI is the Airflow 3 UI, and it discovers its plugins the way
Airflow does: it reads `GET /api/v2/plugins` and renders what each plugin
declares. Dexaflow does not run Airflow's Python plugins. You declare the UI
part of a plugin in a directory instead, and the server lists it and serves its
files.

A plugin can declare two kinds of view:

- A **react_app** is a JavaScript module the UI imports and renders as a page
  of its own, or as a tab on a DAG, DAG run, task or task instance page.
- An **external_view** is a link in the navigation, or a page the UI shows in a
  frame on one of those same pages.

Only the UI part of an Airflow plugin applies. Macros, operator extra links,
listeners, timetables and FastAPI apps are not loaded, and are listed as empty.

## Declare a plugin

Point `ui.plugins_dir` (`DEXAFLOW_UI_PLUGINS_DIR`) at a directory with one
subdirectory per plugin. The subdirectory's name is the plugin's name:
lowercase letters, digits, `-` and `_`. Each one holds a `plugin.yaml` and the
files it serves.

```text
ui-plugins/
  run-notes/
    plugin.yaml
    run-notes.js
```

```yaml
# ui-plugins/run-notes/plugin.yaml
react_apps:
  - name: Run notes
    bundle: run-notes.js          # a file of this plugin
    destination: task_instance    # a tab on every task instance page
    url_route: run-notes
external_views:
  - name: Team dashboard
    href: https://grafana.example.com/d/abc?var-dag={DAG_ID}
    destination: nav
    category: browse
    url_route: team-dashboard
```

| Field | Applies to | Meaning |
|---|---|---|
| `name` | both | Required. The menu entry or tab title. |
| `bundle` | react_app | Required. The JavaScript module: a `.js` or `.mjs` file of the plugin, or a URL. |
| `href` | external_view | Required. The link or framed page: a file of the plugin, or a URL. |
| `destination` | both | Where the view appears: `nav` (the default), `dag`, `dag_run`, `task`, `task_instance`, and for a react_app also `base`. |
| `url_route` | both | The path segment of the view, `/plugin/<url_route>`. Lowercase letters, digits, `-` and `_`, unique across all plugins. `api-tokens` is taken by the built-in plugin. |
| `category` | both | The navigation menu a `nav` view goes in, as in Airflow (for example `browse`, `docs`, `admin` or `user`). |
| `icon`, `icon_dark_mode` | both | An icon for the menu entry: a file of the plugin, or a URL. |

A value that names a file is a path relative to the plugin's directory, and
the file must exist. A URL is an absolute `http://` or `https://` URL, or a
root-relative path such as `/static/logo.svg`; no other scheme is accepted. An
`href` may carry the placeholders the UI fills from the page it is on, such as
`{DAG_ID}`.

## Write a react_app

The bundle is an ES module. When it runs, it sets
`globalThis.AirflowPlugin` to a React function component. The UI renders that
component with the page's ids as props: `dagId`, `runId`, `taskId` and
`mapIndex`, each present when the page has it.

```js
// ui-plugins/run-notes/run-notes.js
globalThis.AirflowPlugin = ({ dagId, runId, taskId }) =>
  `Run notes for ${taskId} in ${dagId}/${runId}`;
```

This is the plugin the UI smoke test opens on a task instance page, in
`test/e2e/ui-plugins/run-notes/`. A component that does more is usually built
with a bundler, such as Vite in library mode, into one ES module. The UI does
not hand its own React to a plugin, so a bundle that uses React hooks brings
its own copy of React.

The component calls the API the way the UI does: from the same origin, with the
user's session.

## Trust

A plugin runs with the full rights of whoever views it, admins included, and in
every tenant: a bundle, or a page a view frames from the plugin, can call any
API that user can, such as creating an API token. Plugins are server-wide, not
per tenant. Install only code you would build into the server itself, and treat
write access to the plugins directory or volume like write access to the server
image.

## How the files are served

The server serves a plugin's files at `/ui/plugins/<plugin>/<path>`, and a
`bundle` or `href` that names a file is listed with that address. Like every
`/ui` route, the files need a signed-in user, so a bundle can stay private. A
JavaScript file is served as `text/javascript`, which a module import requires.
`plugin.yaml`, hidden files, and anything outside the plugin's directory are
never served, including through a symbolic link. A symbolic link that stays
inside the directory is followed, whatever it points at there, so do not link
to `plugin.yaml` or a hidden file.

## Errors and reloads

The server reads the directory once, at boot:

- A directory that does not exist or cannot be read fails boot.
- A plugin whose `plugin.yaml` does not validate is skipped. The other plugins
  still load. The server logs a warning, and
  `GET /api/v2/plugins/importErrors` lists the skipped plugin with the reason,
  the same way Airflow lists a plugin that fails to import.

A change to `plugin.yaml`, and a new plugin, take effect after a restart. A
changed file of a plugin that already loaded is served at once, including when
the kubelet updates a ConfigMap volume, which it does about a minute after the
ConfigMap changes. To roll the pods on a change instead, put a checksum of the
ConfigMap in `podAnnotations`.

## Ship plugins with the Helm chart

`ui.plugins.volume` takes any Kubernetes volume source. The chart mounts it
read-only at `/etc/dexaflow/ui-plugins` in the pods that serve the API, and sets
`DEXAFLOW_UI_PLUGINS_DIR` to that path. With `split.enabled`, the scheduler pods
do not get it. Small plugins fit in a ConfigMap, and its `items` lay the keys
out as directories:

```sh
kubectl create configmap ui-plugins \
  --from-file=plugin.yaml=ui-plugins/run-notes/plugin.yaml \
  --from-file=run-notes.js=ui-plugins/run-notes/run-notes.js
```

```yaml
ui:
  plugins:
    volume:
      configMap:
        name: ui-plugins
        items:
          - key: plugin.yaml
            path: run-notes/plugin.yaml
          - key: run-notes.js
            path: run-notes/run-notes.js
```

A ConfigMap holds at most 1 MiB. For larger bundles, use a
`persistentVolumeClaim`, or an `image` volume on Kubernetes 1.33 and later.

On Dexaflow Local, set `DEXAFLOW_UI_PLUGINS_DIR` before `dexaflow local`.
