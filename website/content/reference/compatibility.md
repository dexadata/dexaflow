---
title: Compatibility
weight: 64
description: "The platforms Dexaflow runs on and talks to, per release line, and whether each is tested in CI, supported or best effort."
---

What each release line runs on and talks to. Read it before installing and
before upgrading your cluster, database or Python line.

Every cell carries one of three marks:

- **Tested in CI**: a CI job runs Dexaflow against it; the job is linked.
- **Supported**: expected to work and fixed when it does not, but no CI job
  runs it.
- **Best effort**: not tested and not promised; reports are welcome.

## 0.7.x

0.7.0 raises the Kubernetes floor to 1.33: `kubeVersion` in `Chart.yaml`
makes `helm install` and `helm upgrade` refuse an older cluster. Helm 4 is the
supported client and Helm 3 is best effort
([version notes](/operate/upgrades/version-notes/#upgrading-to-070-the-chart-needs-kubernetes-133-and-helm-4)).

{{% compatibility "0.7.x" %}}

## 0.6.x

Read against the CI jobs below on 2026-12-08, for `v0.6.0-rc.3`. The
PostgreSQL rows are those of 0.6.3: PostgreSQL 18 is the one tested version
([#2572](https://github.com/dexadata/dexaflow/issues/2572)), and every other
major is best effort. 0.6.0 was tested on 16; 0.6.1 and 0.6.2 also ran the
integration tests on 16.

{{% compatibility "0.6.x" %}}

## 0.5.x

{{% compatibility "0.5.x" %}}

## What each release ships

The Airflow UI bundle embedded in the server, the Airflow Task SDK the
runtime images install and the Airflow line it pairs with, and the Python
lines of the runtime images and of their data variant, one row per release
from 0.6.4 on. The UI bundle and the Airflow line of the runtime images are pinned independently (ADR
0121), so compare a DAG environment with the row of the release you run. Each
release's notes open with the same lines.

{{< release-ships >}}

The table renders
[`website/data/releases.yaml`](https://github.com/dexadata/dexaflow/blob/main/website/data/releases.yaml).
Its rows are not written by hand: the prepare commit of each GA writes the
release's row from the pins of that commit (`scripts/release-notes.sh
--add-ships-row`), and the notes of a GA without its row fail.

## Keeping this page true

The tables above render
[`website/data/compatibility.yaml`](https://github.com/dexadata/dexaflow/blob/main/website/data/compatibility.yaml),
the one place these versions are written
([#2580](https://github.com/dexadata/dexaflow/issues/2580)); other pages link
here instead of repeating them. A row changes in the same pull request that
changes what it describes: a new Python line, a datastore image bump in CI, a
Helm or kind pin. Before each
minor release the release owner reads it against the CI jobs it links and
against the upstream end-of-life dates, adds the new line's table, and checks
that every other page stating a requirement says the same
([RELEASING.md](https://github.com/dexadata/dexaflow/blob/main/RELEASING.md)).
The "Tested in CI" rows of the current line are checked on every pull request
by `scripts/check-compat-versions.py`: the PostgreSQL and Redis images, the
kind node images, the Helm pin and `PYTHON_VERSION` in the workflows must be
the ones the table lists, and a mismatch fails naming both
([#2579](https://github.com/dexadata/dexaflow/issues/2579)).
