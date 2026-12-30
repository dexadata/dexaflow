---
title: Task log limits
weight: 85
description: The size cap per attempt and the rate limit per stream that bound what a task's log stores, the marker lines they leave, and how to change them.
---

Every task's log goes through the control plane to the log store (the disk
of the API pods, or the bucket of [`logs.backend`](/reference/configuration/)).
Two limits keep one task that prints in a loop from filling that store, or
the gRPC stream, for every other tenant (#3076). Both apply to each log
stream on its own, so a noisy task never slows the logs of another one.

| Setting | Default | What it bounds |
|---|---|---|
| `logs.max_bytes_per_attempt` (`DEXAFLOW_LOGS_MAX_BYTES_PER_ATTEMPT`) | 512 MiB | The bytes one attempt stores, counted as the stored JSON lines. |
| `logs.max_bytes_per_second` (`DEXAFLOW_LOGS_MAX_BYTES_PER_SECOND`) | 8 MiB per second | The rate one stream stores at, as a token bucket that holds two seconds of it. |

`0` turns a limit off, which was the only behavior before 0.7.0. A negative
value fails boot. On the Helm chart, set them through `extraEnv`.

## What a cut looks like

- **Over the cap**, the line that would cross it is replaced by a marker,
  `[dexaflow] this attempt's log was truncated after N bytes
  (logs.max_bytes_per_attempt is M); the rest of its output is not stored`,
  and nothing after it is stored or shown in the live tail. The task keeps
  running: only its log stops.
- **Over the rate**, lines are dropped, never queued, so the task never waits
  on its own log. When the bucket refills, the next line stored is preceded by
  `[dexaflow] N lines (B bytes) of this task's output were dropped: it wrote
  faster than logs.max_bytes_per_second`.

Both markers are stored at the `warning` level on `stderr`, so the log viewer
shows them in color.

## Watching the limits

`dexaflow_log_limited_total{reason}` counts the cuts (`size`, once per
attempt; `rate`, once per run of dropped lines) and
`dexaflow_log_limited_bytes_total{reason}` the bytes they dropped. A steady
`rate` count usually means a task logs in a hot loop; raise the limit only
when the output is needed, since every byte also costs storage.

## Limits of the limits

- A stream the agent re-opens after the control plane restarted counts from
  zero again, so an attempt that spans a restart may store up to the cap once
  per stream.
- The limits bound what the control plane stores. What a task writes to its
  own files, or what the pod's container runtime keeps, is outside them.
