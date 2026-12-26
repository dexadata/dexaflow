---
title: "ADR 0127: a stream publishes through one idempotent commit, so a retry or a late pod never duplicates or loses rows"
linkTitle: "0127 · Stream commit and retry"
weight: 1270
description: "ADR 0127: the commit protocol of a stream task. Data tasks write attempt scoped staging files, one commit task publishes a manifest under a deterministic commit id that the sink checks before applying, a superseded attempt is fenced, and the stream cursor moves in the same step as the commit."
---

**Status:** Proposed
**Date:** 2026-12-26
**Relates:** ADR 0031 (the database is the truth), ADR 0051 (attempt epoch fence), ADR 0058 (at least once replay on warm workers), ADR 0123 (SIGTERM and grace), ADR 0124 (task state store), ADR 0126, ADR 0128, ADR 0129

## Context

A stream (ADR 0126) reads a source in one or more data tasks and loads a
sink. Dexaflow retries tasks, replays an assignment at least once (ADR
0058), and can lose a node without a signal. A pod whose attempt was
superseded may keep running until its next heartbeat. Any of these, met
by a naive writer, duplicates rows or publishes half a load.

Two systems are involved in every load: the sink and Dexaflow's own
database, which holds the stream cursor. No transaction spans both. The
protocol has to be correct with a crash between any two steps.

## Decision

1. **Three roles.** A stream compiles to a plan task, one or more data
   tasks, and one commit task. Only the commit task changes what a reader
   of the sink can see.
2. **Generation.** Each run of a stream has a generation: the pair (DAG
   run id, clear count of the stream). Clearing the stream starts a new
   generation; a retry does not.
3. **Staging is attempt scoped.** A data task writes only under
   `<staging>/<stream>/<generation>/<task>/<attempt>/`. Its last act is a
   small done marker listing its files, row counts and checksums. A file
   without a marker is never read.
4. **Manifest.** The commit task lists, for each data task, the files of
   exactly one attempt that has a done marker: the attempt the control
   plane recorded as successful. Files of other attempts are orphans.
5. **Commit id.** The commit id is a deterministic hash of (tenant, DAG,
   stream, generation). The commit task records it in the sink in the same
   atomic step that publishes the data, and before applying it asks the
   sink whether that id is already recorded. If it is, the commit task
   succeeds without applying again.
6. **Sink classes.** A sink connector declares one class per load mode:
   - *transactional*: data and commit id are written in one transaction
     (a database, a table format snapshot property).
   - *idempotent*: the publish step is naturally idempotent under the
     commit id (a load job with a caller chosen job id, a manifest object
     written with a create only precondition).
   - *at least once*: neither. The connector must say so, the compiler
     warns, and merge modes are refused on it.
7. **Fencing.** A data task of a superseded attempt may still write to its
   own attempt directory, which is harmless. The commit task re-reads its
   attempt epoch (ADR 0051) from the control plane immediately before the
   publish step and stops if it is not current. Where the sink supports a
   precondition, the publish also carries the commit id as that
   precondition, so two commit attempts cannot both apply.
8. **Cursor.** The new cursor value is part of the manifest. The sink
   stores it with the commit id. Dexaflow's copy is written after the
   publish and is a cache: when the two differ, the commit task of the
   next run reads the sink's value and repairs the cache before planning.
   A sink that cannot store it is *at least once* for incremental modes.
9. **Orphans.** Staging of a generation is deleted by the commit task
   after a successful publish, and by a retention job after a fixed age
   otherwise. Nothing in staging is ever part of a result.
10. **Stop.** On SIGTERM (ADR 0123) a data task finishes or abandons the
    file it is writing, writes no marker, and exits. An abandoned multipart
    upload is aborted on a best effort basis and expires by bucket
    lifecycle.
11. **Proof.** A kill injection suite runs each sink class with a process
    kill before and after every numbered step above, and with a second
    commit attempt racing the first. It asserts the exact row multiset of
    the source snapshot in the sink. No sink ships without passing it.

## Consequences

- Exactly once visibility is a property of the sink class, stated in the
  documentation per sink and per load mode, not a blanket promise.
- Staging needs object storage or the per run staging volume; a stream
  cannot run without one of them.
- A load holds up to twice its data size while staging and sink both
  exist.
- The first sink, Parquet files on object storage, is *idempotent*: the
  publish is one manifest object written with a create only precondition,
  and readers list files from the manifest.

## Alternatives rejected

- **Write straight into the sink from each data task.** Fast and simple,
  and every retry is a duplicate.
- **Rename a temporary directory.** Rename is not atomic on object
  storage.
- **Keep the cursor only in Dexaflow's database.** A crash between the
  sink commit and the cursor write then repeats or skips a window, and
  nothing detects it.
