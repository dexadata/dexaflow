---
title: "ADR 0135: connectors ship in three tiers behind one contract, earn a support level by evidence, and run against paid systems only under cost guardrails"
linkTitle: "0135 · Connector tiers, levels and cost"
weight: 1350
description: "ADR 0135: the three ways a Dexa Engine connector runs (native, out of process reader, ADBC driver host), the rules a third party driver must meet to enter the image, the experimental, beta and stable support levels and what each needs, the capability declaration every connector ships, how paid systems are tested, and the cost guardrails every warehouse stream carries."
---

**Status:** Accepted (2026-12-31), on the reviewer's recommendation under the maintainer's delegation of 2026-12-31
**Date:** 2026-12-30
**Relates:** ADR 0045 (declared secret delivery), ADR 0123 (a stopped task gets SIGTERM and a grace), ADR 0126 (native engine runtime), ADR 0127 (stream commit and retry), ADR 0128 (read consistency and types, with its amendment on unknown types), ADR 0129 (connector contract and conformance, which this ADR extends)

## Context

ADR 0129 fixed the contract every source and sink implements and named two
ways to ship one: compiled in, or as a child process speaking Arrow IPC. The
connector plan after 1.1 (tracking issue #3193) adds about twenty systems
over four minors: SQL Server, Oracle, MongoDB, Iceberg REST catalogs,
Snowflake, Databricks, Redshift, ClickHouse, Trino and others. Three facts
from that plan shape this decision.

- **Not every system has a good Rust client.** Postgres, MySQL, SQL Server
  (TDS), MongoDB and the REST APIs of the warehouses do. For a long tail of
  read mostly systems the best maintained client is an ADBC driver, and the
  drivers of the ADBC Driver Foundry are written in Go, C#, C and C++, each
  with its own runtime. Loading one into the engine process would bring
  another runtime's threads, signal handlers and crashes into a process built
  with `panic = abort` and `unsafe_code = forbid`.
- **Some clients may not be redistributed.** Oracle Instant Client and the
  IBM Db2 clidriver are licensed under vendor terms. An image that carries
  them carries those terms to every user.
- **Some systems cost money per test.** A warehouse bills compute by the
  second or the credit. A test suite that runs on every push against
  Snowflake, Databricks and Redshift would cost more than the project can
  spend, and a stream that merges every minute can cost a user more than
  the data is worth.

The project also needs a way to tell users how far to trust a connector. A
connector written last week and one that has passed the kill suite and a
year of production loads look the same in a `dexaflow.yaml` today.

## Decision

1. **Three tiers, one contract.** Every connector implements the source or
   sink contract of ADR 0129 and passes the same conformance kit (#2965).
   The tier is an implementation detail: no stream setting selects it, and
   moving a connector from one tier to another is not a breaking change.
   - *Native*: Rust in the engine process. Used for the hot path, or where
     the wire protocol is documented and a maintained Rust client exists.
     Bulk reads and writes decode and encode Arrow directly (ADR 0129
     item 4).
   - *Out of process reader*: a child process of the engine in the same
     pod, any language, the external path of ADR 0129 item 3. Used when the
     only reliable client is in another language.
   - *ADBC driver host*: a small host process that loads one ADBC driver
     and hands Arrow batches to the engine over the same local channel.
     Used for the long tail, read mostly. A system enters this tier only if
     a measurement shows its reads at most 1.25 times the CPU per GB of the
     reference tool on the same data. The ADBC spike (#3165) measured the
     host process against loading the driver in process: the hop costs at
     most 0.5 CPU seconds per GB and about 10 ms to start, in process gains
     nothing, and the memory budget (#3152) cannot see a Go or C++ heap. ADBC
     drivers run out of process.
   A child process of either kind receives only the connections of its
   stream (ADR 0045, ADR 0129 item 6), declares its memory in its manifest,
   and stops when the engine stops (ADR 0123): the engine starts it in its
   own process group and stops the group on SIGTERM and when it exits.
   Before it exits, on SIGTERM or at end of file on its channel, a child
   cancels the remote work it started (for an ADBC host,
   `AdbcStatementCancel` on every open statement): a server does not always
   stop a query when the connection closes, and the spike left Trino queries
   running for minutes when the host only exited. An
   engine killed outright (SIGKILL, out of memory) runs no cleanup, so the
   child also reads its channel to the engine and exits at end of file, and
   the end of the pod reaps anything left. A child left alive cannot
   publish: only the engine commits (ADR 0127).
2. **Third party drivers.** A driver that is not our own code enters the
   image only when all of these hold:
   - it comes from upstream Apache Arrow ADBC or the ADBC Driver Foundry,
     or is a Rust crate that passes `cargo deny`;
   - its license, and the license of everything it loads at run time, is on
     the allow list of `engine/deny.toml`, checked for every version bump. A
     dual licensed crate is taken under the license on the list (Oracle's
     `oracledb`, `UPL-1.0 OR Apache-2.0`, under Apache-2.0); a permissive
     license not yet on the list is added by its own change, with the reason
     next to it. MPL-2.0 (which the Foundry MySQL and Trino drivers link
     statically) is not accepted in the default published image, and
     `engine/deny.toml` gets no exception for it. A later driver with
     MPL-2.0 code enters only by a later ADR, and only if it is an
     unmodified third party binary run outside the engine process, never
     compiled or linked into engine code; the image ships the MPL-2.0 text,
     the original notices and a label naming each MPL component, its version
     and homepage; and a copy of the exact corresponding source is published
     with each image release, not only a link to upstream. An image level
     license scan is the check for driver binaries, which `cargo deny`
     cannot see inside;
   - it is baked into the image, pinned by SHA-256 in a committed lock file,
     and never downloaded at task start;
   - it has no run time dependency on a client licensed under vendor terms.
     Oracle Instant Client and the IBM Db2 clidriver never ship in our
     image. A user who needs one builds their own image on top of ours, and
     the documentation says how.
   A driver with one maintainer may enter, with three counterweights: it is
   pinned by hash like any other, every update is reviewed as a diff before
   the pin moves, and its connector stays at beta or below while it has one
   maintainer. Its setup page names the risk.
3. **Support levels.** Every connector has one of three levels, shown on its
   documentation page and in its capability declaration (item 4). The
   compiler prints a warning for a stream that uses an experimental
   connector. A connector's level is never above the engine's own: while
   the engine is experimental and off by default, "on by default" below
   means on once the engine is enabled. A beta or stable connector depends
   on no pre-release version of a library or driver.
   - *Experimental*: off by default, like the engine itself today. Settings and behavior may change in any release. Needs: the
     contract implemented, the type table written, unit tests.
   - *Beta*: on by default. Settings change only in a minor, with a
     changelog entry. Needs: the conformance kit green against a real
     instance, the kill suite of ADR 0127 with no lost or duplicated row,
     one live run recorded (item 5) for a paid or managed system, OTel
     metrics with `db.system.name`, and a setup page per system.
   - *Stable*: settings follow the project's compatibility rules. Needs:
     one full minor at beta with no defect that lost, duplicated or changed
     data; CPU per GB at most 1.25 times the reference tool at equal output
     (DuckDB for batch reads, the system's own bulk tool for loads); peak
     memory under the pod budget on the reference scenario; a live run at
     every minor rc tag.
   A level goes down when its evidence stops holding: a data loss defect
   moves a stable connector to beta until its fix and its regression test
   ship.
4. **Capability declaration.** Every connector ships a declaration, checked
   by the conformance kit against what the connector does:
   - tier, support level, and the `db.system.name` it reports;
   - for a source: the read views it supports (ADR 0128 item 1), whether it
     can produce a bad value and its `on_bad_value` default (ADR 0128
     amendment), and the source types it reads as text;
   - for a sink: its load modes and incremental strategies (`append`,
     `merge` with `unique_key`, `delete+insert`, `insert_overwrite`), its
     delivery class per mode (ADR 0129 item 2), what it accepts on schema
     change, and its type and identifier rules (#3196).
   The compiler and the plan refuse a stream the declaration does not
   allow, naming the setting, instead of failing at commit.
5. **Live tests on paid systems.**
   - CI never calls a paid system. Warehouse tests run against recorded
     sessions replayed in CI (#3159).
   - A live run against a paid or managed system runs on demand and on
     every minor rc tag, never on a push or a pull request, and records a
     new session for the replay.
   - It uses the smallest serverless unit the system sells, with auto
     suspend at the shortest interval allowed; it creates its objects under
     a prefix of its own, and a teardown script removes them and runs even
     when the test fails.
   - Each paid account has a budget alert at its approved monthly amount. A
     front that passes it stops until the maintainer approves more.
   - A paid account is opened only after a cost estimate and the
     maintainer's written approval.
   - Credentials for live runs live in the CI secret store only, scoped to
     the test project or database, never a production account. A recorded
     session is scanned for credentials and tokens before it is committed,
     and the scan refusing it fails the recording.
6. **Cost guardrails in every warehouse stream.** A sink that runs on
   billed compute:
   - tags every statement it sends with the stream and the attempt (a query
     tag, a label or a comment, whatever the system offers), so the bill can
     be read per stream;
   - reports the bytes it moved and, where the system returns them, the
     credits, slot time or DBUs it used, as OTel metrics with
     `db.system.name`;
   - enforces a minimum interval between merges per stream, with a default
     the setup page states; a stream that asks for less is refused at plan.
     The time of the last publish is read from the sink head, which the
     commit writes in the same atomic step as the data (ADR 0127), so it
     survives retries and needs no other store;
   - accepts a cost limit per run: when the cost the target reports passes
     it, the data task stops its remote work and fails with the
     deterministic failure code (#3144), so a retry does not spend it again;
   - cancels the remote work it started when the task is stopped (#3160),
     so a killed pod does not leave a query running and billing.
7. **Rules every connector follows.** These are decided elsewhere; this
   list is the place a connector author reads them together:
   - the memory budget comes from the pod limit, and no value exceeds
     `max_value_bytes` (#3152);
   - each split is read on its own task, with backpressure (#3151);
   - `on_schema_change` is applied at plan from the previous columns, and
     the sink says what it takes (#3150);
   - a type with no mapping is read as the source's text with its type in
     the field metadata, unless `unknown_types: fail`; session settings that
     change the text form are fixed by the source (ADR 0128 amendment);
   - an error that a retry repeats exits with the deterministic failure code
     (#3144);
   - TLS is verified by default, and a private CA is given as PEM text in
     the connection (#3155);
   - a sink proves at plan time that its atomic publish works on the target
     (#3156) and reclaims its own staging garbage (#3145);
   - a log reader resumes only from the position the sink stored.

## Not decided here

- Whether a stream whose run passed its cost limit is held from its next
  runs until the limit is raised or the stream is cleared. That needs state
  in the control plane and is a product decision, tracked in its own issue.

## Consequences

- A new system is added by choosing a tier, writing a declaration and
  passing the kit; the engine, the agent and the control plane do not
  change (ADR 0129).
- The ADBC tier adds a process per data task for those connectors, and an
  IPC hop. The 1.25 times CPU gate keeps that cost visible, and #3165 may
  remove the hop.
- Users of Oracle with a thick client or of Db2 build their own image. That
  is more work for them and keeps vendor terms out of ours.
- A connector's level is earned by evidence, so the documentation can say
  exactly why a connector is beta, and what would make it stable.
- Warehouse tests in CI prove the requests we send, not the warehouse's
  answer to a new release. The rc live runs cover that, at a known cost.
- Cost guardrails add settings to warehouse streams. Their defaults are
  conservative and documented per system.

## Alternatives considered

- **Load ADBC drivers in the engine process.** Fewer processes and no IPC
  hop, at the cost of another runtime's crashes and signals in ours. Left to
  the measurement of #3165.
- **One generic tier through JDBC or ODBC.** Already rejected by ADR 0129: a
  managed runtime or a driver manager in every pod.
- **Ship vendor clients in a separate image we publish.** It still makes the
  project the distributor under vendor terms.
- **Live warehouse tests on every pull request.** The strongest signal and a
  bill that grows with every push.
- **No support levels, only "available".** Simpler docs, and users cannot
  tell a week old connector from a proven one.
