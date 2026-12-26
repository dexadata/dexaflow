---
title: "ADR 0129: one connector contract in Arrow batches with a conformance kit, so sources and sinks are added without changing the engine"
linkTitle: "0129 · Connector contract and conformance"
weight: 1290
description: "ADR 0129: the contract every Dexa Engine source and sink implements (discover, plan, read as Arrow batches, stage, prepare, commit), the two ways to ship one (compiled in or as a child process), how connections map to connectors, and the conformance kit that gates each connector on correctness and cost."
---

**Status:** Accepted (2026-12-26)
**Date:** 2026-12-26
**Relates:** ADR 0021 (connections reach the pod), ADR 0038 (connector names expand to provider packages), ADR 0045 (declared secret delivery), ADR 0048 (no user code in the control plane), ADR 0126, ADR 0127, ADR 0128

## Context

The value of an extract and load tool is its list of sources and sinks,
and that list is where such tools spend most of their effort. The engine
(ADR 0126) needs a standard that keeps three promises as the list grows:
bounded memory, the commit protocol of ADR 0127, and the read consistency
of ADR 0128.

A measurement on a prototype, on one machine and one table shape, showed
where the cost lives. Replacing a client library's
generic row API with a decoder that writes the wire format straight into
Arrow builders halved the CPU of reading Postgres. The standard therefore
fixes what crosses the boundary, Arrow record batches, and leaves how a
connector produces them to the connector.

The word *connector* already has a meaning in `dexaflow.yaml`: the
`connectors:` key expands short names to Airflow provider packages (ADR
0038). That key keeps its meaning. Engine sources and sinks are named by
the connection they use.

## Decision

1. **Source contract.** A source implements:
   - `discover`: list tables or objects and their schemas.
   - `plan`: given a stream and the sink's stored cursor, fix the view
     and the schema (ADR 0128), choose the upper bound, and return splits.
   - `read`: given one split and the plan's view and schema, yield Arrow
     record batches under backpressure, never holding more than its
     declared memory. It fails if the source schema differs from the
     plan's.
   The cursor a stream commits is the plan's bound, never a value a read
   happened to reach.
2. **Sink contract.** A sink implements:
   - `open`: prepare staging for one data task attempt.
   - `write`: accept Arrow record batches under backpressure.
   - `prepare`: finish staged files and write the done marker.
   - `read_cursor`: return the cursor stored in the sink for the stream.
   - `commit(manifest, commit id, expected cursor)`: publish in one atomic
     step that applies only if the commit id is new and the stored cursor
     equals the expected one (ADR 0127).
   - `status(commit id)`: answer applied, failed or absent.
   - `abort`: discard the staging of one attempt.
   - its class per load mode (transactional, idempotent, at least once).
3. **Two ways to ship.**
   - *Native*: compiled into the engine. Used for the high volume sources
     and sinks, where a direct to Arrow decoder is worth writing.
   - *External*: a child process of the engine in the same pod, speaking
     control messages in protobuf and data as Arrow IPC over a local
     channel. Any language. Its manifest declares its memory, which the
     engine subtracts from the task budget.
   A new source may start with a generic client library and be tuned
   later; the contract does not change.
4. **Generic client libraries are for the control path.** Connecting,
   authenticating, discovery and planning may use any client library. Bulk
   reads and writes of a native connector decode and encode Arrow
   directly.
5. **Connections.** A stream names a managed connection. The agent, which
   already holds the task's connections, hands the engine typed fields
   (host, port, database, user, secret, extras) for exactly the
   connections the stream declares. The connection type selects the
   connector. No connector reads a credential the task was not given (ADR
   0045).
6. **Security of external connectors.** An external connector runs with
   the pod's identity and network policy and nothing more. It receives
   only the connections of its stream. It is installed from the image,
   never downloaded at run time. Its provenance requirements are decided
   before the first external connector ships.
7. **Conformance kit.** A connector is accepted when it passes a kit that
   runs against a real instance of the system:
   - correctness: the type table of ADR 0128 round trips; nulls, empty
     input, a wide row, a very large value;
   - protocol: the kill injection suite of ADR 0127 for sinks; snapshot
     expiry and schema change for sources;
   - bounds: peak memory under the declared budget with a hard limit;
   - cost: CPU seconds per GB and, where measurable, source side cost,
     recorded next to a reference tool on the same data.
   The kit's numbers are published with the connector's documentation.
8. **First connectors.** Source: Postgres. Sink: Parquet files on object
   storage. Each later connector is its own change and passes the kit.

## Consequences

- Adding a connector does not change the engine, the agent or the control
  plane.
- Native connectors cost more to write than wrapping a library; that cost
  is accepted for a short list and avoided elsewhere by the external path.
- The kit needs real services in CI or in a scheduled job. It runs on
  engine changes only and outside required checks while experimental.
- Compatibility with another tool's connector protocol is not a goal: a
  row oriented JSON protocol gives up the memory and CPU properties the
  engine exists for.

## Alternatives considered

- **Adopt an existing connector protocol.** A large catalog on day one,
  at the cost of a container and a JSON stream per connector.
- **Only native connectors.** The best numbers, and a list that grows at
  the speed of one maintainer.
- **JDBC or ODBC as the generic path.** A managed runtime or a driver
  manager in every pod; kept as a possible external connector, not as the
  contract.
