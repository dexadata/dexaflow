---
title: "ADR 0114: A warm worker keeps its bootstrap token in a container the task does not run in"
linkTitle: "0114 · Warm worker token container"
weight: 1140
description: "ADR 0114: a warm worker pod runs the agent and the task in two containers of the same image; only the agent container carries the bootstrap token, and a small launcher in the task container starts each attempt for the agent over a socket on a shared volume, so task code cannot read the token by construction."
---

**Status:** Proposed
**Date:** 2026-12-12
**Relates:** ADR 0055 (secret scoping and token liveness), ADR 0058 (warm worker pools), ADR 0095 (source mode on warm workers), #1546 (one live registration, token hardening), #1548

## Context

A warm worker pod runs one container, as user 65532. The agent starts, reads
its bootstrap credential, registers, waits for an assignment, and starts the
task as a child process in the same container (`internal/agent/exec.go`).
Under the exchange transport the credential is a projected ServiceAccount
token mounted at `/var/run/leoflow` (`mountAgentToken`,
`internal/executor/kubernetes.go`). Under the default transport it is a
worker-scoped JWT in `LEOFLOW_AGENT_TOKEN` (`internal/serverapp/warm.go`), and
under the Secret fallback the same variable comes from a Secret through
`SecretKeyRef`.

The task runs the same user in the same container, so nothing in the kernel
separates it from that token:

- Under the restricted Pod Security profile (all capabilities dropped,
  non-root, no privilege escalation) the agent cannot start the task as another
  user, and file modes cannot hide a file from a process of the same user.
- Reading the token once into memory does not unmount the file, and Landlock is
  not available under gVisor, which GKE Sandbox uses.

What is in place today (#1546):

- The token path is removed from the task's environment, and the agent's
  `/proc` entry is not readable by the task.
- The token only authorizes `Register` and `AwaitAssignment`, so it can only
  act as this same worker.
- A second registration for a worker whose stream is still live is refused.

The binding differs by transport. Under the exchange transport the token is
bound to the pod. Under the env-var transport it is a bearer JWT valid for the
worker's lifetime plus an hour, usable from anywhere until it expires. A
re-registration is also accepted once the live stream has missed heartbeats
past the grace period, not only once it ends. So a task that reads the token
can register as its worker, from inside the pod or, under the env-var
transport, from outside it, and receive the next assignments that worker would
get: attempts from the same warm pool, in the same tenant. A real-cluster
check on GKE (gVisor, read-only root) found the token not readable from task
code, which the same-user setup does not explain, so the protection there is
an accident of the sandbox, not a property of the design.

The runtime never needs the credential. It talks to the agent through files
the agent prepares and reads back (inputs, return values, XCom pushes), and the
agent makes every call to the control plane.

## Decision

### 1. Two containers, one image

A warm worker pod runs two containers built from the DAG version's image:

- **`agent`** runs the agent. It alone carries the bootstrap token (the
  projected volume, or `LEOFLOW_AGENT_TOKEN` from the JWT or from the Secret)
  and the control plane environment. It is container index 0, which the pod
  builder's helpers (`mountAgentToken` and the env helpers) already target;
  they are changed to look the container up by name. It has a small fixed request (for example 10m CPU
  and 64Mi memory) that the operator can set.
- **`task`** runs `dexaflow-agent launch`, a launcher with no credential and no
  control plane address. It carries the worker's size (the requests and limits
  a warm worker gets today) and the task's security context, and it is where
  each attempt's process runs.

Both share an `emptyDir` for the attempt's working directory and a Unix socket.
`shareProcessNamespace` stays false, so neither container sees the other's
processes.

### 2. The agent hands each attempt to the launcher

For an assignment, the agent prepares the attempt directory as it does today
(inputs, the entrypoint, the per-attempt environment without the bootstrap
token; it still carries the attempt's resolved connections and variables, as
today)
and sends the launcher one request over the socket: the command, the
environment and the directory. The launcher starts it in its own process group,
streams its output back over the socket and reports the exit status. Timeouts,
cancellation and the process sweep between attempts (#1678) are the agent's
decisions, carried out by the launcher on the agent's request.

The agent listens on the socket. The launcher connects once at start and
accepts no inbound connection, so task code cannot open a session with it. A
process that connects to the agent's socket while a launcher session exists is
refused. Processes started on the agent's request are swept like the attempt.

The hardening that today assumes the agent is the attempt's parent and shares
its filesystem moves to the launcher: the child subreaper, the non-dumpable
flag, the descendant sweep (`procsweep_linux.go`), the `/tmp` and `/dev/shm`
sweep, the per-attempt HOME and the writable `/tmp`. The launcher fails closed:
if it cannot apply one of them it reports the attempt as failed instead of
running it.

### 3. The agent never follows a link the task planted

Task code writes files the agent reads back: the return value
(`internal/agent/command.go`), the branch decision, callback errors, XCom
pushes. Today these are read with `os.ReadFile`, which follows symlinks. Once
the token lives only in the `agent` container, a link from the shared
directory to the token path would make the agent read the token inside its own
mount namespace and publish it as an XCom. The agent opens every file under the
shared directory through `os.OpenRoot` with no link following and treats
anything other than a regular file as an error. A test plants a symlink to the
token path for each file the agent reads back.

### 4. Lifecycle

The pod keeps `restartPolicy: Never`. With two ordinary containers the pod
would stay Running if only one exited, so each process exits when the socket
closes: the launcher when the agent goes away, and the agent (which then fails
the attempt in flight) when the launcher goes away.

### 5. Dedicated task pods do not change

A dedicated task pod's credential is the attempt's own token, bound to that
attempt, so the same-container setup costs nothing there. This ADR covers warm
workers only.

## Alternatives considered

- **A user-namespaced pod (`hostUsers: false`).** The task could run as
  another user inside the pod's user namespace. The restricted Pod Security
  profile still drops `CAP_SETUID`, so the agent could not switch the task to
  another user even inside the namespace, which rules it out on its own. It
  also needs a recent Kubernetes (GA in 1.36), a runtime and filesystems with
  idmapped mounts, and support in the sandbox, so the guarantee would depend on
  the cluster.
- **A native sidecar (`initContainers` with `restartPolicy: Always`) for the
  agent.** Same separation, but it needs Kubernetes 1.29 or later and changes
  start and stop ordering for no gain here: the agent is the pod's main
  process, and the launcher should stop with it.
- **Read the token, then make it unreadable.** A projected or Secret volume is
  read only, and an environment variable stays in `/proc/self/environ` of the
  agent and of every process that inherited it. Not possible in one container.
- **Accept and document.** The exposure is narrow (attempts from the same warm
  pool and tenant, and only once the agent's stream has ended or gone silent),
  but under the env-var transport the token also works off the pod. This is
  the fallback if the two-container cost below is judged too high; the docs
  would then state the threat model plainly instead of implying the token is
  out of reach.

## Consequences

- Task code cannot read the bootstrap token by construction, and a test on the
  built pod spec asserts that only the `agent` container carries it. Before the
  ADR is accepted, a Unix socket on a shared `emptyDir` is checked under GKE
  Sandbox (gVisor); if it does not work there, the channel becomes a loopback
  TCP port shared by the pod's containers, with the same one-session rule.
- A warm pod gains a second container: a little more memory per pod, two
  container log streams (the task's log keeps coming from the agent, as now),
  and the `agent` container's request counts in a ResourceQuota.
- New code: the launcher subcommand and its protocol (with tests that a task
  cannot use the socket to read anything the agent holds), `BuildWarmPod`
  building two containers, the agent starting attempts through the launcher
  under warm mode, a Helm value for the agent container's request, and the
  warm pools and security pages.
- Rollout: the two-container pod is a new warm pod template, so pools roll to
  it like any template change (ADR 0089). It can ship behind
  `execution.warm_isolated_agent` first and become the default after a release.
- The separation holds for every transport: under the default one the token is
  an environment variable of the `agent` container only, which the `task`
  container never inherits.
- Open question for review: the size of the `agent` container's default
  request, which every warm pod pays and a tight ResourceQuota feels.
