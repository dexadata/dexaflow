---
title: "ADR 0114: A warm worker keeps its bootstrap token in a container the task does not run in"
linkTitle: "0114 · Warm worker token container"
weight: 1140
description: "ADR 0114: a warm worker pod runs the agent and the task in two containers of the same image; only the agent container carries the bootstrap token, and a small launcher in the task container starts each attempt for the agent over a socket on a shared volume. Under the exchange transport, which the mode requires, task code cannot read the token by construction."
---

**Status:** Proposed
**Date:** 2026-12-12
**Relates:** ADR 0055 (secret scoping and token liveness), ADR 0058 (warm worker pools), ADR 0066 (resource unit), ADR 0089 (warm pools keyed by environment), ADR 0095 (source mode on warm workers), #1546 (one live registration, token hardening), #1548

The `LEOFLOW_*` environment variables and the `/var/run/leoflow` paths below
are the names in the current code, kept despite the Dexaflow name.

## Context

A warm worker pod runs one container (`warm-worker`), as user 65532. The agent
starts, reads its bootstrap credential, registers, waits for an assignment,
and starts the task as a child process in the same container
(`internal/agent/exec.go`). Under the exchange transport the credential is a
projected ServiceAccount token mounted at `/var/run/leoflow`
(`mountAgentToken`, `internal/executor/kubernetes.go`). Under the default
env-var transport it is a worker-scoped JWT written as a literal value of
`LEOFLOW_AGENT_TOKEN` in the pod spec (`warmPodEnv` calls `agentToken.env()`,
`internal/executor/warmpod.go` and `internal/executor/kubernetes.go`), and
under the exchange transport's Secret fallback the same variable comes from a
Secret through `SecretKeyRef`.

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
get: attempts from the same warm pool, in the same tenant.

The token is also reachable outside the container. Under the env-var transport
the JWT is a literal in the Pod object, so any identity that can `get` pods in
the namespace reads it from the API server. The warm pod mounts no Kubernetes
API token, but a task that holds credentials with that permission (for example
a connection to the same cluster) reads it without touching the container at
all. Under the Secret fallback it sits in a Secret,
readable by any identity with `get` on that Secret. Only the projected token
of the exchange transport exists nowhere but in the kubelet-written volume.

A real-cluster check on GKE (gVisor, read-only root) found the token not
readable from task code, which the same-user setup does not explain, so the
protection there is an accident of the sandbox, not a property of the design.
The likely cause is the projected token file's mode and owner, which the
kubelet derives from the containers' `runAsUser` and the pod's `fsGroup`, and
which gVisor may present differently from runc. The GKE Sandbox
test in the consequences settles it.

The runtime never needs the credential. It talks to the agent through files
the agent prepares and reads back (inputs, return values, XCom pushes), and the
agent makes every call to the control plane.

## Decision

### 1. Two containers, one image

A warm worker pod runs two containers built from the DAG version's image:

- **`agent`** runs the agent. It alone carries the bootstrap token (the
  projected volume, see section 6), the TLS CA and the control plane
  environment. It is container index 0, which the pod builder's helpers
  (`mountAgentToken` and the env helpers) target today; they are changed to
  look the container up by name. It runs as its own non-root UID, distinct
  from the task's, with `readOnlyRootFilesystem: true` whatever the warm
  isolation mode, all capabilities dropped and no privilege escalation. The
  projected token must stay readable to that UID once the two containers run
  different users under the pod's `fsGroup`, which changes the owner and mode
  the kubelet gives the file; a test on a real cluster checks it, under runc
  and under gVisor.
- **`task`** runs `dexaflow-agent launch`, a launcher with no credential and no
  control plane address. It carries the worker's size (the requests and limits
  a warm worker gets today) and the task's security context, and it is where
  each attempt's process runs. Staging volumes and the task's secret mounts
  are on this container only.

The pod carries `kubectl.kubernetes.io/default-container: task`, so `kubectl
logs` and `kubectl exec` without `-c` reach the task as they do today.

The `agent` container has an equal request and limit, 25m CPU and 96Mi memory
by default, set by a Helm value. 64Mi, the figure first proposed, is tight
for a Go gRPC client holding an attempt's inputs and the return value it
reads back (up to the cap in section 3), and the agent is OOM killed at its
limit. Its share is added to the ADR 0066 unit arithmetic and to the prewarm
capacity math: a warm pod's footprint is the task's size plus the agent's, and
the reconciler counts both against quotas and the pool's capacity. GKE
Autopilot rounds every container up to its per-container minimum and adjusts
the ratio of CPU to memory, so there the agent costs that minimum rather than
the configured request; the warm pools page states it.

Both containers share an `emptyDir` for the attempt's working directory. The
socket lives on a second, small `emptyDir` with `medium: Memory` and a size
limit, mounted in both containers and holding nothing else, so the working
directory the task writes never contains the socket path.
`shareProcessNamespace` stays false, so neither container sees the other's
processes. The containers still share the pod's network namespace, IPC
namespace and `/dev/shm`; the agent never uses System V IPC, POSIX shared
memory or `/dev/shm`, and the sweep of `/dev/shm` between attempts stays.

### 2. The agent hands each attempt to the launcher

For an assignment, the agent prepares the attempt directory as it does today
(inputs, the entrypoint, the per-attempt environment without the bootstrap
token; it still carries the attempt's resolved connections and variables, as
today) and sends the launcher one request over the socket: the command, the
environment and the directory. The launcher starts it in its own process group,
streams its output back over the socket and reports the exit status. Timeouts,
cancellation and the process sweep between attempts (#1678) are the agent's
decisions, carried out by the launcher on the agent's request.

The agent listens on a filesystem Unix socket, accepts exactly one connection
and then closes the listener, so no later process can connect; the socket path
is unlinked at the same time. Abstract sockets are never used: the containers
share a network namespace, so an abstract name is reachable from the task
container regardless of any volume. If the GKE Sandbox test (consequences)
forces a TCP fallback, it binds 127.0.0.1 only, with the same one-connection
rule. Peer credentials (`SO_PEERCRED`) are logged but are not the check:
the launcher and the task code run as the same UID, so they cannot tell the
launcher from task code. What protects the session is ordering: the launcher
connects before any attempt exists, and once it has, there is nothing left to
connect to. The launcher itself accepts no inbound connection.

The socket file descriptor is close-on-exec in both processes, and the
launcher starts each attempt with only descriptors 0, 1 and 2 open; a test
asserts that an attempt's `/proc/self/fd` holds nothing else.

The launcher is the `task` container's PID 1. On SIGTERM it sends SIGTERM to
the attempt's process group, waits the agent's grace period, then sends
SIGKILL to the group and exits, so a pod deletion never leaves an attempt
running without its launcher.

The hardening that today assumes the agent is the attempt's parent and shares
its filesystem moves to the launcher: the child subreaper, the non-dumpable
flag, the descendant sweep (`procsweep_linux.go`), the `/tmp` and `/dev/shm`
sweep, the per-attempt HOME and the writable `/tmp`. The launcher fails closed:
if it cannot apply one of them it reports the attempt as failed instead of
running it.

### 3. The agent treats every file in the shared directory as hostile

Task code writes files the agent reads back: the return value, the links file
and the XCom pushes (all through `ReadReturnValue`,
`internal/agent/command.go:119`), the branch decision
(`internal/agent/branch.go`) and callback errors
(`internal/agent/callback_errors.go`). The agent also writes into that
directory: XCom inputs too large for the environment (`writeXComFile`,
`internal/agent/runner_env.go:355`). Once the token lives only in the `agent`
container, every one of these is a path the task controls, opened inside the
agent's mount namespace. A symlink is one way to abuse it, but resolving
through `os.OpenRoot` already refuses a link that escapes the root; the gaps
that remain are these:

- A FIFO in place of a file blocks the agent's open or read forever, which
  stalls the worker.
- `readBranch` checks the size with `os.Stat` and then reads with
  `os.ReadFile` (`internal/agent/branch.go:70-81`), so the file can be swapped
  between the two calls.
- `ReadReturnValue` reads without a bound, so a large file is read whole into
  an agent that has a small memory limit.
- `writeXComFile` runs `os.MkdirAll` and `os.WriteFile`, which follow a link
  the task planted at the directory or the file name and write the value
  wherever it points.

So every read opens the file through an `os.Root` on the shared directory
with `O_NOFOLLOW|O_NONBLOCK`, calls `fstat` on the open handle and requires a
regular file, then reads through a limited reader capped at the file's limit
(the branch decision's current cap, and a return value cap the agent's memory
limit covers); a size past the cap is an error, not a truncation. Every write
creates the file through the same root with `O_CREAT|O_EXCL|O_NOFOLLOW` and
creates its directory through the root, failing if a name already exists.
Tests plant, for each file the agent reads or writes, a symlink to the token
path, a FIFO, a directory and an oversize file, and assert the agent reports
an error promptly and never reads or writes outside the directory.

### 4. Lifecycle

The pod keeps `restartPolicy: Never`. With two ordinary containers the pod
would stay Running if only one exited, so each process exits when the socket
closes: the launcher when the agent goes away, and the agent (which then fails
the attempt in flight) when the launcher goes away.

The agent registers only after the launcher session is up, so a registered
warm worker always has a launcher. If the launcher does not connect within a
fixed time (30 seconds by default), the agent exits with a typed "launcher
unavailable" status instead of registering. This is the case of a DAG image
whose `dexaflow-agent` predates the `launch` subcommand: the `task` container
exits at once, and without this rule the pool would create, fail and recreate
pods for that version forever. The reconciler reads the status, stops
prewarming that version, places its tasks on dedicated pods, and sets a
condition on the version that names the image and the cause. A new image
clears it. An image too old to know the agent's new mode at all fails the same
way, because the agent is started with an argument older binaries reject.

The warm pool reads why a pod ended from its container statuses:
`warmTerminationReason` (`internal/executor/warmpool_k8s.go:117`), which
`warm_terminations.go` records for the reaper, reads only the container named
`warm-worker`. It now classifies by container role: the `task` container's
reason (for example `OOMKilled`, which under cgroup v2 kills the whole
container and so every process of the attempt) is the attempt's, and the
`agent` container's is the worker's. During the rollout both pod shapes exist,
so it reads `warm-worker` as the task role for an old pod and `task` and
`agent` for a new one.

### 5. Dedicated task pods do not change

A dedicated task pod's credential is the attempt's own token, bound to that
attempt, so the same-container setup costs nothing there. This ADR covers warm
workers only.

### 6. The guarantee holds under the exchange transport only

Moving the token to another container removes it from the task container's
files and environment, but under the env-var transport it is still a literal
in the Pod object and under the Secret fallback it is still in a Secret, both
readable through the Kubernetes API by an identity with the right `get`
permission (Context). So `execution.warm_isolated_agent` requires the
exchange transport with the projected token: the control plane refuses to
start with the flag on and any other transport, and names the setting to
change. Clusters that cannot use the projected token keep the one-container
pod, and the security page states their residual exposure.

## Alternatives considered

- **A user-namespaced pod (`hostUsers: false`).** The task could run as
  another user inside the pod's user namespace. The restricted Pod Security
  profile still drops `CAP_SETUID`, so the agent could not switch the task to
  another user even inside the namespace, which rules it out on its own. It
  also needs a recent Kubernetes (GA in 1.36), a runtime and filesystems with
  idmapped mounts, and support in the sandbox, so the guarantee would depend on
  the cluster.
- **A native sidecar (`initContainers` with `restartPolicy: Always`) for the
  agent.** Same separation, and every supported Kubernetes version has it. It
  is rejected on ordering: a sidecar starts before and stops after the main
  containers, but here the agent is the pod's main process and the launcher
  should stop with it, and the agent must outlive the attempt only as long as
  it takes to report it.
- **Ship the launcher from a pinned init container into an `emptyDir`.** It
  would remove the dependency on the DAG image's `dexaflow-agent` version for
  the launcher, but the agent comes from that image as well, it adds an image
  pull to every warm pod start, and air-gapped clusters must mirror one more
  image. The typed fallback in section 4 handles old images; this stays open
  if the fallback proves common.
- **Read the token, then make it unreadable.** A projected or Secret volume is
  read only, and an environment variable stays in `/proc/self/environ` of the
  agent and of every process that inherited it. Not possible in one container.
- **Accept and document.** The exposure is narrow (attempts from the same warm
  pool and tenant, and only once the agent's stream has ended or gone silent),
  but under the env-var transport the token also works off the pod. This is
  the fallback if the two-container cost below is judged too high, and the
  standing answer for clusters that cannot use the exchange transport; the
  docs would then state the threat model plainly instead of implying the
  token is out of reach.

## Consequences

- Precondition for acceptance: this ADR stays Proposed until a test on GKE
  Sandbox passes. The test runs a two-container pod with a Unix socket on a
  shared `emptyDir` (`medium: Memory`) under gVisor, and the same pod under
  runc as the control, both with a read-only root and the restricted Pod
  Security profile, and checks that the launcher connects, an attempt runs and
  streams, a second connection is refused, and the `task` container cannot read
  the token or reach the socket after the session starts. It records the
  gVisor version and the mount type gVisor gives the volume, and it explains
  the earlier "token not readable" result by reading the projected token's
  mode, owner and group in both runtimes with and without `fsGroup`. If the
  socket does not work under gVisor, the channel becomes a TCP port bound to
  127.0.0.1 with the same one-connection rule, and the test is rerun with it.
- Under the exchange transport, task code cannot read the bootstrap token by
  construction. Tests on the built pod spec assert that the token volume, the
  CA and the control plane environment are on the `agent` container only, and
  that staging volumes and task secret mounts are on the `task` container only.
- A warm pod gains a second container: the agent's request and limit in every
  warm pod (counted in ResourceQuota, the ADR 0066 unit math and prewarm
  capacity, and rounded up on Autopilot), two container log streams (the
  task's log keeps coming from the agent, as now), and a second
  termination reason to classify.
- New code: the launcher subcommand and its protocol (with tests that a task
  cannot use the socket to read anything the agent holds, and that an attempt
  inherits only descriptors 0 to 2), the file handling of section 3 with its
  tests, `BuildWarmPod` building two containers, the agent starting attempts
  through the launcher under warm mode, the "launcher unavailable" status and
  the version's fallback, the role-aware termination reason, a Helm value for
  the agent container's resources, and the warm pools and security pages.
- Rollout: the two-container pod is a new warm pod template, so pools roll to
  it like any template change (ADR 0089). It ships behind
  `execution.warm_isolated_agent`, which requires the exchange transport, and
  becomes the default after a release.
- The agent's default size (25m CPU, 96Mi) is a starting point; the GKE
  Sandbox test and a load test of the largest allowed return value confirm it
  before acceptance.
