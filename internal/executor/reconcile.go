package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/taskoutcome"
)

// settleKind is what the reconciler must record for a terminal task pod.
type settleKind int

const (
	// settleNothing means there is nothing to record (a succeeded pod with no
	// outcome record — its report already settled the task; the reconciler only
	// garbage-collects it).
	settleNothing settleKind = iota
	// settleFailed records the task instance as failed.
	settleFailed
	// settleSucceeded records the task instance as succeeded — recovering a success
	// whose report was lost (ADR 0052).
	settleSucceeded
	// settleReschedule parks the task instance in up_for_reschedule.
	settleReschedule
	// settleInfra records the task instance as failed for an infrastructure
	// reason (ADR 0051): the cluster stopped the pod, so the task is re-placed on
	// the infra budget and keeps its own retries (#1595).
	settleInfra
	// settleSkipped records the task instance as skipped: its code raised
	// AirflowSkipException (#2347).
	settleSkipped
)

// verdict is the reconciler's classification of a task pod: whether it is terminal
// (garbage-collectable on age) and what, if anything, to record for it.
type verdict struct {
	terminal   bool       // the pod is done; eligible for GC on age
	settle     settleKind // what to record for the task instance
	reason     string     // failure reason (settleFailed, settleInfra)
	at         time.Time  // next-poke time (settleReschedule)
	fromRecord bool       // a durable outcome record drove this, not pod phase
	collect    bool       // delete the pod right after the settle (a bound on a Pending pod)
	bound      string     // the Pending bound that settled it ("unschedulable", "image_pull"), or ""
	// branch is a branch task's decision from its success record (settleSucceeded
	// on a pod labeled as a branch task, ADR 0064 D6).
	branch *domain.BranchDecision
	// final is a failure record's Final (settleFailed): the task asked to fail
	// without a retry, so the settle spends the retry budget.
	final bool
}

// unrecoverableWaiting lists container "waiting" reasons that never self-resolve
// and mean the agent never started, so no state will be reported. A failing
// image pull is not one: the kubelet retries it, and Reconciler.classify
// bounds it (#1609).
var unrecoverableWaiting = map[string]bool{
	"InvalidImageName":           true,
	"CreateContainerError":       true,
	"CreateContainerConfigError": true,
	"CrashLoopBackOff":           true,
}

// taskContainerName is the task pod's single container (see BuildPod).
const taskContainerName = "task"

// classifyPod determines what the reconciler should do with a task pod. It trusts
// a durable outcome record on the terminated task container over pod phase (ADR
// 0052) — recovering a success whose report was lost — and falls back to
// phase-based classification when no decodable record is present.
func classifyPod(pod *corev1.Pod) verdict {
	// The durable outcome record is authoritative when present: the agent wrote it
	// before attempting the report, so it survives a pod killed mid-report.
	if rec, ok := outcomeRecord(pod); ok {
		switch rec.Outcome {
		case taskoutcome.Success:
			return successVerdict(pod, rec)
		case taskoutcome.Failed:
			// The agent writes a FAILED record when it catches the SIGTERM of a
			// node shutdown or an eviction. The record says the task stopped, not
			// why: the pod says the cluster stopped it, so the failure is infra.
			if podWasDisrupted(pod) {
				return verdict{terminal: true, settle: settleInfra, reason: disruptionReason(pod), fromRecord: true}
			}
			// The agent's control plane never answered before the task's code
			// ran: the substrate could not run it (#1594).
			if unexecutableStart(rec) {
				return verdict{terminal: true, settle: settleInfra, reason: unexecutableReason(rec), fromRecord: true}
			}
			return verdict{terminal: true, settle: settleFailed, reason: failedReason(rec, pod), fromRecord: true, final: rec.Final}
		case taskoutcome.Reschedule:
			at, _ := rec.At() // Decode guaranteed a parseable time
			return verdict{terminal: true, settle: settleReschedule, at: at, fromRecord: true}
		case taskoutcome.Skipped:
			return verdict{terminal: true, settle: settleSkipped, fromRecord: true}
		}
	}

	// No record — fall back to pod phase (pre-0052 behavior). A record-less
	// succeeded pod has nothing to settle; its report already ran. A failed pod is
	// recorded as failed so retries and finalization proceed.
	switch pod.Status.Phase {
	case corev1.PodFailed:
		if podWasDisrupted(pod) {
			return verdict{terminal: true, settle: settleInfra, reason: disruptionReason(pod)}
		}
		return verdict{terminal: true, settle: settleFailed, reason: podFailureReason(pod)}
	case corev1.PodSucceeded:
		return verdict{terminal: true, settle: settleNothing}
	case corev1.PodPending, corev1.PodRunning, corev1.PodUnknown:
		for _, cs := range pod.Status.ContainerStatuses {
			if w := cs.State.Waiting; w != nil && unrecoverableWaiting[w.Reason] {
				return verdict{terminal: true, settle: settleFailed, reason: waitingFailureReason(w.Reason, w.Message)}
			}
		}
		return verdict{terminal: false}
	default:
		return verdict{terminal: false}
	}
}

// disruptionPodReasons are the pod-level reasons the kubelet writes when it,
// not the task, ended the pod: a node-pressure eviction (Evicted), a graceful
// node shutdown (Shutdown and NodeShutdown on older kubelets, Terminated on
// newer ones), and an admission refusal after the node accepted the pod
// (OutOfcpu, OutOfmemory, UnexpectedAdmissionError). They are matched as well as
// the DisruptionTarget condition because kubelets before that condition, and
// the admission refusals, set only the reason.
var disruptionPodReasons = map[string]bool{
	"Evicted":                  true,
	"Shutdown":                 true,
	"NodeShutdown":             true,
	"Terminated":               true,
	"OutOfcpu":                 true,
	"OutOfmemory":              true,
	"UnexpectedAdmissionError": true,
}

// podWasDisrupted reports whether the cluster stopped the task pod for a reason
// of its own (ADR 0051 infra rail, #1595): the pod carries DisruptionTarget=True
// (TerminationByKubelet, PreemptionByScheduler, EvictionByEvictionAPI,
// DeletionByTaintManager) or one of disruptionPodReasons. An OOMKilled task
// container is never a disruption: the kernel enforced the task's own memory
// limit, which is the task's failure to fix, so it stays on the task rail even
// on a pod that also carries the condition. An eviction for a limit of the
// task's own (ownLimitEviction) is the same class of failure and stays on the
// task rail too.
func podWasDisrupted(pod *corev1.Pod) bool {
	if podWasOOMKilled(pod) || ownLimitEviction(pod) {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return disruptionPodReasons[pod.Status.Reason]
}

// ownLimitEvictionMarks are the parts of the kubelet's eviction messages
// (pkg/kubelet/eviction/helpers.go) that name a limit of the pod's own: a
// container over its ephemeral-storage limit, the pod over the sum of its
// containers' limits, and an emptyDir volume over its sizeLimit. A node-pressure
// eviction says "The node was low on resource" instead and carries none of them.
var ownLimitEvictionMarks = []string{
	"exceeded its local ephemeral storage limit",                // containerEphemeralStorageMessageFmt
	"local storage usage exceeds the total limit of containers", // podEphemeralStorageMessageFmt
	"exceeds the limit", // emptyDirMessageFmt
}

// ownLimitEviction reports whether the kubelet evicted the pod because the task
// outgrew a limit of its own rather than because the node ran short (review
// finding 1595-1). Like an OOMKilled container, that is the task's failure to
// fix, and it is deterministic: re-placing it on the infra budget would rerun it
// up to the infra limit without spending a retry and blame the cluster.
func ownLimitEviction(pod *corev1.Pod) bool {
	if pod.Status.Reason != "Evicted" {
		return false
	}
	for _, mark := range ownLimitEvictionMarks {
		if strings.Contains(pod.Status.Message, mark) {
			return true
		}
	}
	return false
}

// ownLimitEvictionReason describes an own-limit eviction for the operator,
// naming the kubelet's message, which says which limit was exceeded. Bounded,
// because the message is a kubelet-supplied field.
func ownLimitEvictionReason(pod *corev1.Pod) string {
	return boundReason("the task pod was evicted for exceeding its own limit: " +
		strings.TrimSpace(pod.Status.Message) + "; raise the task's ephemeral-storage limit or emptyDir sizeLimit.")
}

// disruptionReason describes an infra settle for the operator. It starts with
// the pod_disrupted mark, the same "<mark>: " shape the reapers use (agent_lost,
// pod_lost, dispatch_lost), and names what the cluster reported: the condition's
// reason and the pod's reason and message. Every part comes from
// kubelet-supplied fields, so the result is bounded.
func disruptionReason(pod *corev1.Pod) string {
	var parts []string
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue && c.Reason != "" {
			parts = append(parts, c.Reason)
		}
	}
	if pod.Status.Reason != "" {
		parts = append(parts, pod.Status.Reason)
	}
	cause := "the cluster stopped the task pod"
	if len(parts) > 0 {
		cause += " (" + strings.Join(parts, ", ") + ")"
	}
	if pod.Status.Message != "" {
		cause += ": " + pod.Status.Message
	}
	return boundReason("pod_disrupted: " + cause + "; re-placed without spending a task retry.")
}

// outcomeRecord decodes the durable outcome record from the terminated task
// container's termination message, if present and valid. A missing, running, or
// undecodable message returns false so the caller falls back to pod phase, and
// so does a record of another attempt epoch than the pod's label
// (recordMatchesPod). Every reader (the settle, the infra confirmation, the
// teardown's terminal test) goes through here, so the epoch rule holds for all.
func outcomeRecord(pod *corev1.Pod) (taskoutcome.Record, bool) {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != taskContainerName {
			continue
		}
		if t := cs.State.Terminated; t != nil && t.Message != "" {
			rec, ok := taskoutcome.Decode(t.Message)
			if !ok || !recordMatchesPod(rec, pod) {
				return taskoutcome.Record{}, false
			}
			return rec, true
		}
	}
	return taskoutcome.Record{}, false
}

// recordMatchesPod applies the epoch rule (ADR 0052 amendment): the pod's
// labels, which the control plane wrote, name the attempt. A record that names
// another epoch was not written by this execution, so it counts as no record.
// A record without an epoch (an older agent, or epoch 0) is read against the
// label alone, as before.
func recordMatchesPod(rec taskoutcome.Record, pod *corev1.Pod) bool {
	if rec.AttemptEpoch == nil {
		return true
	}
	epoch, ok := podEpoch(pod)
	return ok && int64(epoch) == *rec.AttemptEpoch
}

// failedReason picks the better of the two descriptions of one failure.
//
// The record wins when it carries a classification, because that is a cause the
// control plane cannot otherwise observe. It LOSES to the pod when it carries
// only an exit code and the pod says the container was OOMKilled, and that case
// is the reason this function exists (#1216).
//
// A task killed for memory produced "task failed (exit 255)" while the pod
// status next to it said OOMKilled. Both halves are needed to see why. On
// cgroup v2 the kubelet sets memory.oom.group per container, so the kernel kills
// the whole group and the agent usually dies with the task, leaving no record at
// all: the pod-phase path below then runs and the operator gets the good
// message. But when the agent DOES survive, which is cgroup v1 or
// singleProcessOOMKill, it writes a record, the record wins, and the OOMKilled
// branch it should have reached is never consulted. The pod knew and the
// reconciler ignored it.
//
// It is not 137, either. Go reports a signaled child as ExitCode() -1, which
// the agent clamps to 255; 128+signal is a shell convention and only appears
// when a shell sits between. So the exit code cannot be pattern-matched for
// this, and the pod's own Reason is the only reliable signal.
//
// Only an agent-authored reason counts as a classification here (#948): an
// unmarked one is the task's own text, so it does not hide an OOMKilled pod
// either, and it is shown only labeled (withTaskProvided).
func failedReason(rec taskoutcome.Record, pod *corev1.Pod) string {
	if agentReason(rec) == "" && ownLimitEviction(pod) {
		return withTaskProvided(ownLimitEvictionReason(pod), taskProvidedReason(rec))
	}
	if agentReason(rec) == "" && podWasOOMKilled(pod) {
		// The RECORD's exit code, not the container's, and the difference is the
		// whole reason this takes an argument. On the path that reaches here the
		// agent survived its child and exited on its own, so the CONTAINER's exit
		// code is the agent's clean exit (1) and says nothing about the task.
		// Measured against a production-shaped fixture, the container's code
		// rendered "OOMKilled (exit 1)", which is the agent's status presented as
		// the task's.
		//
		// podFailureReason is right to use the container's, because there the
		// container IS the corpse. This caller inherited that line without
		// inheriting the conditions that make it true.
		code := containerExitCode(pod)
		if rec.ExitCode != nil {
			code = *rec.ExitCode
		}
		return withTaskProvided(oomReason(code), taskProvidedReason(rec))
	}
	return recordFailureReason(rec)
}

// oomReason is the one place the operator-facing OOM string is built, so the
// two callers cannot drift apart in wording while needing different exit codes.
func oomReason(exitCode int32) string {
	return boundReason(fmt.Sprintf(
		"the task container was OOMKilled (exit %d); raise the task's memory limit.", exitCode))
}

// podWasOOMKilled reports whether the task container's terminated status says
// the kernel took it.
func podWasOOMKilled(pod *corev1.Pod) bool {
	return taskTerminated(pod) != nil && taskTerminated(pod).Reason == "OOMKilled"
}

// containerExitCode is the fallback when the record carries none.
func containerExitCode(pod *corev1.Pod) int32 {
	if t := taskTerminated(pod); t != nil {
		return t.ExitCode
	}
	return 0
}

// taskTerminated returns the task container's terminated state, or nil.
func taskTerminated(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	if pod == nil {
		return nil
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == taskContainerName {
			return cs.State.Terminated
		}
	}
	return nil
}

// recordFailureReason renders a failure reason from an outcome record. A record
// carrying an explicit classification (a failure the agent diagnosed before it
// could report anything, e.g. a refused bootstrap) wins: it is the only
// description of a cause the control plane cannot otherwise observe. Otherwise
// the reason names the exit code, as before.
//
// The record's own reason is bounded here for the same fact the sibling producers
// bound theirs for: this is a value the reconciler READS rather than builds. The
// agent bounds what it writes, but the termination message is a file the task's
// own process can write before it is killed, the kubelet's ceiling there is
// ~4 KiB — seventeen times taskoutcome.MaxReasonLen — and Decode imposes no
// length limit of its own.
//
// That same file is why only an AGENT-AUTHORED reason is served as the
// platform's own (#948). A reason in a record without the agent's marker is
// text the task may have written, and serving it bare would have the platform
// vouch for any string a task chose, such as a claim that the control plane
// rejected the pod's token. Such a record still settles the outcome (the
// durable-outcome recovery does not depend on who wrote the reason), but the
// reason renders from the exit code, with the task's text appended only
// labeled as task-provided. A record from an agent that predates the marker
// is indistinguishable from that, and is treated the same way.
func recordFailureReason(rec taskoutcome.Record) string {
	if reason := agentReason(rec); reason != "" {
		return boundReason(reason)
	}
	base := "task failed"
	if rec.ExitCode != nil {
		base = fmt.Sprintf("task failed (exit %d)", *rec.ExitCode)
	}
	return withTaskProvided(base, taskProvidedReason(rec))
}

// agentReason is the record's reason when the agent declared itself its
// author, and empty otherwise.
func agentReason(rec taskoutcome.Record) string {
	if rec.AgentAuthored() {
		return rec.Reason
	}
	return ""
}

// taskProvidedReason is the record's reason when the agent did NOT declare
// itself its author: text that may come from the task.
func taskProvidedReason(rec taskoutcome.Record) string {
	if rec.AgentAuthored() {
		return ""
	}
	return rec.Reason
}

// withTaskProvided appends a task's own text to a reason the platform built,
// labeled so it cannot pass for the platform's words. The text is quoted, so a
// newline or a forged closing bracket cannot leave the label. The task's text is
// cut to the room the cap leaves after the label, so the label always closes;
// with no room left the platform's reason is served alone.
func withTaskProvided(platform, task string) string {
	if task == "" {
		return platform
	}
	room := taskoutcome.MaxReasonLen - len(platform) - len(" [task-provided: ]")
	if room < len(`""`)+1 {
		return platform
	}
	cut := taskoutcome.TruncateReason(task, room)
	// Quoting can expand the text with escapes, so cut until it fits.
	for cut != "" && len(strconv.Quote(cut)) > room {
		cut = taskoutcome.TruncateReason(cut, len(cut)-1)
	}
	if cut == "" {
		return platform
	}
	return platform + " [task-provided: " + strconv.Quote(cut) + "]"
}

// podFailureReason describes a failed pod from what Kubernetes observed, for the
// failures no agent can ever report because it never ran — an image that would
// not pull, an OOM kill at startup, an evicted or node-lost pod. Without this the
// operator sees a task that failed with no cause anywhere: the pod is gone, and
// there are no logs because nothing ever streamed.
//
// It prefers the most specific signal available: the task container's terminated
// reason and exit code, then the pod-level reason, then a plain fallback. Every
// result is bounded — the strings are copied from kubelet-supplied fields, which
// are an untrusted, unbounded source for a value that ends up end-user visible.
func podFailureReason(pod *corev1.Pod) string {
	if ownLimitEviction(pod) {
		return ownLimitEvictionReason(pod)
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != taskContainerName {
			continue
		}
		t := cs.State.Terminated
		if t == nil {
			continue
		}
		switch {
		case t.Reason == "OOMKilled":
			return oomReason(t.ExitCode)
		case t.Reason != "" && t.Reason != "Error":
			return boundReason(fmt.Sprintf("the task container terminated: %s (exit %d).", t.Reason, t.ExitCode))
		case t.ExitCode != 0:
			return boundReason(fmt.Sprintf("the task container exited with exit %d.", t.ExitCode))
		}
	}
	if pod.Status.Reason != "" {
		return boundReason(fmt.Sprintf("the task pod failed: %s.", pod.Status.Reason))
	}
	return "pod failed"
}

// waitingFailureReason explains a container stuck in an unrecoverable waiting
// state. It names the Kubernetes reason (what an operator greps for and what
// `kubectl describe` shows) and adds the context that makes it actionable, since
// the bare enum alone is what left operators reaching for kubectl. The kubelet
// message is consulted only to distinguish reasons that share one enum but need
// different guidance (CreateContainerConfigError); it is never echoed, so an
// unbounded, operator-controlled string cannot reach the end-user field.
func waitingFailureReason(reason, message string) string {
	switch reason {
	case "InvalidImageName":
		return boundReason(fmt.Sprintf(
			"%s: the task image reference is not a valid image name; check the image reference.", reason))
	case "CreateContainerError":
		return boundReason(fmt.Sprintf(
			"%s: the task container could not be created; check the pod spec, mounts, and image entrypoint.", reason))
	case "CreateContainerConfigError":
		// The kubelet raises this both for a missing ConfigMap/Secret and for the
		// runAsNonRoot admission refusal. The latter is a distinct, common cause
		// under the non-root default and needs its own fix, so we match the
		// kubelet's signature substring rather than lump it into the generic bucket.
		if strings.Contains(message, "runAsNonRoot") {
			return boundReason(fmt.Sprintf(
				"%s: the DAG image runs as root, but task pods run as non-root by default; "+
					"end the Dockerfile with a numeric `USER 65532`, "+
					"or set `taskPodSecurity.runAsNonRoot=false` for the cluster.", reason))
		}
		return boundReason(fmt.Sprintf(
			"%s: the task container could not be configured; check its ConfigMap, Secret, and env-var references.", reason))
	case "CrashLoopBackOff":
		return boundReason(fmt.Sprintf(
			"%s: the task container keeps exiting at startup; inspect the task image entrypoint.", reason))
	default:
		return boundReason(reason)
	}
}

// unexecutableStart reports whether a FAILED record is the agent's
// unexecutable record (taskoutcome.UnexecutableBecause): its control plane
// did not answer before the task's code ran, so ADR 0051 puts the attempt on
// the infra rail (R-01, #1594). The task can write this file too, so the
// marker counts only in the shape the agent writes: a reason the agent
// declares it classified, and no exit code, since no user process ran. What a
// forged record could still buy is a re-place on the bounded infra budget,
// which a task can already get by killing its agent (agent_lost).
func unexecutableStart(rec taskoutcome.Record) bool {
	return rec.Infra && rec.ExitCode == nil && agentReason(rec) != ""
}

// unexecutableReason describes an unexecutable start for the operator, with
// the control_plane_unavailable mark in the "<mark>: " shape the reapers use
// ahead of the agent's classification.
func unexecutableReason(rec taskoutcome.Record) string {
	return boundReason("control_plane_unavailable: " + agentReason(rec))
}

// boundReason clamps a reason to the outcome record's cap. The cap applies here
// too because these reasons land in the same end-user-visible field as the
// agent's own classifications, and they are copied from kubelet-supplied fields.
func boundReason(reason string) string {
	return taskoutcome.TruncateReason(reason, taskoutcome.MaxReasonLen)
}

// attemptOf reads the attempt the pod ran from the labels BuildPod sets: the
// try from leoflow.io/try-number and the epoch from leoflow.io/attempt-epoch
// (ADR 0051 amendment). They guard the settle against clobbering a different
// attempt, so a pod whose try label is missing or unparseable, or whose epoch
// label is present but unparseable, is not settled (ok is false). A missing
// epoch label is epoch 0: the pod was created before the epoch existed, and it
// can only settle a row that no post-upgrade dispatch has claimed (#1130).
//
// The reconciler fences on the label, never on the outcome record's own epoch:
// the control plane wrote the label, and the task cannot change it.
func attemptOf(pod *corev1.Pod) (try, epoch int, ok bool) {
	s := pod.Labels[podLabelTryNumber]
	if s == "" {
		return 0, 0, false
	}
	try, err := strconv.Atoi(s)
	if err != nil {
		return 0, 0, false
	}
	epoch, ok = podEpoch(pod)
	if !ok {
		return 0, 0, false
	}
	return try, epoch, true
}

// PodSnapshotter supplies the reconciler's task-pod set from a local cache instead
// of a live LIST every tick (PR-10). It is safe here without a live confirm: the
// signal the reconciler acts on is presence of a terminal pod, which is monotonic
// (a pod that reached Failed/Succeeded stays terminal), and every settle is
// attempt- and state-guarded (ADR 0052), so at worst cache lag delays a settle by
// a tick. A nil snapshotter (Lite/subprocess, or a cold start) keeps the live LIST.
type PodSnapshotter interface {
	// SnapshotTaskPods returns the managed task pods currently known, or an error
	// (e.g. the cache has not synced) so the reconciler retries next tick rather
	// than treating an unsynced cache as an empty cluster.
	SnapshotTaskPods() ([]*corev1.Pod, error)
}

// podGCGracePeriod is how long a finished pod is kept before garbage collection,
// leaving a window to inspect a failed pod with kubectl.
const podGCGracePeriod = 10 * time.Minute

// Reconciler detects task pods whose task instance was never settled by the agent
// (a pod killed before or during its report) and records the true outcome — from
// the pod's durable outcome record where present, else its phase — so retries and
// run finalization proceed instead of stranding the task. It also garbage-collects
// finished pods once they age out.
//
// Outcome recovery is best-effort (ADR 0052 is a School-A optimization on the
// School-B re-drive floor): the settle guards on the active states. If a reaper
// marked the attempt as an infra failure first (agent_lost, pod_lost,
// dispatch_lost), a durable SUCCESS record still wins while the mark is
// provisional (ADR 0052 amendment): the reconciler falls back to
// SucceedTaskOverInfraMark, which settles success only for that exact attempt,
// before the mark is confirmed or the planner's confirmation valve opens, on a
// running run. Past that window the success is dropped and the task degrades
// to the safe retry path, a correctness-safe re-run, not a wrong result. A
// FAILED record never overrides a mark: the reap's own teardown makes the
// agent write one.
type Reconciler struct {
	clientset kubernetes.Interface
	namespace string
	reporter  OutcomeReporter
	now       func() time.Time
	ttl       time.Duration
	// snapshot, when set, replaces the per-tick live LIST with a cache read
	// (PR-10). Nil keeps the live LIST (Lite/subprocess, or before the informer
	// is wired). GC deletes still go straight to the apiserver.
	snapshot PodSnapshotter
	// settledRuns, when set, turns on the settled-run collection (see
	// run_settle_collect.go). Nil keeps the age-based GC only.
	settledRuns SettledRunChecker
	// deleteCollectionForbidden latches once the apiserver refused
	// deletecollection on pods, so later sweeps go straight to per-pod deletes.
	deleteCollectionForbidden atomic.Bool
	// lastSweepCompleted is the unix-nano stamp of the last sweep that listed
	// the task-pod set and visited every pod; 0 = none yet. Read by the reaper's
	// leader-settling gate (see LastSweepCompletedAt) from another goroutine
	// than the one that writes it at the end of Reconcile, hence atomic.
	lastSweepCompleted atomic.Int64
	// confirmer, when set, runs the infra confirmation pass after the settle
	// loop of every sweep (ADR 0052 amendment, part 2). Nil: no pass.
	confirmer InfraConfirmer
	// warmBeats, warmFleet and warmTerm make a warm-bound mark wait for its
	// worker's evidence (ADR 0116, section 6); warmWaits is the pass's memory
	// of those marks for the current leader term. Nil warmBeats confirms a
	// warm-bound mark like any other.
	warmBeats WarmWorkerBeats
	warmFleet WarmPodLister
	warmTerm  func() time.Time
	warmWaits warmMarkWaits
	// overrideRecorder and overrideSink make a durable SUCCESS settled over an
	// infra mark visible (ADR 0052 amendment, part 1); nil leaves them off.
	overrideRecorder InfraOverrideRecorder
	overrideSink     logSink
	// abandoned, when set, stops the live pods of attempts a verdict ended
	// (abandoned_teardown.go, #2430). Nil: no pass.
	abandoned *abandonedTeardown
	// pendingTimeout is executor.pending_timeout_seconds (see classify); zero
	// leaves an unschedulable pod waiting.
	pendingTimeout time.Duration
	// decisions counts the Pending bounds' settles; nil records nothing.
	decisions DecisionRecorder
	// unsched starts a pod's unschedulable clock no earlier than this
	// reconciler's first sight of it (see unschedTracker).
	unsched unschedTracker
	// gcBudget bounds the deletes of one sweep (zero: no bound), and
	// gcWorkers runs the age based ones concurrently (pod_gc_budget.go).
	gcBudget     int
	gcWorkers    int
	finishedPods FinishedPodsRecorder
	// settled remembers, by UID, the terminal pods already settled, so a
	// sweep skips their database call (settled_memory.go, #1610).
	settled settledPods
}

// NewReconciler builds a Reconciler over the given cluster and outcome reporter.
func NewReconciler(clientset kubernetes.Interface, namespace string, reporter OutcomeReporter) *Reconciler {
	return &Reconciler{clientset: clientset, namespace: namespace, reporter: reporter, now: time.Now, ttl: podGCGracePeriod, gcWorkers: 1}
}

// SetPodSnapshotter wires a cache-backed pod source so Reconcile reads its
// task-pod set from the shared informer instead of a live LIST every tick
// (PR-10). Left unset, the reconciler keeps the live LIST — today's behavior.
func (r *Reconciler) SetPodSnapshotter(s PodSnapshotter) { r.snapshot = s }

// LastSweepCompletedAt reports when the last COMPLETED sweep started: the
// task-pod set was listed and every pod visited, so every terminal pod present
// when the list was taken had its chance to settle its task instance. The start,
// not the end, so the stamp never claims data fresher than the LIST (#917). Zero means no
// sweep has completed yet. It is the record the reaper's leader-settling gate
// compares against the leadership stamp: the reapers act on signals a
// control-plane restart manufactures (a task pod that exited during the outage
// looks lost), and only a sweep completed under the new leader separates
// "finished during the outage, outcome recoverable" from "genuinely lost".
//
// A sweep that could not list pods records nothing. A sweep whose individual
// settle failed on a DB error still counts: that pod is retried next sweep, and
// the gate's grace leaves room for the retry before any reaper may act.
func (r *Reconciler) LastSweepCompletedAt() time.Time {
	ns := r.lastSweepCompleted.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// Reconcile lists managed task pods, records each terminal one's outcome against
// its task instance, and garbage-collects finished pods older than the grace
// period. A completed sweep is stamped for LastSweepCompletedAt.
func (r *Reconciler) Reconcile(ctx context.Context) error {
	// Taken before the LIST: the stamp says how fresh the sweep's data is. A
	// LIST from before a re-acquisition of leadership that completes after it
	// must not pass the settling gate as a post-leadership sweep (#917).
	started := r.now()
	pods, err := r.listTaskPods(ctx)
	if err != nil {
		return err
	}
	runs := newRunTracker(r.settledRuns != nil)
	var aged []*corev1.Pod
	last := lastSettles{}
	finished := 0
	for _, pod := range pods {
		v := r.classify(pod, r.now())
		if !v.terminal {
			runs.block(pod)
			continue
		}
		finished++
		// A terminal pod must have its outcome durably recorded before it is
		// collected: while a settle can still be retried, the pod is the only signal,
		// so deleting it after a failed settle would strand the task instance until
		// the heartbeat reaper catches it. On a genuine DB error, leave the pod and
		// try again next tick.
		if v.settle != settleNothing {
			skipped, err := r.settleOnce(ctx, pod, v)
			if err != nil {
				// A failed settle, or a Pending bound on an attempt that
				// started since the snapshot: keep the pod either way.
				runs.block(pod)
				continue
			}
			if skipped {
				last[pod.UID] = v
			}
			// A reschedule pod's record must NOT linger to be re-applied. Reschedule
			// redispatch reuses the same try_number (it consumes no attempt, #380). The
			// attempt epoch now tells a stale poke pod from the re-dispatched live one
			// (ADR 0051 amendment), but a poke pod stamped before the epoch existed
			// is epoch 0, as is a legacy row's next poke during a rolling upgrade, and
			// a lingering one would re-park the live attempt with an already-elapsed
			// reschedule_at and flap the sensor. It exited cleanly (nothing to
			// inspect), so collect it now instead of after the grace period, well
			// before the next redispatch. (ADR 0052)
			if v.collect {
				r.collectBound(ctx, pod)
				continue
			}
			if v.settle == settleReschedule {
				r.collect(ctx, pod)
				continue
			}
		}
		if r.now().Sub(pod.CreationTimestamp.Time) > r.ttl {
			aged = append(aged, pod)
			continue
		}
		runs.add(pod)
	}
	// Every pod was visited: stamp the sweep before the collection, so its
	// apiserver calls never delay the reaper's settling gate.
	r.lastSweepCompleted.Store(started.UnixNano())
	r.unsched.prune(started)
	r.settled.retain(pods)
	r.recordFinished(finished)
	// Confirm the provisional infra marks against this sweep's pods (ADR 0052
	// amendment, part 2).
	r.confirmInfraMarks(ctx, pods)
	// Stop the pods of attempts a verdict ended whose agent did not (#2430).
	r.teardownAbandoned(ctx, pods)
	// Collect the finished pods within the sweep's budget: the age based
	// deletes first, then the settled runs (pod_gc_budget.go).
	budget := r.newGCBudget()
	r.collectAged(ctx, aged, budget, last)
	r.collectSettledRuns(ctx, runs, budget, last)
	return nil
}

// listTaskPods returns the managed task-pod set to reconcile, from the cache
// snapshot when a PodSnapshotter is wired (PR-10) and from a live LIST otherwise.
// The live path selects on the leoflow.io/run-id label, matching the informer's
// scope, and copies to pointers so both paths share one loop shape.
func (r *Reconciler) listTaskPods(ctx context.Context) ([]*corev1.Pod, error) {
	if r.snapshot != nil {
		pods, err := r.snapshot.SnapshotTaskPods()
		if err == nil {
			return pods, nil
		}
		// The snapshot is unavailable (e.g. the informer never synced — RBAC
		// drift denying watch, or a broken watch). Degrade to the live LIST
		// rather than propagate: a returned error would stall Reconcile every
		// tick and silently disable ADR-0052 lost-outcome recovery and
		// finished-pod GC. This mirrors the reapers' cold-cache fallback; at the
		// ~30s reconcile cadence a live LIST during an informer outage is
		// O(P)/30s, not the per-second storm this read-path removed.
		slog.DebugContext(ctx, "task-pod snapshot unavailable; falling back to live LIST", "err", err)
	}
	list, err := r.clientset.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "leoflow.io/run-id",
	})
	if err != nil {
		return nil, fmt.Errorf("listing task pods: %w", err)
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

// SettleFromEvent is the sweep's settle for one pod, run when the pod informer
// sees the pod fail (#2330): the same verdict, the same attempt-guarded write,
// and the same immediate collection of a pod a Pending bound settled.
// Age-based collection, the infra confirmation pass and the settled-run
// collection stay with the sweep. present is false for the last state of a pod
// already deleted, which is settled but not collected. It reports whether it
// recorded an outcome; an error means the outcome was not recorded, and the
// caller may retry.
func (r *Reconciler) SettleFromEvent(ctx context.Context, pod *corev1.Pod, present bool) (bool, error) {
	v := r.classify(pod, r.now())
	if !v.terminal || v.settle == settleNothing || r.settled.has(pod) {
		return false, nil
	}
	if _, err := r.settleOnce(ctx, pod, v); err != nil {
		if errors.Is(err, errAttemptStarted) {
			// A newer attempt started since the pod was read: nothing to
			// settle, and the sweep decides about the pod.
			return false, nil
		}
		return false, err
	}
	if present && v.collect {
		r.collectBound(ctx, pod)
	}
	return true, nil
}

// settleOnce settles a terminal pod unless this leadership already settled
// it, and remembers it once settled (settled_memory.go, #1610). skipped
// reports a settle the memory skipped; such a pod is settled once more right
// before it is deleted (lastSettles). A failed settle is not remembered, so
// it is retried as before, and neither is a Pending bound whose attempt
// started since the snapshot (errAttemptStarted): that attempt is live, and
// its pod's real end must still be settled.
func (r *Reconciler) settleOnce(ctx context.Context, pod *corev1.Pod, v verdict) (skipped bool, err error) {
	if r.settled.has(pod) {
		return true, nil
	}
	if err := r.settlePod(ctx, pod, v); err != nil {
		return false, err
	}
	r.settled.remember(pod)
	return false, nil
}

// lastSettles are the pods of one sweep whose settle the memory skipped, by
// UID, with their verdicts. Each is settled once more right before it is
// deleted, whatever the memory says: the memory is cleared on a failover the
// scheduler detects, but with incremental_tick off nothing detects one, and
// a failover can lose the settle the memory holds while the pod is the only
// signal left of the outcome (ADR 0115 section 5). It is filled before the
// deletes start and only read by them.
type lastSettles map[types.UID]verdict

// settleBeforeDelete settles a pod the memory skipped this sweep once more
// and reports whether it may be deleted: always for a pod settled in this
// sweep, and for a remembered one only once the last settle succeeded.
func (r *Reconciler) settleBeforeDelete(ctx context.Context, pod *corev1.Pod, last lastSettles) bool {
	v, ok := last[pod.UID]
	if !ok {
		return true
	}
	return r.settlePod(ctx, pod, v) == nil
}

// settlePod records the pod's recovered outcome against its task instance,
// attempt-guarded. It returns nil when there is nothing to record (an orphan pod
// with no task-instance annotation) so the caller may collect it, and an error
// when the outcome could not be durably recorded, so the caller defers collection
// until a later tick succeeds.
func (r *Reconciler) settlePod(ctx context.Context, pod *corev1.Pod, v verdict) error {
	tiID := pod.Annotations["leoflow.io/task-instance-id"]
	if tiID == "" {
		return nil
	}
	tryNumber, epoch, ok := attemptOf(pod)
	if !ok {
		// Anomalous pod: BuildPod always sets the try label and never an
		// unparseable epoch, so this is a hand-created or old-version pod. Without the attempt we cannot guard the settle, and
		// settling unguarded could clobber a different attempt. Skip the settle and
		// let the pod age out normally (the heartbeat reaper is the task instance's
		// backstop); returning an error here would leak the pod forever, since the
		// label will never appear on a later tick.
		slog.Error("cannot settle task pod without a valid try-number and attempt epoch; leaving the TI to the reaper",
			"pod", pod.Name, "task_instance", tiID)
		return nil
	}
	if err := r.recordOutcome(ctx, tiID, tryNumber, epoch, v); err != nil {
		if errors.Is(err, errAttemptStarted) {
			return err
		}
		slog.Error("recording task pod outcome", "pod", pod.Name, "task_instance", tiID,
			"settle", v.settle, "from_record", v.fromRecord, "error", err)
		return err
	}
	return nil
}

func (r *Reconciler) recordOutcome(ctx context.Context, tiID string, tryNumber, epoch int, v verdict) error {
	if v.bound != "" {
		return r.settleBound(ctx, tiID, tryNumber, epoch, v)
	}
	switch v.settle {
	case settleSucceeded:
		if v.branch != nil {
			return r.succeedBranch(ctx, tiID, tryNumber, epoch, *v.branch)
		}
		return r.succeedFromRecord(ctx, tiID, tryNumber, epoch, v.fromRecord)
	case settleReschedule:
		return r.reporter.RescheduleTask(ctx, tiID, tryNumber, epoch, v.at)
	case settleFailed:
		if f, ok := r.reporter.(FinalFailureReporter); ok && v.final {
			return f.FailTaskFinal(ctx, tiID, tryNumber, epoch, v.reason)
		}
		return r.reporter.FailTask(ctx, tiID, tryNumber, epoch, v.reason)
	case settleInfra:
		return r.reporter.FailTaskInfra(ctx, tiID, tryNumber, epoch, v.reason)
	case settleSkipped:
		return r.skipFromRecord(ctx, tiID, tryNumber, epoch)
	case settleNothing:
		return nil
	default:
		return nil
	}
}

func (r *Reconciler) collect(ctx context.Context, pod *corev1.Pod) {
	if err := r.clientset.CoreV1().Pods(r.namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		slog.Error("garbage-collecting finished pod", "pod", pod.Name, "error", err)
	}
}
