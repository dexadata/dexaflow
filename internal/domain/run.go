package domain

import (
	"encoding/json"
	"fmt"
	"time"
)

// DAG is a registered DAG with its scheduling metadata (distinct from DAGSpec,
// which is the compiled artifact).
type DAG struct {
	DagID         string
	Description   string
	Owner         string
	Tags          []string
	Schedule      *string
	ScheduleTZ    string
	StartDate     *time.Time
	IsPaused      bool
	IsActive      bool
	MaxActiveRuns int
	// MaxActiveTasks is the max_active_tasks of the DAG's current version, a
	// cap per DAG run (#2427); zero when the DAG declares none (no cap).
	MaxActiveTasks int
	Catchup        bool
	LastParsedTime *time.Time
	// CurrentVersion is the LABEL of the DAG's current registered version, empty
	// when it cannot be resolved. Paired with DagRun.Version by the UI's clear
	// dialog, which offers "Run with latest bundle version" only when the two
	// differ; see that field.
	CurrentVersion string
}

// DagFilter specifies filtering, searching, and sorting options for listing DAGs.
type DagFilter struct {
	DagIDPattern                string
	DagIDPrefixPattern          string
	DagDisplayNamePattern       string
	DagDisplayNamePrefixPattern string
	Paused                      *bool
	LastDagRunState             string
	Tags                        []string
	TagsMatchMode               string // "any" or "all"
	Owners                      []string
	// TimetableTypes keeps the DAGs whose schedule maps to one of these
	// Airflow timetable class names (NullTimetable, OnceTimetable,
	// ContinuousTimetable, CronTriggerTimetable). Empty keeps all.
	TimetableTypes []string
	IsFavorite     *bool
	UserID         string
	OrderBy        string
	Limit          int
	Offset         int
}

// DagRunFilter specifies filtering options for listing DAG runs.
type DagRunFilter struct {
	RunIDPattern       string
	RunIDPrefixPattern string
	RunType            string
	States             []string
	StartDateGte       *time.Time
	StartDateLte       *time.Time
	EndDateGte         *time.Time
	EndDateLte         *time.Time
	// DagIDPattern and the logical date bounds narrow the cross-DAG list
	// (#1929); Dexaflow's run_after is the logical date.
	DagIDPattern   string
	LogicalDateGte *time.Time
	LogicalDateLte *time.Time
	Limit          int
	Offset         int
}

// TaskInstanceFilter specifies filtering options for listing task instances.
type TaskInstanceFilter struct {
	States              []string
	TaskIDPattern       string
	TaskIDPrefixPattern string
	Pool                string
	// DagIDPattern matches part of the DAG id in the list across every
	// DAG's runs; the per-DAG lists ignore it.
	DagIDPattern string
	// LogicalDateGte and LogicalDateLte bound the run's logical date in the
	// list across a DAG's runs (#1929).
	LogicalDateGte *time.Time
	LogicalDateLte *time.Time
	Limit          int
	Offset         int
}

// DagVersion is a registered version of a DAG. VersionNumber is the 1-based
// ordinal the UI uses (the stored version label is free-form).
type DagVersion struct {
	ID            string
	VersionNumber int
	CreatedAt     time.Time
	// Version is the deployment label that produced this snapshot: by default a
	// content label (c-<content hash>, ADR 0122) in production, or
	// "dev-<timestamp>" in Lite. It is the stable
	// per-deployment identifier under a stable dag_id.
	Version string
	// ImageReference is the image the version runs, pinned by digest when the
	// deploy resolved one.
	ImageReference string
	// SpecHash is the canonical hash of the version's dag.json.
	SpecHash string
	// IsCurrent reports whether this is the DAG's current version: the one new
	// runs are created with.
	IsCurrent bool
	// CreatedBy is the id of the user who registered the version, or "" when
	// the register had no user of the tenant (Lite's dev principal, a direct
	// call, a deleted user). It is an id, not an email: every reader of the
	// DAG sees it.
	CreatedBy string
	// BuildInfo is where the version was built, as its register sent it
	// (#1702); nil when it sent none.
	BuildInfo *BuildInfo
}

// DagVersionSelector names one registered version of a DAG, by its label
// (Version) or by its version_number (Number). Exactly one is set.
type DagVersionSelector struct {
	Version string
	Number  int
}

// DagSetCurrent is one request to make a registered version of DagID current
// again (#1702): the version Selector names, on behalf of ActorUserID (empty
// when none), after Admit accepts its spec. RequireDigest is the
// deploy.require_digest it was admitted under (#1703); while it is warn or
// enforce, the audit entry records it and whether the image is pinned.
type DagSetCurrent struct {
	DagID         string
	Selector      DagVersionSelector
	ActorUserID   string
	Admit         func(DAGSpec) error
	RequireDigest DigestRequirement
	// SecretGate, when set, admits the target against the DAG's current
	// version under the DAG's row lock (SecretUseGate.Check). Nil admits it.
	SecretGate func(current *DAGSpec, target DAGSpec) error
}

// CurrentVersionChange is the outcome of making a version current: the
// version that was current before (From), the one that is current now (To),
// and whether anything changed (false when To was already current).
type CurrentVersionChange struct {
	From    DagVersion
	To      DagVersion
	Changed bool
}

// DagRegistration is one register of a compiled DAG version: the spec, its
// canonical hash, the registering user (empty when none) and an optional
// is_paused for the DAG. IsPaused nil keeps Airflow's rule: a DAG the
// register creates starts paused per its is_paused_upon_creation or the
// server's dags_are_paused_at_creation, and an existing DAG keeps its state.
// IsPaused set is the DAG's state after the register, created or not.
// DryRun runs every check and step of the register and then undoes it, so
// the outcome says what the register would do and nothing is written, audit
// included. PromotedFrom, when set, names the control plane the version was
// promoted from (`dexaflow promote`), recorded in the register's audit entry.
// BuildInfo, when set, is where the version was built, stored with the version
// the register creates and recorded in its audit entry; a register that
// creates no version (the content is already registered) changes no build
// info.
// RequireDigest is the deploy.require_digest the register was admitted under
// (#1703); while it is warn or enforce, the audit entry records it and
// whether the image is pinned by digest.
type DagRegistration struct {
	Spec          DAGSpec
	SpecHash      string
	ActorUserID   string
	IsPaused      *bool
	DryRun        bool
	PromotedFrom  *DagPromotion
	BuildInfo     *BuildInfo
	RequireDigest DigestRequirement
	// SecretGate, when set, admits the version against the DAG's current one
	// under the DAG's row lock (SecretUseGate.Stamp), and may mark it
	// declared-only, which changes its hash. Nil admits every version.
	SecretGate func(current *DAGSpec, next *DAGSpec) error
	// ExpectedCurrent, when set, is the label of the version the client
	// read as current before it built this one ("" for none): under the
	// DAG's row lock the register is refused with CurrentVersionMovedError
	// when another version became current since (#2816). Nil checks nothing.
	ExpectedCurrent *string
}

// CurrentVersionMovedError refuses a register whose ExpectedCurrent is no
// longer the DAG's current version: another register won in between. It is a
// conflict (errors.Is ErrConflict). Current is the label current now, ""
// for none.
type CurrentVersionMovedError struct {
	DagID    string
	Current  string
	Expected string
}

// Error names the version current now and the one the register expected.
func (e *CurrentVersionMovedError) Error() string {
	return fmt.Sprintf("the current version of %s is %s, not %s as this register expected: another deploy registered it in between",
		e.DagID, labelOrNone(e.Current), labelOrNone(e.Expected))
}

// Unwrap makes the error a conflict.
func (e *CurrentVersionMovedError) Unwrap() error { return ErrConflict }

// labelOrNone is a version label for a message, "none" for the empty one.
func labelOrNone(label string) string {
	if label == "" {
		return "none"
	}
	return fmt.Sprintf("%q", label)
}

// DagPromotion names where a promoted version came from: the source target's
// name as the promoting CLI knows it, and the source control plane's URL
// (empty when not sent).
type DagPromotion struct {
	Target string
	Server string
}

// DagRegistered is the outcome of a register: whether a new version was
// created (false when the content was already registered), whether the
// register created the DAG itself (its first version), and the DAG's
// is_paused afterwards. For a dry run each field is what the register would
// have done.
type DagRegistered struct {
	Created    bool
	DagCreated bool
	IsPaused   bool
	// SpecHash is the hash the version is stored under: the request's, or
	// the hash after SecretGate marked the spec.
	SpecHash string
	// Current reports whether the registered content is the DAG's current
	// version afterwards; CurrentVersion is that current version's label.
	// A register of content an older version already holds creates nothing
	// and leaves another version current.
	Current        bool
	CurrentVersion string
}

// DagRun is an execution of a DAG, identified by dag_id + run_id.
type DagRun struct {
	DagID       string
	RunID       string
	LogicalDate time.Time
	State       DagRunState
	RunType     string
	QueuedAt    time.Time
	StartedAt   *time.Time
	EndedAt     *time.Time
	Note        string
	// Conf is the run's configuration as a JSON object, supplied at trigger time
	// and exposed to tasks as params. Empty means no configuration; storage
	// persists the empty-object default so downstream readers never see NULL.
	Conf json.RawMessage
	// Version is the LABEL of the dag_version this run is pinned to (the
	// `dag_version` from its dag.json), empty when it cannot be resolved.
	//
	// It exists for the UI: the SPA's clear dialog renders its "Run with latest
	// bundle version" control only when the run's bundle_version differs from the
	// DAG's, and hides it when either is null. With no label the operator cannot
	// ask for the current version at all, whatever the API accepts.
	Version string
	// TriggeredByTaskID is the task of the run that created this one through a
	// TriggerDagRunOperator (migration 073), empty for a run created any other
	// way. The API reports such a run as triggered_by operator.
	TriggeredByTaskID string
}

// TaskInstance is an execution of a task within a DagRun.
type TaskInstance struct {
	DagID     string
	RunID     string
	TaskID    string
	MapIndex  int
	TryNumber int
	MaxTries  int
	State     TaskState
	Operator  string
	// ScheduledAt and QueuedAt record when the instance first entered the
	// scheduled and queued states (Airflow's scheduled_when / queued_when).
	ScheduledAt *time.Time
	QueuedAt    *time.Time
	StartedAt   *time.Time
	EndedAt     *time.Time
	Duration    *float64
	Hostname    string
	// Note is operational context shown in the UI's task panel: e.g. why a task
	// is queued but not running (no executor available).
	Note string
	// Pool is the pool the instance is charged to, "default_pool" when the task
	// declares none, and PoolSlots the slots the admission gate charges it (ADR
	// 0066). Both are the instance's own: a clear re-binds them from the version
	// the re-run executes (#1589).
	Pool      string
	PoolSlots int
	// FailureReason is a short, human-readable cause for a terminal failure,
	// recorded by whichever component observed it: the agent's own report, the
	// reconciler reading the pod (image pull, OOM, exit code), a reaper declaring
	// the pod or agent lost, or the agent's pre-registration classification. It is
	// the answer to "why did this fail?" for an attempt that streamed no logs
	// because its agent never started: the case where the only remaining source
	// of truth used to be `kubectl logs` against the cluster.
	//
	// It is best-effort and often empty: a healthy instance has none, and a cause
	// nobody observed cannot be invented. It carries a classification, never a
	// credential or a raw internal error.
	FailureReason string
}

// RunTaskInstance is a task instance listed across a DAG's runs (#1929), with
// what its run adds: the run's logical date and the label of the version the
// run is pinned to.
type RunTaskInstance struct {
	TaskInstance
	RunLogicalDate time.Time
	RunVersion     string
}

// CalendarBucket counts a DAG's runs in one state over one day or hour of
// their logical date, for the calendar tab (#1929).
type CalendarBucket struct {
	Date  time.Time
	State string
	Count int
}

// CalendarRange bounds the logical dates a calendar reads; a nil bound is
// open.
type CalendarRange struct {
	Gte, Gt, Lte, Lt *time.Time
}
