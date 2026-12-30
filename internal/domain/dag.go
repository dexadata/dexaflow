// Package domain defines the core Dexaflow types (DAG, Task, project config)
// and validates them against the canonical JSON Schemas in docs/api.
package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// TaskType enumerates the kinds of work a task can perform.
type TaskType string

// Supported task types. See docs/api/dag-schema.json.
const (
	// TaskTypePython runs a Python callable identified by an entrypoint.
	TaskTypePython TaskType = "python"
	// TaskTypeBash runs a shell command supplied as the entrypoint.
	TaskTypeBash TaskType = "bash"
	// TaskTypeAirflowOperator runs a captured Airflow provider operator/sensor in
	// the task pod via the generic executor (ADR 0040): the runtime instantiates
	// OperatorClass with OperatorArgs and calls execute(). The provider is
	// installed in the image via connectors:/dependencies:.
	TaskTypeAirflowOperator TaskType = "airflow_operator"
	// TaskTypeLatestOnly is Airflow's LatestOnlyOperator, evaluated by the
	// scheduler with no pod and no user code (#2348): it succeeds at once and,
	// when the run is not the latest scheduled one, skips its direct downstream
	// through the branch filter (ADR 0064). See LatestOnlyBranch.
	TaskTypeLatestOnly TaskType = "latest_only"
	// TaskTypeDbtGroup is a transient placeholder for a dbt project embedded in a
	// DAG (ADR 0043). The compiler expands it into one task per dbt node and the
	// type never appears in a finished dag.json.
	TaskTypeDbtGroup TaskType = "dbt_group"
	// TaskTypeDagCallback is the callback attempt of a settled run (ADR 0113):
	// the task instance __dag_callback__, which imports the DAG module and calls
	// its on_failure_callback or on_success_callback. The control plane builds
	// its spec (DAGSpec.CallbackTask); the type never appears in a dag.json.
	TaskTypeDagCallback TaskType = "dag_callback"
)

// ExecutionMode is a reserved field. Since the inline http_api task type was
// removed every task runs inside a worker pod, so "pod" is its only value and
// nothing reads it. It stays in the schema because dag.json is closed
// (additionalProperties: false) and artifacts that carry it must keep
// validating (#521).
type ExecutionMode string

// Supported execution modes. See docs/api/dag-schema.json.
const (
	// ExecutionModePod runs a task inside a worker pod via the agent.
	ExecutionModePod ExecutionMode = "pod"
)

// TriggerRule decides whether a task runs based on its upstreams' states.
type TriggerRule string

// Supported trigger rules, with Airflow 3 semantics (ADR 0064 D2). See
// docs/api/dag-schema.json.
const (
	// TriggerRuleAllSuccess runs when every upstream succeeded (default).
	TriggerRuleAllSuccess TriggerRule = "all_success"
	// TriggerRuleAllFailed runs when every upstream failed.
	TriggerRuleAllFailed TriggerRule = "all_failed"
	// TriggerRuleAllDone runs once every upstream finished, regardless of state.
	TriggerRuleAllDone TriggerRule = "all_done"
	// TriggerRuleOneSuccess runs as soon as one upstream succeeds.
	TriggerRuleOneSuccess TriggerRule = "one_success"
	// TriggerRuleOneFailed runs as soon as one upstream fails.
	TriggerRuleOneFailed TriggerRule = "one_failed"
	// TriggerRuleNoneFailed runs once every upstream finished and none failed:
	// success and skipped upstreams both count.
	TriggerRuleNoneFailed TriggerRule = "none_failed"
	// TriggerRuleNoneFailedMinOneSuccess runs once every upstream finished, none
	// failed and at least one succeeded.
	TriggerRuleNoneFailedMinOneSuccess TriggerRule = "none_failed_min_one_success"
	// TriggerRuleNoneSkipped runs once every upstream finished and none was
	// skipped, whether they succeeded or failed.
	TriggerRuleNoneSkipped TriggerRule = "none_skipped"
	// TriggerRuleAlways runs at once, whatever its upstreams do.
	TriggerRuleAlways TriggerRule = "always"
)

// DAGSpec is the canonical serialized representation of a DAG consumed by the
// control plane. It mirrors docs/api/dag-schema.json.
type DAGSpec struct {
	SchemaVersion string `json:"schema_version"`
	DagID         string `json:"dag_id"`
	DagVersion    string `json:"dag_version"`
	Image         string `json:"image"`
	Description   string `json:"description,omitempty"`
	Owner         string `json:"owner,omitempty"`
	// DocMd is the DAG's doc_md, shown behind the UI's "Dag Docs" button.
	DocMd         string   `json:"doc_md,omitempty"`
	Tags          []string `json:"tags,omitempty"`
	Schedule      *string  `json:"schedule,omitempty"`
	ScheduleTZ    string   `json:"schedule_timezone,omitempty"`
	StartDate     string   `json:"start_date,omitempty"`
	EndDate       *string  `json:"end_date,omitempty"`
	MaxActiveRuns int      `json:"max_active_runs,omitempty"`
	// MaxActiveTasks caps how many task instances of each run of this DAG may
	// be queued or running at once, Airflow 3's max_active_tasks, which is per
	// DAG run (ADR 0053 Stage 1, #2427). Zero (the
	// default) means unlimited: a DAG that never sets it, and all of Lite, plans
	// exactly as before. The scheduler enforces it in PlanRun's scheduled→queued
	// admission gate.
	MaxActiveTasks int `json:"max_active_tasks,omitempty"`
	// MinIdleWorkers is the number of idle warm workers the author asks to keep
	// for this DAG version so its tasks skip the cold pod start (ADR 0058, warm
	// pools model A2). It comes from min_idle_workers in dexaflow.yaml, which
	// the compiler overlays onto dag.json. The operator gates whether warmth
	// happens at all (execution.warm_pools_enabled) and caps it
	// (config.ExecutionSection.EffectiveMinIdle clamps it to max_pool_size);
	// whether a pod may be reused across attempts stays the operator's security
	// decision. A version whose DAG declares it is prewarmed when it becomes
	// current (ADR 0082). Zero, the default, declares none.
	MinIdleWorkers int  `json:"min_idle_workers,omitempty"`
	Catchup        bool `json:"catchup,omitempty"`
	// IsPausedUponCreation is Airflow's is_paused_upon_creation DAG argument:
	// whether the DAG starts paused when it is registered for the first time.
	// It overrides the server's dags_are_paused_at_creation; nil leaves the
	// decision to that setting. It is read only on creation: a later version
	// never changes whether the DAG is paused (#1705).
	IsPausedUponCreation *bool        `json:"is_paused_upon_creation,omitempty"`
	DefaultArgs          *DefaultArgs `json:"default_args,omitempty"`
	// Staging, when enabled, requests an ephemeral RWX volume shared by the run's
	// tasks at /staging (ADR 0022). nil/disabled means no staging volume.
	Staging *StagingConfig `json:"staging,omitempty"`
	// Alerts declares native on-failure alerting (#424), overlaid from dexaflow.yaml
	// at compile time so the scheduler fires it from the artifact without re-reading
	// the project config. nil means no alerting.
	Alerts *AlertsConfig `json:"alerts,omitempty"`
	// Variables and Connections are the secret names this DAG declares (ADR 0045,
	// ADR 0055). A task receives a variable or connection only if the DAG declared
	// it; TaskSpec may narrow the set further per task. Absent (empty) is always
	// valid and means the DAG declares nothing: the additive, back-compatible
	// default. These carry the declaration only; secret delivery still ships the
	// whole tenant vault until enforcement lands on a later increment.
	Variables   []string `json:"variables,omitempty"`
	Connections []string `json:"connections,omitempty"`
	// VariablesDeclaredOnly and ConnectionsDeclaredOnly are set by the server,
	// never by the author (the register clears what a client sends): a task of
	// this version receives only the secrets of that kind it declared, under
	// auth.secret_scoping: permissive too. The register sets them when a
	// principal without use:variable or use:connection pushes a version that
	// would otherwise receive the whole tenant vault of a kind its current
	// version does not (SecretUseGate).
	VariablesDeclaredOnly   bool `json:"variables_declared_only,omitempty"`
	ConnectionsDeclaredOnly bool `json:"connections_declared_only,omitempty"`
	// Params are the DAG's author-declared run parameters (Airflow's params=),
	// keyed by name. Each carries a Default (materialized into a run's conf when
	// the trigger omits that key) and an optional JSON Schema the trigger-time
	// conf value is validated against. Absent (empty) means the DAG declares no
	// params: the additive, back-compatible default, so the compiled shape of a
	// param-free DAG is unchanged. Part of the immutable spec (CanonicalHash), so
	// changing a default or schema produces a new DAG version.
	Params map[string]ParamSpec `json:"params,omitempty"`
	// ParamOrder is the order the DAG declares its Params in, which a JSON
	// object loses once decoded into Params: the trigger form lists params in
	// it, as Airflow does. The compiler sets it for two or more params; absent
	// (an older compiler) means name order. Read it through ParamNames.
	ParamOrder []string `json:"param_order,omitempty"`
	// TaskGroups are the DAG's Airflow task groups (#2338), parents before
	// their children. A group only names and nests tasks for the UI: its
	// edges were expanded into the tasks' DependsOn at compile time, so the
	// scheduler never reads it. Absent means the DAG has no groups.
	TaskGroups []TaskGroupSpec `json:"task_groups,omitempty"`
	// Streams are the DAG's streams keyed by name (ADR 0126): what each
	// extracts, transforms and loads, defined once for its plan, data and
	// commit tasks. Experimental, see TaskTypeStream.
	Streams map[string]StreamSpec `json:"streams,omitempty"`
	// DagCallbacks lists the DAG-level callbacks the DAG declares,
	// DagCallbackOnFailure and DagCallbackOnSuccess (ADR 0113). The callables
	// stay in the DAG module, DagModule, which the callback attempt imports.
	// Absent declares none.
	DagCallbacks []string `json:"dag_callbacks,omitempty"`
	DagModule    string   `json:"dag_module,omitempty"`
	// Callbacks is the callback attempt's secret scope and deadlines, from the
	// callbacks: block of dexaflow.yaml (ADR 0113). Nil takes the DAG-level
	// secret declaration and the default deadlines.
	Callbacks *DagCallbackScope `json:"callbacks,omitempty"`
	Tasks     []TaskSpec        `json:"tasks"`
	// Source is the original dag.py text, captured at compile time so the UI's
	// Code tab can show the Python a human wrote (not the compiled spec). It is
	// part of the artifact: changing it produces a new version.
	Source string `json:"source,omitempty"`
	// SourcePackage carries, in source mode, the DAG source with the local
	// modules and data files beside it, so a project of several files runs on
	// the runtime image with no build (ADR 0125). Source stays the DAG
	// source's own text, which the Code view shows. Nil for a single file
	// source and for every version that builds an image.
	SourcePackage *SourcePackage `json:"source_package,omitempty"`
}

// SourcePackageFormat is the only SourcePackage.Format a server accepts: a
// gzip compressed tar of regular files (ADR 0125).
const SourcePackageFormat = "tar+gzip/v1"

// SourcePackage is a source-mode version's project files (ADR 0125): Data is
// the base64 (standard encoding) of a gzip compressed tar, and SHA256 the hex
// SHA-256 of the decoded bytes. Entry is the DAG source's path in the
// package, a .py file at its root whose content is the spec's Source. The
// executor ships Data in a pod annotation, so MaxSourceModeBytes caps its
// encoded length.
type SourcePackage struct {
	Format string `json:"format"`
	Entry  string `json:"entry"`
	SHA256 string `json:"sha256"`
	Data   string `json:"data"`
}

// ParamSpec is one author-declared DAG-run parameter: a default value and the
// JSON Schema its trigger-time conf value is validated against. Both are carried
// as raw JSON so an arbitrary default and an arbitrary schema round-trip
// verbatim. Schema is {} (or absent) when the author declared a bare default
// with no constraints, in which case any conf value for that key is accepted.
type ParamSpec struct {
	// Default is the value merged into a run's conf when the trigger omits this
	// key. Absent (omitempty, len 0) means the param is REQUIRED: the trigger
	// must supply it: as distinct from an explicit JSON null default.
	Default json.RawMessage `json:"default,omitempty"`
	Schema  json.RawMessage `json:"schema,omitempty"`
}

// StagingConfig is the opt-in per-DAG-run shared staging volume (ADR 0022). Size
// is a Kubernetes quantity (e.g. "5Gi"); StorageClass empty uses the cluster
// default RWX class.
type StagingConfig struct {
	Enabled      bool   `json:"enabled" yaml:"enabled"`
	Size         string `json:"size,omitempty" yaml:"size,omitempty"`
	StorageClass string `json:"storage_class,omitempty" yaml:"storage_class,omitempty"`
}

// DefaultArgs holds retry and timeout defaults applied to every task in a DAG.
type DefaultArgs struct {
	Retries                 int `json:"retries,omitempty"`
	RetryDelaySeconds       int `json:"retry_delay_seconds,omitempty"`
	ExecutionTimeoutSeconds int `json:"execution_timeout_seconds,omitempty"`
}

// TaskGroupSpec is one Airflow task group (#2338). GroupID is the full
// dotted id (an inner group's id carries its parents' prefix), Parent the
// enclosing group's GroupID or empty at the top level; the UI fields are
// carried as the author wrote them.
type TaskGroupSpec struct {
	GroupID   string `json:"group_id"`
	Parent    string `json:"parent,omitempty"`
	Tooltip   string `json:"tooltip,omitempty"`
	UIColor   string `json:"ui_color,omitempty"`
	UIFgColor string `json:"ui_fgcolor,omitempty"`
	// The groups and tasks wired straight to the group (group >> group,
	// task >> group, group >> task), as Airflow's TaskGroup records them. The
	// graph draws those edges through the group's join nodes (#2848). Display
	// only: what runs after what is each task's DependsOn.
	UpstreamGroupIDs   []string `json:"upstream_group_ids,omitempty"`
	DownstreamGroupIDs []string `json:"downstream_group_ids,omitempty"`
	UpstreamTaskIDs    []string `json:"upstream_task_ids,omitempty"`
	DownstreamTaskIDs  []string `json:"downstream_task_ids,omitempty"`
}

// TaskSpec describes a single unit of work within a DAG.
type TaskSpec struct {
	TaskID      string      `json:"task_id"`
	Type        TaskType    `json:"type"`
	DependsOn   []string    `json:"depends_on,omitempty"`
	TriggerRule TriggerRule `json:"trigger_rule,omitempty"`
	// DeferrableDowngraded marks an airflow_operator that set deferrable=True
	// and that compat.deferrable: synchronous compiled to run in its pod (#2444).
	DeferrableDowngraded bool `json:"deferrable_downgraded,omitempty"`
	// ExternalWait is what an external_wait task waits for (ADR 0103, #2342);
	// set only on that type.
	ExternalWait *ExternalWaitSpec `json:"external_wait,omitempty"`
	// TriggerDagRun is the run a trigger_dag_run task creates (ADR 0103 item
	// 4, #2343); set only on that type.
	TriggerDagRun *TriggerDagRunSpec `json:"trigger_dag_run,omitempty"`
	// ExternalTaskMarker is the DAG and task a clear of this task also
	// clears (ADR 0103 item 6, #2344); set only on a bash task.
	ExternalTaskMarker *ExternalTaskMarkerSpec `json:"external_task_marker,omitempty"`
	// TimeWait is what a time_wait task waits for (ADR 0103 item 8, #2345);
	// set only on that type.
	TimeWait *TimeWaitSpec `json:"time_wait,omitempty"`
	// TimeBranch is what a time_branch task decides on (#2349); set only on
	// that type.
	TimeBranch *TimeBranchSpec `json:"time_branch,omitempty"`
	// Stream names the stream of DAGSpec.Streams a stream task belongs to
	// and its part of the commit protocol (ADR 0126, ADR 0127); set only on
	// that type.
	Stream *TaskStream `json:"stream,omitempty"`
	// TaskGroup is the GroupID of the innermost task group the task was
	// declared in (#2338), empty outside any group. Display only.
	TaskGroup string `json:"task_group,omitempty"`
	// Pool is the named task pool this task draws a slot from (Airflow's `pool`),
	// the cross-DAG concurrency budget admission enforces (ADR 0053 Stage 3). Empty
	// (the default) means the implicit default_pool, so every task is always in a
	// well-defined pool. The pool gate is Pro-only; Lite ignores this field, so a
	// DAG that sets it plans identically on Lite.
	Pool string `json:"pool,omitempty"`
	// PoolSlots is how many slots of its pool the task takes while it is queued
	// or running (Airflow's pool_slots, ADR 0066). Zero means 1, so a DAG that
	// never sets it weighs exactly what it did before. dexaflow.yaml sets it as
	// `size`. Ignored where Pool is (Lite).
	PoolSlots int `json:"pool_slots,omitempty"`
	// MaxActiveTisPerDag caps how many instances of this task may be queued or
	// running at once across every run of the DAG (Airflow's
	// max_active_tis_per_dag, #2428): a non reentrant load runs once at a time
	// without a pool. Zero means unlimited.
	MaxActiveTisPerDag int `json:"max_active_tis_per_dag,omitempty"`
	// MaxActiveTisPerDagrun is Airflow's max_active_tis_per_dagrun: the cap on
	// this task's instances active at once within one run. Each task has one
	// instance per run until dynamic task mapping lands (#376), so it is carried
	// and never binds yet. Zero means unlimited.
	MaxActiveTisPerDagrun int `json:"max_active_tis_per_dagrun,omitempty"`
	// DependsOnPast is Airflow's depends_on_past (#2350): the task starts only
	// once its instance in the previous run of the DAG succeeded or was
	// skipped. The scheduler holds it in none until then; a skip or
	// upstream_failed decision does not wait.
	DependsOnPast bool `json:"depends_on_past,omitempty"`
	// WaitForDownstream is Airflow's wait_for_downstream: DependsOnPast that
	// also waits for the task's direct downstream tasks in the previous run.
	// It implies DependsOnPast.
	WaitForDownstream bool `json:"wait_for_downstream,omitempty"`
	// IgnoreFirstDependsOnPast is Airflow's ignore_first_depends_on_past: a
	// task with no instance in any earlier run starts without waiting.
	IgnoreFirstDependsOnPast bool `json:"ignore_first_depends_on_past,omitempty"`
	Retries                  *int `json:"retries,omitempty"`
	RetryDelaySeconds        *int `json:"retry_delay_seconds,omitempty"`
	// RetryExponentialBackoff is Airflow's retry_exponential_backoff, the
	// multiplier of the retry delay per earlier try (#2454). The parser writes
	// True as 2 and leaves out 0; 0 and 1 keep the delay constant.
	RetryExponentialBackoff float64 `json:"retry_exponential_backoff,omitempty"`
	// MaxRetryDelaySeconds is Airflow's max_retry_delay, the cap of a delay
	// grown by RetryExponentialBackoff.
	MaxRetryDelaySeconds    *int              `json:"max_retry_delay_seconds,omitempty"`
	ExecutionTimeoutSeconds *int              `json:"execution_timeout_seconds,omitempty"`
	ExecutionMode           ExecutionMode     `json:"execution_mode,omitempty"`
	Entrypoint              string            `json:"entrypoint,omitempty"`
	Env                     map[string]string `json:"env,omitempty"`
	// Variables and Connections narrow the DAG's declared secret set to this task
	// (ADR 0045 §Settled #1, ADR 0055). Absent (empty) means the task inherits the
	// DAG-level declaration. Carries the declaration only; delivery is unchanged.
	Variables   []string            `json:"variables,omitempty"`
	Connections []string            `json:"connections,omitempty"`
	Resources   *Resources          `json:"resources,omitempty"`
	Execution   *Execution          `json:"execution,omitempty"`
	XComInput   map[string][]string `json:"xcom_input,omitempty"`
	XComSchema  map[string]any      `json:"xcom_schema,omitempty"`
	// CallArgs carries TaskFlow literal call arguments captured at compile time
	// (#115). The agent serializes the whole map as a single env var
	// LEOFLOW_CALL_ARGS_JSON; the runtime decodes and delivers each value to
	// the user function. XCom upstreams take precedence at runtime over a
	// same-name literal (the deterministic merge owned by leoflow_runtime).
	// Named call_args (not params) to leave the term free for Airflow's
	// DAG-run params semantic (#148).
	CallArgs map[string]any `json:"call_args,omitempty"`
	// Params are a bash or python task's own params (Airflow's task-level
	// params=), captured at compile time (#1843). RunParams layers them over the
	// DAG's param defaults and under the run conf. A captured operator carries
	// its params in OperatorArgs instead.
	Params map[string]any `json:"params,omitempty"`
	// OperatorClass is the dotted Airflow operator/sensor class for an
	// airflow_operator task (ADR 0040), e.g.
	// "airflow.providers.snowflake.operators.snowflake.SQLExecuteQueryOperator".
	OperatorClass string `json:"operator_class,omitempty"`
	// OperatorDisplayName is the name Airflow shows for a task whose type
	// names another class (#2912): a TaskFlow decorator ("@task",
	// "@task.branch", ...) or "EmptyOperator", which runs as a bash no-op.
	// Display only: OperatorName and AirflowClass read it, nothing that runs
	// the task does. A name outside operatorDisplayClasses is ignored.
	OperatorDisplayName string `json:"operator_name,omitempty"`
	// OperatorArgs are the operator's constructor kwargs captured at compile time.
	// The agent serializes them as the env var LEOFLOW_OPERATOR_ARGS; the runtime
	// instantiates the operator with them.
	OperatorArgs map[string]any `json:"operator_args,omitempty"`
	// OnFailureCallback marks that the task declares an Airflow on_failure_callback
	// (#424). The callable itself is not carried (it can't be serialized); the
	// runtime re-imports dag.py and runs it in the task process on failure. The
	// flag lets the agent/UI know a callback will run without importing user code.
	OnFailureCallback bool `json:"on_failure_callback,omitempty"`
	// Branch marks a python task whose successful result decides which of its
	// downstream tasks run (ADR 0064). Nil for every other task.
	Branch *BranchSpec `json:"branch,omitempty"`
	// DoXComPush is Airflow's do_xcom_push (#2996). Nil means true, the
	// default: the parser writes it only when a task sets it false, and then
	// the task's return value is not stored. Read it with PushesReturnValue.
	DoXComPush *bool `json:"do_xcom_push,omitempty"`
	// Bash is what a BashOperator or a @task.bash task does around its
	// command (#2996): the last line of output as the return value, the exit
	// codes that skip, env and cwd. Nil for every other task.
	Bash *BashSpec `json:"bash,omitempty"`
}

// Resources holds Kubernetes-style resource requests and limits for a task.
type Resources struct {
	Requests *ResourceQuantity `json:"requests,omitempty" yaml:"requests,omitempty"`
	Limits   *ResourceQuantity `json:"limits,omitempty" yaml:"limits,omitempty"`
	// Claims lists the ResourceClaims (declared in Execution.ResourceClaims) this
	// task's container consumes: the container half of Dynamic Resource Allocation
	// (DRA, GA in Kubernetes 1.34). Untyped []map[string]any carried verbatim from
	// the DAG spec; the executor round-trips it to []corev1.ResourceClaim. Each
	// entry names a claim (and optionally a specific request within it) that makes
	// an accelerator available inside the container.
	Claims []map[string]any `json:"claims,omitempty" yaml:"claims,omitempty"`
}

// ResourceQuantity expresses CPU, memory, and ephemeral-storage in Kubernetes
// notation.
type ResourceQuantity struct {
	CPU    string `json:"cpu,omitempty" yaml:"cpu,omitempty"`
	Memory string `json:"memory,omitempty" yaml:"memory,omitempty"`
	// EphemeralStorage bounds the node-local scratch (writable layer, emptyDir,
	// logs) a task may use. Setting it keeps a runaway task from filling a shared
	// node's disk and evicting its neighbors under disk pressure (ADR 0054).
	// Kubernetes quantity, e.g. "2Gi".
	EphemeralStorage string `json:"ephemeral_storage,omitempty" yaml:"ephemeral_storage,omitempty"`
}

// Execution carries executor-specific placement and scheduling hints for a task.
// Every field beyond NodeSelector/Tolerations/ServiceAccount is applied only by
// the Kubernetes executor; Lite (subprocess, no pods) ignores them.
type Execution struct {
	NodeSelector    map[string]string `json:"node_selector,omitempty" yaml:"node_selector,omitempty"`
	Tolerations     []map[string]any  `json:"tolerations,omitempty" yaml:"tolerations,omitempty"`
	ServiceAccount  string            `json:"service_account,omitempty" yaml:"service_account,omitempty"`
	ImagePullPolicy string            `json:"image_pull_policy,omitempty" yaml:"image_pull_policy,omitempty"`

	// PriorityClassName ranks this task pod against its neighbors on a shared
	// cluster; the named PriorityClass is a platform-owned, cluster-scoped object,
	// so under genuine contention the scheduler preempts Dexaflow's ETL rather than
	// production services (ADR 0054).
	PriorityClassName string `json:"priority_class_name,omitempty" yaml:"priority_class_name,omitempty"`
	// TerminationGracePeriodSeconds is how long the pod is given to shut down after
	// a delete/preempt before SIGKILL. Nil leaves the cluster default (30s).
	TerminationGracePeriodSeconds *int64 `json:"termination_grace_period_seconds,omitempty" yaml:"termination_grace_period_seconds,omitempty"`
	// RuntimeClassName selects an alternate container runtime (e.g. a sandboxed or
	// GPU runtime) registered as a RuntimeClass. Nil uses the cluster default.
	RuntimeClassName *string `json:"runtime_class_name,omitempty" yaml:"runtime_class_name,omitempty"`
	// TopologySpreadConstraints spread a DAG's task pods across failure domains
	// (zones, nodes). Untyped []map[string]any carried verbatim from the DAG spec;
	// the executor round-trips it to []corev1.TopologySpreadConstraint.
	TopologySpreadConstraints []map[string]any `json:"topology_spread_constraints,omitempty" yaml:"topology_spread_constraints,omitempty"`
	// Affinity pins or repels a task pod relative to nodes and other pods
	// (node/pod affinity and anti-affinity). Untyped map[string]any carried verbatim
	// from the DAG spec; the executor round-trips it to *corev1.Affinity.
	Affinity map[string]any `json:"affinity,omitempty" yaml:"affinity,omitempty"`
	// ResourceClaims declares the pod-level ResourceClaims (Dynamic Resource
	// Allocation, GA in Kubernetes 1.34) an accelerator DAG needs: e.g. a GPU from
	// a claim template. Untyped []map[string]any carried verbatim from the DAG spec;
	// the executor round-trips it to []corev1.PodResourceClaim. A container consumes
	// one by naming it in Resources.Claims.
	ResourceClaims []map[string]any `json:"resource_claims,omitempty" yaml:"resource_claims,omitempty"`
	// Labels and Annotations are operator-declared pod metadata merged onto the task
	// pod. Keys under ReservedMetadataPrefix belong to Dexaflow (the reconciler,
	// terminate path, warm-pool reconciler and token exchange select on them), so
	// Validate refuses them and the executor drops any that still arrive.
	Labels      map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty" yaml:"annotations,omitempty"`
}

// ReservedMetadataPrefix is the label and annotation key prefix Dexaflow owns on
// the pods it creates. Components decide what a pod is from these keys (a task
// attempt's identity, a warm worker and the pool it serves, the owning tenant),
// so a DAG-declared key under it would let a DAG change how its own pod is
// treated.
const ReservedMetadataPrefix = "leoflow.io/"

// IsReservedMetadataKey reports whether a label or annotation key falls under
// ReservedMetadataPrefix and therefore may only be set by Dexaflow itself.
func IsReservedMetadataKey(key string) bool {
	return strings.HasPrefix(key, ReservedMetadataPrefix)
}

// EffectivePoolSlots is the number of pool slots the task takes: its
// PoolSlots, or 1 when unset (ADR 0066).
func (t TaskSpec) EffectivePoolSlots() int {
	if t.PoolSlots < 1 {
		return 1
	}
	return t.PoolSlots
}

// WaitsOnPast reports whether the task waits on its instance in the previous
// run (#2350): it sets depends_on_past, or wait_for_downstream, which implies
// it.
func (t TaskSpec) WaitsOnPast() bool {
	return t.DependsOnPast || t.WaitForDownstream
}

// Validate checks the DAGSpec against the canonical dag.json schema and
// returns a joined error describing every schema violation, or nil when valid.
func (d *DAGSpec) Validate() error {
	// The native inline http_api task type is removed (ADR 0047/0048, #512): it
	// executed an author-supplied request in the control-plane process (an SSRF
	// surface). Reject it with a clear, actionable message: a literal string
	// match (the type constant no longer exists) so a hand-written dag.json is
	// refused at registration. HttpOperator runs in a task pod instead.
	for _, t := range d.Tasks {
		if t.Type == "http_api" {
			return fmt.Errorf("task %q uses the removed task type \"http_api\" (ADR 0047): "+
				"the native inline HTTP executor ran in the control plane and was an SSRF surface. "+
				"Use an HttpOperator, which runs in a task pod (declare connectors: [http])", t.TaskID)
		}
	}
	// Refuse a declared param whose schema is invalid or whose default violates
	// it now, at registration: not on every trigger (fail while the author can
	// see it, matching the resource-quantity philosophy below).
	for name, p := range d.Params {
		if err := validateParamSpec(name, p.Schema, p.Default); err != nil {
			return err
		}
	}
	// A zone the server cannot load would leave the DAG unscheduled with only
	// a log line to say why (#2453); refuse it while the author is looking.
	if _, err := ScheduleLocation(d.ScheduleTZ); err != nil {
		return fmt.Errorf("invalid schedule_timezone: %w", err)
	}
	// Streams are checked before the schema so a refusal names the stream or
	// the task and the field in the words of dexaflow.yaml, not a JSON
	// pointer.
	if err := d.validateStreams(); err != nil {
		return err
	}
	s, err := schemas()
	if err != nil {
		return err
	}
	if err := validateAgainst(s.dag, d); err != nil {
		return err
	}
	for _, check := range []func() error{
		d.validateDagCallbacks,
		d.validateGraph,
		d.validateExternalWaits,
		d.validateTimeWaits,
		d.validateTimeBranches,
		d.validateTriggerDagRuns,
		d.validateExternalTaskMarkers,
		d.validateTaskGroups,
		d.validateExecutionMetadata,
		d.validateTaskPlacement,
		d.validateBranches,
		d.validateBashSpecs,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return d.validateResourceQuantities()
}

// BranchOperatorClasses are the provider operators whose airflow_operator
// task carries a branch of kind branch (#2349): the runtime reads the ids the
// operator's execute chooses.
var BranchOperatorClasses = map[string]bool{
	"airflow.providers.common.sql.operators.sql.BranchSQLOperator": true,
}

// validateBranches refuses the branch shapes the schema cannot express
// (ADR 0064 D3): branch on a task whose decision the runtime never reads (one
// that is neither python nor a branch provider operator), and
// ignore_downstream_trigger_rules on a kind other than short_circuit, where it
// means nothing.
func (d *DAGSpec) validateBranches() error {
	for _, t := range d.Tasks {
		if t.Branch == nil {
			continue
		}
		branchOperator := t.Type == TaskTypeAirflowOperator && BranchOperatorClasses[t.OperatorClass] &&
			t.Branch.Kind == BranchKindBranch
		if t.Type != TaskTypePython && !branchOperator {
			return fmt.Errorf("task %q declares branch on a %s task: branching reads a python task's result, "+
				"so only type python can carry it (@task.branch, BranchPythonOperator, @task.short_circuit, ShortCircuitOperator), "+
				"or an airflow_operator task of BranchSQLOperator with kind branch",
				t.TaskID, t.Type)
		}
		if t.Branch.Kind != BranchKindShortCircuit && t.Branch.IgnoreDownstreamTriggerRules != nil {
			return fmt.Errorf("task %q sets branch.ignore_downstream_trigger_rules with kind %q: "+
				"the option belongs to short_circuit (ShortCircuitOperator) only", t.TaskID, t.Branch.Kind)
		}
	}
	return nil
}

// validateExecutionMetadata rejects a task whose execution.labels or
// execution.annotations declare a key under ReservedMetadataPrefix. The executor
// drops such keys at pod build regardless (that is the guarantee); refusing them
// here tells the author at compile/registration time instead of leaving the key
// silently missing from the pod. The lexically smallest offending key is reported
// so the error is the same on every run.
func (d *DAGSpec) validateExecutionMetadata() error {
	for _, t := range d.Tasks {
		if t.Execution == nil {
			continue
		}
		for _, m := range []struct {
			field string
			keys  map[string]string
		}{
			{"labels", t.Execution.Labels},
			{"annotations", t.Execution.Annotations},
		} {
			if key, ok := firstReservedKey(m.keys); ok {
				return fmt.Errorf(
					"task %q declares execution.%s key %q, but the %q prefix is reserved for Dexaflow's own pod metadata. "+
						"Use a key under your own prefix (e.g. \"example.com/%s\") or no prefix",
					t.TaskID, m.field, key, ReservedMetadataPrefix, strings.TrimPrefix(key, ReservedMetadataPrefix))
			}
		}
	}
	return nil
}

// firstReservedKey returns the lexically smallest key of m under
// ReservedMetadataPrefix, and whether there is one.
func firstReservedKey(m map[string]string) (string, bool) {
	first, found := "", false
	for k := range m {
		if IsReservedMetadataKey(k) && (!found || k < first) {
			first, found = k, true
		}
	}
	return first, found
}

// validateResourceQuantities rejects a CPU or memory value Kubernetes cannot
// parse. The schema types these as strings: a JSON Schema cannot express the
// quantity grammar, so without this they pass validation and are dropped at pod
// build (executor.quantities keeps only what ParseQuantity accepts).
//
// Dropping is the dangerous outcome, not the parse failure: a task declaring
// `memory: 2GB` got a pod with NO memory limit, which is the opposite of what it
// asked for, on a shared node, silently. And `2GB` is the plausible typo: it is
// how memory is written everywhere except Kubernetes, which wants `2Gi` or `2G`.
//
// Checked here so `dexaflow compile` fails while the author is still looking at
// it, rather than at registration or, worse, at dispatch.
func (d *DAGSpec) validateResourceQuantities() error {
	for _, t := range d.Tasks {
		if t.Resources == nil {
			continue
		}
		for _, q := range []struct {
			field string
			val   *ResourceQuantity
		}{
			{"requests", t.Resources.Requests},
			{"limits", t.Resources.Limits},
		} {
			if q.val == nil {
				continue
			}
			for _, f := range []struct{ name, value string }{
				{"cpu", q.val.CPU},
				{"memory", q.val.Memory},
				{"ephemeral-storage", q.val.EphemeralStorage},
			} {
				if f.value == "" {
					continue
				}
				if _, err := resource.ParseQuantity(f.value); err != nil {
					return fmt.Errorf(
						"task %q declares resources.%s.%s = %q, which is not a valid Kubernetes quantity: %w. "+
							"Use Kubernetes notation: CPU as cores or millicores (\"2\", \"500m\"), memory with a binary or decimal suffix (\"2Gi\", \"2G\", \"512Mi\"). "+
							"Note \"2GB\" is not valid; Kubernetes spells it \"2Gi\" (1024-based) or \"2G\" (1000-based)",
						t.TaskID, q.field, f.name, f.value, err)
				}
			}
		}
	}
	return nil
}

// validateTaskPlacement validates structured Kubernetes placement fields
// (tolerations, affinity, topologySpreadConstraints, resourceClaims) on each task,
// failing loud at registration rather than silently dropping malformed entries
// at pod build (#628).
func (d *DAGSpec) validateTaskPlacement() error {
	for _, t := range d.Tasks {
		if t.Execution != nil {
			if idx, err := decodeStrictSlice[corev1.Toleration](t.Execution.Tolerations); err != nil {
				return fmt.Errorf("task %q declares invalid execution.tolerations[%d]: %w", t.TaskID, idx, err)
			}
			if len(t.Execution.Affinity) > 0 {
				if err := decodeStrict[corev1.Affinity](t.Execution.Affinity); err != nil {
					return fmt.Errorf("task %q declares invalid execution.affinity: %w", t.TaskID, err)
				}
			}
			if idx, err := decodeStrictSlice[corev1.TopologySpreadConstraint](t.Execution.TopologySpreadConstraints); err != nil {
				return fmt.Errorf("task %q declares invalid execution.topology_spread_constraints[%d]: %w", t.TaskID, idx, err)
			}
			if idx, err := decodeStrictSlice[corev1.PodResourceClaim](t.Execution.ResourceClaims); err != nil {
				return fmt.Errorf("task %q declares invalid execution.resource_claims[%d]: %w", t.TaskID, idx, err)
			}
		}
		if t.Resources != nil {
			if idx, err := decodeStrictSlice[corev1.ResourceClaim](t.Resources.Claims); err != nil {
				return fmt.Errorf("task %q declares invalid resources.claims[%d]: %w", t.TaskID, idx, err)
			}
		}
	}
	return nil
}

// decodeStrict decodes an untyped map into a typed Kubernetes struct T,
// disallowing unknown fields so that typos fail loud at registration time.
func decodeStrict[T any](m map[string]any) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var out T
	return dec.Decode(&out)
}

// decodeStrictSlice decodes each element of a slice of untyped maps into T,
// returning the index and error on the first malformed entry.
func decodeStrictSlice[T any](slice []map[string]any) (int, error) {
	for i, m := range slice {
		if err := decodeStrict[T](m); err != nil {
			return i, err
		}
	}
	return -1, nil
}
