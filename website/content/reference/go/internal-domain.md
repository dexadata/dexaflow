---
title: "internal/domain"
linkTitle: "internal/domain"
weight: 1
---

```go
import "github.com/dexadata/dexaflow/internal/domain"
```

Package domain defines the core Dexaflow types \(DAG, Task, project config\) and validates them against the canonical JSON Schemas in docs/api.

## Index

- [Constants](<#constants>)
- [Variables](<#variables>)
- [func CheckCopySource\(field, src string\) error](<#CheckCopySource>)
- [func CheckDockerfileWord\(field, v string\) error](<#CheckDockerfileWord>)
- [func CheckEngineTasks\(enabled bool, d \*DAGSpec\) error](<#CheckEngineTasks>)
- [func CheckImageReference\(field, v string\) error](<#CheckImageReference>)
- [func CheckRegistryPrefix\(field, v string\) error](<#CheckRegistryPrefix>)
- [func CheckRunArgument\(field, w string\) error](<#CheckRunArgument>)
- [func CheckScheduleInterval\(spec DAGSpec, minSeconds int\) error](<#CheckScheduleInterval>)
- [func CheckSourceMode\(modeImage string, spec \*DAGSpec\) error](<#CheckSourceMode>)
- [func CheckSourceModeSize\(dagID, source string\) error](<#CheckSourceModeSize>)
- [func CheckTaskPoolSlots\(spec DAGSpec, maxSlots int\) error](<#CheckTaskPoolSlots>)
- [func ClientMessageOr\(err error, fallback string\) string](<#ClientMessageOr>)
- [func DAGSchemaJSON\(\) \[\]byte](<#DAGSchemaJSON>)
- [func IsCronlessSchedule\(expr string\) bool](<#IsCronlessSchedule>)
- [func IsDigestPinned\(image string\) bool](<#IsDigestPinned>)
- [func IsOnceSchedule\(expr string\) bool](<#IsOnceSchedule>)
- [func IsReservedMetadataKey\(key string\) bool](<#IsReservedMetadataKey>)
- [func LegacyOperatorName\(stored string\) string](<#LegacyOperatorName>)
- [func LiteDagDirName\(dagID string\) string](<#LiteDagDirName>)
- [func Marked\(before, after DAGSpec\) \[\]string](<#Marked>)
- [func MinScheduleInterval\(expr string\) \(time.Duration, bool\)](<#MinScheduleInterval>)
- [func NewTenantSchemaCompiler\(\) \*jsonschema.Compiler](<#NewTenantSchemaCompiler>)
- [func NormalizeStartDate\(v string\) \(string, error\)](<#NormalizeStartDate>)
- [func ParseCron\(expr string\) \(cron.Schedule, error\)](<#ParseCron>)
- [func ParseCronIn\(expr, tz string\) \(cron.Schedule, error\)](<#ParseCronIn>)
- [func Safef\(class error, format string, a ...any\) error](<#Safef>)
- [func ScheduleLocation\(tz string\) \(\*time.Location, error\)](<#ScheduleLocation>)
- [func SourceModeApplies\(modeImage, image string, hasSource bool, previous ...string\) bool](<#SourceModeApplies>)
- [func SupportedPythonVersions\(\) \(\[\]string, error\)](<#SupportedPythonVersions>)
- [func TenantSchemaURL\(name string\) string](<#TenantSchemaURL>)
- [func ValidPostgresTable\(t string\) bool](<#ValidPostgresTable>)
- [func ValidStreamTable\(t string\) bool](<#ValidStreamTable>)
- [func ValidateRunID\(v string\) error](<#ValidateRunID>)
- [type AlertRule](<#AlertRule>)
- [type AlertsConfig](<#AlertsConfig>)
- [type AuditLogEntry](<#AuditLogEntry>)
- [type AuditLogFilter](<#AuditLogFilter>)
- [type BashSpec](<#BashSpec>)
  - [func \(b \*BashSpec\) Skips\(code int\) bool](<#BashSpec.Skips>)
- [type BranchDecision](<#BranchDecision>)
  - [func \(d BranchDecision\) Follows\(taskID string\) bool](<#BranchDecision.Follows>)
- [type BranchKind](<#BranchKind>)
- [type BranchSpec](<#BranchSpec>)
  - [func BranchSpecOf\(t TaskSpec\) \(spec BranchSpec, ok bool\)](<#BranchSpecOf>)
  - [func \(b BranchSpec\) IgnoresDownstreamTriggerRules\(\) bool](<#BranchSpec.IgnoresDownstreamTriggerRules>)
- [type BuildConfig](<#BuildConfig>)
  - [func \(b \*BuildConfig\) LocalOnly\(\) string](<#BuildConfig.LocalOnly>)
- [type BuildInfo](<#BuildInfo>)
  - [func \(b BuildInfo\) IsZero\(\) bool](<#BuildInfo.IsZero>)
  - [func \(b BuildInfo\) Sanitized\(\) BuildInfo](<#BuildInfo.Sanitized>)
  - [func \(b BuildInfo\) Validate\(\) error](<#BuildInfo.Validate>)
- [type BuildKitConfig](<#BuildKitConfig>)
  - [func \(b BuildKitConfig\) Selector\(\) string](<#BuildKitConfig.Selector>)
- [type BuildSecret](<#BuildSecret>)
- [type CIOIDCDefaults](<#CIOIDCDefaults>)
- [type CIOIDCIssuer](<#CIOIDCIssuer>)
- [type CalendarBucket](<#CalendarBucket>)
- [type CalendarRange](<#CalendarRange>)
- [type CallbacksConfig](<#CallbacksConfig>)
  - [func \(c \*CallbacksConfig\) Scope\(\) \(\*DagCallbackScope, error\)](<#CallbacksConfig.Scope>)
- [type ClearOptions](<#ClearOptions>)
- [type ClearVersionKept](<#ClearVersionKept>)
- [type CloudBuildConfig](<#CloudBuildConfig>)
- [type CompatConfig](<#CompatConfig>)
- [type ConfigDefaults](<#ConfigDefaults>)
- [type Connection](<#Connection>)
- [type ConnectionPatch](<#ConnectionPatch>)
- [type CrossDagDependency](<#CrossDagDependency>)
- [type CurrentVersionChange](<#CurrentVersionChange>)
- [type CurrentVersionMovedError](<#CurrentVersionMovedError>)
  - [func \(e \*CurrentVersionMovedError\) Error\(\) string](<#CurrentVersionMovedError.Error>)
  - [func \(e \*CurrentVersionMovedError\) Unwrap\(\) error](<#CurrentVersionMovedError.Unwrap>)
- [type DAG](<#DAG>)
- [type DAGConfig](<#DAGConfig>)
- [type DAGSpec](<#DAGSpec>)
  - [func \(d \*DAGSpec\) CallbackStartWithin\(\) time.Duration](<#DAGSpec.CallbackStartWithin>)
  - [func \(d \*DAGSpec\) CallbackTask\(\) TaskSpec](<#DAGSpec.CallbackTask>)
  - [func \(d \*DAGSpec\) CallbackTimeoutSeconds\(\) int](<#DAGSpec.CallbackTimeoutSeconds>)
  - [func \(d \*DAGSpec\) CanonicalHash\(\) \(string, error\)](<#DAGSpec.CanonicalHash>)
  - [func \(d \*DAGSpec\) ClearServerStamps\(\)](<#DAGSpec.ClearServerStamps>)
  - [func \(d \*DAGSpec\) DeclaresCallback\(kind string\) bool](<#DAGSpec.DeclaresCallback>)
  - [func \(d \*DAGSpec\) HasEngineTasks\(\) bool](<#DAGSpec.HasEngineTasks>)
  - [func \(d \*DAGSpec\) ParamNames\(\) \[\]string](<#DAGSpec.ParamNames>)
  - [func \(d DAGSpec\) RunParams\(task TaskSpec, conf json.RawMessage\) \(json.RawMessage, error\)](<#DAGSpec.RunParams>)
  - [func \(d \*DAGSpec\) SecretReach\(kind, policy string\) SecretReach](<#DAGSpec.SecretReach>)
  - [func \(d \*DAGSpec\) TaskGroupLeaves\(\) map\[string\]\[\]string](<#DAGSpec.TaskGroupLeaves>)
  - [func \(d \*DAGSpec\) TaskGroupRoots\(\) map\[string\]\[\]string](<#DAGSpec.TaskGroupRoots>)
  - [func \(d \*DAGSpec\) TaskStreamJSON\(t TaskSpec\) \(\[\]byte, error\)](<#DAGSpec.TaskStreamJSON>)
  - [func \(d \*DAGSpec\) Validate\(\) error](<#DAGSpec.Validate>)
  - [func \(d \*DAGSpec\) ValidateSchedule\(\) error](<#DAGSpec.ValidateSchedule>)
- [type DagCallbackScope](<#DagCallbackScope>)
- [type DagCallbackTry](<#DagCallbackTry>)
- [type DagFilter](<#DagFilter>)
- [type DagPromotion](<#DagPromotion>)
- [type DagRegistered](<#DagRegistered>)
- [type DagRegistration](<#DagRegistration>)
- [type DagRun](<#DagRun>)
- [type DagRunFilter](<#DagRunFilter>)
- [type DagRunState](<#DagRunState>)
  - [func \(s DagRunState\) IsTerminal\(\) bool](<#DagRunState.IsTerminal>)
  - [func \(s DagRunState\) Valid\(\) bool](<#DagRunState.Valid>)
- [type DagSetCurrent](<#DagSetCurrent>)
- [type DagStats](<#DagStats>)
- [type DagVersion](<#DagVersion>)
- [type DagVersionSelector](<#DagVersionSelector>)
- [type DbtConfig](<#DbtConfig>)
  - [func \(c DbtConfig\) ResumesRetries\(\) bool](<#DbtConfig.ResumesRetries>)
- [type DbtManifestInfo](<#DbtManifestInfo>)
- [type DefaultArgs](<#DefaultArgs>)
- [type DefaultLimits](<#DefaultLimits>)
  - [func ParseDefaultLimits\(cpu, memory string\) \(\*DefaultLimits, error\)](<#ParseDefaultLimits>)
  - [func \(l \*DefaultLimits\) Apply\(r Resources\) Resources](<#DefaultLimits.Apply>)
  - [func \(l \*DefaultLimits\) WarmEligible\(t TaskSpec\) bool](<#DefaultLimits.WarmEligible>)
  - [func \(l \*DefaultLimits\) WarmResources\(\) \*Resources](<#DefaultLimits.WarmResources>)
- [type DefaultResources](<#DefaultResources>)
  - [func \(d \*DefaultResources\) AsResources\(\) \*Resources](<#DefaultResources.AsResources>)
- [type DeployDefaults](<#DeployDefaults>)
  - [func \(d DeployDefaults\) IsEmpty\(\) bool](<#DeployDefaults.IsEmpty>)
  - [func \(d DeployDefaults\) Validate\(prefix string\) error](<#DeployDefaults.Validate>)
- [type DexaflowConfig](<#DexaflowConfig>)
  - [func \(c \*DexaflowConfig\) ApplyDefaults\(\)](<#DexaflowConfig.ApplyDefaults>)
  - [func \(c \*DexaflowConfig\) BakedFileAllowed\(rel string\) bool](<#DexaflowConfig.BakedFileAllowed>)
  - [func \(c \*DexaflowConfig\) StreamNames\(\) \[\]string](<#DexaflowConfig.StreamNames>)
  - [func \(c \*DexaflowConfig\) Validate\(\) error](<#DexaflowConfig.Validate>)
  - [func \(c \*DexaflowConfig\) ValidateAllowBakedFiles\(\) error](<#DexaflowConfig.ValidateAllowBakedFiles>)
  - [func \(c \*DexaflowConfig\) ValidateDockerfileValues\(\) error](<#DexaflowConfig.ValidateDockerfileValues>)
- [type DigestRequirement](<#DigestRequirement>)
  - [func ParseDigestRequirement\(s string\) \(DigestRequirement, error\)](<#ParseDigestRequirement>)
  - [func \(r DigestRequirement\) Active\(\) bool](<#DigestRequirement.Active>)
  - [func \(r DigestRequirement\) CheckCurrentImage\(image string\) \(warning string, err error\)](<#DigestRequirement.CheckCurrentImage>)
  - [func \(r DigestRequirement\) CheckImage\(image string\) \(warning string, err error\)](<#DigestRequirement.CheckImage>)
- [type Execution](<#Execution>)
- [type ExecutionMode](<#ExecutionMode>)
- [type ExecutionPolicy](<#ExecutionPolicy>)
  - [func DenyAllExecutionPolicy\(\) \*ExecutionPolicy](<#DenyAllExecutionPolicy>)
  - [func ParseExecutionPolicy\(c ExecutionPolicyConfig\) \(\*ExecutionPolicy, error\)](<#ParseExecutionPolicy>)
  - [func \(p \*ExecutionPolicy\) CheckImage\(image string\) error](<#ExecutionPolicy.CheckImage>)
  - [func \(p \*ExecutionPolicy\) CheckLabels\(labels map\[string\]string\) error](<#ExecutionPolicy.CheckLabels>)
  - [func \(p \*ExecutionPolicy\) CheckPriorityClass\(pc string\) error](<#ExecutionPolicy.CheckPriorityClass>)
  - [func \(p \*ExecutionPolicy\) CheckServiceAccount\(sa string\) error](<#ExecutionPolicy.CheckServiceAccount>)
  - [func \(p \*ExecutionPolicy\) CheckSpec\(spec \*DAGSpec\) error](<#ExecutionPolicy.CheckSpec>)
  - [func \(p \*ExecutionPolicy\) CheckTask\(t TaskSpec\) error](<#ExecutionPolicy.CheckTask>)
  - [func \(p \*ExecutionPolicy\) ForTenant\(tenant string\) \*ExecutionPolicy](<#ExecutionPolicy.ForTenant>)
  - [func \(p \*ExecutionPolicy\) HasTenants\(\) bool](<#ExecutionPolicy.HasTenants>)
  - [func \(p \*ExecutionPolicy\) TenantKeys\(\) \[\]string](<#ExecutionPolicy.TenantKeys>)
- [type ExecutionPolicyConfig](<#ExecutionPolicyConfig>)
- [type ExternalTaskMarkerSpec](<#ExternalTaskMarkerSpec>)
  - [func \(m ExternalTaskMarkerSpec\) Depth\(\) int](<#ExternalTaskMarkerSpec.Depth>)
- [type ExternalWaitSpec](<#ExternalWaitSpec>)
  - [func \(w \*ExternalWaitSpec\) Allowed\(\) \[\]string](<#ExternalWaitSpec.Allowed>)
  - [func \(w \*ExternalWaitSpec\) PokeInterval\(\) time.Duration](<#ExternalWaitSpec.PokeInterval>)
  - [func \(w \*ExternalWaitSpec\) TargetLogicalDate\(own time.Time\) time.Time](<#ExternalWaitSpec.TargetLogicalDate>)
  - [func \(w \*ExternalWaitSpec\) Timeout\(\) time.Duration](<#ExternalWaitSpec.Timeout>)
- [type HistoricalMetrics](<#HistoricalMetrics>)
- [type ImportError](<#ImportError>)
- [type PackageIndex](<#PackageIndex>)
  - [func \(p \*PackageIndex\) IndexURL\(lookup func\(string\) \(string, bool\)\) \(string, error\)](<#PackageIndex.IndexURL>)
- [type PageCursor](<#PageCursor>)
- [type ParamSpec](<#ParamSpec>)
- [type Pool](<#Pool>)
- [type PoolUsage](<#PoolUsage>)
- [type PythonDeprecation](<#PythonDeprecation>)
  - [func DeprecatedPythonVersion\(v string\) \(PythonDeprecation, bool\)](<#DeprecatedPythonVersion>)
  - [func RetiredPythonVersion\(v string\) \(PythonDeprecation, bool\)](<#RetiredPythonVersion>)
- [type RegistryConfig](<#RegistryConfig>)
- [type RemoteBuilderConfig](<#RemoteBuilderConfig>)
  - [func \(r \*RemoteBuilderConfig\) Validate\(prefix string\) error](<#RemoteBuilderConfig.Validate>)
- [type ResourceQuantity](<#ResourceQuantity>)
- [type ResourceUnit](<#ResourceUnit>)
  - [func ParseResourceUnit\(c ResourceUnitConfig\) \(\*ResourceUnit, error\)](<#ParseResourceUnit>)
  - [func \(u \*ResourceUnit\) Apply\(t TaskSpec\) \*Resources](<#ResourceUnit.Apply>)
  - [func \(u \*ResourceUnit\) Check\(t TaskSpec\) \(warned, refused error\)](<#ResourceUnit.Check>)
  - [func \(u \*ResourceUnit\) CheckSpec\(d \*DAGSpec\) \(warned \[\]error, refused error\)](<#ResourceUnit.CheckSpec>)
  - [func \(u \*ResourceUnit\) WarmEligible\(t TaskSpec\) bool](<#ResourceUnit.WarmEligible>)
  - [func \(u \*ResourceUnit\) WarmResources\(\) \*Resources](<#ResourceUnit.WarmResources>)
- [type ResourceUnitConfig](<#ResourceUnitConfig>)
- [type Resources](<#Resources>)
- [type RunTaskInstance](<#RunTaskInstance>)
- [type SafeError](<#SafeError>)
  - [func \(e \*SafeError\) ClientMessage\(\) string](<#SafeError.ClientMessage>)
  - [func \(e \*SafeError\) Error\(\) string](<#SafeError.Error>)
  - [func \(e \*SafeError\) Unwrap\(\) error](<#SafeError.Unwrap>)
- [type SecretReach](<#SecretReach>)
- [type SecretUseGate](<#SecretUseGate>)
  - [func \(g SecretUseGate\) Check\(current \*DAGSpec, target DAGSpec\) error](<#SecretUseGate.Check>)
  - [func \(g SecretUseGate\) Open\(\) bool](<#SecretUseGate.Open>)
  - [func \(g SecretUseGate\) Stamp\(current \*DAGSpec, next \*DAGSpec\) error](<#SecretUseGate.Stamp>)
- [type SourcePackage](<#SourcePackage>)
- [type StagingConfig](<#StagingConfig>)
- [type StagingVolumeState](<#StagingVolumeState>)
- [type StreamCatalog](<#StreamCatalog>)
- [type StreamCatalogConfig](<#StreamCatalogConfig>)
- [type StreamConfig](<#StreamConfig>)
  - [func \(s \*StreamConfig\) MergeKey\(\) \[\]string](<#StreamConfig.MergeKey>)
- [type StreamFormat](<#StreamFormat>)
- [type StreamMode](<#StreamMode>)
- [type StreamOnBadValue](<#StreamOnBadValue>)
- [type StreamPartitionBy](<#StreamPartitionBy>)
- [type StreamRole](<#StreamRole>)
- [type StreamSchemaChange](<#StreamSchemaChange>)
- [type StreamSink](<#StreamSink>)
- [type StreamSinkConfig](<#StreamSinkConfig>)
- [type StreamSource](<#StreamSource>)
- [type StreamSourceConfig](<#StreamSourceConfig>)
- [type StreamSpec](<#StreamSpec>)
  - [func \(s \*StreamSpec\) ConnIDs\(\) \[\]string](<#StreamSpec.ConnIDs>)
  - [func \(s \*StreamSpec\) DataTaskCount\(\) int](<#StreamSpec.DataTaskCount>)
- [type StreamTransform](<#StreamTransform>)
- [type StreamTransformConfig](<#StreamTransformConfig>)
- [type StreamUnknownTypes](<#StreamUnknownTypes>)
- [type SuspensionMode](<#SuspensionMode>)
  - [func \(m SuspensionMode\) HoldsDispatch\(\) bool](<#SuspensionMode.HoldsDispatch>)
- [type TaskConfig](<#TaskConfig>)
- [type TaskGroupSpec](<#TaskGroupSpec>)
- [type TaskInstance](<#TaskInstance>)
- [type TaskInstanceFilter](<#TaskInstanceFilter>)
- [type TaskOutcomeMetrics](<#TaskOutcomeMetrics>)
  - [func \(m TaskOutcomeMetrics\) Equal\(o TaskOutcomeMetrics\) bool](<#TaskOutcomeMetrics.Equal>)
  - [func \(m TaskOutcomeMetrics\) IsZero\(\) bool](<#TaskOutcomeMetrics.IsZero>)
  - [func \(m TaskOutcomeMetrics\) Validate\(\) error](<#TaskOutcomeMetrics.Validate>)
- [type TaskSpec](<#TaskSpec>)
  - [func \(t TaskSpec\) AirflowClass\(\) \(module, class string\)](<#TaskSpec.AirflowClass>)
  - [func \(t TaskSpec\) EffectivePoolSlots\(\) int](<#TaskSpec.EffectivePoolSlots>)
  - [func \(t TaskSpec\) IsEngineTask\(\) bool](<#TaskSpec.IsEngineTask>)
  - [func \(t TaskSpec\) OperatorName\(\) string](<#TaskSpec.OperatorName>)
  - [func \(t TaskSpec\) PushesReturnValue\(\) bool](<#TaskSpec.PushesReturnValue>)
  - [func \(t TaskSpec\) WaitsOnPast\(\) bool](<#TaskSpec.WaitsOnPast>)
- [type TaskState](<#TaskState>)
  - [func \(s TaskState\) IsTerminal\(\) bool](<#TaskState.IsTerminal>)
- [type TaskStateEntry](<#TaskStateEntry>)
- [type TaskStream](<#TaskStream>)
- [type TaskType](<#TaskType>)
- [type TenancyMode](<#TenancyMode>)
  - [func ParseTenancyMode\(s string\) \(TenancyMode, error\)](<#ParseTenancyMode>)
- [type TenantExecutionAllowlist](<#TenantExecutionAllowlist>)
- [type TenantLimits](<#TenantLimits>)
- [type TenantLimitsUpdate](<#TenantLimitsUpdate>)
  - [func \(u TenantLimitsUpdate\) IsZero\(\) bool](<#TenantLimitsUpdate.IsZero>)
- [type TenantSuspension](<#TenantSuspension>)
  - [func \(s TenantSuspension\) Active\(\) bool](<#TenantSuspension.Active>)
  - [func \(s TenantSuspension\) RefusalError\(\) error](<#TenantSuspension.RefusalError>)
  - [func \(s TenantSuspension\) Validate\(\) error](<#TenantSuspension.Validate>)
- [type TimeBranchKind](<#TimeBranchKind>)
- [type TimeBranchSpec](<#TimeBranchSpec>)
  - [func \(b \*TimeBranchSpec\) Follow\(ref time.Time\) \(\[\]string, error\)](<#TimeBranchSpec.Follow>)
- [type TimeWaitKind](<#TimeWaitKind>)
- [type TimeWaitSpec](<#TimeWaitSpec>)
  - [func \(w \*TimeWaitSpec\) Target\(start, base time.Time\) \(time.Time, error\)](<#TimeWaitSpec.Target>)
  - [func \(w \*TimeWaitSpec\) Timeout\(\) \(time.Duration, bool\)](<#TimeWaitSpec.Timeout>)
- [type TriggerDagRunSpec](<#TriggerDagRunSpec>)
  - [func \(s \*TriggerDagRunSpec\) Allowed\(\) \[\]string](<#TriggerDagRunSpec.Allowed>)
  - [func \(s \*TriggerDagRunSpec\) Failed\(\) \[\]string](<#TriggerDagRunSpec.Failed>)
  - [func \(s \*TriggerDagRunSpec\) FixedLogicalDate\(\) \(t time.Time, ok bool\)](<#TriggerDagRunSpec.FixedLogicalDate>)
  - [func \(s \*TriggerDagRunSpec\) PokeInterval\(\) time.Duration](<#TriggerDagRunSpec.PokeInterval>)
- [type TriggerRule](<#TriggerRule>)
- [type UnitMisfitError](<#UnitMisfitError>)
  - [func \(e \*UnitMisfitError\) Error\(\) string](<#UnitMisfitError.Error>)
- [type UsageCursor](<#UsageCursor>)
  - [func \(c UsageCursor\) Before\(o UsageCursor\) bool](<#UsageCursor.Before>)
- [type UsageEvent](<#UsageEvent>)
- [type UsagePage](<#UsagePage>)
- [type User](<#User>)
- [type UserChange](<#UserChange>)
- [type Variable](<#Variable>)
- [type VariablePatch](<#VariablePatch>)
- [type WarmPolicy](<#WarmPolicy>)
  - [func \(p WarmPolicy\) DedicatedReason\(v WarmVersion, t TaskSpec\) string](<#WarmPolicy.DedicatedReason>)
  - [func \(p WarmPolicy\) HasWarmTask\(tasks \[\]TaskSpec\) bool](<#WarmPolicy.HasWarmTask>)
  - [func \(p WarmPolicy\) VersionReason\(v WarmVersion\) string](<#WarmPolicy.VersionReason>)
- [type WarmPoolDefaults](<#WarmPoolDefaults>)
  - [func \(w \*WarmPoolDefaults\) EffectiveMinIdle\(dagMinIdle int\) int](<#WarmPoolDefaults.EffectiveMinIdle>)
- [type WarmVersion](<#WarmVersion>)
- [type XComEntryMeta](<#XComEntryMeta>)
- [type XComListEntry](<#XComListEntry>)
- [type XComListFilter](<#XComListFilter>)


## Constants

<a name="CompatDeferrableRefuse"></a>Values of CompatConfig.Deferrable.

```go
const (
    // CompatDeferrableRefuse refuses deferrable=True at compile, the default.
    CompatDeferrableRefuse = "refuse"
    // CompatDeferrableSynchronous compiles deferrable=True as the synchronous
    // form: deferrable=False in the pod, and mode="reschedule" for a sensor.
    CompatDeferrableSynchronous = "synchronous"
)
```

<a name="DagCallbackOnFailure"></a>The DAG\-level callbacks a spec may declare in dag\_callbacks \(ADR 0113\).

```go
const (
    // DagCallbackOnFailure is Airflow's DAG-level on_failure_callback.
    DagCallbackOnFailure = "on_failure"
    // DagCallbackOnSuccess is Airflow's DAG-level on_success_callback.
    DagCallbackOnSuccess = "on_success"
)
```

<a name="ExecutionPolicyAllFields"></a>Keywords of executor.defaults.execution\_allowlist.fields.

```go
const (
    // ExecutionPolicyAllFields allows every governed field (the default).
    ExecutionPolicyAllFields = "*"
    // ExecutionPolicyNoFields allows none of them. It exists because an empty
    // environment variable cannot express an empty list.
    ExecutionPolicyNoFields = "none"
)
```

<a name="DefaultExternalWaitPokeInterval"></a>Defaults of ExternalTaskSensor that dag.json leaves out \(BaseSensorOperator's poke\_interval and timeout\).

```go
const (
    DefaultExternalWaitPokeInterval = 60 * time.Second
    DefaultExternalWaitTimeout      = 7 * 24 * time.Hour
    // MinExternalWaitPokeInterval floors poke_interval: a wait also wakes
    // on the tick its target settles, so a shorter interval only adds reads.
    MinExternalWaitPokeInterval = 30 * time.Second
    // MaxExternalWaitSeconds bounds timeout, poke_interval and
    // execution_delta (ten years), far from a time.Duration overflow.
    MaxExternalWaitSeconds = 10 * 365 * 24 * 60 * 60
    // MaxExternalWaitTaskIDs bounds external_task_ids.
    MaxExternalWaitTaskIDs = 100
)
```

<a name="UnitEnforceRefuse"></a>Enforcement modes of executor.unit.enforce \(ADR 0066 §3\).

```go
const (
    // UnitEnforceRefuse refuses a task that does not fit its size: registration
    // fails and a DAG registered earlier fails at dispatch. The default.
    UnitEnforceRefuse = "refuse"
    // UnitEnforceWarn accepts such a task and runs it with its own resources,
    // logging and counting it, so an operator can roll a unit out without
    // failing tasks first.
    UnitEnforceWarn = "warn"
)
```

<a name="SecretKindVariables"></a>Secret kinds, as the scoping policy and the use permissions name them.

```go
const (
    SecretKindVariables   = "variables"
    SecretKindConnections = "connections"
)
```

<a name="DefaultTimeWaitTimeout"></a>

```go
const (
    // DefaultTimeWaitTimeout is BaseSensorOperator's timeout (seven days).
    DefaultTimeWaitTimeout = 7 * 24 * time.Hour
    // MaxTimeWaitSeconds bounds Seconds and TimeoutSeconds (ten years), far
    // from a time.Duration overflow.
    MaxTimeWaitSeconds = 10 * 365 * 24 * 60 * 60
)
```

<a name="DefaultTriggerPokeInterval"></a>Defaults and bounds of a trigger\_dag\_run task.

```go
const (
    // DefaultTriggerPokeInterval is TriggerDagRunOperator's poke_interval.
    DefaultTriggerPokeInterval = 60 * time.Second
    // MaxTriggerConfBytes bounds the conf a task passes to the run it creates.
    MaxTriggerConfBytes = 64 << 10
)
```

<a name="ExecutionModeWarm"></a>The execution modes of a task attempt: on a warm worker of its DAG version \(ADR 0058\) or on a dedicated pod of its own \(ADR 0002\).

```go
const (
    ExecutionModeWarm      = "warm"
    ExecutionModeDedicated = "dedicated"
)
```

<a name="DedicatedWarmPoolsOff"></a>The reasons a whole DAG version runs on dedicated pods, whatever its tasks declare.

```go
const (
    // DedicatedWarmPoolsOff: execution.warm_pools_enabled is off, the default.
    DedicatedWarmPoolsOff = "warm pools off"
    // DedicatedStaging: a warm worker carries no per-run /staging volume
    // (ADR 0058 D5).
    DedicatedStaging = "staging enabled"
    // DedicatedSourceMode: a warm pod is built before its task is known, so
    // it cannot carry the task's dag.py in its pod spec (ADR 0067 §3), and
    // execution.source_mode.warm_pools, which delivers it with each
    // assignment instead (ADR 0095), is off.
    DedicatedSourceMode = "source mode"
    // DedicatedSourcePackage: a source package is extracted by the agent of a
    // dedicated pod as it starts, and warm workers do not receive packages
    // (ADR 0125).
    DedicatedSourcePackage = "source package"
)
```

<a name="DagCallbackTaskID"></a>DagCallbackTaskID is the task id of the callback attempt: the task instance that runs a DAG's on\_failure\_callback or on\_success\_callback once its run settles \(ADR 0113\). It is reserved, so no task of a DAG may use it.

```go
const DagCallbackTaskID = "__dag_callback__"
```

<a name="DefaultBuildKitPodSelector"></a>DefaultBuildKitPodSelector selects the pod of the chart's builder when BuildKitConfig.PodSelector is empty.

```go
const DefaultBuildKitPodSelector = "app.kubernetes.io/component=builder"
```

<a name="DefaultCallbackStartWithin"></a>DefaultCallbackStartWithin is how long a callback attempt may wait to start after its claim before it is failed, when callbacks.start\_within is unset.

```go
const DefaultCallbackStartWithin = 30 * time.Minute
```

<a name="DefaultCallbackTimeout"></a>DefaultCallbackTimeout is the callback attempt's execution timeout when callbacks.timeout is unset.

```go
const DefaultCallbackTimeout = 10 * time.Minute
```

<a name="DefaultMarkerRecursionDepth"></a>DefaultMarkerRecursionDepth is how many DAGs deep a clear follows ExternalTaskMarker tasks when the marker sets no recursion\_depth, as in Airflow.

```go
const DefaultMarkerRecursionDepth = 10
```

<a name="DefaultPoolName"></a>DefaultPoolName is the implicit pool a task with no declared pool draws from, so the admission gate is always well\-defined. Matches Airflow's default\_pool.

```go
const DefaultPoolName = "default_pool"
```

<a name="DefaultTenant"></a>DefaultTenant is the tenant the first migration creates, the only one a single\-tenant install has.

```go
const DefaultTenant = "default"
```

<a name="DefaultUnitMaxSize"></a>DefaultUnitMaxSize is the largest pool\_slots a task may have while a unit is set and executor.unit.max\_size is not \(ADR 0066 §3\).

```go
const DefaultUnitMaxSize = 64
```

<a name="ExecutionPolicyNoServiceAccounts"></a>ExecutionPolicyNoServiceAccounts is the keyword that, as the only entry of a tenant's ServiceAccounts, allows none: the tenant's tasks run only as the operator's default task ServiceAccount.

```go
const ExecutionPolicyNoServiceAccounts = "none"
```

<a name="ExecutionPolicyTenantFallback"></a>ExecutionPolicyTenantFallback is the Tenants key that applies to every tenant without an entry of its own.

```go
const ExecutionPolicyTenantFallback = "*"
```

<a name="IndexSecretID"></a>IndexSecretID is the id of the build secret that carries the package index URL, credentials included, to a Dockerfile build: the generated Dockerfile mounts it for its pip install, and a project's own Dockerfile may mount it too. A project cannot declare a secret of its own under it.

```go
const IndexSecretID = "dexaflow_index_url"
```

<a name="LiteProjectLink"></a>LiteProjectLink is the name of the symlink \`dexaflow lite\` keeps inside each DAG's venv directory \(\<venvs root\>/\<dag\_id\>/\), pointing at the DAG's project directory. The subprocess executor follows it to give a task the files beside dag.py \(helper modules, SQL, templates\) that a build would copy into the image, since Lite runs each task from a temporary directory that holds the version's dag.py.

```go
const LiteProjectLink = "dexaflow-project"
```

<a name="MaxMarkerRecursionDepth"></a>MaxMarkerRecursionDepth bounds recursion\_depth, so one clear never walks an unbounded chain of DAGs.

```go
const MaxMarkerRecursionDepth = 100
```

<a name="MaxSourceModeBytes"></a>MaxSourceModeBytes caps the dag.py a source\-mode version carries \(ADR 0067 §3\). The executor ships the source in a pod annotation, and Kubernetes caps all of a pod's annotations together at 256 KiB, so half of that leaves room for the annotations the executor and operators already set. A constant, not a knob.

```go
const MaxSourceModeBytes = 128 << 10
```

<a name="MaxStreamClusterColumns"></a>MaxStreamClusterColumns is how many columns BigQuery clusters a table by.

```go
const MaxStreamClusterColumns = 4
```

<a name="MaxStreamDataTasks"></a>MaxStreamDataTasks bounds StreamSpec.DataTasks. Each data task is a pod per run that reads at the same time as the others, from a source the operator usually does not own \(ADR 0128 item 4\), so the bound is about the source, not about Dexaflow.

```go
const MaxStreamDataTasks = 64
```

<a name="MaxStreamSafetyLagSeconds"></a>MaxStreamSafetyLagSeconds bounds SafetyLagSeconds \(ten years\), the same bound the time sensors use.

```go
const MaxStreamSafetyLagSeconds = MaxTimeWaitSeconds
```

<a name="MaxSuspensionReasonLength"></a>MaxSuspensionReasonLength bounds the reason an operator gives, in bytes. It is shown back in refusals and logs, so it stays short.

```go
const MaxSuspensionReasonLength = 500
```

<a name="ReservedMetadataPrefix"></a>ReservedMetadataPrefix is the label and annotation key prefix Dexaflow owns on the pods it creates. Components decide what a pod is from these keys \(a task attempt's identity, a warm worker and the pool it serves, the owning tenant\), so a DAG\-declared key under it would let a DAG change how its own pod is treated.

```go
const ReservedMetadataPrefix = "leoflow.io/"
```

<a name="SourcePackageFormat"></a>SourcePackageFormat is the only SourcePackage.Format a server accepts: a gzip compressed tar of regular files \(ADR 0125\).

```go
const SourcePackageFormat = "tar+gzip/v1"
```

<a name="TaskStateMaxKeys"></a>TaskStateMaxKeys is how many live keys one task instance may hold.

```go
const TaskStateMaxKeys = 100
```

## Variables

<a name="ErrCyclicDAG"></a>

```go
var (
    // ErrCyclicDAG reports a task graph with no valid execution order.
    ErrCyclicDAG = errors.New("cyclic task graph")
    // ErrUnknownDependency reports a depends_on entry naming no declared task.
    ErrUnknownDependency = errors.New("unknown task dependency")
    // ErrDuplicateTaskID reports two tasks declaring the same task_id.
    ErrDuplicateTaskID = errors.New("duplicate task_id")
)
```

<a name="AlertPlaceholders"></a>AlertPlaceholders names every substitution an alert message template may use, in the order the docs list them. internal/alerts renders exactly these \(its Placeholders is this list\), and template validation reads it here, so a placeholder added to the renderer and here is supported everywhere at once, and one added to only one of them fails the round\-trip test.

```go
var AlertPlaceholders = []string{"dag", "run_id", "logical_date", "task", "tasks"}
```

<a name="BranchOperatorClasses"></a>BranchOperatorClasses are the provider operators whose airflow\_operator task carries a branch of kind branch \(\#2349\): the runtime reads the ids the operator's execute chooses.

```go
var BranchOperatorClasses = map[string]bool{
    "airflow.providers.common.sql.operators.sql.BranchSQLOperator": true,
}
```

<a name="ErrConflict"></a>ErrConflict is returned when a write conflicts with an existing resource \(e.g. a duplicate dag run for the same logical date\). The API maps it to 409.

```go
var ErrConflict = errors.New("resource already exists")
```

<a name="ErrDatabaseReplaced"></a>ErrDatabaseReplaced is returned when the database is reachable but is not the one this release was installed on: it carries another installation id, none, or no schema at all \(ADR 0090 decision 3\). The health endpoints name it apart from ErrSchemaNotCurrent, because migrating does not fix it: an operator restores the right database, or accepts this one.

```go
var ErrDatabaseReplaced = errors.New("database replaced")
```

<a name="ErrInvalidBuildDockerfile"></a>ErrInvalidBuildDockerfile reports a build.dockerfile path outside the project.

```go
var ErrInvalidBuildDockerfile = errors.New("invalid build.dockerfile")
```

<a name="ErrInvalidDbtProject"></a>ErrInvalidDbtProject reports a dbt.project path the compiler cannot use.

```go
var ErrInvalidDbtProject = errors.New("invalid dbt.project")
```

<a name="ErrInvalidOutcomeMetrics"></a>ErrInvalidOutcomeMetrics is returned by Validate for a value no process could have measured.

```go
var ErrInvalidOutcomeMetrics = errors.New("invalid task outcome metrics")
```

<a name="ErrInvalidRunID"></a>ErrInvalidRunID reports a dag\_run\_id a caller may not use.

```go
var ErrInvalidRunID = errors.New("invalid run_id")
```

<a name="ErrInvalidStream"></a>ErrInvalidStream marks a streams: entry of dexaflow.yaml that the schema accepts but that cannot compile \(ADR 0126\): two transform forms at once, a path outside the project, a merge without a key.

```go
var ErrInvalidStream = errors.New("invalid stream")
```

<a name="ErrLimitExceeded"></a>ErrLimitExceeded is returned when a write would take a tenant past one of the limits the operator set for it \(TenantLimits\). The API maps it to 403: the request is well formed, and repeating it will not succeed until the limit or the tenant's usage changes.

```go
var ErrLimitExceeded = errors.New("tenant limit exceeded")
```

<a name="ErrNotFound"></a>ErrNotFound is returned when a requested resource does not exist.

```go
var ErrNotFound = errors.New("resource not found")
```

<a name="ErrSchemaNotCurrent"></a>ErrSchemaNotCurrent is returned when the database is reachable but its migration state is not one the running binary can serve. It lives here, next to the other cross\-cutting sentinels, because two layers need to agree on it: storage produces the verdict, and the health endpoints must tell it apart from "the database could not be read at all". Both answers are a 503, but one sends an operator to the migration Job and the other to the connection pool, and a probe that conflates them costs an on\-call hour.

```go
var ErrSchemaNotCurrent = errors.New("database schema is not current")
```

<a name="ErrSecretUseDenied"></a>ErrSecretUseDenied marks a register or rollback that would give a DAG's tasks a variable or connection its current version does not already receive, by a principal without use:variable or use:connection. The API answers 403; the message names the secrets with domain.Safef.

```go
var ErrSecretUseDenied = errors.New("secret use denied")
```

<a name="ErrSingleTenant"></a>ErrSingleTenant is returned when a write would create a second tenant on a single\-tenant install. The API maps it to 403: the request is well formed, and it succeeds once the operator sets tenancy.mode to multi.

```go
var ErrSingleTenant = errors.New("single-tenant install")
```

<a name="ErrTaskStateFull"></a>ErrTaskStateFull is returned for a new key past TaskStateMaxKeys.

```go
var ErrTaskStateFull = errors.New("task instance holds the maximum number of state keys")
```

<a name="ErrTaskStateNotLive"></a>ErrTaskStateNotLive is returned for a task state write from an attempt that is no longer live: reaped, superseded by a retry or cleared \(ADR 0051\).

```go
var ErrTaskStateNotLive = errors.New("task instance is not live")
```

<a name="ErrTenantSuspended"></a>ErrTenantSuspended is returned when a write would create work for a tenant the operator suspended through the service API. The API maps it to 409: the request is well formed, and it succeeds once the suspension is lifted.

```go
var ErrTenantSuspended = errors.New("tenant suspended")
```

<a name="ErrUnknownAlertPlaceholder"></a>ErrUnknownAlertPlaceholder reports an alert message template referencing a substitution Dexaflow does not perform.

```go
var ErrUnknownAlertPlaceholder = errors.New("unknown alert placeholder")
```

<a name="ErrValidation"></a>ErrValidation is returned when input fails a business\-rule check that the caller can fix \(e.g. creating a user with a role that does not exist\). The API maps it to 400.

```go
var ErrValidation = errors.New("invalid input")
```

<a name="ErrValueUnreadable"></a>ErrValueUnreadable is returned when a stored value is encrypted and no configured secret key opens it. It is a server configuration fault, not the caller's: the API answers 500, with a message that says what happened.

```go
var ErrValueUnreadable = errors.New("stored value cannot be decrypted")
```

<a name="ExecutionPolicyFields"></a>ExecutionPolicyFields are the task execution fields the operator allowlist \(executor.defaults.execution\_allowlist.fields\) governs, by their dag.json names. Each one changes where or how a task pod is placed, or how other cluster objects see it, so on a shared cluster it can affect other teams: a priority class jumps the preemption queue, a node selector, affinity or toleration reaches another team's dedicated nodes, a label can match another team's NetworkPolicy. service\_account and image\_pull\_policy are not on the list.

```go
var ExecutionPolicyFields = []string{
    "node_selector",
    "tolerations",
    "affinity",
    "topology_spread_constraints",
    "priority_class_name",
    "runtime_class_name",
    "resource_claims",
    "termination_grace_period_seconds",
    "labels",
    "annotations",
}
```

<a name="CheckCopySource"></a>
## func [CheckCopySource](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L90>)

```go
func CheckCopySource(field, src string) error
```

CheckCopySource refuses a COPY source path that no quoting can protect. A space or a tab is NOT refused: the renderer quotes those with the JSON form.

<a name="CheckDockerfileWord"></a>
## func [CheckDockerfileWord](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L48>)

```go
func CheckDockerfileWord(field, v string) error
```

CheckDockerfileWord refuses a value the Dockerfile format would split into new words or new instructions: a line break, a vertical tab or a form feed.

\#1066 gave \`dependencies\` and \`system\_packages\` a line\-break guard because a newline ends the RUN instruction. Every other value the generator interpolates has the same defect with no shell in sight: a newline in \`base\_image\` renders \`FROM python:3.11\-slim\` followed by an attacker's own instruction, and the COPY operands behave identically.

The value is named in the error because a stray newline in YAML is invisible in the source.

<a name="CheckEngineTasks"></a>
## func [CheckEngineTasks](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L303>)

```go
func CheckEngineTasks(enabled bool, d *DAGSpec) error
```

CheckEngineTasks refuses a DAG with engine tasks while the operator has not enabled them \(ADR 0126 item 10\). enabled is experimental.engine.

<a name="CheckImageReference"></a>
## func [CheckImageReference](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L71>)

```go
func CheckImageReference(field, v string) error
```

CheckImageReference refuses a value going into FROM, which has no quoting at all. Any whitespace there is read as the \`FROM \<image\> AS \<stage\>\` form, and an image reference cannot contain whitespace anyway, so refusing it costs nothing.

FROM's operand also goes through the same shell lexer as COPY's \(BuildKit's dispatchFrom calls shlex.ProcessWordWithMatches\), so the lexer's characters are refused here too \(\#1271\). Measured against Docker 29.8.2's builder: \`FROM busybox:1.36$SUFFIX\` with no ARG declared pulls busybox:1.36 behind an UndefinedArgInFrom warning, \`busybox:1.3'6'\` and \`busybox:1.3\\6\` pull busybox:1.36 with no warning at all, and a stray \`"\` fails the parse. No image reference can contain any of them, so refusing them costs nothing either, and a build that pulls a different image than base\_image names is the worst place for a silent rewrite: that image runs every task.

<a name="CheckRegistryPrefix"></a>
## func [CheckRegistryPrefix](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L192>)

```go
func CheckRegistryPrefix(field, v string) error
```

CheckRegistryPrefix refuses a registry prefix that cannot start an image reference: a scheme, credentials or a digest \(\`@\`\), a tag on its last path segment, capitals, a trailing slash or anything CheckImageReference refuses. A host alone, with or without a port, is valid. Empty is valid: no prefix is set.

<a name="CheckRunArgument"></a>
## func [CheckRunArgument](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L125>)

```go
func CheckRunArgument(field, w string) error
```

CheckRunArgument refuses a RUN argument no shell quoting survives: a line break ends the RUN instruction itself, and everything after it becomes a new Dockerfile line. Everything else is quoted by the renderer, deliberately, because PEP 508 markers legitimately carry \`;\`, \`\<\` and double quotes \(\#1064\).

<a name="CheckScheduleInterval"></a>
## func [CheckScheduleInterval](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_limits.go#L173>)

```go
func CheckScheduleInterval(spec DAGSpec, minSeconds int) error
```

CheckScheduleInterval refuses a schedule whose shortest gap between two runs is below minSeconds. A schedule that never fires on a cron passes. 0 is unlimited. Registration applies it with the tenant's min\_schedule\_interval\_seconds; pkg/dagspec exports it \(\#1877\).

<a name="CheckSourceMode"></a>
## func [CheckSourceMode](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/source_mode.go#L50>)

```go
func CheckSourceMode(modeImage string, spec *DAGSpec) error
```

CheckSourceMode refuses a version on the runtime image whose source is empty or over MaxSourceModeBytes while source mode is on. Any other version, and every version with the mode off, passes unchanged.

<a name="CheckSourceModeSize"></a>
## func [CheckSourceModeSize](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/source_mode.go#L64>)

```go
func CheckSourceModeSize(dagID, source string) error
```

CheckSourceModeSize refuses a source\-mode source over MaxSourceModeBytes. Register calls it through CheckSourceMode; dispatch calls it again for a version registered before source mode was turned on, which register never checked \(ADR 0067 §3\). Both give the same message.

<a name="CheckTaskPoolSlots"></a>
## func [CheckTaskPoolSlots](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_limits.go#L155>)

```go
func CheckTaskPoolSlots(spec DAGSpec, maxSlots int) error
```

CheckTaskPoolSlots refuses a DAG with a task larger than maxSlots, naming the task and both numbers \(ADR 0066 §5\). 0 is unlimited. Registration applies it with the tenant's max\_task\_pool\_slots; pkg/dagspec exports it \(\#1877\).

<a name="ClientMessageOr"></a>
## func [ClientMessageOr](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/safe_error.go#L68>)

```go
func ClientMessageOr(err error, fallback string) string
```

ClientMessageOr returns the phrase Dexaflow composed for err, or fallback when err carries no such phrase. It is the deny\-by\-default rule every client boundary applies: the HTTP API \(safeDetail\) and the agent gRPC service \(safeMessage\) both read it from here, so the rule has one copy \(\#1078\). Only a SafeError, an error someone deliberately wrote as client\-facing, contributes text; everything else, including every fmt.Errorf wrap of a driver error, is replaced, so a newly introduced storage error cannot leak by omission.

<a name="DAGSchemaJSON"></a>
## func [DAGSchemaJSON](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schema.go#L105>)

```go
func DAGSchemaJSON() []byte
```

DAGSchemaJSON returns a copy of the embedded dag.json JSON Schema that DAGSpec.Validate applies \(pkg/dagspec serves it, \#1877\).

<a name="IsCronlessSchedule"></a>
## func [IsCronlessSchedule](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schedule.go#L19>)

```go
func IsCronlessSchedule(expr string) bool
```

IsCronlessSchedule reports whether expr is empty \(manual\-only\) or a recognized non\-cron Airflow schedule. Such a schedule is valid but is never run on a cron, so callers skip cron handling for it without treating it as an error.

<a name="IsDigestPinned"></a>
## func [IsDigestPinned](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/source_mode.go#L21>)

```go
func IsDigestPinned(image string) bool
```

IsDigestPinned reports whether image is pinned by a full sha256 digest: a name, then "@sha256:" and exactly 64 lowercase hex characters at the end. The source\-mode runtime image must be \(ADR 0067 §3\).

<a name="IsOnceSchedule"></a>
## func [IsOnceSchedule](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schedule.go#L26>)

```go
func IsOnceSchedule(expr string) bool
```

IsOnceSchedule reports whether expr is Airflow's "@once": a DAG that runs exactly one time \(on first scheduler sight\) and never again.

<a name="IsReservedMetadataKey"></a>
## func [IsReservedMetadataKey](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L470>)

```go
func IsReservedMetadataKey(key string) bool
```

IsReservedMetadataKey reports whether a label or annotation key falls under ReservedMetadataPrefix and therefore may only be set by Dexaflow itself.

<a name="LegacyOperatorName"></a>
## func [LegacyOperatorName](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/operator_class.go#L106>)

```go
func LegacyOperatorName(stored string) string
```

LegacyOperatorName names the operator of a task instance recorded before task instances carried the class \(\#2847\), when only the task type was stored. A type that maps to one class without the rest of the spec gets that class; any other value is returned as it was stored.

<a name="LiteDagDirName"></a>
## func [LiteDagDirName](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/lite_project.go#L19>)

```go
func LiteDagDirName(dagID string) string
```

LiteDagDirName makes a dag\_id safe to use as one path component of the per\-DAG directories of Lite \(its venv and project view, under \<venvs root\>/\<name\>/\). Letters, digits, '\_' and '\-' pass through; anything else becomes '\_'. An empty string maps to "\_" so it never names the parent directory. \`dexaflow lite\`, which writes those directories, and the subprocess executor, which reads them, both name them with it.

<a name="Marked"></a>
## func [Marked](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L164>)

```go
func Marked(before, after DAGSpec) []string
```

Marked reports whether the gate marked next declared\-only for a kind the spec did not already carry, for the register to warn about it.

<a name="MinScheduleInterval"></a>
## func [MinScheduleInterval](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_limits.go#L69>)

```go
func MinScheduleInterval(expr string) (time.Duration, bool)
```

MinScheduleInterval returns the shortest gap between two consecutive fire times of a DAG schedule: a 5\-field cron, a preset such as @hourly, or "@every \<duration\>". ok is false when the schedule never fires on a cron \(empty, @once, @continuous, a date that does not exist such as 31 February\) or does not parse.

For a cron it is exact over the wall clock. The minutes and hours a cron fires at are the same on every day it fires, so the gaps inside a day are fixed; the only other gaps run from the last time of one firing day to the first time of the next, which is shortest across the closest two firing days. Those days come from a scan of one 28\-year calendar cycle that walks firing days only, so even "\* \* \* \* \*" costs a few thousand steps at most. The scan is in UTC, so the gaps are wall\-clock gaps. With CRON\_TZ the two days a year the clocks change differ: a gap that spans the change is an hour shorter or longer, a time inside the repeated hour fires twice, one hour apart, and a time inside the skipped hour does not fire that day.

<a name="NewTenantSchemaCompiler"></a>
## func [NewTenantSchemaCompiler](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schema_loader.go#L35>)

```go
func NewTenantSchemaCompiler() *jsonschema.Compiler
```

NewTenantSchemaCompiler returns a JSON Schema compiler for a schema a tenant wrote, such as a DAG param schema. Add the schema under TenantSchemaURL so errors never name a local path. It resolves references into the schema itself \(its "$defs"\) and the standard draft meta\-schemas the library ships, and refuses every other "$ref": no local file and no remote URL is loaded.

<a name="NormalizeStartDate"></a>
## func [NormalizeStartDate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L269>)

```go
func NormalizeStartDate(v string) (string, error)
```

NormalizeStartDate turns a dexaflow.yaml start\_date, a date \(2026\-01\-31\) or an RFC 3339 timestamp, into the RFC 3339 UTC timestamp dag.json carries. A bare date is midnight UTC, as Airflow reads a naive date.

<a name="ParseCron"></a>
## func [ParseCron](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schedule.go#L68>)

```go
func ParseCron(expr string) (cron.Schedule, error)
```

ParseCron parses a schedule with robfig/cron's ParseStandard. Every schedule parse in Dexaflow goes through it, so registration and the scheduler accept exactly the same expressions.

It first refuses a TZ= or CRON\_TZ= prefix with no space after it. ParseStandard \(robfig/cron v3.0.1\) cuts the zone name at the first space and panics with a slice out of range when there is none, so a schedule such as "TZ=UTC" in a dag.json would otherwise panic at registration and on every scheduler tick.

<a name="ParseCronIn"></a>
## func [ParseCronIn](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schedule_timezone.go#L86>)

```go
func ParseCronIn(expr, tz string) (cron.Schedule, error)
```

ParseCronIn is ParseCron with the cron fields read in the zone tz, the DAG's schedule\_timezone \(\#2453\), so "0 6 \* \* \*" with a start\_date in America/Sao\_Paulo fires at 06:00 there. Next then answers the same instant whatever the location of its argument, and returns it in that location. A CRON\_TZ= or TZ= prefix in the expression wins over tz. An @every schedule has no wall clock and is returned as parsed.

<a name="Safef"></a>
## func [Safef](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/safe_error.go#L56>)

```go
func Safef(class error, format string, a ...any) error
```

Safef builds a SafeError in class with the formatted message. The message is shown to API clients verbatim, so it must contain only facts the caller supplied or Dexaflow chose, never a driver, filesystem, or network error.

<a name="ScheduleLocation"></a>
## func [ScheduleLocation](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schedule_timezone.go#L31>)

```go
func ScheduleLocation(tz string) (*time.Location, error)
```

ScheduleLocation returns the location a DAG's cron schedule is evaluated in, from its schedule\_timezone \(\#2453\): empty or "UTC" is UTC, an IANA name such as "America/Sao\_Paulo" is that zone, daylight saving time included, and "\+HH:MM" or "\-HH:MM" is a fixed offset. "Local" is refused: the server's own zone is not a property of the DAG.

<a name="SourceModeApplies"></a>
## func [SourceModeApplies](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/source_mode.go#L32>)

```go
func SourceModeApplies(modeImage, image string, hasSource bool, previous ...string) bool
```

SourceModeApplies reports whether a version runs in source mode \(ADR 0067 §3\): the mode is on \(modeImage, the operator's runtime image, is set\), the version carries a source, and its image is that runtime image or one of previous, the runtime images the operator still runs in source mode after moving to a new one \(execution.source\_mode.previous\_images\). Without previous, an upgrade that moves the runtime image would strand every version registered on the old one: its tasks would start without dag.py.

<a name="SupportedPythonVersions"></a>
## func [SupportedPythonVersions](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/python.go#L124>)

```go
func SupportedPythonVersions() ([]string, error)
```

SupportedPythonVersions returns the python\_version values the project publishes a task base image for, in schema order \(ascending\). The slice is a copy: callers may sort or filter it.

This is the one list. scripts/check\-python\-runtime\-matrix.sh asserts that the release matrix, the Makefile target, the runtime Dockerfile and the configuration reference all agree with it, because a published image nobody can select, and a selectable version nobody publishes, both surface as a \`docker pull\` 404 inside the user's own build.

<a name="TenantSchemaURL"></a>
## func [TenantSchemaURL](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schema_loader.go#L28>)

```go
func TenantSchemaURL(name string) string
```

TenantSchemaURL is the location a tenant schema is added to its compiler under. A bare name such as "param.json" is resolved against the control plane's working directory, so every compile and validation error that names the schema, or a relative "$ref" inside it, would reveal that directory to the tenant. Under this non\-file base a relative "$ref" resolves to another dexaflow:// URL, which noRemoteRefs refuses like any other.

<a name="ValidPostgresTable"></a>
## func [ValidPostgresTable](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L117>)

```go
func ValidPostgresTable(t string) bool
```

ValidPostgresTable reports whether t names a Postgres table as schema.table, each part non\-empty.

<a name="ValidStreamTable"></a>
## func [ValidStreamTable](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L124>)

```go
func ValidStreamTable(t string) bool
```

ValidStreamTable reports whether t names a warehouse table as dataset.table or project.dataset.table, each part non\-empty.

<a name="ValidateRunID"></a>
## func [ValidateRunID](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/identifiers.go#L27>)

```go
func ValidateRunID(v string) error
```

ValidateRunID checks a caller\-supplied dag\_run\_id.

The trigger endpoint accepts dag\_run\_id verbatim from the request body, and a run id ends up as a path segment in the log sink, so a value carrying a separator or a parent reference steers the control plane's own writes outside the log root, with content the caller also controls.

The sink refuses such a value independently; this exists so the request fails as a readable 400 instead of creating a run that appears to work and then silently produces no logs. Two gates, different jobs: this one is UX, the sink's is the security boundary and must never be relaxed to match this.

Separators are banned, punctuation is not: Airflow\-generated ids embed an RFC3339 timestamp \("manual\_\_2026\-07\-30T12:00:00\+00:00"\), so rejecting ':' or '\+' would reject every run the scheduler creates.

<a name="AlertRule"></a>
## type [AlertRule](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L118-L128>)

AlertRule is one channel to notify on an alert event. The endpoint and its secret always come from a managed connection \(Conn\), never a literal URL or token in dexaflow.yaml: that keeps credentials out of the compiled dag.json and mirrors the env\-ref secret discipline.

```go
type AlertRule struct {
    // Type is the channel: "slack", "google_chat", "teams" (a Workflows webhook)
    // or "discord" (each channel's incoming webhook), or "webhook" (a generic
    // HTTP POST, e.g. PagerDuty or Opsgenie). Validated by the schema enum.
    Type string `json:"type" yaml:"type"`
    // Conn is the managed Dexaflow connection id holding the endpoint (and secret).
    Conn string `json:"conn" yaml:"conn"`
    // Message is the optional notification body; it is templated at fire time with
    // run context ({{dag}}, {{run_id}}, {{task}}, …). Empty uses a default summary.
    Message string `json:"message,omitempty" yaml:"message,omitempty"`
}
```

<a name="AlertsConfig"></a>
## type [AlertsConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L109-L112>)

AlertsConfig groups alert rules by the lifecycle event that fires them. Only on\_failure is wired today \(\#424\); on\_success/on\_retry are reserved for a later increment so the surface can grow without a breaking change.

```go
type AlertsConfig struct {
    // OnFailure lists the rules dispatched when a DagRun reaches failed.
    OnFailure []AlertRule `json:"on_failure,omitempty" yaml:"on_failure,omitempty"`
}
```

<a name="AuditLogEntry"></a>
## type [AuditLogEntry](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/audit.go#L7-L15>)

AuditLogEntry is one recorded action against a resource: the source for the UI's Audit Log table. ResourceID carries the DAG id for dag\-scoped events.

```go
type AuditLogEntry struct {
    ID           int64
    When         time.Time
    Action       string
    ResourceType string
    ResourceID   string
    Owner        string
    Extra        string
}
```

<a name="AuditLogFilter"></a>
## type [AuditLogFilter](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/audit.go#L25-L42>)

AuditLogFilter selects audit entries the way Airflow's GET /api/v2/eventLogs does. Empty strings and nil pointers filter nothing. Run, task, try and map index are read from the entry's metadata \(an entry without map\_index is the unmapped \-1\). Events, IncludedEvents and ExcludedEvents hold event names already expanded with their Airflow aliases; EventPatterns are case\-insensitive LIKE patterns, any of which matches. The \*Pattern fields are case\-insensitive substrings, the \*Prefix ones case\-sensitive prefixes, as in Airflow.

```go
type AuditLogFilter struct {
    DagID, RunID, TaskID string
    TryNumber, MapIndex  *int
    Owner                string
    Events               []string
    IncludedEvents       []string
    ExcludedEvents       []string
    Before, After        *time.Time
    DagIDPattern         string
    RunIDPattern         string
    TaskIDPattern        string
    OwnerPattern         string
    EventPatterns        []string
    DagIDPrefix          string
    RunIDPrefix          string
    TaskIDPrefix         string
    OwnerPrefix          string
}
```

<a name="BashSpec"></a>
## type [BashSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/bash_spec.go#L15-L36>)

BashSpec is what Airflow's BashOperator does around its command \(\#2996\), carried on a bash task and on the python task a @task.bash function compiles to. Its presence turns on the operator's own semantics: the last line of output is the task's return value, and an exit code in SkipOnExitCode skips the task. A bash task without one \(EmptyOperator, ExternalTaskMarker, or a dag.json compiled before \#2996\) keeps the plain behavior: no return value, and every non\-zero exit fails.

```go
type BashSpec struct {
    // SkipOnExitCode lists the exit codes that leave the task skipped, as
    // BashOperator's skip_on_exit_code (Airflow's default is 99). Empty means
    // none: every non-zero exit fails.
    SkipOnExitCode []int `json:"skip_on_exit_code"`
    // Env is the operator's env. Nil (env=None) inherits the task's
    // environment; set, it replaces that environment unless AppendEnv, as on
    // Airflow. A pointer, so env={} (run with no inherited variable) stays
    // apart from env=None. Values may be templates.
    Env *map[string]string `json:"env,omitempty"`
    // AppendEnv is the operator's append_env: Env is added to the task's
    // environment instead of replacing it.
    AppendEnv bool `json:"append_env,omitempty"`
    // Cwd is the operator's cwd, the directory the command runs in; empty
    // runs it where every task of the image runs. May be a template.
    Cwd string `json:"cwd,omitempty"`
    // OutputProcessor names the module (the DAG file) whose task carries an
    // output_processor. The runtime imports it after the command succeeds and
    // passes the last line through the callable; the result is the return
    // value. Empty when the task sets none.
    OutputProcessor string `json:"output_processor,omitempty"`
}
```

<a name="BashSpec.Skips"></a>
### func \(\*BashSpec\) [Skips](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/bash_spec.go#L40>)

```go
func (b *BashSpec) Skips(code int) bool
```

Skips reports whether exit code code leaves the task skipped. A nil spec never skips: without the operator's semantics a non\-zero exit fails.

<a name="BranchDecision"></a>
## type [BranchDecision](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/branch.go#L45-L48>)

BranchDecision is what a branch task decided, reported with its success and stored on its task instance \(ADR 0064 D1\). The task's BranchSpec says which field applies: FollowTaskIDs for a branch task \(empty when the callable returned None, which follows nothing\), ShortCircuitFalsy for a short\-circuit one.

```go
type BranchDecision struct {
    FollowTaskIDs     []string `json:"follow_task_ids,omitempty"`
    ShortCircuitFalsy bool     `json:"short_circuit_falsy,omitempty"`
}
```

<a name="BranchDecision.Follows"></a>
### func \(BranchDecision\) [Follows](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/branch.go#L51>)

```go
func (d BranchDecision) Follows(taskID string) bool
```

Follows reports whether the decision chose taskID.

<a name="BranchKind"></a>
## type [BranchKind](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/branch.go#L6>)

BranchKind names how a branch task's decision is read \(ADR 0064 D3\).

```go
type BranchKind string
```

<a name="BranchKindBranch"></a>

```go
const (
    // BranchKindBranch is @task.branch and BranchPythonOperator: the task
    // returns the task ids to follow, and its direct children outside them
    // are skipped.
    BranchKindBranch BranchKind = "branch"
    // BranchKindShortCircuit is @task.short_circuit and ShortCircuitOperator:
    // a falsy result skips its downstream.
    BranchKindShortCircuit BranchKind = "short_circuit"
)
```

<a name="BranchSpec"></a>
## type [BranchSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/branch.go#L25-L32>)

BranchSpec marks a python task whose successful result decides which of its downstream tasks run \(ADR 0064 D3\). It is a property of the task, not a task type: the task runs like any python task.

The planner applied it one release before the schema accepted it \(ADR 0064 Phased path, steps 2 and 3\), so every binary a supported rollback reaches honors a registered branch.

```go
type BranchSpec struct {
    Kind BranchKind `json:"kind"`
    // IgnoreDownstreamTriggerRules is ShortCircuitOperator's argument of the
    // same name. Unset means true, Airflow's default: a falsy result skips
    // every task downstream. False skips only the direct children and lets the
    // trigger rules decide below them.
    IgnoreDownstreamTriggerRules *bool `json:"ignore_downstream_trigger_rules,omitempty"`
}
```

<a name="BranchSpecOf"></a>
### func [BranchSpecOf](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/branch.go#L61>)

```go
func BranchSpecOf(t TaskSpec) (spec BranchSpec, ok bool)
```

BranchSpecOf returns the branch spec the planner applies to t: its declared one, or for a latest\_only task the implicit kind branch, since LatestOnlyOperator is a BaseBranchOperator that follows all of its direct children or none of them \(\#2348\). ok is false for a task that is not a branch. A time\_branch task \(\#2349\) is a branch the same way: it follows one of its two lists.

<a name="BranchSpec.IgnoresDownstreamTriggerRules"></a>
### func \(BranchSpec\) [IgnoresDownstreamTriggerRules](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/branch.go#L36>)

```go
func (b BranchSpec) IgnoresDownstreamTriggerRules() bool
```

IgnoresDownstreamTriggerRules reports whether a falsy short\-circuit skips every downstream task rather than only its direct children.

<a name="BuildConfig"></a>
## type [BuildConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L195-L214>)

BuildConfig controls how the container image is built from the project.

```go
type BuildConfig struct {
    Dockerfile string            `json:"dockerfile,omitempty" yaml:"dockerfile,omitempty"`
    Context    string            `json:"context,omitempty" yaml:"context,omitempty"`
    Platforms  []string          `json:"platforms,omitempty" yaml:"platforms,omitempty"`
    Labels     map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
    // RemoteBuilder is the remote builder for builds no daemonless path
    // covers (ADR 0083); nil leaves those to the target's or workspace's
    // remote_builder, then the local daemon.
    RemoteBuilder *RemoteBuilderConfig `json:"remote_builder,omitempty" yaml:"remote_builder,omitempty"`
    // Args are the build arguments (`--build-arg`) the project's own
    // Dockerfile reads with ARG. Plain values: they stay in the image
    // history, so a secret goes in Secrets.
    Args map[string]string `json:"args,omitempty" yaml:"args,omitempty"`
    // Secrets are the build secrets a RUN line mounts with
    // --mount=type=secret,id=<id>, read from the environment of the build.
    Secrets []BuildSecret `json:"secrets,omitempty" yaml:"secrets,omitempty"`
    // PackageIndex is the Python package index pip and uv install from in
    // place of PyPI; nil is PyPI.
    PackageIndex *PackageIndex `json:"package_index,omitempty" yaml:"package_index,omitempty"`
}
```

<a name="BuildConfig.LocalOnly"></a>
### func \(\*BuildConfig\) [LocalOnly](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_inputs.go#L166>)

```go
func (b *BuildConfig) LocalOnly() string
```

LocalOnly says why a build of this project must run on this machine, or "" when any builder may run it: build secrets and the package index reach the build from this machine's environment, and a remote builder would have to store them in its own build record.

<a name="BuildInfo"></a>
## type [BuildInfo](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_info.go#L26-L34>)

BuildInfo is where a DAG version was built \(\#1702\): the git commit and repository of the sources, the CI pipeline run, the builder that produced the image, the base image it was built from and the version of the CLI that built and registered it. The base image carries the task agent, so it also names the agent version. Dirty is set when the project had uncommitted changes, tracked or untracked, so the commit alone does not say what was built \(ADR 0122\). Every field is optional.

It is metadata of the register, not part of dag.json: the same sources built by another pipeline compile to the same dag.json, the same content hash and the same version label, and the first register of that content keeps its build info. It is the caller's claim, recorded as sent and not verified.

```go
type BuildInfo struct {
    Commit      string `json:"commit,omitempty"`
    Repo        string `json:"repo,omitempty"`
    PipelineURL string `json:"pipeline_url,omitempty"`
    Builder     string `json:"builder,omitempty"`
    BaseImage   string `json:"base_image,omitempty"`
    CLIVersion  string `json:"cli_version,omitempty"`
    Dirty       bool   `json:"dirty,omitempty"`
}
```

<a name="BuildInfo.IsZero"></a>
### func \(BuildInfo\) [IsZero](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_info.go#L68>)

```go
func (b BuildInfo) IsZero() bool
```

IsZero reports whether b holds no field.

<a name="BuildInfo.Sanitized"></a>
### func \(BuildInfo\) [Sanitized](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_info.go#L93>)

```go
func (b BuildInfo) Sanitized() BuildInfo
```

Sanitized returns b without the fields Validate would refuse, so a client sends only what a server accepts.

<a name="BuildInfo.Validate"></a>
### func \(BuildInfo\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_info.go#L79>)

```go
func (b BuildInfo) Validate() error
```

Validate returns the first field of b that breaks its rule, named in the error: commit is a lower case hex git object id of 7 to 64 characters; repo and pipeline\_url are absolute http or https URLs without credentials, query string or fragment, at most 2048 bytes; every field is valid UTF\-8; builder \(at most 255 bytes\), base\_image \(512\) and cli\_version \(128\) hold no control or format character, and base\_image and cli\_version no space either. An empty field is always valid.

<a name="BuildKitConfig"></a>
## type [BuildKitConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/remote_builder.go#L29-L40>)

BuildKitConfig is the in\-cluster BuildKit backend of the remote builder. The CLI finds a ready pod of the daemon with kubectl and builds on it with \`buildctl \-\-addr kube\-pod://\<pod\>\`, over kubectl exec, as the person who deploys: the Role the chart binds to builder.subjects decides who may.

```go
type BuildKitConfig struct {
    // Namespace is the namespace of the builder, the chart's
    // builder.namespace. Required.
    Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
    // PodSelector is the label selector of the builder pod, in equality form
    // (key=value, comma separated); DefaultBuildKitPodSelector when empty.
    PodSelector string `json:"pod_selector,omitempty" yaml:"pod_selector,omitempty"`
    // Context is the kubeconfig context that reaches the builder's cluster;
    // kubectl's current context when empty. Only a local file sets it: a
    // server cannot know the names of a client's contexts.
    Context string `json:"context,omitempty" yaml:"context,omitempty"`
}
```

<a name="BuildKitConfig.Selector"></a>
### func \(BuildKitConfig\) [Selector](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/remote_builder.go#L43>)

```go
func (b BuildKitConfig) Selector() string
```

Selector returns the label selector of the builder pod.

<a name="BuildSecret"></a>
## type [BuildSecret](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_inputs.go#L22-L27>)

BuildSecret is one build secret: a Dockerfile mounts it with \`RUN \-\-mount=type=secret,id=\<ID\>\`, and the build reads its value from the environment variable Env of the machine that builds. The value never reaches dexaflow.yaml, dag.json, the image or the build's command line.

```go
type BuildSecret struct {
    // ID is the id a RUN line mounts the secret under.
    ID  string `json:"id" yaml:"id"`
    // Env is the environment variable that holds the value.
    Env string `json:"env" yaml:"env"`
}
```

<a name="CIOIDCDefaults"></a>
## type [CIOIDCDefaults](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L60-L63>)

CIOIDCDefaults are the CI OIDC issuers a deployDefaults answer lists \(ADR 0092\).

```go
type CIOIDCDefaults struct {
    // Issuers are the entries of the caller's tenant, in configuration order.
    Issuers []CIOIDCIssuer `json:"issuers"`
}
```

<a name="CIOIDCIssuer"></a>
## type [CIOIDCIssuer](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L68-L77>)

CIOIDCIssuer is one CI OIDC issuer as \`dexaflow ci init\` needs it: which provider it is and the audience a pipeline asks its token for. It carries no rule and no tenant.

```go
type CIOIDCIssuer struct {
    // Name is the entry's name in the server configuration.
    Name string `json:"name"`
    // Provider is github, gitlab, cloudbuild or other.
    Provider string `json:"provider"`
    // Issuer is the exact iss of the provider's tokens.
    Issuer string `json:"issuer"`
    // Audience is the aud the pipeline asks its token for.
    Audience string `json:"audience"`
}
```

<a name="CalendarBucket"></a>
## type [CalendarBucket](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L322-L326>)

CalendarBucket counts a DAG's runs in one state over one day or hour of their logical date, for the calendar tab \(\#1929\).

```go
type CalendarBucket struct {
    Date  time.Time
    State string
    Count int
}
```

<a name="CalendarRange"></a>
## type [CalendarRange](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L330-L332>)

CalendarRange bounds the logical dates a calendar reads; a nil bound is open.

```go
type CalendarRange struct {
    Gte, Gt, Lte, Lt *time.Time
}
```

<a name="CallbacksConfig"></a>
## type [CallbacksConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L45-L50>)

CallbacksConfig is the callbacks: block of dexaflow.yaml \(ADR 0113\). The deadlines are durations in seconds, minutes or hours \("90s", "30m", "1h"\).

```go
type CallbacksConfig struct {
    Connections []string `json:"connections,omitempty" yaml:"connections,omitempty"`
    Variables   []string `json:"variables,omitempty" yaml:"variables,omitempty"`
    StartWithin string   `json:"start_within,omitempty" yaml:"start_within,omitempty"`
    Timeout     string   `json:"timeout,omitempty" yaml:"timeout,omitempty"`
}
```

<a name="CallbacksConfig.Scope"></a>
### func \(\*CallbacksConfig\) [Scope](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L80>)

```go
func (c *CallbacksConfig) Scope() (*DagCallbackScope, error)
```

Scope compiles the block into the spec's DagCallbackScope.

<a name="ClearOptions"></a>
## type [ClearOptions](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/clear.go#L18-L21>)

ClearOptions carries the two independent decisions a clear makes about the run it belongs to.

ResetDagRun re\-opens the run so the scheduler looks at it again. Without it a terminal run stays terminal, and the cleared task instance sits at \`none\` in a run nothing schedules.

RunOnLatestVersion decides WHICH version the re\-run executes: the DAG's current one, or the one the run was pinned to when it was created.

These were a single boolean. Folding the version decision into the re\-open meant there was no way to re\-run a task against the image that produced it, "clear last week's task" always executed today's code, and no way to re\-open a run without also moving it forward a version. Apache Airflow separates them the same way, calling the second \`run\_on\_latest\_version\`.

```go
type ClearOptions struct {
    ResetDagRun        bool
    RunOnLatestVersion bool
}
```

<a name="ClearVersionKept"></a>
## type [ClearVersionKept](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/clear.go#L27-L30>)

ClearVersionKept names a run that a clear asked to move to the DAG's current version \(RunOnLatestVersion\) and that keeps the version it is bound to, with the reason \(ADR 0086\): only a finished run with no queued or running task instance moves.

```go
type ClearVersionKept struct {
    RunID  string
    Reason string
}
```

<a name="CloudBuildConfig"></a>
## type [CloudBuildConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/remote_builder.go#L52-L64>)

CloudBuildConfig is the Cloud Build backend of the remote builder. Every value reaches gcloud as a \-\-flag=value argument.

```go
type CloudBuildConfig struct {
    // Project is the Google Cloud project the build runs in. Required.
    Project string `json:"project,omitempty" yaml:"project,omitempty"`
    // Region is the Cloud Build region, such as us-central1; gcloud's
    // builds/region, else global, when empty.
    Region string `json:"region,omitempty" yaml:"region,omitempty"`
    // WorkerPool is a private pool,
    // projects/<project>/locations/<region>/workerPools/<name>.
    WorkerPool string `json:"worker_pool,omitempty" yaml:"worker_pool,omitempty"`
    // ServiceAccount is the account the build runs as,
    // projects/<project>/serviceAccounts/<email>.
    ServiceAccount string `json:"service_account,omitempty" yaml:"service_account,omitempty"`
}
```

<a name="CompatConfig"></a>
## type [CompatConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L102-L104>)

CompatConfig is dexaflow.yaml's compat block \(\#2444\). The parser reads it from the project config the CLI hands it; Go only validates and carries it.

```go
type CompatConfig struct {
    Deferrable string `json:"deferrable,omitempty" yaml:"deferrable,omitempty"`
}
```

<a name="ConfigDefaults"></a>
## type [ConfigDefaults](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L229-L242>)

ConfigDefaults holds task defaults applied to every task generated from the project at compile time.

```go
type ConfigDefaults struct {
    Retries                 int `json:"retries,omitempty" yaml:"retries,omitempty"`
    RetryDelaySeconds       int `json:"retry_delay_seconds,omitempty" yaml:"retry_delay_seconds,omitempty"`
    ExecutionTimeoutSeconds int `json:"execution_timeout_seconds,omitempty" yaml:"execution_timeout_seconds,omitempty"`
    // Size is the default pool_slots of every task that sets none, in dag.py or
    // in tasks.<id>.size (ADR 0066).
    Size      *int              `json:"size,omitempty" yaml:"size,omitempty"`
    Resources *DefaultResources `json:"resources,omitempty" yaml:"resources,omitempty"`
    // NodeSelector is the DAG-wide pod placement fallback applied to every task
    // that declares no execution.node_selector of its own. Like Resources it is a
    // default, so the most-specific per-task value always wins. Consumed at
    // compile time by the overlay, which bakes it onto each task in dag.json.
    NodeSelector map[string]string `json:"node_selector,omitempty" yaml:"node_selector,omitempty"`
}
```

<a name="Connection"></a>
## type [Connection](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/connection.go#L6-L24>)

Connection is an Airflow\-style connection: credentials/endpoints for operators, managed from the Admin UI. Password and Extra are encrypted at rest \(ADR 0019\); Password is write\-only and never returned by the API.

```go
type Connection struct {
    ConnID      string
    ConnType    string
    Host        string
    Schema      string
    Login       string
    Password    string
    Port        *int
    Extra       string
    Description string
    // ExtraUnreadable reports a stored extra that no configured secret key
    // opens (the key was rotated without keeping the old one, for example).
    // Extra is empty then. Only listings set it; reading the connection alone
    // is an ErrValueUnreadable error (#1677).
    ExtraUnreadable bool
    // HasPassword reports that a password is stored. Reads set it without
    // decrypting the password, so the read API can show the mask for it.
    HasPassword bool
}
```

<a name="ConnectionPatch"></a>
## type [ConnectionPatch](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/connection.go#L39-L49>)

ConnectionPatch is a tri\-state write to a Connection \(\#887\). Each nullable field is one of three states the write path must keep distinct:

- nil pointer \-\> absent: preserve the stored value \(the upsert passes NULL and COALESCE keeps the current column\).
- non\-nil "" \-\> present and empty: clear the field to empty.
- non\-nil value \-\> present: set the field.

A plain string cannot carry "absent" vs "present and empty", which is why the safe\-merge upsert alone \(v0.4.4\) could neither clear a field nor stop a round\-tripped mask from overwriting a secret. ConnType is always written \(required on every upsert\). Secret\-mask handling \(the mask means "unchanged"\) is resolved by the caller before it builds the patch, so the repository only ever sees the three states above.

```go
type ConnectionPatch struct {
    ConnID      string
    ConnType    string
    Host        *string
    Schema      *string
    Login       *string
    Password    *string
    Port        *int
    Extra       *string
    Description *string
}
```

<a name="CrossDagDependency"></a>
## type [CrossDagDependency](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/trigger_dag_run.go#L175-L180>)

CrossDagDependency is one task that ties its DAG to another \(ADR 0103\): an external\_wait on OtherDagID, or a trigger\_dag\_run of OtherDagID.

```go
type CrossDagDependency struct {
    DagID      string
    TaskID     string
    Type       TaskType
    OtherDagID string
}
```

<a name="CurrentVersionChange"></a>
## type [CurrentVersionChange](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L143-L147>)

CurrentVersionChange is the outcome of making a version current: the version that was current before \(From\), the one that is current now \(To\), and whether anything changed \(false when To was already current\).

```go
type CurrentVersionChange struct {
    From    DagVersion
    To      DagVersion
    Changed bool
}
```

<a name="CurrentVersionMovedError"></a>
## type [CurrentVersionMovedError](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L190-L194>)

CurrentVersionMovedError refuses a register whose ExpectedCurrent is no longer the DAG's current version: another register won in between. It is a conflict \(errors.Is ErrConflict\). Current is the label current now, "" for none.

```go
type CurrentVersionMovedError struct {
    DagID    string
    Current  string
    Expected string
}
```

<a name="CurrentVersionMovedError.Error"></a>
### func \(\*CurrentVersionMovedError\) [Error](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L197>)

```go
func (e *CurrentVersionMovedError) Error() string
```

Error names the version current now and the one the register expected.

<a name="CurrentVersionMovedError.Unwrap"></a>
### func \(\*CurrentVersionMovedError\) [Unwrap](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L203>)

```go
func (e *CurrentVersionMovedError) Unwrap() error
```

Unwrap makes the error a conflict.

<a name="DAG"></a>
## type [DAG](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L11-L32>)

DAG is a registered DAG with its scheduling metadata \(distinct from DAGSpec, which is the compiled artifact\).

```go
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
```

<a name="DAGConfig"></a>
## type [DAGConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L241-L251>)

DAGConfig is the dag: block of dexaflow.yaml: the DAG fields of a project whose DAG is its streams \(\#2948\), which has no DAG file to declare them.

```go
type DAGConfig struct {
    // Schedule is a cron expression or a preset such as @daily; nil runs on
    // demand.
    Schedule *string `json:"schedule,omitempty" yaml:"schedule,omitempty"`
    // StartDate is YYYY-MM-DD (midnight UTC) or an RFC 3339 timestamp.
    StartDate string `json:"start_date,omitempty" yaml:"start_date,omitempty"`
    // Catchup runs the missed schedule slots; nil is false.
    Catchup *bool `json:"catchup,omitempty" yaml:"catchup,omitempty"`
    // MaxActiveRuns is the active run limit; zero takes the streams default.
    MaxActiveRuns int `json:"max_active_runs,omitempty" yaml:"max_active_runs,omitempty"`
}
```

<a name="DAGSpec"></a>
## type [DAGSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L89-L196>)

DAGSpec is the canonical serialized representation of a DAG consumed by the control plane. It mirrors docs/api/dag\-schema.json.

```go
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
```

<a name="DAGSpec.CallbackStartWithin"></a>
### func \(\*DAGSpec\) [CallbackStartWithin](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L114>)

```go
func (d *DAGSpec) CallbackStartWithin() time.Duration
```

CallbackStartWithin is how long the callback attempt may wait to start after its claim \(callbacks.start\_within, 30 minutes by default\).

<a name="DAGSpec.CallbackTask"></a>
### func \(\*DAGSpec\) [CallbackTask](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L149>)

```go
func (d *DAGSpec) CallbackTask() TaskSpec
```

CallbackTask is the synthetic task spec of the run's callback attempt \(ADR 0113\): the reserved task id, the DAG module as its entrypoint, the callback timeout as its execution timeout, its secret scope and no retries. It takes the platform's executor defaults, as no task of the DAG owns it.

<a name="DAGSpec.CallbackTimeoutSeconds"></a>
### func \(\*DAGSpec\) [CallbackTimeoutSeconds](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L123>)

```go
func (d *DAGSpec) CallbackTimeoutSeconds() int
```

CallbackTimeoutSeconds is the callback attempt's execution timeout \(callbacks.timeout, 10 minutes by default\).

<a name="DAGSpec.CanonicalHash"></a>
### func \(\*DAGSpec\) [CanonicalHash](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/hash.go#L13>)

```go
func (d *DAGSpec) CanonicalHash() (string, error)
```

CanonicalHash returns the SHA\-256 of the spec's canonical JSON encoding. Go's struct marshaling is deterministic \(fixed field order, sorted map keys\), so identical specs hash identically: used to deduplicate DAG versions.

<a name="DAGSpec.ClearServerStamps"></a>
### func \(\*DAGSpec\) [ClearServerStamps](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L115>)

```go
func (d *DAGSpec) ClearServerStamps()
```

ClearServerStamps drops what only the server may set on a spec, so a client cannot send it.

<a name="DAGSpec.DeclaresCallback"></a>
### func \(\*DAGSpec\) [DeclaresCallback](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L108>)

```go
func (d *DAGSpec) DeclaresCallback(kind string) bool
```

DeclaresCallback reports whether the DAG declares the DAG\-level callback kind \(DagCallbackOnFailure or DagCallbackOnSuccess\).

<a name="DAGSpec.HasEngineTasks"></a>
### func \(\*DAGSpec\) [HasEngineTasks](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L297>)

```go
func (d *DAGSpec) HasEngineTasks() bool
```

HasEngineTasks reports whether any task of d runs on the engine runtime.

<a name="DAGSpec.ParamNames"></a>
### func \(\*DAGSpec\) [ParamNames](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/param_order.go#L9>)

```go
func (d *DAGSpec) ParamNames() []string
```

ParamNames returns the names of the DAG's Params in their declared order: ParamOrder first \(skipping a name Params does not have, or one listed twice\), then any param ParamOrder leaves out, by name. Without ParamOrder it is name order, as before the compiler recorded the order.

<a name="DAGSpec.RunParams"></a>
### func \(DAGSpec\) [RunParams](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run_params.go#L18>)

```go
func (d DAGSpec) RunParams(task TaskSpec, conf json.RawMessage) (json.RawMessage, error)
```

RunParams returns the params a task of this DAG runs with, as the JSON object the agent delivers in LEOFLOW\_PARAMS. It layers them the way Airflow does with dag\_run\_conf\_overrides\_params on: the DAG's declared param defaults, then the task's own params \(operator\_args.params for an operator, the task's params field for a bash or python task\), then the run conf, each layer winning per key over the one before. A run created without conf, such as a scheduled run, still gets the DAG defaults and task params \(\#1841, \#1844\).

When neither the DAG nor the task declares params, conf is returned unchanged. A conf that is not a JSON object \(or null\) is an error.

<a name="DAGSpec.SecretReach"></a>
### func \(\*DAGSpec\) [SecretReach](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L67>)

```go
func (d *DAGSpec) SecretReach(kind, policy string) SecretReach
```

SecretReach is what this version's tasks receive of kind \(SecretKindVariables or SecretKindConnections\) under policy, mirroring the agent's delivery: off delivers the whole vault; permissive delivers it to a task that declares nothing of the kind, unless the version is marked declared\-only for it; enforce delivers only declared names. A task's own declaration wins over the DAG's, which it inherits when it declares none. The DAG\-level declaration counts as reached too: a privileged deploy declared it for the DAG, so a task may take it up later.

<a name="DAGSpec.TaskGroupLeaves"></a>
### func \(\*DAGSpec\) [TaskGroupLeaves](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/task_group.go#L101>)

```go
func (d *DAGSpec) TaskGroupLeaves() map[string][]string
```

TaskGroupLeaves maps each task group of the DAG to its leaf tasks, as Airflow's TaskGroup.leaves: the tasks in the group or in a group nested in it that no task of the group depends on, in the DAG's task order. The graph view joins a group's downstream edges on them. Nil when the DAG declares no group.

<a name="DAGSpec.TaskGroupRoots"></a>
### func \(\*DAGSpec\) [TaskGroupRoots](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/task_group.go#L67>)

```go
func (d *DAGSpec) TaskGroupRoots() map[string][]string
```

TaskGroupRoots maps each task group of the DAG to its root tasks, as Airflow's TaskGroup.roots: the tasks in the group or in a group nested in it that depend on no task of the group, in the DAG's task order. A branch that chooses a group id follows these tasks \(\#2349\). Nil when the DAG declares no group.

<a name="DAGSpec.TaskStreamJSON"></a>
### func \(\*DAGSpec\) [TaskStreamJSON](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L320>)

```go
func (d *DAGSpec) TaskStreamJSON(t TaskSpec) ([]byte, error)
```

TaskStreamJSON is the stream spec the agent hands the engine for task t \(ADR 0126 item 3\): its stream's definition with the stream's name and the task's role, one JSON object. It is nil for a task that is not a stream task.

<a name="DAGSpec.Validate"></a>
### func \(\*DAGSpec\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L492>)

```go
func (d *DAGSpec) Validate() error
```

Validate checks the DAGSpec against the canonical dag.json schema and returns a joined error describing every schema violation, or nil when valid.

<a name="DAGSpec.ValidateSchedule"></a>
### func \(\*DAGSpec\) [ValidateSchedule](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/schedule.go#L41>)

```go
func (d *DAGSpec) ValidateSchedule() error
```

ValidateSchedule checks that a DAG's cron schedule is parseable. An empty or absent schedule \(manual\-only\) and the recognized non\-cron Airflow schedules \(@once, @continuous\) are valid. A malformed cron expression, a 4\-field cron, a typo, is rejected here so it fails loudly at compile time; otherwise the scheduler silently can't parse it and the DAG simply never runs, with no error surfaced anywhere \(the worst failure mode\). The parser is robfig/cron's ParseStandard \(through ParseCron\), the same one the scheduler uses, so what validates here is exactly what the scheduler can run \(see scheduler/cron.go\).

The schedule\_timezone the cron fields are read in must be a zone the server knows \(ScheduleLocation\), checked even for a manual\-only DAG.

<a name="DagCallbackScope"></a>
## type [DagCallbackScope](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L36-L41>)

DagCallbackScope is the compiled callbacks: block of dexaflow.yaml \(ADR 0113\): the secrets the callback attempt may read and its two deadlines, in seconds. Empty secret lists fall back to the DAG\-level declaration, as for a task, and a zero deadline takes its default.

```go
type DagCallbackScope struct {
    Connections        []string `json:"connections,omitempty"`
    Variables          []string `json:"variables,omitempty"`
    StartWithinSeconds int      `json:"start_within_seconds,omitempty"`
    TimeoutSeconds     int      `json:"timeout_seconds,omitempty"`
}
```

<a name="DagCallbackTry"></a>
## type [DagCallbackTry](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag_callbacks.go#L168-L179>)

DagCallbackTry is one try of a run's callback attempt \(ADR 0113, section 3\), as the run's callbacks endpoint lists it. Kind is the callback the settle claimed \(on\_failure or on\_success\); it is known for the current try only and empty on a try a clear archived.

```go
type DagCallbackTry struct {
    TryNumber       int
    MaxTries        int
    State           TaskState
    Kind            string
    ScheduledAt     *time.Time
    QueuedAt        *time.Time
    StartedAt       *time.Time
    EndedAt         *time.Time
    DurationSeconds *float64
    ErrorMessage    string
}
```

<a name="DagFilter"></a>
## type [DagFilter](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L35-L50>)

DagFilter specifies filtering, searching, and sorting options for listing DAGs.

```go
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
    IsFavorite                  *bool
    UserID                      string
    OrderBy                     string
    Limit                       int
    Offset                      int
}
```

<a name="DagPromotion"></a>
## type [DagPromotion](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L216-L219>)

DagPromotion names where a promoted version came from: the source target's name as the promoting CLI knows it, and the source control plane's URL \(empty when not sent\).

```go
type DagPromotion struct {
    Target string
    Server string
}
```

<a name="DagRegistered"></a>
## type [DagRegistered](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L226-L239>)

DagRegistered is the outcome of a register: whether a new version was created \(false when the content was already registered\), whether the register created the DAG itself \(its first version\), and the DAG's is\_paused afterwards. For a dry run each field is what the register would have done.

```go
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
```

<a name="DagRegistration"></a>
## type [DagRegistration](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L166-L184>)

DagRegistration is one register of a compiled DAG version: the spec, its canonical hash, the registering user \(empty when none\) and an optional is\_paused for the DAG. IsPaused nil keeps Airflow's rule: a DAG the register creates starts paused per its is\_paused\_upon\_creation or the server's dags\_are\_paused\_at\_creation, and an existing DAG keeps its state. IsPaused set is the DAG's state after the register, created or not. DryRun runs every check and step of the register and then undoes it, so the outcome says what the register would do and nothing is written, audit included. PromotedFrom, when set, names the control plane the version was promoted from \(\`dexaflow promote\`\), recorded in the register's audit entry. BuildInfo, when set, is where the version was built, stored with the version the register creates and recorded in its audit entry; a register that creates no version \(the content is already registered\) changes no build info. RequireDigest is the deploy.require\_digest the register was admitted under \(\#1703\); while it is warn or enforce, the audit entry records it and whether the image is pinned by digest.

```go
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
```

<a name="DagRun"></a>
## type [DagRun](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L242-L268>)

DagRun is an execution of a DAG, identified by dag\_id \+ run\_id.

```go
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
```

<a name="DagRunFilter"></a>
## type [DagRunFilter](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L53-L69>)

DagRunFilter specifies filtering options for listing DAG runs.

```go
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
```

<a name="DagRunState"></a>
## type [DagRunState](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/state.go#L52>)

DagRunState is the lifecycle state of a DagRun. The values mirror the dag\_run\_state enum in the database \(migration 003\).

```go
type DagRunState string
```

<a name="DagRunStateQueued"></a>DAG run lifecycle states.

```go
const (
    // DagRunStateQueued means the run has been created but not started.
    DagRunStateQueued DagRunState = "queued"
    // DagRunStateRunning means at least one task instance is active.
    DagRunStateRunning DagRunState = "running"
    // DagRunStateSuccess means every leaf task reached a successful terminal state.
    DagRunStateSuccess DagRunState = "success"
    // DagRunStateFailed means the run finished with at least one failure.
    DagRunStateFailed DagRunState = "failed"
)
```

<a name="DagRunState.IsTerminal"></a>
### func \(DagRunState\) [IsTerminal](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/state.go#L79>)

```go
func (s DagRunState) IsTerminal() bool
```

IsTerminal reports whether the dag run state is final.

<a name="DagRunState.Valid"></a>
### func \(DagRunState\) [Valid](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/state.go#L69>)

```go
func (s DagRunState) Valid() bool
```

Valid reports whether s is one of the dag\_run\_state values. A raw value the database cannot cast must be refused before the query, as the client's mistake, not a server fault \(\#2202\).

<a name="DagSetCurrent"></a>
## type [DagSetCurrent](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L129-L138>)

DagSetCurrent is one request to make a registered version of DagID current again \(\#1702\): the version Selector names, on behalf of ActorUserID \(empty when none\), after Admit accepts its spec. RequireDigest is the deploy.require\_digest it was admitted under \(\#1703\); while it is warn or enforce, the audit entry records it and whether the image is pinned.

```go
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
```

<a name="DagStats"></a>
## type [DagStats](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dashboard.go#L5-L10>)

DagStats holds the home dashboard's DAG counters: the number of active DAGs and how many have a latest run in each state.

```go
type DagStats struct {
    Active  int
    Failed  int
    Running int
    Queued  int
}
```

<a name="DagVersion"></a>
## type [DagVersion](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L90-L115>)

DagVersion is a registered version of a DAG. VersionNumber is the 1\-based ordinal the UI uses \(the stored version label is free\-form\).

```go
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
```

<a name="DagVersionSelector"></a>
## type [DagVersionSelector](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L119-L122>)

DagVersionSelector names one registered version of a DAG, by its label \(Version\) or by its version\_number \(Number\). Exactly one is set.

```go
type DagVersionSelector struct {
    Version string
    Number  int
}
```

<a name="DbtConfig"></a>
## type [DbtConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L133-L167>)

DbtConfig declares a dbt project as the DAG source \(ADR 0042\). The compiler reads the project's manifest.json and renders one task per dbt node \(or per group\), so a dbt project becomes a Dexaflow DAG with no Cosmos or Airflow.

```go
type DbtConfig struct {
    // Project is the directory containing dbt_project.yml.
    Project string `json:"project,omitempty" yaml:"project,omitempty"`
    // Granularity is the task partition strategy: node, level or folder (ADR 0042
    // §5). Empty means node. Tag and selector grouping are not implemented: the
    // schema enum is the three above; see #398.
    Granularity string `json:"granularity,omitempty" yaml:"granularity,omitempty"`
    // Manifest optionally points to a pre-built manifest.json (the Pro/CI baked
    // path); empty means run `dbt parse` to generate it at compile time.
    Manifest string `json:"manifest,omitempty" yaml:"manifest,omitempty"`
    // Schedule is the DAG's cron expression or preset (e.g. "@daily",
    // "0 6 * * *"). dbt carries no schedule, so it is declared here; empty means
    // an unscheduled DAG (run on demand).
    Schedule string `json:"schedule,omitempty" yaml:"schedule,omitempty"`
    // Connection is a managed Dexaflow connection id (ADR 0043 #2). When set, the
    // dbt task generates its profiles.yml from the connection delivered to the pod
    // instead of a profiles.yml baked into the image: use one or the other.
    Connection string `json:"connection,omitempty" yaml:"connection,omitempty"`
    // Schema overrides the dbt target schema in the generated profile (where models
    // materialize); empty uses the connection's or dbt's default.
    Schema string `json:"schema,omitempty" yaml:"schema,omitempty"`
    // State turns on Slim CI (#570, ADR 0112): a directory, relative to the
    // project, holding the deployed manifest.json. The compile renders only
    // the nodes Select picks against it, and every task runs with
    // --defer --state so a ref() to a node left out reads the deployed
    // relation.
    State string `json:"state,omitempty" yaml:"state,omitempty"`
    // Select is the dbt selector of a Slim CI compile; empty means
    // state:modified+. It needs State.
    Select string `json:"select,omitempty" yaml:"select,omitempty"`
    // ResumeRetries, when false, makes a retry of a fused group rebuild the
    // whole group (#569, ADR 0112). Unset or true resumes it with dbt retry
    // when the attempt before left its results and ran the same DAG version.
    ResumeRetries *bool `json:"resume_retries,omitempty" yaml:"resume_retries,omitempty"`
}
```

<a name="DbtConfig.ResumesRetries"></a>
### func \(DbtConfig\) [ResumesRetries](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L171>)

```go
func (c DbtConfig) ResumesRetries() bool
```

ResumesRetries says whether a retry of a fused group resumes \(\#569\): on unless resume\_retries is false.

<a name="DbtManifestInfo"></a>
## type [DbtManifestInfo](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dbt_manifest.go#L6-L15>)

DbtManifestInfo describes a dbt manifest.json stored with a DAG version \(ADR 0112, \#570\): the manifest a dbt project of that version was compiled from.

```go
type DbtManifestInfo struct {
    // Group is the dbt_group name, empty for a dbt-only DAG.
    Group string `json:"group"`
    // SHA256 is the hex sha256 of the uncompressed manifest.
    SHA256 string `json:"sha256"`
    // SizeBytes is the size of the uncompressed manifest.
    SizeBytes int64 `json:"size_bytes"`
    // Version is the DAG version the manifest belongs to.
    Version string `json:"version"`
}
```

<a name="DefaultArgs"></a>
## type [DefaultArgs](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L238-L242>)

DefaultArgs holds retry and timeout defaults applied to every task in a DAG.

```go
type DefaultArgs struct {
    Retries                 int `json:"retries,omitempty"`
    RetryDelaySeconds       int `json:"retry_delay_seconds,omitempty"`
    ExecutionTimeoutSeconds int `json:"execution_timeout_seconds,omitempty"`
}
```

<a name="DefaultLimits"></a>
## type [DefaultLimits](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/default_limits.go#L16-L19>)

DefaultLimits is the operator's default task limit \(executor.defaults.limits\_cpu and limits\_memory, \#537\): the CPU and memory limit a task pod gets in a dimension where its resources set none. It closes the gap the L0 resource default \(ADR 0023\) leaves open: that default applies only to a task that declares no resources at all, so a task declaring requests alone, or any task on a cluster without the default, runs with no limit. A nil \*DefaultLimits means none is configured and Apply is a no\-op.

```go
type DefaultLimits struct {
    // contains filtered or unexported fields
}
```

<a name="ParseDefaultLimits"></a>
### func [ParseDefaultLimits](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/default_limits.go#L24>)

```go
func ParseDefaultLimits(cpu, memory string) (*DefaultLimits, error)
```

ParseDefaultLimits parses the configured default limits. Both empty means none \(nil, nil\). Either may be set alone; a set value must be a valid, positive Kubernetes quantity.

<a name="DefaultLimits.Apply"></a>
### func \(\*DefaultLimits\) [Apply](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/default_limits.go#L49>)

```go
func (l *DefaultLimits) Apply(r Resources) Resources
```

Apply returns r with every empty CPU or memory limit filled from the defaults. A declared limit is never changed, and requests are left as they are: where a request is empty Kubernetes sets it to the limit, as it does for a LimitRange default. A filled limit is raised to the request of the same dimension when that is larger, because the API server rejects a request above its limit. r is not modified.

<a name="DefaultLimits.WarmEligible"></a>
### func \(\*DefaultLimits\) [WarmEligible](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/default_limits.go#L94>)

```go
func (l *DefaultLimits) WarmEligible(t TaskSpec) bool
```

WarmEligible reports whether a task fits a warm pod sized by WarmResources: in every dimension with a default limit, the limit the task would get on a dedicated pod \(its declared limit, or the default raised to its request\) is not above the default. A larger task takes a dedicated pod, where it keeps that limit, instead of running under the warm pod's smaller one. Without default limits every task is eligible, as before.

<a name="DefaultLimits.WarmResources"></a>
### func \(\*DefaultLimits\) [WarmResources](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/default_limits.go#L80>)

```go
func (l *DefaultLimits) WarmResources() *Resources
```

WarmResources is what a warm pod \(ADR 0058\) gets from the default limits when no executor.unit is set: the limits of a task that declares nothing, with Kubernetes setting the requests to them. A warm pod is created before any task is known, so this is the only way the default limits reach a task placed on a warm worker. Nil without default limits, leaving warm pods unsized as before.

<a name="DefaultResources"></a>
## type [DefaultResources](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L245-L248>)

DefaultResources expresses default CPU and memory for generated tasks.

```go
type DefaultResources struct {
    CPU    string `json:"cpu,omitempty" yaml:"cpu,omitempty"`
    Memory string `json:"memory,omitempty" yaml:"memory,omitempty"`
}
```

<a name="DefaultResources.AsResources"></a>
### func \(\*DefaultResources\) [AsResources](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L260>)

```go
func (d *DefaultResources) AsResources() *Resources
```

AsResources expands the simplified default cpu/memory into a full Resources with requests == limits \(the QoS story of \#725\). This mirrors how the per\-cluster platform default is built at dispatch. Returns nil when the receiver is nil or declares no quantity, so callers can treat a missing default as "leave the task untouched".

Guaranteed QoS is reached only when BOTH cpu and memory are set \(and thus equal across requests and limits\). A partial default: only cpu, or only memory: leaves the other dimension unset, so Kubernetes classifies the pod as Burstable, not Guaranteed.

<a name="DeployDefaults"></a>
## type [DeployDefaults](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L16-L56>)

DeployDefaults are the build and push settings a cluster advertises to \`dexaflow deploy\` \(\#1704\): what a project, its workspace and its target leave unset is taken from here, so a platform team states its registry once instead of in every repository. The task service account and the warm pools \(\#1890\) are only reported by a deploy. The operator sets them in the server's deploy.defaults; GET /api/v2/deployDefaults serves them. None is a secret: registry credentials never go here.

```go
type DeployDefaults struct {
    // Registry is the image prefix a project without registry.url pushes
    // to, such as ghcr.io/acme. The image name defaults to the dag_id.
    Registry string `json:"registry" mapstructure:"registry"`
    // Platforms replaces build.platforms for projects that set none.
    Platforms []string `json:"platforms" mapstructure:"platforms"`
    // BaseImage replaces base_image for projects that set none.
    BaseImage string `json:"base_image" mapstructure:"base_image"`
    // SourceModeImage is the runtime image a deploy registers a DAG's
    // dag.py on, with no build, when nothing local names one (source mode,
    // ADR 0067, #1772). The server fills it from execution.source_mode.image
    // when deploy.defaults.source_mode is on; it is never set by hand, so
    // it cannot drift from the image the server runs.
    SourceModeImage string `json:"source_mode_image" mapstructure:"-"`
    // SourceModePackages says the server runs source packages (ADR 0125):
    // a source-mode deploy may send the DAG source with the local modules
    // and data files beside it. The server fills it from
    // execution.source_mode.packages; false, or absent from an older
    // server, means a source-mode deploy carries dag.py alone.
    SourceModePackages bool `json:"source_mode_packages" mapstructure:"-"`
    // RemoteBuilder replaces build.remote_builder for projects, targets and
    // workspaces that set none (ADR 0083, #1890); nil advertises none. The
    // server fills it from deploy.defaults.remote_builder.
    RemoteBuilder *RemoteBuilderConfig `json:"remote_builder" mapstructure:"-"`
    // TaskServiceAccount is the ServiceAccount task pods run as when a task
    // sets no execution.service_account (#1890). The server fills it from
    // executor.task_service_account when deploy.defaults.task_service_account
    // is on, so it cannot drift from the account pods get; a deploy reports
    // it and never writes it into dag.json.
    TaskServiceAccount string `json:"task_service_account" mapstructure:"-"`
    // WarmPools is what the cluster does with a DAG's min_idle_workers
    // (ADR 0058, ADR 0082, #1890); nil advertises nothing. The server fills
    // it from execution.* when deploy.defaults.warm_pools is on.
    WarmPools *WarmPoolDefaults `json:"warm_pools" mapstructure:"-"`
    // CIOIDC lists the CI OIDC issuers of the caller's tenant (ADR 0092),
    // so `dexaflow ci init` writes a pipeline that deploys without a stored
    // token; nil when the tenant has none. Unlike the fields above it
    // depends on the caller: the server fills it per request, and it is no
    // deploy setting, so IsEmpty and Validate ignore it.
    CIOIDC *CIOIDCDefaults `json:"ci_oidc" mapstructure:"-"`
}
```

<a name="DeployDefaults.IsEmpty"></a>
### func \(DeployDefaults\) [IsEmpty](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L108>)

```go
func (d DeployDefaults) IsEmpty() bool
```

IsEmpty reports whether d sets no deploy setting \(CIOIDC is not one\).

<a name="DeployDefaults.Validate"></a>
### func \(DeployDefaults\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L116>)

```go
func (d DeployDefaults) Validate(prefix string) error
```

Validate refuses a value a deploy could not use, naming the field under prefix \(deploy.defaults on the server\). An empty field is valid: it leaves the setting to the project and the built\-in default.

<a name="DexaflowConfig"></a>
## type [DexaflowConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L10-L89>)

DexaflowConfig is the developer\-facing project configuration parsed from dexaflow.yaml. It mirrors docs/api/dexaflow\-yaml\-schema.json and is consumed by \`dexaflow compile\` to build an image and emit a DAGSpec.

```go
type DexaflowConfig struct {
    SchemaVersion string   `json:"schema_version,omitempty" yaml:"schema_version,omitempty"`
    DagID         string   `json:"dag_id" yaml:"dag_id"`
    Description   string   `json:"description,omitempty" yaml:"description,omitempty"`
    Owner         string   `json:"owner,omitempty" yaml:"owner,omitempty"`
    Tags          []string `json:"tags,omitempty" yaml:"tags,omitempty"`
    PythonVersion string   `json:"python_version,omitempty" yaml:"python_version,omitempty"`
    // PythonVersionDefaulted reports that ApplyDefaults supplied PythonVersion
    // because the config declared none. It is not part of the authoring surface
    // and never serialized: it exists so a consumer can tell "the author chose
    // 3.11" from "nobody said anything", which are the same string afterwards.
    // `dexaflow lite` needs the distinction: enforcing a version the CLI invented
    // refuses to boot over a choice the user never made (#1092 follow-up).
    PythonVersionDefaulted bool     `json:"-" yaml:"-"`
    BaseImage              string   `json:"base_image,omitempty" yaml:"base_image,omitempty"`
    Dependencies           []string `json:"dependencies,omitempty" yaml:"dependencies,omitempty"`
    Connectors             []string `json:"connectors,omitempty" yaml:"connectors,omitempty"`
    // Connections and Variables are the per-DAG declared secret sets (ADR 0045,
    // ADR 0055). Carried verbatim to the parser, which emits them into dag.json.
    // Distinct from Connectors (pip provider packages, ADR 0038): a different key
    // one letter away. Empty declares nothing.
    Connections    []string `json:"connections,omitempty" yaml:"connections,omitempty"`
    Variables      []string `json:"variables,omitempty" yaml:"variables,omitempty"`
    SystemPackages []string `json:"system_packages,omitempty" yaml:"system_packages,omitempty"`
    DagSource      string   `json:"dag_source,omitempty" yaml:"dag_source,omitempty"`
    IncludePaths   []string `json:"include_paths,omitempty" yaml:"include_paths,omitempty"`
    ExcludePaths   []string `json:"exclude_paths,omitempty" yaml:"exclude_paths,omitempty"`
    // AllowBakedFiles lists credential-shaped paths, relative to the project
    // file, that the author ships in the image on purpose (a .env read by
    // load_dotenv). The build stops warning about them; what ships is
    // unchanged (#1063).
    AllowBakedFiles []string        `json:"allow_baked_files,omitempty" yaml:"allow_baked_files,omitempty"`
    Build           *BuildConfig    `json:"build,omitempty" yaml:"build,omitempty"`
    Registry        *RegistryConfig `json:"registry,omitempty" yaml:"registry,omitempty"`
    Defaults        *ConfigDefaults `json:"defaults,omitempty" yaml:"defaults,omitempty"`
    // Staging requests the opt-in per-DAG-run shared volume (ADR 0022). It is a
    // Dexaflow deployment concern (not an Airflow DAG attribute), so it lives in
    // dexaflow.yaml and the compiler overlays it onto the produced dag.json.
    Staging *StagingConfig `json:"staging,omitempty" yaml:"staging,omitempty"`
    // Dbt declares a dbt project as the DAG source (ADR 0042). Its presence routes
    // `dexaflow compile` to the dbt renderer instead of the Python parser.
    Dbt *DbtConfig `json:"dbt,omitempty" yaml:"dbt,omitempty"`
    // DbtGroups configures dbt projects embedded as task groups in a dag.py (ADR
    // 0043), keyed by the name passed to `dbt_group(name)`. Schedule does not apply
    // to a group (the DAG owns the schedule).
    DbtGroups map[string]*DbtConfig `json:"dbt_groups,omitempty" yaml:"dbt_groups,omitempty"`
    // Tasks holds per-task overrides bound by task_id (ADR 0023). Each entry's
    // key must match a task_id in the compiled DAG; the compiler errors on an
    // unknown id rather than silently dropping it.
    Tasks map[string]*TaskConfig `json:"tasks,omitempty" yaml:"tasks,omitempty"`
    // Alerts declares native on-failure alerting (#424): the scheduler fires the
    // listed rules when a DagRun reaches the terminal failed state, in Go, with no
    // task pod and no Python in the hot path. A Dexaflow deployment concern (not an
    // Airflow DAG attribute), so it lives in dexaflow.yaml and the compiler overlays
    // it onto the produced dag.json.
    Alerts *AlertsConfig `json:"alerts,omitempty" yaml:"alerts,omitempty"`
    // Callbacks scopes the secrets of the attempt that runs the DAG's
    // on_failure_callback and on_success_callback and sets its deadlines
    // (ADR 0113). The compiler overlays it onto dag.json. Nil takes the
    // DAG-level connections: and variables: and the default deadlines.
    Callbacks *CallbacksConfig `json:"callbacks,omitempty" yaml:"callbacks,omitempty"`
    // MinIdleWorkers is the number of idle warm workers the DAG asks to keep
    // for its current version (ADR 0058, ADR 0082): with warm pools on, an
    // unpaused DAG that declares it is prewarmed from the moment a version
    // becomes current. The compiler overlays it onto dag.json; the server
    // clamps it to execution.max_pool_size, and with warm pools off it does
    // nothing. Zero declares none.
    MinIdleWorkers int `json:"min_idle_workers,omitempty" yaml:"min_idle_workers,omitempty"`
    // Compat holds the project's opt-ins that relax an Airflow compatibility
    // refusal (#2444). Nil keeps every refusal.
    Compat *CompatConfig `json:"compat,omitempty" yaml:"compat,omitempty"`
    // Streams declares Dexa Engine streams (ADR 0126), keyed by name. A
    // project with streams and no DAG file compiles with no Python parser;
    // a dag.py places a stream with stream(name). Experimental.
    Streams map[string]*StreamConfig `json:"streams,omitempty" yaml:"streams,omitempty"`
    // DAG holds the DAG fields of a project with no DAG file (streams only,
    // #2948). A dag.py declares them in Python and a dbt: block under
    // dbt.schedule, so the compiler refuses this block next to either.
    DAG *DAGConfig `json:"dag,omitempty" yaml:"dag,omitempty"`
}
```

<a name="DexaflowConfig.ApplyDefaults"></a>
### func \(\*DexaflowConfig\) [ApplyDefaults](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L280>)

```go
func (c *DexaflowConfig) ApplyDefaults()
```

ApplyDefaults fills zero\-valued fields with the defaults declared in the canonical JSON Schema \(internal/domain/schemas/leoflow\-yaml\-schema.json\). Explicit user\-set values are preserved; nested structs \(Build, Registry\) are instantiated when nil so their own defaults can be applied. The method is idempotent: a second call after the first is a no\-op.

Centralizing defaults here \(instead of scattered \`if x == ""\` fallbacks at each consumer\) is what lets the multi\-DAG workspace synthesize a working config when a subdir ships no dexaflow.yaml, while keeping the resolved values debuggable from one place.

<a name="DexaflowConfig.BakedFileAllowed"></a>
### func \(\*DexaflowConfig\) [BakedFileAllowed](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L206>)

```go
func (c *DexaflowConfig) BakedFileAllowed(rel string) bool
```

BakedFileAllowed reports whether rel, a context\-relative slash path as the secret warnings print it, is listed in allow\_baked\_files. An entry matches after cleaning \("./.env" and ".aws/" name .env and .aws\); a bare name only matches at the project root.

<a name="DexaflowConfig.StreamNames"></a>
### func \(\*DexaflowConfig\) [StreamNames](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L118>)

```go
func (c *DexaflowConfig) StreamNames() []string
```

StreamNames returns the names of the declared streams in sorted order, so every walk over the map, and every error it reports, is the same from one compile to the next.

<a name="DexaflowConfig.Validate"></a>
### func \(\*DexaflowConfig\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L319>)

```go
func (c *DexaflowConfig) Validate() error
```

Validate checks the DexaflowConfig against the canonical dexaflow.yaml schema and returns a joined error describing every violation, or nil when valid.

<a name="DexaflowConfig.ValidateAllowBakedFiles"></a>
### func \(\*DexaflowConfig\) [ValidateAllowBakedFiles](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L184>)

```go
func (c *DexaflowConfig) ValidateAllowBakedFiles() error
```

ValidateAllowBakedFiles refuses an allow\_baked\_files entry that could never match a path the build warns about, so an author is not left believing a warning was acknowledged: an entry is one exact path relative to the project file, with forward slashes, no glob, and inside the project.

<a name="DexaflowConfig.ValidateDockerfileValues"></a>
### func \(\*DexaflowConfig\) [ValidateDockerfileValues](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dockerfile_values.go#L148>)

```go
func (c *DexaflowConfig) ValidateDockerfileValues() error
```

ValidateDockerfileValues refuses every value a generated Dockerfile \(or its .dockerignore\) would interpolate in a form the Dockerfile format or Docker's operand lexer would give a meaning the author did not write.

It lives here rather than in the renderer because the renderer only runs under \`compile \-\-build\`: \`validate\` and plain \`compile\` used to call such a project valid, and the refusal first arrived on the CI runner about to build it \(\#1268\). Validate calls it, so every command that reads a dexaflow.yaml gets it, and both Dockerfile generators call it too, so a new generator that takes a config cannot skip it by forgetting a helper.

Every check runs on the RAW value, under the name the author wrote, before any filepath.Clean or filepath.Base: those transforms hide the defect rather than solve it \("evil\\nstuff/.." cleans to "."\).

<a name="DigestRequirement"></a>
## type [DigestRequirement](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/require_digest.go#L12>)

DigestRequirement is deploy.require\_digest \(\#1703\): what registering a version, or making one current again, does with an image that is not pinned by a full sha256 digest. A tag can name other bytes tomorrow, and nodes that pulled it at different times can run different code for one version.

```go
type DigestRequirement string
```

<a name="DigestRequireOff"></a>The values of deploy.require\_digest.

```go
const (
    // DigestRequireOff accepts any image, as every release before the setting
    // did. The default.
    DigestRequireOff DigestRequirement = "off"
    // DigestRequireWarn accepts an unpinned image with a warning in the
    // register's answer, a log line and a count, so an operator can find the
    // pipelines to fix before enforcing.
    DigestRequireWarn DigestRequirement = "warn"
    // DigestRequireEnforce refuses an unpinned image at register.
    DigestRequireEnforce DigestRequirement = "enforce"
)
```

<a name="ParseDigestRequirement"></a>
### func [ParseDigestRequirement](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/require_digest.go#L36>)

```go
func ParseDigestRequirement(s string) (DigestRequirement, error)
```

ParseDigestRequirement reads a configured deploy.require\_digest: "" is DigestRequireOff, and any value other than off, warn or enforce is an error naming the key.

<a name="DigestRequirement.Active"></a>
### func \(DigestRequirement\) [Active](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/require_digest.go#L48>)

```go
func (r DigestRequirement) Active() bool
```

Active reports whether r checks images at all \(warn or enforce\).

<a name="DigestRequirement.CheckCurrentImage"></a>
### func \(DigestRequirement\) [CheckCurrentImage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/require_digest.go#L76>)

```go
func (r DigestRequirement) CheckCurrentImage(image string) (warning string, err error)
```

CheckCurrentImage is CheckImage for making a registered version current again \(a rollback\): the same decision, with a way out that fits a version already registered.

<a name="DigestRequirement.CheckImage"></a>
### func \(DigestRequirement\) [CheckImage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/require_digest.go#L56>)

```go
func (r DigestRequirement) CheckImage(image string) (warning string, err error)
```

CheckImage applies r to the image of a version being registered. A pinned image \(IsDigestPinned\), and any image while r is off, returns nothing. Under warn an unpinned image returns the warning to give; under enforce it returns the refusal, which is the client's to fix.

<a name="Execution"></a>
## type [Execution](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L422-L459>)

Execution carries executor\-specific placement and scheduling hints for a task. Every field beyond NodeSelector/Tolerations/ServiceAccount is applied only by the Kubernetes executor; Lite \(subprocess, no pods\) ignores them.

```go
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
```

<a name="ExecutionMode"></a>
## type [ExecutionMode](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L50>)

ExecutionMode is a reserved field. Since the inline http\_api task type was removed every task runs inside a worker pod, so "pod" is its only value and nothing reads it. It stays in the schema because dag.json is closed \(additionalProperties: false\) and artifacts that carry it must keep validating \(\#521\).

```go
type ExecutionMode string
```

<a name="ExecutionModePod"></a>Supported execution modes. See docs/api/dag\-schema.json.

```go
const (
    // ExecutionModePod runs a task inside a worker pod via the agent.
    ExecutionModePod ExecutionMode = "pod"
)
```

<a name="ExecutionPolicy"></a>
## type [ExecutionPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L96-L122>)

ExecutionPolicy is the operator's allowlist of task execution fields, service accounts and images \(issues \#629 and \#537 C2\). A nil \*ExecutionPolicy allows everything, so callers need not branch on it.

```go
type ExecutionPolicy struct {
    // contains filtered or unexported fields
}
```

<a name="DenyAllExecutionPolicy"></a>
### func [DenyAllExecutionPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L306>)

```go
func DenyAllExecutionPolicy() *ExecutionPolicy
```

DenyAllExecutionPolicy allows no governed field. It is the safe reading of a configuration that failed to parse.

<a name="ParseExecutionPolicy"></a>
### func [ParseExecutionPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L126>)

```go
func ParseExecutionPolicy(c ExecutionPolicyConfig) (*ExecutionPolicy, error)
```

ParseExecutionPolicy validates the configured allowlist. It returns nil \(allow everything\) when nothing is restricted, which is the default.

<a name="ExecutionPolicy.CheckImage"></a>
### func \(\*ExecutionPolicy\) [CheckImage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L526>)

```go
func (p *ExecutionPolicy) CheckImage(image string) error
```

CheckImage returns why the DAG image may not run under the policy, or nil. An empty image is not checked: it is refused elsewhere.

<a name="ExecutionPolicy.CheckLabels"></a>
### func \(\*ExecutionPolicy\) [CheckLabels](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L449>)

```go
func (p *ExecutionPolicy) CheckLabels(labels map[string]string) error
```

CheckLabels returns why labels from outside the DAG \(an admission hook's change\) may not be set under the policy: one refusal per denied key=value pair, in key order, or nil.

<a name="ExecutionPolicy.CheckPriorityClass"></a>
### func \(\*ExecutionPolicy\) [CheckPriorityClass](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L499>)

```go
func (p *ExecutionPolicy) CheckPriorityClass(pc string) error
```

CheckPriorityClass returns why pc may not be used under the policy, or nil. Like CheckServiceAccount, it is for a value that did not come from the DAG.

<a name="ExecutionPolicy.CheckServiceAccount"></a>
### func \(\*ExecutionPolicy\) [CheckServiceAccount](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L470>)

```go
func (p *ExecutionPolicy) CheckServiceAccount(sa string) error
```

CheckServiceAccount returns why sa may not be used under the policy, or nil. It is the service account rule of CheckTask on its own, for a value that did not come from the DAG \(an admission hook's change, ADR 0100 §4\).

<a name="ExecutionPolicy.CheckSpec"></a>
### func \(\*ExecutionPolicy\) [CheckSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L508>)

```go
func (p *ExecutionPolicy) CheckSpec(spec *DAGSpec) error
```

CheckSpec returns every refusal across the DAG's tasks, or nil.

<a name="ExecutionPolicy.CheckTask"></a>
### func \(\*ExecutionPolicy\) [CheckTask](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L393>)

```go
func (p *ExecutionPolicy) CheckTask(t TaskSpec) error
```

CheckTask returns why the task may not run under the policy, or nil.

<a name="ExecutionPolicy.ForTenant"></a>
### func \(\*ExecutionPolicy\) [ForTenant](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L267>)

```go
func (p *ExecutionPolicy) ForTenant(tenant string) *ExecutionPolicy
```

ForTenant returns the policy for a task of the named tenant: the tenant's entry, else the "\*" entry, else the global policy itself. It allocates nothing, so the dispatcher calls it per attempt.

<a name="ExecutionPolicy.HasTenants"></a>
### func \(\*ExecutionPolicy\) [HasTenants](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L247>)

```go
func (p *ExecutionPolicy) HasTenants() bool
```

HasTenants reports whether any per\-tenant entry is configured, so a caller that must look tenant names up does so only then.

<a name="ExecutionPolicy.TenantKeys"></a>
### func \(\*ExecutionPolicy\) [TenantKeys](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L252>)

```go
func (p *ExecutionPolicy) TenantKeys() []string
```

TenantKeys returns the configured tenant entries' keys, "\*" included.

<a name="ExecutionPolicyConfig"></a>
## type [ExecutionPolicyConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L42-L71>)

ExecutionPolicyConfig is executor.defaults.execution\_allowlist as configured.

```go
type ExecutionPolicyConfig struct {
    // Fields lists the governed fields a DAG author may set. Unset (nil) or "*"
    // allows every one; "none" or an explicitly empty list allows none.
    Fields []string
    // PriorityClasses, when not empty, lists the only values a task's
    // priority_class_name may take.
    PriorityClasses []string
    // ServiceAccounts, when not empty, lists the only execution.service_account
    // values a task may name (issue #537 C2). A task that names none runs as the
    // operator's default task ServiceAccount and is not checked.
    ServiceAccounts []string
    // Images, when not empty, lists the DAG images that may run (issue #537
    // C2): an exact image reference, or a prefix ending in "*" (for example
    // "registry.example.com/team-a/*"). A lone "*" allows any image.
    Images []string
    // DeniedServiceAccounts lists execution.service_account values no task may
    // name, whatever ServiceAccounts allows: the control plane's own accounts
    // when task pods share its namespace, so a DAG cannot take their cloud
    // identity. Unlike ServiceAccounts, an empty list denies nothing.
    DeniedServiceAccounts []string
    // DeniedLabels lists "key=value" pod labels no task may declare: the
    // control plane's selector labels, so a task pod is never selected by the
    // control plane's NetworkPolicy or Service.
    DeniedLabels []string
    // Tenants narrows ServiceAccounts and Images per tenant, by tenant name
    // (issue #2686). A task must pass both the global lists and its tenant's.
    // The key "*" applies to every tenant without an entry of its own; with no
    // "*", such a tenant gets only the global lists.
    Tenants map[string]TenantExecutionAllowlist
}
```

<a name="ExternalTaskMarkerSpec"></a>
## type [ExternalTaskMarkerSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_task_marker.go#L18-L24>)

ExternalTaskMarkerSpec is Airflow's ExternalTaskMarker \(ADR 0103 item 6, \#2344\): the task runs \`true\`, and clearing it also clears ExternalTaskID and its downstream tasks in the runs of ExternalDagID at the same logical date, in the same tenant.

```go
type ExternalTaskMarkerSpec struct {
    ExternalDagID  string `json:"external_dag_id"`
    ExternalTaskID string `json:"external_task_id"`
    // RecursionDepth is how many DAGs deep the clear may follow markers; 0
    // means DefaultMarkerRecursionDepth.
    RecursionDepth int `json:"recursion_depth,omitempty"`
}
```

<a name="ExternalTaskMarkerSpec.Depth"></a>
### func \(ExternalTaskMarkerSpec\) [Depth](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_task_marker.go#L27>)

```go
func (m ExternalTaskMarkerSpec) Depth() int
```

Depth is the marker's recursion depth with the default applied.

<a name="ExternalWaitSpec"></a>
## type [ExternalWaitSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_wait.go#L38-L48>)

ExternalWaitSpec is what an external\_wait task waits for \(ADR 0103 item 1\). ExternalTaskIDs empty means the whole run of ExternalDagID; the states are then run states, otherwise task states. Zero durations take the defaults.

```go
type ExternalWaitSpec struct {
    ExternalDagID         string   `json:"external_dag_id"`
    ExternalTaskIDs       []string `json:"external_task_ids,omitempty"`
    AllowedStates         []string `json:"allowed_states,omitempty"`
    FailedStates          []string `json:"failed_states,omitempty"`
    SkippedStates         []string `json:"skipped_states,omitempty"`
    ExecutionDeltaSeconds int64    `json:"execution_delta_seconds,omitempty"`
    CheckExistence        bool     `json:"check_existence,omitempty"`
    PokeIntervalSeconds   int64    `json:"poke_interval_seconds,omitempty"`
    TimeoutSeconds        int64    `json:"timeout_seconds,omitempty"`
}
```

<a name="ExternalWaitSpec.Allowed"></a>
### func \(\*ExternalWaitSpec\) [Allowed](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_wait.go#L51>)

```go
func (w *ExternalWaitSpec) Allowed() []string
```

Allowed returns the allowed states, success when none is set.

<a name="ExternalWaitSpec.PokeInterval"></a>
### func \(\*ExternalWaitSpec\) [PokeInterval](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_wait.go#L61>)

```go
func (w *ExternalWaitSpec) PokeInterval() time.Duration
```

PokeInterval is how long a wait whose target is not met sleeps before the next look, when no event wakes it first. It is never under MinExternalWaitPokeInterval.

<a name="ExternalWaitSpec.TargetLogicalDate"></a>
### func \(\*ExternalWaitSpec\) [TargetLogicalDate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_wait.go#L78>)

```go
func (w *ExternalWaitSpec) TargetLogicalDate(own time.Time) time.Time
```

TargetLogicalDate is the logical date of the run the wait looks at: the waiting run's own, minus execution\_delta.

<a name="ExternalWaitSpec.Timeout"></a>
### func \(\*ExternalWaitSpec\) [Timeout](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/external_wait.go#L69>)

```go
func (w *ExternalWaitSpec) Timeout() time.Duration
```

Timeout is how long the task may wait in total, from its first deferral.

<a name="HistoricalMetrics"></a>
## type [HistoricalMetrics](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dashboard.go#L14-L17>)

HistoricalMetrics holds run\- and task\-instance counts grouped by state over a time window, keyed by the Dexaflow state name \(e.g. "success", "up\_for\_retry"\).

```go
type HistoricalMetrics struct {
    RunStates map[string]int
    TIStates  map[string]int
}
```

<a name="ImportError"></a>
## type [ImportError](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/import_error.go#L9-L20>)

ImportError is a DAG parse/compile failure surfaced as Airflow's "Import Errors" banner on the home dashboard. It is keyed by Filename; a successful re\-import of the same file clears it. The \`dexaflow lite\` watcher writes these on a failed compile and removes them on the next good compile.

```go
type ImportError struct {
    // ID is the stable identifier of the error record.
    ID  string
    // Filename is the DAG source path that failed to import.
    Filename string
    // StackTrace is the human-readable parse/compile error (traceback).
    StackTrace string
    // BundleName is the originating bundle (empty when unknown).
    BundleName string
    // Timestamp is when the error was recorded.
    Timestamp time.Time
}
```

<a name="PackageIndex"></a>
## type [PackageIndex](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_inputs.go#L32-L39>)

PackageIndex is a Python package index that replaces PyPI for the dependencies of the image. Its credentials are read from the environment of the build, never written in the URL.

```go
type PackageIndex struct {
    // URL is the index's simple API, such as https://pypi.example.com/simple.
    URL string `json:"url" yaml:"url"`
    // UsernameEnv is the environment variable holding the user name.
    UsernameEnv string `json:"username_env,omitempty" yaml:"username_env,omitempty"`
    // PasswordEnv is the environment variable holding the password or token.
    PasswordEnv string `json:"password_env,omitempty" yaml:"password_env,omitempty"`
}
```

<a name="PackageIndex.IndexURL"></a>
### func \(\*PackageIndex\) [IndexURL](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/build_inputs.go#L142>)

```go
func (p *PackageIndex) IndexURL(lookup func(string) (string, bool)) (string, error)
```

IndexURL returns the URL a build installs from: URL with the credentials of UsernameEnv and PasswordEnv, read with lookup \(os.LookupEnv\), or URL as written when it declares none. A declared variable that is not set is an error naming it, so a build never runs anonymously against an index that wants a credential.

<a name="PageCursor"></a>
## type [PageCursor](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/page_cursor.go#L11-L15>)

PageCursor is a keyset position in a list ordered newest first: the next page holds the rows strictly before \(At, Key\). Key breaks ties between rows with the same At: the run id for dag runs, the entry id for the audit log. Total is the number of rows the list had when the cursor was issued, so a later page reports it instead of counting the whole filtered set again; 0 means unknown, and the page counts.

```go
type PageCursor struct {
    At    time.Time
    Key   string
    Total int
}
```

<a name="ParamSpec"></a>
## type [ParamSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L220-L226>)

ParamSpec is one author\-declared DAG\-run parameter: a default value and the JSON Schema its trigger\-time conf value is validated against. Both are carried as raw JSON so an arbitrary default and an arbitrary schema round\-trip verbatim. Schema is \{\} \(or absent\) when the author declared a bare default with no constraints, in which case any conf value for that key is accepted.

```go
type ParamSpec struct {
    // Default is the value merged into a run's conf when the trigger omits this
    // key. Absent (omitempty, len 0) means the param is REQUIRED: the trigger
    // must supply it: as distinct from an explicit JSON null default.
    Default json.RawMessage `json:"default,omitempty"`
    Schema  json.RawMessage `json:"schema,omitempty"`
}
```

<a name="Pool"></a>
## type [Pool](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/pool.go#L8-L13>)

Pool is a named, tenant\-scoped, cross\-DAG task\-concurrency budget \(Airflow's pool\). Slots is the cap: a task in the pool is admitted to \`queued\` only while the pool has a free slot, counting queued\+running task instances across every DAG \(ADR 0053 Stage 3\). IsDefault marks the implicit default\_pool a task with no declared pool falls back to. Pools are a Pro\-only concept.

```go
type Pool struct {
    Name        string
    Slots       int
    Description string
    IsDefault   bool
}
```

<a name="PoolUsage"></a>
## type [PoolUsage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/pool.go#L24-L29>)

PoolUsage is a pool's per\-state occupancy in slots, feeding the Airflow PoolResponse slot fields: each task instance counts its pool\_slots, the size the admission gate charges it \(ADR 0066\), not 1. The slots admission actually spends are queued\+running; scheduled and deferred are reported for the UI but do not hold a slot.

```go
type PoolUsage struct {
    Running   int
    Queued    int
    Scheduled int
    Deferred  int
}
```

<a name="PythonDeprecation"></a>
## type [PythonDeprecation](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/python.go#L15-L30>)

PythonDeprecation records why a published Python line is on its way out and when it stops being published. It is read from the authoring schema rather than declared in Go so that the enum and the deprecation notes cannot drift apart: they are two fields of the same object.

```go
type PythonDeprecation struct {
    // Version is the deprecated python_version value, e.g. "3.10".
    Version string `json:"-"`
    // EOL is the upstream CPython end-of-life date (YYYY-MM-DD). After it,
    // docker-library/python stops rebuilding the line and the base image stops
    // receiving OS security updates.
    EOL string `json:"eol"`
    // RemoveAfter is the date after which the release stops publishing a base
    // image for this line (YYYY-MM-DD).
    RemoveAfter string `json:"remove_after"`
    // Replacement is the version an author should move to.
    Replacement string `json:"replacement"`
    // Reason is the human-readable justification, quoted verbatim in the CLI
    // warning so the author gets the argument and not just a verdict.
    Reason string `json:"reason"`
}
```

<a name="DeprecatedPythonVersion"></a>
### func [DeprecatedPythonVersion](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/python.go#L134>)

```go
func DeprecatedPythonVersion(v string) (PythonDeprecation, bool)
```

DeprecatedPythonVersion reports the deprecation record for v, if the schema carries one. The second result is false for a version that is fine.

<a name="RetiredPythonVersion"></a>
### func [RetiredPythonVersion](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/python.go#L151>)

```go
func RetiredPythonVersion(v string) (PythonDeprecation, bool)
```

RetiredPythonVersion reports the record of a Python line that is no longer published, if the schema carries one. Such a line is not in the enum, so Validate refuses it; the record is what lets the refusal name the replacement.

<a name="RegistryConfig"></a>
## type [RegistryConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L217-L225>)

RegistryConfig describes where the built image is pushed and how it is tagged.

```go
type RegistryConfig struct {
    URL string `json:"url,omitempty" yaml:"url,omitempty"`
    // AuthMethod is where the CLI reads the registry credential: auto (the
    // default), docker_config or cloud; env and iam still load, deprecated
    // (build.ParseAuthMethod, ADR 0080).
    AuthMethod  string `json:"auth_method,omitempty" yaml:"auth_method,omitempty"`
    ImageName   string `json:"image_name,omitempty" yaml:"image_name,omitempty"`
    TagStrategy string `json:"tag_strategy,omitempty" yaml:"tag_strategy,omitempty"`
}
```

<a name="RemoteBuilderConfig"></a>
## type [RemoteBuilderConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/remote_builder.go#L13-L19>)

RemoteBuilderConfig is build.remote\_builder in dexaflow.yaml, and remote\_builder in a workspace file's defaults and targets: the remote builder that builds the DAG image when a real build is needed \(path 4 of ADR 0073, ADR 0083\). One backend is set.

```go
type RemoteBuilderConfig struct {
    // CloudBuild builds on Google Cloud Build through the gcloud CLI.
    CloudBuild *CloudBuildConfig `json:"cloud_build,omitempty" yaml:"cloud_build,omitempty"`
    // BuildKit builds on the in-cluster BuildKit daemon the Helm chart runs
    // (builder.enabled), through buildctl and kubectl.
    BuildKit *BuildKitConfig `json:"buildkit,omitempty" yaml:"buildkit,omitempty"`
}
```

<a name="RemoteBuilderConfig.Validate"></a>
### func \(\*RemoteBuilderConfig\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/remote_builder.go#L89>)

```go
func (r *RemoteBuilderConfig) Validate(prefix string) error
```

Validate refuses a remote builder a build could not use, naming the field under prefix \(build.remote\_builder in dexaflow.yaml\).

<a name="ResourceQuantity"></a>
## type [ResourceQuantity](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L409-L417>)

ResourceQuantity expresses CPU, memory, and ephemeral\-storage in Kubernetes notation.

```go
type ResourceQuantity struct {
    CPU    string `json:"cpu,omitempty" yaml:"cpu,omitempty"`
    Memory string `json:"memory,omitempty" yaml:"memory,omitempty"`
    // EphemeralStorage bounds the node-local scratch (writable layer, emptyDir,
    // logs) a task may use. Setting it keeps a runaway task from filling a shared
    // node's disk and evicting its neighbors under disk pressure (ADR 0054).
    // Kubernetes quantity, e.g. "2Gi".
    EphemeralStorage string `json:"ephemeral_storage,omitempty" yaml:"ephemeral_storage,omitempty"`
}
```

<a name="ResourceUnit"></a>
## type [ResourceUnit](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L39-L44>)

ResourceUnit is the operator's resource unit \(executor.unit, ADR 0066 §3\): the CPU and memory one pool slot stands for. A task of pool\_slots N may use at most N units, and a task that declares no CPU or memory gets N units. A nil \*ResourceUnit means no unit is configured and every method is a no\-op, so callers need not branch on it.

```go
type ResourceUnit struct {
    // contains filtered or unexported fields
}
```

<a name="ParseResourceUnit"></a>
### func [ParseResourceUnit](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L51>)

```go
func ParseResourceUnit(c ResourceUnitConfig) (*ResourceUnit, error)
```

ParseResourceUnit parses the configured unit. CPU and memory both empty means no unit \(nil, nil\), whatever enforce and max\_size say. Otherwise both must be valid, positive Kubernetes quantities: a unit with only one dimension would leave the other unbounded, which is the opposite of what a unit is for.

<a name="ResourceUnit.Apply"></a>
### func \(\*ResourceUnit\) [Apply](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L108>)

```go
func (u *ResourceUnit) Apply(t TaskSpec) *Resources
```

Apply returns the resources a task's pod gets. With no unit it returns the task's resources unchanged \(nil when it declares none\). With a unit:

- A task that declares no cpu or memory gets requests = limits = pool\_slots x unit \(Guaranteed QoS\), as ADR 0066 §3 says.
- A value the task declares is never changed: the engine does not clamp or rewrite an author's resources.
- A missing request follows the declared limit of the same dimension, the value Kubernetes itself would give it, else pool\_slots x unit.
- A missing limit is pool\_slots x unit, or the declared request when that is larger, which only a misfit tolerated under enforce: warn can be. That task then runs with its own resources, as warn promises.

So every task ends up with a cpu and memory limit, and requests are never above limits, which the API server would reject. The task is not modified.

<a name="ResourceUnit.Check"></a>
### func \(\*ResourceUnit\) [Check](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L204>)

```go
func (u *ResourceUnit) Check(t TaskSpec) (warned, refused error)
```

Check decides a task against the unit. refused is a misfit that must stop it \(registration fails, dispatch refuses\). warned is a misfit tolerated under enforce: warn, which the caller logs and counts and then lets through. A task over max\_size is always refused: pool\_slots is new with the unit, so no task that ran before can trip it. Nil unit: both nil.

<a name="ResourceUnit.CheckSpec"></a>
### func \(\*ResourceUnit\) [CheckSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L220>)

```go
func (u *ResourceUnit) CheckSpec(d *DAGSpec) (warned []error, refused error)
```

CheckSpec runs Check on every task of the DAG: refused is the first refusal, warned every tolerated misfit. Nil unit: both nil.

<a name="ResourceUnit.WarmEligible"></a>
### func \(\*ResourceUnit\) [WarmEligible](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L253>)

```go
func (u *ResourceUnit) WarmEligible(t TaskSpec) bool
```

WarmEligible reports whether a task may be placed on a warm pod. A warm pod is one unit, so with a unit set only a size\-1 task that declares no resources fits on it; any other task takes a dedicated pod. Without a unit every task is eligible, as before.

<a name="ResourceUnit.WarmResources"></a>
### func \(\*ResourceUnit\) [WarmResources](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L238>)

```go
func (u *ResourceUnit) WarmResources() *Resources
```

WarmResources is what a warm pod \(ADR 0058\) gets while a unit is set: one unit as requests and limits. Nil without a unit, leaving warm pods as before.

<a name="ResourceUnitConfig"></a>
## type [ResourceUnitConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L27-L32>)

ResourceUnitConfig is the executor.unit section as configured.

```go
type ResourceUnitConfig struct {
    CPU     string
    Memory  string
    Enforce string // "" means UnitEnforceRefuse
    MaxSize int    // 0 means DefaultUnitMaxSize
}
```

<a name="Resources"></a>
## type [Resources](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L395-L405>)

Resources holds Kubernetes\-style resource requests and limits for a task.

```go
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
```

<a name="RunTaskInstance"></a>
## type [RunTaskInstance](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L314-L318>)

RunTaskInstance is a task instance listed across a DAG's runs \(\#1929\), with what its run adds: the run's logical date and the label of the version the run is pinned to.

```go
type RunTaskInstance struct {
    TaskInstance
    RunLogicalDate time.Time
    RunVersion     string
}
```

<a name="SafeError"></a>
## type [SafeError](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/safe_error.go#L29-L35>)

SafeError carries a message Dexaflow composed itself, attached to one of the sentinel classes above. It exists so the API boundary can tell "a phrase we wrote for the caller" apart from "whatever text the failure happened to carry".

The distinction is a security boundary, not a style choice. A repository error usually wraps a driver error, and a \*pgconn.PgError renders itself as "severity: message \(SQLSTATE code\)" with the constraint, table and column names of our schema inside the message. Echoing that to an authenticated tenant of a multi\-tenant control plane is schema disclosure \(CWE\-209\). The API therefore returns Message verbatim and replaces everything else with a constant phrase, logging the real error instead.

That inverts the safe/unsafe default: a new error is opaque to clients until someone deliberately writes it as a SafeError, so a newly wrapped driver error cannot leak by omission.

Message is returned to API clients verbatim. Never interpolate a driver, filesystem, or network error into it: pass the caller\-facing facts \(a role name, a declared variable, a configured cap\) and let the underlying error reach the log through the wrap chain.

```go
type SafeError struct {
    // Message is the client-facing phrase, without the class's own wording.
    Message string
    // Class is the sentinel this failure belongs to (ErrValidation,
    // ErrConflict, ErrNotFound, ...). errors.Is sees it through Unwrap.
    Class error
}
```

<a name="SafeError.ClientMessage"></a>
### func \(\*SafeError\) [ClientMessage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/safe_error.go#L51>)

```go
func (e *SafeError) ClientMessage() string
```

ClientMessage returns the phrase that may be shown to an API client.

<a name="SafeError.Error"></a>
### func \(\*SafeError\) [Error](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/safe_error.go#L40>)

```go
func (e *SafeError) Error() string
```

Error renders "\<message\>: \<class\>", identical to what fmt.Errorf\("\<message\>: %w", class\) produced before, so logs and error strings are unchanged.

<a name="SafeError.Unwrap"></a>
### func \(\*SafeError\) [Unwrap](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/safe_error.go#L48>)

```go
func (e *SafeError) Unwrap() error
```

Unwrap returns the sentinel class so errors.Is keeps working.

<a name="SecretReach"></a>
## type [SecretReach](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L26-L29>)

SecretReach is what the tasks of a DAG version receive of one secret kind under a scoping policy: the whole tenant vault \(All\), or the named secrets.

```go
type SecretReach struct {
    All   bool
    Names []string
}
```

<a name="SecretUseGate"></a>
## type [SecretUseGate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L125-L134>)

SecretUseGate keeps a principal that may deploy but not use secrets \(use:variable, use:connection\) from widening what a DAG's tasks receive: a version it registers, or makes current, may reach only the secrets the DAG's current version already reaches. Deploying runs the author's code with the DAG's secrets, so without it a deploy\-only principal reads every secret of the tenant by deploying a DAG that prints its environment.

```go
type SecretUseGate struct {
    // Policy is the server's auth.secret_scoping. Under off every task
    // receives the whole vault, so the gate has nothing to hold and lets
    // everything through.
    Policy string
    // MayUseVariables and MayUseConnections say the principal holds
    // use:variable and use:connection, which lift the gate for that kind.
    MayUseVariables   bool
    MayUseConnections bool
}
```

<a name="SecretUseGate.Check"></a>
### func \(SecretUseGate\) [Check](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L177>)

```go
func (g SecretUseGate) Check(current *DAGSpec, target DAGSpec) error
```

Check admits target, an already registered version, as the DAG's current version in place of current: it may reach only what current reaches.

<a name="SecretUseGate.Open"></a>
### func \(SecretUseGate\) [Open](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L137>)

```go
func (g SecretUseGate) Open() bool
```

Open reports whether the gate lets everything through.

<a name="SecretUseGate.Stamp"></a>
### func \(SecretUseGate\) [Stamp](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/secret_use.go#L147>)

```go
func (g SecretUseGate) Stamp(current *DAGSpec, next *DAGSpec) error
```

Stamp admits next as a new version of a DAG whose current version is current \(nil for a new DAG\). Under permissive, a version that would receive the whole vault of a kind its current version does not is marked declared\-only for that kind instead of refused, so a deploy\-only principal can still push a DAG that uses no secrets. A version that declares a name its current version does not reach is refused with ErrSecretUseDenied.

<a name="SourcePackage"></a>
## type [SourcePackage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L208-L213>)

SourcePackage is a source\-mode version's project files \(ADR 0125\): Data is the base64 \(standard encoding\) of a gzip compressed tar, and SHA256 the hex SHA\-256 of the decoded bytes. Entry is the DAG source's path in the package, a .py file at its root whose content is the spec's Source. The executor ships Data in a pod annotation, so MaxSourceModeBytes caps its encoded length.

```go
type SourcePackage struct {
    Format string `json:"format"`
    Entry  string `json:"entry"`
    SHA256 string `json:"sha256"`
    Data   string `json:"data"`
}
```

<a name="StagingConfig"></a>
## type [StagingConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L231-L235>)

StagingConfig is the opt\-in per\-DAG\-run shared staging volume \(ADR 0022\). Size is a Kubernetes quantity \(e.g. "5Gi"\); StorageClass empty uses the cluster default RWX class.

```go
type StagingConfig struct {
    Enabled      bool   `json:"enabled" yaml:"enabled"`
    Size         string `json:"size,omitempty" yaml:"size,omitempty"`
    StorageClass string `json:"storage_class,omitempty" yaml:"storage_class,omitempty"`
}
```

<a name="StagingVolumeState"></a>
## type [StagingVolumeState](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/staging_volume.go#L9-L21>)

StagingVolumeState is a tracked per\-run staging volume joined with its DAG run's state, used by the GC to decide deletion \(ADR 0022\). RunState is empty when the run row is gone \(orphan\); RunEndedAt is the run's terminal time, used for the post\-terminal TTL on failed runs.

```go
type StagingVolumeState struct {
    // PVCName is the staging PersistentVolumeClaim's name.
    PVCName string
    // RunState is the DAG run's state ("success", "failed", "running", …), or
    // empty when the run no longer exists.
    RunState string
    // RunEndedAt is when the run reached a terminal state, if known.
    RunEndedAt *time.Time
    // CreatedAt is when the volume was provisioned. The GC never deletes a volume
    // younger than the TTL when its run cannot be resolved, so a lookup miss can
    // never reclaim an active run's fresh volume.
    CreatedAt time.Time
}
```

<a name="StreamCatalog"></a>
## type [StreamCatalog](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L277-L281>)

StreamCatalog is the catalog table a sink publishes through: the catalog's managed connection, the namespace levels and the table name.

```go
type StreamCatalog struct {
    ConnID    string   `json:"conn_id"`
    Namespace []string `json:"namespace"`
    Table     string   `json:"table"`
}
```

<a name="StreamCatalogConfig"></a>
## type [StreamCatalogConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L100-L104>)

StreamCatalogConfig names the Iceberg REST catalog a sink publishes through and the table in it. Namespace levels are separated by dots.

```go
type StreamCatalogConfig struct {
    Connection string `json:"connection" yaml:"connection"`
    Namespace  string `json:"namespace" yaml:"namespace"`
    Table      string `json:"table" yaml:"table"`
}
```

<a name="StreamConfig"></a>
## type [StreamConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L21-L64>)

StreamConfig is one entry of the streams: section of dexaflow.yaml \(ADR 0126, Dexa Engine\): extract from a source, apply an optional SQL transform, load into a sink. The map key is the stream's name, which names its task group and prefixes its plan, data and commit task ids. Experimental: the compiler refuses a stream unless DEXAFLOW\_EXPERIMENTAL\_ENGINE is set.

```go
type StreamConfig struct {
    // Source is where the stream reads.
    Source StreamSourceConfig `json:"source" yaml:"source"`
    // Transform is the optional SQL applied to the rows read. A stream may
    // also take its SQL from the file streams/<name>.sql next to
    // dexaflow.yaml; declaring both is an error.
    Transform *StreamTransformConfig `json:"transform,omitempty" yaml:"transform,omitempty"`
    // Sink is where the stream loads.
    Sink StreamSinkConfig `json:"sink" yaml:"sink"`
    // Mode is the load mode (ADR 0127 item 11): replace (the default),
    // append or merge.
    Mode StreamMode `json:"mode,omitempty" yaml:"mode,omitempty"`
    // UniqueKey lists the columns a merge matches rows on, as dbt names it
    // (ADR 0134). Required by merge and refused by the other modes.
    UniqueKey []string `json:"unique_key,omitempty" yaml:"unique_key,omitempty"`
    // Key is the earlier name of UniqueKey, still accepted; a stream sets
    // one of the two.
    Key []string `json:"key,omitempty" yaml:"key,omitempty"`
    // CursorColumn makes the stream incremental (ADR 0128 item 3): each run
    // reads the rows past the cursor the previous run committed.
    CursorColumn string `json:"cursor_column,omitempty" yaml:"cursor_column,omitempty"`
    // SafetyLagSeconds is the longest time a source transaction may stay
    // open (ADR 0128 item 3). Only with CursorColumn.
    SafetyLagSeconds *int `json:"safety_lag_seconds,omitempty" yaml:"safety_lag_seconds,omitempty"`
    // OnSchemaChange is what a new plan does with a changed source schema
    // (ADR 0128 item 7): fail (the default), add_columns or ignore (dbt's
    // name, ADR 0134; ignore_new is still accepted).
    OnSchemaChange StreamSchemaChange `json:"on_schema_change,omitempty" yaml:"on_schema_change,omitempty"`
    // UnknownTypes is what a plan does with a column type that has no
    // mapping in the source's or the sink's type table (ADR 0128 item 6):
    // text (the default) reads it as the source's own text, fail refuses it.
    UnknownTypes StreamUnknownTypes `json:"unknown_types,omitempty" yaml:"unknown_types,omitempty"`
    // OnBadValue is what a read does with a value its column cannot hold
    // (ADR 0128 item 6): rescue keeps the row and puts the value's text in
    // the _rescued_data column, fail stops the read. Absent is the source's
    // default, fail for Postgres.
    OnBadValue StreamOnBadValue `json:"on_bad_value,omitempty" yaml:"on_bad_value,omitempty"`
    // DataTasks is how many data tasks read the stream in parallel, fixed at
    // compile time (ADR 0126 item 11): 1 (the default) to MaxStreamDataTasks.
    // The plan spreads its splits over them, a data task with no split skips
    // itself, and a source view that cannot cross pods reads on the first
    // one only (ADR 0128 item 1).
    DataTasks int `json:"data_tasks,omitempty" yaml:"data_tasks,omitempty"`
}
```

<a name="StreamConfig.MergeKey"></a>
### func \(\*StreamConfig\) [MergeKey](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L108>)

```go
func (s *StreamConfig) MergeKey() []string
```

MergeKey is the stream's merge key, from unique\_key or its earlier name key.

<a name="StreamFormat"></a>
## type [StreamFormat](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L97>)

StreamFormat is what a sink writes: files of a format, or a warehouse table loaded from them. Empty means StreamFormatParquet.

```go
type StreamFormat string
```

<a name="StreamFormatParquet"></a>

```go
const (
    // StreamFormatParquet is Apache Parquet, the first sink format (ADR 0129
    // item 8).
    StreamFormatParquet StreamFormat = "parquet"
    // StreamFormatBigQuery is a BigQuery table (StreamSink.Table), loaded
    // from Parquet files staged under StreamSink.Path in the connection's
    // Cloud Storage bucket and published in one transaction (ADR 0127 item
    // 7, transactional).
    StreamFormatBigQuery StreamFormat = "bigquery"
    // StreamFormatPostgres is a Postgres table (StreamSink.Table, as
    // schema.table) on the sink connection's database, copied into stage
    // tables beside it and published in one transaction (ADR 0127 item 7,
    // transactional). It has no StreamSink.Path.
    StreamFormatPostgres StreamFormat = "postgres"
)
```

<a name="StreamMode"></a>
## type [StreamMode](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L38>)

StreamMode is how a stream's rows land in the sink \(ADR 0127 item 11\).

```go
type StreamMode string
```

<a name="StreamModeReplace"></a>The load modes. Empty means StreamModeReplace.

```go
const (
    // StreamModeReplace swaps the previous generation's data for the new one.
    StreamModeReplace StreamMode = "replace"
    // StreamModeAppend adds the rows of each window.
    StreamModeAppend StreamMode = "append"
    // StreamModeMerge upserts the rows by Key.
    StreamModeMerge StreamMode = "merge"
)
```

<a name="StreamOnBadValue"></a>
## type [StreamOnBadValue](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L83>)

StreamOnBadValue is what a read does with a value its column cannot hold \(ADR 0128 item 6, amendment of 2026\-12\-30\).

```go
type StreamOnBadValue string
```

<a name="StreamOnBadValueRescue"></a>The bad value settings. Empty means the source's own default: fail for Postgres.

```go
const (
    // StreamOnBadValueRescue keeps the row: the column is null and the
    // value's text goes to the _rescued_data column.
    StreamOnBadValueRescue StreamOnBadValue = "rescue"
    // StreamOnBadValueFail fails the read, naming the column and the row.
    StreamOnBadValueFail StreamOnBadValue = "fail"
)
```

<a name="StreamPartitionBy"></a>
## type [StreamPartitionBy](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L235-L238>)

StreamPartitionBy partitions a warehouse table by a date or timestamp column, named as dbt names it; the column's type comes from the rows.

```go
type StreamPartitionBy struct {
    Field       string `json:"field" yaml:"field"`
    Granularity string `json:"granularity,omitempty" yaml:"granularity,omitempty"`
}
```

<a name="StreamRole"></a>
## type [StreamRole](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L22>)

StreamRole is which part of a stream's commit protocol a task performs \(ADR 0127 item 1\).

```go
type StreamRole string
```

<a name="StreamRolePlan"></a>The roles of a stream's tasks.

```go
const (
    // StreamRolePlan fixes the view, the schema and the splits, and returns
    // the generation.
    StreamRolePlan StreamRole = "plan"
    // StreamRoleData reads its splits into attempt scoped staging and returns
    // the path of its done marker.
    StreamRoleData StreamRole = "data"
    // StreamRoleCommit publishes the staged files in the sink's one atomic
    // step.
    StreamRoleCommit StreamRole = "commit"
)
```

<a name="StreamSchemaChange"></a>
## type [StreamSchemaChange](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L52>)

StreamSchemaChange is what a new plan does when the source schema changed \(ADR 0128 item 7\).

```go
type StreamSchemaChange string
```

<a name="StreamSchemaFail"></a>The schema change settings. Empty means StreamSchemaFail.

```go
const (
    // StreamSchemaFail fails the plan.
    StreamSchemaFail StreamSchemaChange = "fail"
    // StreamSchemaAddColumns adds the new columns to the sink.
    StreamSchemaAddColumns StreamSchemaChange = "add_columns"
    // StreamSchemaIgnore reads the planned columns and leaves new ones out,
    // dbt's ignore (ADR 0134).
    StreamSchemaIgnore StreamSchemaChange = "ignore"
    // StreamSchemaIgnoreNew is the earlier name of StreamSchemaIgnore, still
    // accepted; the compiler writes StreamSchemaIgnore.
    StreamSchemaIgnoreNew StreamSchemaChange = "ignore_new"
)
```

<a name="StreamSink"></a>
## type [StreamSink](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L221-L231>)

StreamSink is where a stream writes: a path under a managed connection, in Format. A warehouse format also names its Table; Path is then where the files stage.

```go
type StreamSink struct {
    ConnID      string             `json:"conn_id"`
    Path        string             `json:"path,omitempty"`
    Format      StreamFormat       `json:"format,omitempty"`
    Table       string             `json:"table,omitempty"`
    PartitionBy *StreamPartitionBy `json:"partition_by,omitempty"`
    ClusterBy   []string           `json:"cluster_by,omitempty"`
    // Catalog is the Iceberg REST catalog that publishes the table; nil
    // publishes through the table's own metadata file.
    Catalog *StreamCatalog `json:"catalog,omitempty"`
}
```

<a name="StreamSinkConfig"></a>
## type [StreamSinkConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L84-L96>)

StreamSinkConfig names the managed connection a stream loads into, the location inside it and the format; a warehouse format also names the table, and the location is then where the files stage.

```go
type StreamSinkConfig struct {
    Connection string       `json:"connection" yaml:"connection"`
    Path       string       `json:"path,omitempty" yaml:"path,omitempty"`
    Format     StreamFormat `json:"format,omitempty" yaml:"format,omitempty"`
    Table      string       `json:"table,omitempty" yaml:"table,omitempty"`
    // PartitionBy and ClusterBy lay out a warehouse table when the first
    // load creates it, with dbt's names for the same settings.
    PartitionBy *StreamPartitionBy `json:"partition_by,omitempty" yaml:"partition_by,omitempty"`
    ClusterBy   []string           `json:"cluster_by,omitempty" yaml:"cluster_by,omitempty"`
    // Catalog publishes the table through an Iceberg REST catalog instead
    // of its own metadata file (ADR 0127, amendment of 2026-12-30).
    Catalog *StreamCatalogConfig `json:"catalog,omitempty" yaml:"catalog,omitempty"`
}
```

<a name="StreamSource"></a>
## type [StreamSource](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L207-L211>)

StreamSource is what a stream reads: a table or a query over a managed connection, exactly one of the two.

```go
type StreamSource struct {
    ConnID string `json:"conn_id"`
    Table  string `json:"table,omitempty"`
    Query  string `json:"query,omitempty"`
}
```

<a name="StreamSourceConfig"></a>
## type [StreamSourceConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L68-L72>)

StreamSourceConfig names the managed connection a stream reads and what it reads there: a table or a query, exactly one.

```go
type StreamSourceConfig struct {
    Connection string `json:"connection" yaml:"connection"`
    Table      string `json:"table,omitempty" yaml:"table,omitempty"`
    Query      string `json:"query,omitempty" yaml:"query,omitempty"`
}
```

<a name="StreamSpec"></a>
## type [StreamSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L148-L182>)

StreamSpec is one stream of a DAG, an entry of dag.json's \`streams\` keyed by the stream's name: what it reads, how it transforms and where it loads. The compiler writes it from the \`streams\` section of dexaflow.yaml. Each of the stream's tasks names it \(TaskStream\); the agent hands the engine the definition with the task's role \(DAGSpec.TaskStreamJSON\). It carries connection ids, never credentials.

```go
type StreamSpec struct {
    // Source is what the stream reads.
    Source StreamSource `json:"source"`
    // Transform is the optional SQL applied between source and sink. The
    // compiler resolves an inline, file or conventional SQL to its text.
    Transform *StreamTransform `json:"transform,omitempty"`
    // Sink is where the stream writes.
    Sink StreamSink `json:"sink"`
    // Mode is the load mode; empty is replace.
    Mode StreamMode `json:"mode,omitempty"`
    // Key is the merge key, set exactly when Mode is merge.
    Key []string `json:"key,omitempty"`
    // CursorColumn makes the stream incremental (ADR 0128 item 3). A replace
    // has no cursor.
    CursorColumn string `json:"cursor_column,omitempty"`
    // SafetyLagSeconds is the longest time a source transaction may stay
    // open (ADR 0128 item 3); only with CursorColumn. Nil leaves the engine's
    // default.
    SafetyLagSeconds *int `json:"safety_lag_seconds,omitempty"`
    // OnSchemaChange is what a new plan does with a changed source schema;
    // empty is fail.
    OnSchemaChange StreamSchemaChange `json:"on_schema_change,omitempty"`
    // UnknownTypes is what a plan does with a column type that has no
    // mapping; empty is text.
    UnknownTypes StreamUnknownTypes `json:"unknown_types,omitempty"`
    // OnBadValue is what a read does with a value its column cannot hold;
    // empty is the source's default.
    OnBadValue StreamOnBadValue `json:"on_bad_value,omitempty"`
    // DataTasks is how many data tasks the stream has, fixed at compile
    // time (the static fan out of ADR 0126 item 11); zero means one. The
    // plan spreads its splits over them and a data task left with no split
    // skips itself; under a view that cannot cross pods (a session snapshot,
    // ADR 0128 item 1) every split goes to the first one.
    DataTasks int `json:"data_tasks,omitempty"`
}
```

<a name="StreamSpec.ConnIDs"></a>
### func \(\*StreamSpec\) [ConnIDs](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L285>)

```go
func (s *StreamSpec) ConnIDs() []string
```

ConnIDs returns the managed connections the stream names: source, sink and, when the sink has one, its catalog.

<a name="StreamSpec.DataTaskCount"></a>
### func \(\*StreamSpec\) [DataTaskCount](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L186>)

```go
func (s *StreamSpec) DataTaskCount() int
```

DataTaskCount is the number of data tasks of s: DataTasks, or one when it is unset.

<a name="StreamTransform"></a>
## type [StreamTransform](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L214-L216>)

StreamTransform is the SQL a stream applies to the rows it read.

```go
type StreamTransform struct {
    SQL string `json:"sql"`
}
```

<a name="StreamTransformConfig"></a>
## type [StreamTransformConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config_streams.go#L76-L79>)

StreamTransformConfig is a stream's SQL, written inline \(SQL\) or in a file relative to dexaflow.yaml \(SQLFile\), never both.

```go
type StreamTransformConfig struct {
    SQL     string `json:"sql,omitempty" yaml:"sql,omitempty"`
    SQLFile string `json:"sql_file,omitempty" yaml:"sql_file,omitempty"`
}
```

<a name="StreamUnknownTypes"></a>
## type [StreamUnknownTypes](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L71>)

StreamUnknownTypes is what a plan does with a column type that has no mapping in the source's or the sink's type table \(ADR 0128 item 6, amendment of 2026\-12\-30\).

```go
type StreamUnknownTypes string
```

<a name="StreamUnknownTypesText"></a>The unknown type settings. Empty means StreamUnknownTypesText.

```go
const (
    // StreamUnknownTypesText reads the column as the source's own text.
    StreamUnknownTypesText StreamUnknownTypes = "text"
    // StreamUnknownTypesFail fails the plan, naming the column and a cast.
    StreamUnknownTypesFail StreamUnknownTypes = "fail"
)
```

<a name="SuspensionMode"></a>
## type [SuspensionMode](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_suspension.go#L6>)

SuspensionMode says how much of a suspended tenant's work stops \(\#2181\).

```go
type SuspensionMode string
```

<a name="SuspensionHold"></a>The suspension modes, each stopping more than the one before.

```go
const (
    // SuspensionHold creates no new run for the tenant, manual or scheduled,
    // and lets the work already queued or running finish.
    SuspensionHold SuspensionMode = "hold"
    // SuspensionDrain is hold, and also dispatches no task of the tenant: a
    // ready task stays scheduled, a queued run is not started, and the
    // attempts already dispatched finish.
    SuspensionDrain SuspensionMode = "drain"
    // SuspensionStop is drain, and also fails the tenant's queued and running
    // task instances, so their attempts are told to terminate on their next
    // heartbeat, as after a mark failed.
    SuspensionStop SuspensionMode = "stop"
)
```

<a name="SuspensionMode.HoldsDispatch"></a>
### func \(SuspensionMode\) [HoldsDispatch](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_suspension.go#L25>)

```go
func (m SuspensionMode) HoldsDispatch() bool
```

HoldsDispatch reports whether the mode dispatches nothing of the tenant: drain and stop.

<a name="TaskConfig"></a>
## type [TaskConfig](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/config.go#L177-L192>)

TaskConfig holds the dexaflow.yaml per\-task overrides bound by task\_id \(ADR 0023\). Every field is optional; a set field overrides the value compiled from the DAG \(most specific wins: task override \> DAG default\_args\). These are Dexaflow deployment concerns, not Airflow operator attributes.

```go
type TaskConfig struct {
    Retries                 *int              `json:"retries,omitempty" yaml:"retries,omitempty"`
    RetryDelaySeconds       *int              `json:"retry_delay_seconds,omitempty" yaml:"retry_delay_seconds,omitempty"`
    ExecutionTimeoutSeconds *int              `json:"execution_timeout_seconds,omitempty" yaml:"execution_timeout_seconds,omitempty"`
    Env                     map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
    // Connections and Variables narrow the DAG-level declared secret set to this
    // task (ADR 0045 §Settled #1, ADR 0055). Empty means the task inherits the
    // DAG-level declaration.
    Connections []string   `json:"connections,omitempty" yaml:"connections,omitempty"`
    Variables   []string   `json:"variables,omitempty" yaml:"variables,omitempty"`
    Resources   *Resources `json:"resources,omitempty" yaml:"resources,omitempty"`
    Execution   *Execution `json:"execution,omitempty" yaml:"execution,omitempty"`
    // Size is the task's pool_slots (ADR 0066): how many slots of its pool it
    // takes while queued or running. It overrides pool_slots from dag.py.
    Size *int `json:"size,omitempty" yaml:"size,omitempty"`
}
```

<a name="TaskGroupSpec"></a>
## type [TaskGroupSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L248-L262>)

TaskGroupSpec is one Airflow task group \(\#2338\). GroupID is the full dotted id \(an inner group's id carries its parents' prefix\), Parent the enclosing group's GroupID or empty at the top level; the UI fields are carried as the author wrote them.

```go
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
```

<a name="TaskInstance"></a>
## type [TaskInstance](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L271-L309>)

TaskInstance is an execution of a task within a DagRun.

```go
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
```

<a name="TaskInstanceFilter"></a>
## type [TaskInstanceFilter](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/run.go#L72-L86>)

TaskInstanceFilter specifies filtering options for listing task instances.

```go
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
```

<a name="TaskOutcomeMetrics"></a>
## type [TaskOutcomeMetrics](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/outcome_metrics.go#L15-L22>)

TaskOutcomeMetrics is what a task's process measured about its own work in one attempt \(ADR 0126\): rows and bytes read and written, CPU seconds and peak resident memory. A nil field was not measured, which is not the same as zero: an empty load read and wrote zero rows. The agent measures CPU seconds and peak memory for every task; rows and bytes come from a process that reports them, such as the engine.

```go
type TaskOutcomeMetrics struct {
    RowsRead        *int64
    RowsWritten     *int64
    BytesRead       *int64
    BytesWritten    *int64
    CPUSeconds      *float64
    PeakMemoryBytes *int64
}
```

<a name="TaskOutcomeMetrics.Equal"></a>
### func \(TaskOutcomeMetrics\) [Equal](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/outcome_metrics.go#L59>)

```go
func (m TaskOutcomeMetrics) Equal(o TaskOutcomeMetrics) bool
```

Equal reports whether m and o measured the same fields with the same values.

<a name="TaskOutcomeMetrics.IsZero"></a>
### func \(TaskOutcomeMetrics\) [IsZero](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/outcome_metrics.go#L29>)

```go
func (m TaskOutcomeMetrics) IsZero() bool
```

IsZero reports whether no field was measured.

<a name="TaskOutcomeMetrics.Validate"></a>
### func \(TaskOutcomeMetrics\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/outcome_metrics.go#L36>)

```go
func (m TaskOutcomeMetrics) Validate() error
```

Validate refuses a negative count or size and a CPU time that is negative, infinite or not a number.

<a name="TaskSpec"></a>
## type [TaskSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L265-L392>)

TaskSpec describes a single unit of work within a DAG.

```go
type TaskSpec struct {
    TaskID string `json:"task_id"`
    // DisplayName is what the grid, the graph and the task detail show for
    // the task, as Airflow's task_display_name; empty shows the task id.
    // Only the stream expansion sets it today (a commit task names its load
    // mode, "commit · merge").
    DisplayName string      `json:"display_name,omitempty"`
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
```

<a name="TaskSpec.AirflowClass"></a>
### func \(TaskSpec\) [AirflowClass](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/operator_class.go#L14>)

```go
func (t TaskSpec) AirflowClass() (module, class string)
```

AirflowClass is the Airflow operator or sensor a task stands for, as the module that defines it and the short class name, the pair Airflow serves as a task's class\_ref and whose class it shows as the task's operator.

A captured provider operator carries its own dotted class \(ADR 0040\). The other task types name the standard provider class they were compiled from. module is empty when no Airflow class stands behind the task \(a native type, or a captured class with no module\); class is then the best name there is, the task type itself when nothing else is known.

<a name="TaskSpec.EffectivePoolSlots"></a>
### func \(TaskSpec\) [EffectivePoolSlots](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L476>)

```go
func (t TaskSpec) EffectivePoolSlots() int
```

EffectivePoolSlots is the number of pool slots the task takes: its PoolSlots, or 1 when unset \(ADR 0066\).

<a name="TaskSpec.IsEngineTask"></a>
### func \(TaskSpec\) [IsEngineTask](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L294>)

```go
func (t TaskSpec) IsEngineTask() bool
```

IsEngineTask reports whether the engine runtime runs t \(ADR 0126 item 1\).

<a name="TaskSpec.OperatorName"></a>
### func \(TaskSpec\) [OperatorName](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/operator_class.go#L97>)

```go
func (t TaskSpec) OperatorName() string
```

OperatorName is the short operator class the UI shows for a task, as Airflow does: BigQueryInsertJobOperator, ExternalTaskSensor, PythonOperator.

<a name="TaskSpec.PushesReturnValue"></a>
### func \(TaskSpec\) [PushesReturnValue](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/bash_spec.go#L47>)

```go
func (t TaskSpec) PushesReturnValue() bool
```

PushesReturnValue reports whether the task's return value becomes its return\_value XCom: Airflow's do\_xcom\_push, true unless the task set it false.

<a name="TaskSpec.WaitsOnPast"></a>
### func \(TaskSpec\) [WaitsOnPast](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L486>)

```go
func (t TaskSpec) WaitsOnPast() bool
```

WaitsOnPast reports whether the task waits on its instance in the previous run \(\#2350\): it sets depends\_on\_past, or wait\_for\_downstream, which implies it.

<a name="TaskState"></a>
## type [TaskState](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/state.go#L5>)

TaskState is the lifecycle state of a TaskInstance. The values mirror the task\_state enum in the database \(migration 003\).

```go
type TaskState string
```

<a name="TaskStateNone"></a>Task lifecycle states.

```go
const (
    // TaskStateNone is the initial state: the task has not been considered yet.
    TaskStateNone TaskState = "none"
    // TaskStateScheduled means dependencies are satisfied and the task is queued for dispatch.
    TaskStateScheduled TaskState = "scheduled"
    // TaskStateQueued means the executor has been asked to start the task.
    TaskStateQueued TaskState = "queued"
    // TaskStateRunning means the task is executing.
    TaskStateRunning TaskState = "running"
    // TaskStateSuccess means the task finished successfully.
    TaskStateSuccess TaskState = "success"
    // TaskStateFailed means the task finished with an error.
    TaskStateFailed TaskState = "failed"
    // TaskStateSkipped means the task was deliberately not run.
    TaskStateSkipped TaskState = "skipped"
    // TaskStateUpstreamFailed means a required upstream failed, so the task cannot run.
    TaskStateUpstreamFailed TaskState = "upstream_failed"
    // TaskStateUpForRetry means the task failed but has retries remaining.
    TaskStateUpForRetry TaskState = "up_for_retry"
    // TaskStateUpForReschedule means a reschedule-mode sensor poked not-ready and
    // released its pod; the scheduler re-dispatches it once reschedule_at is reached,
    // without consuming retry budget (ADR 0040 Phase B, #380). Non-terminal.
    TaskStateUpForReschedule TaskState = "up_for_reschedule"
    // TaskStateRemoved means the version the run is bound to no longer
    // declares the task: a clear that moved a finished run to the DAG's current
    // version set it on the task instance of a task that version dropped (ADR
    // 0086). Terminal, as in Airflow, and never part of the run's outcome,
    // which counts only the tasks of the run's version.
    TaskStateRemoved TaskState = "removed"
)
```

<a name="TaskStateDeferred"></a>TaskStateDeferred is the reserved state \(migration 006\) an external\_wait task sits in while it waits \(ADR 0103 item 2\). It holds no pool slot and is not terminal.

```go
const TaskStateDeferred TaskState = "deferred"
```

<a name="TaskState.IsTerminal"></a>
### func \(TaskState\) [IsTerminal](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/state.go#L41>)

```go
func (s TaskState) IsTerminal() bool
```

IsTerminal reports whether the task state is final \(no further automatic transitions occur from it\).

<a name="TaskStateEntry"></a>
## type [TaskStateEntry](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/task_state.go#L21-L26>)

TaskStateEntry is one key of a task instance's state, for the REST API.

```go
type TaskStateEntry struct {
    Key       string
    Value     []byte // JSON
    UpdatedAt time.Time
    ExpiresAt *time.Time
}
```

<a name="TaskStream"></a>
## type [TaskStream](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/stream.go#L192-L203>)

TaskStream is a stream task's dag.json \`stream\` property: which stream of the DAG the task belongs to and its part of the commit protocol.

```go
type TaskStream struct {
    // Name is the stream, a key of DAGSpec.Streams. It is not always the id
    // of the stream's task group: inside a dag.py TaskGroup the group id is
    // prefixed ("load.orders") while Name stays "orders".
    Name string `json:"name"`
    // Role is the part of the commit protocol this task performs.
    Role StreamRole `json:"role"`
    // Index is which data task of the stream this is, from 0 to
    // StreamSpec.DataTaskCount() - 1; only a data task has one. The plan
    // assigns splits by index.
    Index int `json:"index,omitempty"`
}
```

<a name="TaskType"></a>
## type [TaskType](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L16>)

TaskType enumerates the kinds of work a task can perform.

```go
type TaskType string
```

<a name="TaskTypePython"></a>Supported task types. See docs/api/dag\-schema.json.

```go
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
```

<a name="TaskTypeExternalWait"></a>TaskTypeExternalWait is Airflow's ExternalTaskSensor compiled to a wait the scheduler evaluates against its own tables \(ADR 0103, \#2342\). It starts no pod and runs no user code: the task sits in deferred until the target in the same tenant settles.

```go
const TaskTypeExternalWait TaskType = "external_wait"
```

<a name="TaskTypeStream"></a>TaskTypeStream is a task the engine runtime runs \(ADR 0126 item 2\): it extracts from a source connection, applies an optional SQL transform and loads a sink connection. A stream compiles to a plan task, one or more data tasks and one commit task \(ADR 0127 item 1\); each carries the same StreamSpec with its own role. Experimental: refused at register unless the operator enables experimental.engine \(CheckEngineTasks\).

```go
const TaskTypeStream TaskType = "stream"
```

<a name="TaskTypeTimeBranch"></a>TaskTypeTimeBranch is Airflow's BranchDateTimeOperator or BranchDayOfWeekOperator, evaluated by the scheduler with no pod and no user code \(\#2349\), as a latest\_only task is: it succeeds at once with a branch decision that follows FollowIfTrue or FollowIfFalse, and the branch filter skips its other direct children \(ADR 0064\).

```go
const TaskTypeTimeBranch TaskType = "time_branch"
```

<a name="TaskTypeTimeWait"></a>TaskTypeTimeWait is one of Airflow's standard time sensors compiled to a wait the scheduler evaluates on its own clock \(ADR 0103 item 8, \#2345\). It starts no pod and runs no user code: the task sits in deferred until its target time passes.

```go
const TaskTypeTimeWait TaskType = "time_wait"
```

<a name="TaskTypeTriggerDagRun"></a>TaskTypeTriggerDagRun is Airflow's TriggerDagRunOperator compiled to a run the scheduler creates itself \(ADR 0103 item 4, \#2343\). It starts no pod and runs no user code: the scheduler creates the run of the target DAG in the same tenant and, with wait\_for\_completion, waits in deferred until it ends.

```go
const TaskTypeTriggerDagRun TaskType = "trigger_dag_run"
```

<a name="TenancyMode"></a>
## type [TenancyMode](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenancy.go#L14>)

TenancyMode is tenancy.mode \(\#2762\): whether the operator service API may create tenants next to DefaultTenant.

```go
type TenancyMode string
```

<a name="TenancySingle"></a>The values of tenancy.mode.

```go
const (
    // TenancySingle refuses to create a second tenant. The default. A
    // database that already holds several tenants keeps working as under
    // TenancyMulti, so an upgrade changes nothing for it.
    TenancySingle TenancyMode = "single"
    // TenancyMulti lets the service API create any number of tenants.
    TenancyMulti TenancyMode = "multi"
)
```

<a name="ParseTenancyMode"></a>
### func [ParseTenancyMode](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenancy.go#L33>)

```go
func ParseTenancyMode(s string) (TenancyMode, error)
```

ParseTenancyMode reads a configured tenancy.mode: "" is TenancySingle, and any value other than single or multi is an error naming the key.

<a name="TenantExecutionAllowlist"></a>
## type [TenantExecutionAllowlist](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/execution_policy.go#L85-L91>)

TenantExecutionAllowlist is one tenant's entry of executor.defaults.execution\_allowlist.tenants. An empty list leaves that kind to the global list.

```go
type TenantExecutionAllowlist struct {
    // ServiceAccounts lists the execution.service_account values the tenant's
    // DAGs may name; "none" allows none.
    ServiceAccounts []string `yaml:"service_accounts"`
    // Images lists the DAG images the tenant may run, as the global Images.
    Images []string `yaml:"images"`
}
```

<a name="TenantLimits"></a>
## type [TenantLimits](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_limits.go#L13-L26>)

TenantLimits are optional caps on what one tenant may do, set by the operator through the service API. A zero field means unlimited, which is also what a tenant created without limits has.

```go
type TenantLimits struct {
    // MaxDags caps how many DAGs the tenant may register. New versions of a DAG
    // it already has are always accepted.
    MaxDags int
    // MaxRunsPerDay caps how many DAG runs, manual and scheduled alike, the
    // tenant may create in one UTC calendar day.
    MaxRunsPerDay int
    // MinScheduleIntervalSeconds is the shortest gap, in seconds, a DAG's
    // schedule may leave between two consecutive runs (MinScheduleInterval).
    MinScheduleIntervalSeconds int
    // MaxTaskPoolSlots caps a task's pool_slots (its size, ADR 0066): a DAG
    // with a larger task is refused at registration.
    MaxTaskPoolSlots int
}
```

<a name="TenantLimitsUpdate"></a>
## type [TenantLimitsUpdate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_limits.go#L30-L35>)

TenantLimitsUpdate changes some of a tenant's limits: a nil field leaves the stored value as it is, and a pointer to 0 sets that limit back to unlimited.

```go
type TenantLimitsUpdate struct {
    MaxDags                    *int
    MaxRunsPerDay              *int
    MinScheduleIntervalSeconds *int
    MaxTaskPoolSlots           *int
}
```

<a name="TenantLimitsUpdate.IsZero"></a>
### func \(TenantLimitsUpdate\) [IsZero](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_limits.go#L38>)

```go
func (u TenantLimitsUpdate) IsZero() bool
```

IsZero reports whether the update changes nothing.

<a name="TenantSuspension"></a>
## type [TenantSuspension](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_suspension.go#L37-L43>)

TenantSuspension is a tenant's suspension, set by the operator through the service API. The zero value is a tenant that is not suspended. The tenant's DAGs keep their own paused flag, so lifting a suspension restores exactly what the tenant had.

```go
type TenantSuspension struct {
    Mode   SuspensionMode
    Reason string
    // Since is when the tenant was first suspended; changing the reason of a
    // suspension in place keeps it.
    Since time.Time
}
```

<a name="TenantSuspension.Active"></a>
### func \(TenantSuspension\) [Active](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_suspension.go#L46>)

```go
func (s TenantSuspension) Active() bool
```

Active reports whether the tenant is suspended.

<a name="TenantSuspension.RefusalError"></a>
### func \(TenantSuspension\) [RefusalError](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_suspension.go#L64>)

```go
func (s TenantSuspension) RefusalError() error
```

RefusalError is the error a write that would create work for the suspended tenant returns: ErrTenantSuspended, with the reason when there is one.

<a name="TenantSuspension.Validate"></a>
### func \(TenantSuspension\) [Validate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/tenant_suspension.go#L50>)

```go
func (s TenantSuspension) Validate() error
```

Validate refuses a suspension the engine cannot apply: a mode other than hold, drain or stop, or a reason longer than MaxSuspensionReasonLength.

<a name="TimeBranchKind"></a>
## type [TimeBranchKind](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_branch.go#L17>)

TimeBranchKind says which operator a time\_branch came from.

```go
type TimeBranchKind string
```

<a name="TimeBranchDateTime"></a>The operators a time\_branch stands for.

```go
const (
    // TimeBranchDateTime is BranchDateTimeOperator: true while the reference
    // instant lies between the lower and upper bounds, both included.
    TimeBranchDateTime TimeBranchKind = "datetime"
    // TimeBranchDayOfWeek is BranchDayOfWeekOperator: true when the reference
    // instant falls on one of WeekDays.
    TimeBranchDayOfWeek TimeBranchKind = "day_of_week"
)
```

<a name="TimeBranchSpec"></a>
## type [TimeBranchSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_branch.go#L36-L62>)

TimeBranchSpec is what a time\_branch task decides on \(\#2349\). The compiler writes the operator's arguments as literals: task group ids in the follow lists are already expanded to the group's root tasks, and a datetime bound is an instant in RFC 3339.

```go
type TimeBranchSpec struct {
    Kind TimeBranchKind `json:"kind"`
    // FollowIfTrue and FollowIfFalse are follow_task_ids_if_true and
    // follow_task_ids_if_false.
    FollowIfTrue  []string `json:"follow_if_true"`
    FollowIfFalse []string `json:"follow_if_false"`
    // LowerTime and UpperTime are target_lower and target_upper given as a
    // datetime.time, as HH:MM:SS with an optional fraction. Each is read on the
    // UTC date of the reference instant, in Timezone; an upper bound earlier
    // than the lower one is on the next day, as in Airflow.
    LowerTime string `json:"lower_time,omitempty"`
    UpperTime string `json:"upper_time,omitempty"`
    // LowerAt and UpperAt are target_lower and target_upper given as a
    // datetime, in RFC 3339. Airflow cannot compare a datetime bound with a
    // time one, so a spec sets the *Time pair or the *At pair, not both.
    LowerAt string `json:"lower_at,omitempty"`
    UpperAt string `json:"upper_at,omitempty"`
    // WeekDays is week_day as ISO weekdays, Monday 1 to Sunday 7.
    WeekDays []int `json:"week_days,omitempty"`
    // UseLogicalDate is use_task_logical_date: decide on the run's logical
    // date (its run_after when it has none) instead of the current time.
    UseLogicalDate bool `json:"use_logical_date,omitempty"`
    // Timezone is the DAG's timezone (its start_date's), an IANA name or a
    // +HH:MM offset, empty for UTC. It places a time bound, and the weekday of
    // the current time; Airflow reads a logical date's weekday in UTC.
    Timezone string `json:"timezone,omitempty"`
}
```

<a name="TimeBranchSpec.Follow"></a>
### func \(\*TimeBranchSpec\) [Follow](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_branch.go#L66>)

```go
func (b *TimeBranchSpec) Follow(ref time.Time) ([]string, error)
```

Follow returns the task ids the branch follows at the reference instant ref.

<a name="TimeWaitKind"></a>
## type [TimeWaitKind](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_wait.go#L16>)

TimeWaitKind says which sensor a time\_wait came from, which decides how its target time is computed.

```go
type TimeWaitKind string
```

<a name="TimeWaitDelta"></a>The time sensors a time\_wait stands for.

```go
const (
    // TimeWaitDelta is TimeDeltaSensor: the run's data interval end plus
    // Seconds (the logical date when the run has no data interval).
    TimeWaitDelta TimeWaitKind = "delta"
    // TimeWaitFromStart is WaitSensor: the start of the wait plus Seconds.
    TimeWaitFromStart TimeWaitKind = "wait"
    // TimeWaitTimeOfDay is TimeSensor: TimeOfDay on the date the wait starts,
    // both read in the DAG's timezone.
    TimeWaitTimeOfDay TimeWaitKind = "time_of_day"
    // TimeWaitDateTime is DateTimeSensor: the literal instant At.
    TimeWaitDateTime TimeWaitKind = "datetime"
)
```

<a name="TimeWaitSpec"></a>
## type [TimeWaitSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_wait.go#L43-L62>)

TimeWaitSpec is what a time\_wait task waits for \(ADR 0103 item 8\). Only the field its Kind reads is set.

```go
type TimeWaitSpec struct {
    Kind TimeWaitKind `json:"kind"`
    // Seconds is the delta of TimeDeltaSensor or the time_to_wait of
    // WaitSensor.
    Seconds int64 `json:"seconds,omitempty"`
    // TimeOfDay is TimeSensor's target_time as HH:MM:SS.
    TimeOfDay string `json:"time_of_day,omitempty"`
    // Timezone is the DAG's timezone (its start_date's), in which TimeOfDay
    // and the date are read: an IANA name or a +HH:MM offset, empty for UTC.
    Timezone string `json:"timezone,omitempty"`
    // At is DateTimeSensor's target_time in RFC 3339.
    At  string `json:"at,omitempty"`
    // TimeoutSeconds is the sensor's timeout; absent takes the default.
    TimeoutSeconds *int64 `json:"timeout_seconds,omitempty"`
    // NoTimeout marks a sensor that waits with no timeout: a deferrable
    // TimeSensor or DateTimeSensor defers without one in Airflow.
    NoTimeout bool `json:"no_timeout,omitempty"`
    // SoftFail skips the task instead of failing it on a timeout.
    SoftFail bool `json:"soft_fail,omitempty"`
}
```

<a name="TimeWaitSpec.Target"></a>
### func \(\*TimeWaitSpec\) [Target](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_wait.go#L66>)

```go
func (w *TimeWaitSpec) Target(start, base time.Time) (time.Time, error)
```

Target is the instant the wait ends. start is when the wait starts, base the run's data interval end \(or its logical date\).

<a name="TimeWaitSpec.Timeout"></a>
### func \(\*TimeWaitSpec\) [Timeout](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/time_wait.go#L120>)

```go
func (w *TimeWaitSpec) Timeout() (time.Duration, bool)
```

Timeout is how far past the start of the wait its target may lie. WaitSensor and a deferrable TimeSensor or DateTimeSensor have none, as in Airflow. A timeout of zero ends any wait whose target is still ahead, as the sensor's first poke would.

<a name="TriggerDagRunSpec"></a>
## type [TriggerDagRunSpec](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/trigger_dag_run.go#L26-L51>)

TriggerDagRunSpec is what a trigger\_dag\_run task creates and waits for \(ADR 0103 item 1\). Every value is a literal the compiler captured.

```go
type TriggerDagRunSpec struct {
    TriggerDagID string `json:"trigger_dag_id"`
    // TriggerRunID is the run id to create; empty means one derived from the
    // source run and task, so a retry finds the run it created.
    TriggerRunID string `json:"trigger_run_id,omitempty"`
    // Conf is the created run's conf, a JSON object.
    Conf json.RawMessage `json:"conf,omitempty"`
    // LogicalDate is an RFC 3339 literal. Empty means the time of the
    // trigger, unless LogicalDateFromRun asks for the source run's own logical
    // date (the template "{{ logical_date }}" and its spellings).
    LogicalDate        string `json:"logical_date,omitempty"`
    LogicalDateFromRun bool   `json:"logical_date_from_run,omitempty"`
    ResetDagRun        bool   `json:"reset_dag_run,omitempty"`
    WaitForCompletion  bool   `json:"wait_for_completion,omitempty"`
    // SkipWhenAlreadyExists skips the task when a run with the id exists that
    // this task did not create; otherwise that is a failure.
    SkipWhenAlreadyExists bool `json:"skip_when_already_exists,omitempty"`
    // FailWhenDagIsPaused fails the task when the target DAG is paused;
    // otherwise the run is created and waits for the unpause.
    FailWhenDagIsPaused bool `json:"fail_when_dag_is_paused,omitempty"`
    // AllowedStates and FailedStates are run states, read only with
    // WaitForCompletion; defaults success and failed.
    AllowedStates       []string `json:"allowed_states,omitempty"`
    FailedStates        []string `json:"failed_states,omitempty"`
    PokeIntervalSeconds int64    `json:"poke_interval_seconds,omitempty"`
}
```

<a name="TriggerDagRunSpec.Allowed"></a>
### func \(\*TriggerDagRunSpec\) [Allowed](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/trigger_dag_run.go#L54>)

```go
func (s *TriggerDagRunSpec) Allowed() []string
```

Allowed returns the run states that end the wait in success.

<a name="TriggerDagRunSpec.Failed"></a>
### func \(\*TriggerDagRunSpec\) [Failed](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/trigger_dag_run.go#L62>)

```go
func (s *TriggerDagRunSpec) Failed() []string
```

Failed returns the run states that end the wait in failure.

<a name="TriggerDagRunSpec.FixedLogicalDate"></a>
### func \(\*TriggerDagRunSpec\) [FixedLogicalDate](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/trigger_dag_run.go#L80>)

```go
func (s *TriggerDagRunSpec) FixedLogicalDate() (t time.Time, ok bool)
```

FixedLogicalDate parses LogicalDate; ok is false when it is empty.

<a name="TriggerDagRunSpec.PokeInterval"></a>
### func \(\*TriggerDagRunSpec\) [PokeInterval](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/trigger_dag_run.go#L72>)

```go
func (s *TriggerDagRunSpec) PokeInterval() time.Duration
```

PokeInterval is how long a waiting task sleeps between looks at the run it created, when the run's end does not wake it first. Never under MinExternalWaitPokeInterval, as for external\_wait.

<a name="TriggerRule"></a>
## type [TriggerRule](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/dag.go#L59>)

TriggerRule decides whether a task runs based on its upstreams' states.

```go
type TriggerRule string
```

<a name="TriggerRuleAllSuccess"></a>Supported trigger rules, with Airflow 3 semantics \(ADR 0064 D2\). See docs/api/dag\-schema.json.

```go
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
```

<a name="UnitMisfitError"></a>
## type [UnitMisfitError](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L156-L163>)

UnitMisfitError is a task that does not fit the unit: it declares more than pool\_slots x unit, or its pool\_slots is above executor.unit.max\_size.

```go
type UnitMisfitError struct {
    TaskID  string
    Size    int // the task's pool_slots
    Need    int // the size its resources need; 0 when over max_size
    MaxSize int // set when the task is over executor.unit.max_size
    // contains filtered or unexported fields
}
```

<a name="UnitMisfitError.Error"></a>
### func \(\*UnitMisfitError\) [Error](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/resource_unit.go#L165>)

```go
func (e *UnitMisfitError) Error() string
```



<a name="UsageCursor"></a>
## type [UsageCursor](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/usage.go#L8-L11>)

UsageCursor is a position in the order the service API serves usage events \(ADR 0096 point 4\): the writing transaction's id, then the event id. The zero value is before every event.

```go
type UsageCursor struct {
    Xid uint64
    ID  int64
}
```

<a name="UsageCursor.Before"></a>
### func \(UsageCursor\) [Before](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/usage.go#L14>)

```go
func (c UsageCursor) Before(o UsageCursor) bool
```

Before reports whether c sorts before o.

<a name="UsageEvent"></a>
## type [UsageEvent](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/usage.go#L21-L46>)

UsageEvent is one finished task attempt, or a later revision of it, as the service API serves it. An attempt is \(TaskInstanceID, TryNumber, AttemptEpoch\); with Revision it is the key a consumer dedupes on.

```go
type UsageEvent struct {
    Cursor UsageCursor
    // Tenant, DagID and RunID are resolved when the event is served; they are
    // empty once the tenant or the run is deleted.
    Tenant         string
    DagID, RunID   string
    TaskInstanceID string
    TaskID         string
    MapIndex       int
    TryNumber      int
    AttemptEpoch   int
    Revision       int
    State          TaskState
    PreviousState  TaskState
    PoolSlots      int
    // StartedAt and EndedAt are nil for a task that never started (skipped,
    // upstream failed). EndedAt is the task's end time, or the time of the
    // change that ended the attempt when the task has none.
    StartedAt, EndedAt *time.Time
    LastFailureKind    string
    RecordedAt         time.Time
    // Metrics is what the attempt's process reported about its work (ADR
    // 0126); nil when nothing was measured, as for an attempt an older agent
    // ran or one that never started.
    Metrics *TaskOutcomeMetrics
}
```

<a name="UsagePage"></a>
## type [UsagePage](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/usage.go#L49-L58>)

UsagePage is one read of the usage events after a cursor.

```go
type UsagePage struct {
    // Enabled is false when recording is off; nothing else is set then.
    Enabled bool
    // Gone reports that the retention janitor deleted events after the
    // cursor; Oldest is then the first cursor whose following events are
    // complete, and Events is empty.
    Gone   bool
    Oldest UsageCursor
    Events []UsageEvent
}
```

<a name="User"></a>
## type [User](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/user.go#L10-L16>)

User is a control\-plane account as returned by the admin user\-management API. It never carries the password or its hash: those are write\-only. Roles is the full set of role names the user holds: the list path aggregates every role grant, and the create path echoes back the roles it granted \(empty when none were requested\).

```go
type User struct {
    ID        string
    Email     string
    Roles     []string
    IsActive  bool
    CreatedAt time.Time
}
```

<a name="UserChange"></a>
## type [UserChange](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/user.go#L22-L26>)

UserChange is what an admin changes on an account through PATCH /api/v2/users/\{user\_id\} \(\#2229\). A nil field stays as it is. Roles replaces the whole set \(an empty set removes every role\) and, like Password, applies to a local password account only.

```go
type UserChange struct {
    IsActive *bool
    Roles    *[]string
    Password *string
}
```

<a name="Variable"></a>
## type [Variable](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/variable.go#L6-L18>)

Variable is a tenant\-scoped key/value setting consumed by DAGs and managed from the Admin UI. Value is the plaintext; storage seals it with the server's secret key at rest \(\#507\), and the API masks values of secret\-ish keys.

```go
type Variable struct {
    Key         string
    Value       string
    Description string
    // Encrypted reports that the value is stored sealed with the secret key
    // (#507). It is read-only: writes follow the server's variable_encryption.
    Encrypted bool
    // Unreadable reports a sealed value that no configured secret key opens
    // (the key was rotated without keeping the old one, for example). Value is
    // empty then. Only listings set it; reading the variable alone is an
    // ErrValueUnreadable error.
    Unreadable bool
}
```

<a name="VariablePatch"></a>
## type [VariablePatch](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/variable.go#L26-L30>)

VariablePatch is a tri\-state write to a Variable \(\#887\). Description mirrors domain.ConnectionPatch: nil preserves the stored value \(COALESCE\), non\-nil "" clears, and a value sets. Value is subtly different because the \`value\` column is NOT NULL: the caller resolves an omitted or masked \("\*\*\*" for a sensitive key\) value to the stored value BEFORE building the patch, so Value is expected non\-nil here: a non\-nil "" still clears. Key is always written.

```go
type VariablePatch struct {
    Key         string
    Value       *string
    Description *string
}
```

<a name="WarmPolicy"></a>
## type [WarmPolicy](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/warm_placement.go#L36-L58>)

WarmPolicy is what decides whether a task attempt may run on a warm worker: whether warm pools are on, and the operator settings a warm pod is created with before any task is known. Dispatch places an attempt with it, and the register response reports each task's mode with it, so the report says what dispatch does.

```go
type WarmPolicy struct {
    // Enabled is execution.warm_pools_enabled, as the dispatcher sees it (a
    // warm placer is wired).
    Enabled bool
    // ServiceAccount is the operator's default task ServiceAccount, the one a
    // warm worker runs as for its whole life.
    ServiceAccount string
    // Unit is executor.unit (ADR 0066 §3): with it a warm pod is one unit.
    Unit *ResourceUnit
    // Limits is executor.defaults.limits_* (#537): without a unit they size
    // the warm pod.
    Limits *DefaultLimits
    // SourceModeImage is the runtime image when source mode is on, "" when it
    // is off (ADR 0067 §3).
    SourceModeImage string
    // SourceModePrevious lists the runtime images versions registered before
    // SourceModeImage changed still run on in source mode.
    SourceModePrevious []string
    // SourceModeWarm is execution.source_mode.warm_pools: a source-mode
    // version may run on warm workers, which receive its dag.py with each
    // assignment (ADR 0095).
    SourceModeWarm bool
}
```

<a name="WarmPolicy.DedicatedReason"></a>
### func \(WarmPolicy\) [DedicatedReason](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/warm_placement.go#L90>)

```go
func (p WarmPolicy) DedicatedReason(v WarmVersion, t TaskSpec) string
```

DedicatedReason says why an attempt of task t of version v takes a dedicated pod, or "" when it may be placed on a warm worker. Warm placement degrades, it never strands: a task the warm pod could not run as its own pod would takes the dedicated path.

<a name="WarmPolicy.HasWarmTask"></a>
### func \(WarmPolicy\) [HasWarmTask](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/warm_placement.go#L102>)

```go
func (p WarmPolicy) HasWarmTask(tasks []TaskSpec) bool
```

HasWarmTask reports whether at least one of tasks may be placed on a warm worker of a version VersionReason accepts: the per\-task half of DedicatedReason. A version with no such task keeps no warm pool, since its idle workers would serve none of its tasks \(\#2065\); a version with no task has none.

<a name="WarmPolicy.VersionReason"></a>
### func \(WarmPolicy\) [VersionReason](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/warm_placement.go#L72>)

```go
func (p WarmPolicy) VersionReason(v WarmVersion) string
```

VersionReason says why no task of version v may run on a warm worker, or "" when its tasks may \(each still subject to DedicatedReason\).

<a name="WarmPoolDefaults"></a>
## type [WarmPoolDefaults](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L83-L93>)

WarmPoolDefaults are the warm pool settings of a cluster, as a deploy reads them \(\#1890\): a DAG that declares no min\_idle\_workers gets MinIdleWorkers, and every value is capped at MaxPoolSize, while warm pools are Enabled. EffectiveMinIdle resolves them for one version.

```go
type WarmPoolDefaults struct {
    // Enabled is execution.warm_pools_enabled: off, no worker is kept warm
    // whatever a DAG declares.
    Enabled bool `json:"enabled"`
    // MinIdleWorkers is execution.min_idle_workers, the idle warm workers
    // kept for a version whose DAG declares none.
    MinIdleWorkers int `json:"min_idle_workers"`
    // MaxPoolSize is execution.max_pool_size, the cap on one version's pool;
    // 0 sets none.
    MaxPoolSize int `json:"max_pool_size"`
}
```

<a name="WarmPoolDefaults.EffectiveMinIdle"></a>
### func \(\*WarmPoolDefaults\) [EffectiveMinIdle](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/deploy_defaults.go#L169>)

```go
func (w *WarmPoolDefaults) EffectiveMinIdle(dagMinIdle int) int
```

EffectiveMinIdle resolves the warm\-worker target for one dag\_version under model A2 \(ADR 0058 N1b2b\): the DAG author declares desired warmth per DAG \(dagMinIdle\), the operator caps and floors it.

- Warm pools OFF \(or w nil\) =\> always 0. This is what makes a default deploy a byte\-for\-byte no\-op: with warmth gated off no warm pod is ever targeted, so the reconciler \(when it runs at all\) reconciles every pool to zero.
- The DAG author's value wins when set \(\> 0\); when the DAG declares none \(0\) it falls back to the operator's execution.min\_idle\_workers floor.
- The resolved value is clamped to \[0, max\_pool\_size\] so an author can never provision more warmth than the operator's per\-version cap allows, and a nonsensical negative never underflows.

<a name="WarmVersion"></a>
## type [WarmVersion](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/warm_placement.go#L62-L68>)

WarmVersion is what of a DAG version the warm decision reads: the image its tasks run, whether it carries its dag.py, and its staging block.

```go
type WarmVersion struct {
    Image     string
    HasSource bool
    // HasPackage marks a version that carries a source package (ADR 0125).
    HasPackage bool
    Staging    *StagingConfig
}
```

<a name="XComEntryMeta"></a>
## type [XComEntryMeta](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/xcom.go#L8-L12>)

XComEntryMeta is the metadata for one stored XCom value \(without the value payload\): the source for a task instance's XCom list. Dexaflow XComs are unmapped, so MapIndex is \-1.

```go
type XComEntryMeta struct {
    Key       string
    Timestamp time.Time
    MapIndex  int
}
```

<a name="XComListEntry"></a>
## type [XComListEntry](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/xcom.go#L30-L34>)

XComListEntry is one XCom entry of the cross\-DAG list: its metadata and where it was pushed, never its value.

```go
type XComListEntry struct {
    XComEntryMeta
    DagID, RunID, TaskID string
    LogicalDate          *time.Time
}
```

<a name="XComListFilter"></a>
## type [XComListFilter](<https://github.com/dexadata/dexaflow/blob/main/internal/domain/xcom.go#L18-L26>)

XComListFilter selects the XCom entries of a tenant across DAGs, runs and tasks \(the XComs page, where "\~" stands for every dag, run or task\): an empty DagID, RunID or TaskID means every one, Key is an exact key, and the patterns are Airflow's case\-insensitive substring searches.

```go
type XComListFilter struct {
    DagID, RunID, TaskID string
    Key                  string
    KeyPattern           string
    DagIDPattern         string
    RunIDPattern         string
    TaskIDPattern        string
    Limit, Offset        int
}
```

Generated by [gomarkdoc](<https://github.com/princjef/gomarkdoc>)
