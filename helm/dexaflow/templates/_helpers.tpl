{{/* Expand the name of the chart. */}}
{{- define "dexaflow.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified app name. */}}
{{- define "dexaflow.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "dexaflow.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dexaflow.labels" -}}
helm.sh/chart: {{ include "dexaflow.chart" . }}
{{ include "dexaflow.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "dexaflow.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dexaflow.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
Role-aware selector labels (ADR 0049). Takes a dict {ctx, role}. For the "all"
role (the default, non-split monolith) this is EXACTLY dexaflow.selectorLabels:
no extra label, so the single Deployment's immutable selector is unchanged and
`helm upgrade` from a pre-split install does not trip "field is immutable". For
the api/scheduler roles it adds app.kubernetes.io/component so each Deployment
selects only its own pods and Services can target one role.
*/}}
{{- define "dexaflow.roleSelectorLabels" -}}
{{ include "dexaflow.selectorLabels" .ctx }}
{{- if and .role (ne .role "all") }}
app.kubernetes.io/component: {{ .role }}
{{- end }}
{{- end -}}

{{/*
suffixRole appends "-<role>" to a base name. It truncates the BASE to 53 first,
so even with a max-length base the result fits in 63 chars AND the "-api" /
"-scheduler" suffix survives: without this, a ~62-char base truncates the suffix
off and api and scheduler collapse to the same name (an install-time collision).
An empty or "all" role returns the base unchanged (byte-identical to non-split).
Takes {base, role}.
*/}}
{{- define "dexaflow.suffixRole" -}}
{{- if and .role (ne .role "all") -}}
{{- printf "%s-%s" (.base | trunc 53 | trimSuffix "-") .role | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- .base -}}
{{- end -}}
{{- end -}}

{{/*
Role-suffixed resource name. "all" keeps the bare fullname (byte-identical to the
non-split Deployment/Service names); api/scheduler get a "-api"/"-scheduler"
suffix so the two Deployments, Services, SAs, etc. do not collide. Takes {ctx, role}.
*/}}
{{- define "dexaflow.roleName" -}}
{{- include "dexaflow.suffixRole" (dict "base" (include "dexaflow.fullname" .ctx) "role" .role) -}}
{{- end -}}

{{/*
Application name of the migration hook's pod: the chart name with a "-migrate"
suffix. It is deliberately NOT dexaflow.name.

A Service selector matches every pod whose labels CONTAIN its map, so the migrate
Job's pod template used to be selected by the control-plane Service and by the
PodDisruptionBudget: for the default "all" role, dexaflow.roleSelectorLabels is
exactly dexaflow.selectorLabels, and the Job carried that same pair. A Job pod has
no readinessProbe, so it is Ready the instant its container starts. `helm install`
never showed it (no Service exists yet when the pre-install hook runs) and split
mode never showed it either (api and scheduler add a component label the Job
lacks), which left `helm upgrade` on the default install as the one exposed path
(#1055).

What that cost, measured on k3s v1.33.6 (k3d) against the pre-fix chart with the hook pod
held open:

  - Disruption accounting was wrong for the whole migration window. An integer
    minAvailable budget reported currentHealthy=2 over ONE real replica: the
    hook pod padded the count, so the budget permitted one more simultaneous
    eviction than it was sized for. A percentage-valued budget failed outright:
    DisruptionAllowed=False, "jobs.batch does not implement the scale
    subresource", disruptionsAllowed pinned at 0, every voluntary eviction
    stalled until the hook pod exited.
  - Traffic was NOT lost, and the reason is worth writing down because it is
    accidental. The pod joined the Service's EndpointSlice (ready=true) but in a
    slice with `ports: null`: all three Service ports use NAMED targetPorts and
    this pod declares no containerPort, so the EndpointSlice controller could
    resolve nothing and kube-proxy programmed nothing. Give any of those ports a
    NUMERIC targetPort and the protection is gone: the same cluster then
    black-holed 19 of 40 requests to the Service. Consumers that read
    EndpointSlices and resolve ports themselves (AWS Load Balancer Controller in
    IP-target mode, service meshes, Gateway API implementations) are not covered
    by it either, and no in-cluster CI here can settle that.

Adding a component label alongside the shared pair does NOT fix this: a superset
still matches the selector. The pod has to differ on a key the selector CARRIES,
which is why the name changes rather than being decorated. It is also the honest
label: this pod runs a different image (leoflow-migrate) with a different
lifetime, not a replica of the control plane.

Suffixed through dexaflow.suffixRole so a long nameOverride cannot produce a label
value over the 63-char limit: this is a pre-install hook, so an invalid label is
a failed install, not a degraded one.
*/}}
{{- define "dexaflow.migrateName" -}}
{{- include "dexaflow.suffixRole" (dict "base" (include "dexaflow.name" .) "role" "migrate") -}}
{{- end -}}

{{/*
Pod-template labels for the migration hook Job. Kept whole and in one place so
the set that must NOT be a superset of any control-plane selector has a single
definition. instance is retained on purpose: `kubectl -n <ns> get pods -l
app.kubernetes.io/instance=<release>` is how an operator finds a wedged migration,
and it is not a key any control-plane selector can match alone.

scripts/check-migrate-pod-selection.sh renders the chart and asserts no
Service/PDB selector is a subset of this map, in every mode.
*/}}
{{/*
Name of the installation ConfigMap (ADR 0090 decision 3). The migrate wrapper
creates and updates it; the chart never renders it, so `helm uninstall` leaves
it in place and a reinstall against an emptied database reads as a replaced
one. The control plane reads its id through DEXAFLOW_DATABASE_INSTALLATION_ID.
*/}}
{{- define "dexaflow.installationConfigMapName" -}}
{{- printf "%s-installation" (include "dexaflow.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* The migration Job's ServiceAccount, Role and RoleBinding name. */}}
{{- define "dexaflow.migrateServiceAccountName" -}}
{{- printf "%s-migrate" (include "dexaflow.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Hook annotations of the migration Job's RBAC: before the Job (weight 0). */}}
{{- define "dexaflow.migrateRBACHookAnnotations" -}}
"helm.sh/hook": pre-install,pre-upgrade
"helm.sh/hook-weight": "-5"
"helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
{{- end -}}

{{/*
installation.id, refused unless it is a name the wrapper accepts: 1 to 128
letters, digits, '.', '_' or '-', starting with a letter or digit
(internal/migrator validInstallationID).
*/}}
{{- define "dexaflow.installationID" -}}
{{- $id := (.Values.installation | default dict).id | default "" | toString -}}
{{- if and $id (not (regexMatch "^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$" $id)) -}}
{{- fail (printf "installation.id %q is not 1 to 128 letters, digits, '.', '_' or '-', starting with a letter or digit" $id) -}}
{{- end -}}
{{- $id -}}
{{- end -}}

{{- define "dexaflow.migratePodLabels" -}}
app.kubernetes.io/name: {{ include "dexaflow.migrateName" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: migrate
{{- end -}}

{{- define "dexaflow.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "dexaflow.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
Role-aware ServiceAccount name (ADR 0049). Takes {ctx, role}. "all" keeps the
existing dexaflow.serviceAccountName (honoring serviceAccount.create/name), so the
non-split chart is unchanged. api/scheduler each get their own SA named after the
role, so the api can carry a RESTRICTED identity (no pod-create/apiserver RBAC)
while the scheduler keeps the privileged one: the split's security payoff.
*/}}
{{- define "dexaflow.roleServiceAccountName" -}}
{{- if and .role (ne .role "all") -}}
{{- /* Honor serviceAccount.name as the base (default fullname), then suffix by
role. So `serviceAccount.name=X` yields X-api / X-scheduler: the names an
operator using create=false must pre-provision (IRSA / Workload Identity). */ -}}
{{- $base := default (include "dexaflow.fullname" .ctx) .ctx.Values.serviceAccount.name -}}
{{- include "dexaflow.suffixRole" (dict "base" $base "role" .role) -}}
{{- else -}}
{{- include "dexaflow.serviceAccountName" .ctx -}}
{{- end -}}
{{- end -}}

{{/*
The control plane's own ServiceAccounts, comma-separated, that no DAG may name
in execution.service_account while task pods run in the release namespace: a
task running as one of them would get its cloud identity (IRSA, Workload
Identity, Pod Identity). Empty when tasks run in a namespace of their own, where
those names are other accounts. Operator additions from
executor.defaults.executionAllowlist.deniedServiceAccounts are always kept.
*/}}
{{- define "dexaflow.deniedTaskServiceAccounts" -}}
{{- $names := list -}}
{{- if eq (include "dexaflow.taskNamespace" .) .Release.Namespace -}}
{{- $names = append $names (include "dexaflow.serviceAccountName" .) -}}
{{- if .Values.split.enabled -}}
{{- $names = append $names (include "dexaflow.roleServiceAccountName" (dict "ctx" . "role" "api")) -}}
{{- $names = append $names (include "dexaflow.roleServiceAccountName" (dict "ctx" . "role" "scheduler")) -}}
{{- end -}}
{{- if .Values.migrations.enabled -}}
{{- $names = append $names (include "dexaflow.migrateServiceAccountName" .) -}}
{{- end -}}
{{- end -}}
{{- $names = concat $names (.Values.executor.defaults.executionAllowlist.deniedServiceAccounts | default list) -}}
{{- join "," (uniq $names) -}}
{{- end -}}

{{/*
Pod labels, comma-separated key=value, that no DAG may declare while task pods
run in the release namespace: the instance label every control-plane selector
(Service, NetworkPolicy, PodDisruptionBudget) matches on, so a task pod is never
selected as part of the control plane. Operator additions from
executor.defaults.executionAllowlist.deniedLabels are always kept.
*/}}
{{- define "dexaflow.deniedTaskLabels" -}}
{{- $labels := list -}}
{{- if eq (include "dexaflow.taskNamespace" .) .Release.Namespace -}}
{{- $labels = append $labels (printf "app.kubernetes.io/instance=%s" .Release.Name) -}}
{{- end -}}
{{- range (.Values.executor.defaults.executionAllowlist.deniedLabels | default list) -}}
{{- if not (regexMatch "^[^=]+=" (toString .)) -}}
{{- fail (printf "executor.defaults.executionAllowlist.deniedLabels: %q is not key=value" (toString .)) -}}
{{- end -}}
{{- end -}}
{{- $labels = concat $labels (.Values.executor.defaults.executionAllowlist.deniedLabels | default list) -}}
{{- join "," (uniq $labels) -}}
{{- end -}}

{{/*
Name of the cluster-scoped TokenReview ClusterRole + ClusterRoleBinding. Cluster
scope means one global namespace for these names, so the name carries BOTH the
release name and the namespace it was installed into: two Dexaflow releases in one
cluster must not fight over a single object (and a `helm uninstall` of one must
not revoke the other's permission). Kubernetes allows a 253-char DNS-subdomain
name here, so neither half needs truncating.
*/}}
{{- define "dexaflow.tokenReviewName" -}}
{{- printf "%s-%s-tokenreview" (include "dexaflow.fullname" .) .Release.Namespace -}}
{{- end -}}

{{/*
Guaranteed replica floor of the Deployment a PodDisruptionBudget would protect:
the smallest number of pods the chart promises to keep, not the largest it may
scale to. Non-split: replicaCount, or autoscaling.minReplicas when the HPA owns
the count (it never scales below that floor, and replicaCount is ignored). Split
(ADR 0049): the active-active api Deployment's count, the scheduler is a single
leader and is never covered by a PDB. The PDB auto mode keys on this value: a
budget over a floor of one blocks every voluntary eviction of that pod (node
drains and auto-upgrades stall), so it is only safe-by-default above one.
*/}}
{{- define "dexaflow.controlPlaneReplicaFloor" -}}
{{- $floor := .Values.replicaCount -}}
{{- if .Values.split.enabled -}}
{{- $floor = .Values.split.api.replicaCount -}}
{{- end -}}
{{- if .Values.autoscaling.enabled -}}
{{- $floor = .Values.autoscaling.minReplicas -}}
{{- end -}}
{{- int $floor -}}
{{- end -}}

{{/*
Replicas of the split scheduler Deployment (#2316, ADR 0105): 1, a single
leader, or 2, a leader and a standby waiting on the same advisory lock, as the
non-split replicaCount: 2 does. Before 0.5.10 the chart pinned it to 1 and
ignored the value, so a value file may carry any number left over from then:
refuse everything but 1 and 2 rather than start that many schedulers on an
upgrade. A third replica adds nothing a second does not, since only one leads.
*/}}
{{- define "dexaflow.splitSchedulerReplicas" -}}
{{- $raw := ((.Values.split | default dict).scheduler | default dict).replicaCount -}}
{{- if kindIs "invalid" $raw -}}
1
{{- else -}}
{{- $n := toString $raw -}}
{{- if not (has $n (list "1" "2")) -}}
{{- fail (printf "split.scheduler.replicaCount must be 1 (a single leader) or 2 (a leader and a standby), got %q. Only one scheduler leads at a time, so a third replica adds a pod and no failover. Charts before 0.5.10 ignored this value and always ran one scheduler; set it to 1 to keep that, or 2 for dispatch failover in split mode. See ADR 0105." $n) -}}
{{- end -}}
{{- $n -}}
{{- end -}}
{{- end -}}

{{/*
Largest number of control-plane pods that may mount the logs volume at once:
the ceiling, not the floor. Non-split: replicaCount, or autoscaling.maxReplicas
when the HPA owns the count. Split (ADR 0049): the scheduler writes logs and
every api replica reads them from the same volume, so the mounters are the api
replicas (or their HPA ceiling) plus the scheduler replicas. Both the single-writer
PVC render guard and the per-pod emptyDir warning key on this value, so a shape
one of them misses is a shape both miss: there is one definition.
*/}}
{{- define "dexaflow.logMounterCeiling" -}}
{{- $n := .Values.replicaCount -}}
{{- if .Values.autoscaling.enabled -}}
{{- $n = .Values.autoscaling.maxReplicas -}}
{{- end -}}
{{- if .Values.split.enabled -}}
{{- $api := .Values.split.api.replicaCount -}}
{{- if .Values.autoscaling.enabled -}}
{{- $api = .Values.autoscaling.maxReplicas -}}
{{- end -}}
{{- $n = add (int $api) (include "dexaflow.splitSchedulerReplicas" . | int) -}}
{{- end -}}
{{- int $n -}}
{{- end -}}

{{/*
Whether the PodDisruptionBudget renders. podDisruptionBudget.enabled is
tri-state: an explicit true/false wins (true on a single replica is the
operator's informed choice, and NOTES.txt says what it costs: via
dexaflow.pdbEnabledExplicit, so the warning follows every spelling this helper
honours); unset (auto) renders the PDB exactly when the guaranteed replica floor
is above one, i.e. when there is a second pod to keep serving while one is
evicted.

The explicit half accepts the STRING spellings of the two booleans as well as
real booleans, because a GitOps tool does not send booleans: Argo CD's
`helm.parameters` and `helm --set-string` pass every override as a string, and a
`kindIs "bool"` test alone read `"true"` as "not a bool" and fell through to
auto, so an operator who asked for a budget on a single replica got none, with
no diagnostic anywhere (#905). Anything else non-empty is a `fail` rather than
another silent fallback to auto: the whole failure mode here was a value that
looked accepted and did nothing.
*/}}
{{- define "dexaflow.pdbEnabled" -}}
{{- $enabled := .Values.podDisruptionBudget.enabled -}}
{{- $auto := gt (include "dexaflow.controlPlaneReplicaFloor" . | int) 1 -}}
{{- if kindIs "bool" $enabled -}}
{{- $enabled -}}
{{- else if kindIs "invalid" $enabled -}}
{{- $auto -}}
{{- else -}}
{{- $spelled := lower (toString $enabled) -}}
{{- if eq $spelled "" -}}
{{- $auto -}}
{{- else if eq $spelled "true" -}}
true
{{- else if eq $spelled "false" -}}
false
{{- else -}}
{{- /* %q over the raw interface garbles anything that is not a string: an
integer renders as a quoted rune (`'\x05'`) or a bad-verb error, and neither
names what the operator typed. Quote the string CONVERSION and add the kind, so
the message is legible for every value that can reach here (#905). */ -}}
{{- fail (printf "podDisruptionBudget.enabled must be a boolean, the string \"true\" or \"false\", or empty for auto (got %q, kind %s). It is tri-state: empty renders the PodDisruptionBudget exactly when the guaranteed replica floor is above one, true forces it on, false forces it off. The string spellings are accepted because Argo CD's helm.parameters and helm --set-string pass every override as a string; any other value is refused rather than silently falling back to auto, which would leave a budget the operator asked for unrendered with no diagnostic. See #905." (toString $enabled) (kindOf $enabled)) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Whether podDisruptionBudget.enabled was set EXPLICITLY: "true" when it is, empty
when the release is in auto mode. It reports the SPELLING, not the YAML type: a
bool, or a non-empty value that lowercases to `true` or `false`, is explicit;
unset, null and empty are auto.

NOTES.txt needs this and `kindIs "bool"` will not do. Both of its budget branches
used to key on the value being a real bool, which was correct only while the
helper above ignored the string spellings. Once it honoured them, a
string-spelled `"true"` at a single replica rendered the budget and skipped the
warning that says what the budget costs: drains hanging on the one pod,
auto-upgrades stalling, so the Argo CD path this exists to serve got the trap
without the diagnostic, where before it got neither. The upgrade note has the
mirror bug: it attributes the budget to auto-selection ("replica floor > 1") over
a value the operator set by hand. One predicate, used by both branches (#905).

It deliberately does NOT validate: an unparseable value is `fail`ed by
dexaflow.pdbEnabled, which every consumer of this predicate also renders, so
duplicating the refusal here would only risk the two disagreeing.
*/}}
{{- define "dexaflow.pdbEnabledExplicit" -}}
{{- $enabled := .Values.podDisruptionBudget.enabled -}}
{{- if kindIs "bool" $enabled -}}
true
{{- else if kindIs "invalid" $enabled -}}
{{- else if has (lower (toString $enabled)) (list "true" "false") -}}
true
{{- end -}}
{{- end -}}

{{/*
The EXPLICIT deployment.strategy, trimmed and stringified once: empty means the
caller should auto-select. It is the one definition both the render
(_controlplane-deployment.tpl) and the single-writer RollingUpdate refusal
(deployment.yaml) read, so the value that is judged is the value that renders.

It is an allowlist for the same reason the access mode became one. The template
rendered this value VERBATIM into spec.strategy.type and the refusal compared it
EXACTLY, which left two holes on the same key:

  - `rollingupdate` matched neither, so it skipped the refusal AND the
    auto-selection, rendered as-is, and the apiserver rejected the install after
    a clean render: the defect class this chart refuses at render time.
  - `RollingUpdate ` (one trailing space) skipped the refusal too, but YAML
    strips a trailing space from a plain scalar, so the apiserver ACCEPTED it.
    That is worse: the operator gets exactly the Multi-Attach deadlock the
    refusal exists to prevent, reached THROUGH the refusal.

So: trim, allow only empty / RollingUpdate / Recreate, and fail anything else
rather than pass it to the apiserver (#905).

ASSUMES the chart renders no surge knob. Deployment.spec.strategy.rollingUpdate
(maxSurge / maxUnavailable) is deliberately absent, which is what makes
"RollingUpdate over a single-writer volume" unconditionally a deadlock: the
default maxSurge of 25% rounds up to one extra pod. A future PR that exposes
maxSurge makes this guard WRONG: `maxSurge: 0` rolls a single-writer volume
safely, and it must then gate the refusal on the surge being non-zero. The one
shape where an operator legitimately wants the surge today is a node-pinned
local volume, where both pods land on the same node and the volume is
re-attachable there; that operator can patch spec.strategy on the rendered
Deployment rather than have the chart weaken the guard for everyone.
*/}}
{{- define "dexaflow.deploymentStrategy" -}}
{{- $raw := .Values.deployment.strategy -}}
{{- $strategy := "" -}}
{{- if not (kindIs "invalid" $raw) -}}
{{- $strategy = trim (toString $raw) -}}
{{- end -}}
{{- if not (has $strategy (list "" "RollingUpdate" "Recreate")) -}}
{{- fail (printf "deployment.strategy=%q (kind %s) is not a Deployment update strategy: set RollingUpdate, Recreate, or \"\" to let the chart auto-select (Recreate over a single-writer logs PVC, RollingUpdate otherwise). The value is rendered verbatim into spec.strategy.type and compared exactly, so an unrecognized spelling used to bypass both the single-writer RollingUpdate refusal and the auto-selection: the apiserver then rejected the install, or (for a spelling it accepts after trimming, like a trailing space) accepted the surge onto a volume only one pod can hold. See #905." (toString $raw) (kindOf $raw)) -}}
{{- end -}}
{{- $strategy -}}
{{- end -}}

{{/*
Name of the HOOK Secret. It exists only to feed the pre-install/pre-upgrade
migration Job, which runs before the normal manifest is applied and therefore
cannot read a tracked resource. Nothing long-lived may reference it: under Argo
CD a hook is deleted and recreated in separate passes of one operation, is
excluded from the compared state, and is not restored by self-heal, so an
interrupted sync removes it permanently while the Application still reports
Synced (#1142).
*/}}
{{- define "dexaflow.secretName" -}}
{{- printf "%s-secrets" (include "dexaflow.fullname" .) -}}
{{- end -}}

{{/*
Name of the DURABLE Secret holding inline credentials. This is an ordinary
tracked resource, which is what the control-plane Deployment reads. A new name
rather than the hook's: Helm stamps ownership metadata only on main-manifest
resources, so the live hook Secret carries no meta.helm.sh/release-name and
adopting its name into the manifest would abort every `helm upgrade` from 0.4.6
with an ownership conflict.
*/}}
{{- define "dexaflow.credentialsSecretName" -}}
{{- printf "%s-credentials" (include "dexaflow.fullname" .) -}}
{{- end -}}

{{/*
agentTLS mode resolution (#690). Precedence, matching the three states the chart
supports:
  1. BYO: serverCertSecret AND caConfigMap both set: the operator brings a
                cert-manager Certificate Secret + CA trust bundle. Use them verbatim.
  2. auto-gen: otherwise, when agentTLS.autoGenerate is true: the chart renders a
                stable self-signed CA + server cert (agent-tls-autogen.yaml) so a
                fresh cluster needs no cert-manager and no pre-created Secret (#690).
  3. none: auto-gen off and nothing supplied: the deployment guard `fail`s.
dexaflow.agentTLS.autoGenerated returns "true" only in case 2, so every template
that must branch on auto-gen keys off one predicate.
*/}}
{{- define "dexaflow.agentTLS.autoGenerated" -}}
{{- if and .Values.agentTLS.enabled (not (and .Values.agentTLS.serverCertSecret .Values.agentTLS.caConfigMap)) .Values.agentTLS.autoGenerate -}}
true
{{- end -}}
{{- end -}}

{{/*
Effective name of the kubernetes.io/tls Secret holding the gRPC server cert. In
BYO mode it is the operator-supplied serverCertSecret; in auto-gen mode it is the
chart-generated "<fullname>-agent-tls" (agent-tls-autogen.yaml renders it under
this exact name). Keeping the name in one helper means the Deployment volume and
the generator can never disagree.
*/}}
{{- define "dexaflow.agentTLS.serverCertSecretName" -}}
{{- if eq (include "dexaflow.agentTLS.autoGenerated" .) "true" -}}
{{- printf "%s-agent-tls" (include "dexaflow.fullname" .) -}}
{{- else -}}
{{- .Values.agentTLS.serverCertSecret -}}
{{- end -}}
{{- end -}}

{{/*
Effective name of the ConfigMap (key ca.crt) task pods mount to verify the server
cert. BYO: the operator-supplied caConfigMap; auto-gen: "<fullname>-agent-ca".
*/}}
{{- define "dexaflow.agentTLS.caConfigMapName" -}}
{{- if eq (include "dexaflow.agentTLS.autoGenerated" .) "true" -}}
{{- printf "%s-agent-ca" (include "dexaflow.fullname" .) -}}
{{- else -}}
{{- .Values.agentTLS.caConfigMap -}}
{{- end -}}
{{- end -}}

{{/* The image reference, defaulting the tag to the chart appVersion. */}}
{{/*
The migrate image: migrations.image.tag, else image.tag, so a server and its
migrations come from the same release when only image.tag is set, else the
chart's appVersion.
*/}}
{{- define "dexaflow.migrateImage" -}}
{{- $tag := .Values.migrations.image.tag | default .Values.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" .Values.migrations.image.repository $tag -}}
{{- end -}}

{{- define "dexaflow.image" -}}
{{- $tag := .Values.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}

{{/*
In-cluster gRPC address task pods dial, unless overridden. When split.enabled
(ADR 0049) the agent gRPC endpoint lives on the scheduler Service, so task pods
must dial "<fullname>-scheduler", not the bare fullname (which in split mode is
the api Service and serves no gRPC).
*/}}
{{- define "dexaflow.agentControlPlaneAddr" -}}
{{- if .Values.config.agentControlPlaneAddr -}}
{{- .Values.config.agentControlPlaneAddr -}}
{{- else -}}
{{- $svc := include "dexaflow.fullname" . -}}
{{- if .Values.split.enabled -}}
{{- /* Use roleName (not a raw printf) so this DNS name matches the scheduler
Service exactly, including its trunc-63: a long release name would otherwise
diverge and agents would dial a name no Service answers to. */ -}}
{{- $svc = include "dexaflow.roleName" (dict "ctx" . "role" "scheduler") -}}
{{- end -}}
{{- printf "%s.%s.svc.cluster.local:%d" $svc .Release.Namespace (int .Values.ports.grpc) -}}
{{- end -}}
{{- end -}}

{{/*
Whether this apiserver supports the native preStop `sleep` hook action, which is
gated on PodLifecycleSleepAction: BETA and on by default from 1.30, ALPHA and OFF
in 1.29, and not present in the API types at all before that. Below 1.30 the
apiserver nils the field and its own validation then rejects the empty
`preStop: {}` it is left with ("must specify a handler type"), so rendering the
hook onto an older cluster REJECTS the Deployment and hard-fails `helm install`
it is not silently dropped. The project's floor is 1.27, so this is a render
gate rather than a `kubeVersion` in Chart.yaml, which would refuse to install on
1.27-1.29 outright; below 1.30 the install succeeds and keeps the pre-hook
behavior instead (#918).

Returns "true" only when the hook can be rendered. Both the renderer
(_controlplane-deployment.tpl) and the NOTES.txt warning that tells the operator
the hook was dropped ask THIS helper, so the two can never disagree about which
clusters get the hook.

Note the limits of a semver test, both documented on
`deployment.preStopSleepSeconds`: a `helm template | kubectl apply` pipeline on a
helm 3 client defaults its capabilities to v1.20.0 and so omits the hook even
against a modern cluster (safe direction: the sleep is an optimization, not a
correctness requirement); and this is a proxy for a feature gate, so a
self-managed 1.30+ apiserver started with
`--feature-gates=PodLifecycleSleepAction=false` renders the hook and rejects the
Deployment, because nothing in discovery reports gate state.
*/}}
{{- define "dexaflow.preStopSleepHookSupported" -}}
{{- if semverCompare ">=1.30.0-0" .Capabilities.KubeVersion.Version -}}
true
{{- end -}}
{{- end -}}

{{/*
probes.readiness.timeoutSeconds, validated, and the server's probe budget
derived from it.

/readyz bounds its whole handler at server.probe_budget, and that budget has to
sit UNDER the kubelet's timeout, because the two are one relationship read from
both ends: the server has to give up first, or the kubelet cancels a probe that
was about to answer and the operator gets a timeout with no log line naming the
dependency instead of a 503 that names it (#1041).

The chart renders the budget as the timeout minus one second
(dexaflow.readinessProbeBudget, #1050): a subtraction rather than a ratio, so the
server always keeps one second of margin, and one value the operator sets, so
raising the timeout for a slow metadatabase raises the budget with it. The
floor of 3 keeps the budget at the 2s every earlier release used or more, so a
timeout of 1 cannot render a budget of 0.
*/}}
{{- define "dexaflow.readinessTimeoutSeconds" -}}
{{- $min := 3 -}}
{{- $raw := .Values.probes.readiness.timeoutSeconds -}}
{{- $v := int $raw -}}
{{- if lt $v $min -}}
{{- fail (printf "probes.readiness.timeoutSeconds=%v is below the %ds floor. The leoflow-server /readyz handler bounds itself at one second under this timeout, and at no less than 2s, so it answers before the kubelet gives up; a shorter kubelet timeout leaves it no room and turns every slow-dependency probe into a timeout that logs nothing, instead of a 503 naming the dependency. Raise it to %d or more. If you need the kubelet to react faster than 3s, lower probes.readiness.periodSeconds or failureThreshold instead: those shorten time-to-unready without cutting off the answer. See #1041." $raw $min $min) -}}
{{- end -}}
{{- $v -}}
{{- end -}}

{{- define "dexaflow.readinessProbeBudget" -}}
{{- printf "%ds" (sub (int (include "dexaflow.readinessTimeoutSeconds" .)) 1) -}}
{{- end -}}

{{/*
taskNetworkPolicy.allowMetadataEgress, validated and rendered as ipBlock peers.

This list is the only way through the 169.254.0.0/16 exception the task-pod
policy always installs, and that exception is the one containment the policy's
whole security story rests on. values.yaml documented the hatch as "one /32
each, never the whole range" and nothing enforced it, so `169.254.0.0/16`
rendered happily, and it does not merely widen the hatch, it removes the block:
egress rules are ADDITIVE. k8s.io/api networking/v1 (NetworkPolicySpec.Egress)
defines outgoing traffic as allowed "if the traffic matches at least one egress
rule across all of the NetworkPolicy objects whose podSelector matches the pod",
and IPBlock.Except narrows only the ipBlock it belongs to. So a second rule
allowing the range overrides the first rule's except-list, and the rendered
manifest still shows the except-list while nothing is blocked (#958).

Hence a render-time refusal, the same end the chart fails at for the other
unsafe couplings (deployment.yaml's single-writer volume, pdb.yaml's
minAvailable/maxUnavailable pair): the alternative is a cluster that installs
and is silently less contained than its own documentation claims.

What is accepted, deliberately:
  - an IPv4 address with /32, or an IPv6 address with /128: "one host" is the
    invariant, and it is the ONLY one enforced.

    Membership of 169.254.0.0/16 is deliberately NOT checked, and the honest
    statement of what that costs is: this field re-permits ANY single host,
    including one that blockPrivateNetworks or extraExcept took away.
    `blockPrivateNetworks=true` with `allowMetadataEgress: [10.96.0.1/32]`
    renders, and hands back the EKS apiserver ClusterIP the except list had just
    removed. That is a real footgun and it is a deliberate one: a single host is
    the smallest thing this field can grant, `extraEgress` is not needed for it,
    and an in-range check would refuse the legitimate IPv6 endpoint below, which
    lives outside 169.254.0.0/16 entirely.

    An earlier version of this comment claimed the containment was "the same
    either way" while naming that exact counterexample in a parenthesis. It was
    not; the render above disproves it.
  - IPv6 at all, because the allow-all rule is `0.0.0.0/0` and therefore matches
    no IPv6 destination: this list is the only way to reach an IPv6 metadata
    endpoint (EKS Pod Identity serves one at fd00:ec2::23) while the policy is on.
  - surrounding whitespace, trimmed here and in what renders. A quoted
    " 169.254.169.254/32 " keeps its padding through YAML and renders a cidr the
    apiserver rejects; trimming is a value fix, not cosmetics.
  - string-typed values, which is all Helm ever delivers: Argo CD's
    helm.parameters and `--set-string` pass every override as a string.

What is refused, and why each one is not just the string the issue named:
  - any prefix below the host width (/16, /24, /0, IPv6 /64): the reported hole;
  - a prefix above it (/33) or a non-numeric one, which renders clean and is
    rejected by the apiserver after the install reports success;
  - a bare address with no prefix, same clean-render/failed-install shape;
  - an empty or blank entry;
  - anything that is not an address, so a typo is not silently installed;
  - a scalar instead of a list, which is what an unindexed GitOps override
    delivers. `range` over it used to die with "range can't iterate over
    169.254.169.254/32", naming neither the value nor the fix.

An IPv4-mapped IPv6 literal is refused in BOTH of its spellings: the dotted
`::ffff:169.254.169.254/128` and the hex `::ffff:a9fe:a9fe/128`. The dotted one
fell out of the IPv6 shape check (no `.` in its class) and the hex one did not,
so the same address was accepted or refused depending on how it was written.
The plain IPv4 /32 spelling is the one to use.

The refusal lives with the RENDER, not beside it: task-networkpolicy.yaml emits
the peers only through this helper, so a template that stops calling it stops
rendering the exceptions too. A guard the template no longer calls is the hole
that leaves every gate green while the protection is gone.

Not evaluated when taskNetworkPolicy.enabled is false: nothing renders then, so
there is no policy to reopen.
*/}}
{{- define "dexaflow.taskMetadataEgressPeers" -}}
{{- $why := "Every entry must name exactly ONE host, because NetworkPolicy egress rules are additive: k8s.io/api networking/v1 defines outgoing traffic as allowed if it matches at least one egress rule, so an allow rule here overrides the 169.254.0.0/16 entry in the allow-all rule's except-list and anything broader than a single host reopens the cloud-metadata range this policy exists to block. Accepted: an IPv4 address with /32 (GKE Workload Identity 169.254.169.254/32, EKS Pod Identity 169.254.170.23/32) or an IPv6 address with /128; surrounding whitespace is trimmed. To reach a wider range that is NOT the metadata range, use taskNetworkPolicy.extraEgress. See #958." -}}
{{- $raw := .Values.taskNetworkPolicy.allowMetadataEgress -}}
{{- if not (kindIs "slice" $raw) -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress must be a list, one CIDR per entry (got %q, kind %s). A scalar arrives when the override is sent unindexed; use list syntax instead: --set taskNetworkPolicy.allowMetadataEgress[0]=169.254.169.254/32, or --set \"taskNetworkPolicy.allowMetadataEgress={169.254.169.254/32,169.254.170.23/32}\". %s" (toString $raw) (kindOf $raw) $why) -}}
{{- end -}}
{{- $peers := list -}}
{{- range $i, $e := $raw -}}
{{- $s := trim (toString $e) -}}
{{- if eq $s "" -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q is empty. %s" $i $s $why) -}}
{{- end -}}
{{- $parts := splitList "/" $s -}}
{{- if eq (len $parts) 1 -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q has no prefix length. %s" $i $s $why) -}}
{{- end -}}
{{- if ne (len $parts) 2 -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q is not an IPv4 or IPv6 address in CIDR form. %s" $i $s $why) -}}
{{- end -}}
{{- $host := index $parts 0 -}}
{{- $prefix := index $parts 1 -}}
{{- $v6 := contains ":" $host -}}
{{- /* IPv4 is validated in full (leading zeros included, which net.ParseIP also
rejects). IPv6 is validated for shape: hex groups, at most one "::", and the
group count a valid address can have. */ -}}
{{- $hostOK := false -}}
{{- if $v6 -}}
{{- $hostOK = and (regexMatch "^[0-9A-Fa-f]{0,4}(:[0-9A-Fa-f]{0,4}){2,7}$" $host) (le (len (splitList "::" $host)) 2) -}}
{{- if and $hostOK (not (contains "::" $host)) -}}
{{- $hostOK = eq (len (splitList ":" $host)) 8 -}}
{{- end -}}
{{- else -}}
{{- $hostOK = regexMatch "^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])$" $host -}}
{{- end -}}
{{- /* Both spellings of an IPv4-mapped address, so the same host cannot be
       accepted in hex and refused in dotted form. */ -}}
{{- if hasPrefix "::ffff:" (lower $host) -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q is an IPv4-mapped IPv6 literal; write the address as a plain IPv4 /32 instead. %s" $i $s $why) -}}
{{- end -}}
{{- if not $hostOK -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q is not an IPv4 or IPv6 address in CIDR form. %s" $i $s $why) -}}
{{- end -}}
{{- if not (regexMatch "^(0|[1-9][0-9]*)$" $prefix) -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q has a prefix length of /%s, which is not a plain decimal number without leading zeros. %s" $i $s $prefix $why) -}}
{{- end -}}
{{- /* Sprig's atoi discards strconv's error and returns 0, so a prefix too long
       to parse would otherwise fall into the "selects more than one host" branch
       below and be refused for the wrong reason. */ -}}
{{- if gt (len $prefix) 3 -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q has a prefix length of /%s, which is too long to be one. %s" $i $s $prefix $why) -}}
{{- end -}}
{{- $want := 32 -}}
{{- $family := "IPv4" -}}
{{- if $v6 -}}
{{- $want = 128 -}}
{{- $family = "IPv6" -}}
{{- end -}}
{{- $n := atoi $prefix -}}
{{- if lt $n $want -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q has prefix /%s, which selects more than one host (%s needs /%d). %s" $i $s $prefix $family $want $why) -}}
{{- end -}}
{{- if gt $n $want -}}
{{- fail (printf "taskNetworkPolicy.allowMetadataEgress[%d]=%q has prefix /%s, which is not a valid %s prefix length (%s needs /%d). %s" $i $s $prefix $family $family $want $why) -}}
{{- end -}}
{{- $peers = append $peers (printf "- ipBlock:\n    cidr: %q" $s) -}}
{{- end -}}
{{- join "\n" $peers -}}
{{- end -}}

{{/*
autoscaling.maxReplicas, validated against autoscaling.minReplicas.

The two are independent values with independent defaults (2 and 6), so
overriding only one silently inverts them: `--set autoscaling.maxReplicas=1`
renders `minReplicas: 2` / `maxReplicas: 1`, which the apiserver rejects
outright. The operator gets a failed install and a message about HPA field
semantics, naming neither leoflow value nor the one they actually set.

This is the class the chart already refuses everywhere else: a render that
looks clean and then fails the install (#905's PDB and strategy guards, #1041's
readiness floor). Refusing at render time puts the diagnosis in front of the
person who typed the value, while they are still typing.

Setting max BELOW min is far likelier than the reverse, because 1 is the
obvious value for someone shrinking a deployment and the min default is 2.
*/}}
{{- define "dexaflow.autoscalingBound" -}}
{{- $which := .which -}}
{{- $ctx := .ctx -}}
{{- $rawMin := $ctx.Values.autoscaling.minReplicas -}}
{{- $rawMax := $ctx.Values.autoscaling.maxReplicas -}}
{{- /* Both bounds are validated and RENDERED through here, never raw.
       An earlier version validated `int $v` and rendered the raw value, so
       `minReplicas: 2.9` / `maxReplicas: 2.1` in a values file coerced to 2 and
       2, passed the comparison, and then rendered 2.9 and 2: the apiserver
       rejects that, which is #947 straight back. The chart already learned this
       once: dexaflow.deploymentStrategy's own docstring says it judges the
       validated value the template renders, "not the raw one". */ -}}
{{- range $name, $raw := dict "minReplicas" $rawMin "maxReplicas" $rawMax -}}
{{- if not (kindIs "int" $raw) -}}
{{- if not (regexMatch "^-?[0-9]+$" (toString $raw)) -}}
{{- fail (printf "autoscaling.%s=%v (kind %s) is not a whole number of replicas. A HorizontalPodAutoscaler bound is an int32; a float or a non-numeric string is either rejected by the apiserver or silently truncated. See #947." $name $raw (kindOf $raw)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $min := int $rawMin -}}
{{- $max := int $rawMax -}}
{{- /* min first: a negative min otherwise reports "raise the maximum to at
       least -1", which is advice that produces another invalid HPA. */ -}}
{{- if lt $min 1 -}}
{{- fail (printf "autoscaling.minReplicas=%v, and a HorizontalPodAutoscaler minimum below 1 is rejected unless the HPAScaleToZero feature gate is on, which this chart does not assume. Set it to 1 or more. See #947." $rawMin) -}}
{{- end -}}
{{- if lt $max 1 -}}
{{- fail (printf "autoscaling.maxReplicas=%v, and a HorizontalPodAutoscaler maximum below 1 is meaningless: the target would be scaled to nothing. Set it to at least autoscaling.minReplicas (%v). See #947." $rawMax $rawMin) -}}
{{- end -}}
{{- if gt $max 2147483647 -}}
{{- fail (printf "autoscaling.maxReplicas=%v exceeds the int32 ceiling a HorizontalPodAutoscaler bound is stored in. See #947." $rawMax) -}}
{{- end -}}
{{- if lt $max $min -}}
{{- fail (printf "autoscaling.maxReplicas=%v is below autoscaling.minReplicas=%v, and the apiserver rejects a HorizontalPodAutoscaler whose maximum is under its minimum. The two are independent values with independent defaults (min 2, max 6), so setting only one inverts them: this is what `--set autoscaling.maxReplicas=1` alone produces. Set both, or raise the maximum to at least %v. See #947." $rawMax $rawMin $min) -}}
{{- end -}}
{{- if eq $which "min" -}}{{- $min -}}{{- else -}}{{- $max -}}{{- end -}}
{{- end -}}

{{/*
Name of the ConfigMap carrying the OIDC settings that CANNOT travel as env vars.
Only auth.oidc.tenantClaims and auth.oidc.roleMappings live there: both are maps,
and viper binds env only for the scalar leaves registered in serverDefaults,
these two are deliberately absent from it because a Google `hd` key is a dotted
domain that viper's "." delimiter would split into nested maps (#826). The server
reads them out-of-band from the YAML file named by DEXAFLOW_CONFIG
(internal/config/server.go, decodeDottedOIDCMaps), which is the file this
ConfigMap holds.

Suffixed off fullname rather than roleName: the maps are identical for every
role, so the split api and scheduler Deployments mount one object instead of two
copies that could drift apart on a partial upgrade.
*/}}
{{- define "dexaflow.iapBackendConfigName" -}}
{{- printf "%s-iap" (include "dexaflow.fullname" .) -}}
{{- end -}}

{{/*
Whether the chart puts IAP on the load balancer (ADR 0120): a BackendConfig
and the gce Ingress class.
*/}}
{{- define "dexaflow.iapLoadBalancer" -}}
{{- if and (or .Values.auth.iap.enabled .Values.auth.iap.loadBalancerOnly) .Values.auth.iap.backendConfig.create -}}true{{- end -}}
{{- end -}}

{{/*
Whether the server reads the chart's partial config file: the OIDC maps, or the
IAP tenant pin (ADR 0120), neither of which an env var can carry.
*/}}
{{- define "dexaflow.ssoConfigFile" -}}
{{- if or .Values.auth.oidc.enabled .Values.auth.iap.enabled .Values.executor.policy -}}true{{- end -}}
{{- end -}}

{{/*
dexaflow.policyOnlyConfigFile: the server config file is mounted for
executor.policy alone (ADR 0063, #1479), so no sign-in block sets
DEXAFLOW_CONFIG and the policy's own env entry has to.
*/}}
{{- define "dexaflow.policyOnlyConfigFile" -}}
{{- if and .Values.executor.policy (not (or .Values.auth.oidc.enabled .Values.auth.iap.enabled)) -}}true{{- end -}}
{{- end -}}

{{- define "dexaflow.oidcConfigMapName" -}}
{{- printf "%s-oidc" (include "dexaflow.fullname" .) -}}
{{- end -}}

{{/*
dexaflow.quantity: a Kubernetes resource quantity in base units (cores or
bytes) as a float, or "" when the value is not one the chart can read (the
apiserver then judges it). Reads a whole or decimal number with a binary
suffix (Ki to Ei), a decimal suffix (m, k to E) or a decimal exponent.
*/}}
{{- define "dexaflow.quantity" -}}
{{- $raw := . -}}
{{- if kindIs "float64" $raw -}}{{- $raw = printf "%f" $raw -}}{{- end -}}
{{- $raw = toString $raw | trim -}}
{{- if regexMatch "^([0-9]+(\\.[0-9]*)?|\\.[0-9]+)(m|Ki|Mi|Gi|Ti|Pi|Ei|k|M|G|T|P|E|[eE][+-]?[0-9]{1,2})?$" $raw -}}
{{- $num := regexFind "^([0-9]+(\\.[0-9]*)?|\\.[0-9]+)" $raw -}}
{{- $unit := trimPrefix $num $raw -}}
{{- $v := float64 (printf "0%s" $num) -}}
{{- if regexMatch "^[eE][+-]?[0-9]" $unit -}}
{{- $exp := int (substr 1 -1 $unit | trimPrefix "+") -}}
{{- range until (int (max $exp (sub 0 $exp))) -}}
{{- if gt $exp 0 -}}{{- $v = mulf $v 10 -}}{{- else -}}{{- $v = divf $v 10 -}}{{- end -}}
{{- end -}}
{{- else -}}
{{- $v = mulf $v (get (dict "" 1 "m" 0.001 "k" 1e3 "M" 1e6 "G" 1e9 "T" 1e12 "P" 1e15 "E" 1e18 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "Pi" 1125899906842624 "Ei" 1152921504606846976) $unit) -}}
{{- end -}}
{{- printf "%f" $v -}}
{{- end -}}
{{- end -}}

{{/*
dexaflow.requestsWithinLimits fails the render when a control-plane request is
above its limit. The apiserver refuses that Deployment naming only the two
numbers, and it is what values that set resources.requests alone produce:
Helm merges them over the chart's default limits.
*/}}
{{- define "dexaflow.requestsWithinLimits" -}}
{{- $res := .Values.resources | default dict -}}
{{- range $kind := list "cpu" "memory" -}}
{{- $req := dig "requests" $kind "" $res -}}
{{- $lim := dig "limits" $kind "" $res -}}
{{- if and $req $lim -}}
{{- $r := include "dexaflow.quantity" $req -}}
{{- $l := include "dexaflow.quantity" $lim -}}
{{- if and $r $l (gt (float64 $r) (float64 $l)) -}}
{{- fail (printf "resources.requests.%s %q is above resources.limits.%s %q, which Kubernetes refuses. Values that set resources.requests alone keep the chart's default limits (cpu 1, memory 512Mi): set resources.limits.%s too." $kind (toString $req) $kind (toString $lim) $kind) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
GOMEMLIMIT for the control-plane container: goMemLimit.percent of
resources.limits.memory, in whole MiB. The Go runtime does not read the cgroup
limit on its own; without this variable the GC paces on heap growth alone, so a
burst can be OOM-killed before a collection runs. A soft limit below the hard
one makes the GC work harder near the ceiling instead.

The fraction is computed here because the downward API cannot: a
resourceFieldRef on limits.memory yields the whole limit, and its divisor must
be a unit (1, 1Ki, 1Mi, ...), not a ratio. Any Kubernetes byte quantity is
read: a whole or decimal number (1, 1.5, .5) with a binary suffix (Ki to Ei),
a decimal suffix (k to E) or a decimal exponent (1e9, 2.5E8). Milli and
smaller suffixes (m, u, n) and signs are refused, as is anything else: the
render fails with the way out rather than shipping a guess.
*/}}
{{- define "dexaflow.goMemLimit" -}}
{{- $pct := (.Values.goMemLimit | default dict).percent -}}
{{- if kindIs "invalid" $pct -}}{{- $pct = 80 -}}{{- end -}}
{{- if not (regexMatch "^[0-9]+$" (toString $pct)) -}}
{{- fail (printf "goMemLimit.percent must be between 1 and 100 (got %v)" $pct) -}}
{{- end -}}
{{- if or (lt (int $pct) 1) (gt (int $pct) 100) -}}
{{- fail (printf "goMemLimit.percent must be between 1 and 100 (got %v)" $pct) -}}
{{- end -}}
{{- $raw := dig "limits" "memory" "" (.Values.resources | default dict) -}}
{{- if kindIs "float64" $raw -}}{{- $raw = printf "%.0f" $raw -}}{{- end -}}
{{- $raw = toString $raw -}}
{{- if not $raw -}}
{{- fail "goMemLimit.enabled requires resources.limits.memory: GOMEMLIMIT is a fraction of the container limit" -}}
{{- end -}}
{{- $quantity := "^([0-9]+(\\.[0-9]*)?|\\.[0-9]+)(Ki|Mi|Gi|Ti|Pi|Ei|k|M|G|T|P|E|[eE][+-]?[0-9]{1,2})?$" -}}
{{- if not (regexMatch $quantity $raw) -}}
{{- fail (printf "goMemLimit: cannot read resources.limits.memory %q; use a number (1, 1.5, .5) with a Ki, Mi, Gi, Ti, Pi, Ei, k, M, G, T, P or E suffix or a decimal exponent (1e9), or leave goMemLimit off and set GOMEMLIMIT through extraEnv" $raw) -}}
{{- end -}}
{{- $num := regexFind "^([0-9]+(\\.[0-9]*)?|\\.[0-9]+)" $raw -}}
{{- $unit := trimPrefix $num $raw -}}
{{- $bytes := float64 (printf "0%s" $num) -}}
{{- if regexMatch "^[eE][+-]?[0-9]" $unit -}}
{{- $exp := int (substr 1 -1 $unit | trimPrefix "+") -}}
{{- range until (int (max $exp (sub 0 $exp))) -}}
{{- if gt $exp 0 -}}{{- $bytes = mulf $bytes 10 -}}{{- else -}}{{- $bytes = divf $bytes 10 -}}{{- end -}}
{{- end -}}
{{- else -}}
{{- $scale := get (dict "" 1 "k" 1e3 "M" 1e6 "G" 1e9 "T" 1e12 "P" 1e15 "E" 1e18 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "Pi" 1125899906842624 "Ei" 1152921504606846976) $unit -}}
{{- $bytes = mulf $bytes $scale -}}
{{- end -}}
{{- $mib := int64 (floor (divf (mulf $bytes (int $pct)) 104857600)) -}}
{{- if lt $mib 1 -}}
{{- fail (printf "goMemLimit: %d%% of resources.limits.memory %q is below 1MiB" (int $pct) $raw) -}}
{{- end -}}
{{- printf "%dMiB" $mib -}}
{{- end -}}

{{/*
The namespace task pods, their staging PVCs, the executor Role/RoleBinding, the
auto-generated agent CA ConfigMap, the task ServiceAccount and the task
NetworkPolicy live in (#1682). Resolution order:

  1. taskNamespace, when set. An explicit value always wins, "leoflow" included.
  2. On `helm upgrade`, the namespace the release's running control plane already
     creates task pods in, read from the DEXAFLOW_EXECUTOR_TASK_NAMESPACE (or
     DEXAFLOW_EXECUTOR_TASK_NAMESPACE) env of its Deployments. Charts before
     #1682 defaulted an unset value to the literal "leoflow", so an install that
     relied on that default keeps its task pods and RBAC where they are instead
     of having them moved under running pods. lookup returns nothing under
     `helm template` and GitOps renderers, which then fall through to 3: those
     must set taskNamespace explicitly before upgrading (see the upgrade guide).
  3. The release namespace.
*/}}
{{- define "dexaflow.taskNamespace" -}}
{{- $ns := .Values.taskNamespace | default "" | trim -}}
{{- if and (not $ns) .Release.IsUpgrade -}}
{{- $ns = include "dexaflow.liveTaskNamespace" . -}}
{{- end -}}
{{- default .Release.Namespace $ns -}}
{{- end -}}

{{/*
The task namespace the release's live control plane was given, or "" when there
is no live Deployment of this release (fresh install, `helm template`, GitOps).
Only Deployments labeled with this release's instance are read, so another
release in the same namespace is never consulted.
*/}}
{{- define "dexaflow.liveTaskNamespace" -}}
{{- $found := "" -}}
{{- $list := lookup "apps/v1" "Deployment" .Release.Namespace "" | default dict -}}
{{- range $d := ($list.items | default list) -}}
{{- $labels := $d.metadata.labels | default dict -}}
{{- if and (not $found) (eq (get $labels "app.kubernetes.io/instance") $.Release.Name) -}}
{{- range $c := ($d.spec.template.spec.containers | default list) -}}
{{- range $e := ($c.env | default list) -}}
{{- if and (not $found) (has $e.name (list "DEXAFLOW_EXECUTOR_TASK_NAMESPACE" "LEOFLOW_EXECUTOR_TASK_NAMESPACE")) $e.value -}}
{{- $found = $e.value -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $found -}}
{{- end -}}

{{/*
Labels of the optional maintenance page (#1998). Its own application name, so
no control-plane Service or PodDisruptionBudget selects its pods.
*/}}
{{- define "dexaflow.maintenanceSelectorLabels" -}}
app.kubernetes.io/name: {{ include "dexaflow.suffixRole" (dict "base" (include "dexaflow.name" .) "role" "maintenance") }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: maintenance
{{- end -}}

{{- define "dexaflow.maintenanceLabels" -}}
helm.sh/chart: {{ include "dexaflow.chart" . }}
{{ include "dexaflow.maintenanceSelectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
Install profile (#2323). "cluster" turns on the defaults the scheduler design
assumes (ADR 0031): buffered dispatch, raised Kubernetes client limits with a
separate maintenance client, GOMEMLIMIT, and the live log tail published on
demand (#2356). "legacy" keeps the defaults of the
charts before it. Resolution order:

  1. profile, when set.
  2. On `helm upgrade`, the profile the release's live Deployment carries in
     its dexaflow.dexadata.ai/profile annotation; a live Deployment without
     one was installed before profiles and is "legacy", and so is an upgrade
     that finds no live Deployment. So an existing release keeps its
     effective values.
  3. "cluster": a fresh install, and `helm template` (GitOps renderers), which
     report an install. A GitOps release installed before profiles sets
     profile: legacy to keep its values (see the upgrade guide).

A value the profile governs is null in values.yaml; any value set, 0 or false
included, wins over the profile.
*/}}
{{- define "dexaflow.profile" -}}
{{- $p := .Values.profile | default "" | toString | trim -}}
{{- if and $p (not (has $p (list "cluster" "legacy"))) -}}
{{- fail (printf "profile must be cluster, legacy or empty (got %q)" $p) -}}
{{- end -}}
{{- if not $p -}}
{{- if .Release.IsUpgrade -}}
{{- $p = include "dexaflow.liveProfile" . | default "legacy" -}}
{{- else -}}
{{- $p = "cluster" -}}
{{- end -}}
{{- end -}}
{{- $p -}}
{{- end -}}

{{/*
The profile annotation of this release's live control-plane Deployment, or ""
when there is none or it predates profiles.
*/}}
{{- define "dexaflow.liveProfile" -}}
{{- $found := "" -}}
{{- $list := lookup "apps/v1" "Deployment" .Release.Namespace "" | default dict -}}
{{- range $d := ($list.items | default list) -}}
{{- $labels := $d.metadata.labels | default dict -}}
{{- if and (not $found) (eq (get $labels "app.kubernetes.io/instance") $.Release.Name) -}}
{{- $found = get ($d.metadata.annotations | default dict) "dexaflow.dexadata.ai/profile" -}}
{{- end -}}
{{- end -}}
{{- $found -}}
{{- end -}}

{{/*
A value the profile governs: the value when set (0 and false included), else
the cluster default under the cluster profile, else "" (render nothing).
Usage: include "dexaflow.profiled" (dict "ctx" $ "value" .Values.x "cluster" 512)
*/}}
{{- define "dexaflow.profiled" -}}
{{- if not (kindIs "invalid" .value) -}}
{{- .value -}}
{{- else if eq (include "dexaflow.profile" .ctx) "cluster" -}}
{{- .cluster -}}
{{- end -}}
{{- end -}}

{{- /*
dexaflow.datastore is where XCom, the live tail and the sign-in counters live
(ADR 0117): the `datastore` value when set, else `redis` when any `redis.*`
is set, so an install that already runs on Redis keeps it across upgrades,
else `postgres`, the default of a new install since 0.6.3 (#2736).
*/}}
{{- define "dexaflow.datastore" -}}
{{- $set := .Values.datastore | default "" | toString -}}
{{- if $set -}}
{{- $set -}}
{{- else if or .Values.redis.existingSecret .Values.redis.url .Values.redis.sentinel.master .Values.redis.cluster.addrs -}}
redis
{{- else -}}
postgres
{{- end -}}
{{- end -}}
