{{/*
Control-plane Deployment (ADR 0049), parameterized by role so one template
renders the monolith ("all") and the split api/scheduler Deployments. Takes a
dict {ctx, role, replicas}. The "all" role reproduces the pre-split Deployment
byte-for-byte (same name, selector, env, ports, probes); api/scheduler differ
only where the role demands (name suffix, component selector label, role env,
served ports, and the scheduler's health probes on the metrics port since it
serves no HTTP API).
*/}}
{{- define "dexaflow.controlPlaneDeployment" -}}
{{- /* One definition of where the OIDC config file lands, because three places
     have to agree on it: the volumeMount, the volume, and the DEXAFLOW_CONFIG
     env var the server resolves. A disagreement between them is not a render
     error: it is a boot that reads no file and then fails closed on a tenant
     pin the operator can see configured in the ConfigMap right next to it. */ -}}
{{- $oidcMountPath := "/etc/dexaflow/oidc" -}}
{{- /* HTTPS on the API listener (#638): only the roles that serve the API get
     the key, the env and the HTTPS probe scheme. The scheduler role probes the
     plain metrics port. */ -}}
{{- $httpTLSValues := .ctx.Values.httpTLS | default dict -}}
{{- $httpTLS := and $httpTLSValues.enabled (ne .role "scheduler") -}}
{{- if and $httpTLSValues.enabled (not $httpTLSValues.secretName) -}}
{{- fail "httpTLS.enabled=true needs httpTLS.secretName: the name of a kubernetes.io/tls Secret (tls.crt, tls.key) for the API listener, typically a cert-manager Certificate." -}}
{{- end -}}
{{- /* Tracing on without a collector fails here rather than at boot (#3052). */ -}}
{{- if and .ctx.Values.observability.otel.enabled (not .ctx.Values.observability.otel.endpoint) -}}
{{- fail "observability.otel.enabled=true needs observability.otel.endpoint: the OTLP/gRPC address of a collector, e.g. otel-collector.monitoring:4317, or localhost:4317 for one in the same pod." -}}
{{- end -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "dexaflow.roleName" (dict "ctx" .ctx "role" .role) }}
  namespace: {{ .ctx.Release.Namespace }}
  labels:
    {{- include "dexaflow.labels" .ctx | nindent 4 }}
  annotations:
    # The install profile this release runs (#2323); a later upgrade keeps it.
    dexaflow.dexadata.ai/profile: {{ include "dexaflow.profile" .ctx }}
spec:
  replicas: {{ .replicas }}
  {{- /* Update strategy (#868): an explicit value wins; otherwise default to
       Recreate when the logs PVC is ReadWriteOnce, because a RollingUpdate surges
       a second pod that Multi-Attach-deadlocks on the RWO volume (the rollout
       never converges). RWX or an ephemeral emptyDir tolerate RollingUpdate.
       dexaflow.deploymentStrategy is the explicit half: validated and TRIMMED, so
       what renders here is what deployment.yaml's refusal judged. Rendering the
       raw value let `RollingUpdate ` past the refusal and into a spec the
       apiserver accepts once YAML drops the space (#905). */ -}}
  {{- $strategy := include "dexaflow.deploymentStrategy" .ctx }}
  {{- if not $strategy }}
    {{- $am := .ctx.Values.logs.persistence.accessMode }}
    {{- if and .ctx.Values.logs.persistence.enabled (or (eq $am "ReadWriteOnce") (eq $am "ReadWriteOncePod")) }}
      {{- $strategy = "Recreate" }}
    {{- else }}
      {{- $strategy = "RollingUpdate" }}
    {{- end }}
  {{- end }}
  strategy:
    type: {{ $strategy }}
  selector:
    matchLabels:
      {{- include "dexaflow.roleSelectorLabels" (dict "ctx" .ctx "role" .role) | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "dexaflow.roleSelectorLabels" (dict "ctx" .ctx "role" .role) | nindent 8 }}
      annotations:
        # #316: tie the podTemplate hash to the rendered Secret so `helm
        # upgrade` rolls the pod whenever a Secret-backed value
        # (database.url, redis.url, auth.jwtSecret, secretKey,
        # bootstrap.password) changes. Without this annotation the Secret
        # is updated but K8s leaves the running pod on the OLD values
        # until a manual `kubectl rollout restart`. Note: this only covers
        # the chart-managed Secret; credentials wired via
        # `*.existingSecret` are outside the chart's visibility and still
        # require a manual restart on rotation (callout in chart README).
        checksum/secret: {{ include (print .ctx.Template.BasePath "/secret.yaml") .ctx | sha256sum }}
        {{- if include "dexaflow.ssoConfigFile" .ctx }}
        # Same reason, for the other rendered object a pod's config depends on.
        # The OIDC tenant pin and role mappings live in a mounted ConfigMap (env
        # vars cannot carry a map), and a ConfigMap volume's projection is NOT
        # what the server re-reads: LoadServer parses the file once at boot, so
        # an edited map would sit on disk unread until something restarted the
        # pod. Tying the podTemplate hash to it makes `helm upgrade` do that.
        # Gated on `enabled` so an install without SSO keeps the annotation set
        # it has today rather than gaining a constant-valued one.
        checksum/oidc-config: {{ include (print .ctx.Template.BasePath "/oidc-config.yaml") .ctx | sha256sum }}
        {{- end }}
        {{- with include "dexaflow.installationID" .ctx }}
        # A changed installation.id accepts a replaced database (ADR 0090
        # decision 3). The migration Job writes it into the ConfigMap the
        # pods read at start, and this rolls them so they do; a pod still
        # waiting on the old id would otherwise wait for good. Rendered only
        # when set, so an install that never pins one keeps its annotations.
        dexaflow.dexadata.ai/installation-id: {{ . | quote }}
        {{- end }}
        {{- with .ctx.Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      serviceAccountName: {{ include "dexaflow.roleServiceAccountName" (dict "ctx" .ctx "role" .role) }}
      {{- if eq .role "api" }}
      # #537: the api role builds no Kubernetes client (no executor, no pod
      # informer, no token exchange) and its ServiceAccount is bound to no Role,
      # so the token would only be something to steal. The "all" and scheduler
      # roles create task pods and keep it. Cloud identity (IRSA, EKS Pod
      # Identity, GKE Workload Identity) uses its own projected token or the
      # metadata server, not this mount.
      automountServiceAccountToken: {{ .ctx.Values.split.api.automountServiceAccountToken }}
      {{- end }}
      {{- with .ctx.Values.terminationGracePeriodSeconds }}
      # A voluntary eviction (drain, consolidation, upgrade) sends SIGTERM and
      # waits this long before SIGKILL. What the grace buys is headroom for the
      # HTTP shutdown (in-flight requests get up to 10s to finish) and the
      # dispatch-pool drain (in-flight dispatches settle instead of leaving task
      # instances stuck queued). It does NOT decide leadership handoff: the
      # scheduler lease is released within a tick of SIGTERM and frees anyway
      # when the connection drops. With tasks running, open agent log streams
      # are closed and flushed at SIGTERM and the gRPC stop is bounded (5s
      # graceful, then up to 5s for handlers after the forced stop), so a normal
      # shutdown completes in well under a second. A shutdown that hits every
      # bound (HTTP 10s + drain 15s + gRPC up to 10s) is ~35s and exceeds the
      # default 30s. deployment.preStopSleepSeconds runs inside this same grace
      # but BEFORE SIGTERM, so the grace has to hold both: size it as that sleep
      # plus ~35s, with headroom, when running the object log sink at scale (the
      # HA profile ships 60 alongside a 5s sleep). `with` omits the field for nil,
      # 0 and "" alike, so a default install's pod spec is unchanged and Kubernetes
      # applies its own 30s. An explicit 0 landing there is deliberate, not a
      # dropped value: a literal 0 in the spec is SIGKILL with nothing drained,
      # HTTP cut mid-request, the dispatch pool never settling, log streams never
      # flushed, and it makes any preStop sleep unsatisfiable. The chart's 0 means
      # "the Kubernetes default applies", and the render guard in deployment.yaml
      # reasons about that same 30 (#905).
      terminationGracePeriodSeconds: {{ . }}
      {{- end }}
      {{- with .ctx.Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        {{- toYaml .ctx.Values.podSecurityContext | nindent 8 }}
      containers:
        - name: dexaflow-server
          image: {{ include "dexaflow.image" .ctx | quote }}
          imagePullPolicy: {{ .ctx.Values.image.pullPolicy }}
          securityContext:
            {{- toYaml .ctx.Values.securityContext | nindent 12 }}
          ports:
            {{- if or (eq .role "all") (eq .role "api") }}
            - name: http
              containerPort: {{ .ctx.Values.ports.http }}
            {{- end }}
            - name: metrics
              containerPort: {{ .ctx.Values.ports.metrics }}
            {{- if or (eq .role "all") (eq .role "scheduler") }}
            - name: grpc
              containerPort: {{ .ctx.Values.ports.grpc }}
            {{- end }}
          env:
            {{- if ne .role "all" }}
            # ADR 0049: select this process's role. Omitted for the "all"
            # Deployment so its rendered env is identical to the pre-split chart.
            - name: DEXAFLOW_SERVER_ROLE
              value: {{ .role | quote }}
            {{- end }}
            # "pro" is the earlier name of the cluster edition; the server reads
            # both the same (config.IsClusterEdition). The chart keeps "pro"
            # until every supported server accepts "cluster" (#2173).
            # Mark this deployment as the Pro edition. The control plane uses
            # this signal for two things: (a) refuse the
            # DEXAFLOW_AGENT_ALLOW_INSECURE_SECRETS=true dev escape hatch at boot
            # (#58 / ADR 0014) so a Pro install cannot accidentally ship secrets
            # over a plaintext gRPC channel; (b) inject the gold PRO badge into
            # the served SPA shell, mirroring Dexaflow Local's silver LOCAL pill.
            - name: DEXAFLOW_UI_EDITION
              value: "pro"
            # /readyz bounds its dependency checks at one second under the
            # kubelet's readiness timeout, so raising that timeout for a slow
            # database gives the server the same room (#1050).
            - name: DEXAFLOW_SERVER_PROBE_BUDGET
              value: {{ include "dexaflow.readinessProbeBudget" .ctx | quote }}
            {{- $gml := (.ctx.Values.goMemLimit | default dict).enabled }}
            {{- $gmlOn := eq (include "dexaflow.profiled" (dict "ctx" .ctx "value" $gml "cluster" true)) "true" }}
            {{- /* The cluster profile only turns it on where a memory limit exists; an explicit true without one fails in dexaflow.goMemLimit. */}}
            {{- if and $gmlOn (or (not (kindIs "invalid" $gml)) (dig "limits" "memory" "" (.ctx.Values.resources | default dict))) }}
            # Soft memory limit for the Go GC, a fraction of the container's
            # hard limit (dexaflow.goMemLimit). Omitted when off.
            - name: GOMEMLIMIT
              value: {{ include "dexaflow.goMemLimit" .ctx | quote }}
            {{- end }}
            {{- with .ctx.Values.ui.autoRefreshIntervalSeconds }}
            # Omitted entirely when unset, so the server's own default decides.
            # Rendering an empty string here would bind the variable to "" and
            # send the operator looking at the chart for a value the chart did
            # not actually choose.
            - name: DEXAFLOW_UI_AUTO_REFRESH_INTERVAL_SECONDS
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.ui.theme }}
            # The UI's Chakra theme (#1289), as the compact JSON the server
            # validates at boot. Omitted when unset: the stock look.
            - name: DEXAFLOW_UI_THEME
              value: {{ toJson . | quote }}
            {{- end }}
            {{- with .ctx.Values.ui.faviconUrl }}
            - name: DEXAFLOW_UI_FAVICON_URL
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.ui.stylesheetUrls }}
            # Comma-joined; the server splits it back into a list.
            - name: DEXAFLOW_UI_STYLESHEET_URLS
              value: {{ join "," . | quote }}
            {{- end }}
            {{- with .ctx.Values.ui.homeLink }}
            {{- if .url }}
            # The operator's link back to their platform (#1290). Omitted when
            # unset, like the interval above; the server validates both values
            # at boot.
            - name: DEXAFLOW_UI_HOME_LINK_LABEL
              value: {{ .label | quote }}
            - name: DEXAFLOW_UI_HOME_LINK_URL
              value: {{ .url | quote }}
            {{- end }}
            {{- end }}
            {{- with .ctx.Values.ui }}
            # The /ui/config switches (#1930). Each is rendered only when set,
            # so the server's defaults decide otherwise.
            {{- if eq (toString .hidePausedDagsByDefault) "true" }}
            - name: DEXAFLOW_UI_HIDE_PAUSED_DAGS_BY_DEFAULT
              value: "true"
            {{- end }}
            {{- if eq (toString .requireConfirmationDagChange) "true" }}
            - name: DEXAFLOW_UI_REQUIRE_CONFIRMATION_DAG_CHANGE
              value: "true"
            {{- end }}
            {{- if eq (toString .defaultWrap) "true" }}
            - name: DEXAFLOW_UI_DEFAULT_WRAP
              value: "true"
            {{- end }}
            {{- with .dashboardAlerts }}
            - name: DEXAFLOW_UI_DASHBOARD_ALERT
              value: {{ toJson . | quote }}
            {{- end }}
            {{- if not (kindIs "invalid" .rerunWithLatestVersion) }}
            {{- /* A string is passed on too, so boot refuses anything but true or false. */}}
            - name: DEXAFLOW_UI_RERUN_WITH_LATEST_VERSION
              value: {{ toString .rerunWithLatestVersion | quote }}
            {{- end }}
            {{- with .externalLog }}
            {{- if .url }}
            - name: DEXAFLOW_UI_EXTERNAL_LOG_URL
              value: {{ .url | quote }}
            - name: DEXAFLOW_UI_EXTERNAL_LOG_NAME
              value: {{ .name | quote }}
            {{- end }}
            {{- end }}
            {{- end }}
            {{- if and ((.ctx.Values.ui.plugins | default dict).volume) (ne .role "scheduler") }}
            # UI plugins (#1456), mounted below; only the pods that serve the
            # API list and serve them.
            - name: DEXAFLOW_UI_PLUGINS_DIR
              value: /etc/dexaflow/ui-plugins
            {{- end }}
            - name: DEXAFLOW_SERVER_HTTP_ADDR
              value: ":{{ .ctx.Values.ports.http }}"
            - name: DEXAFLOW_SERVER_METRICS_ADDR
              value: ":{{ .ctx.Values.ports.metrics }}"
            - name: DEXAFLOW_SERVER_GRPC_ADDR
              value: ":{{ .ctx.Values.ports.grpc }}"
            - name: DEXAFLOW_EXECUTOR_AGENT_CONTROL_PLANE_ADDR
              value: {{ include "dexaflow.agentControlPlaneAddr" .ctx | quote }}
            # The namespace the control plane creates task pods + staging PVCs in.
            # MUST equal the namespace the executor Role/RoleBinding are granted in
            # (rbac.yaml, also dexaflow.taskNamespace) or every dispatch 403s (#480).
            - name: DEXAFLOW_EXECUTOR_TASK_NAMESPACE
              value: {{ include "dexaflow.taskNamespace" .ctx | quote }}
            {{- if .ctx.Values.config.cors.allowedOrigins }}
            # CORS origins the API accepts (server.cors.allowed_origins, #1144).
            # Comma-joined for the same reason as trusted_proxies below: the chart
            # ships no server config file, and viper's decode hook splits the single
            # env var back into a list. Omitted when empty, which leaves the server
            # default in place. This key existed in values.yaml with no consumer at
            # all until #1144, so anything set here before that was silently ignored.
            - name: DEXAFLOW_SERVER_CORS_ALLOWED_ORIGINS
              value: {{ join "," .ctx.Values.config.cors.allowedOrigins | quote }}
            {{- end }}
            {{- if .ctx.Values.config.trustedProxies }}
            # Proxy IPs/CIDRs whose X-Forwarded-For the server honors (#725).
            # Rendered comma-joined because the chart ships no server config file
            # and env is the only override path; viper's decode hook splits the
            # single env var back into server.trusted_proxies ([]string). Without
            # it the per-IP login limiter keys on the ingress IP and one client's
            # bad logins lock out every user. Omitted when empty (trust none).
            - name: DEXAFLOW_SERVER_TRUSTED_PROXIES
              value: {{ join "," .ctx.Values.config.trustedProxies | quote }}
            {{- end }}
            {{- with .ctx.Values.config.basePath }}
            {{- $public := $.ctx.Values.config.publicUrl }}
            {{- if and $public (ne (trimSuffix "/" (urlParse $public).path) .) }}
            {{- fail (printf "config.publicUrl %q must end in config.basePath %q: task log links start with it" $public .) }}
            {{- end }}
            # Path prefix the UI and the API are served under (#1145).
            - name: DEXAFLOW_SERVER_BASE_PATH
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.config.publicUrl }}
            # The UI's public address, which task log links start with (#2565).
            - name: DEXAFLOW_SERVER_PUBLIC_URL
              value: {{ . | quote }}
            {{- end }}
            {{- $blockPrivate := include "dexaflow.profiled" (dict "ctx" .ctx "value" (.ctx.Values.config.alerts).blockPrivateDestinations "cluster" true) }}
            {{- if and $blockPrivate (not (has (toString $blockPrivate) (list "true" "false"))) }}
            {{- fail (printf "config.alerts.blockPrivateDestinations must be true or false (got %q)" (toString $blockPrivate)) }}
            {{- end }}
            {{- if $blockPrivate }}
            # Refuse on-failure alert requests to loopback, private, link-local and
            # metadata addresses (scheduler.alerts.block_private_destinations). An
            # alert URL is a tenant's connection, so on a shared engine it is
            # untrusted. On under the cluster profile; omitted under legacy unless
            # set, which leaves the server default (off).
            - name: DEXAFLOW_SCHEDULER_ALERTS_BLOCK_PRIVATE_DESTINATIONS
              value: {{ $blockPrivate | quote }}
            {{- end }}
            {{- with .ctx.Values.config.alerts }}
            {{- if .allowedCIDRs }}
            # Ranges exempted from that block, comma-joined like trustedProxies;
            # viper splits the env var back into scheduler.alerts.allowed_cidrs.
            - name: DEXAFLOW_SCHEDULER_ALERTS_ALLOWED_CIDRS
              value: {{ join "," .allowedCIDRs | quote }}
            {{- end }}
            {{- end }}
            {{- if eq (toString (dig "apiTokens" "disabled" false .ctx.Values.auth)) "true" }}
            # No API tokens (auth.api_tokens.disabled): their routes and screen
            # are not served and every dxf_ bearer is refused. Omitted when
            # false, which keeps the server default (served).
            - name: DEXAFLOW_AUTH_API_TOKENS_DISABLED
              value: "true"
            {{- end }}
            {{- with (dig "apiTokens" "maxTtl" "" .ctx.Values.auth) }}
            # Longest lifetime a new API token may ask for
            # (auth.api_tokens.max_ttl). Omitted when empty, which keeps the
            # server default (90 days).
            - name: DEXAFLOW_AUTH_API_TOKENS_MAX_TTL
              value: {{ . | quote }}
            {{- end }}
            {{- /* List page and request body caps (server.max_page_limit,
                 server.max_request_body_bytes): on under the cluster profile,
                 nothing rendered under legacy unless set. 0 renders nothing. */}}
            {{- $pageCap := include "dexaflow.profiled" (dict "ctx" .ctx "value" .ctx.Values.config.maxPageLimit "cluster" 1000) }}
            {{- if and $pageCap (ne $pageCap "0") }}
            - name: DEXAFLOW_SERVER_MAX_PAGE_LIMIT
              value: {{ $pageCap | quote }}
            {{- end }}
            {{- $bodyCap := include "dexaflow.profiled" (dict "ctx" .ctx "value" .ctx.Values.config.maxRequestBodyBytes "cluster" 33554432) }}
            {{- if and $bodyCap (ne $bodyCap "0") }}
            - name: DEXAFLOW_SERVER_MAX_REQUEST_BODY_BYTES
              value: {{ $bodyCap | quote }}
            {{- end }}
            {{- if .ctx.Values.config.poolsReadOnly }}
            # Tenant-facing pool API serves reads only (server.pools_read_only):
            # no tenant role, admin included, can create, resize or delete a pool.
            # Omitted when false, which keeps the server default (writable).
            - name: DEXAFLOW_SERVER_POOLS_READ_ONLY
              value: "true"
            {{- end }}
            {{- if eq ((.ctx.Values.tenancy | default dict).mode | toString) "multi" }}
            # Lets the service API create tenants besides "default"
            # (tenancy.mode, #2762). Omitted under single, the server default.
            - name: DEXAFLOW_TENANCY_MODE
              value: multi
            {{- end }}
            # New DAGs start paused unless the DAG says otherwise
            # (dags_are_paused_at_creation, #1705). Rendered either way, so the
            # chart value, not the server build, decides.
            - name: DEXAFLOW_DAGS_ARE_PAUSED_AT_CREATION
              value: {{ .ctx.Values.config.dagsArePausedAtCreation | toString | quote }}
            {{- if .ctx.Values.executor.defaults.resources.cpu }}
            # L0 per-cluster CPU default (ADR 0023). The server applies it as both
            # request and limit (#725). Guaranteed QoS needs the MEMORY default set
            # too: cpu alone is Burstable, and the server WARNs at boot (#802).
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_RESOURCES_CPU
              value: {{ .ctx.Values.executor.defaults.resources.cpu | quote }}
            {{- end }}
            {{- if .ctx.Values.executor.defaults.resources.memory }}
            # L0 per-cluster memory default (ADR 0023), request == limit (#725).
            # Pairs with the cpu default above; either one alone is Burstable.
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_RESOURCES_MEMORY
              value: {{ .ctx.Values.executor.defaults.resources.memory | quote }}
            {{- end }}
            {{- with .ctx.Values.executor.defaults.limits }}
            {{- if .cpu }}
            # Default task CPU limit (#537), filled where a task's resources set
            # none. Omitted when empty, which keeps the server default (no limit).
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_LIMITS_CPU
              value: {{ .cpu | quote }}
            {{- end }}
            {{- if .memory }}
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_LIMITS_MEMORY
              value: {{ .memory | quote }}
            {{- end }}
            {{- end }}
            {{- $defaultLimits := .ctx.Values.executor.defaults.limits | default dict }}
            {{- with .ctx.Values.executor.defaults.requests }}
            {{- /* A default request renders only beside the default limit of its
                   dimension: the server refuses a request without one (#3121),
                   so setting the limit to "" drops the request with it. */}}
            {{- if and .cpu $defaultLimits.cpu }}
            # Default task CPU request below the default limit (#3121).
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_REQUESTS_CPU
              value: {{ .cpu | quote }}
            {{- end }}
            {{- if and .memory $defaultLimits.memory }}
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_REQUESTS_MEMORY
              value: {{ .memory | quote }}
            {{- end }}
            {{- end }}
            {{- with .ctx.Values.executor.unit }}
            {{- if or .cpu .memory }}
            # Resource unit of one pool slot (ADR 0066): tasks are sized
            # pool_slots x unit. The server refuses to boot with only one of the
            # two set.
            - name: DEXAFLOW_EXECUTOR_UNIT_CPU
              value: {{ .cpu | quote }}
            - name: DEXAFLOW_EXECUTOR_UNIT_MEMORY
              value: {{ .memory | quote }}
            - name: DEXAFLOW_EXECUTOR_UNIT_ENFORCE
              value: {{ .enforce | default "refuse" | quote }}
            - name: DEXAFLOW_EXECUTOR_UNIT_MAX_SIZE
              value: {{ .maxSize | default 64 | quote }}
            {{- end }}
            {{- end }}
            {{- if .ctx.Values.executor.defaults.staging.size }}
            # L0 per-cluster staging-volume size default (ADR 0023). Env is the only
            # override path since the chart ships no server config file (#743).
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_STAGING_SIZE
              value: {{ .ctx.Values.executor.defaults.staging.size | quote }}
            {{- end }}
            {{- if .ctx.Values.executor.defaults.staging.storageClass }}
            # L0 per-cluster staging-volume StorageClass default (ADR 0023, #743).
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_STAGING_STORAGE_CLASS
              value: {{ .ctx.Values.executor.defaults.staging.storageClass | quote }}
            {{- end }}
            {{- /* Kubernetes client rate limits (executor.kube_client). Unset under
                 the legacy profile keeps the server defaults: client-go's QPS 5 /
                 burst 10 for dispatch and a separate maintenance client of 100 /
                 200 (ADR 0115); the cluster profile (#2323) raises the dispatch
                 limits. 0 renders nothing, except maintenanceQps, where 0 is how
                 maintenance shares the dispatch client. */}}
            {{- $kc := .ctx.Values.executor.kubeClient | default dict }}
            {{- range $k := list (list "DEXAFLOW_EXECUTOR_KUBE_CLIENT_QPS" "qps" 50) (list "DEXAFLOW_EXECUTOR_KUBE_CLIENT_BURST" "burst" 100) (list "DEXAFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_QPS" "maintenanceQps" 100) (list "DEXAFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_BURST" "maintenanceBurst" 200) (list "DEXAFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_QPS" "exchangeQps" 0) (list "DEXAFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_BURST" "exchangeBurst" 0) }}
            {{- $v := include "dexaflow.profiled" (dict "ctx" $.ctx "value" (index $kc (index $k 1)) "cluster" (index $k 2)) }}
            {{- if and $v (or (ne $v "0") (eq (index $k 1) "maintenanceQps")) }}
            - name: {{ index $k 0 }}
              value: {{ $v | quote }}
            {{- end }}
            {{- end }}
            {{- $pto := include "dexaflow.profiled" (dict "ctx" .ctx "value" .ctx.Values.executor.pendingTimeoutSeconds "cluster" 900) }}
            {{- if and $pto (ne $pto "0") }}
            # Fail a task whose pod no node can take after this long (#1609).
            - name: DEXAFLOW_EXECUTOR_PENDING_TIMEOUT_SECONDS
              value: {{ $pto | quote }}
            {{- end }}
            # Collect a settled run's finished task pods in one DeleteCollection
            # instead of one delete per pod after the grace period (ADR 0115).
            # Always rendered, so the Role's verbs and the server agree.
            - name: DEXAFLOW_EXECUTOR_COLLECT_SETTLED_RUN_PODS
              value: {{ ne (toString .ctx.Values.executor.collectSettledRunPods) "false" | quote }}
            - name: DEXAFLOW_LOGS_DIR
              value: {{ .ctx.Values.config.logsDir | quote }}
            {{- /* Live-tail publish mode (#2356): the cluster profile publishes only
                 while someone follows the attempt; legacy keeps always. The
                 Postgres datastore (ADR 0117) refuses always, since each NOTIFY
                 takes the commit lock, so it gets on_demand whatever the profile. */}}
            {{- $publish := include "dexaflow.profiled" (dict "ctx" .ctx "value" (.ctx.Values.logs.tail).publish "cluster" "on_demand") | default "always" }}
            {{- if eq (include "dexaflow.datastore" .ctx) "postgres" }}
            {{- if eq ((.ctx.Values.logs.tail).publish | default "" | toString) "always" }}
            {{- fail "logs.tail.publish: always is refused on the Postgres datastore (every NOTIFY takes the database commit lock); leave it unset or set on_demand, or set redis.* (ADR 0117)." }}
            {{- end }}
            {{- $publish = "on_demand" }}
            {{- end }}
            - name: DEXAFLOW_LOGS_TAIL_PUBLISH
              value: {{ $publish | quote }}
            {{- if and (not .ctx.Values.logs.persistence.enabled) (eq .ctx.Values.logs.sink.provider "disk") }}
            - name: DEXAFLOW_LOGS_PERSISTENCE_ENABLED
              value: "false"
            {{- end }}
            {{- if ne .ctx.Values.logs.sink.provider "disk" }}
            # Object-store log backend (opt-in, ADR 0035/0056 keyless-first). With
            # provider s3 or gcs, task logs ship to a bucket instead of the PVC; set
            # logs.persistence.enabled=false to drop the (RWX) log PVC entirely.
            # Keyless: bind this control-plane ServiceAccount to a cloud identity
            # (IRSA for s3, Workload Identity for gcs) via serviceAccount.annotations
            # and leave the credential fields empty.
            - name: DEXAFLOW_LOGS_BACKEND
              value: {{ .ctx.Values.logs.sink.provider | quote }}
            - name: DEXAFLOW_LOGS_SINK_BUCKET
              value: {{ .ctx.Values.logs.sink.bucket | quote }}
            - name: DEXAFLOW_LOGS_SINK_PREFIX
              value: {{ .ctx.Values.logs.sink.prefix | quote }}
            - name: DEXAFLOW_LOGS_SINK_LAYOUT
              value: {{ .ctx.Values.logs.sink.layout | default "single" | quote }}
            {{- if eq .ctx.Values.logs.sink.provider "s3" }}
            - name: DEXAFLOW_LOGS_SINK_REGION
              value: {{ .ctx.Values.logs.sink.region | quote }}
            - name: DEXAFLOW_LOGS_SINK_ENDPOINT
              value: {{ .ctx.Values.logs.sink.endpoint | quote }}
            - name: DEXAFLOW_LOGS_SINK_FORCE_PATH_STYLE
              value: {{ .ctx.Values.logs.sink.forcePathStyle | quote }}
            {{- if .ctx.Values.logs.sink.existingSecret }}
            - name: DEXAFLOW_LOGS_SINK_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.logs.sink.existingSecret }}
                  key: accessKeyId
            - name: DEXAFLOW_LOGS_SINK_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.logs.sink.existingSecret }}
                  key: secretAccessKey
            {{- end }}
            {{- end }}
            {{- end }}
            - name: DEXAFLOW_SCHEDULER_ENABLED
              value: {{ .ctx.Values.config.scheduler.enabled | quote }}
            - name: DEXAFLOW_SCHEDULER_LOOP_INTERVAL_MS
              value: {{ .ctx.Values.config.scheduler.loopIntervalMs | quote }}
            {{- with .ctx.Values.config.scheduler.poolStarvationThreshold }}
            # Pool reservation for a starved large task (ADR 0066).
            - name: DEXAFLOW_SCHEDULER_POOL_STARVATION_THRESHOLD
              value: {{ . | quote }}
            {{- end }}
            {{- /* Leader write fencing by lease term (ADR 0106, #2329): on under the
                 cluster profile, nothing rendered under legacy unless set. */}}
            {{- $fence := include "dexaflow.profiled" (dict "ctx" .ctx "value" .ctx.Values.config.scheduler.leaseFencing "cluster" true) }}
            {{- if $fence }}
            - name: DEXAFLOW_SCHEDULER_LEASE_FENCING
              value: {{ $fence | quote }}
            {{- end }}
            {{- /* Incremental tick (ADR 0115): on under the cluster profile, which
                 also fences, unless lease fencing was turned off; a set value wins.
                 Any mode but off without fencing is refused, as the server would. */}}
            {{- $incSet := .ctx.Values.config.scheduler.incrementalTick }}
            {{- $inc := include "dexaflow.profiled" (dict "ctx" .ctx "value" $incSet "cluster" "on") }}
            {{- /* YAML reads a bare off or on as a boolean. */}}
            {{- $inc = get (dict "false" "off" "true" "on") $inc | default $inc }}
            {{- if and $inc (not (has $inc (list "off" "shadow" "on"))) }}
            {{- fail (printf "config.scheduler.incrementalTick must be off, shadow or on (got %q)" $inc) }}
            {{- end }}
            {{- if and $inc (ne $inc "off") (ne $fence "true") }}
            {{- if kindIs "invalid" $incSet }}
            {{- $inc = "" }}
            {{- else }}
            {{- fail (printf "config.scheduler.incrementalTick=%q requires config.scheduler.leaseFencing (ADR 0115): only a leader whose writes are fenced may plan from its kept view" $inc) }}
            {{- end }}
            {{- end }}
            {{- if $inc }}
            - name: DEXAFLOW_SCHEDULER_INCREMENTAL_TICK
              value: {{ $inc | quote }}
            {{- end }}
            {{- /* Buffered dispatch (ADR 0031, #127): the tick enqueues, workers create
                 the pods. Unset under the legacy profile keeps the server default,
                 synchronous dispatch; the cluster profile (#2323) buffers 512 with
                 16 workers. 0 renders nothing. */}}
            {{- $disp := .ctx.Values.config.scheduler.dispatch | default dict }}
            {{- range $k := list (list "DEXAFLOW_SCHEDULER_DISPATCH_BUFFER_SIZE" "bufferSize" 512) (list "DEXAFLOW_SCHEDULER_DISPATCH_WORKERS" "workers" 16) }}
            {{- $v := include "dexaflow.profiled" (dict "ctx" $.ctx "value" (index $disp (index $k 1)) "cluster" (index $k 2)) }}
            {{- if and $v (ne $v "0") }}
            - name: {{ index $k 0 }}
              value: {{ $v | quote }}
            {{- end }}
            {{- end }}
            - name: DEXAFLOW_DATABASE_MAX_OPEN_CONNS
              value: {{ .ctx.Values.database.maxOpenConns | quote }}
            - name: DEXAFLOW_DATABASE_MAX_IDLE_CONNS
              value: {{ .ctx.Values.database.maxIdleConns | quote }}
            {{- /* Pool tuning, each omitted at its default 0 so the pools stay as they were. */}}
            {{- with .ctx.Values.database.schedulerMaxConns }}
            - name: DEXAFLOW_DATABASE_SCHEDULER_MAX_CONNS
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.database.agentMaxConns }}
            - name: DEXAFLOW_DATABASE_AGENT_MAX_CONNS
              value: {{ . | quote }}
            {{- end }}
            {{- with (.ctx.Values.retention).dagRunsDays }}
            - name: DEXAFLOW_RETENTION_DAG_RUNS_DAYS
              value: {{ . | quote }}
            {{- end }}
            {{- with (.ctx.Values.retention).auditLogDays }}
            - name: DEXAFLOW_RETENTION_AUDIT_LOG_DAYS
              value: {{ . | quote }}
            {{- end }}
            {{- if (.ctx.Values.retention).dryRun }}
            - name: DEXAFLOW_RETENTION_DRY_RUN
              value: "true"
            {{- end }}
            {{- /* The main pool's statement timeout (#3045 follow-up): 30 s under the
                 cluster profile, but only where the scheduler has a pool of its
                 own and so never carries it, which lease fencing ($fence, on in
                 the profile) and schedulerMaxConns each open. Nothing under
                 legacy unless set; a set value wins, and 0 renders nothing. */}}
            {{- $stmt := .ctx.Values.database.statementTimeoutMs }}
            {{- if kindIs "invalid" $stmt }}
            {{- if and (eq (include "dexaflow.profile" .ctx) "cluster") (or (eq (toString $fence) "true") (gt (int (.ctx.Values.database.schedulerMaxConns | default 0)) 0)) }}
            {{- $stmt = 30000 }}
            {{- end }}
            {{- end }}
            {{- if and (not (kindIs "invalid" $stmt)) (ne (toString $stmt) "0") }}
            - name: DEXAFLOW_DATABASE_STATEMENT_TIMEOUT_MS
              value: {{ $stmt | quote }}
            {{- end }}
            {{- with .ctx.Values.database.connMaxLifetimeJitterMs }}
            - name: DEXAFLOW_DATABASE_CONN_MAX_LIFETIME_JITTER_MS
              value: {{ . | quote }}
            {{- end }}
            - name: DEXAFLOW_AUTH_JWT_TOKEN_TTL_SECONDS
              value: {{ .ctx.Values.auth.tokenTtlSeconds | quote }}
            # Renewed-session ceiling (#801). Always rendered: 0 is a real value
            # (no ceiling), so it is never dropped the way `with` would drop it.
            - name: DEXAFLOW_AUTH_JWT_MAX_LIFETIME_SECONDS
              value: {{ .ctx.Values.auth.sessionMaxLifetimeSeconds | quote }}
            # The shorter ceiling of a single sign-on session (#2687).
            - name: DEXAFLOW_AUTH_JWT_SSO_MAX_LIFETIME_SECONDS
              value: {{ .ctx.Values.auth.ssoSessionMaxLifetimeSeconds | quote }}
            {{- with .ctx.Values.auth.externalSigninUrl }}
            # The operator's own sign-in and sign-out in place of Dexaflow's
            # pages (#1288). Omitted when unset; validated at boot.
            - name: DEXAFLOW_AUTH_EXTERNAL_SIGNIN_URL
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.externalSignoutUrl }}
            - name: DEXAFLOW_AUTH_EXTERNAL_SIGNOUT_URL
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.sessionCookieName }}
            # Session cookie name (#1405). Omitted when unset, so the server
            # keeps _token; validated at boot.
            - name: DEXAFLOW_AUTH_SESSION_COOKIE_NAME
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.trustedIssuer }}
            {{- if and .deployAudience (not .issuer) }}
            {{- fail "auth.trustedIssuer.deployAudience needs auth.trustedIssuer.issuer" }}
            {{- end }}
            {{- if .issuer }}
            # Trusted-issuer handoff (#1284). Rendered as a block only when an
            # issuer is set; the server validates the whole section at boot.
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_ISSUER
              value: {{ .issuer | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_NAME
              value: {{ .name | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_JWKS_URL
              value: {{ .jwksUrl | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_AUDIENCE
              value: {{ .audience | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_TENANT_CLAIM
              value: {{ .tenantClaim | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_ALLOWED_TENANTS
              value: {{ join "," .allowedTenants | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_MAX_LIFETIME_SECONDS
              value: {{ .maxLifetimeSeconds | quote }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_ALLOWED_ORIGINS
              value: {{ join "," .allowedOrigins | quote }}
            {{- with .bearerAudiences }}
            # Trusted-issuer bearer tokens (#1468), off unless audiences are set.
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_BEARER_AUDIENCES
              value: {{ join "," . | quote }}
            {{- end }}
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_BEARER_MAX_LIFETIME_SECONDS
              value: {{ .bearerMaxLifetimeSeconds | quote }}
            {{- with .hostPattern }}
            # Host binding (#1463), off unless a pattern is set.
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_HOST_PATTERN
              value: {{ . | quote }}
            {{- end }}
            {{- with .deployAudience }}
            # Deploys through the issuer only (#1773), off unless an audience is set.
            - name: DEXAFLOW_AUTH_TRUSTED_ISSUER_DEPLOY_AUDIENCE
              value: {{ . | quote }}
            {{- end }}
            {{- end }}
            {{- end }}
            {{- with .ctx.Values.auth.ciOidc }}
            {{- if .issuers }}
            # CI OIDC issuers (ADR 0092, #1882). Rendered only when an entry is
            # set; the server validates every entry at boot.
            - name: DEXAFLOW_AUTH_CI_OIDC_ISSUERS
              value: {{ toJson .issuers | quote }}
            - name: DEXAFLOW_AUTH_CI_OIDC_SESSION_TTL_SECONDS
              value: {{ .sessionTtlSeconds | quote }}
            {{- end }}
            {{- end }}
            - name: DEXAFLOW_OBSERVABILITY_LOG_FORMAT
              value: {{ .ctx.Values.observability.logFormat | quote }}
            - name: DEXAFLOW_OBSERVABILITY_LOG_LEVEL
              value: {{ .ctx.Values.observability.logLevel | quote }}
            {{- if .ctx.Values.observability.otel.enabled }}
            - name: DEXAFLOW_OBSERVABILITY_OTEL_ENABLED
              value: "true"
            - name: DEXAFLOW_OBSERVABILITY_OTEL_ENDPOINT
              value: {{ .ctx.Values.observability.otel.endpoint | quote }}
            {{- if not (kindIs "invalid" .ctx.Values.observability.otel.sampleRatio) }}
            - name: DEXAFLOW_OBSERVABILITY_OTEL_SAMPLE_RATIO
              value: {{ .ctx.Values.observability.otel.sampleRatio | quote }}
            {{- end }}
            {{- if .ctx.Values.observability.otel.skipProbeSpans }}
            - name: DEXAFLOW_OBSERVABILITY_OTEL_SKIP_PROBE_SPANS
              value: "true"
            {{- end }}
            {{- end }}
            {{- $dropLegacy := (.ctx.Values.metrics).dropLegacyNames }}
            {{- if kindIs "bool" $dropLegacy }}
            - name: DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES
              value: {{ $dropLegacy | quote }}
            {{- end }}
            {{- if .ctx.Values.agentTLS.enabled }}
            # TLS on the agent gRPC channel (issue #58). The server cert is
            # mounted from agentTLS.serverCertSecret; the agent CA is delivered to
            # task pods via agentTLS.caConfigMap (the dispatcher mounts + selects it).
            - name: DEXAFLOW_SERVER_GRPC_TLS_CERT
              value: /etc/dexaflow/grpc-tls/tls.crt
            - name: DEXAFLOW_SERVER_GRPC_TLS_KEY
              value: /etc/dexaflow/grpc-tls/tls.key
            - name: DEXAFLOW_EXECUTOR_AGENT_TLS_CA_CONFIGMAP
              value: {{ include "dexaflow.agentTLS.caConfigMapName" .ctx | quote }}
            {{- end }}
            {{- if $httpTLS }}
            # HTTPS on the API listener (#638), from httpTLS.secretName.
            - name: DEXAFLOW_SERVER_HTTP_TLS_CERT
              value: /etc/dexaflow/http-tls/tls.crt
            - name: DEXAFLOW_SERVER_HTTP_TLS_KEY
              value: /etc/dexaflow/http-tls/tls.key
            {{- end }}
            {{- if .ctx.Values.taskSecret.name }}
            # Mount a Kubernetes Secret read-only into every task pod so a task can
            # read a credential (e.g. a GCP service-account key referenced by a
            # connection's key_path) from the cluster's secret store: Dexaflow
            # never stores the key itself (ADR 0035).
            - name: DEXAFLOW_EXECUTOR_TASK_SECRET_NAME
              value: {{ .ctx.Values.taskSecret.name | quote }}
            - name: DEXAFLOW_EXECUTOR_TASK_SECRET_MOUNT_PATH
              value: {{ .ctx.Values.taskSecret.mountPath | quote }}
            {{- end }}
            {{- if .ctx.Values.taskServiceAccount.create }}
            # Default task pods to the chart-created task ServiceAccount when a DAG
            # does not set execution.service_account, so keyless (IRSA / Workload
            # Identity, ADR 0035/0060) works without every DAG opting in. An explicit
            # per-task execution.service_account still wins.
            - name: DEXAFLOW_EXECUTOR_TASK_SERVICE_ACCOUNT
              value: {{ .ctx.Values.taskServiceAccount.name | quote }}
            {{- end }}
            {{- if .ctx.Values.secrets.backend }}
            # External secrets backend (ADR 0060): a declared Connection/Variable is
            # resolved pod-side from the provider store under the pod's own keyless
            # identity, instead of Dexaflow's vault. Operator-only: delivered to task
            # pods as LEOFLOW_SECRETS_*, which an author's task env can never set.
            - name: DEXAFLOW_SECRETS_BACKEND
              value: {{ .ctx.Values.secrets.backend | quote }}
            - name: DEXAFLOW_SECRETS_BACKEND_KWARGS
              value: {{ .ctx.Values.secrets.backendKwargs | quote }}
            {{- end }}
            # Task-pod hardening. Always stamped, both directions: leaving the
            # secure value implicit would mean a chart upgrade could not turn an
            # opt-out back off without an operator noticing.
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_RUN_TASKS_AS_NON_ROOT
              value: {{ .ctx.Values.taskPodSecurity.runAsNonRoot | quote }}
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_READ_ONLY_TASK_ROOT_FILESYSTEM
              value: {{ .ctx.Values.taskPodSecurity.readOnlyRootFilesystem | quote }}
            {{- with .ctx.Values.executor.defaults.executionAllowlist }}
            # Execution (placement) allowlist (issue #629). Fields is always
            # stamped for the same reason as the hardening above; an empty list
            # renders "none" because an empty env var would fall back to "*".
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_FIELDS
              value: {{ if .fields }}{{ join "," .fields | quote }}{{ else }}"none"{{ end }}
            {{- if .priorityClasses }}
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_PRIORITY_CLASSES
              value: {{ join "," .priorityClasses | quote }}
            {{- end }}
            {{- if .serviceAccounts }}
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_SERVICE_ACCOUNTS
              value: {{ join "," .serviceAccounts | quote }}
            {{- end }}
            {{- if .images }}
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_IMAGES
              value: {{ join "," .images | quote }}
            {{- end }}
            {{- end }}
            {{- with include "dexaflow.deniedTaskServiceAccounts" .ctx }}
            # The control plane's own ServiceAccounts, which no DAG may run a
            # task as while tasks share the release namespace (their cloud
            # identity would follow the task).
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_DENIED_SERVICE_ACCOUNTS
              value: {{ . | quote }}
            {{- end }}
            {{- with include "dexaflow.deniedTaskLabels" .ctx }}
            # The control plane's selector label, which no DAG may give a task
            # pod while tasks share the release namespace.
            - name: DEXAFLOW_EXECUTOR_DEFAULTS_EXECUTION_ALLOWLIST_DENIED_LABELS
              value: {{ . | quote }}
            {{- end }}
            # Agent-credential posture (ADR 0055) and warm worker pools (ADR 0058).
            # These three are always stamped, at their defaults too, for the same
            # reason as the task-pod hardening above: they are the security
            # coupling ADR 0058 D2 rests on, so leaving a default implicit would
            # let a hand-applied `kubectl set env` survive a `helm upgrade`
            # unnoticed. Stamping them makes the chart the single source of truth
            # and lets an upgrade reassert the safe value.
            - name: DEXAFLOW_AUTH_AGENT_TOKEN_TRANSPORT
              value: {{ .ctx.Values.auth.agentTokenTransport | quote }}
            - name: DEXAFLOW_AUTH_SECRET_LIVENESS_MODE
              value: {{ .ctx.Values.auth.secretLivenessMode | quote }}
            # The scope-by-declaration policy (ADR 0055 D9) is stamped alongside
            # them for a different reason: it is coupled to nothing, but it is the
            # knob that decides whether a task receives the whole tenant vault, and
            # before #803 `extraEnv` was its only route, so values.yaml, the file
            # an operator reads to find what is tunable, did not show it or its
            # default. It is deliberately NOT in deployment.yaml's $guarded list:
            # that list is for the variables the chart validates against each
            # other, and guarding this one would fail the render for every operator
            # who already set it through extraEnv. extraEnv renders after this
            # block, so last-wins keeps them working (tests/secret_scoping_test.yaml).
            # Unset renders nothing: the server takes the install default its
            # database recorded (migration 069), enforce for a new install.
            {{- with .ctx.Values.auth.secretScoping }}
            - name: DEXAFLOW_AUTH_SECRET_SCOPING
              value: {{ . | quote }}
            {{- end }}
            # The attempt credential ceiling (ADR 0055, #955) is stamped for the
            # same reason as the scoping policy: before #955 `extraEnv` was its
            # only route. It is not in the $guarded list either, so an operator
            # who set it through extraEnv keeps winning (last value wins,
            # tests/credential_lifetime_test.yaml). A duration travels as a
            # quoted string and viper parses it.
            {{- $credLifetime := .ctx.Values.auth.maxAttemptCredentialLifetime | toString }}
            {{- if not (regexMatch "^(0|-?([0-9]+(\\.[0-9]+)?(ns|us|µs|ms|s|m|h))+)$" $credLifetime) }}
            {{- fail (printf "auth.maxAttemptCredentialLifetime must be a Go duration such as 24h or 90m (0 disables the ceiling), got %q" $credLifetime) }}
            {{- end }}
            - name: DEXAFLOW_AUTH_MAX_ATTEMPT_CREDENTIAL_LIFETIME
              value: {{ $credLifetime | quote }}
            - name: DEXAFLOW_EXECUTION_WARM_POOLS_ENABLED
              value: {{ .ctx.Values.execution.warmPoolsEnabled | quote }}
            {{- if .ctx.Values.execution.warmPoolsEnabled }}
            # The D6/D9/M4 pool bounds. Stamped only with the flag on: the server
            # reads none of them while warm pools are off (its boot validation
            # returns before they are looked at), so an OFF install keeps exactly
            # the env it has today. Durations travel as strings: viper parses
            # them, the same way it does the auth credential ceiling.
            - name: DEXAFLOW_EXECUTION_MIN_IDLE_WORKERS
              value: {{ .ctx.Values.execution.minIdleWorkers | quote }}
            - name: DEXAFLOW_EXECUTION_MAX_POOL_SIZE
              value: {{ .ctx.Values.execution.maxPoolSize | quote }}
            - name: DEXAFLOW_EXECUTION_MAX_ATTEMPTS_PER_WORKER
              value: {{ .ctx.Values.execution.maxAttemptsPerWorker | quote }}
            - name: DEXAFLOW_EXECUTION_MAX_WORKER_LIFETIME
              value: {{ .ctx.Values.execution.maxWorkerLifetime | quote }}
            - name: DEXAFLOW_EXECUTION_WORKER_IDLE_TTL
              value: {{ .ctx.Values.execution.workerIdleTtl | quote }}
            - name: DEXAFLOW_EXECUTION_MAX_WARM_PODS_PER_TENANT
              value: {{ .ctx.Values.execution.maxWarmPodsPerTenant | quote }}
            {{- if .ctx.Values.execution.warmReadOnlyRootFilesystem }}
            # Stamped only when on, so enabling warm pools alone renders the same
            # env it did before this knob existed (the server default is false).
            - name: DEXAFLOW_EXECUTION_WARM_READ_ONLY_ROOT_FILESYSTEM
              value: {{ .ctx.Values.execution.warmReadOnlyRootFilesystem | quote }}
            {{- end }}
            {{- if .ctx.Values.execution.warmRequireAttemptHomeSweep }}
            # Stamped only when on, so enabling warm pools alone renders the same
            # env it did before this knob existed (the server default is false).
            - name: DEXAFLOW_EXECUTION_WARM_REQUIRE_ATTEMPT_HOME_SWEEP
              value: {{ .ctx.Values.execution.warmRequireAttemptHomeSweep | quote }}
            {{- end }}
            {{- if .ctx.Values.execution.warmPoolEventRefill }}
            # Stamped only when on, so enabling warm pools alone renders the same
            # env it did before this knob existed (the server default is false).
            - name: DEXAFLOW_EXECUTION_WARM_POOL_EVENT_REFILL
              value: {{ .ctx.Values.execution.warmPoolEventRefill | quote }}
            {{- end }}
            {{- end }}
            {{- $deployDefaults := (.ctx.Values.deploy | default dict).defaults | default dict }}
            {{- if or $deployDefaults.registry $deployDefaults.platforms $deployDefaults.baseImage }}
            {{- with $deployDefaults }}
            # Cluster deploy defaults (#1704), served on /api/v2/deployDefaults.
            # Each is stamped only when set, so an install that sets none renders
            # the env it had before. deployment.yaml has already refused a value
            # the server refuses at boot.
            {{- if .registry }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REGISTRY
              value: {{ .registry | quote }}
            {{- end }}
            {{- if .platforms }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_PLATFORMS
              value: {{ join "," .platforms | quote }}
            {{- end }}
            {{- if .baseImage }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_BASE_IMAGE
              value: {{ .baseImage | quote }}
            {{- end }}
            {{- end }}
            {{- end }}
            {{- if $deployDefaults.sourceMode }}
            # Advertise the source mode runtime image on /api/v2/deployDefaults
            # (#1772). The server serves execution.source_mode.image itself;
            # deployment.yaml has already refused this while source mode is off.
            - name: DEXAFLOW_DEPLOY_DEFAULTS_SOURCE_MODE
              value: "true"
            {{- end }}
            {{- with ($deployDefaults.remoteBuilder | default dict).cloudBuild }}
            # Cluster remote builder (#1890), served on /api/v2/deployDefaults
            # for deploys whose project, target and workspace name none. Each
            # value is stamped only when set; deployment.yaml has already
            # refused a value the server refuses at boot.
            {{- if .project }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_PROJECT
              value: {{ .project | quote }}
            {{- end }}
            {{- if .region }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_REGION
              value: {{ .region | quote }}
            {{- end }}
            {{- if .workerPool }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_WORKER_POOL
              value: {{ .workerPool | quote }}
            {{- end }}
            {{- if .serviceAccount }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_CLOUD_BUILD_SERVICE_ACCOUNT
              value: {{ .serviceAccount | quote }}
            {{- end }}
            {{- end }}
            {{- if and .ctx.Values.builder.enabled .ctx.Values.builder.advertise }}
            # Advertise the in-cluster builder (#1883) as the cluster's remote
            # builder: a deploy that needs a real build runs it there with
            # buildctl over kubectl exec. deployment.yaml has already refused
            # it next to a Cloud Build default.
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_BUILDKIT_NAMESPACE
              value: {{ include "dexaflow.builderNamespace" .ctx | quote }}
            - name: DEXAFLOW_DEPLOY_DEFAULTS_REMOTE_BUILDER_BUILDKIT_POD_SELECTOR
              value: {{ printf "app.kubernetes.io/instance=%s,app.kubernetes.io/component=builder" .ctx.Release.Name | quote }}
            {{- end }}
            {{- if $deployDefaults.taskServiceAccount }}
            # Advertise the task ServiceAccount (#1890): the server serves its
            # own executor.task_service_account; deployment.yaml has already
            # refused this when the chart sets none.
            - name: DEXAFLOW_DEPLOY_DEFAULTS_TASK_SERVICE_ACCOUNT
              value: "true"
            {{- end }}
            {{- if $deployDefaults.warmPools }}
            # Advertise the warm pool settings (#1890): the server serves its
            # own execution.warm_pools_enabled, min_idle_workers and
            # max_pool_size.
            - name: DEXAFLOW_DEPLOY_DEFAULTS_WARM_POOLS
              value: "true"
            {{- end }}
            {{- $requireDigest := (.ctx.Values.deploy | default dict).requireDigest | default "off" | toString }}
            {{- if ne $requireDigest "off" }}
            # Digest-pinned images at register (#1703). Stamped only when warn
            # or enforce, so an install that leaves it off renders the env it
            # had before. deployment.yaml has already refused any other value.
            - name: DEXAFLOW_DEPLOY_REQUIRE_DIGEST
              value: {{ $requireDigest | quote }}
            {{- end }}
            {{- if (.ctx.Values.execution.sourceMode | default dict).enabled }}
            # Pro source mode (ADR 0067). Stamped only when on, so an install that
            # never turns it on renders the env it had before (the server default
            # is off). deployment.yaml has already refused an image that is not
            # pinned by a full digest.
            - name: DEXAFLOW_EXECUTION_SOURCE_MODE_ENABLED
              value: "true"
            - name: DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE
              value: {{ .ctx.Values.execution.sourceMode.image | quote }}
            {{- with .ctx.Values.execution.sourceMode.previousImages }}
            # Runtime images that versions registered before the image moved
            # still run on in source mode. Stamped only when set.
            - name: DEXAFLOW_EXECUTION_SOURCE_MODE_PREVIOUS_IMAGES
              value: {{ join "," . | quote }}
            {{- end }}
            {{- if .ctx.Values.execution.sourceMode.warmPools }}
            # Source-mode versions on warm workers, which receive the dag.py
            # with each assignment (ADR 0095). Stamped only when on.
            - name: DEXAFLOW_EXECUTION_SOURCE_MODE_WARM_POOLS
              value: "true"
            {{- end }}
            {{- if .ctx.Values.execution.sourceMode.packages }}
            # Source packages: the DAG source with the files beside it, which
            # the task pod's agent extracts (ADR 0125). Stamped only when on.
            - name: DEXAFLOW_EXECUTION_SOURCE_MODE_PACKAGES
              value: "true"
            {{- end }}
            {{- end }}
            {{- $admission := (.ctx.Values.execution.admission | default dict) }}
            {{- $admissionWebhook := ($admission.webhook | default dict) }}
            {{- if and $admissionWebhook.url (ne .role "api") }}
            # Dispatch admission webhook (ADR 0100), on the roles that dispatch.
            # Stamped only with a URL, so an install without one renders the
            # env it had before. deployment.yaml has already refused a plain
            # http URL.
            - name: DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_URL
              value: {{ $admissionWebhook.url | quote }}
            {{- if $admissionWebhook.caConfigMap }}
            - name: DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_CA_FILE
              value: /etc/dexaflow/admission-ca/ca.crt
            {{- end }}
            {{- if $admissionWebhook.tokenSecret }}
            - name: DEXAFLOW_EXECUTION_ADMISSION_WEBHOOK_TOKEN_FILE
              value: /etc/dexaflow/admission-token/token
            {{- end }}
            {{- if $admission.timeout }}
            - name: DEXAFLOW_EXECUTION_ADMISSION_TIMEOUT
              value: {{ $admission.timeout | quote }}
            {{- end }}
            {{- if $admission.failOpen }}
            - name: DEXAFLOW_EXECUTION_ADMISSION_FAIL_OPEN
              value: "true"
            {{- end }}
            {{- end }}
            - name: DEXAFLOW_DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.database.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: databaseUrl
            {{- /* Read replica (#2331): from readUrl, or from the existing
                 Secret's optional databaseReadUrl key. Only the roles that
                 serve the API read from it. */}}
            {{- if and (ne .role "scheduler") (or .ctx.Values.database.readUrl .ctx.Values.database.existingSecret) }}
            - name: DEXAFLOW_DATABASE_READ_URL
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.database.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: databaseReadUrl
                  optional: true
            {{- end }}
            # The installation id the migration Job keeps (ADR 0090 decision
            # 3): the server serves only a database that carries it. Read from
            # the ConfigMap, never rendered from installation.id, so a rollback
            # (which runs no hook) still reads the id the database carries.
            # Optional: with migrations.enabled false there is no ConfigMap,
            # and nothing is compared.
            - name: DEXAFLOW_DATABASE_INSTALLATION_ID
              valueFrom:
                configMapKeyRef:
                  name: {{ include "dexaflow.installationConfigMapName" .ctx }}
                  key: installationId
                  optional: true
            # The release, so a pod waiting for its schema names the exact
            # command that migrates it (ADR 0090 decision 2). Read by nothing
            # else.
            - name: DEXAFLOW_HELM_RELEASE
              value: {{ .ctx.Release.Name | quote }}
            - name: DEXAFLOW_HELM_NAMESPACE
              value: {{ .ctx.Release.Namespace | quote }}
            - name: DEXAFLOW_HELM_CHART_VERSION
              value: {{ .ctx.Chart.Version | quote }}
            - name: DEXAFLOW_HELM_MIGRATIONS_ENABLED
              value: {{ .ctx.Values.migrations.enabled | toString | quote }}
            - name: DEXAFLOW_HELM_MIGRATE_IMAGE
              value: {{ include "dexaflow.migrateImage" .ctx | quote }}
            {{- if and .ctx.Values.migrations.onBoot (ne .role "api") }}
            # Self-migration on boot (ADR 0090 decision 4): the embedded
            # migrations, applied when the schema is absent or behind and never
            # on a replaced database. Never on the api role, whatever its DSN can
            # do; in split mode only the scheduler carries it. Stamped only when
            # on, so an install that leaves it off renders the env it had.
            - name: DEXAFLOW_DATABASE_MIGRATE_ON_BOOT
              value: "true"
            {{- end }}
            {{- $datastore := include "dexaflow.datastore" .ctx }}
            {{- if or .ctx.Values.datastore (eq $datastore "postgres") }}
            # ADR 0117: where XCom, the live tail and the sign-in counters live.
            - name: DEXAFLOW_DATASTORE
              value: {{ $datastore | quote }}
            {{- end }}
            {{- if or .ctx.Values.redis.existingSecret .ctx.Values.redis.url }}
            - name: DEXAFLOW_REDIS_URL
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.redis.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: redisUrl
            {{- end }}
            {{- with .ctx.Values.redis.sentinel }}
            {{- if .master }}
            # Redis through Sentinel (#2358): the URL only gives the master's
            # credentials, the database and TLS.
            - name: DEXAFLOW_REDIS_SENTINEL_MASTER
              value: {{ .master | quote }}
            - name: DEXAFLOW_REDIS_SENTINEL_ADDRS
              value: {{ join "," .addrs | quote }}
            {{- if .existingSecret }}
            - name: DEXAFLOW_REDIS_SENTINEL_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ .existingSecret }}
                  key: sentinelPassword
            {{- end }}
            {{- end }}
            {{- end }}
            {{- with .ctx.Values.redis.cluster.addrs }}
            # Redis Cluster seed nodes (#2358).
            - name: DEXAFLOW_REDIS_CLUSTER_ADDRS
              value: {{ join "," . | quote }}
            {{- end }}
            {{- range $k := list (list "DEXAFLOW_REDIS_DIAL_TIMEOUT" "dialTimeout") (list "DEXAFLOW_REDIS_READ_TIMEOUT" "readTimeout") (list "DEXAFLOW_REDIS_WRITE_TIMEOUT" "writeTimeout") }}
            {{- with get $.ctx.Values.redis (index $k 1) }}
            - name: {{ index $k 0 }}
              value: {{ . | quote }}
            {{- end }}
            {{- end }}
            {{- with .ctx.Values.redis.poolSize }}
            - name: DEXAFLOW_REDIS_POOL_SIZE
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.redis.xcomFormat }}
            - name: DEXAFLOW_REDIS_XCOM_FORMAT
              value: {{ . | quote }}
            {{- end }}
            {{- if .ctx.Values.redis.caConfigMap }}
            # #312: Verified TLS to managed Redis (Memorystore
            # SERVER_AUTHENTICATION, ElastiCache in-transit, Azure Cache).
            # The CA bundle from the named ConfigMap is mounted read-only at
            # /etc/dexaflow/redis-ca/ca.crt and the server is told where to
            # find it via DEXAFLOW_REDIS_CA_FILE.
            - name: DEXAFLOW_REDIS_CA_FILE
              value: /etc/dexaflow/redis-ca/ca.crt
            {{- end }}
            {{- if .ctx.Values.redis.requireNoEviction }}
            # #2354: refuse to boot on a Redis that may evict XCom values.
            - name: DEXAFLOW_REDIS_REQUIRE_NOEVICTION
              value: "true"
            {{- end }}
            - name: DEXAFLOW_AUTH_JWT_SECRET
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.auth.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: jwtSecret
            {{- if and .ctx.Values.auth.existingSecret .ctx.Values.auth.jwtPreviousSecrets }}
            {{- fail "auth.jwtPreviousSecrets is ignored when auth.existingSecret is set: put the previous secrets in the jwtPreviousSecrets key of that Secret instead" }}
            {{- end }}
            {{- if or .ctx.Values.auth.existingSecret .ctx.Values.auth.jwtPreviousSecrets }}
            # Verify-only secrets of a rotation (auth.jwt.previous_secrets,
            # #2689), from the same Secret as jwtSecret. The key is optional:
            # an existingSecret without it starts with none.
            - name: DEXAFLOW_AUTH_JWT_PREVIOUS_SECRETS
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.auth.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: jwtPreviousSecrets
                  optional: true
            {{- end }}
            {{- if or .ctx.Values.auth.serviceToken .ctx.Values.auth.serviceTokenExistingSecret }}
            # Operator service API (#1283): rendered only when a token is given,
            # always through a Secret, never as a plain value.
            - name: DEXAFLOW_AUTH_SERVICE_TOKEN
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.auth.serviceTokenExistingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: serviceToken
            {{- end }}
            {{- if .ctx.Values.auth.oidc.enabled }}
            # OIDC/SSO (#1143). The scalars ride the env path the rest of this
            # chart uses; the two MAPS (tenant_claims, role_mappings) cannot,
            # viper binds env only for the scalar leaves in serverDefaults, and
            # those two are deliberately unregistered because a Google `hd` key
            # is a dotted domain its "." delimiter would split (#826). They are
            # in the ConfigMap mounted below, and DEXAFLOW_CONFIG names it.
            #
            # Mixing the two routes is safe in exactly one direction, which is
            # this one: viper ranks env ABOVE the config file, so every scalar
            # here wins over anything the file might say, and a key the file
            # omits keeps its default. That is why the file holds only the maps.
            #
            # DEXAFLOW_UI_EDITION is the literal "pro" above and validateOIDC
            # requires the Pro edition, so this chart satisfies that half by
            # construction.
            - name: DEXAFLOW_AUTH_PROVIDER
              value: "oidc"
            - name: DEXAFLOW_CONFIG
              value: {{ printf "%s/config.yaml" $oidcMountPath | quote }}
            - name: DEXAFLOW_AUTH_OIDC_ISSUER
              value: {{ .ctx.Values.auth.oidc.issuer | quote }}
            - name: DEXAFLOW_AUTH_OIDC_CLIENT_ID
              value: {{ .ctx.Values.auth.oidc.clientId | quote }}
            - name: DEXAFLOW_AUTH_OIDC_REDIRECT_URL
              value: {{ .ctx.Values.auth.oidc.redirectUrl | quote }}
            - name: DEXAFLOW_AUTH_OIDC_TENANT_CLAIM
              value: {{ .ctx.Values.auth.oidc.tenantClaim | quote }}
            # Comma-joined for the same reason as config.trustedProxies: one env
            # var, and viper's StringToSliceHookFunc(",") splits it back into the
            # []string the server wants.
            - name: DEXAFLOW_AUTH_OIDC_SCOPES
              value: {{ join "," .ctx.Values.auth.oidc.scopes | quote }}
            - name: DEXAFLOW_AUTH_OIDC_GROUPS_CLAIM
              value: {{ .ctx.Values.auth.oidc.groupsClaim | quote }}
            - name: DEXAFLOW_AUTH_OIDC_JIT_PROVISIONING
              value: {{ .ctx.Values.auth.oidc.jitProvisioning | quote }}
            - name: DEXAFLOW_AUTH_OIDC_LINK_BY_EMAIL
              value: {{ .ctx.Values.auth.oidc.linkByEmail | quote }}
            - name: DEXAFLOW_AUTH_OIDC_AUTO_REDIRECT
              value: {{ .ctx.Values.auth.oidc.autoRedirect | quote }}
            - name: DEXAFLOW_AUTH_OIDC_CLOCK_SKEW_SECONDS
              value: {{ .ctx.Values.auth.oidc.clockSkewSeconds | quote }}
            - name: DEXAFLOW_AUTH_OIDC_LOGOUT
              value: {{ .ctx.Values.auth.oidc.logout | quote }}
            {{- if .ctx.Values.auth.oidc.postLogoutRedirectUrl }}
            - name: DEXAFLOW_AUTH_OIDC_POST_LOGOUT_REDIRECT_URL
              value: {{ .ctx.Values.auth.oidc.postLogoutRedirectUrl | quote }}
            {{- end }}
            {{- if .ctx.Values.auth.oidc.defaultRole }}
            # The three below are omitted when empty rather than stamped with a
            # blank: each has a meaning at its zero value that the server already
            # implements (strict default-deny; no domain restriction; no password
            # login at all while SSO is on), and stamping "" would only add a
            # variable that says what the default already says.
            - name: DEXAFLOW_AUTH_OIDC_DEFAULT_ROLE
              value: {{ .ctx.Values.auth.oidc.defaultRole | quote }}
            {{- end }}
            {{- if .ctx.Values.auth.oidc.allowedEmailDomains }}
            - name: DEXAFLOW_AUTH_OIDC_ALLOWED_EMAIL_DOMAINS
              value: {{ join "," .ctx.Values.auth.oidc.allowedEmailDomains | quote }}
            {{- end }}
            {{- if .ctx.Values.auth.oidc.breakGlassEmails }}
            - name: DEXAFLOW_AUTH_OIDC_BREAK_GLASS_EMAILS
              value: {{ join "," .ctx.Values.auth.oidc.breakGlassEmails | quote }}
            {{- end }}
            {{- if or .ctx.Values.auth.oidc.existingSecret .ctx.Values.auth.oidc.clientSecret }}
            # Code-exchange credential only, ID-token verification is keyless
            # against the issuer's JWKS. Delivered by secretKeyRef, never in the
            # ConfigMap. Optional: a public client using PKCE has none, and
            # validateOIDC does not require it.
            - name: DEXAFLOW_AUTH_OIDC_CLIENT_SECRET
              valueFrom:
                secretKeyRef:
                  # The DURABLE Secret, not the hook one. #1142 split them: the hook
                  # copy exists only to feed the pre-install migration Job, carries
                  # databaseUrl alone, and is deleted when that hook succeeds. A
                  # Deployment reading from it lands in CreateContainerConfigError,
                  # which is the exact outage #1142 was filed for.
                  name: {{ .ctx.Values.auth.oidc.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: oidcClientSecret
            {{- end }}
            {{- end }}
            {{- if include "dexaflow.policyOnlyConfigFile" .ctx }}
            # executor.policy (ADR 0063, #1479) is read from the mounted config
            # file, the only route a dotted node label key or a toleration list
            # has. With single sign-on on, its block sets this variable instead.
            - name: DEXAFLOW_CONFIG
              value: {{ printf "%s/config.yaml" $oidcMountPath | quote }}
            {{- end }}
            {{- if .ctx.Values.auth.iap.enabled }}
            # Identity-Aware Proxy sign-in (ADR 0120). Scalars on the env path;
            # the tenant pin map, when used, is in the mounted config file.
            - name: DEXAFLOW_AUTH_PROVIDER
              value: "iap"
            - name: DEXAFLOW_CONFIG
              value: {{ printf "%s/config.yaml" $oidcMountPath | quote }}
            - name: DEXAFLOW_AUTH_IAP_AUDIENCE
              value: {{ .ctx.Values.auth.iap.audience | quote }}
            {{- with .ctx.Values.auth.iap.tenant }}
            - name: DEXAFLOW_AUTH_IAP_TENANT
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.iap.tenantClaim }}
            - name: DEXAFLOW_AUTH_IAP_TENANT_CLAIM
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.iap.allowedEmailDomains }}
            - name: DEXAFLOW_AUTH_IAP_ALLOWED_EMAIL_DOMAINS
              value: {{ join "," . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.iap.defaultRole }}
            - name: DEXAFLOW_AUTH_IAP_DEFAULT_ROLE
              value: {{ . | quote }}
            {{- end }}
            {{- with .ctx.Values.auth.iap.breakGlassEmails }}
            - name: DEXAFLOW_AUTH_IAP_BREAK_GLASS_EMAILS
              value: {{ join "," . | quote }}
            {{- end }}
            - name: DEXAFLOW_AUTH_IAP_JIT_PROVISIONING
              value: {{ .ctx.Values.auth.iap.jitProvisioning | quote }}
            - name: DEXAFLOW_AUTH_IAP_CLOCK_SKEW_SECONDS
              value: {{ .ctx.Values.auth.iap.clockSkewSeconds | quote }}
            - name: DEXAFLOW_AUTH_IAP_REQUIRE_ASSERTION
              value: {{ .ctx.Values.auth.iap.requireAssertion | quote }}
            {{- end }}
            {{- if or .ctx.Values.secretKeyExistingSecret .ctx.Values.secretKey }}
            # DEXAFLOW_SECRET_KEY (ADR 0019): Connection password / Extra
            # encryption-at-rest key. Without it, the API refuses Connection
            # writes (Variables still work). Optional so users who only use
            # Variables can omit it; recommended for any real Pro install.
            - name: DEXAFLOW_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.secretKeyExistingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: secretKey
            {{- end }}
            {{- if or .ctx.Values.bootstrap.existingSecret .ctx.Values.bootstrap.password }}
            - name: DEXAFLOW_BOOTSTRAP_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ .ctx.Values.bootstrap.existingSecret | default (include "dexaflow.credentialsSecretName" .ctx) }}
                  key: bootstrapPassword
            {{- end }}
            {{- if .ctx.Values.extraEnv }}
            # Operator escape hatch for DEXAFLOW_* settings the chart does not
            # model as a value. Appended last, and never a way around a guard:
            # deployment.yaml refuses to render an entry that shadows one of the
            # variables whose values the chart validates against each other.
            #
            # Rendered field by field rather than dumped with toYaml so `value` is
            # always quoted: a Kubernetes env value is a string, and a YAML number
            # or bool (which is what `--set extraEnv[0].value=4` produces) is
            # rejected by the apiserver on apply: long after the render looked
            # fine. name/value/valueFrom is the whole of an EnvVar, so nothing is
            # dropped by being explicit.
            #
            # An entry under the name before the rename (LEOFLOW_*) is rendered
            # under its DEXAFLOW_* name (#2156). The chart renders DEXAFLOW_*,
            # and the server reads DEXAFLOW_* first, so an override left under
            # the old name would otherwise lose to the chart's own value. Either
            # spelling in extraEnv wins over the chart; with both, DEXAFLOW_*
            # wins, as it does in the server.
            {{- $extraNames := list }}
            {{- range .ctx.Values.extraEnv }}{{ $extraNames = append $extraNames .name }}{{ end }}
            {{- range .ctx.Values.extraEnv }}
            {{- $name := .name }}
            {{- if hasPrefix "LEOFLOW_" $name }}{{ $name = printf "DEXAFLOW_%s" (trimPrefix "LEOFLOW_" $name) }}{{ end }}
            {{- if not (and (ne $name .name) (has $name $extraNames)) }}
            - name: {{ $name | quote }}
              {{- if hasKey . "value" }}
              value: {{ .value | quote }}
              {{- end }}
              {{- if hasKey . "valueFrom" }}
              valueFrom:
                {{- toYaml .valueFrom | nindent 16 }}
              {{- end }}
            {{- end }}
            {{- end }}
            {{- end }}
          {{- $probePort := "http" }}
          {{- if eq .role "scheduler" }}{{ $probePort = "metrics" }}{{ end }}
          {{- if and .ctx.Values.probes.startup .ctx.Values.probes.startup.enabled }}
          # Gate the other two probes on boot completing. Liveness and readiness
          # both target the API listener, which binds at the END of boot, so
          # without this the kubelet answers a slow or stuck boot by restarting
          # the container: the loop #1083 produced, where every cycle exits 0 and
          # names nothing. A startupProbe makes that state "not ready" instead,
          # and keeps the restart for a boot that overruns the whole budget.
          startupProbe:
            httpGet:
              path: /healthz
              port: {{ $probePort }}
              {{- if $httpTLS }}
              scheme: HTTPS
              {{- end }}
            periodSeconds: {{ .ctx.Values.probes.startup.periodSeconds }}
            failureThreshold: {{ .ctx.Values.probes.startup.failureThreshold }}
          {{- end }}
          readinessProbe:
            httpGet:
              path: /readyz
              port: {{ $probePort }}
              {{- if $httpTLS }}
              scheme: HTTPS
              {{- end }}
            initialDelaySeconds: {{ .ctx.Values.probes.readiness.initialDelaySeconds }}
            periodSeconds: {{ .ctx.Values.probes.readiness.periodSeconds }}
            timeoutSeconds: {{ include "dexaflow.readinessTimeoutSeconds" .ctx }}
            failureThreshold: {{ .ctx.Values.probes.readiness.failureThreshold }}
          livenessProbe:
            httpGet:
              path: /healthz
              port: {{ $probePort }}
              {{- if $httpTLS }}
              scheme: HTTPS
              {{- end }}
            initialDelaySeconds: {{ .ctx.Values.probes.liveness.initialDelaySeconds }}
            periodSeconds: {{ .ctx.Values.probes.liveness.periodSeconds }}
            timeoutSeconds: {{ .ctx.Values.probes.liveness.timeoutSeconds }}
            failureThreshold: {{ .ctx.Values.probes.liveness.failureThreshold }}
          {{- /* The native `sleep` action is GA on every Kubernetes the chart
               supports (Chart.yaml kubeVersion, 1.33 and later since 0.7.0), so
               the render gate of #918 is gone. No `exec` fallback: the image is
               distroless, so a command hook has no shell and no sleep binary. */ -}}
          {{- if gt (int .ctx.Values.deployment.preStopSleepSeconds) 0 }}
          # Endpoint removal is asynchronous. From the moment this replica starts
          # terminating, kube-proxy and every already-connected client still hold
          # it in their endpoint set for a propagation window, so task pods keep
          # OPENING new agent log streams against a control plane that is on its
          # way out, and each one creates an empty log object for an attempt
          # whose lines then have nowhere to land. Sleeping here spends that
          # window before the process is signalled, so those streams land on a
          # replica that will still be alive to flush them. The sleep runs INSIDE
          # terminationGracePeriodSeconds, ahead of SIGTERM, so it adds to the
          # shutdown budget; keep the grace above preStop + the drain bounds.
          lifecycle:
            preStop:
              sleep:
                seconds: {{ int .ctx.Values.deployment.preStopSleepSeconds }}
          {{- end }}
          resources:
            {{- toYaml .ctx.Values.resources | nindent 12 }}
          volumeMounts:
            - name: logs
              mountPath: {{ .ctx.Values.config.logsDir }}
            {{- if and ((.ctx.Values.ui.plugins | default dict).volume) (ne .role "scheduler") }}
            - name: ui-plugins
              mountPath: /etc/dexaflow/ui-plugins
              readOnly: true
            {{- end }}
            # The root filesystem is read-only by default (#1225): the Go temp
            # dir (dbt and subprocess scratch, os.MkdirTemp) lands here instead.
            - name: tmp
              mountPath: /tmp
            {{- if and .ctx.Values.agentTLS.enabled (ne .role "api") }}
            # #726: the private key is mounted only into the role that runs the
            # agent gRPC server. The api role never builds a gRPC server
            # (startAgentGRPC is reached only from the scheduler side), so mounting
            # tls.key into its internet-facing pod only widens the blast radius
            # ADR 0049 set out to shrink. The env vars above stay on every role:
            # the Pro boot guard (guardTLSForEdition) checks only that both strings
            # are non-empty, never reading the files, so the dangling path is
            # harmless on api while scoping the env would CrashLoopBackOff it.
            - name: grpc-tls
              mountPath: /etc/dexaflow/grpc-tls
              readOnly: true
            {{- end }}
            {{- if $httpTLS }}
            - name: http-tls
              mountPath: /etc/dexaflow/http-tls
              readOnly: true
            {{- end }}
            {{- if .ctx.Values.database.caConfigMap }}
            # Managed-Postgres CA bundle (#315). The DSN references this path
            # via `sslmode=verify-full&sslrootcert=/etc/dexaflow/db-ca/ca.crt`, and
            # pgx reads sslrootcert natively, so no Go-side wiring is needed.
            - name: db-ca
              mountPath: /etc/dexaflow/db-ca
              readOnly: true
            # The same bundle at the path from before the rename, so a DSN that
            # pins sslrootcert=/etc/leoflow/db-ca/ca.crt keeps verifying (#1580).
            - name: db-ca
              mountPath: /etc/leoflow/db-ca
              readOnly: true
            {{- end }}
            {{- if .ctx.Values.redis.caConfigMap }}
            - name: redis-ca
              mountPath: /etc/dexaflow/redis-ca
              readOnly: true
            {{- end }}
            {{- $admissionMount := ((.ctx.Values.execution.admission | default dict).webhook | default dict) }}
            {{- if and $admissionMount.url $admissionMount.caConfigMap (ne .role "api") }}
            - name: admission-ca
              mountPath: /etc/dexaflow/admission-ca
              readOnly: true
            {{- end }}
            {{- if and $admissionMount.url $admissionMount.tokenSecret (ne .role "api") }}
            # The api role never dispatches, so the token never reaches its pod.
            - name: admission-token
              mountPath: /etc/dexaflow/admission-token
              readOnly: true
            {{- end }}
            {{- if include "dexaflow.ssoConfigFile" .ctx }}
            # The only server config FILE this chart mounts, and it holds only
            # the two OIDC maps no env var can carry (see the env block above).
            # Read-only: the server parses it once at boot and never writes it.
            - name: oidc-config
              mountPath: {{ $oidcMountPath }}
              readOnly: true
            {{- end }}
      volumes:
        - name: tmp
          emptyDir: {}
        {{- if and ((.ctx.Values.ui.plugins | default dict).volume) (ne .role "scheduler") }}
        - name: ui-plugins
          {{- toYaml ((.ctx.Values.ui.plugins | default dict).volume) | nindent 10 }}
        {{- end }}
        - name: logs
          {{- if .ctx.Values.logs.persistence.enabled }}
          persistentVolumeClaim:
            claimName: {{ include "dexaflow.fullname" .ctx }}-logs
          {{- else }}
          # Dev-only fallback: logs vanish on pod restart. Enable
          # `logs.persistence.enabled` for durable storage (#227).
          emptyDir: {}
          {{- end }}
        {{- if and .ctx.Values.agentTLS.enabled (ne .role "api") }}
        # #726: see the matching volumeMount guard above: the api role omits the
        # gRPC cert Secret volume entirely so tls.key never reaches its pod.
        - name: grpc-tls
          secret:
            # BYO serverCertSecret, or the chart-generated "<fullname>-agent-tls"
            # when auto-gen is active (#690). The helper resolves which; `required`
            # only trips in the impossible-by-guard case of neither (deployment.yaml
            # fails first with a clearer message).
            secretName: {{ required "agentTLS: no server cert Secret resolved (set agentTLS.serverCertSecret, or keep agentTLS.autoGenerate=true)" (include "dexaflow.agentTLS.serverCertSecretName" .ctx) }}
        {{- end }}
        {{- if $httpTLS }}
        - name: http-tls
          secret:
            secretName: {{ $httpTLSValues.secretName }}
        {{- end }}
        {{- if .ctx.Values.database.caConfigMap }}
        - name: db-ca
          configMap:
            name: {{ .ctx.Values.database.caConfigMap }}
            items:
              - key: ca.crt
                path: ca.crt
        {{- end }}
        {{- if .ctx.Values.redis.caConfigMap }}
        - name: redis-ca
          configMap:
            name: {{ .ctx.Values.redis.caConfigMap }}
        {{- end }}
        {{- $admissionVolume := ((.ctx.Values.execution.admission | default dict).webhook | default dict) }}
        {{- if and $admissionVolume.url $admissionVolume.caConfigMap (ne .role "api") }}
        - name: admission-ca
          configMap:
            name: {{ $admissionVolume.caConfigMap }}
            items:
              - key: ca.crt
                path: ca.crt
        {{- end }}
        {{- if and $admissionVolume.url $admissionVolume.tokenSecret (ne .role "api") }}
        - name: admission-token
          secret:
            secretName: {{ $admissionVolume.tokenSecret }}
            items:
              - key: token
                path: token
        {{- end }}
        {{- if include "dexaflow.ssoConfigFile" .ctx }}
        # `items` pins the projection to the single key the server is pointed at,
        # so a future key added to this ConfigMap for some other purpose cannot
        # appear inside the directory DEXAFLOW_CONFIG resolves against.
        - name: oidc-config
          configMap:
            name: {{ include "dexaflow.oidcConfigMapName" .ctx }}
            items:
              - key: config.yaml
                path: config.yaml
        {{- end }}
      {{- with .ctx.Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .ctx.Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .ctx.Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .ctx.Values.topologySpreadConstraints }}
      # Spread the replicas: consolidation bin-packs both onto one node unless
      # told otherwise, and two replicas on one node are one replica: a node
      # failure takes the whole control plane, and the PDB (one of two must stay
      # up, both on the drained node) then blocks the eviction. A constraint that
      # omits labelSelector gets this Deployment's own selector, so a values file
      # need not know the release name or the role.
      topologySpreadConstraints:
        {{- range . }}
        - labelSelector:
            {{- if .labelSelector }}
            {{- toYaml .labelSelector | nindent 12 }}
            {{- else }}
            matchLabels:
              {{- include "dexaflow.roleSelectorLabels" (dict "ctx" $.ctx "role" $.role) | nindent 14 }}
            {{- end }}
          {{- omit . "labelSelector" | toYaml | nindent 10 }}
        {{- end }}
      {{- end }}

{{- end -}}
