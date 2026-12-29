{{/*
Control-plane Service (ADR 0049), parameterized by role. Takes a dict {ctx, role}.
The "all" role reproduces the pre-split Service byte-for-byte (bare fullname,
selector without a component label, http+metrics+grpc). The split roles each
expose only the ports their role serves and select only their own pods:
  - api:       http + metrics   (the user-facing API + UI; ingress targets this)
  - scheduler: grpc + metrics   (task pods dial grpc here to report state)
metrics is exposed in every role so Prometheus can scrape each Deployment.
*/}}
{{- define "dexaflow.controlPlaneService" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ include "dexaflow.roleName" (dict "ctx" .ctx "role" .role) }}
  namespace: {{ .ctx.Release.Namespace }}
  labels:
    {{- include "dexaflow.labels" .ctx | nindent 4 }}
  {{- $annotations := deepCopy (.ctx.Values.service.annotations | default dict) -}}
  {{- /* ADR 0120: the http port's backend service gets IAP and a /readyz
  health check. Only the roles that serve http carry it. */ -}}
  {{- if and (include "dexaflow.iapLoadBalancer" .ctx) (or (eq .role "all") (eq .role "api")) -}}
    {{- $_ := set $annotations "cloud.google.com/backend-config" (printf "{\"ports\": {\"http\": \"%s\"}}" (include "dexaflow.iapBackendConfigName" .ctx)) -}}
  {{- end }}
  {{- with $annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  type: {{ .ctx.Values.service.type }}
  selector:
    {{- include "dexaflow.roleSelectorLabels" (dict "ctx" .ctx "role" .role) | nindent 4 }}
  ports:
    {{- if or (eq .role "all") (eq .role "api") }}
    - name: http
      port: {{ .ctx.Values.ports.http }}
      targetPort: http
      protocol: TCP
    {{- end }}
    - name: metrics
      port: {{ .ctx.Values.ports.metrics }}
      targetPort: metrics
      protocol: TCP
    {{- if or (eq .role "all") (eq .role "scheduler") }}
    # #2079: the agent channel carries its own TLS. Without appProtocol a mesh
    # infers plaintext gRPC from the name and the agent never connects; the
    # name stays because targetPort and NetworkPolicies refer to it.
    - name: grpc
      port: {{ .ctx.Values.ports.grpc }}
      targetPort: grpc
      protocol: TCP
      appProtocol: tcp
    {{- end }}
{{- end -}}
