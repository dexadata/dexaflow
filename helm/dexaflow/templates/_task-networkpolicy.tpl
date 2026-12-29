{{- /*
Shared body of the task-code egress NetworkPolicies. Takes {ctx, suffix,
selectorKey}: the policy selects every pod in taskNamespace carrying the
selectorKey label. Rendered twice, once for dedicated task pods
(leoflow.io/run-id, task-networkpolicy.yaml) and once for warm workers
(leoflow.io/warm-worker, warm-worker-networkpolicy.yaml), because a warm worker
runs the same untrusted task code but does not carry the run-id label, and a
podSelector cannot OR two label keys. Both must stay identical: a warm worker is
a task pod that serves many attempts.
*/ -}}
{{- define "dexaflow.taskNetworkPolicy" -}}
{{- $suffix := .suffix -}}
{{- $selectorKey := .selectorKey -}}
{{- $ctx := .ctx }}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "dexaflow.fullname" $ctx }}-{{ $suffix }}
  namespace: {{ include "dexaflow.taskNamespace" $ctx }}
  labels:
    {{- include "dexaflow.labels" $ctx | nindent 4 }}
spec:
  podSelector:
    matchExpressions:
      - key: {{ $selectorKey }}
        operator: Exists
  policyTypes:
    - Ingress
    - Egress
  # Ingress: none. Nothing connects into a task pod (the agent dials OUT).
  ingress: []
  egress:
    # DNS, always required.
    - ports:
        - port: 53
          protocol: UDP
        - port: 53
          protocol: TCP
    # The control-plane gRPC: the agent dials back to report state (ADR 0004).
    # Explicit so it survives blockPrivateNetworks (the control plane is in-cluster).
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: {{ $ctx.Release.Namespace }}
          podSelector:
            matchLabels:
              {{- include "dexaflow.selectorLabels" $ctx | nindent 14 }}
      ports:
        - port: {{ $ctx.Values.ports.grpc }}
          protocol: TCP
    # All other egress, EXCEPT the blocked ranges. cloud metadata is always
    # blocked; private/apiserver only when blockPrivateNetworks is set.
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
            except:
              # Cloud metadata is always blocked while this policy is on, never a
              # legitimate http_api destination, the classic SSRF crown jewel.
              - 169.254.0.0/16
              {{- if $ctx.Values.taskNetworkPolicy.blockPrivateNetworks }}
              - 10.0.0.0/8
              - 172.16.0.0/12
              - 192.168.0.0/16
              {{- end }}
              {{- with $ctx.Values.taskNetworkPolicy.extraExcept }}
              {{- toYaml . | nindent 14 }}
              {{- end }}
    {{- with $ctx.Values.taskNetworkPolicy.extraEgress }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
    {{- if $ctx.Values.taskNetworkPolicy.allowMetadataEgress }}
    # Scoped exceptions to the always-blocked cloud-metadata range, one host each,
    # for keyless external-secrets auth via a metadata/link-local endpoint (GKE
    # Workload Identity, EKS Pod Identity). NetworkPolicy egress is additive, so a
    # /32 allow here re-permits exactly that host without opening 169.254.0.0/16;
    # and by the same additivity a broader entry would REMOVE the block above
    # rather than widen the hatch, so dexaflow.taskMetadataEgressPeers refuses
    # anything wider than one host at render time (#958). The peers render only
    # through that helper: the guard cannot be left behind by a template that
    # stops calling it.
    - to:
        {{- include "dexaflow.taskMetadataEgressPeers" $ctx | nindent 8 }}
    {{- end }}
{{- end }}
