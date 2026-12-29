package executor

import (
	"reflect"
	"sort"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A warm worker is a task pod that serves many attempts, so every hardening
// and every operator-forced field a task pod gets, the warm pod gets too
// (#2981). Warm workers outside the task NetworkPolicy (#2886) and warm
// attempts without the external secrets backend were both that kind of drift:
// a field set by one builder and not the other. This test builds both pods
// from the same operator policy and compares what they must share; a field
// added to one builder only fails it.
//
// The differences by design (task identity labels and env, staging, source
// and task secret mounts, active deadline, termination message, the GC anchor
// owner reference, the warm isolation mode) are listed in BuildWarmPod's doc
// comment and stay out of this test.
func TestWarmPodSharesTheTaskPodHardening(t *testing.T) {
	for _, tc := range []struct {
		name string
		ps   PodSecurity
		ca   string
		tr   string
	}{
		{"defaults", PodSecurity{}, "", ""},
		{"restricted with a CA, env token", PodSecurity{RunAsNonRoot: true, ReadOnlyRootFilesystem: true}, "agent-ca", ""},
		{"restricted with a CA, exchange", PodSecurity{RunAsNonRoot: true, ReadOnlyRootFilesystem: true}, "agent-ca", "exchange"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtimeClass := "gvisor"
			nodeSelector := map[string]string{"pool": "tasks"}
			tolerations := []map[string]any{{"key": "dedicated", "operator": "Equal", "value": "tasks", "effect": "NoSchedule"}}
			labels := map[string]string{"team": "data", domain.ReservedMetadataPrefix + "spoof": "x"}
			annotations := map[string]string{"cost-center": "42", domain.ReservedMetadataPrefix + "spoof": "x"}
			const (
				sa      = "dexaflow-task"
				backend = "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend"
				kwargs  = `{"variables_prefix":"airflow/variables"}`
			)

			task := BuildPod(Request{
				TaskInstanceID: "ti-1", TenantID: "acme", DagID: "etl", RunID: "r1", TaskID: "load", TryNumber: 1,
				Image: "reg/dag:v1", ImagePullPolicy: "Always",
				Execution: domain.Execution{
					RuntimeClassName: &runtimeClass, NodeSelector: nodeSelector, Tolerations: tolerations,
					ServiceAccount: sa, Labels: labels, Annotations: annotations,
				},
				PodSecurity:          tc.ps,
				ControlPlaneAddr:     "cp:9000",
				AgentToken:           "tok",
				AgentTokenTransport:  tc.tr,
				AgentTLSCAConfigMap:  tc.ca,
				SecretsBackend:       backend,
				SecretsBackendKwargs: kwargs,
			})
			warm := BuildWarmPod(WarmPodSpec{
				DagVersionID: "dv-1", TenantID: "acme", Image: "reg/dag:v1", ImagePullPolicy: "Always",
				RuntimeClassName: &runtimeClass, NodeSelector: nodeSelector, Tolerations: tolerations,
				ServiceAccount: sa, Labels: labels, Annotations: annotations,
				PodSecurity:          tc.ps,
				ControlPlaneAddr:     "cp:9000",
				BootstrapToken:       "tok",
				AgentTokenTransport:  tc.tr,
				AgentTLSCAConfigMap:  tc.ca,
				SecretsBackend:       backend,
				SecretsBackendKwargs: kwargs,
			})
			ts, ws := task.Spec, warm.Spec
			tc0, wc0 := ts.Containers[0], ws.Containers[0]

			same := func(what string, a, b any) {
				t.Helper()
				if !reflect.DeepEqual(a, b) {
					t.Errorf("%s differs:\n task %#v\n warm %#v", what, a, b)
				}
			}
			same("automountServiceAccountToken", ts.AutomountServiceAccountToken, ws.AutomountServiceAccountToken)
			if ws.AutomountServiceAccountToken == nil || *ws.AutomountServiceAccountToken {
				t.Error("warm pod mounts the Kubernetes API token")
			}
			same("pod security context", ts.SecurityContext, ws.SecurityContext)
			same("container security context", tc0.SecurityContext, wc0.SecurityContext)
			same("runtime class", ts.RuntimeClassName, ws.RuntimeClassName)
			same("node selector", ts.NodeSelector, ws.NodeSelector)
			same("tolerations", ts.Tolerations, ws.Tolerations)
			same("service account", ts.ServiceAccountName, ws.ServiceAccountName)
			same("restart policy", ts.RestartPolicy, ws.RestartPolicy)
			same("image pull policy", tc0.ImagePullPolicy, wc0.ImagePullPolicy)
			same("image", tc0.Image, wc0.Image)

			for _, k := range []string{"team"} {
				same("operator label "+k, task.Labels[k], warm.Labels[k])
			}
			same("operator annotation cost-center", task.Annotations["cost-center"], warm.Annotations["cost-center"])
			for _, m := range []map[string]string{task.Labels, task.Annotations, warm.Labels, warm.Annotations} {
				if _, ok := m[domain.ReservedMetadataPrefix+"spoof"]; ok {
					t.Error("an operator key under the reserved prefix reached a pod")
				}
			}

			// The NetworkPolicies select task pods on leoflow.io/run-id and warm
			// workers on leoflow.io/warm-worker (helm/dexaflow/templates).
			if _, ok := task.Labels["leoflow.io/run-id"]; !ok {
				t.Error("task pod lacks the label the task NetworkPolicy selects on")
			}
			if _, ok := warm.Labels[WarmWorkerLabel]; !ok {
				t.Error("warm pod lacks the label the warm-worker NetworkPolicy selects on")
			}

			// Volumes and mounts both builders own: writable /tmp, agent CA,
			// agent token. Staging, source and task secret are task-only.
			shared := map[string]bool{writableTmpVolumeName: true, agentCAVolumeName: true}
			for _, v := range ts.Volumes {
				if v.Projected != nil {
					shared[v.Name] = true
				}
			}
			same("shared volumes", pick(ts.Volumes, shared), pick(ws.Volumes, shared))
			same("shared mounts", pickMounts(tc0.VolumeMounts, shared), pickMounts(wc0.VolumeMounts, shared))

			// Env both builders own: control plane, token transport, TLS and the
			// secrets backend. Task identity and warm selectors differ by design,
			// and so does TMPDIR: only the warm agent makes its scratch with
			// os.MkdirTemp before any task runs, so only it is pointed at /tmp.
			sharedEnv := []string{
				"LEOFLOW_CONTROL_PLANE_ADDR", "LEOFLOW_AGENT_TOKEN",
				"LEOFLOW_AGENT_TOKEN_TRANSPORT", "LEOFLOW_AGENT_TOKEN_PATH",
				"LEOFLOW_AGENT_INSECURE", "LEOFLOW_AGENT_TLS_CA",
				"LEOFLOW_SECRETS_BACKEND", "LEOFLOW_SECRETS_BACKEND_KWARGS",
			}
			same("shared env", pickEnv(tc0.Env, sharedEnv), pickEnv(wc0.Env, sharedEnv))
		})
	}
}

func pick(vs []corev1.Volume, names map[string]bool) []corev1.Volume {
	var out []corev1.Volume
	for _, v := range vs {
		if names[v.Name] {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func pickMounts(ms []corev1.VolumeMount, names map[string]bool) []corev1.VolumeMount {
	var out []corev1.VolumeMount
	for _, m := range ms {
		if names[m.Name] {
			out = append(out, m)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func pickEnv(env []corev1.EnvVar, names []string) map[string]corev1.EnvVar {
	want := map[string]bool{}
	for _, n := range names {
		want[n] = true
	}
	out := map[string]corev1.EnvVar{}
	for _, e := range env {
		if want[e.Name] {
			out[e.Name] = e
		}
	}
	return out
}
