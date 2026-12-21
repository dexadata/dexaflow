package dispatch

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/pkg/admission"
)

// ForcePolicy is the operator's executor policy (ADR 0063, executor.policy):
// pod fields set on every task pod whatever the DAG says. It runs as the last
// admission step (ADR 0100 §7), after the operator's hooks, so neither a DAG
// nor a hook can undo it. What a DAG may set at all is the execution
// allowlist (executor.defaults.execution_allowlist), not this policy.
//
// A nil *ForcePolicy changes nothing, so callers need not branch on it.
type ForcePolicy struct {
	runtimeClassName string
	serviceAccount   string
	nodeSelector     map[string]string
	tolerations      []map[string]any
	labels           map[string]string
	annotations      map[string]string
}

// forcePolicyDoc is the YAML shape of executor.policy. Only force exists;
// unknown keys fail the parse, so a typo or a restrict rule from the first
// draft of ADR 0063 stops the boot instead of enforcing nothing.
type forcePolicyDoc struct {
	Force *forceRules `yaml:"force"`
}

type forceRules struct {
	RuntimeClassName string            `yaml:"runtime_class_name"`
	ServiceAccount   string            `yaml:"service_account"`
	NodeSelector     map[string]string `yaml:"node_selector"`
	Tolerations      []forceToleration `yaml:"tolerations"`
	Labels           map[string]string `yaml:"labels"`
	Annotations      map[string]string `yaml:"annotations"`
}

type forceToleration struct {
	Key               string `yaml:"key"`
	Operator          string `yaml:"operator"`
	Value             string `yaml:"value"`
	Effect            string `yaml:"effect"`
	TolerationSeconds *int64 `yaml:"toleration_seconds"`
}

// ParseForcePolicy decodes and validates the executor.policy document. An
// empty document, or one that forces nothing, is no policy (nil).
func ParseForcePolicy(doc []byte) (*ForcePolicy, error) {
	if len(bytes.TrimSpace(doc)) == 0 {
		return nil, nil //nolint:nilnil // no policy is the default, not an error
	}
	var d forcePolicyDoc
	dec := yaml.NewDecoder(bytes.NewReader(doc))
	dec.KnownFields(true)
	if err := dec.Decode(&d); err != nil {
		return nil, fmt.Errorf("executor.policy: %w", err)
	}
	if d.Force == nil {
		return nil, nil //nolint:nilnil // a document with no rule is no policy
	}
	p, errs := buildForcePolicy(d.Force)
	if len(errs) > 0 {
		sortErrors(errs)
		return nil, fmt.Errorf("executor.policy: %w", errors.Join(errs...))
	}
	if p.runtimeClassName == "" && p.serviceAccount == "" && len(p.nodeSelector) == 0 && len(p.tolerations) == 0 &&
		len(p.labels) == 0 && len(p.annotations) == 0 {
		return nil, nil //nolint:nilnil // an empty force block is no policy
	}
	return p, nil
}

// buildForcePolicy validates the force block, returning the policy it
// describes and every problem found, so one boot reports them all.
func buildForcePolicy(f *forceRules) (*ForcePolicy, []error) {
	var errs []error
	for field, name := range map[string]string{"runtime_class_name": f.RuntimeClassName, "service_account": f.ServiceAccount} {
		if name == "" {
			continue
		}
		if msgs := validation.IsDNS1123Subdomain(name); len(msgs) > 0 {
			errs = append(errs, fmt.Errorf("force.%s %q: %s", field, name, strings.Join(msgs, "; ")))
		}
	}
	for _, err := range checkMetadata(admission.Changes{NodeSelector: f.NodeSelector}) {
		errs = append(errs, fmt.Errorf("force.node_selector: %w", err))
	}
	for _, err := range checkMetadata(admission.Changes{Labels: f.Labels}) {
		errs = append(errs, fmt.Errorf("force.labels: %w", err))
	}
	for _, err := range checkMetadata(admission.Changes{Annotations: f.Annotations}) {
		errs = append(errs, fmt.Errorf("force.annotations: %w", err))
	}
	p := &ForcePolicy{
		runtimeClassName: f.RuntimeClassName,
		serviceAccount:   f.ServiceAccount,
		nodeSelector:     maps.Clone(f.NodeSelector),
		labels:           maps.Clone(f.Labels),
		annotations:      maps.Clone(f.Annotations),
	}
	for i, t := range f.Tolerations {
		at := admission.Toleration{Key: t.Key, Operator: t.Operator, Value: t.Value, Effect: t.Effect, TolerationSeconds: t.TolerationSeconds}
		if err := checkToleration(at); err != nil {
			errs = append(errs, fmt.Errorf("force.tolerations[%d]: %w", i, err))
			continue
		}
		p.tolerations = append(p.tolerations, fromAdmissionToleration(at))
	}
	return p, errs
}

// sortErrors orders errors by text, so a refusal that lists several problems
// (map iteration order) reads the same on every boot.
func sortErrors(errs []error) {
	sort.SliceStable(errs, func(i, j int) bool { return errs[i].Error() < errs[j].Error() })
}

// ServiceAccount is the service account the policy forces, "" for none.
func (p *ForcePolicy) ServiceAccount() string {
	if p == nil {
		return ""
	}
	return p.serviceAccount
}

// Summary lists the fields the policy forces, for the boot log.
func (p *ForcePolicy) Summary() []string {
	if p == nil {
		return nil
	}
	var out []string
	if p.runtimeClassName != "" {
		out = append(out, "runtime_class_name")
	}
	if p.serviceAccount != "" {
		out = append(out, "service_account")
	}
	if len(p.nodeSelector) > 0 {
		out = append(out, "node_selector")
	}
	if len(p.tolerations) > 0 {
		out = append(out, "tolerations")
	}
	if len(p.labels) > 0 {
		out = append(out, "labels")
	}
	if len(p.annotations) > 0 {
		out = append(out, "annotations")
	}
	return out
}

// WarmFields is what the policy forces, in the shape a warm pod is built
// from (ADR 0063 Amendment A, #1479). A warm pod is created before any task
// is known, so it carries the forced fields themselves; a task that sets
// placement or pod metadata of its own takes a dedicated pod, so a task on a
// warm worker runs with exactly what the policy forces.
type WarmFields struct {
	// RuntimeClassName is the forced runtime class, "" for none.
	RuntimeClassName string
	// ServiceAccount is the forced service account, "" for none.
	ServiceAccount string
	// NodeSelector, Labels and Annotations are the forced maps.
	NodeSelector map[string]string
	Labels       map[string]string
	Annotations  map[string]string
	// Tolerations are the forced tolerations, with the Kubernetes JSON field
	// names a DAG's tolerations use.
	Tolerations []map[string]any
}

// WarmFields returns what the policy forces, for a warm pod. A nil policy
// forces nothing. None of the policy's maps is shared with the result.
func (p *ForcePolicy) WarmFields() WarmFields {
	if p == nil {
		return WarmFields{}
	}
	return WarmFields{
		RuntimeClassName: p.runtimeClassName,
		ServiceAccount:   p.serviceAccount,
		NodeSelector:     maps.Clone(p.nodeSelector),
		Labels:           maps.Clone(p.labels),
		Annotations:      maps.Clone(p.annotations),
		Tolerations:      cloneTolerations(p.tolerations),
	}
}

// Apply returns task with the forced fields set, and whether anything was
// forced. The runtime class and the service account replace the task's, the
// node selector is merged over the task's (the policy's keys win), and the
// tolerations are appended; labels and annotations are merged over the
// task's, the policy's keys winning (#1479). Neither the task's maps nor the policy's are
// shared with the result.
func (p *ForcePolicy) Apply(task domain.TaskSpec) (domain.TaskSpec, bool) {
	if p == nil {
		return task, false
	}
	var e domain.Execution
	if own := task.Execution; own != nil {
		e = *own
		e.NodeSelector = maps.Clone(own.NodeSelector)
		e.Tolerations = cloneTolerations(own.Tolerations)
		e.Labels = maps.Clone(own.Labels)
		e.Annotations = maps.Clone(own.Annotations)
	}
	if p.runtimeClassName != "" {
		rc := p.runtimeClassName
		e.RuntimeClassName = &rc
	}
	if p.serviceAccount != "" {
		e.ServiceAccount = p.serviceAccount
	}
	e.NodeSelector = mergeMap(e.NodeSelector, p.nodeSelector)
	e.Labels = mergeMap(e.Labels, p.labels)
	e.Annotations = mergeMap(e.Annotations, p.annotations)
	for _, t := range p.tolerations {
		e.Tolerations = append(e.Tolerations, maps.Clone(t))
	}
	task.Execution = &e
	return task, true
}
