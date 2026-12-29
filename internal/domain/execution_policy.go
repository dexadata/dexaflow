package domain

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// ExecutionPolicyFields are the task execution fields the operator allowlist
// (executor.defaults.execution_allowlist.fields) governs, by their dag.json
// names. Each one changes where or how a task pod is placed, or how other
// cluster objects see it, so on a shared cluster it can affect other teams:
// a priority class jumps the preemption queue, a node selector, affinity or
// toleration reaches another team's dedicated nodes, a label can match another
// team's NetworkPolicy. service_account and image_pull_policy are not on the
// list.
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

// Keywords of executor.defaults.execution_allowlist.fields.
const (
	// ExecutionPolicyAllFields allows every governed field (the default).
	ExecutionPolicyAllFields = "*"
	// ExecutionPolicyNoFields allows none of them. It exists because an empty
	// environment variable cannot express an empty list.
	ExecutionPolicyNoFields = "none"
)

// ExecutionPolicyConfig is executor.defaults.execution_allowlist as configured.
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

// ExecutionPolicyTenantFallback is the Tenants key that applies to every
// tenant without an entry of its own.
const ExecutionPolicyTenantFallback = "*"

// ExecutionPolicyNoServiceAccounts is the keyword that, as the only entry of
// a tenant's ServiceAccounts, allows none: the tenant's tasks run only as the operator's
// default task ServiceAccount.
const ExecutionPolicyNoServiceAccounts = "none"

// TenantExecutionAllowlist is one tenant's entry of
// executor.defaults.execution_allowlist.tenants. An empty list leaves that
// kind to the global list.
type TenantExecutionAllowlist struct {
	// ServiceAccounts lists the execution.service_account values the tenant's
	// DAGs may name; "none" allows none.
	ServiceAccounts []string `yaml:"service_accounts"`
	// Images lists the DAG images the tenant may run, as the global Images.
	Images []string `yaml:"images"`
}

// ExecutionPolicy is the operator's allowlist of task execution fields, service
// accounts and images (issues #629 and #537 C2). A nil *ExecutionPolicy allows
// everything, so callers need not branch on it.
type ExecutionPolicy struct {
	// fields is the set of allowed fields; nil allows every governed field.
	fields map[string]bool
	// priorityClasses is the set of allowed priority_class_name values; nil
	// allows any.
	priorityClasses []string
	// serviceAccounts is the list of allowed service_account values; nil allows
	// any.
	serviceAccounts []string
	// images is the list of allowed image references and "*"-terminated
	// prefixes; nil allows any.
	images []string
	// deniedServiceAccounts is the list of service_account values refused even
	// when serviceAccounts allows them.
	deniedServiceAccounts []string
	// deniedLabels maps a label key to the value a task may not declare for it.
	deniedLabels map[string]string
	// tenants holds each configured tenant's narrowed policy, by tenant name,
	// built once at parse so ForTenant allocates nothing on the dispatch path.
	tenants map[string]*ExecutionPolicy
	// tenant, tenantServiceAccounts and tenantImages are set on a narrowed
	// policy only: the tenant's own lists, checked after the global ones. A
	// non-nil empty tenantServiceAccounts allows none.
	tenant                string
	tenantServiceAccounts []string
	tenantImages          []string
}

// ParseExecutionPolicy validates the configured allowlist. It returns nil (allow
// everything) when nothing is restricted, which is the default.
func ParseExecutionPolicy(c ExecutionPolicyConfig) (*ExecutionPolicy, error) {
	fields, err := parseAllowedFields(c.Fields)
	if err != nil {
		return nil, err
	}
	classes, err := allowedValues("priority_classes", c.PriorityClasses)
	if err != nil {
		return nil, err
	}
	sas, err := allowedValues("service_accounts", c.ServiceAccounts)
	if err != nil {
		return nil, err
	}
	images, err := parseAllowedImages(c.Images)
	if err != nil {
		return nil, err
	}
	deniedSAs, err := allowedValues("denied_service_accounts", c.DeniedServiceAccounts)
	if err != nil {
		return nil, err
	}
	deniedLabels, err := parseDeniedLabels(c.DeniedLabels)
	if err != nil {
		return nil, err
	}
	if fields == nil && classes == nil && sas == nil && images == nil && deniedSAs == nil && deniedLabels == nil && len(c.Tenants) == 0 {
		return nil, nil //nolint:nilnil // no restriction is the default, not an error; nil is the allow-all policy
	}
	p := &ExecutionPolicy{fields: fields, priorityClasses: classes, serviceAccounts: sas, images: images,
		deniedServiceAccounts: deniedSAs, deniedLabels: deniedLabels}
	if p.tenants, err = p.parseTenants(c.Tenants); err != nil {
		return nil, err
	}
	return p, nil
}

// parseDeniedLabels reads "key=value" entries into a map, nil when empty. An
// entry without a key or without "=" is an error, so a typo fails at boot
// instead of silently denying nothing.
func parseDeniedLabels(configured []string) (map[string]string, error) {
	entries := trimAll(configured)
	if len(entries) == 0 {
		return nil, nil //nolint:nilnil // nil denies nothing
	}
	denied := make(map[string]string, len(entries))
	for _, e := range entries {
		k, v, ok := strings.Cut(e, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.denied_labels: %q is not key=value", e)
		}
		denied[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return denied, nil
}

// parseTenants builds the narrowed policy of each tenant entry.
func (p *ExecutionPolicy) parseTenants(entries map[string]TenantExecutionAllowlist) (map[string]*ExecutionPolicy, error) {
	if len(entries) == 0 {
		return nil, nil //nolint:nilnil // no tenant entries is the default; nil makes ForTenant return the global policy
	}
	out := make(map[string]*ExecutionPolicy, len(entries))
	for name, entry := range entries {
		key := strings.TrimSpace(name)
		if key != ExecutionPolicyTenantFallback && !tenantNamePattern.MatchString(key) {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.tenants: %q is not a tenant name (lowercase letters, digits and '-') nor %q; an entry no tenant can match would restrict nothing",
				name, ExecutionPolicyTenantFallback)
		}
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.tenants: tenant %q has two entries", key)
		}
		narrowed, err := p.narrow(key, entry)
		if err != nil {
			return nil, err
		}
		out[key] = narrowed
	}
	return out, nil
}

// tenantNamePattern is the shape of a tenant name: lowercase letters, digits
// and '-', as the service API creates them.
var tenantNamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// narrow returns a copy of the global policy that also holds the tenant's
// lists.
func (p *ExecutionPolicy) narrow(tenant string, entry TenantExecutionAllowlist) (*ExecutionPolicy, error) {
	prefix := "tenants." + tenant + "."
	sas, err := allowedValues(prefix+"service_accounts", entry.ServiceAccounts)
	if err != nil {
		return nil, err
	}
	if entry.ServiceAccounts != nil && len(sas) == 0 {
		// An explicitly empty list allows none, as "none" does: writing it to
		// lock a tenant down must never open it.
		sas = []string{}
	} else if slices.Contains(sas, ExecutionPolicyNoServiceAccounts) {
		if len(sas) > 1 {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.%sservice_accounts: %q must be the only entry (got %v)",
				prefix, ExecutionPolicyNoServiceAccounts, entry.ServiceAccounts)
		}
		sas = []string{}
	}
	if entry.Images != nil && len(entry.Images) == 0 {
		return nil, fmt.Errorf("executor.defaults.execution_allowlist.%simages: an empty list would let the tenant run no DAG; leave it out to use the global list", prefix)
	}
	images, err := allowedValues(prefix+"images", entry.Images)
	if err != nil {
		return nil, err
	}
	if images, err = checkImagePatterns(prefix+"images", images); err != nil {
		return nil, err
	}
	return &ExecutionPolicy{
		fields: p.fields, priorityClasses: p.priorityClasses, serviceAccounts: p.serviceAccounts, images: p.images,
		deniedServiceAccounts: p.deniedServiceAccounts, deniedLabels: p.deniedLabels,
		tenant: tenant, tenantServiceAccounts: sas, tenantImages: images,
	}, nil
}

// HasTenants reports whether any per-tenant entry is configured, so a caller
// that must look tenant names up does so only then.
func (p *ExecutionPolicy) HasTenants() bool {
	return p != nil && p.tenants != nil
}

// TenantKeys returns the configured tenant entries' keys, "*" included.
func (p *ExecutionPolicy) TenantKeys() []string {
	if !p.HasTenants() {
		return nil
	}
	keys := make([]string, 0, len(p.tenants))
	for k := range p.tenants {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// ForTenant returns the policy for a task of the named tenant: the tenant's
// entry, else the "*" entry, else the global policy itself. It allocates
// nothing, so the dispatcher calls it per attempt.
func (p *ExecutionPolicy) ForTenant(tenant string) *ExecutionPolicy {
	if p == nil || p.tenants == nil {
		return p
	}
	if narrowed, ok := p.tenants[tenant]; ok {
		return narrowed
	}
	if narrowed, ok := p.tenants[ExecutionPolicyTenantFallback]; ok {
		return narrowed
	}
	return p
}

// parseAllowedImages returns the allowed image references and prefixes, nil
// for "any image" (an empty list or a lone "*").
func parseAllowedImages(configured []string) ([]string, error) {
	images, err := allowedValues("images", configured)
	if err != nil {
		return nil, err
	}
	return checkImagePatterns("images", images)
}

// checkImagePatterns refuses a "*" anywhere but last and reads a lone "*" as
// "any image" (nil).
func checkImagePatterns(key string, images []string) ([]string, error) {
	for _, img := range images {
		if strings.Contains(strings.TrimSuffix(img, "*"), "*") {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.%s: %q may use \"*\" only as its last character", key, img)
		}
	}
	if slices.Contains(images, "*") {
		return nil, nil
	}
	return images, nil
}

// DenyAllExecutionPolicy allows no governed field. It is the safe reading of a
// configuration that failed to parse.
func DenyAllExecutionPolicy() *ExecutionPolicy {
	return &ExecutionPolicy{fields: map[string]bool{}}
}

// parseAllowedFields returns the allowed field set, nil for "allow all". Only
// an unset list (nil) allows all; an explicitly empty one allows none, as
// "none" does and as an empty list does in Helm, so writing `fields: []` to
// lock placement down can never open it.
func parseAllowedFields(configured []string) (map[string]bool, error) {
	if configured == nil {
		return nil, nil //nolint:nilnil // nil is "every field allowed"
	}
	fields := trimAll(configured)
	if len(fields) == 0 {
		return map[string]bool{}, nil
	}
	if slices.Contains(fields, ExecutionPolicyAllFields) || slices.Contains(fields, ExecutionPolicyNoFields) {
		if len(fields) > 1 {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.fields: %q and %q must be the only entry (got %v)",
				ExecutionPolicyAllFields, ExecutionPolicyNoFields, configured)
		}
		if fields[0] == ExecutionPolicyAllFields {
			return nil, nil //nolint:nilnil // nil is "every field allowed"
		}
		return map[string]bool{}, nil
	}
	allowed := map[string]bool{}
	for _, f := range fields {
		if !slices.Contains(ExecutionPolicyFields, f) {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.fields: unknown field %q (allowed: %s, or %q, or %q)",
				f, strings.Join(ExecutionPolicyFields, ", "), ExecutionPolicyAllFields, ExecutionPolicyNoFields)
		}
		allowed[f] = true
	}
	return allowed, nil
}

// allowedValues trims a configured value list and refuses a blank entry. An
// empty list returns nil ("any value").
func allowedValues(key string, configured []string) ([]string, error) {
	values := trimAll(configured)
	for _, v := range values {
		if v == "" {
			return nil, fmt.Errorf("executor.defaults.execution_allowlist.%s: empty entry", key)
		}
	}
	if len(values) == 0 {
		return nil, nil
	}
	return values, nil
}

func trimAll(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		out = append(out, strings.TrimSpace(s))
	}
	return out
}

// setFields returns the governed fields e sets, in ExecutionPolicyFields order.
func setFields(e *Execution) []string {
	if e == nil {
		return nil
	}
	set := map[string]bool{
		"node_selector":                    len(e.NodeSelector) > 0,
		"tolerations":                      len(e.Tolerations) > 0,
		"affinity":                         len(e.Affinity) > 0,
		"topology_spread_constraints":      len(e.TopologySpreadConstraints) > 0,
		"priority_class_name":              e.PriorityClassName != "",
		"runtime_class_name":               e.RuntimeClassName != nil,
		"resource_claims":                  len(e.ResourceClaims) > 0,
		"termination_grace_period_seconds": e.TerminationGracePeriodSeconds != nil,
		"labels":                           len(e.Labels) > 0,
		"annotations":                      len(e.Annotations) > 0,
	}
	var out []string
	for _, f := range ExecutionPolicyFields {
		if set[f] {
			out = append(out, f)
		}
	}
	return out
}

// CheckTask returns why the task may not run under the policy, or nil.
func (p *ExecutionPolicy) CheckTask(t TaskSpec) error {
	if p == nil || t.Execution == nil {
		return nil
	}
	var errs []error
	if p.fields != nil {
		for _, f := range setFields(t.Execution) {
			if !p.fields[f] {
				errs = append(errs, fmt.Errorf("task %q sets execution.%s, which this cluster does not allow DAGs to set (executor.defaults.execution_allowlist.fields allows: %s)",
					t.TaskID, f, p.allowedFieldsText()))
			}
		}
	}
	if pc := t.Execution.PriorityClassName; pc != "" && p.priorityClasses != nil && !slices.Contains(p.priorityClasses, pc) {
		errs = append(errs, fmt.Errorf("task %q sets execution.priority_class_name %q, which is not in executor.defaults.execution_allowlist.priority_classes (%s)",
			t.TaskID, pc, strings.Join(p.priorityClasses, ", ")))
	}
	if sa := t.Execution.ServiceAccount; sa != "" && slices.Contains(p.deniedServiceAccounts, sa) {
		errs = append(errs, deniedServiceAccountError(t.TaskID, sa))
	} else if sa != "" && p.serviceAccounts != nil && !slices.Contains(p.serviceAccounts, sa) {
		errs = append(errs, fmt.Errorf("task %q sets execution.service_account %q, which is not in executor.defaults.execution_allowlist.service_accounts (%s)",
			t.TaskID, sa, strings.Join(p.serviceAccounts, ", ")))
	} else if err := p.checkTenantServiceAccount(sa); err != nil {
		errs = append(errs, fmt.Errorf("task %q sets execution.service_account: %w", t.TaskID, err))
	}
	errs = append(errs, p.deniedLabelErrors(t)...)
	return errors.Join(errs...)
}

// deniedServiceAccountError is the refusal of a task naming a denied account.
func deniedServiceAccountError(taskID, sa string) error {
	return fmt.Errorf("task %q sets execution.service_account %q, which is in executor.defaults.execution_allowlist.denied_service_accounts: it is an account of the control plane",
		taskID, sa)
}

// deniedLabelErrors returns a refusal for each declared label equal to a
// denied key=value pair, in key order.
func (p *ExecutionPolicy) deniedLabelErrors(t TaskSpec) []error {
	var errs []error
	keys := make([]string, 0, len(t.Execution.Labels))
	for k := range t.Execution.Labels {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if v, denied := p.deniedLabels[k]; denied && t.Execution.Labels[k] == v {
			errs = append(errs, fmt.Errorf("task %q sets execution.labels %s=%s, which is in executor.defaults.execution_allowlist.denied_labels: it selects the control plane",
				t.TaskID, k, v))
		}
	}
	return errs
}

// CheckLabels returns why labels from outside the DAG (an admission hook's
// change) may not be set under the policy: one refusal per denied key=value
// pair, in key order, or nil.
func (p *ExecutionPolicy) CheckLabels(labels map[string]string) error {
	if p == nil || len(p.deniedLabels) == 0 {
		return nil
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var errs []error
	for _, k := range keys {
		if v, denied := p.deniedLabels[k]; denied && labels[k] == v {
			errs = append(errs, fmt.Errorf("label %s=%s is in executor.defaults.execution_allowlist.denied_labels: it selects the control plane", k, v))
		}
	}
	return errors.Join(errs...)
}

// CheckServiceAccount returns why sa may not be used under the policy, or nil.
// It is the service account rule of CheckTask on its own, for a value that
// did not come from the DAG (an admission hook's change, ADR 0100 §4).
func (p *ExecutionPolicy) CheckServiceAccount(sa string) error {
	if p != nil && sa != "" && slices.Contains(p.deniedServiceAccounts, sa) {
		return fmt.Errorf("service account %q is in executor.defaults.execution_allowlist.denied_service_accounts: it is an account of the control plane", sa)
	}
	if p == nil || sa == "" {
		return nil
	}
	if p.serviceAccounts != nil && !slices.Contains(p.serviceAccounts, sa) {
		return fmt.Errorf("service account %q is not in executor.defaults.execution_allowlist.service_accounts (%s)",
			sa, strings.Join(p.serviceAccounts, ", "))
	}
	return p.checkTenantServiceAccount(sa)
}

// checkTenantServiceAccount applies a narrowed policy's tenant list.
func (p *ExecutionPolicy) checkTenantServiceAccount(sa string) error {
	if sa == "" || p.tenantServiceAccounts == nil || slices.Contains(p.tenantServiceAccounts, sa) {
		return nil
	}
	allowed := strings.Join(p.tenantServiceAccounts, ", ")
	if allowed == "" {
		allowed = ExecutionPolicyNoServiceAccounts
	}
	return fmt.Errorf("service account %q is not in executor.defaults.execution_allowlist.tenants.%s.service_accounts (%s)",
		sa, p.tenant, allowed)
}

// CheckPriorityClass returns why pc may not be used under the policy, or nil.
// Like CheckServiceAccount, it is for a value that did not come from the DAG.
func (p *ExecutionPolicy) CheckPriorityClass(pc string) error {
	if p == nil || pc == "" || p.priorityClasses == nil || slices.Contains(p.priorityClasses, pc) {
		return nil
	}
	return fmt.Errorf("priority class %q is not in executor.defaults.execution_allowlist.priority_classes (%s)",
		pc, strings.Join(p.priorityClasses, ", "))
}

// CheckSpec returns every refusal across the DAG's tasks, or nil.
func (p *ExecutionPolicy) CheckSpec(spec *DAGSpec) error {
	if p == nil || spec == nil {
		return nil
	}
	var errs []error
	if err := p.CheckImage(spec.Image); err != nil {
		errs = append(errs, err)
	}
	for _, t := range spec.Tasks {
		if err := p.CheckTask(t); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// CheckImage returns why the DAG image may not run under the policy, or nil.
// An empty image is not checked: it is refused elsewhere.
func (p *ExecutionPolicy) CheckImage(image string) error {
	if p == nil || image == "" {
		return nil
	}
	if p.images != nil && !imageAllowed(p.images, image) {
		return fmt.Errorf("image %q is not in executor.defaults.execution_allowlist.images (%s)",
			image, strings.Join(p.images, ", "))
	}
	if p.tenantImages != nil && !imageAllowed(p.tenantImages, image) {
		return fmt.Errorf("image %q is not in executor.defaults.execution_allowlist.tenants.%s.images (%s)",
			image, p.tenant, strings.Join(p.tenantImages, ", "))
	}
	return nil
}

// imageAllowed reports whether image matches an exact reference or a
// "*"-terminated prefix of the list.
func imageAllowed(list []string, image string) bool {
	for _, allowed := range list {
		if prefix, ok := strings.CutSuffix(allowed, "*"); ok {
			if ImagePrefixMatches(prefix, image) {
				return true
			}
		} else if image == allowed {
			return true
		}
	}
	return false
}

// ImagePrefixMatches reports whether image falls under the prefix of an
// allowlist entry ending in "*" (the prefix is the entry without it). The "*"
// stands for the rest of the path component it ends, plus a tag or digest, and
// for everything under that path when the prefix ends where the component
// does: "ghcr.io/acme*" admits "ghcr.io/acme/app" and "ghcr.io/acme-tools:1",
// not "ghcr.io/acme-evil/x". A prefix that ends in "/", ":" or "@", or the lone
// "*", admits everything after it, as before (#2827).
func ImagePrefixMatches(prefix, image string) bool {
	rest, ok := strings.CutPrefix(image, prefix)
	if !ok {
		return false
	}
	if prefix == "" || strings.HasSuffix(prefix, "/") || strings.HasSuffix(prefix, ":") || strings.HasSuffix(prefix, "@") {
		return true
	}
	return strings.HasPrefix(rest, "/") || !strings.Contains(rest, "/")
}

func (p *ExecutionPolicy) allowedFieldsText() string {
	var allowed []string
	for _, f := range ExecutionPolicyFields {
		if p.fields[f] {
			allowed = append(allowed, f)
		}
	}
	if len(allowed) == 0 {
		return "none"
	}
	return strings.Join(allowed, ", ")
}
