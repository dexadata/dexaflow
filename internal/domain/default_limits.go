package domain

import (
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"
)

// DefaultLimits is the operator's default task limit (executor.defaults.limits_cpu
// and limits_memory, #537): the CPU and memory limit a task pod gets in a
// dimension where its resources set none. It closes the gap the L0 resource
// default (ADR 0023) leaves open: that default applies only to a task that
// declares no resources at all, so a task declaring requests alone, or any task
// on a cluster without the default, runs with no limit. A nil *DefaultLimits
// means none is configured and Apply is a no-op.
//
// It may also carry a default request below each limit (#3121): a dimension
// the task leaves entirely empty then reserves that request and may burst up
// to the limit, instead of Kubernetes setting the request to the limit.
type DefaultLimits struct {
	cpu    string
	memory string
	// requestCPU and requestMemory are the default requests, "" when unset.
	requestCPU    string
	requestMemory string
}

// TaskDefaultsConfig is executor.defaults.limits_* and requests_* as
// configured.
type TaskDefaultsConfig struct {
	LimitsCPU, LimitsMemory     string
	RequestsCPU, RequestsMemory string
}

// ParseTaskDefaults parses the default limits and the default requests below
// them. All empty means none (nil, nil). A default request needs a default
// limit in its dimension, at least as large: without one it would leave the
// task with no ceiling, and the API server refuses a request above its limit.
func ParseTaskDefaults(c TaskDefaultsConfig) (*DefaultLimits, error) {
	l, err := ParseDefaultLimits(c.LimitsCPU, c.LimitsMemory)
	if err != nil {
		return nil, err
	}
	for _, d := range []struct{ key, request, limit string }{
		{"executor.defaults.requests_cpu", c.RequestsCPU, c.LimitsCPU},
		{"executor.defaults.requests_memory", c.RequestsMemory, c.LimitsMemory},
	} {
		if d.request == "" {
			continue
		}
		q, err := resource.ParseQuantity(d.request)
		if err != nil {
			return nil, fmt.Errorf("%s %q is not a Kubernetes quantity: %w", d.key, d.request, err)
		}
		if q.Sign() <= 0 {
			return nil, fmt.Errorf("%s %q must be positive", d.key, d.request)
		}
		if d.limit == "" {
			return nil, fmt.Errorf("%s %q needs the default limit of the same dimension: a request alone leaves a task with no limit", d.key, d.request)
		}
		if !notAbove(d.request, d.limit) {
			return nil, fmt.Errorf("%s %q is above the default limit %q", d.key, d.request, d.limit)
		}
	}
	if l == nil {
		return nil, nil //nolint:nilnil // nothing configured is the no-op value
	}
	l.requestCPU, l.requestMemory = c.RequestsCPU, c.RequestsMemory
	return l, nil
}

// ParseDefaultLimits parses the configured default limits. Both empty means
// none (nil, nil). Either may be set alone; a set value must be a valid,
// positive Kubernetes quantity.
func ParseDefaultLimits(cpu, memory string) (*DefaultLimits, error) {
	if cpu == "" && memory == "" {
		return nil, nil //nolint:nilnil // no default limits is the shipped default, not an error; nil is the no-op value
	}
	for key, value := range map[string]string{"executor.defaults.limits_cpu": cpu, "executor.defaults.limits_memory": memory} {
		if value == "" {
			continue
		}
		q, err := resource.ParseQuantity(value)
		if err != nil {
			return nil, fmt.Errorf("%s %q is not a Kubernetes quantity: %w", key, value, err)
		}
		if q.Sign() <= 0 {
			return nil, fmt.Errorf("%s %q must be positive", key, value)
		}
	}
	return &DefaultLimits{cpu: cpu, memory: memory}, nil
}

// Apply returns r with every empty CPU or memory limit filled from the
// defaults. A declared limit is never changed, and a declared request is left
// as it is. Where the request of a filled dimension is empty too, it gets the
// default request when one is set (#3121); otherwise Kubernetes sets it to the
// limit, as it does for a LimitRange default. A filled limit is raised to the request of the same
// dimension when that is larger, because the API server rejects a request above
// its limit. r is not modified.
func (l *DefaultLimits) Apply(r Resources) Resources {
	if l == nil {
		return r
	}
	out := r
	limits := ResourceQuantity{}
	if r.Limits != nil {
		limits = *r.Limits
	}
	requests := ResourceQuantity{}
	if r.Requests != nil {
		requests = *r.Requests
	}
	if limits.CPU == "" && l.cpu != "" {
		if requests.CPU == "" {
			requests.CPU = l.requestCPU
		}
		limits.CPU = larger(l.cpu, requests.CPU)
	}
	if limits.Memory == "" && l.memory != "" {
		if requests.Memory == "" {
			requests.Memory = l.requestMemory
		}
		limits.Memory = larger(l.memory, requests.Memory)
	}
	if limits != (ResourceQuantity{}) {
		out.Limits = &limits
	}
	if requests != (ResourceQuantity{}) {
		out.Requests = &requests
	}
	return out
}

// notAbove reports whether quantity v is at most bound. An empty bound (no
// default limit in that dimension) or an unparsable value never excludes.
func notAbove(v, bound string) bool {
	if bound == "" || v == "" {
		return true
	}
	qv, errV := resource.ParseQuantity(v)
	qb, errB := resource.ParseQuantity(bound)
	if errV != nil || errB != nil {
		return true
	}
	return qv.Cmp(qb) <= 0
}
