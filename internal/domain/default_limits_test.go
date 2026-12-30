package domain

import (
	"reflect"
	"testing"
)

func TestParseDefaultLimits(t *testing.T) {
	t.Run("both empty means no default limits", func(t *testing.T) {
		l, err := ParseDefaultLimits("", "")
		if err != nil || l != nil {
			t.Fatalf("ParseDefaultLimits(\"\", \"\") = %v, %v; want nil, nil", l, err)
		}
	})
	t.Run("one dimension alone is allowed", func(t *testing.T) {
		l, err := ParseDefaultLimits("", "1Gi")
		if err != nil || l == nil {
			t.Fatalf("ParseDefaultLimits(\"\", \"1Gi\") = %v, %v; want limits, nil", l, err)
		}
	})
	for name, c := range map[string][2]string{
		"unparsable cpu":    {"lots", ""},
		"unparsable memory": {"", "1 gig"},
		"zero cpu":          {"0", ""},
		"negative memory":   {"", "-1Gi"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseDefaultLimits(c[0], c[1]); err == nil {
				t.Errorf("ParseDefaultLimits(%q, %q) accepted an invalid quantity", c[0], c[1])
			}
		})
	}
}

func TestDefaultLimitsApply(t *testing.T) {
	limits, err := ParseDefaultLimits("2", "4Gi")
	if err != nil {
		t.Fatal(err)
	}
	claims := []map[string]any{{"name": "gpu"}}
	cases := []struct {
		name string
		in   Resources
		want Resources
	}{
		{
			name: "no resources: limits only, requests left for Kubernetes to default",
			in:   Resources{},
			want: Resources{Limits: &ResourceQuantity{CPU: "2", Memory: "4Gi"}},
		},
		{
			name: "requests only: limits filled, requests kept",
			in:   Resources{Requests: &ResourceQuantity{CPU: "500m", Memory: "1Gi", EphemeralStorage: "1Gi"}},
			want: Resources{
				Requests: &ResourceQuantity{CPU: "500m", Memory: "1Gi", EphemeralStorage: "1Gi"},
				Limits:   &ResourceQuantity{CPU: "2", Memory: "4Gi"},
			},
		},
		{
			name: "a declared limit is never changed",
			in:   Resources{Limits: &ResourceQuantity{CPU: "8"}},
			want: Resources{Limits: &ResourceQuantity{CPU: "8", Memory: "4Gi"}},
		},
		{
			name: "a request above the default raises the filled limit to the request",
			in:   Resources{Requests: &ResourceQuantity{CPU: "4", Memory: "8Gi"}},
			want: Resources{
				Requests: &ResourceQuantity{CPU: "4", Memory: "8Gi"},
				Limits:   &ResourceQuantity{CPU: "4", Memory: "8Gi"},
			},
		},
		{
			name: "claims are carried over",
			in:   Resources{Claims: claims},
			want: Resources{Limits: &ResourceQuantity{CPU: "2", Memory: "4Gi"}, Claims: claims},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := limits.Apply(c.in)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("Apply(%+v) = %+v (limits %+v); want %+v (limits %+v)", c.in, got, got.Limits, c.want, c.want.Limits)
			}
		})
	}
}

// The task's resources come from the artifact, which is cached and shared by
// every attempt, so Apply must return a copy rather than write through.
func TestDefaultLimitsApplyDoesNotMutateInput(t *testing.T) {
	limits, err := ParseDefaultLimits("1", "1Gi")
	if err != nil {
		t.Fatal(err)
	}
	in := Resources{Limits: &ResourceQuantity{CPU: "3"}}
	_ = limits.Apply(in)
	if in.Limits.Memory != "" {
		t.Errorf("Apply wrote through to the input: %+v", in.Limits)
	}
}

func TestDefaultLimitsOnlyCPU(t *testing.T) {
	limits, err := ParseDefaultLimits("1", "")
	if err != nil {
		t.Fatal(err)
	}
	got := limits.Apply(Resources{})
	want := Resources{Limits: &ResourceQuantity{CPU: "1"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Apply = %+v; want %+v", got.Limits, want.Limits)
	}
}

func TestNilDefaultLimitsIsANoOp(t *testing.T) {
	var limits *DefaultLimits
	in := Resources{Requests: &ResourceQuantity{CPU: "1"}}
	if got := limits.Apply(in); !reflect.DeepEqual(got, in) {
		t.Errorf("nil Apply = %+v; want input unchanged", got)
	}
}

// TestDefaultRequestsBelowTheLimit (#3121): with a default request, a
// dimension the task leaves empty gets the default limit as its ceiling and
// the default request as its reservation (Burstable), instead of Kubernetes
// setting the request to the limit. A task's own request or limit wins, and a
// limit the task declares without a request keeps Kubernetes' request = limit.
func TestDefaultRequestsBelowTheLimit(t *testing.T) {
	d, err := ParseTaskDefaults(TaskDefaultsConfig{LimitsCPU: "2", LimitsMemory: "4Gi", RequestsCPU: "250m", RequestsMemory: "512Mi"})
	if err != nil {
		t.Fatal(err)
	}
	q := func(cpu, memory string) *ResourceQuantity { return &ResourceQuantity{CPU: cpu, Memory: memory} }
	cases := []struct {
		name               string
		in                 Resources
		wantReq, wantLimit *ResourceQuantity
	}{
		{"nothing declared", Resources{}, q("250m", "512Mi"), q("2", "4Gi")},
		{"own cpu request", Resources{Requests: q("100m", "")}, q("100m", "512Mi"), q("2", "4Gi")},
		{"own request above the default limit", Resources{Requests: q("3", "")}, q("3", "512Mi"), q("3", "4Gi")},
		{"own cpu limit only", Resources{Limits: q("1", "")}, q("", "512Mi"), q("1", "4Gi")},
	}
	for _, c := range cases {
		got := d.Apply(c.in)
		if *got.Requests != *c.wantReq || *got.Limits != *c.wantLimit {
			t.Errorf("%s: Apply = requests %+v limits %+v, want %+v %+v", c.name, *got.Requests, *got.Limits, *c.wantReq, *c.wantLimit)
		}
	}
}

// TestDefaultRequestsNeedALimit: a default request is refused without a
// default limit in its dimension (it would leave the task unbounded) and above
// that limit (the API server refuses a request above its limit).
func TestDefaultRequestsNeedALimit(t *testing.T) {
	for name, c := range map[string]TaskDefaultsConfig{
		"cpu request, no cpu limit": {LimitsMemory: "4Gi", RequestsCPU: "250m"},
		"memory request, no limits": {RequestsMemory: "512Mi"},
		"request above the limit":   {LimitsCPU: "1", RequestsCPU: "2"},
		"not a quantity":            {LimitsCPU: "2", RequestsCPU: "lots"},
		"zero request":              {LimitsCPU: "2", RequestsCPU: "0"},
	} {
		if _, err := ParseTaskDefaults(c); err == nil {
			t.Errorf("%s: ParseTaskDefaults accepted %+v", name, c)
		}
	}
	if d, err := ParseTaskDefaults(TaskDefaultsConfig{LimitsCPU: "2", RequestsCPU: "2"}); err != nil || d == nil {
		t.Errorf("request equal to the limit: %v", err)
	}
}
