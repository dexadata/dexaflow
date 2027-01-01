package api

import (
	"regexp"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	yaml "go.yaml.in/yaml/v3"
)

// TestServiceRoutesAreDocumented keeps docs/api/openapi.yaml in step with the
// operator service API: every route registerService mounts is a path and
// method of the spec, under the serviceToken scheme and nothing else. Those
// routes are a stable surface from 1.0.0 (ADR 0133), and the break check only
// sees what the spec lists.
func TestServiceRoutesAreDocumented(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	registerService(r, Dependencies{Issuers: IssuerDeps{
		ServiceToken: testServiceToken, ServiceTenants: &fakeServiceStore{}, ServiceUsage: &fakeUsageReader{},
	}})
	type operation struct {
		Security []map[string][]string `yaml:"security"`
	}
	var doc struct {
		Paths map[string]map[string]yaml.Node `yaml:"paths"`
	}
	if err := yaml.Unmarshal(openAPISpec, &doc); err != nil {
		t.Fatalf("parsing the embedded spec: %v", err)
	}
	param := regexp.MustCompile(`:([A-Za-z_]+)`)
	served := 0
	for _, rt := range r.Routes() {
		if !strings.HasPrefix(rt.Path, "/api/v2/service/") {
			continue
		}
		served++
		path := param.ReplaceAllString(rt.Path, "{$1}")
		node, ok := doc.Paths[path][strings.ToLower(rt.Method)]
		if !ok {
			t.Errorf("%s %s is served but not in docs/api/openapi.yaml", rt.Method, path)
			continue
		}
		var op operation
		if err := node.Decode(&op); err != nil {
			t.Fatalf("%s %s: %v", rt.Method, path, err)
		}
		if len(op.Security) != 1 || len(op.Security[0]) != 1 || op.Security[0]["serviceToken"] == nil {
			t.Errorf("%s %s: security = %v, want only serviceToken", rt.Method, path, op.Security)
		}
	}
	if served != 6 {
		t.Errorf("registerService mounted %d routes, want 6: update this test and the spec together", served)
	}
	for path, ops := range doc.Paths {
		if !strings.HasPrefix(path, "/api/v2/service/") {
			continue
		}
		for method := range ops {
			if method == "parameters" {
				continue
			}
			found := false
			for _, rt := range r.Routes() {
				if param.ReplaceAllString(rt.Path, "{$1}") == path && strings.EqualFold(rt.Method, method) {
					found = true
				}
			}
			if !found {
				t.Errorf("the spec lists %s %s, which registerService does not serve", strings.ToUpper(method), path)
			}
		}
	}
}
