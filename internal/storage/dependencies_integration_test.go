//go:build integration

package storage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestCrossDagDependenciesIntegration (#2344): the store lists the external
// waits and triggers of the current versions, and nothing else.
func TestCrossDagDependenciesIntegration(t *testing.T) {
	_, repo, _, _, ctx := openExecPG(t)
	n := time.Now().UnixNano()
	a, b := fmt.Sprintf("deps_a_%d", n), fmt.Sprintf("deps_b_%d", n)
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: b, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{{TaskID: "load", Type: domain.TaskTypeBash, Entrypoint: "true"}}})
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: a, DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{
			{TaskID: "wait", Type: domain.TaskTypeExternalWait, ExternalWait: &domain.ExternalWaitSpec{ExternalDagID: b}},
			{TaskID: "kick", Type: domain.TaskTypeTriggerDagRun, TriggerDagRun: &domain.TriggerDagRunSpec{TriggerDagID: b}},
			{TaskID: "plain", Type: domain.TaskTypeBash, Entrypoint: "true"},
		}})
	deps, err := repo.CrossDagDependencies(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]domain.CrossDagDependency{}
	for _, d := range deps {
		if d.DagID == a {
			got[d.TaskID] = d
		}
	}
	if len(got) != 2 || got["wait"].Type != domain.TaskTypeExternalWait || got["wait"].OtherDagID != b ||
		got["kick"].Type != domain.TaskTypeTriggerDagRun || got["kick"].OtherDagID != b {
		t.Errorf("dependencies of %s = %+v", a, got)
	}
	// A new version without them drops them.
	registerValid(t, ctx, repo, domain.DAGSpec{SchemaVersion: "1.0", DagID: a, DagVersion: "v2", Image: "img:v1",
		Tasks: []domain.TaskSpec{{TaskID: "plain", Type: domain.TaskTypeBash, Entrypoint: "true"}}})
	deps, err = repo.CrossDagDependencies(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range deps {
		if d.DagID == a {
			t.Errorf("an old version's dependency is still listed: %+v", d)
		}
	}
	if _, err := repo.CrossDagDependencies(ctx, "no_such_tenant"); err == nil {
		t.Error("an unknown tenant was answered")
	}
}
