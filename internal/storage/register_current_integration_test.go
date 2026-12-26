//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A register of content an older version holds creates nothing and says that
// version is not current, naming the current one; content that is current
// says so, and a new version is current.
func TestRegisterSaysWhetherTheContentIsCurrent(t *testing.T) {
	repo, _, ctx := openRepo(t)
	tenant := limitedTenant(ctx, t, repo, "current", domain.TenantLimitsUpdate{})
	register := func(version string) domain.DagRegistered {
		t.Helper()
		spec := domain.DAGSpec{
			SchemaVersion: "1.0", DagID: "etl", DagVersion: version, Image: "img:" + version,
			Tasks: []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypeBash, Entrypoint: "true"}},
		}
		hash, err := spec.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		got, err := repo.RegisterDagVersionAs(ctx, tenant, domain.DagRegistration{Spec: spec, SpecHash: hash})
		if err != nil {
			t.Fatalf("register %s: %v", version, err)
		}
		return got
	}

	if got := register("v1"); !got.Created || !got.Current || got.CurrentVersion != "v1" {
		t.Errorf("first version = %+v, want created and current v1", got)
	}
	register("v2")
	if got := register("v1"); got.Created || got.Current || got.CurrentVersion != "v2" {
		t.Errorf("older content = %+v, want not created, not current, current v2", got)
	}
	if got := register("v2"); got.Created || !got.Current || got.CurrentVersion != "v2" {
		t.Errorf("current content = %+v, want not created and current v2", got)
	}
}

// First registers of different DAGs racing at max_dags never overshoot it:
// exactly max_dags of them register, the rest are refused with the limit.
func TestConcurrentFirstRegistersStayWithinMaxDags(t *testing.T) {
	repo, _, ctx := openRepo(t)
	const limit2, writers = 2, 8
	tenant := limitedTenant(ctx, t, repo, "maxdags-race", domain.TenantLimitsUpdate{MaxDags: limit(limit2)})
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		ok      int
		refused int
		other   []error
	)
	start := make(chan struct{})
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			err := registerIn(ctx, t, repo, tenant, fmt.Sprintf("d%d", i), "v1", nil)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, domain.ErrLimitExceeded):
				refused++
			default:
				other = append(other, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if ok != limit2 || refused != writers-limit2 || len(other) != 0 {
		t.Errorf("registered %d, refused %d, other errors %v; want %d registered and %d refused", ok, refused, other, limit2, writers-limit2)
	}
}
