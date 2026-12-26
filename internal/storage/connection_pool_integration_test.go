//go:build integration

package storage_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/dexadata/dexaflow/internal/domain"
)

// connectionPoolDAG is a DAG version whose stream reads the connection src,
// with its readers already in the connection's pool, as the register hands
// it to the repository.
func connectionPoolDAG(dagID, version, src string) domain.DAGSpec {
	task := func(role domain.StreamRole) domain.TaskSpec {
		return domain.TaskSpec{TaskID: "orders." + string(role), Type: domain.TaskTypeStream,
			Stream: &domain.TaskStream{Name: "orders", Role: role}}
	}
	dag := domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: version, Image: "img:" + version,
		Streams: map[string]domain.StreamSpec{"orders": {
			Source: domain.StreamSource{ConnID: src, Table: "orders"},
			Sink:   domain.StreamSink{ConnID: "lake", Path: "raw/orders"}}},
		Tasks: []domain.TaskSpec{task(domain.StreamRolePlan), task(domain.StreamRoleData), task(domain.StreamRoleCommit)}}
	dag.AssignConnectionPools()
	return dag
}

// The register creates the pool of every connection a new version reads,
// with ConnectionPoolSlots slots, in the same transaction (ADR 0128 item 4).
// It never changes a pool that exists, so an operator's limit stands; a dry
// run reports the pool and leaves nothing; zero slots creates none.
func TestRegisterCreatesConnectionPoolsIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	suffix := time.Now().UnixNano()
	src := fmt.Sprintf("pg_%d", suffix)
	pool := domain.ConnectionPoolName(src)
	t.Cleanup(func() { _ = repo.DeletePool(ctx, "default", pool) })
	register := func(t *testing.T, reg domain.DagRegistration) domain.DagRegistered {
		t.Helper()
		hash, err := reg.Spec.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		reg.SpecHash = hash
		got, err := repo.RegisterDagVersionAs(ctx, "default", reg)
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		return got
	}
	dagID := fmt.Sprintf("conn_pool_%d", suffix)

	dry := register(t, domain.DagRegistration{Spec: connectionPoolDAG(dagID, "v1", src), ConnectionPoolSlots: 4, DryRun: true})
	if !slices.Equal(dry.CreatedPools, []string{pool}) {
		t.Errorf("dry run CreatedPools = %v, want [%s]", dry.CreatedPools, pool)
	}
	if _, err := repo.GetPool(ctx, "default", pool); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("after a dry run GetPool err = %v, want ErrNotFound", err)
	}

	off := register(t, domain.DagRegistration{Spec: connectionPoolDAG(dagID+"_off", "v1", src)})
	if len(off.CreatedPools) != 0 {
		t.Errorf("CreatedPools without slots = %v, want none", off.CreatedPools)
	}
	if _, err := repo.GetPool(ctx, "default", pool); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("with zero slots GetPool err = %v, want ErrNotFound", err)
	}

	first := register(t, domain.DagRegistration{Spec: connectionPoolDAG(dagID, "v1", src), ConnectionPoolSlots: 4})
	if !first.Created || !slices.Equal(first.CreatedPools, []string{pool}) {
		t.Fatalf("register = %+v, want a new version that created %s", first, pool)
	}
	got, err := repo.GetPool(ctx, "default", pool)
	if err != nil || got.Slots != 4 || got.IsDefault {
		t.Fatalf("GetPool = %+v, %v; want 4 slots", got, err)
	}
	var audit struct {
		CreatedPools []string `json:"created_pools"`
	}
	if err := json.Unmarshal([]byte(latestAudit(t, repo, dagID, "dag.version.register").Extra), &audit); err != nil || !slices.Equal(audit.CreatedPools, []string{pool}) {
		t.Errorf("register audit created_pools = %v (%v), want [%s]", audit.CreatedPools, err, pool)
	}

	// The operator lowers the limit; the next version keeps it.
	if err := repo.SetPool(ctx, "default", domain.Pool{Name: pool, Slots: 2, Description: "prod replica"}); err != nil {
		t.Fatal(err)
	}
	second := register(t, domain.DagRegistration{Spec: connectionPoolDAG(dagID, "v2", src), ConnectionPoolSlots: 4})
	if !second.Created || len(second.CreatedPools) != 0 {
		t.Errorf("second register = %+v, want a new version and no pool created", second)
	}
	var quiet map[string]any
	if err := json.Unmarshal([]byte(latestAudit(t, repo, dagID, "dag.version.register").Extra), &quiet); err != nil {
		t.Fatal(err)
	}
	if _, ok := quiet["created_pools"]; ok {
		t.Errorf("second register audit = %v, want no created_pools", quiet)
	}
	if got, _ := repo.GetPool(ctx, "default", pool); got.Slots != 2 || got.Description != "prod replica" {
		t.Errorf("pool after the second register = %+v, want the operator's 2 slots kept", got)
	}
}

// A connection id at the schema's 250 character limit, with characters a
// hand made pool name would rarely hold, gets its pool created and found by
// name, scoped to the registering tenant.
func TestRegisterCreatesThePoolOfALongConnectionIDIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	head := "pg.ü-" + suffix + "_"
	src := head + strings.Repeat("x", 250-utf8.RuneCountInString(head))
	if n := utf8.RuneCountInString(src); n != 250 {
		t.Fatalf("test id has %d characters, want 250", n)
	}
	pool := domain.ConnectionPoolName(src)
	t.Cleanup(func() { _ = repo.DeletePool(context.Background(), "default", pool) })
	spec := connectionPoolDAG("conn_pool_long_"+suffix, "v1", src)
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	got, err := repo.RegisterDagVersionAs(ctx, "default", domain.DagRegistration{Spec: spec, SpecHash: hash, ConnectionPoolSlots: 2})
	if err != nil || !slices.Equal(got.CreatedPools, []string{pool}) {
		t.Fatalf("register = %+v, %v; want %s created", got, err, pool)
	}
	if p, err := repo.GetPool(ctx, "default", pool); err != nil || p.Slots != 2 {
		t.Fatalf("GetPool = %+v, %v", p, err)
	}
}
