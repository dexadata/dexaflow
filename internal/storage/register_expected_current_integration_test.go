//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestRegisterExpectedCurrentVersion (#2816): a register that names the
// version it expects to be current is refused when another register moved
// the current version since, so two deploys of one DAG cannot end with the
// slower one current; the same register sent again after its own commit
// (a retry) still succeeds.
func TestRegisterExpectedCurrentVersion(t *testing.T) {
	repo, _, ctx := openRepo(t)
	dagID := fmt.Sprintf("expected_current_%d", time.Now().UnixNano())
	register := func(version, task string, expected *string) (domain.DagRegistered, error) {
		spec := registerTxSpec(dagID, version, task, 3, false)
		hash, err := spec.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		return repo.RegisterDagVersionAs(ctx, "default", domain.DagRegistration{Spec: spec, SpecHash: hash, ExpectedCurrent: expected})
	}
	none, v1 := "", "v1"
	if _, err := register("v1", "a", &none); err != nil {
		t.Fatalf("first register expecting no current version: %v", err)
	}
	if _, err := register("v2", "b", &v1); err != nil {
		t.Fatalf("register expecting v1: %v", err)
	}
	// The slower pipeline read v1 too, and registers after v2 landed.
	_, err := register("v3", "c", &v1)
	var moved *domain.CurrentVersionMovedError
	if !errors.As(err, &moved) || !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("err = %v, want a CurrentVersionMovedError that is a conflict", err)
	}
	if moved.Current != "v2" || moved.Expected != "v1" {
		t.Errorf("moved = %+v, want current v2, expected v1", moved)
	}
	if got, cerr := repo.GetCurrentSpec(ctx, "default", dagID); cerr != nil || got.DagVersion != "v2" {
		t.Errorf("current = %q (%v), want v2 kept", got.DagVersion, cerr)
	}
	// A retry of v2 (same content, its answer lost) is not refused.
	if got, rerr := register("v2", "b", &v1); rerr != nil || got.Created {
		t.Errorf("retry of the current version: created %v, err %v; want an idempotent 200", got.Created, rerr)
	}
	// Expecting no current version on a DAG that has one is refused too.
	if _, nerr := register("v4", "d", &none); !errors.As(nerr, &moved) {
		t.Errorf("expecting none on a DAG with a current version: err = %v, want refused", nerr)
	}
	// No expectation keeps the old behavior: the register wins.
	if _, perr := register("v5", "e", nil); perr != nil {
		t.Errorf("register without an expectation: %v", perr)
	}
}
