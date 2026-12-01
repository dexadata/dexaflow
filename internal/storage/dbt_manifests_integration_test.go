//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A manifest is stored with one version and group, read back by the current
// version or by label, replaced by a later push of the same version, and
// refused for a version the tenant does not have (#570).
func TestDbtManifestsAreStoredWithTheVersion(t *testing.T) {
	repo, _, ctx := openRepo(t)
	dagID := fmt.Sprintf("dbt_manifest_%d", time.Now().UnixNano())
	for _, v := range []string{"v1", "v2"} {
		spec := registerTxSpec(dagID, v, v, 2, false)
		h, err := spec.CanonicalHash()
		if err != nil {
			t.Fatal(err)
		}
		if _, rerr := repo.RegisterDagVersionAs(ctx, "default", domain.DagRegistration{Spec: spec, SpecHash: h}); rerr != nil {
			t.Fatalf("register %s: %v", v, rerr)
		}
	}
	put := func(version, group, sha string, body []byte) error {
		return repo.PutDbtManifest(ctx, "default", dagID, version, group,
			domain.DbtManifestInfo{SHA256: sha, SizeBytes: int64(len(body))}, body)
	}
	if err := put("v1", "", "aa", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := put("v2", "", "bb", []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := put("v2", "marts", "cc", []byte("three")); err != nil {
		t.Fatal(err)
	}
	if err := put("v2", "", "dd", []byte("four")); err != nil {
		t.Fatalf("a second push of the same version must replace its manifest: %v", err)
	}

	cur, err := repo.ListDbtManifests(ctx, "default", dagID, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(cur) != 2 || cur[0].Group != "" || cur[0].SHA256 != "dd" || cur[0].Version != "v2" || cur[1].Group != "marts" {
		t.Fatalf("current version's manifests = %+v", cur)
	}
	old, err := repo.ListDbtManifests(ctx, "default", dagID, "v1")
	if err != nil || len(old) != 1 || old[0].SHA256 != "aa" {
		t.Fatalf("v1 manifests = %+v %v", old, err)
	}
	body, err := repo.DbtManifestBody(ctx, "default", dagID, "v2", "marts")
	if err != nil || string(body) != "three" {
		t.Fatalf("v2 marts body = %q %v", body, err)
	}
	if _, err := repo.DbtManifestBody(ctx, "default", dagID, "v1", "marts"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("a group v1 does not have: %v, want not found", err)
	}
	if err := put("v3", "", "ee", []byte("x")); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("an unknown version: %v, want not found", err)
	}
	if err := repo.PutDbtManifest(ctx, "other-tenant-"+dagID, dagID, "v1", "", domain.DbtManifestInfo{SHA256: "ff"}, []byte("x")); err == nil {
		t.Error("another tenant stored a manifest on this tenant's DAG")
	}
}
