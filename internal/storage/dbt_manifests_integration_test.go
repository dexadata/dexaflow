//go:build integration

package storage_test

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A manifest is stored with one version and group, read back by the current
// version or by label, accepted again unchanged but never replaced (a version
// is immutable), and refused for a version the tenant does not have (#570).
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
	if err := put("v2", "", "dd", []byte("four")); err != nil {
		t.Fatal(err)
	}
	if err := put("v2", "marts", "cc", []byte("three")); err != nil {
		t.Fatal(err)
	}
	if err := put("v2", "", "dd", []byte("four")); err != nil {
		t.Fatalf("pushing the same manifest again must be accepted: %v", err)
	}
	if err := put("v2", "", "bb", []byte("two")); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("a different manifest for a stored version: %v, want conflict", err)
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

// The same manifest pushed with several versions is stored once, and the file
// goes with the last version that refers to it: deleting the DAG leaves no
// blob behind (#570).
func TestDbtManifestBlobsAreSharedAndReleased(t *testing.T) {
	repo, _, ctx := openRepo(t)
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	dagID := fmt.Sprintf("dbt_blob_%d", time.Now().UnixNano())
	sha := fmt.Sprintf("%064x", time.Now().UnixNano())
	for _, v := range []string{"v1", "v2", "v3"} {
		spec := registerTxSpec(dagID, v, v, 2, false)
		h, herr := spec.CanonicalHash()
		if herr != nil {
			t.Fatal(herr)
		}
		if _, rerr := repo.RegisterDagVersionAs(ctx, "default", domain.DagRegistration{Spec: spec, SpecHash: h}); rerr != nil {
			t.Fatalf("register %s: %v", v, rerr)
		}
		if perr := repo.PutDbtManifest(ctx, "default", dagID, v, "", domain.DbtManifestInfo{SHA256: sha, SizeBytes: 3}, []byte("one")); perr != nil {
			t.Fatalf("put %s: %v", v, perr)
		}
	}
	blobs := func() int {
		var n int
		if qerr := pool.QueryRow(ctx, `SELECT count(*) FROM dbt_manifest_blobs WHERE sha256 = $1`, sha).Scan(&n); qerr != nil {
			t.Fatal(qerr)
		}
		return n
	}
	if n := blobs(); n != 1 {
		t.Fatalf("three versions with the same manifest stored %d blobs, want 1", n)
	}
	if body, berr := repo.DbtManifestBody(ctx, "default", dagID, "v2", ""); berr != nil || string(body) != "one" {
		t.Fatalf("v2 body = %q %v", body, berr)
	}
	if derr := repo.DeleteDag(ctx, "default", dagID); derr != nil {
		t.Fatal(derr)
	}
	if n := blobs(); n != 0 {
		t.Errorf("deleting the DAG left %d blobs", n)
	}
}
