package cli

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestDeployRefusesASecondDeployFromTheSameFolder (#2819): two deploys from
// one project folder would share its dag.json and generated build files, so
// the second is refused while the first holds the folder, before it compiles
// or builds anything; once the first ends the folder is free again.
func TestDeployRefusesASecondDeployFromTheSameFolder(t *testing.T) {
	isolateCLIEnv(t)
	dir, builder, _ := deployFixture(t)
	release, err := lockDeployProject(dir)
	if err != nil {
		t.Fatalf("lockDeployProject: %v", err)
	}
	out, _, err := run(t, "deploy", dir, "--server", "http://127.0.0.1:1", "--token", "x", "--yes", "--builder", builder)
	if err == nil || !strings.Contains(err.Error(), "another dexaflow deploy is running from "+dir) {
		t.Fatalf("err = %v, want the second deploy refused\n%s", err, out)
	}
	if strings.Contains(out, "registry:") {
		t.Errorf("the refusal must come before the deploy settles anything:\n%s", out)
	}
	release()
	if again, rerr := lockDeployProject(dir); rerr != nil {
		t.Errorf("after the first deploy ends the folder is free: %v", rerr)
	} else {
		again()
	}
}

// TestDeployLockIsPerFolder: deploys from two folders do not wait on each
// other, and a folder reached through another spelling is the same folder.
func TestDeployLockIsPerFolder(t *testing.T) {
	isolateCLIEnv(t)
	a, b := t.TempDir(), t.TempDir()
	ra, err := lockDeployProject(a)
	if err != nil {
		t.Fatal(err)
	}
	defer ra()
	rb, err := lockDeployProject(b)
	if err != nil {
		t.Fatalf("another folder must not be locked: %v", err)
	}
	rb()
	if _, err := lockDeployProject(filepath.Join(a, ".", "")); err == nil {
		t.Error("the same folder spelled differently must be locked")
	}
}
