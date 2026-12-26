package cli

import (
	"strings"
	"testing"
)

// --force skips the content check, not the reuse: the registry already
// holds the image for the content label, so the deploy registers that image
// instead of building a new digest under a label that is already registered
// (#2823).
func TestDeployForceKeepsTheReuse(t *testing.T) {
	dir, reg := platformProjectWith(t, amd64AndArm64, "build:\n  platforms: [linux/amd64, linux/arm64]\n")
	builder, log := argvBuilder(t)
	fake := &deployServer{current: labelOf(t, dir)}
	out, _, err := deployDir(t, fake, dir, builder, "--force")
	if err != nil {
		t.Fatalf("deploy --force: %v\n%s", err, out)
	}
	if calls := argvLines(t, log); calls != nil {
		t.Errorf("--force built although the registry holds the image: %q", calls)
	}
	if fake.registers != 1 || !strings.Contains(out, reg.digest) {
		t.Errorf("registers=%d, want the registry's digest %s registered:\n%s", fake.registers, reg.digest, out)
	}
}

// --rebuild on content that is already the current version builds nothing,
// and the deploy says so instead of ignoring the flag (#2823).
func TestDeployRebuildOnCurrentContentSaysItBuildsNothing(t *testing.T) {
	dir, _ := platformProjectWith(t, amd64AndArm64, "build:\n  platforms: [linux/amd64]\n")
	builder, log := argvBuilder(t)
	fake := &deployServer{current: labelOf(t, dir)}
	out, errOut, err := deployDir(t, fake, dir, builder, "--rebuild")
	if err != nil {
		t.Fatalf("deploy --rebuild: %v\n%s", err, out)
	}
	if calls := argvLines(t, log); calls != nil || fake.registers != 0 {
		t.Errorf("builder calls %q, registers %d: want nothing built or registered", calls, fake.registers)
	}
	if !strings.Contains(errOut, "--rebuild builds nothing") || !strings.Contains(errOut, "--dag-version") {
		t.Errorf("stderr does not explain the ignored --rebuild:\n%s", errOut)
	}
}

// --skip-build builds nothing, so --rebuild cannot be honored: refused
// before anything runs (#2823).
func TestDeploySkipBuildRefusesRebuild(t *testing.T) {
	dir, _ := platformProjectWith(t, amd64AndArm64, "build:\n  platforms: [linux/amd64]\n")
	builder, _ := argvBuilder(t)
	fake := &deployServer{}
	_, _, err := deployDir(t, fake, dir, builder, "--skip-build", "--rebuild")
	if err == nil || !strings.Contains(err.Error(), "--skip-build") || !strings.Contains(err.Error(), "--rebuild") {
		t.Fatalf("deploy --skip-build --rebuild: err = %v, want a refusal naming both flags", err)
	}
	if fake.probes+fake.registers != 0 {
		t.Errorf("the refused deploy reached the server: probes %d, registers %d", fake.probes, fake.registers)
	}
}

// --builder and --no-source-mode do nothing under --skip-build: the deploy
// says so on stderr instead of dropping them in silence (#2823).
func TestDeploySkipBuildNotesTheFlagsItIgnores(t *testing.T) {
	for _, flag := range []string{"--builder", "--no-source-mode"} {
		t.Run(flag, func(t *testing.T) {
			dir, _ := platformProjectWith(t, amd64AndArm64, "build:\n  platforms: [linux/amd64]\n")
			builder, _ := argvBuilder(t)
			args := []string{"--skip-build"}
			if flag == "--no-source-mode" {
				args = append(args, flag)
			}
			out, errOut, err := deployDir(t, &deployServer{}, dir, builder, args...)
			if err != nil {
				t.Fatalf("deploy %v: %v\n%s", args, err, out)
			}
			if !strings.Contains(errOut, flag+" is not used with --skip-build") {
				t.Errorf("stderr does not name the ignored %s:\n%s", flag, errOut)
			}
		})
	}
}

// --skip-build reads the tag's digest once: the dry run and the register
// name the same image, so a tag moved in between cannot register a digest
// the dry run did not see (#2823).
func TestDeploySkipBuildReadsTheTagOnce(t *testing.T) {
	dir, reg := platformProjectWith(t, amd64AndArm64, "build:\n  platforms: [linux/amd64]\n")
	builder, _ := argvBuilder(t)
	fake := &deployServer{}
	out, _, err := deployDir(t, fake, dir, builder, "--skip-build")
	if err != nil {
		t.Fatalf("deploy --skip-build: %v\n%s", err, out)
	}
	tag := "team/etl:" + labelOf(t, dir)
	n := 0
	for _, r := range reg.readList() {
		if r == tag {
			n++
		}
	}
	if n != 1 {
		t.Errorf("the tag %s was read %d times (%v), want once", tag, n, reg.readList())
	}
	if fake.dryRuns != 1 || len(fake.dryRunImages) != 1 || !strings.Contains(fake.dryRunImages[0], reg.digest) {
		t.Errorf("dry runs %d of %v, want one of the registry's digest %s", fake.dryRuns, fake.dryRunImages, reg.digest)
	}
}
