package config

import (
	"reflect"
	"strings"
	"testing"
)

// testRuntimeImage is a runtime image pinned by a well-formed sha256 digest.
var testRuntimeImage = "ghcr.io/dexadata/runtime:0.5.3@sha256:" + strings.Repeat("0123456789abcdef", 4)

// execution.source_mode (ADR 0067 §3): off by default; on, it needs a runtime
// image pinned by digest.

func TestSourceModeDefaultsOff(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if !reflect.DeepEqual(c.Execution.SourceMode, SourceModeSection{PreviousImages: []string{}}) {
		t.Errorf("execution.source_mode default = %+v, want off with no image", c.Execution.SourceMode)
	}
	if got := c.Execution.SourceMode.RuntimeImage(); got != "" {
		t.Errorf("RuntimeImage() = %q, want empty when off", got)
	}
}

func TestSourceModeEnvBinds(t *testing.T) {
	t.Setenv("DEXAFLOW_EXECUTION_SOURCE_MODE_ENABLED", "true")
	t.Setenv("DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE", testRuntimeImage)
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	want := SourceModeSection{Enabled: true, Image: testRuntimeImage, PreviousImages: []string{}}
	if !reflect.DeepEqual(c.Execution.SourceMode, want) {
		t.Errorf("execution.source_mode = %+v, want %+v from env", c.Execution.SourceMode, want)
	}
}

// The legacy LEOFLOW_ names still bind (ADR 0067 §3), and the DEXAFLOW_ name
// wins when both are set.
func TestSourceModeLegacyEnvBinds(t *testing.T) {
	t.Setenv("LEOFLOW_EXECUTION_SOURCE_MODE_ENABLED", "true")
	t.Setenv("LEOFLOW_EXECUTION_SOURCE_MODE_IMAGE", testRuntimeImage)
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	want := SourceModeSection{Enabled: true, Image: testRuntimeImage, PreviousImages: []string{}}
	if !reflect.DeepEqual(c.Execution.SourceMode, want) {
		t.Errorf("execution.source_mode = %+v, want %+v from LEOFLOW_ env", c.Execution.SourceMode, want)
	}

	t.Setenv("DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE", testRuntimeImage+"x")
	c, err = LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if c.Execution.SourceMode.Image != testRuntimeImage+"x" {
		t.Errorf("image = %q, want the DEXAFLOW_ value to win over LEOFLOW_", c.Execution.SourceMode.Image)
	}
}

// previous_images binds from a comma-separated env value, and only reaches
// the dispatcher while source mode is on.
func TestSourceModePreviousImagesEnvBinds(t *testing.T) {
	old1 := "ghcr.io/dexadata/runtime:0.5.2@sha256:" + strings.Repeat("1", 64)
	old2 := "ghcr.io/dexadata/runtime:0.5.1@sha256:" + strings.Repeat("2", 64)
	t.Setenv("DEXAFLOW_EXECUTION_SOURCE_MODE_ENABLED", "true")
	t.Setenv("DEXAFLOW_EXECUTION_SOURCE_MODE_IMAGE", testRuntimeImage)
	t.Setenv("DEXAFLOW_EXECUTION_SOURCE_MODE_PREVIOUS_IMAGES", old1+","+old2)
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if got, want := c.Execution.SourceMode.PreviousRuntimeImages(), []string{old1, old2}; !reflect.DeepEqual(got, want) {
		t.Errorf("PreviousRuntimeImages() = %q, want %q", got, want)
	}
	off := c.Execution.SourceMode
	off.Enabled = false
	if got := off.PreviousRuntimeImages(); got != nil {
		t.Errorf("PreviousRuntimeImages() off = %q, want nil", got)
	}
}

func TestSourceModeRuntimeImage(t *testing.T) {
	if got := (SourceModeSection{Enabled: true, Image: testRuntimeImage}).RuntimeImage(); got != testRuntimeImage {
		t.Errorf("RuntimeImage() on = %q, want the image", got)
	}
	if got := (SourceModeSection{Enabled: false, Image: testRuntimeImage}).RuntimeImage(); got != "" {
		t.Errorf("RuntimeImage() off = %q, want empty", got)
	}
}

func TestValidateSourceMode(t *testing.T) {
	cases := map[string]struct {
		mode    SourceModeSection
		wantErr string
	}{
		"off":                     {SourceModeSection{}, ""},
		"off with any image":      {SourceModeSection{Image: "rt:latest"}, ""},
		"on with a digest":        {SourceModeSection{Enabled: true, Image: testRuntimeImage}, ""},
		"on without image":        {SourceModeSection{Enabled: true}, "execution.source_mode.image is required"},
		"on with a tag only":      {SourceModeSection{Enabled: true, Image: "ghcr.io/dexadata/runtime:0.5.3"}, "pinned by digest"},
		"on with a short digest":  {SourceModeSection{Enabled: true, Image: "ghcr.io/dexadata/runtime@sha256:abc"}, "pinned by digest"},
		"on with an empty digest": {SourceModeSection{Enabled: true, Image: "ghcr.io/dexadata/runtime@sha256:"}, "pinned by digest"},
		"on with a trailing tag":  {SourceModeSection{Enabled: true, Image: testRuntimeImage + ":latest"}, "pinned by digest"},
		"previous pinned": {SourceModeSection{Enabled: true, Image: testRuntimeImage,
			PreviousImages: []string{"ghcr.io/dexadata/runtime:0.5.2@sha256:" + strings.Repeat("1", 64)}}, ""},
		"previous by tag": {SourceModeSection{Enabled: true, Image: testRuntimeImage,
			PreviousImages: []string{"ghcr.io/dexadata/runtime:0.5.2"}}, "previous_images must be pinned by digest"},
		"previous with a space": {SourceModeSection{Enabled: true, Image: testRuntimeImage,
			PreviousImages: []string{" ghcr.io/dexadata/runtime@sha256:" + strings.Repeat("1", 64)}}, "previous_images must be pinned by digest"},
		"previous by tag, off": {SourceModeSection{PreviousImages: []string{"rt:old"}}, ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := validWarmConfig()
			c.Execution.SourceMode = tc.mode
			err := c.Validate()
			switch {
			case tc.wantErr == "" && err != nil:
				t.Errorf("Validate() = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Errorf("Validate() = %v, want an error mentioning %q", err, tc.wantErr)
			}
		})
	}
}
