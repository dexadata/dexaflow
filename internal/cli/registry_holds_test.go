package cli

import (
	"context"
	"errors"
	"testing"

	"github.com/dexadata/dexaflow/internal/build"
)

// fakePlatformRegistry holds one image: an index of platforms, or a single
// image of one platform.
type fakePlatformRegistry struct {
	manifest string
	platform string
}

func (f fakePlatformRegistry) Resolve(_ context.Context, image string) (build.Pinned, error) {
	if f.manifest == "" {
		return build.Pinned{}, errors.New("not found")
	}
	return build.Pinned{Ref: image, Manifest: []byte(f.manifest)}, nil
}

func (f fakePlatformRegistry) Platform(context.Context, string) (string, error) {
	return f.platform, nil
}

// registryHolds is true only for an image that serves every platform the
// deploy builds, so a reused image is never one missing an architecture.
func TestRegistryHoldsNeedsEveryPlatform(t *testing.T) {
	t.Parallel()
	index := `{"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"platform":{"os":"linux","architecture":"amd64"}}]}`
	single := `{"mediaType":"application/vnd.oci.image.manifest.v1+json"}`
	both := []string{"linux/amd64", "linux/arm64"}
	cases := []struct {
		name      string
		reg       fakePlatformRegistry
		platforms []string
		want      bool
	}{
		{"index with the platform", fakePlatformRegistry{manifest: index}, []string{"linux/amd64"}, true},
		{"index missing arm64", fakePlatformRegistry{manifest: index}, both, false},
		{"single image of the platform", fakePlatformRegistry{manifest: single, platform: "linux/amd64"}, []string{"linux/amd64"}, true},
		{"single image of another platform", fakePlatformRegistry{manifest: single, platform: "linux/amd64"}, []string{"linux/arm64"}, false},
		{"single image of unknown platform", fakePlatformRegistry{manifest: single}, []string{"linux/amd64"}, false},
		{"no image", fakePlatformRegistry{}, []string{"linux/amd64"}, false},
		{"no platform asked, so nothing is reused", fakePlatformRegistry{manifest: index}, nil, false},
	}
	for _, tc := range cases {
		if got := registryHolds(context.Background(), tc.reg, "r/etl:c-1", tc.platforms); got != tc.want {
			t.Errorf("%s: registryHolds = %v, want %v", tc.name, got, tc.want)
		}
	}
}
