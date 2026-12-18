package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	dexaflow "github.com/dexadata/dexaflow"
	"github.com/dexadata/dexaflow/internal/setup"
	"gopkg.in/yaml.v3"
)

// fakeVolumes returns deps whose Docker holds exactly the named volumes.
func fakeVolumes(names ...string) context.Context {
	d := testDeps()
	held := map[string]bool{}
	for _, n := range names {
		held[n] = true
	}
	d.dockerVolumeExists = func(_ context.Context, name string) (bool, error) { return held[name], nil }
	return testCtx(d)
}

func embeddedCompose(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "docker-compose.yaml")
	if err := os.WriteFile(path, dexaflow.DevCompose(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestDockerPostgresServiceFollowsTheVolume: a new install and an 18 volume run
// the postgres service (PostgreSQL 18); a 16 volume from before 0.6.1 with no 18
// one keeps running 16 in postgres16 (#2570).
func TestDockerPostgresServiceFollowsTheVolume(t *testing.T) {
	compose := embeddedCompose(t)
	cases := []struct {
		name    string
		volumes []string
		want    string
	}{
		{"new install", nil, dockerPGService},
		{"16 volume only", []string{"p_leoflow_pgdata"}, dockerPG16Service},
		{"18 volume only", []string{"p_dexaflow_pgdata"}, dockerPGService},
		{"both volumes", []string{"p_leoflow_pgdata", "p_dexaflow_pgdata"}, dockerPGService},
		{"another install's 16 volume", []string{"q_leoflow_pgdata"}, dockerPGService},
	}
	for _, c := range cases {
		got, err := dockerPostgresService(fakeVolumes(c.volumes...), "p", compose, t.TempDir())
		if err != nil || got != c.want {
			t.Errorf("%s: %q, %v; want %q", c.name, got, err, c.want)
		}
	}
}

// TestDockerPostgresServiceWithAnOperatorCompose: a compose that does not
// declare postgres16 (an operator's own file) runs postgres, whatever volumes
// exist, as before 0.6.1.
func TestDockerPostgresServiceWithAnOperatorCompose(t *testing.T) {
	compose := filepath.Join(t.TempDir(), "compose.yaml")
	if err := os.WriteFile(compose, []byte("services:\n  postgres:\n    image: postgres:latest\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := dockerPostgresService(fakeVolumes("p_leoflow_pgdata"), "p", compose, t.TempDir())
	if err != nil || got != dockerPGService {
		t.Errorf("%q, %v; want %q", got, err, dockerPGService)
	}
}

// TestDockerPostgresServiceRefusesWhenDockerCannotAnswer: not knowing which
// volume exists must not start the wrong major.
func TestDockerPostgresServiceRefusesWhenDockerCannotAnswer(t *testing.T) {
	d := testDeps()
	d.dockerVolumeExists = func(context.Context, string) (bool, error) { return false, errors.New("daemon gone") }
	if _, err := dockerPostgresService(testCtx(d), "p", embeddedCompose(t), t.TempDir()); err == nil {
		t.Fatal("want the Docker error, got nil")
	}
}

// TestEmbeddedComposeKeepsTheLegacyServiceOutOfAPlainUp: the 16 service sits
// behind its profile, so `docker compose up` starts 18 alone, and keeps the 16
// volume at the path the 16 image reads.
func TestEmbeddedComposeKeepsTheLegacyServiceOutOfAPlainUp(t *testing.T) {
	var doc struct {
		Services map[string]struct {
			Image    string   `yaml:"image"`
			Profiles []string `yaml:"profiles"`
			Volumes  []string `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(dexaflow.DevCompose(), &doc); err != nil {
		t.Fatal(err)
	}
	pg, legacy := doc.Services[dockerPGService], doc.Services[dockerPG16Service]
	if pg.Image != "postgres:"+setup.PostgresMajorDefault || len(pg.Profiles) != 0 || len(pg.Volumes) != 1 || pg.Volumes[0] != dockerPGVolume+":/var/lib/postgresql" {
		t.Errorf("postgres service = %+v", pg)
	}
	if legacy.Image != "postgres:"+setup.PostgresMajor16 || len(legacy.Profiles) != 1 || legacy.Profiles[0] != dockerPG16Profile ||
		len(legacy.Volumes) != 1 || legacy.Volumes[0] != dockerPG16Volume+":/var/lib/postgresql/data" {
		t.Errorf("postgres16 service = %+v", legacy)
	}
}

// TestEmbeddedComposePublishesPostgresOnLoopback: the embedded compose has a
// fixed Postgres user and password and a Redis without one, so every service
// publishes its port on 127.0.0.1 only, never on every interface.
func TestEmbeddedComposePublishesPostgresOnLoopback(t *testing.T) {
	var doc struct {
		Services map[string]struct {
			Image string   `yaml:"image"`
			Ports []string `yaml:"ports"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(dexaflow.DevCompose(), &doc); err != nil {
		t.Fatal(err)
	}
	seen := 0
	for name, svc := range doc.Services {
		if strings.HasPrefix(svc.Image, "postgres") {
			seen++
			if len(svc.Ports) == 0 {
				t.Errorf("%s publishes no port", name)
			}
		}
		for _, p := range svc.Ports {
			if !strings.HasPrefix(p, "127.0.0.1:") {
				t.Errorf("%s publishes %q; want a 127.0.0.1 host address", name, p)
			}
		}
	}
	if seen < 2 {
		t.Errorf("found %d Postgres services; want postgres and postgres16", seen)
	}
}
