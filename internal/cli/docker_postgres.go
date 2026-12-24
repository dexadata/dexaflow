package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// The Docker datastore's compose services and volumes (#2570). A new install
// runs PostgreSQL 18 in the postgres service, on the dexaflow_pgdata volume. An
// install whose data is in the leoflow_pgdata volume from before 0.6.1 holds
// PostgreSQL 16 data, which does not start on 18, so it keeps running in the
// postgres16 service until its owner upgrades it.
const (
	dockerPGService     = "postgres"
	dockerPG16Service   = "postgres16"
	dockerPGVolume      = "dexaflow_pgdata"
	dockerPG16Volume    = "leoflow_pgdata"
	dockerPG16Profile   = "pg16"
	dockerPG16Retention = "▸ the Docker datastore runs PostgreSQL 16 (volume %s, from before 0.6.1); `dexaflow local postgres upgrade` moves it to 18\n"
)

// dockerPostgresService returns the compose service that holds this install's
// Docker datastore: postgres16 when the compose declares it, the 16 volume
// exists and the 18 one does not (or an upgrade to 18 is still in progress);
// postgres otherwise. A compose without the
// postgres16 service (an operator's own file) runs postgres, as it always did.
func dockerPostgresService(ctx context.Context, project, composeFile, devDir string) (string, error) {
	if !composeDeclaresService(composeFile, dockerPG16Service) {
		return dockerPGService, nil
	}
	exists := depsFrom(ctx).dockerVolumeExists
	// An upgrade in progress (#2571) may have left a partial 18 volume: 16
	// stays the datastore until the upgrade verified the 18 copy.
	if !dockerUpgradeInProgress(devDir) {
		has18, err := exists(ctx, project+"_"+dockerPGVolume)
		if err != nil {
			return "", err
		}
		if has18 {
			return dockerPGService, nil
		}
	}
	has16, err := exists(ctx, project+"_"+dockerPG16Volume)
	if err != nil {
		return "", err
	}
	if has16 {
		return dockerPG16Service, nil
	}
	return dockerPGService, nil
}

// composeDeclaresService reports whether the compose file declares service. A
// file that cannot be read or parsed declares nothing; compose itself reports it.
func composeDeclaresService(composeFile, service string) bool {
	b, err := os.ReadFile(composeFile) //nolint:gosec // the operator's or the managed compose file
	if err != nil {
		return false
	}
	var doc struct {
		Services map[string]any `yaml:"services"`
	}
	if yaml.Unmarshal(b, &doc) != nil {
		return false
	}
	_, ok := doc.Services[service]
	return ok
}

// hostDockerVolumeExists reports whether a Docker volume named name exists. An
// exact-name `volume ls` prints nothing when it is absent and fails only when
// Docker itself does. Commands reach it as cliDeps.dockerVolumeExists.
func hostDockerVolumeExists(ctx context.Context, name string) (bool, error) {
	out, err := exec.CommandContext(ctx, "docker", "volume", "ls", "-q", "--filter", "name=^"+name+"$").Output() //nolint:gosec // fixed args, derived volume name
	if err != nil {
		return false, fmt.Errorf("asking Docker whether volume %s exists: %w", name, err)
	}
	return strings.TrimSpace(string(out)) != "", nil
}

// releaseLegacyPostgres stops the container a binary from before 0.6.1 started
// for the postgres service: it ran PostgreSQL 16 on the same host port the
// postgres16 service now needs. Lite leaves the Docker datastore up across
// runs, so after an upgrade that container is often still running. Without an
// 18 volume, the postgres service can hold no other data, and the stop keeps
// the container and its volume. Best effort: a stop that fails surfaces as the
// port conflict on the next step.
func releaseLegacyPostgres(ctx context.Context, composeFile string, out io.Writer) {
	c := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile, "stop", dockerPGService) //nolint:gosec // fixed args, managed compose path
	c.Env = composeEnv()
	c.Stdout, c.Stderr = out, out
	_ = c.Run() //nolint:errcheck // best effort, see above
}

// bringUpDockerPostgres starts this install's Docker datastore service and
// returns its name.
func bringUpDockerPostgres(ctx context.Context, cmd *cobra.Command, o devOptions) (string, error) {
	service, err := dockerPostgresService(ctx, devProjectName(), o.composeFile, liteDevDir())
	if err != nil {
		return "", err
	}
	if service == dockerPG16Service {
		devPrintf(cmd.OutOrStdout(), dockerPG16Retention, devProjectName()+"_"+dockerPG16Volume)
		releaseLegacyPostgres(ctx, o.composeFile, io.Discard)
	}
	return service, devComposeUp(ctx, cmd, o, service)
}
