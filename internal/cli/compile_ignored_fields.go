package cli

import (
	"io"
	"path/filepath"
	"strings"

	"github.com/dexadata/dexaflow/internal/domain"
)

// dockerfileShadow is what warnShadowedByDockerfile needs to know about a
// build: whether the project ships its own Dockerfile (own) and its name, the
// project's config file (dexaflow.yaml, or a legacy leoflow.yaml), and where
// base_image came from (defaultsProvenance.baseImageSource).
type dockerfileShadow struct {
	own             bool
	dockerfile      string
	configFile      string
	baseImageSource string
}

// shadowedByDockerfile lists the fields the project's config file declares
// that only the generated Dockerfile applies: base_image, dependencies,
// connectors, system_packages and include_paths entries other than ".". A
// project Dockerfile is used as-is (ADR 0003), so none of them reaches the
// image it builds. A base_image the workspace, a target or the cluster filled
// in is not the project's own declaration, so it is not listed.
func shadowedByDockerfile(cfg *domain.DexaflowConfig, s dockerfileShadow) []string {
	var fields []string
	if cfg.BaseImage != "" && s.baseImageSource == s.configFile {
		fields = append(fields, "base_image")
	}
	if len(cfg.Dependencies) > 0 {
		fields = append(fields, "dependencies")
	}
	if len(cfg.Connectors) > 0 {
		fields = append(fields, "connectors")
	}
	if len(cfg.SystemPackages) > 0 {
		fields = append(fields, "system_packages")
	}
	for _, p := range cfg.IncludePaths {
		if q := strings.TrimSpace(p); q != "" && filepath.Clean(q) != "." {
			fields = append(fields, "include_paths")
			break
		}
	}
	return fields
}

// warnShadowedByDockerfile tells the author that the project Dockerfile
// replaces the generated one, so the fields of the config file only the
// generated one applies are ignored, and names them. Nothing is printed for a
// generated Dockerfile, nor when the project declares none of them.
func warnShadowedByDockerfile(w io.Writer, s dockerfileShadow, cfg *domain.DexaflowConfig) {
	if !s.own {
		return
	}
	fields := shadowedByDockerfile(cfg, s)
	if len(fields) == 0 {
		return
	}
	verb, pronoun := "are", "them"
	if len(fields) == 1 {
		verb, pronoun = "is", "it"
	}
	name := filepath.Base(s.configFile)
	termf(w, "warning: the project builds from its own Dockerfile (%s), so %s in %s %s ignored: "+
		"only the generated Dockerfile applies %s. Install %s in your Dockerfile, or remove the Dockerfile to build from "+
		"%s (a project Dockerfile is the escape hatch of ADR 0003)\n",
		s.dockerfile, strings.Join(fields, ", "), name, verb, pronoun, pronoun, name)
}
