package serverapp

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

const (
	allowlistImagesKey = "executor.defaults.execution_allowlist.images"
	deployRegistryKey  = "deploy.defaults.registry"
	deployAudienceKey  = "auth.trusted_issuer.deploy_audience"
)

// deployWarnings reports deploy settings that boot accepts but that refuse
// or admit more than they read as (#2827, #2830): an image allowlist prefix
// with no path boundary, a deploy registry the image allowlist refuses, and
// CI OIDC issuers under a deploy audience that refuses their tokens. The
// register is API side, so only a process that serves the API warns.
func deployWarnings(cfg *config.ServerConfig) []configWarning {
	al := cfg.Executor.Defaults.ExecutionAllowlist
	var out []configWarning
	for _, e := range unboundedImagePrefixes(al.Images) {
		out = append(out, unboundedPrefixWarning(allowlistImagesKey, e))
	}
	tenants := make([]string, 0, len(al.Tenants))
	for name := range al.Tenants {
		tenants = append(tenants, name)
	}
	sort.Strings(tenants)
	for _, name := range tenants {
		key := allowlistImagesKey + " (tenant " + name + ")"
		for _, e := range unboundedImagePrefixes(al.Tenants[name].Images) {
			out = append(out, unboundedPrefixWarning(key, e))
		}
	}
	if reg := strings.TrimSuffix(strings.TrimSpace(cfg.Deploy.Defaults.Registry), "/"); reg != "" && len(al.Images) > 0 && !registryAdmitted(al.Images, reg) {
		out = append(out, configWarning{
			Msg: fmt.Sprintf("deploy.defaults.registry %q is outside executor.defaults.execution_allowlist.images: every image a project without registry.url pushes there is refused at register. "+
				"Add %q to the image allowlist, or point deploy.defaults.registry at a repository it admits", reg, reg+"/*"),
			Key: deployRegistryKey, Value: reg, MissingKey: allowlistImagesKey,
		})
	}
	if d := cfg.Auth.TrustedIssuer.DeployAudience; d != "" && cfg.Auth.CIOIDC.Enabled() {
		out = append(out, configWarning{
			Msg: "auth.trusted_issuer.deploy_audience makes the trusted issuer the only way to deploy, so a token from auth.ci_oidc can never register a version: " +
				"every CI OIDC deploy is refused with 403 while /api/v2/deployDefaults still advertises the CI issuers. Unset one of them",
			Key: deployAudienceKey, Value: d,
		})
	}
	return out
}

// unboundedPrefixWarning is the warning about one prefix entry e of key.
func unboundedPrefixWarning(key, e string) configWarning {
	prefix := strings.TrimSuffix(e, "*")
	return configWarning{
		Msg: fmt.Sprintf("%s entry %q admits every repository whose name starts with %q, another repository such as %q included; "+
			"end it with /* (a path) or @* (the digests of one repository) to stop at a boundary; dexaflow deploy registers images by digest, so an entry ending in :* admits none of them", key, e, prefix, prefix+"-other"),
		Key: key, Value: e,
	}
}

// unboundedImagePrefixes lists the entries of an image allowlist that end in
// "*" without a path, tag or digest boundary before it: the "*" stops at the
// next "/" (domain.ImagePrefixMatches), but it still admits sibling
// repositories whose name starts the same. A lone "*" admits everything on
// purpose and is left out.
func unboundedImagePrefixes(images []string) []string {
	var out []string
	for _, e := range images {
		prefix, ok := strings.CutSuffix(strings.TrimSpace(e), "*")
		if !ok || prefix == "" || strings.HasSuffix(prefix, "/") || strings.HasSuffix(prefix, ":") || strings.HasSuffix(prefix, "@") {
			continue
		}
		if !slices.Contains(out, e) {
			out = append(out, e)
		}
	}
	return out
}

// registryAdmitted reports whether some image under the registry prefix reg
// can pass the allowlist: an entry that covers the whole prefix, or one that
// names a repository or a narrower prefix under it.
func registryAdmitted(images []string, reg string) bool {
	under := reg + "/"
	for _, e := range images {
		e = strings.TrimSpace(e)
		if prefix, ok := strings.CutSuffix(e, "*"); ok {
			if strings.HasPrefix(prefix, under) || (strings.HasPrefix(under, prefix) && domain.ImagePrefixMatches(prefix, under+"x")) {
				return true
			}
			continue
		}
		if strings.HasPrefix(e, under) {
			return true
		}
	}
	return false
}
