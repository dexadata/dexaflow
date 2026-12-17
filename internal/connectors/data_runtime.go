package connectors

import "strings"

// dataRuntimeProviders are the Airflow provider packages the data variant of
// the runtime image (dexaflow-runtime:py3.11-data-*) installs, from
// runtime/data/requirements.in. TestDataRuntimeProvidersMatchTheImage keeps
// the two in step.
var dataRuntimeProviders = map[string]bool{
	"apache-airflow-providers-common-sql": true,
	"apache-airflow-providers-postgres":   true,
	"apache-airflow-providers-mysql":      true,
	"apache-airflow-providers-amazon":     true,
	"apache-airflow-providers-databricks": true,
	"apache-airflow-providers-snowflake":  true,
	"apache-airflow-providers-http":       true,
	"apache-airflow-providers-google":     true,
}

// runtimeRepositories are the last path segments of the published runtime
// image repositories, under the current name and the one before the rename.
var runtimeRepositories = map[string]bool{"dexaflow-runtime": true, "leoflow-runtime": true}

// IsDataRuntimeImage reports whether ref names the data variant of the
// published runtime image: a dexaflow-runtime (or leoflow-runtime) repository
// with a py<version>-data-<release> tag. A reference by digest alone says
// nothing about its variant and is not one.
func IsDataRuntimeImage(ref string) bool {
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	last := ref[strings.LastIndex(ref, "/")+1:]
	repo, tag, ok := strings.Cut(last, ":")
	if !ok || !runtimeRepositories[repo] {
		return false
	}
	return strings.HasPrefix(tag, "py") && strings.Contains(tag, "-data-")
}

// NotOnDataRuntime lists the connectors whose provider package the data
// runtime image does not install, in the order given; a connector the
// catalog does not know counts as not installed.
func NotOnDataRuntime(names []string) []string {
	var out []string
	for _, n := range names {
		pkgs, unknown := Resolve([]string{n})
		if len(unknown) > 0 || len(pkgs) == 0 {
			out = append(out, n)
			continue
		}
		for _, p := range pkgs {
			if !dataRuntimeProviders[p] {
				out = append(out, n)
				break
			}
		}
	}
	return out
}
