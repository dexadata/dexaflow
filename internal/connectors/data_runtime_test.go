package connectors

import (
	"bufio"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The provider list is the data image's own: every apache-airflow-providers-*
// line of runtime/data/requirements.in, and nothing else.
func TestDataRuntimeProvidersMatchTheImage(t *testing.T) {
	f, err := os.Open(filepath.Join("..", "..", "runtime", "data", "requirements.in"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close() //nolint:errcheck // read only
	var inFile []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !strings.HasPrefix(line, "apache-airflow-providers-") {
			continue
		}
		name := line
		for _, sep := range []string{"==", ">=", "<=", "~=", "!=", ">", "<", "[", " ", ";"} {
			if i := strings.Index(name, sep); i >= 0 {
				name = name[:i]
			}
		}
		inFile = append(inFile, name)
	}
	inCode := make([]string, 0, len(dataRuntimeProviders))
	for p := range dataRuntimeProviders {
		inCode = append(inCode, p)
	}
	sort.Strings(inFile)
	sort.Strings(inCode)
	if strings.Join(inFile, ",") != strings.Join(inCode, ",") {
		t.Errorf("dataRuntimeProviders = %v; runtime/data/requirements.in has %v", inCode, inFile)
	}
}

func TestIsDataRuntimeImage(t *testing.T) {
	for ref, want := range map[string]bool{
		"ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.6.2@sha256:abc": true,
		"ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.6.2":            true,
		"ghcr.io/dexadata/leoflow-runtime:py3.11-data-v0.5.9@sha256:abc":  true,
		"registry.local:5000/mirror/dexaflow-runtime:py3.11-data-v0.6.2":  true,
		"ghcr.io/dexadata/dexaflow-runtime:py3.11-v0.6.2@sha256:abc":      false,
		"ghcr.io/dexadata/dexaflow-runtime@sha256:abc":                    false,
		"ghcr.io/acme/my-runtime:py3.11-data-v1":                          false,
		"registry.local:5000/dexaflow-runtime":                            false,
	} {
		if got := IsDataRuntimeImage(ref); got != want {
			t.Errorf("IsDataRuntimeImage(%q) = %v, want %v", ref, got, want)
		}
	}
}

func TestNotOnDataRuntime(t *testing.T) {
	got := NotOnDataRuntime([]string{"http", "postgres", "aws", "gcp", "slack", "nonsense"})
	if strings.Join(got, ",") != "slack,nonsense" {
		t.Errorf("NotOnDataRuntime = %v, want [slack nonsense]", got)
	}
}
