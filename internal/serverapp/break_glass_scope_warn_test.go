package serverapp

import (
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

// TestBreakGlassScopeWarnings locks the #2690 boot warning: on a multi-tenant
// install, a bare break-glass address matches in every tenant, so boot names
// the entries that could be scoped as "tenant/address". A single-tenant
// install, and a list of scoped entries, stay silent.
func TestBreakGlassScopeWarnings(t *testing.T) {
	multi := func(oidc, iap []string) *config.ServerConfig {
		cfg := &config.ServerConfig{}
		cfg.Tenancy.Mode = domain.TenancyMulti
		cfg.Auth.OIDC.BreakGlassEmails = oidc
		cfg.Auth.IAP.BreakGlassEmails = iap
		return cfg
	}

	single := multi([]string{"ops@corp.example"}, nil)
	single.Tenancy.Mode = domain.TenancySingle
	if w := breakGlassScopeWarnings(single); len(w) != 0 {
		t.Errorf("single tenant warned: %+v", w)
	}
	if w := breakGlassScopeWarnings(multi([]string{"acme/ops@acme.example"}, nil)); len(w) != 0 {
		t.Errorf("scoped entries warned: %+v", w)
	}

	w := breakGlassScopeWarnings(multi([]string{"ops@corp.example", "acme/a@acme.example"}, []string{"iap-ops@corp.example"}))

	if len(w) != 2 {
		t.Fatalf("warnings = %d, want one per list with bare entries: %+v", len(w), w)
	}
	if w[0].Key != "auth.oidc.break_glass_emails" || w[1].Key != "auth.iap.break_glass_emails" {
		t.Errorf("keys = %q, %q", w[0].Key, w[1].Key)
	}
	for _, want := range []string{"ops@corp.example", "every tenant", "tenant/address"} {
		if !strings.Contains(w[0].Msg, want) {
			t.Errorf("the warning never mentions %q: %q", want, w[0].Msg)
		}
	}
	if strings.Contains(w[0].Msg, "a@acme.example") {
		t.Errorf("the warning names a scoped entry: %q", w[0].Msg)
	}
}
