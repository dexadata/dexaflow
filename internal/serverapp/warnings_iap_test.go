package serverapp

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

func TestIAPWarnings(t *testing.T) {
	safe := config.AuthSection{Provider: config.AuthProviderIAP, IAP: config.IAPSection{
		RequireAssertion: true, BreakGlassEmails: []string{"rescue@corp.example"}, DefaultRole: "viewer",
	}}
	if w := iapWarnings(safe); len(w) != 0 {
		t.Fatalf("safe IAP config warned: %+v", w)
	}
	if w := iapWarnings(config.AuthSection{Provider: config.AuthProviderOIDC}); len(w) != 0 {
		t.Fatalf("non-IAP config warned: %+v", w)
	}
	for key, mutate := range map[string]func(*config.IAPSection){
		"auth.iap.require_assertion":  func(s *config.IAPSection) { s.RequireAssertion = false },
		"auth.iap.break_glass_emails": func(s *config.IAPSection) { s.BreakGlassEmails = nil },
		"auth.iap.default_role":       func(s *config.IAPSection) { s.DefaultRole = "" },
	} {
		c := safe
		mutate(&c.IAP)
		w := iapWarnings(c)
		if len(w) != 1 || w[0].Key != key {
			t.Errorf("%s: warnings = %+v, want exactly one for that key", key, w)
		}
	}
}
