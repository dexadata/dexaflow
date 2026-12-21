package auth

import "testing"

// TestParseBreakGlassEntry locks the two forms of a break-glass entry
// (#2690): a bare address matches in every tenant, as before, and
// "tenant/address" matches only in that tenant. Addresses are compared
// lowercased and trimmed, as the password gate compares them.
func TestParseBreakGlassEntry(t *testing.T) {
	cases := []struct {
		in, tenant, email string
	}{
		{"admin@corp.example", "", "admin@corp.example"},
		{"  Admin@Corp.Example ", "", "admin@corp.example"},
		{"acme/admin@acme.example", "acme", "admin@acme.example"},
		{" acme / Admin@Acme.Example", "acme", "admin@acme.example"},
		// A slash after the @ is part of the address, not a tenant.
		{"odd@host/x", "", "odd@host/x"},
	}
	for _, c := range cases {
		e := ParseBreakGlassEntry(c.in)
		if e.Tenant != c.tenant || e.Email != c.email {
			t.Errorf("ParseBreakGlassEntry(%q) = %+v, want tenant %q email %q", c.in, e, c.tenant, c.email)
		}
	}
}

// TestBreakGlassListMatchesByTenant locks how the list answers: a bare entry
// admits its address in any tenant, a tenant entry only in its own tenant.
func TestBreakGlassListMatchesByTenant(t *testing.T) {
	l := NewBreakGlassList([]string{"ops@corp.example", "acme/admin@acme.example"})

	cases := []struct {
		tenant, email string
		want          bool
	}{
		{"default", "ops@corp.example", true},
		{"acme", "OPS@corp.example", true},
		{"acme", "admin@acme.example", true},
		{"default", "admin@acme.example", false},
		{"globex", "admin@acme.example", false},
		{"acme", "someone@acme.example", false},
	}
	for _, c := range cases {
		if got := l.Allows(c.tenant, c.email); got != c.want {
			t.Errorf("Allows(%q, %q) = %v, want %v", c.tenant, c.email, got, c.want)
		}
	}
	if !l.Lists("admin@acme.example") || l.Lists("nobody@x.example") {
		t.Error("Lists does not answer whether an address is on the list in any tenant")
	}
	if !l.Names("acme", "admin@acme.example") || l.Names("default", "ops@corp.example") {
		t.Error("Names does not answer only for entries scoped to the tenant")
	}
	if got := l.Unscoped(); len(got) != 1 || got[0] != "ops@corp.example" {
		t.Errorf("Unscoped = %v, want [ops@corp.example]", got)
	}
}
