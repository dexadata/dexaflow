package auth

import "strings"

// BreakGlassEntry is one entry of a break-glass allowlist
// (auth.oidc.break_glass_emails, auth.iap.break_glass_emails): the address
// whose local password login stays on while single sign-on is on, and the
// tenant it is scoped to. An empty Tenant matches in every tenant.
type BreakGlassEntry struct {
	// Tenant is the tenant the entry admits the address in, or "" for every
	// tenant (the form an entry had before #2690).
	Tenant string
	// Email is the address, lowercased and trimmed.
	Email string
}

// ParseBreakGlassEntry reads one allowlist entry. "tenant/address" scopes the
// address to that tenant (#2690); a bare address keeps matching in every
// tenant, so an upgrade locks no break-glass admin out. A slash after the
// address's @ belongs to the address.
func ParseBreakGlassEntry(raw string) BreakGlassEntry {
	s := strings.TrimSpace(raw)
	slash := strings.IndexByte(s, '/')
	at := strings.IndexByte(s, '@')
	if slash > 0 && (at < 0 || slash < at) {
		return BreakGlassEntry{
			Tenant: strings.TrimSpace(s[:slash]),
			Email:  strings.ToLower(strings.TrimSpace(s[slash+1:])),
		}
	}
	return BreakGlassEntry{Email: strings.ToLower(s)}
}

// BreakGlassList is a parsed break-glass allowlist.
type BreakGlassList struct {
	entries []BreakGlassEntry
}

// NewBreakGlassList parses every entry of raw, skipping empty ones.
func NewBreakGlassList(raw []string) BreakGlassList {
	l := BreakGlassList{entries: make([]BreakGlassEntry, 0, len(raw))}
	for _, r := range raw {
		if e := ParseBreakGlassEntry(r); e.Email != "" {
			l.entries = append(l.entries, e)
		}
	}
	return l
}

// Allows reports whether email may use the password login of tenant: an
// entry for that tenant, or a bare entry, names it.
func (l BreakGlassList) Allows(tenant, email string) bool {
	email = strings.ToLower(strings.TrimSpace(email))
	for _, e := range l.entries {
		if e.Email == email && (e.Tenant == "" || e.Tenant == tenant) {
			return true
		}
	}
	return false
}

// Names reports whether an entry scoped to tenant itself names email; a bare
// entry does not count.
func (l BreakGlassList) Names(tenant, email string) bool {
	email = strings.ToLower(strings.TrimSpace(email))
	for _, e := range l.entries {
		if e.Tenant != "" && e.Tenant == tenant && e.Email == email {
			return true
		}
	}
	return false
}

// Lists reports whether email is on the list in any tenant.
func (l BreakGlassList) Lists(email string) bool {
	email = strings.ToLower(strings.TrimSpace(email))
	for _, e := range l.entries {
		if e.Email == email {
			return true
		}
	}
	return false
}

// Entries returns the parsed entries, in the configured order.
func (l BreakGlassList) Entries() []BreakGlassEntry { return l.entries }

// Unscoped returns the addresses of the bare entries, which match in every
// tenant.
func (l BreakGlassList) Unscoped() []string {
	var out []string
	for _, e := range l.entries {
		if e.Tenant == "" {
			out = append(out, e.Email)
		}
	}
	return out
}

// Len is the number of entries.
func (l BreakGlassList) Len() int { return len(l.entries) }
