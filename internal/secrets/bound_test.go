package secrets

import (
	"strings"
	"testing"
)

func connPassword(tenant, connID string) Binding {
	return Binding{Table: "connections", Column: "password", Tenant: tenant, Key: connID}
}

// A v2 ciphertext opens only for the row and column it was sealed for: moved
// to another row, column, table or tenant it fails (#2808).
func TestBoundCiphertextOpensOnlyForItsRow(t *testing.T) {
	c := mustAES(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	home := connPassword("t-1", "warehouse")
	ct, err := c.EncryptBound("hunter2", home)
	if err != nil {
		t.Fatal(err)
	}
	if !IsBound(ct) || !strings.HasPrefix(ct, BoundPrefix) {
		t.Errorf("ciphertext %q, want the v2 prefix", ct)
	}
	if got, err := c.DecryptBound(ct, home); err != nil || got != "hunter2" {
		t.Fatalf("own row: %q, %v", got, err)
	}
	for name, b := range map[string]Binding{
		"other row":    connPassword("t-1", "billing"),
		"other tenant": connPassword("t-2", "warehouse"),
		"other column": {Table: "connections", Column: "extra", Tenant: "t-1", Key: "warehouse"},
		"other table":  {Table: "variables", Column: "password", Tenant: "t-1", Key: "warehouse"},
	} {
		if _, err := c.DecryptBound(ct, b); err == nil {
			t.Errorf("%s: a moved v2 ciphertext opened", name)
		}
	}
	if _, err := c.Decrypt(ct); err == nil {
		t.Error("Decrypt opened a v2 ciphertext without its row")
	}
}

// The parts of a binding cannot be shifted into one another: "a" + "b:c"
// is not "a:b" + "c".
func TestBindingPartsAreUnambiguous(t *testing.T) {
	c := mustAES(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	ct, err := c.EncryptBound("s", Binding{Table: "connections", Column: "password", Tenant: "t", Key: "a\x00b"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DecryptBound(ct, Binding{Table: "connections", Column: "password", Tenant: "t\x00a", Key: "b"}); err == nil {
		t.Error("a binding with its separator moved opened the ciphertext")
	}
}

// A v1 ciphertext (no row bound) still opens for any row, so existing values
// keep working until they are rewritten.
func TestBoundReadAcceptsV1(t *testing.T) {
	c := mustAES(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	v1, err := c.Encrypt("hunter2")
	if err != nil {
		t.Fatal(err)
	}
	if IsBound(v1) {
		t.Errorf("v1 ciphertext %q reads as bound", v1)
	}
	if got, err := c.DecryptBound(v1, connPassword("t-1", "warehouse")); err != nil || got != "hunter2" {
		t.Errorf("v1 read = %q, %v", got, err)
	}
}

// Seal writes the configured format, and NeedsReseal says which stored
// values the boot sweep must rewrite toward it.
func TestSealFollowsTheFormat(t *testing.T) {
	c := mustAES(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	b := connPassword("t-1", "warehouse")
	v2, err := Seal(c, FormatV2, "x", b)
	if err != nil || !IsBound(v2) {
		t.Fatalf("v2 seal %q, %v", v2, err)
	}
	v1, err := Seal(c, FormatV1, "x", b)
	if err != nil || IsBound(v1) {
		t.Fatalf("v1 seal %q, %v", v1, err)
	}
	if NeedsReseal(v2, FormatV2) || !NeedsReseal(v1, FormatV2) || !NeedsReseal(v2, FormatV1) || NeedsReseal(v1, FormatV1) {
		t.Error("NeedsReseal does not compare the stored format with the configured one")
	}
	for in, want := range map[string]Format{"": FormatV2, "v2": FormatV2, "V1": FormatV1} {
		if got, err := ParseFormat(in); err != nil || got != want {
			t.Errorf("ParseFormat(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseFormat("v3"); err == nil {
		t.Error("ParseFormat accepted v3")
	}
}

// The fallback cipher seals bound values with the primary and reads them with
// any key, reporting a fallback hit as stale.
func TestFallbackBound(t *testing.T) {
	legacy := mustAES(t, "llllllllllllllllllllllllllllllll")
	primary := mustAES(t, "pppppppppppppppppppppppppppppppp")
	b := connPassword("t-1", "warehouse")
	old, err := legacy.EncryptBound("hunter2", b)
	if err != nil {
		t.Fatal(err)
	}
	c := WithFallback(primary, legacy)
	plain, stale, err := c.DecryptBoundStale(old, b)
	if err != nil || plain != "hunter2" || !stale {
		t.Fatalf("legacy bound read = %q stale %v, %v", plain, stale, err)
	}
	if _, _, merr := c.DecryptBoundStale(old, connPassword("t-2", "warehouse")); merr == nil {
		t.Error("the fallback opened a value moved to another tenant")
	}
	fresh, err := c.EncryptBound("hunter2", b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := primary.DecryptBound(fresh, b); err != nil {
		t.Errorf("a bound write did not use the primary: %v", err)
	}
	if _, idx := OpenWithBound([]Cipher{primary, legacy}, old, b); idx != 1 {
		t.Errorf("OpenWithBound index %d, want 1", idx)
	}
	if _, idx := OpenWithBound([]Cipher{primary, legacy}, old, connPassword("t-1", "other")); idx != -1 {
		t.Errorf("OpenWithBound opened a moved value at %d", idx)
	}
}
