package domain

import "testing"

// TestBakedFileAllowed pins what one allow_baked_files entry acknowledges: the
// exact path the warning prints, after cleaning, and nothing else (#1063).
func TestBakedFileAllowed(t *testing.T) {
	for _, tc := range []struct {
		entry, rel string
		want       bool
	}{
		{".env", ".env", true},
		{"./.env", ".env", true},
		{" .env ", ".env", true},
		{".aws/", ".aws", true},
		{"dbt/profiles.yml", "dbt/profiles.yml", true},
		{"dbt/../.env", ".env", true},
		{".env", "dbt/.env", false},
		{"dbt/.env", ".env", false},
		{"secrets", "secrets/.env.prod", false},
		{"secrets/.env.prod", "secrets", false},
		{".ENV", ".env", false},
		{"", ".env", false},
		{".", ".env", false},
	} {
		cfg := &DexaflowConfig{AllowBakedFiles: []string{tc.entry}}
		if got := cfg.BakedFileAllowed(tc.rel); got != tc.want {
			t.Errorf("entry %q, path %q: allowed = %v, want %v", tc.entry, tc.rel, got, tc.want)
		}
	}
	var nilCfg *DexaflowConfig
	if nilCfg.BakedFileAllowed(".env") {
		t.Error("a nil config allowed a path")
	}
}

// TestValidateAllowBakedFiles refuses an entry that could never match a warned
// path, so a typo or a glob is not taken for an acknowledgement.
func TestValidateAllowBakedFiles(t *testing.T) {
	for _, tc := range []struct {
		entry string
		ok    bool
	}{
		{".env", true},
		{"dbt/profiles.yml", true},
		{"./.aws/", true},
		{"**/.env", false},
		{"*.env", false},
		{".env?", false},
		{"[.]env", false},
		{`dbt\profiles.yml`, false},
		{".env\n*", false},
		{"/etc/passwd", false},
		{"../.env", false},
		{"..", false},
		{"", false},
		{".", false},
	} {
		err := (&DexaflowConfig{AllowBakedFiles: []string{tc.entry}}).ValidateAllowBakedFiles()
		if (err == nil) != tc.ok {
			t.Errorf("entry %q: err = %v, want ok %v", tc.entry, err, tc.ok)
		}
	}
}
