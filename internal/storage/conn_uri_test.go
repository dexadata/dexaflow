package storage

import (
	"net/url"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestAirflowConnURI(t *testing.T) {
	port := 5432
	got := airflowConnURI(domain.Connection{
		ConnID: "pg", ConnType: "postgres", Host: "db.internal",
		Login: "user", Password: "p@ss word", Port: &port, Schema: "analytics",
	})
	want := "postgres://user:p%40ss%20word@db.internal:5432/analytics"
	if got != want {
		t.Errorf("uri = %q, want %q", got, want)
	}
	// No port / no schema / no creds.
	if bare := airflowConnURI(domain.Connection{ConnID: "h", ConnType: "http", Host: "api.example.com"}); bare != "http://api.example.com" {
		t.Errorf("minimal uri = %q, want http://api.example.com", bare)
	}
	// Extra is carried under __extra__ so Airflow recovers it.
	got = airflowConnURI(domain.Connection{ConnID: "p", ConnType: "postgres", Host: "h", Extra: `{"sslmode":"require"}`})
	if !strings.Contains(got, "__extra__=") || !strings.Contains(got, "sslmode") {
		t.Errorf("uri = %q, want extra carried under __extra__", got)
	}
}

// TestAirflowConnURIGCP pins the google_cloud_platform contract: GCP carries no
// host/login/password — everything (incl. an inline service-account key) rides
// in Extra under __extra__. The service-account private_key contains embedded
// newlines (PEM), a real round-trip edge case; this asserts they survive intact.
func TestAirflowConnURIGCP(t *testing.T) {
	extra := `{"keyfile_dict":{"type":"service_account","client_email":"x@p.iam.gserviceaccount.com","private_key":"-----BEGIN PRIVATE KEY-----\nABC\nDEF\n-----END PRIVATE KEY-----\n","project_id":"p"},"project":"p"}`
	got := airflowConnURI(domain.Connection{ConnID: "google_cloud_default", ConnType: "google_cloud_platform", Extra: extra})

	// No host/login/password: an empty authority and an empty path, then the
	// query, which is what Airflow's get_uri writes (`google-cloud-platform:///?`).
	// The client_email's "@" is percent-encoded inside __extra__, so a literal
	// "@" must not appear. The scheme is hyphenated (`_` is illegal in a URI
	// scheme); Airflow reverses `-` to `_` in from_uri.
	const prefix = "google-cloud-platform:///?"
	if !strings.HasPrefix(got, prefix) {
		t.Fatalf("uri = %q, want %q prefix", got, prefix)
	}
	if strings.Contains(got, "@") {
		t.Errorf("uri = %q, should carry no userinfo (@) for GCP", got)
	}
	// The Extra (with the newline-bearing PEM private_key) round-trips exactly.
	q, err := url.ParseQuery(strings.TrimPrefix(got, prefix))
	if err != nil {
		t.Fatalf("parsing query: %v", err)
	}
	if q.Get("__extra__") != extra {
		t.Errorf("__extra__ = %q, want exact round-trip %q", q.Get("__extra__"), extra)
	}
}

// TestAirflowConnURIPasswordHardening pins the nastiest passwords through the
// real builder: a double-slash (`//`, the classic that breaks naive URI string
// concatenation), plus every URI-reserved char (@ : / ? # % + & = and a space).
// The contract: airflowConnURI percent-encodes them so the result is parseable
// and url.Parse (what the user-side Python connector mirrors) recovers the
// password byte-for-byte. A regression that hand-rolled the URI instead of using
// net/url would surface here.
func TestAirflowConnURIPasswordHardening(t *testing.T) {
	port := 5432
	for _, pw := range []string{
		"pa//ss",                   // double slash
		"a//b:c@d//e",              // double slash mixed with @ and :
		"//leading",                // leading double slash
		"trailing//",               // trailing double slash
		"p@ss/w0rd:!#$%+&=? ",      // the full reserved set incl. ? and a space
		"a%23b?c//d",               // a literal "%23" must NOT decode to '#'; plus ? and //
		"%2F%2F already-encoded//", // a literal %2F must NOT be double-decoded
	} {
		got := airflowConnURI(domain.Connection{
			ConnID: "c", ConnType: "postgres",
			Host: "h", Port: &port, Login: "u", Password: pw, Schema: "db",
		})
		parsed, err := url.Parse(got)
		if err != nil {
			t.Errorf("password %q → unparseable URI %q: %v", pw, got, err)
			continue
		}
		recovered, _ := parsed.User.Password()
		if recovered != pw {
			t.Errorf("password round-trip failed: built %q, recovered %q, want %q", got, recovered, pw)
		}
	}
}

// TestAirflowConnURIExtraWithURL pins that a full URL living in Extra (the common
// case: webhook endpoints, instance_url, api_host) survives the __extra__
// round-trip byte-for-byte — including the `//` after the scheme, `//` in the
// path, query params, and a fragment. A regression that re-encoded or split the
// Extra would corrupt the URL and the user-side hook would call the wrong
// endpoint. This complements the per-connector coverage (slack/salesforce/datadog
// all carry https:// URLs in Extra).
func TestAirflowConnURIExtraWithURL(t *testing.T) {
	extras := []string{
		`{"webhook":"https://hooks.example.com//team//channel/path?token=ab/cd+ef&x=1#frag"}`,
		`{"instance_url":"https://my.salesforce.com/","api_host":"http://10.0.0.1:8080//v2/"}`,
		`{"endpoint":"https://例え.example.com/パス//x"}`, // non-ASCII host + path
	}
	for _, extra := range extras {
		got := airflowConnURI(domain.Connection{ConnID: "c", ConnType: "http", Extra: extra})
		parsed, err := url.Parse(got)
		if err != nil {
			t.Errorf("extra %q → unparseable URI %q: %v", extra, got, err)
			continue
		}
		if recovered := parsed.Query().Get("__extra__"); recovered != extra {
			t.Errorf("Extra URL round-trip failed:\n built     %q\n recovered %q\n want      %q", got, recovered, extra)
		}
	}
}

// TestAirflowConnURISchemeUnderscoreNormalized pins the RFC 3986 fix: a conn_type
// with an underscore (google_ads, azure_data_lake, spark_sql, …) is NOT a legal
// URI scheme. Airflow rewrites `_`→`-` for the scheme (and reverses it in
// from_uri), so we must too — otherwise the built URI fails url.Parse with a host
// ("first path segment cannot contain colon") and Python's urllib reads an empty
// scheme. This asserts the scheme is hyphenated AND the result is parseable.
func TestAirflowConnURISchemeUnderscoreNormalized(t *testing.T) {
	for _, connType := range []string{"google_ads", "azure_data_lake", "spark_sql"} {
		port := 443
		got := airflowConnURI(domain.Connection{
			ConnID: "c", ConnType: connType,
			Host: "h.example.com", Port: &port, Login: "u", Password: "p",
		})
		wantScheme := strings.ReplaceAll(connType, "_", "-")
		parsed, err := url.Parse(got)
		if err != nil {
			t.Errorf("%s: url.Parse(%q) failed: %v", connType, got, err)
			continue
		}
		if parsed.Scheme != wantScheme {
			t.Errorf("%s: scheme = %q, want %q", connType, parsed.Scheme, wantScheme)
		}
	}
}

// TestAirflowConnURISQLitePath pins the sqlite contract: the Schema field
// carries the database file path and is percent-encoded whole, as Airflow's
// get_uri does, so an absolute path keeps its leading slash through from_uri
// (`sqlite:///%2Fvar...` reads back as `/var/...`). The older form
// `sqlite:///var/...` read back as the relative `var/...`.
func TestAirflowConnURISQLitePath(t *testing.T) {
	cases := []struct {
		name   string
		schema string
		want   string
	}{
		{
			name:   "absolute path with leading slash",
			schema: "/var/lib/leoflow/warehouse.db",
			want:   "sqlite:///%2Fvar%2Flib%2Fleoflow%2Fwarehouse.db",
		},
		{
			name:   "relative path without leading slash",
			schema: "var/lib/leoflow/warehouse.db",
			want:   "sqlite:///var%2Flib%2Fleoflow%2Fwarehouse.db",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := domain.Connection{ConnID: "sqlite_target", ConnType: "sqlite", Schema: tc.schema}
			got := airflowConnURI(c)
			if got != tc.want {
				t.Errorf("uri = %q, want %q", got, tc.want)
			}
			back, err := parseConnURI(c.ConnID, got)
			if err != nil || back.Schema != tc.schema {
				t.Errorf("schema read back = %q (err %v), want %q", back.Schema, err, tc.schema)
			}
		})
	}
}

// TestAirflowConnURICommonShapesUnchanged pins the bytes delivered for the
// connection shapes most installs use. Matching Airflow's get_uri changed the
// URI only where the old one was misread (a URL in the host, a slash in the
// host or schema, IPv6); a bash task that reads one of these raw must see
// exactly what it saw before.
func TestAirflowConnURICommonShapesUnchanged(t *testing.T) {
	port, https := 5432, 443
	for _, tc := range []struct {
		c    domain.Connection
		want string
	}{
		{domain.Connection{ConnType: "postgres", Host: "db.internal", Login: "app", Password: "s3cr3t", Port: &port, Schema: "analytics"},
			"postgres://app:s3cr3t@db.internal:5432/analytics"},
		{domain.Connection{ConnType: "postgres", Host: "db", Login: "u", Password: "p@ss:w/rd word", Port: &port, Schema: "app", Extra: `{"sslmode":"require"}`},
			"postgres://u:p%40ss%3Aw%2Frd%20word@db:5432/app?__extra__=%7B%22sslmode%22%3A%22require%22%7D"},
		{domain.Connection{ConnType: "mysql", Host: "mysql.local", Login: "u", Password: "p", Schema: "app"},
			"mysql://u:p@mysql.local/app"},
		{domain.Connection{ConnType: "http", Host: "api.example.com", Port: &https, Login: "etl", Password: "tok"},
			"http://etl:tok@api.example.com:443"},
		{domain.Connection{ConnType: "snowflake", Login: "u", Password: "p", Schema: "PUBLIC", Extra: `{"account":"xy12345"}`},
			"snowflake://u:p@/PUBLIC?__extra__=%7B%22account%22%3A%22xy12345%22%7D"},
		{domain.Connection{ConnType: "slack", Password: "https://hooks.slack.com/services/T/B/X"},
			"slack://:https%3A%2F%2Fhooks.slack.com%2Fservices%2FT%2FB%2FX@"},
	} {
		if got := airflowConnURI(tc.c); got != tc.want {
			t.Errorf("uri = %q, want %q", got, tc.want)
		}
	}
}

// TestAirflowConnURIWebhookHost is the reported bug: an http connection whose
// host is the whole webhook URL, the shape Cloud Composer and Airflow's own
// docs use for Google Chat, Slack and Teams. The Go URL builder left `:` and
// `&` raw, Airflow read the protocol as the host and the rest as a port, and
// the task saw "conn_id isn't defined".
func TestAirflowConnURIWebhookHost(t *testing.T) {
	const host = "https://chat.googleapis.com/v1/spaces/AAA/messages?key=k1&token=t1"
	got := airflowConnURI(domain.Connection{ConnID: "chat", ConnType: "http", Host: host})
	const want = "http://https://chat.googleapis.com%2Fv1%2Fspaces%2FAAA%2Fmessages%3Fkey%3Dk1%26token%3Dt1"
	if got != want {
		t.Fatalf("uri = %q, want Airflow's %q", got, want)
	}
	back, err := parseConnURI("chat", got)
	if err != nil || back.Host != host || back.Port != nil {
		t.Errorf("read back host=%q port=%v err=%v, want host %q and no port", back.Host, back.Port, err, host)
	}
}
