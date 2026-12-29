package connuri

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

// goldenConn is one connection as Airflow's Connection object holds it.
type goldenConn struct {
	ConnType *string `json:"conn_type"`
	Host     *string `json:"host"`
	Login    *string `json:"login"`
	Password *string `json:"password"`
	Schema   *string `json:"schema"`
	Port     *int    `json:"port"`
	Extra    *string `json:"extra"`
}

type goldenCase struct {
	Name      string     `json:"name"`
	Conn      goldenConn `json:"conn"`
	URI       string     `json:"uri"`
	FlatExtra bool       `json:"flat_extra"`
	Parsed    goldenConn `json:"parsed"`
	// DexaflowURI is Airflow's URI with a schema's `/` kept as written
	// (schemaPath); DexaflowParsed is what from_uri reads from it.
	DexaflowURI    string     `json:"dexaflow_uri"`
	DexaflowParsed goldenConn `json:"dexaflow_parsed"`
}

func loadConnURIGolden(t *testing.T) []goldenCase {
	t.Helper()
	raw, err := os.ReadFile("testdata/conn_uri_golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Cases []goldenCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Cases) < 30 {
		t.Fatalf("golden file has %d cases, want the full matrix", len(doc.Cases))
	}
	return doc.Cases
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func (g goldenConn) toFields() Fields {
	c := Fields{
		ConnType: str(g.ConnType), Host: str(g.Host), Login: str(g.Login),
		Password: str(g.Password), Schema: str(g.Schema), Extra: str(g.Extra),
	}
	if g.Port != nil {
		p := *g.Port
		c.Port = &p
	}
	return c
}

// sameExtra compares two extras as JSON values: Airflow writes a flat query
// extra with Python's json.dumps spacing, and only the value matters.
func sameExtra(t *testing.T, got, want string) bool {
	t.Helper()
	if got == want {
		return true
	}
	var g, w any
	if json.Unmarshal([]byte(got), &g) != nil || json.Unmarshal([]byte(want), &w) != nil {
		return false
	}
	return reflect.DeepEqual(g, w)
}

func assertSameConn(t *testing.T, got, want Fields) {
	t.Helper()
	if got.ConnType != want.ConnType || got.Host != want.Host || got.Login != want.Login ||
		got.Password != want.Password || got.Schema != want.Schema {
		t.Errorf("fields differ\n got: type=%q host=%q login=%q password=%q schema=%q\nwant: type=%q host=%q login=%q password=%q schema=%q",
			got.ConnType, got.Host, got.Login, got.Password, got.Schema,
			want.ConnType, want.Host, want.Login, want.Password, want.Schema)
	}
	if (got.Port == nil) != (want.Port == nil) || got.Port != nil && *got.Port != *want.Port {
		t.Errorf("port = %v, want %v", got.Port, want.Port)
	}
	if !sameExtra(t, got.Extra, want.Extra) {
		t.Errorf("extra = %q, want %q", got.Extra, want.Extra)
	}
}

// TestFormatMatchesAirflow holds the emitter to the bytes Airflow's
// own Connection.get_uri writes (testdata/conn_uri_golden.json, generated from
// the Task SDK the runtime image pins), with the one documented difference of
// schemaPath. A URI that differs is one Airflow's from_uri may read differently
// in the task: a webhook URL in the host used to come out as a port and
// surface as "conn_id isn't defined".
func TestFormatMatchesAirflow(t *testing.T) {
	for _, tc := range loadConnURIGolden(t) {
		t.Run(tc.Name, func(t *testing.T) {
			got := Format(tc.Conn.toFields())
			if tc.FlatExtra {
				// Airflow writes a flat extra as plain query parameters; the
				// emitter keeps __extra__. Both must read back the same.
				parsed, err := Parse("x", got)
				if err != nil {
					t.Fatalf("parsing our own %q: %v", got, err)
				}
				assertSameConn(t, parsed, tc.DexaflowParsed.toFields())
				return
			}
			if got != tc.DexaflowURI {
				t.Errorf("uri differs from Airflow's get_uri\n got: %s\nwant: %s", got, tc.DexaflowURI)
			}
		})
	}
}

// TestParseMatchesAirflow holds the parser to what Airflow's
// Connection.from_uri reads from the URI Airflow itself writes, the form a
// user exports as AIRFLOW_CONN_<ID> for Lite to seed.
func TestParseMatchesAirflow(t *testing.T) {
	for _, tc := range loadConnURIGolden(t) {
		t.Run(tc.Name, func(t *testing.T) {
			got, err := Parse("x", tc.URI)
			if err != nil {
				t.Fatalf("parsing Airflow's %q: %v", tc.URI, err)
			}
			assertSameConn(t, got, tc.Parsed.toFields())
			got, err = Parse("x", tc.DexaflowURI)
			if err != nil {
				t.Fatalf("parsing %q: %v", tc.DexaflowURI, err)
			}
			assertSameConn(t, got, tc.DexaflowParsed.toFields())
		})
	}
}

// TestConnectionURIRoundTripsWhereAirflowDoes is the property a task relies on:
// what the control plane stores is what the task reads. It holds for every
// golden case Airflow itself round-trips (Airflow lowercases a host and turns
// `-` in a conn_type into `_`, so those two cases are compared to Airflow's
// reading instead).
func TestRoundTripsWhereAirflowDoes(t *testing.T) {
	for _, tc := range loadConnURIGolden(t) {
		t.Run(tc.Name, func(t *testing.T) {
			c := tc.Conn.toFields()
			got, err := Parse("x", Format(c))
			if err != nil {
				t.Fatal(err)
			}
			assertSameConn(t, got, tc.DexaflowParsed.toFields())
		})
	}
}

// TestDeliveredURIReadsLikeAirflows is the property a task relies on, stated
// against Airflow instead of against our own reading: for every golden
// connection, what the Task SDK's from_uri reads from the URI Dexaflow
// delivers is what it reads from the URI Airflow itself writes. Where the
// bytes differ (a schema's `/` kept as written), no field may differ. An
// absolute sqlite or duckdb schema used to come back without its leading
// slash, so `conn.schema` named a relative file.
func TestDeliveredURIReadsLikeAirflows(t *testing.T) {
	for _, tc := range loadConnURIGolden(t) {
		t.Run(tc.Name, func(t *testing.T) {
			assertSameConn(t, tc.DexaflowParsed.toFields(), tc.Parsed.toFields())
			got, err := Parse("x", Format(tc.Conn.toFields()))
			if err != nil {
				t.Fatal(err)
			}
			assertSameConn(t, got, tc.Parsed.toFields())
		})
	}
}

// TestParseAcceptsJSON pins Airflow's JSON form of
// AIRFLOW_CONN_<ID> (accepted by Airflow since 2.3), which Lite used to refuse.
func TestParseAcceptsJSON(t *testing.T) {
	got, err := Parse("x", `{"conn_type":"http","host":"https://chat.example.com/v1/x?key=k&token=t","port":"8443","extra":{"a":"b"}}`)
	if err != nil {
		t.Fatal(err)
	}
	want := Fields{ConnType: "http", Host: "https://chat.example.com/v1/x?key=k&token=t", Port: ptrInt(8443), Extra: `{"a":"b"}`}
	assertSameConn(t, got, want)
	if _, err := Parse("x", `{"host":"h"}`); err == nil {
		t.Error("a JSON connection without conn_type must be refused")
	}
}

func ptrInt(n int) *int { return &n }
