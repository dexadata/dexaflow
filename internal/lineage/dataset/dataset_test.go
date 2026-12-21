package dataset

import (
	"strings"
	"testing"
)

func TestNameFollowsTheNamingConventions(t *testing.T) {
	rel := Relation{Database: "analytics", Schema: "mart", Name: "orders"}
	cases := []struct {
		name          string
		loc           Location
		rel           Relation
		wantNamespace string
		wantName      string
	}{
		{"postgres", Location{Adapter: "postgres", Host: "DB.Example.com", Port: 6432}, rel, "postgres://db.example.com:6432", "analytics.mart.orders"},
		{"postgres default port", Location{Adapter: "postgres", Host: "db"}, rel, "postgres://db:5432", "analytics.mart.orders"},
		{"postgresql alias", Location{Adapter: "postgresql", Host: "db"}, rel, "postgres://db:5432", "analytics.mart.orders"},
		{"postgres ipv6", Location{Adapter: "postgres", Host: "::1"}, rel, "postgres://[::1]:5432", "analytics.mart.orders"},
		{"redshift cluster endpoint", Location{Adapter: "redshift", Host: "examplecluster.abc123xyz789.us-west-2.redshift.amazonaws.com"}, rel, "redshift://examplecluster.us-west-2:5439", "analytics.mart.orders"},
		{"redshift other host", Location{Adapter: "redshift", Host: "proxy.internal", Port: 5440}, rel, "redshift://proxy.internal:5440", "analytics.mart.orders"},
		{"trino", Location{Adapter: "trino", Host: "trino", Port: 443}, rel, "trino://trino:443", "analytics.mart.orders"},
		{"mysql", Location{Adapter: "mysql", Host: "my"}, Relation{Schema: "shop", Name: "orders"}, "mysql://my:3306", "shop.orders"},
		{"snowflake", Location{Adapter: "snowflake", Account: "MyOrg-MyAccount"}, rel, "snowflake://myorg-myaccount", "analytics.mart.orders"},
		{"bigquery", Location{Adapter: "bigquery"}, Relation{Database: "my-project", Schema: "mart", Name: "orders"}, "bigquery", "my-project.mart.orders"},
		{"databricks", Location{Adapter: "databricks", Host: "dbc-1.cloud.databricks.com"}, rel, "databricks://dbc-1.cloud.databricks.com", "analytics.mart.orders"},
		{"duckdb", Location{Adapter: "duckdb", Path: "/data/dev.duckdb"}, rel, "duckdb:///data/dev.duckdb", "analytics.mart.orders"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ns, name, ok := Name(tc.loc, tc.rel)
			if !ok || ns != tc.wantNamespace || name != tc.wantName {
				t.Fatalf("Name = (%q, %q, %v), want (%q, %q, true)", ns, name, ok, tc.wantNamespace, tc.wantName)
			}
		})
	}
}

func TestNameRefusesWhatItCannotName(t *testing.T) {
	rel := Relation{Database: "analytics", Schema: "mart", Name: "orders"}
	cases := []struct {
		name string
		loc  Location
		rel  Relation
	}{
		{"unknown adapter", Location{Adapter: "oracle", Host: "o"}, rel},
		{"postgres without host", Location{Adapter: "postgres"}, rel},
		{"snowflake without account", Location{Adapter: "snowflake"}, rel},
		{"databricks without host", Location{Adapter: "databricks"}, rel},
		{"duckdb in memory", Location{Adapter: "duckdb"}, rel},
		{"no table", Location{Adapter: "bigquery"}, Relation{Database: "p", Schema: "d"}},
		{"no schema", Location{Adapter: "postgres", Host: "db"}, Relation{Database: "a", Name: "t"}},
		{"no database", Location{Adapter: "bigquery"}, Relation{Schema: "d", Name: "t"}},
		{"mysql without database", Location{Adapter: "mysql", Host: "my"}, Relation{Name: "t"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if ns, name, ok := Name(tc.loc, tc.rel); ok {
				t.Fatalf("Name = (%q, %q, true), want refused", ns, name)
			}
		})
	}
}

func TestTrimCutsEachListToTheBound(t *testing.T) {
	r := Report{Inputs: make([]Relation, MaxRelations+5), Outputs: make([]Relation, 3)}
	if !r.Trim() {
		t.Fatal("Trim reported no cut")
	}
	if len(r.Inputs) != MaxRelations || len(r.Outputs) != 3 {
		t.Fatalf("after Trim: %d inputs, %d outputs", len(r.Inputs), len(r.Outputs))
	}
	if r.Trim() {
		t.Fatal("a second Trim reported a cut")
	}
}

func TestCheckRefusesAnotherVersion(t *testing.T) {
	if err := (Report{Version: ReportVersion}).Check(); err != nil {
		t.Fatal(err)
	}
	err := (Report{Version: ReportVersion + 1}).Check()
	if err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("Check = %v", err)
	}
}
