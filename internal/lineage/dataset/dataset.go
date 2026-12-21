// Package dataset is the dataset reference model of OpenLineage emission (ADR
// 0059 A3, A5): where a warehouse lives, the relations a task read and wrote,
// and the one function that turns them into OpenLineage dataset namespaces and
// names. It needs only the standard library, so the agent can build a report
// without linking the emitter.
package dataset

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// XComKey is the reserved XCom key a task's dataset report is stored under,
// next to "_extra_links": the agent pushes it, the emitter reads it when the
// run settles.
const XComKey = "_lineage"

// ReportVersion is the shape of Report this package writes and reads.
const ReportVersion = 1

// MaxRelations bounds each list of a report, as ADR 0059 bounds the datasets
// of one task: a larger dbt group still reports, cut to this many.
const MaxRelations = 1000

// Location is where the relations of a report live: the warehouse a task
// reached, without any credential. Adapter is the dbt adapter type
// (postgres, snowflake, bigquery, ...).
type Location struct {
	Adapter string `json:"adapter"`
	Host    string `json:"host,omitempty"`
	Port    int    `json:"port,omitempty"`
	// Account is a Snowflake account identifier.
	Account string `json:"account,omitempty"`
	// Path is a DuckDB database file.
	Path string `json:"path,omitempty"`
}

// Relation is one table or view, in the warehouse's own parts: database (the
// catalog on Trino and Databricks, the project on BigQuery), schema (the
// dataset on BigQuery) and name.
type Relation struct {
	Database string `json:"database,omitempty"`
	Schema   string `json:"schema,omitempty"`
	Name     string `json:"name"`
}

// Report is what one try of a task read and wrote.
type Report struct {
	Version  int        `json:"version"`
	Location Location   `json:"location"`
	Inputs   []Relation `json:"inputs"`
	Outputs  []Relation `json:"outputs"`
}

// Name returns the OpenLineage dataset namespace and name of rel at loc,
// following the OpenLineage naming conventions. ok is false when the adapter
// is not one this function knows, or a part it needs is missing: a dataset
// that cannot be named the way catalogs name it is left out rather than sent
// under a name no catalog will match.
func Name(loc Location, rel Relation) (namespace, name string, ok bool) {
	namer, known := namers[strings.ToLower(loc.Adapter)]
	if !known || rel.Name == "" {
		return "", "", false
	}
	loc.Host = strings.ToLower(strings.TrimSuffix(loc.Host, "."))
	return namer(loc, rel)
}

type namer func(loc Location, rel Relation) (namespace, name string, ok bool)

// namers holds one naming rule per dbt adapter type.
var namers = map[string]namer{
	"postgres":   hostNamer("postgres", 5432, nil),
	"postgresql": hostNamer("postgres", 5432, nil),
	"redshift":   hostNamer("redshift", 5439, redshiftCluster),
	"trino":      hostNamer("trino", 8080, nil),
	"mysql":      mysqlName,
	"snowflake": func(loc Location, rel Relation) (string, string, bool) {
		account := strings.ToLower(strings.TrimSpace(loc.Account))
		return "snowflake://" + account, threePart(rel), account != "" && full(rel)
	},
	// The specification writes the namespace "bigquery://"; every emitter in
	// use (the Airflow provider, openlineage-dbt) writes "bigquery", and
	// catalogs match what they receive.
	"bigquery": func(_ Location, rel Relation) (string, string, bool) {
		return "bigquery", threePart(rel), full(rel)
	},
	"databricks": func(loc Location, rel Relation) (string, string, bool) {
		return "databricks://" + loc.Host, threePart(rel), loc.Host != "" && full(rel)
	},
	"duckdb": func(loc Location, rel Relation) (string, string, bool) {
		return "duckdb://" + loc.Path, threePart(rel), loc.Path != "" && full(rel)
	},
}

// hostNamer names a relation of a warehouse reached at a host and port, as
// scheme://host:port and database.schema.table. hostPart, when set, turns
// the host into the part the conventions want.
func hostNamer(scheme string, defaultPort int, hostPart func(string) string) namer {
	return func(loc Location, rel Relation) (string, string, bool) {
		host := loc.Host
		if hostPart != nil {
			host = hostPart(host)
		}
		return hostPort(scheme, host, loc.Port, defaultPort), threePart(rel), host != "" && full(rel)
	}
}

// mysqlName names a MySQL relation. MySQL has no schema below the database:
// dbt names the database the schema, so either part stands for it.
func mysqlName(loc Location, rel Relation) (namespace, name string, ok bool) {
	db := rel.Schema
	if db == "" {
		db = rel.Database
	}
	return hostPort("mysql", loc.Host, loc.Port, 3306), db + "." + rel.Name, loc.Host != "" && db != ""
}

func full(rel Relation) bool { return rel.Database != "" && rel.Schema != "" }

func threePart(rel Relation) string { return rel.Database + "." + rel.Schema + "." + rel.Name }

func hostPort(scheme, host string, port, defaultPort int) string {
	if port <= 0 {
		port = defaultPort
	}
	return scheme + "://" + net.JoinHostPort(host, strconv.Itoa(port))
}

// redshiftCluster is the {cluster_identifier}.{region_name} the naming
// conventions put in a Redshift namespace, read from a cluster endpoint
// (<cluster>.<id>.<region>.redshift.amazonaws.com). Any other host, such as a
// serverless workgroup or a proxy, is kept as it is.
func redshiftCluster(host string) string {
	parts := strings.Split(host, ".")
	if len(parts) == 6 && strings.HasSuffix(host, ".redshift.amazonaws.com") {
		return parts[0] + "." + parts[2]
	}
	return host
}

// Trim cuts each list of r to MaxRelations and reports whether it cut any.
func (r *Report) Trim() bool {
	cut := false
	if len(r.Inputs) > MaxRelations {
		r.Inputs, cut = r.Inputs[:MaxRelations], true
	}
	if len(r.Outputs) > MaxRelations {
		r.Outputs, cut = r.Outputs[:MaxRelations], true
	}
	return cut
}

// Check refuses a report this package cannot read.
func (r Report) Check() error {
	if r.Version != ReportVersion {
		return fmt.Errorf("dataset report version %d, want %d", r.Version, ReportVersion)
	}
	return nil
}
