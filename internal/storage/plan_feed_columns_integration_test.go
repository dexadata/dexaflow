//go:build integration

package storage

import (
	"context"
	"os"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// TestPlanChangeTriggersWatchTheProjection keeps the feed's update triggers
// on the columns the planner reads (ADR 0115 section 1): the lists are built
// here from the projection, never written twice, and compared with the
// UPDATE OF list and the WHEN clause of each trigger in the catalog, so a new
// planner input cannot be missed silently.
func TestPlanChangeTriggersWatchTheProjection(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	pg, err := NewPostgres(ctx, config.DatabaseSection{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	runsSQL, err := os.ReadFile("queries/runs.sql")
	if err != nil {
		t.Fatal(err)
	}
	poolsSQL, err := os.ReadFile("queries/pools.sql")
	if err != nil {
		t.Fatal(err)
	}
	active := queryBlock(t, string(runsSQL), "ListActiveDagRuns")
	want := map[string][]string{
		"task_instances": jsonColumns(reflect.TypeOf(queries.ListTaskInstancePlanStateByRunsRow{})),
		"dag_runs":       append(projectedRunColumns(t), orderColumns(t, active)...),
		// The probes of ListActiveDagRuns, and the current version (ADR 0115
		// section 1: a new version is what a new run picks up).
		"dags":    append(probeColumns(t, active, "dags"), "current_version_id"),
		"tenants": probeColumns(t, active, "tenants"),
		"pools":   selectColumns(t, queryBlock(t, string(poolsSQL), "PoolBudgets"), "pools"),
	}
	for table, cols := range want {
		sort.Strings(cols)
		want[table] = slices.Compact(cols)
	}
	for table, cols := range want {
		def, updateOf := triggerOf(ctx, t, pg, table)
		if !slices.Equal(updateOf, cols) {
			t.Errorf("%s: UPDATE OF %v, want the projection's %v", table, updateOf, cols)
		}
		if got := whenColumns(def); !slices.Equal(got, cols) {
			t.Errorf("%s: WHEN compares %v, want the projection's %v (%s)", table, got, cols, def)
		}
	}
}

// triggerOf returns the definition and the UPDATE OF columns of the
// plan_changes update trigger on table.
func triggerOf(ctx context.Context, t *testing.T, pg *Postgres, table string) (string, []string) {
	t.Helper()
	var def string
	var cols []string
	err := pg.Pool.QueryRow(ctx, `
		SELECT pg_get_triggerdef(tg.oid),
		       ARRAY(SELECT a.attname::text FROM unnest(tg.tgattr) k JOIN pg_attribute a ON a.attrelid = tg.tgrelid AND a.attnum = k ORDER BY a.attname)
		FROM pg_trigger tg
		WHERE tg.tgrelid = $1::regclass AND tg.tgname = 'plan_changes_update'`, table).Scan(&def, &cols)
	if err != nil {
		t.Fatalf("%s: reading the plan_changes_update trigger: %v", table, err)
	}
	return def, cols
}

var whenColumn = regexp.MustCompile(`old\.(\w+) IS DISTINCT FROM new\.(\w+)`)

// whenColumns lists the columns a WHEN clause compares, OLD with NEW.
func whenColumns(def string) []string {
	var out []string
	for _, m := range whenColumn.FindAllStringSubmatch(def, -1) {
		if m[1] == m[2] {
			out = append(out, m[1])
		}
	}
	sort.Strings(out)
	return slices.Compact(out)
}

// queryBlock returns the SQL of the named sqlc query.
func queryBlock(t *testing.T, file, name string) string {
	t.Helper()
	start := strings.Index(file, "-- name: "+name+" ")
	if start < 0 {
		t.Fatalf("query %s not found", name)
	}
	rest := file[start+1:]
	if end := strings.Index(rest, "-- name: "); end >= 0 {
		rest = rest[:end]
	}
	return rest
}

// jsonColumns lists a sqlc row type's columns from its json tags.
func jsonColumns(typ reflect.Type) []string {
	out := make([]string, 0, typ.NumField())
	for i := range typ.NumField() {
		out = append(out, typ.Field(i).Tag.Get("json"))
	}
	return out
}

var orderBy = regexp.MustCompile(`ORDER BY dag_runs\.(\w+)`)

// orderColumns lists the dag_runs columns the query orders by: the order of
// the runs is a planner input too (fairness turns, deferred runs).
func orderColumns(t *testing.T, sql string) []string {
	t.Helper()
	var out []string
	for _, m := range orderBy.FindAllStringSubmatch(sql, -1) {
		out = append(out, m[1])
	}
	if len(out) == 0 {
		t.Fatal("ListActiveDagRuns orders by no dag_runs column")
	}
	return out
}

// probeColumns lists the columns a LATERAL probe of table selects.
func probeColumns(t *testing.T, sql, table string) []string {
	t.Helper()
	re := regexp.MustCompile(`SELECT ((?:` + table + `\.\w+(?:, )?)+) FROM ` + table)
	m := re.FindStringSubmatch(sql)
	if m == nil {
		t.Fatalf("no probe of %s in ListActiveDagRuns", table)
	}
	var out []string
	for _, c := range strings.Split(m[1], ", ") {
		out = append(out, strings.TrimPrefix(c, table+"."))
	}
	return out
}

// selectColumns lists the plain columns of a SELECT ... FROM table.
func selectColumns(t *testing.T, sql, table string) []string {
	t.Helper()
	m := regexp.MustCompile(`SELECT ([\w, ]+) FROM ` + table).FindStringSubmatch(sql)
	if m == nil {
		t.Fatalf("no SELECT from %s", table)
	}
	return strings.Split(m[1], ", ")
}

// projectedRunColumns finds the dag_runs columns projectRunState reads by
// changing one field of the row at a time and seeing whether the projection
// changes. The primary key is left out: an update never changes it, and an
// insert or a delete is recorded whatever the columns.
func projectedRunColumns(t *testing.T) []string {
	t.Helper()
	now := time.Unix(1_700_000_000, 0)
	base := queries.ListActiveDagRunsRow{}
	baseline := projectRunState(base, domain.DAGSpec{}, nil, nil, now)
	typ := reflect.TypeOf(queries.DagRun{})
	var out []string
	for i := range typ.NumField() {
		row := base
		if !perturb(reflect.ValueOf(&row.DagRun).Elem().Field(i)) {
			t.Fatalf("cannot change dag_runs.%s for the projection test", typ.Field(i).Tag.Get("json"))
		}
		col := typ.Field(i).Tag.Get("json")
		if col == "id" {
			continue
		}
		if !reflect.DeepEqual(projectRunState(row, domain.DAGSpec{}, nil, nil, now), baseline) {
			out = append(out, col)
		}
	}
	return out
}

// perturb sets v to a value other than its zero value.
func perturb(v reflect.Value) bool {
	switch x := v.Addr().Interface().(type) {
	case *pgtype.UUID:
		*x = pgtype.UUID{Bytes: [16]byte{1}, Valid: true}
	case *pgtype.Timestamptz:
		*x = pgtype.Timestamptz{Time: time.Unix(1_600_000_000, 0), Valid: true}
	case *[]byte:
		*x = []byte(`{"a":1}`)
	case **string:
		s := "x"
		*x = &s
	default:
		switch v.Kind() {
		case reflect.String:
			v.SetString("x")
		case reflect.Int32, reflect.Int64, reflect.Int:
			v.SetInt(7)
		default:
			return false
		}
	}
	return true
}

// TestViewReloadsReadWhatTheTickReads keeps the incremental tick's reloads
// (ListActiveDagRunsByKeys, ListActiveDagRunsPage) on the columns and probes
// of ListActiveDagRuns, the read the feed's triggers are built from, so a
// reloaded run is projected as the full tick projects it.
func TestViewReloadsReadWhatTheTickReads(t *testing.T) {
	runsSQL, err := os.ReadFile("queries/runs.sql")
	if err != nil {
		t.Fatal(err)
	}
	feedSQL, err := os.ReadFile("queries/plan_feed.sql")
	if err != nil {
		t.Fatal(err)
	}
	// The select list and the probes, the lateral joins, are compared; the
	// FROM between them is each read's own (ListActiveDagRunsByKeys reads
	// the active runs it names from a union).
	part := func(block, start, end string) string {
		from := strings.Index(block, start)
		to := strings.Index(block, end)
		if from < 0 || to < from {
			t.Fatalf("no %q to %q in %q", start, end, block)
		}
		return block[from : to+len(end)]
	}
	head := func(block string) string {
		return part(block, "SELECT sqlc.embed(dag_runs)", "\nFROM ") + part(block, "LEFT JOIN LATERAL", ") tn ON true")
	}
	want := head(queryBlock(t, string(runsSQL), "ListActiveDagRuns"))
	for _, name := range []string{"ListActiveDagRunsByKeys", "ListActiveDagRunsPage"} {
		if got := head(queryBlock(t, string(feedSQL), name)); got != want {
			t.Errorf("%s reads\n%s\nwant ListActiveDagRuns'\n%s", name, got, want)
		}
	}
	for _, typ := range []reflect.Type{reflect.TypeOf(queries.ListActiveDagRunsByKeysRow{}), reflect.TypeOf(queries.ListActiveDagRunsPageRow{})} {
		if !slices.Equal(jsonColumns(typ), jsonColumns(reflect.TypeOf(queries.ListActiveDagRunsRow{}))) {
			t.Errorf("%s does not have the columns of ListActiveDagRunsRow", typ.Name())
		}
	}
}
