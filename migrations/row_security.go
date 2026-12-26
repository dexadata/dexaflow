package migrations

// RowSecurityVersion is the migration that creates the tenant policies of
// row level security (ADR 0104).
const RowSecurityVersion = 59

// RowSecurityPolicy is the name of the tenant policy on each of
// RowSecurityTables.
const RowSecurityPolicy = "dexaflow_tenant_barrier"

// RowSecurityTables are the tables with a tenant_id column, each of which
// migration 059, or the later migration that created it, gives a tenant
// policy. The partitions of xcom_values (migration 071) are listed too, so a
// query that names one is held to the policy as well. `dexaflow-migrate rls on` turns row
// level security on for exactly these, and a server with
// database.row_level_security checks them at boot.
var RowSecurityTables = []string{
	"api_tokens", "audit_log", "cli_device_authorizations", "connections",
	"dag_favorites", "dag_runs", "dags", "import_errors", "pools", "roles",
	"staging_volumes", "task_instances", "usage_events", "users", "variables",
	"task_state_store", "task_attempt_metrics", "xcom_index", "xcom_values",
	"xcom_values_s00", "xcom_values_s01", "xcom_values_s02", "xcom_values_s03",
	"xcom_values_s04", "xcom_values_s05", "xcom_values_s06", "xcom_values_s07",
	"xcom_values_s08", "xcom_values_s09", "xcom_values_s10", "xcom_values_s11",
	"xcom_values_s12", "xcom_values_s13", "xcom_values_s14", "xcom_values_s15",
}
