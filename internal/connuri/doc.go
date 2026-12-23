// Package connuri writes and reads Airflow connection URIs, the
// AIRFLOW_CONN_<ID> form a task receives, exactly as Airflow's own
// Connection.get_uri and Connection.from_uri do. It depends on the standard
// library only, so the agent can read a delivered connection without linking
// the rest of the domain model.
package connuri

// Fields are the parts of an Airflow connection a URI carries. An empty
// string is an unset field; Port is nil when the connection has none.
type Fields struct {
	// ConnType is the Airflow conn_type, with `_` where the URI scheme has `-`.
	ConnType string
	// Host is the host, possibly a whole URL with its own protocol.
	Host string
	// Login is the user name.
	Login string
	// Password is the password or secret.
	Password string
	// Schema is the schema, database or file path.
	Schema string
	// Port is the port, or nil.
	Port *int
	// Extra is the extra JSON text.
	Extra string
}
