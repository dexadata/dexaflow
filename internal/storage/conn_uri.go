package storage

import (
	"github.com/dexadata/dexaflow/internal/connuri"
	"github.com/dexadata/dexaflow/internal/domain"
)

// airflowConnURI renders a connection as the Airflow connection URI a task
// reads from AIRFLOW_CONN_<ID>, byte for byte as Airflow's Connection.get_uri
// writes it (see connuri.Format).
func airflowConnURI(c domain.Connection) string {
	return connuri.Format(connuri.Fields{
		ConnType: c.ConnType, Host: c.Host, Login: c.Login, Password: c.Password,
		Schema: c.Schema, Port: c.Port, Extra: c.Extra,
	})
}
