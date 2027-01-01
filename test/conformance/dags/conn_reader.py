"""Connections: a task reads the connection the API created and edited."""

from airflow.sdk import Connection, dag, task


@dag(dag_id="conn_reader", schedule=None, catchup=False)
def build():
    @task
    def read():
        conn = Connection.get("conformance_conn")
        return {
            "conn_type": conn.conn_type,
            "host": conn.host,
            "login": conn.login,
            "password": conn.password,
            "port": conn.port,
            "schema": conn.schema,
            "extra": conn.extra_dejson,
        }

    read()


build()
