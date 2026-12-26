package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// reparseRefusal is the detail of the Reparse Dag answer. Airflow re-reads a
// DAG file on request; Dexaflow has no DAG file on the server to re-read: a
// DAG is the dag.json a deploy registered (DAGs are immutable artifacts), and
// dexaflow local registers again on every save of the project's files.
const reparseRefusal = "Dexaflow has no Dag file to reparse: a Dag changes when a new version is deployed " +
	"(dexaflow deploy), and dexaflow local reloads a Dag each time its files are saved"

// reparseDagFileHandler implements PUT /api/v2/parseDagFile/{file_token}, the
// Reparse Dag button (#2909). It used to answer 501, which the UI retried and
// showed as a broken server. A token of no DAG of the tenant answers 404, as
// on Airflow; a DAG's own token answers 409 with reparseRefusal, which the
// bundle's relabeled toast repeats (scripts/relabel-ui-reparse.py).
func reparseDagFileHandler(dags DagRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		token := c.Param("file_token")
		const page = 500
		for offset := 0; ; offset += page {
			list, total, err := dags.ListDags(c.Request.Context(), tenantOf(c), page, offset)
			if err != nil {
				handleRepoError(c, err)
				return
			}
			for _, d := range list {
				if synthID(d.DagID, "fileloc") == token {
					AbortProblem(c, http.StatusConflict, "conflict", reparseRefusal)
					return
				}
			}
			if len(list) == 0 || offset+len(list) >= total {
				break
			}
		}
		AbortProblem(c, http.StatusNotFound, "not found", "no Dag of this server has that file token")
	}
}
