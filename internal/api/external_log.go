package api

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

// externalLogURL fills ui.external_log_url for one attempt. Each value is
// escaped so it stays one value wherever the template puts it, in a path
// segment or a query parameter: a space becomes %20, never "+".
func externalLogURL(template string, values map[string]string) string {
	pairs := make([]string, 0, 2*len(values))
	for name, value := range values {
		pairs = append(pairs, "{"+name+"}", strings.ReplaceAll(url.QueryEscape(value), "+", "%20"))
	}
	return strings.NewReplacer(pairs...).Replace(template)
}

// serveExternalLogURL answers GET .../taskInstances/{task_id}/externalLogUrl/{try_number}
// (Airflow's ExternalLogUrlResponse, #1930): the address of the attempt's logs
// in the system ui.external_log_url names. The UI asks for it only when
// /ui/config's show_external_log_redirect is true; without a template the
// route answers 404. The URL is built from the request alone, as Airflow's
// handlers build it, and reveals nothing the caller did not send.
func serveExternalLogURL(c *gin.Context, template, try string) {
	if template == "" {
		AbortProblem(c, http.StatusNotFound, "not found", "no external log URL is configured (ui.external_log_url)")
		return
	}
	tryNumber, err := strconv.Atoi(try)
	if err != nil || tryNumber < 1 {
		AbortProblem(c, http.StatusBadRequest, "bad request", "try_number must be a positive integer")
		return
	}
	mapIndex := c.DefaultQuery("map_index", "-1")
	if _, err := strconv.Atoi(mapIndex); err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", "map_index must be an integer")
		return
	}
	c.JSON(http.StatusOK, gin.H{"url": externalLogURL(template, map[string]string{
		"dag_id":     c.Param("dag_id"),
		"run_id":     c.Param("dag_run_id"),
		"task_id":    c.Param("task_id"),
		"try_number": strconv.Itoa(tryNumber),
		"map_index":  mapIndex,
	})})
}
