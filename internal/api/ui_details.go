package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// timetableDescription renders a schedule into a human phrase for the DAG detail
// header, covering the @presets and a few common cron shapes, falling back to
// the raw expression. Returns nil (JSON null) for an unscheduled DAG.
func timetableDescription(schedule *string) *string {
	if schedule == nil || *schedule == "" {
		return nil
	}
	s := strings.TrimSpace(*schedule)
	presets := map[string]string{
		"@once": "Once", "@hourly": "Hourly", "@daily": "Daily", "@midnight": "Daily",
		"@weekly": "Weekly", "@monthly": "Monthly", "@yearly": "Yearly", "@annually": "Yearly",
	}
	if v, ok := presets[s]; ok {
		return &v
	}
	if v := describeCron(s); v != "" {
		return &v
	}
	return &s
}

// describeCron handles a handful of common 5-field cron expressions, returning
// "" when the shape is not recognized (the caller then shows the raw cron).
func describeCron(expr string) string {
	f := strings.Fields(expr)
	if len(f) != 5 {
		return ""
	}
	minute, hour, dom, mon, dow := f[0], f[1], f[2], f[3], f[4]
	if dom != "*" || mon != "*" || dow != "*" {
		return ""
	}
	if n, ok := everyN(minute); ok && hour == "*" {
		return fmt.Sprintf("Every %d minutes", n)
	}
	if n, ok := everyN(hour); ok && minute == "0" {
		return fmt.Sprintf("Every %d hours", n)
	}
	m, merr := strconv.Atoi(minute)
	h, herr := strconv.Atoi(hour)
	if merr == nil && herr == nil {
		return fmt.Sprintf("At %02d:%02d, every day", h, m)
	}
	return ""
}

// everyN parses a "*/N" step field, returning N and whether it matched.
func everyN(field string) (int, bool) {
	if !strings.HasPrefix(field, "*/") {
		return 0, false
	}
	n, err := strconv.Atoi(field[2:])
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// dagDetailsDTO is the Airflow 3.3 DAGDetailsResponse: the shared DAGResponse
// plus the fields only the details route carries. Values Dexaflow does not yet
// model are null or sensible defaults. See docs/ui-compatibility.md.
type dagDetailsDTO struct {
	dagResponseDTO
	// IsFavorite drives the star in the DAG page header, which reads it from
	// details rather than the DAG list: without it the star always offers
	// "favorite", even on a DAG the user already starred.
	IsFavorite                bool             `json:"is_favorite"`
	Catchup                   bool             `json:"catchup"`
	DagRunTimeout             *string          `json:"dag_run_timeout"`
	AssetExpression           *json.RawMessage `json:"asset_expression"`
	DocMd                     *string          `json:"doc_md"`
	StartDate                 *string          `json:"start_date"`
	EndDate                   *string          `json:"end_date"`
	IsPausedUponCreation      *bool            `json:"is_paused_upon_creation"`
	Params                    *json.RawMessage `json:"params"`
	RenderTemplateAsNativeObj bool             `json:"render_template_as_native_obj"`
	TemplateSearchPath        *[]string        `json:"template_search_path"`
	Timezone                  *string          `json:"timezone"`
	LastParsed                *string          `json:"last_parsed"`
	DefaultArgs               *json.RawMessage `json:"default_args"`
	Concurrency               *int             `json:"concurrency"`
	LatestDagVersion          *dagVersionDTO   `json:"latest_dag_version"`
	// RerunWithLatestVersion is null: a DAG cannot set it, so a clear keeps
	// each run's own version unless the request asks otherwise (#3112).
	RerunWithLatestVersion *bool `json:"rerun_with_latest_version"`
	// ActiveRunsCount is the number of the DAG's runs in the running state,
	// as Airflow counts it: a queued run is not counted (#3112).
	ActiveRunsCount int `json:"active_runs_count"`
}

func toDagDetailsDTO(d domain.DAG, now time.Time) dagDetailsDTO {
	tz := d.ScheduleTZ
	if tz == "" {
		tz = "UTC"
	}
	emptyObj := json.RawMessage("{}")
	return dagDetailsDTO{
		dagResponseDTO: toDagResponse(d, now),
		LastParsed:     rfc3339Ptr(d.LastParsedTime),
		Catchup:        d.Catchup,
		StartDate:      rfc3339Ptr(d.StartDate),
		Params:         &emptyObj,
		DefaultArgs:    &emptyObj,
		Timezone:       &tz,
		Concurrency:    maxActiveTasksOf(d),
	}
}

// paramsToAirflowDict reshapes Dexaflow's stored declared params
// (map[name]{default, schema}) into the Airflow 3.2.1 serialized param-dict the
// trigger dialog's flexible form renders from: {name: {value, schema,
// description}}. Three transforms carry the whole feature:
//   - default -> value (the form reads entry.value for the prefilled value).
//   - a required param (no default) still emits an entry, as value:null, so the
//     field renders and the form's required-detector flags an empty required
//     value.
//   - schema is carried verbatim (type/title/enum/section/description drive the
//     widget choice and grouping); an absent schema becomes {} so the entry is
//     well-formed.
//
// description is null for now: the compiled artifact does not yet carry a
// per-param description. source is null, as Airflow answers on the DAG's own
// params (a task's params name "dag" or "task" there, see taskParamsDict). An empty (or nil) param map yields {}, so a param-free
// DAG serializes exactly as before and the dialog stays JSON-only.
func paramsToAirflowDict(spec *domain.DAGSpec) json.RawMessage {
	type airflowParam struct {
		Value       json.RawMessage `json:"value"`
		Schema      json.RawMessage `json:"schema"`
		Description *string         `json:"description"`
		Source      *string         `json:"source"`
	}
	// The object is written by hand, in ParamNames order: the form lists the
	// params in the order of this object, and json.Marshal of a map would put
	// them in name order where Airflow keeps the declared one.
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, name := range spec.ParamNames() {
		p := spec.Params[name]
		value := json.RawMessage("null")
		if len(p.Default) > 0 {
			value = p.Default
		}
		schema := json.RawMessage("{}")
		if len(p.Schema) > 0 {
			schema = p.Schema
		}
		key, kerr := json.Marshal(name)
		entry, eerr := json.Marshal(airflowParam{Value: value, Schema: schema, Description: nil})
		if kerr != nil || eerr != nil {
			// The inputs are already valid raw JSON, so marshaling the wrapper
			// cannot realistically fail; degrade to {} rather than break details.
			return json.RawMessage("{}")
		}
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(key)
		buf.WriteByte(':')
		buf.Write(entry)
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

// rfc3339Ptr formats a time pointer as an RFC3339 string pointer (nil-safe).
func rfc3339Ptr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339)
	return &s
}

// dagDetailsHandler implements GET /api/v2/dags/{dag_id}/details. It populates
// latest_dag_version from the version lister: the Graph view reads the
// version_number from there to fetch version-scoped structure, so a null version
// leaves the graph blank.
func dagDetailsHandler(repo DagRepository, versions DagVersionLister, specs DagSpecReader, favorites FavoriteStore, runs DagRunRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		dagID := c.Param("dag_id")
		d, err := repo.GetDag(c.Request.Context(), tenantOf(c), dagID)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		dto := toDagDetailsDTO(d, time.Now())
		// Serve the DAG's author-declared params in Airflow's param-dict shape so
		// the trigger dialog renders its native typed form. This read is
		// best-effort: any spec-read failure leaves params as {} and the dialog
		// falls back to JSON-only: details must never break on it.
		// The same read carries the DAG's own is_paused_upon_creation (#1705),
		// null when it does not set it or the spec cannot be read, as Airflow
		// reports an unset argument.
		if specs != nil {
			if spec, serr := specs.GetCurrentSpec(c.Request.Context(), tenantOf(c), dagID); serr == nil {
				if len(spec.Params) > 0 {
					raw := paramsToAirflowDict(&spec)
					dto.Params = &raw
				}
				dto.IsPausedUponCreation = spec.IsPausedUponCreation
				dto.DocMd = strPtrOrNil(spec.DocMd)
				// default_args as the compiler kept them from the DAG; a
				// DAG compiled before #3112 keeps {}.
				if len(spec.AirflowDefaultArgs) > 0 {
					raw := maskDefaultArgs(spec.AirflowDefaultArgs)
					dto.DefaultArgs = &raw
				}
			}
		}
		if versions != nil {
			if vs, verr := versions.ListDagVersions(c.Request.Context(), tenantOf(c), dagID); verr == nil && len(vs) > 0 {
				// ListDagVersions is newest-first. As in Airflow, this is the
				// newest version even when a rollback made an older one current;
				// is_current tells them apart.
				latest := toDagVersionDTO(dagID, vs[0])
				dto.LatestDagVersion = &latest
			}
		}
		if d.CurrentVersion != "" {
			// Paired with the run's bundle_version by the SPA's clear dialog.
			v := d.CurrentVersion
			dto.BundleVersion = &v
		}
		// Best-effort, as on the DAG list: a lookup failure leaves the star unset.
		if favorites != nil {
			if favs, ferr := favorites.FavoriteDagIDs(c.Request.Context(), tenantOf(c), favoriteUserID(c)); ferr == nil {
				dto.IsFavorite = favs[dagID]
			}
		}
		// Best-effort too: a count failure leaves active_runs_count at 0.
		if runs != nil {
			running := domain.DagRunFilter{States: []string{string(domain.DagRunStateRunning)}, Limit: 1}
			if _, total, rerr := runs.ListDagRunsWithFilter(c.Request.Context(), tenantOf(c), dagID, running); rerr == nil {
				dto.ActiveRunsCount = total
			}
		}
		c.JSON(http.StatusOK, dto)
	}
}

// maskDefaultArgs masks, as a connection's extra is masked, every value whose
// key looks sensitive, at any depth, so a token left in a DAG's default_args
// is not echoed by the API. Airflow serves them as declared; the DAG source
// view still shows the text. Anything that is not a JSON object reads {}.
func maskDefaultArgs(raw json.RawMessage) json.RawMessage {
	n, err := parseOrderedJSON(string(raw))
	if err != nil || n.kind != '{' {
		return json.RawMessage("{}")
	}
	n.redact()
	var b bytes.Buffer
	n.writePython(&b)
	return json.RawMessage(b.Bytes())
}
