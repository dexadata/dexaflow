package api

import (
	"bytes"
	"encoding/json"
	"sort"

	"github.com/dexadata/dexaflow/internal/domain"
)

// defaultQueue is the queue Airflow reports for a task that names none, its
// operators.default_queue setting. Dexaflow does not route tasks by queue.
const defaultQueue = "default"

// baseOperatorUIColor is BaseOperator's ui_color, which every class below
// that does not set its own inherits.
const baseOperatorUIColor = "#fff"

// operatorUIColors is the ui_color of each Airflow class a task is served as
// (domain.TaskSpec.AirflowClass), taken from the Airflow 3.3 standard provider:
// the PythonOperator family and TriggerDagRunOperator share "#ffefeb", and the
// sensors without a color of their own inherit BaseSensorOperator's.
var operatorUIColors = map[string]string{
	"PythonOperator":                 "#ffefeb",
	"BranchPythonOperator":           "#ffefeb",
	"ShortCircuitOperator":           "#ffefeb",
	"_PythonDecoratedOperator":       "#ffefeb",
	"_BranchPythonDecoratedOperator": "#ffefeb",
	"_ShortCircuitDecoratedOperator": "#ffefeb",
	"TriggerDagRunOperator":          "#ffefeb",
	"BashOperator":                   "#f0ede4",
	"_BashDecoratedOperator":         "#f0ede4",
	"EmptyOperator":                  "#e8f7e4",
	"LatestOnlyOperator":             "#e9ffdb",
	"ExternalTaskSensor":             "#4db7db",
	"ExternalTaskMarker":             "#4db7db",
	"DecoratedSensorOperator":        "#e6f1f2",
	"TimeDeltaSensor":                "#e6f1f2",
	"WaitSensor":                     "#e6f1f2",
	"TimeSensor":                     "#e6f1f2",
	"DateTimeSensor":                 "#e6f1f2",
}

// uiColorOf is a task's ui_color. A provider operator's class is not imported
// by the server, so its own color is unknown and it gets BaseOperator's.
func uiColorOf(t domain.TaskSpec) string {
	_, class := t.AirflowClass()
	if c, ok := operatorUIColors[class]; ok {
		return c
	}
	return baseOperatorUIColor
}

// taskParamsDict is a task's params as Airflow's tasks endpoint answers them:
// the DAG's params in their declared order with source "dag", then the task's
// own with source "task", a task param replacing a DAG param of the same name
// in its place. The task's own params are plain values, so their schema is {},
// and their order is the name order, since the compiled spec keeps them in a
// map.
func taskParamsDict(spec domain.DAGSpec, t domain.TaskSpec) json.RawMessage {
	type entry struct {
		Value       json.RawMessage `json:"value"`
		Schema      json.RawMessage `json:"schema"`
		Description *string         `json:"description"`
		Source      string          `json:"source"`
	}
	names := spec.ParamNames()
	entries := make(map[string]entry, len(names)+len(t.Params))
	for _, name := range names {
		p := spec.Params[name]
		value, schema := json.RawMessage("null"), json.RawMessage("{}")
		if len(p.Default) > 0 {
			value = p.Default
		}
		if len(p.Schema) > 0 {
			schema = p.Schema
		}
		entries[name] = entry{Value: value, Schema: schema, Source: "dag"}
	}
	own := make([]string, 0, len(t.Params))
	for name := range t.Params {
		own = append(own, name)
	}
	sort.Strings(own)
	for _, name := range own {
		value, err := json.Marshal(t.Params[name])
		if err != nil {
			continue
		}
		if _, ok := entries[name]; !ok {
			names = append(names, name)
		}
		entries[name] = entry{Value: value, Schema: json.RawMessage("{}"), Source: "task"}
	}
	// Written by hand to keep the order, as paramsToAirflowDict does.
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, name := range names {
		key, kerr := json.Marshal(name)
		val, verr := json.Marshal(entries[name])
		if kerr != nil || verr != nil {
			return json.RawMessage("{}")
		}
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(key)
		buf.WriteByte(':')
		buf.Write(val)
	}
	buf.WriteByte('}')
	return buf.Bytes()
}
