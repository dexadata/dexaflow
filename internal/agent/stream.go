package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/dexadata/dexaflow/internal/connuri"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// streamOperator is the operator of a stream task (ADR 0126 item 2), which
// the engine runtime runs.
const streamOperator = "stream"

// engineBinaryEnv names the engine binary the agent starts; unset, the agent
// looks up defaultEngineBinary on PATH.
const engineBinaryEnv = "DEXAFLOW_ENGINE_BINARY"

// defaultEngineBinary is the engine binary's name in the engine image.
const defaultEngineBinary = "dexaflow-engine"

// engineBinary returns the engine binary the agent starts.
func engineBinary() string {
	if p := os.Getenv(engineBinaryEnv); p != "" {
		return p
	}
	return defaultEngineBinary
}

// The variables of the engine's child contract (ADR 0126 item 3): the paths
// of the files the agent writes before the engine starts, and of the result
// the engine writes. The result is the task's return value.
const (
	streamTaskFileEnv        = "DEXAFLOW_STREAM_TASK_FILE"
	streamConnectionsFileEnv = "DEXAFLOW_STREAM_CONNECTIONS_FILE"
	streamResultFileEnv      = "DEXAFLOW_STREAM_RESULT_FILE"
	attemptEpochEnv          = "DEXAFLOW_ATTEMPT_EPOCH"
)

// streamTaskFileVersion is the version of the task file's shape. A change
// that an older engine would misread raises it.
const streamTaskFileVersion = 1

// streamTaskFile is the task file: who the attempt is, which the commit
// protocol needs for its generation and staging paths (ADR 0127 items 2 and
// 3), and the stream spec exactly as dag.json holds it. It carries no
// credential.
type streamTaskFile struct {
	Version int             `json:"version"`
	Task    streamIdentity  `json:"task"`
	Stream  json.RawMessage `json:"stream"`
}

// streamIdentity is the attempt a stream task file describes.
type streamIdentity struct {
	TenantID          string `json:"tenant_id"`
	DagID             string `json:"dag_id"`
	DagVersion        string `json:"dag_version"`
	RunID             string `json:"run_id"`
	AirflowRunID      string `json:"airflow_run_id,omitempty"`
	TaskID            string `json:"task_id"`
	TryNumber         int32  `json:"try_number"`
	AttemptEpoch      int64  `json:"attempt_epoch"`
	LogicalDate       string `json:"logical_date,omitempty"`
	DataIntervalStart string `json:"data_interval_start,omitempty"`
	DataIntervalEnd   string `json:"data_interval_end,omitempty"`
}

// streamConnectionsFile is the connections file: the typed fields of
// exactly the connections the stream names (ADR 0129 item 5).
type streamConnectionsFile struct {
	Connections map[string]typedConnection `json:"connections"`
}

// typedConnection is one connection as the engine reads it: the fields of an
// Airflow connection under the names a connector uses, and its extra as a
// JSON object.
type typedConnection struct {
	ConnType string         `json:"conn_type"`
	Host     string         `json:"host,omitempty"`
	Port     *int           `json:"port,omitempty"`
	Database string         `json:"database,omitempty"`
	User     string         `json:"user,omitempty"`
	Secret   string         `json:"secret,omitempty"`
	Extras   map[string]any `json:"extras,omitempty"`
}

// streamConnIDs is the part of a stream spec the agent reads: the
// connections it names. The rest is the engine's.
type streamConnIDs struct {
	Source struct {
		ConnID string `json:"conn_id"`
	} `json:"source"`
	Sink struct {
		ConnID string `json:"conn_id"`
	} `json:"sink"`
}

// errStreamSpec marks a stream spec the agent cannot hand to the engine.
var errStreamSpec = errors.New("stream task")

// streamEnv writes the engine's contract files for a stream task and returns
// the environment the engine starts with: base with every AIRFLOW_CONN_* and
// AIRFLOW_VAR_* entry removed, since the engine reads credentials only from
// the connections file, plus the contract variables. conns are the task's
// resolved connection URIs by id. The files go in a fresh 0700 directory
// under tmpRoot (the system's when empty); the caller removes dir after the
// engine exits.
func streamEnv(spec *agentv1.TaskSpec, base []string, conns map[string]string, tmpRoot, resultPath string) (env []string, dir string, err error) {
	raw := strings.TrimSpace(spec.GetStreamJson())
	if raw == "" {
		return nil, "", fmt.Errorf("%w %q has no stream spec", errStreamSpec, spec.GetTaskId())
	}
	var ids streamConnIDs
	if jerr := json.Unmarshal([]byte(raw), &ids); jerr != nil {
		return nil, "", fmt.Errorf("%w %q: the stream spec is not valid JSON", errStreamSpec, spec.GetTaskId())
	}
	typed, err := typedConnections(spec.GetTaskId(), conns, ids.Source.ConnID, ids.Sink.ConnID)
	if err != nil {
		return nil, "", err
	}
	if tmpRoot != "" {
		if merr := os.MkdirAll(tmpRoot, 0o700); merr != nil {
			return nil, "", fmt.Errorf("creating the stream file root: %w", merr)
		}
	}
	dir, err = os.MkdirTemp(tmpRoot, "dexaflow-stream-")
	if err != nil {
		return nil, "", fmt.Errorf("creating the stream file directory: %w", err)
	}
	taskPath, connPath := filepath.Join(dir, "task.json"), filepath.Join(dir, "connections.json")
	task := streamTaskFile{Version: streamTaskFileVersion, Task: identityOf(spec), Stream: json.RawMessage(raw)}
	if err := writePrivateJSON(taskPath, task); err != nil {
		return nil, dir, err
	}
	if err := writePrivateJSON(connPath, streamConnectionsFile{Connections: typed}); err != nil {
		return nil, dir, err
	}
	env = make([]string, 0, len(base)+4)
	for _, kv := range base {
		if !strings.HasPrefix(kv, "AIRFLOW_CONN_") && !strings.HasPrefix(kv, "AIRFLOW_VAR_") {
			env = append(env, kv)
		}
	}
	env = append(env,
		streamTaskFileEnv+"="+taskPath,
		streamConnectionsFileEnv+"="+connPath,
		attemptEpochEnv+"="+strconv.FormatInt(spec.GetAttemptEpoch(), 10),
	)
	if resultPath != "" {
		env = append(env, streamResultFileEnv+"="+resultPath)
	}
	return env, dir, nil
}

// typedConnections parses the named connections into their typed fields.
// A connection named twice is written once. No error carries a value.
func typedConnections(taskID string, conns map[string]string, names ...string) (map[string]typedConnection, error) {
	out := make(map[string]typedConnection, len(names))
	for i, id := range names {
		if id == "" {
			end := "source"
			if i > 0 {
				end = "sink"
			}
			return nil, fmt.Errorf("%w %q: the stream spec names no %s connection", errStreamSpec, taskID, end)
		}
		if _, done := out[id]; done {
			continue
		}
		uri, ok := conns[id]
		if !ok {
			return nil, fmt.Errorf("%w %q: connection %q was not delivered to the task; "+
				"create it and declare it under the task's connections", errStreamSpec, taskID, id)
		}
		c, err := typedConnectionOf(id, uri)
		if err != nil {
			return nil, fmt.Errorf("%w %q: %w", errStreamSpec, taskID, err)
		}
		out[id] = c
	}
	return out, nil
}

// typedConnectionOf reads one AIRFLOW_CONN_* value. connuri never puts the
// value in an error, and neither does this.
func typedConnectionOf(id, uri string) (typedConnection, error) {
	f, err := connuri.Parse(id, uri)
	if err != nil {
		return typedConnection{}, err
	}
	c := typedConnection{
		ConnType: f.ConnType, Host: f.Host, Port: f.Port,
		Database: f.Schema, User: f.Login, Secret: f.Password,
	}
	if strings.TrimSpace(f.Extra) != "" {
		if err := json.Unmarshal([]byte(f.Extra), &c.Extras); err != nil || c.Extras == nil {
			return typedConnection{}, fmt.Errorf("connection %q: extra is not a JSON object", id)
		}
	}
	return c, nil
}

func identityOf(spec *agentv1.TaskSpec) streamIdentity {
	return streamIdentity{
		TenantID: spec.GetTenantId(), DagID: spec.GetDagId(), DagVersion: spec.GetDagVersion(),
		RunID: spec.GetRunId(), AirflowRunID: spec.GetAirflowRunId(), TaskID: spec.GetTaskId(),
		TryNumber: spec.GetTryNumber(), AttemptEpoch: spec.GetAttemptEpoch(),
		LogicalDate: spec.GetLogicalDate(), DataIntervalStart: spec.GetDataIntervalStart(),
		DataIntervalEnd: spec.GetDataIntervalEnd(),
	}
}

// writePrivateJSON writes v to a new file only its owner can read.
func writePrivateJSON(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encoding %s: %w", filepath.Base(path), err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // a path under the agent's own temp dir
	if err != nil {
		return fmt.Errorf("creating %s: %w", filepath.Base(path), err)
	}
	if _, err := f.Write(b); err != nil {
		return errors.Join(fmt.Errorf("writing %s: %w", filepath.Base(path), err), f.Close())
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing %s: %w", filepath.Base(path), err)
	}
	return nil
}
