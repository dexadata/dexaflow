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

// engineMaxConnectionsEnv bounds the connections one stream task opens to a
// connection, where no pool does it for the task (the Local edition, which
// sets it). Read from the agent's own environment, never the task's, so a DAG
// author cannot raise it. Unset or empty, the engine keeps its default.
const engineMaxConnectionsEnv = "DEXAFLOW_ENGINE_MAX_CONNECTIONS"

// maxEngineConnections is the largest limit the agent hands over: far past
// any one task's need, and below any server's own connection cap, so a typo
// fails loudly instead of opening thousands of connections.
const maxEngineConnections = 1024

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

// streamTaskFileVersionLimits is the version of a task file that carries
// limits. An engine that predates them refuses it, so a limit is never
// silently dropped by an older binary; a file without limits keeps
// streamTaskFileVersion.
const streamTaskFileVersionLimits = 2

// streamTaskFile is the task file: who the attempt is, which the commit
// protocol needs for its generation and staging paths (ADR 0127 items 2 and
// 3), and the stream spec exactly as dag.json holds it. It carries no
// credential.
type streamTaskFile struct {
	Version int             `json:"version"`
	Task    streamIdentity  `json:"task"`
	Stream  json.RawMessage `json:"stream"`
	// Limits is absent unless the agent was given one, so an engine that
	// predates it reads the same file it always did.
	Limits *streamLimits `json:"limits,omitempty"`
}

// streamLimits bounds what one stream task takes from its connections.
type streamLimits struct {
	// MaxConnections is the most connections the task opens to its source
	// at once: the holder of a snapshot plus its readers (ADR 0128 item 2).
	MaxConnections int `json:"max_connections"`
}

// streamLimitsOf reads the operator's limits from the agent's environment;
// the last assignment wins, as exec resolves duplicates. The zero value
// means none.
func streamLimitsOf(agentEnv []string) (streamLimits, error) {
	raw := ""
	for _, kv := range agentEnv {
		if v, ok := strings.CutPrefix(kv, engineMaxConnectionsEnv+"="); ok {
			raw = v
		}
	}
	if raw == "" {
		return streamLimits{}, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxEngineConnections {
		return streamLimits{}, fmt.Errorf("%w: %s=%q is not a whole number from 1 to %d",
			errStreamSpec, engineMaxConnectionsEnv, raw, maxEngineConnections)
	}
	return streamLimits{MaxConnections: n}, nil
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

// streamConnectionsFile is the connections file: the typed fields of the
// connections the task declares (ADR 0129 item 5). The engine checks that the
// ones its stream names are among them.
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

// engineEnvNames are the variables of the agent's environment the engine
// gets, by exact name: the process basics, the proxy and CA settings a TLS
// client reads, the workload identity pointers a cloud SDK reads (files and
// ids, no key), and the variables of the contract. Everything else, the
// agent's token, the pod's secrets, cloud keys, the DAG's own environment,
// stays with the agent. Object storage credentials reach the engine either as
// the sink connection's typed fields or through the pod's workload identity:
// GKE serves it from the metadata server with no variable, EKS and AKS by the
// file pointers listed here.
var engineEnvNames = map[string]bool{
	"PATH": true, "HOME": true, "TMPDIR": true, "TZ": true, "LANG": true, "LC_ALL": true, "USER": true,
	"HTTP_PROXY": true, "HTTPS_PROXY": true, "NO_PROXY": true, "http_proxy": true, "https_proxy": true, "no_proxy": true,
	"SSL_CERT_FILE": true, "SSL_CERT_DIR": true,
	"AWS_REGION": true, "AWS_DEFAULT_REGION": true, "AWS_ROLE_ARN": true, "AWS_WEB_IDENTITY_TOKEN_FILE": true,
	"AWS_STS_REGIONAL_ENDPOINTS": true, "AWS_CONTAINER_CREDENTIALS_FULL_URI": true,
	"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": true,
	"AZURE_CLIENT_ID":                        true, "AZURE_TENANT_ID": true, "AZURE_FEDERATED_TOKEN_FILE": true, "AZURE_AUTHORITY_HOST": true,
	streamTaskFileEnv: true, streamConnectionsFileEnv: true, streamResultFileEnv: true, attemptEpochEnv: true,
	TaskStateSocketEnv: true,
}

// engineEnvAllowed reports whether the variable kv, NAME=value, reaches the
// engine: a name of engineEnvNames, or an XDG base directory, which the
// per-attempt HOME sets.
func engineEnvAllowed(kv string) bool {
	name, _, _ := strings.Cut(kv, "=")
	return engineEnvNames[name] || strings.HasPrefix(name, "XDG_")
}

// errStreamSpec marks a stream spec the agent cannot hand to the engine.
var errStreamSpec = errors.New("stream task")

// allowedEngineEnv is the entries of base that engineEnvAllowed keeps, one
// per name: the last, which is the one a process would see, since the agent
// appends its per-attempt TMPDIR and HOME after the inherited ones. O(len
// base).
func allowedEngineEnv(base []string) []string {
	last := make(map[string]int, len(engineEnvNames))
	for i, kv := range base {
		if engineEnvAllowed(kv) {
			name, _, _ := strings.Cut(kv, "=")
			last[name] = i
		}
	}
	env := make([]string, 0, len(last)+4)
	for i, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		if j, ok := last[name]; ok && j == i {
			env = append(env, kv)
		}
	}
	return env
}

// streamEnv writes the engine's contract files for a stream task and returns
// the environment the engine starts with: the entries of base that
// allowedEngineEnv keeps, plus the contract variables. conns are the task's resolved connection URIs by id;
// the file holds the ones the task declares. The stream spec is the engine's:
// the agent only checks it is JSON. The files go in a fresh 0700 directory
// under tmpRoot (the system's when empty); the caller removes dir after the
// engine exits. limits go in the task file unless they are the zero value.
func streamEnv(spec *agentv1.TaskSpec, base []string, conns map[string]string, limits streamLimits, tmpRoot, resultPath string) (env []string, dir string, err error) {
	raw := strings.TrimSpace(spec.GetStreamJson())
	if raw == "" {
		return nil, "", fmt.Errorf("%w %q has no stream spec", errStreamSpec, spec.GetTaskId())
	}
	if !json.Valid([]byte(raw)) {
		return nil, "", fmt.Errorf("%w %q: the stream spec is not valid JSON", errStreamSpec, spec.GetTaskId())
	}
	typed, err := typedConnections(spec.GetTaskId(), conns, spec.GetDeclaredConnections())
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
	if limits != (streamLimits{}) {
		task.Version, task.Limits = streamTaskFileVersionLimits, &limits
	}
	if err := writePrivateJSON(taskPath, task); err != nil {
		return nil, dir, err
	}
	if err := writePrivateJSON(connPath, streamConnectionsFile{Connections: typed}); err != nil {
		return nil, dir, err
	}
	env = allowedEngineEnv(base)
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

// typedConnections parses the declared connections into their typed fields.
// A connection declared twice is written once. No error carries a value.
func typedConnections(taskID string, conns map[string]string, declared []string) (map[string]typedConnection, error) {
	out := make(map[string]typedConnection, len(declared))
	for _, id := range declared {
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
