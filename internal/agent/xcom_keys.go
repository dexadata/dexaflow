package agent

import (
	"context"
	"encoding/json"
	"fmt"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// upstreamXComKeysFileEnv names the file holding the keys other than
// return_value that the task's ancestors stored, for ti.xcom_pull(key=...)
// (#3110). It is always a file, never the environment, so the return value map
// and its bounds are unchanged, and a runtime older than the file keeps
// refusing a pull with a key.
const upstreamXComKeysFileEnv = "LEOFLOW_UPSTREAM_XCOM_KEYS_FILE"

// maxUpstreamXComKeysBytes bounds the values the keys file carries. A value
// past it is listed as omitted and its pull raises, as a too large return
// value does (#2455). One value is at most 256 KiB.
const maxUpstreamXComKeysBytes = 8 << 20

// xcomKeysClient is the part of the AgentServiceClient the keys file needs.
type xcomKeysClient interface {
	xcomFetcher
	ListXComKeys(ctx context.Context, in *agentv1.ListXComKeysRequest, opts ...grpc.CallOption) (*agentv1.ListXComKeysResponse, error)
	FetchXComBatch(ctx context.Context, in *agentv1.FetchXComBatchRequest, opts ...grpc.CallOption) (*agentv1.FetchXComBatchResponse, error)
}

// upstreamKeysFile is the keys file as the runtime reads it. Complete names
// the ancestors whose keys are all there: a key they do not hold was never
// pushed and pulls as the default, as on Airflow. For any other ancestor a
// pull with a key the file does not hold raises, as before the file.
type upstreamKeysFile struct {
	Values   map[string]map[string]json.RawMessage `json:"values"`
	Complete map[string]bool                       `json:"complete"`
	Omitted  map[string][]string                   `json:"omitted,omitempty"`
}

// keyRef is one key of one ancestor.
type keyRef struct{ task, key string }

// xcomKeysEnv lists the keys the task's ancestors stored and writes their
// values, return_value aside, to a file in dir named by upstreamXComKeysFileEnv
// (#3110). nil when the task cannot pull, has no ancestor or no directory for
// the file, or when the control plane does not list keys (Unimplemented), so
// the runtime answers as before.
func xcomKeysEnv(ctx context.Context, client xcomKeysClient, spec *agentv1.TaskSpec, dir string) ([]string, error) {
	pullable := xcomPullable(spec)
	if client == nil || dir == "" || !pullsUpstreamXCom(spec) || len(pullable) == 0 {
		return nil, nil
	}
	file := upstreamKeysFile{Values: map[string]map[string]json.RawMessage{}, Complete: map[string]bool{}}
	var refs []keyRef
	for start := 0; start < len(pullable); start += maxXComBatchItems {
		chunk := pullable[start:min(start+maxXComBatchItems, len(pullable))]
		resp, err := client.ListXComKeys(ctx, &agentv1.ListXComKeysRequest{UpstreamTaskIds: chunk})
		if status.Code(err) == codes.Unimplemented {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("listing the xcom keys of the upstream tasks: %w", err)
		}
		for _, t := range resp.GetTasks() {
			file.Complete[t.GetUpstreamTaskId()] = t.GetComplete()
			for _, k := range t.GetKeys() {
				if k != "return_value" {
					refs = append(refs, keyRef{t.GetUpstreamTaskId(), k})
				}
			}
		}
	}
	if err := fetchKeyValues(ctx, client, refs, &file); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(file)
	if err != nil {
		return nil, fmt.Errorf("encoding the upstream xcom keys: %w", err)
	}
	path, err := writeXComFile(dir, "upstream_xcom_keys.json", encoded)
	if err != nil {
		return nil, err
	}
	return []string{upstreamXComKeysFileEnv + "=" + path}, nil
}

// noXComPushEnv tells the runtime the task's compiled do_xcom_push=False,
// which also comes from the DAG's default_args, so a multiple_outputs task
// pushes no item either (#3110). The agent already holds back its return value.
const noXComPushEnv = "LEOFLOW_NO_XCOM_PUSH"

// upstreamPullEnv is the XCom env of the task: the return value map
// (xcomByTaskEnv) and the keys file (xcomKeysEnv) ti.xcom_pull reads, and
// noXComPushEnv.
func (r *Runner) upstreamPullEnv(ctx context.Context, fetcher xcomFetcher, spec *agentv1.TaskSpec) ([]string, error) {
	env, err := xcomByTaskEnv(ctx, fetcher, spec, r.XComDir)
	if err != nil {
		return nil, err
	}
	if spec.GetNoXcomPush() {
		env = append(env, noXComPushEnv+"=1")
	}
	keys, err := xcomKeysEnv(ctx, r.Client, spec, r.XComDir)
	if err != nil {
		return nil, err
	}
	return append(env, keys...), nil
}

// keyValues collects the values of the keys into a keys file.
type keyValues struct {
	client xcomKeysClient
	file   *upstreamKeysFile
	size   int
}

// fetchKeyValues reads the values of refs into file, in batches, and one by
// one for what a batch defers or when the control plane has no batch. A value
// gone since it was listed (expired or cleared) makes its task incomplete, so
// its pull raises instead of reading as never pushed. Values past
// maxUpstreamXComKeysBytes are listed as omitted.
func fetchKeyValues(ctx context.Context, client xcomKeysClient, refs []keyRef, file *upstreamKeysFile) error {
	kv := &keyValues{client: client, file: file}
	for start := 0; start < len(refs); start += maxXComBatchItems {
		chunk := refs[start:min(start+maxXComBatchItems, len(refs))]
		batched, err := kv.batch(ctx, chunk)
		if err != nil {
			return err
		}
		if batched {
			continue
		}
		// No FetchXComBatch on the control plane: the rest one by one.
		for _, r := range refs[start:] {
			if err := kv.single(ctx, r); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// batch reads chunk in one FetchXComBatch, false when the control plane does
// not serve it.
func (kv *keyValues) batch(ctx context.Context, chunk []keyRef) (bool, error) {
	req := &agentv1.FetchXComBatchRequest{Items: make([]*agentv1.FetchXComRequest, len(chunk))}
	for i, r := range chunk {
		req.Items[i] = &agentv1.FetchXComRequest{UpstreamTaskId: r.task, Key: r.key}
	}
	resp, err := kv.client.FetchXComBatch(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("fetching the xcom keys of the upstream tasks: %w", err)
	}
	items := resp.GetItems()
	if len(items) != len(chunk) {
		return false, fmt.Errorf("fetching the xcom keys of the upstream tasks: %d values for %d keys", len(items), len(chunk))
	}
	for i, it := range items {
		switch {
		case !it.GetFound():
			kv.file.Complete[chunk[i].task] = false
		case it.GetDeferred():
			if err := kv.single(ctx, chunk[i]); err != nil {
				return false, err
			}
		default:
			kv.add(chunk[i], it.GetValue())
		}
	}
	return true, nil
}

// single reads one value with FetchXCom.
func (kv *keyValues) single(ctx context.Context, r keyRef) error {
	resp, err := kv.client.FetchXCom(ctx, &agentv1.FetchXComRequest{UpstreamTaskId: r.task, Key: r.key})
	if status.Code(err) == codes.NotFound {
		kv.file.Complete[r.task] = false
		return nil
	}
	if err != nil {
		return fmt.Errorf("fetching xcom %q of upstream %q: %w", r.key, r.task, err)
	}
	kv.add(r, resp.GetValue())
	return nil
}

// add puts one value in the file, or lists it as omitted past the bound.
func (kv *keyValues) add(r keyRef, value []byte) {
	f := kv.file
	if kv.size+len(value) > maxUpstreamXComKeysBytes {
		if f.Omitted == nil {
			f.Omitted = map[string][]string{}
		}
		f.Omitted[r.task] = append(f.Omitted[r.task], r.key)
		return
	}
	kv.size += len(value)
	if f.Values[r.task] == nil {
		f.Values[r.task] = map[string]json.RawMessage{}
	}
	f.Values[r.task][r.key] = value
}
