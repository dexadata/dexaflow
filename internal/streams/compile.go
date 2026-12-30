package streams

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/dexadata/dexaflow/internal/domain"
)

// PlaceholderType is the transient task type the parser emits for
// stream(name) in a dag.py. Expand replaces every one; it never reaches a
// finished dag.json, and the dag.json schema does not accept it.
const PlaceholderType domain.TaskType = "stream_group"

// DefaultMaxActiveRuns is the active run limit of a streams-only DAG that
// sets none: two active runs of one stream cannot both commit (ADR 0127), so
// a second one would only fail at its commit.
const DefaultMaxActiveRuns = 1

// Meta is what a streams-only DAG takes from outside the project file.
type Meta struct {
	DagVersion string
	Image      string
}

// Compile builds the dag.json of a project whose whole DAG is its streams:
// the dag: block of dexaflow.yaml and one task group per stream, in name
// order, the streams independent of each other. No Python runs.
func Compile(dir string, cfg *domain.DexaflowConfig, meta Meta) (domain.DAGSpec, error) {
	if len(cfg.Streams) == 0 {
		return domain.DAGSpec{}, errors.New("the project declares no streams")
	}
	spec := domain.DAGSpec{
		SchemaVersion: "1.0",
		DagID:         cfg.DagID,
		DagVersion:    meta.DagVersion,
		Image:         meta.Image,
		Owner:         cfg.Owner,
		Description:   cfg.Description,
		Tags:          slices.Clone(cfg.Tags),
		MaxActiveRuns: DefaultMaxActiveRuns,
		Connections:   slices.Clone(cfg.Connections),
		Variables:     slices.Clone(cfg.Variables),
	}
	if err := applyDAGFields(&spec, cfg.DAG); err != nil {
		return domain.DAGSpec{}, err
	}
	for _, name := range cfg.StreamNames() {
		s := cfg.Streams[name]
		sql, err := Prepare(dir, name, s, spec.MaxActiveRuns)
		if err != nil {
			return domain.DAGSpec{}, err
		}
		tasks, group, def := Render(Input{Name: name, Config: s, SQL: sql})
		define(&spec, name, def)
		spec.Tasks = append(spec.Tasks, tasks...)
		spec.TaskGroups = append(spec.TaskGroups, group)
		spec.Connections = declare(spec.Connections, Connections(s))
	}
	return spec, nil
}

// applyDAGFields copies the dag: block onto spec.
func applyDAGFields(spec *domain.DAGSpec, d *domain.DAGConfig) error {
	if d == nil {
		return nil
	}
	if d.Schedule != nil {
		schedule := *d.Schedule
		spec.Schedule = &schedule
	}
	if d.StartDate != "" {
		start, err := domain.NormalizeStartDate(d.StartDate)
		if err != nil {
			return fmt.Errorf("dag.start_date %q: %w", d.StartDate, err)
		}
		spec.StartDate = start
	}
	if d.Catchup != nil {
		spec.Catchup = *d.Catchup
	}
	if d.MaxActiveRuns > 0 {
		spec.MaxActiveRuns = d.MaxActiveRuns
	}
	return nil
}

// Warnings returns, for a parsed spec, what dag.py set on a stream
// placeholder that its tasks cannot honor: a task on_failure_callback,
// usually inherited from default_args, never runs on a stream task, which
// runs no Python. The DAG's own callbacks and alerts still fire.
func Warnings(spec *domain.DAGSpec) []string {
	var out []string
	for _, t := range spec.Tasks {
		if t.Type == PlaceholderType && t.OnFailureCallback {
			out = append(out, fmt.Sprintf("stream(%q) has a task on_failure_callback (often from default_args), "+
				"which does not run on stream tasks; use the DAG's on_failure_callback or alerts: instead", placeholderName(t)))
		}
	}
	return out
}

// HasPlaceholders reports whether a parsed spec places any stream.
func HasPlaceholders(spec *domain.DAGSpec) bool {
	return slices.ContainsFunc(spec.Tasks, func(t domain.TaskSpec) bool { return t.Type == PlaceholderType })
}

// Expand replaces each stream placeholder of a parsed dag.py with the
// stream's plan, data and commit tasks. The placeholder's upstream becomes
// the plan's, the tasks that depended on the placeholder depend on the
// commit, and the task groups wired to the placeholder are wired to the
// plan or the commit the same way. The stream's connections join the DAG's
// declared set. Every declared stream must be placed exactly once and every
// placed stream declared, so a stream never silently drops out of a DAG.
func Expand(dir string, cfg *domain.DexaflowConfig, spec *domain.DAGSpec) error {
	placed := map[string]string{} // stream name -> placeholder task id
	out := make([]domain.TaskSpec, 0, len(spec.Tasks)+2*len(cfg.Streams))
	plans := map[string]string{}   // placeholder id -> plan task id
	commits := map[string]string{} // placeholder id -> commit task id
	for _, t := range spec.Tasks {
		if t.Type != PlaceholderType {
			out = append(out, t)
			continue
		}
		name := placeholderName(t)
		if prev, dup := placed[name]; dup {
			return fmt.Errorf("stream %q is placed twice in the DAG file (tasks %s and %s); place each stream once", name, prev, t.TaskID)
		}
		placed[name] = t.TaskID
		s, ok := cfg.Streams[name]
		if !ok || s == nil {
			return fmt.Errorf("the DAG file places stream(%q) but dexaflow.yaml has no streams.%s", name, name)
		}
		sql, err := Prepare(dir, name, s, spec.MaxActiveRuns)
		if err != nil {
			return err
		}
		tasks, group, def := Render(Input{Name: name, ID: t.TaskID, Parent: t.TaskGroup, Config: s, SQL: sql, Upstream: t.DependsOn})
		define(spec, name, def)
		inherit(tasks, t)
		out = append(out, tasks...)
		spec.TaskGroups = append(spec.TaskGroups, group)
		spec.Connections = declare(spec.Connections, Connections(s))
		plans[t.TaskID] = tasks[0].TaskID
		commits[t.TaskID] = tasks[len(tasks)-1].TaskID
	}
	var missing []string
	for _, name := range cfg.StreamNames() {
		if _, ok := placed[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("dexaflow.yaml declares streams the DAG file never places: %s; "+
			"add stream(\"<name>\") from dexaflow to the DAG file, or remove the stream",
			strings.Join(missing, ", "))
	}
	// The DAG file left the limit unset (the server would take 16): a
	// stream asks for one active run, as a streams-only DAG gets.
	if len(placed) > 0 && spec.MaxActiveRuns == 0 {
		spec.MaxActiveRuns = DefaultMaxActiveRuns
	}
	for i := range out {
		out[i].DependsOn = replaceIDs(out[i].DependsOn, commits)
	}
	for i := range spec.TaskGroups {
		g := &spec.TaskGroups[i]
		g.UpstreamTaskIDs = replaceIDs(g.UpstreamTaskIDs, commits)
		g.DownstreamTaskIDs = replaceIDs(g.DownstreamTaskIDs, plans)
	}
	spec.Tasks = out
	return nil
}

// Prepare runs the checks a stream must pass before it renders, the sink's
// class, the size of its query and the active run limit, and resolves its
// SQL. runs is the DAG's max_active_runs, zero when unset or not known yet.
func Prepare(dir, name string, s *domain.StreamConfig, runs int) (string, error) {
	if err := CheckSink(name, s); err != nil {
		return "", err
	}
	if err := CheckSize(name, s); err != nil {
		return "", err
	}
	if s.CursorColumn != "" && runs > 1 {
		return "", fmt.Errorf("%w: streams.%s is incremental, and two active runs of it cannot both commit (ADR 0127); "+
			"set max_active_runs to 1 for this DAG", domain.ErrInvalidStream, name)
	}
	return ResolveSQL(dir, name, s)
}

// inherit copies to a stream's tasks what dag.py set on its placeholder:
// the trigger rule on the plan, which takes the placeholder's upstream, the
// pool and pool slots on every data task, each of which holds its own
// source connections (ADR 0128 item 4), and the retry, timeout and
// depends_on_past settings on every task, each with its own copy, the way
// default_args reach every operator. The commit keeps the trigger rule
// Render gave it. Anything else set on the placeholder is not carried;
// Warnings names what a user would miss.
func inherit(tasks []domain.TaskSpec, p domain.TaskSpec) {
	tasks[0].TriggerRule = p.TriggerRule
	for i := range tasks {
		if tasks[i].Stream.Role == domain.StreamRoleData {
			tasks[i].Pool = p.Pool
			tasks[i].PoolSlots = p.PoolSlots
		}
		tasks[i].Retries = cloneInt(p.Retries)
		tasks[i].RetryDelaySeconds = cloneInt(p.RetryDelaySeconds)
		tasks[i].RetryExponentialBackoff = p.RetryExponentialBackoff
		tasks[i].MaxRetryDelaySeconds = cloneInt(p.MaxRetryDelaySeconds)
		tasks[i].ExecutionTimeoutSeconds = cloneInt(p.ExecutionTimeoutSeconds)
		tasks[i].DependsOnPast = p.DependsOnPast
		tasks[i].WaitForDownstream = p.WaitForDownstream
		tasks[i].IgnoreFirstDependsOnPast = p.IgnoreFirstDependsOnPast
	}
}

func cloneInt(v *int) *int {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// placeholderName is the stream a placeholder places: the name the parser
// recorded, or its task id when it recorded none.
func placeholderName(t domain.TaskSpec) string {
	if t.Stream != nil && t.Stream.Name != "" {
		return t.Stream.Name
	}
	return t.TaskID
}

// replaceIDs maps each id found in repl to its replacement, keeping order
// and dropping a repeat the mapping creates.
func replaceIDs(ids []string, repl map[string]string) []string {
	if len(ids) == 0 || len(repl) == 0 {
		return ids
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if r, ok := repl[id]; ok {
			id = r
		}
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// declare appends to declared each of conns it does not hold yet.
func declare(declared, conns []string) []string {
	for _, c := range conns {
		if !slices.Contains(declared, c) {
			declared = append(declared, c)
		}
	}
	return declared
}

// define stores a stream's definition once, at DAG level, under its name.
func define(spec *domain.DAGSpec, name string, def domain.StreamSpec) {
	if spec.Streams == nil {
		spec.Streams = map[string]domain.StreamSpec{}
	}
	spec.Streams[name] = def
}
