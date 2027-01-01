// Package streams compiles the streams: section of dexaflow.yaml into Dexa
// Engine tasks (ADR 0126). Each stream becomes a task group of its name
// holding a plan, a data and a commit task (ADR 0127 item 1), all of type
// stream, with the SQL transform resolved from the project at compile time,
// so the compiled dag.json is the whole definition and nothing reads the
// project again at run time.
//
// A stream reaches a DAG two ways. A project with streams and no DAG file is
// compiled here alone, with no Python parser (Compile). A dag.py places a
// stream with stream(name), which the parser emits as a placeholder task the
// compiler replaces with the stream's tasks (Expand), the way a dbt group is
// expanded (ADR 0043).
package streams

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/dexadata/dexaflow/internal/domain"
)

// ConventionDir is the directory, next to dexaflow.yaml, where a stream with
// no transform block finds its SQL as <name>.sql.
const ConventionDir = "streams"

// MaxSQLBytes bounds a stream's SQL. The text is carried in dag.json, which
// the server stores for every version, so a file of this size is already far
// past a hand written transform.
const MaxSQLBytes = 256 << 10

// Role task ids are <stream id>.<role>; with several data tasks, data task
// i is <stream id>.data_<i>.

// ResolveSQL returns the transform SQL of the stream name: the inline sql,
// the file named by sql_file, or the convention file streams/<name>.sql,
// read relative to dir. It returns "" when the stream has none. A transform
// block and a convention file at once is an error, since the reader of the
// project could not tell which one runs; so is a file that is missing,
// empty, not a regular file, larger than MaxSQLBytes or reached through a
// link that leads outside dir.
func ResolveSQL(dir, name string, s *domain.StreamConfig) (string, error) {
	field := "streams." + name + ".transform"
	convention := filepath.Join(ConventionDir, name+".sql")
	conventionPath := filepath.Join(dir, convention)
	_, statErr := os.Lstat(conventionPath)
	hasConvention := statErr == nil
	conventionShown := filepath.ToSlash(convention)

	switch {
	case s.Transform != nil && s.Transform.SQL != "":
		if hasConvention {
			return "", bothForms(field+".sql", conventionShown)
		}
		if err := checkBound(field+".sql", s.Transform.SQL); err != nil {
			return "", err
		}
		return s.Transform.SQL, nil
	case s.Transform != nil && s.Transform.SQLFile != "":
		if hasConvention && filepath.Clean(s.Transform.SQLFile) != convention {
			return "", bothForms(field+".sql_file", conventionShown)
		}
		return readSQL(dir, s.Transform.SQLFile, field+".sql_file "+s.Transform.SQLFile)
	case hasConvention:
		return readSQL(dir, convention, conventionShown)
	}
	return "", nil
}

// CheckSize refuses a source query larger than MaxSQLBytes: like the
// transform, it is carried in dag.json for every version.
func CheckSize(name string, s *domain.StreamConfig) error {
	return checkBound("streams."+name+".source.query", s.Source.Query)
}

func checkBound(field, sql string) error {
	if len(sql) > MaxSQLBytes {
		return fmt.Errorf("%w: %s is larger than %d bytes", domain.ErrInvalidStream, field, MaxSQLBytes)
	}
	return nil
}

func bothForms(field, convention string) error {
	return fmt.Errorf("%w: %s and %s both give the stream's SQL; keep one", domain.ErrInvalidStream, field, convention)
}

// readSQL reads rel under dir, refusing what ResolveSQL documents. what
// names the file in errors.
func readSQL(dir, rel, what string) (string, error) {
	path := filepath.Join(dir, rel)
	if err := insideProject(dir, path); err != nil {
		return "", fmt.Errorf("%w: %s %w", domain.ErrInvalidStream, what, err)
	}
	st, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %w", domain.ErrInvalidStream, what, err)
	}
	if !st.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %s is not a regular file", domain.ErrInvalidStream, what)
	}
	if st.Size() > MaxSQLBytes {
		return "", fmt.Errorf("%w: %s is larger than %d bytes", domain.ErrInvalidStream, what, MaxSQLBytes)
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: a project path, checked to stay inside the project above.
	if err != nil {
		return "", fmt.Errorf("%w: %s: %w", domain.ErrInvalidStream, what, err)
	}
	if strings.TrimSpace(string(data)) == "" {
		return "", fmt.Errorf("%w: %s is empty", domain.ErrInvalidStream, what)
	}
	return string(data), nil
}

// insideProject refuses a path whose real location, links resolved, is
// outside the real project directory. A missing path passes: the stat that
// follows reports it with its own words.
func insideProject(dir, path string) error {
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return fmt.Errorf("cannot resolve the project directory: %w", err)
	}
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil //nolint:nilerr // a missing file is reported by the stat that follows
	}
	rel, err := filepath.Rel(realDir, realPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("leads outside the project (to %s)", realPath)
	}
	return nil
}

// Input is one stream to render.
type Input struct {
	// Name is the stream's key under streams:.
	Name string
	// ID is the task group id, the prefix of the task ids. Empty means
	// Name; a stream placed inside a dag.py task group carries the group's
	// prefix here.
	ID string
	// Parent is the enclosing task group of a stream placed inside one.
	Parent string
	Config *domain.StreamConfig
	// SQL is the resolved transform (ResolveSQL), "" for none.
	SQL string
	// Upstream are the task ids the plan task waits for.
	Upstream []string
}

// Render returns the plan, data and commit tasks of one stream, in that
// order, its task group (ADR 0126 item 12) and its definition, the entry of
// DAGSpec.Streams under in.Name. The plan waits for in.Upstream, every data
// task for the plan, and the commit for every data task. A stream with
// data_tasks N > 1 renders N data tasks, <id>.data_0 to <id>.data_<N-1>
// with index 0 to N-1 (the static fan out of ADR 0126 item 11, the shape a
// dbt group expands to), and its commit runs under
// none_failed_min_one_success: a data task the plan left without a split
// skips itself, which must not skip the commit, while a failed one still
// stops it. One data task keeps the id <id>.data and the default rule.
// Every task declares the stream's connections, sorted and once each, and
// names the stream and its role only, so dag.json holds the definition and
// its SQL once per stream.
func Render(in Input) ([]domain.TaskSpec, domain.TaskGroupSpec, domain.StreamSpec) {
	id := in.ID
	if id == "" {
		id = in.Name
	}
	def := spec(in.Config, in.SQL)
	n := def.DataTaskCount()
	conns := Connections(in.Config)
	task := func(taskID string, role domain.StreamRole, index int, deps []string) domain.TaskSpec {
		return domain.TaskSpec{
			TaskID:      taskID,
			Type:        domain.TaskTypeStream,
			DependsOn:   slices.Clone(deps),
			TaskGroup:   id,
			Connections: slices.Clone(conns),
			Stream:      &domain.TaskStream{Name: in.Name, Role: role, Index: index},
		}
	}
	planID := id + "." + string(domain.StreamRolePlan)
	tasks := make([]domain.TaskSpec, 0, n+2)
	tasks = append(tasks, task(planID, domain.StreamRolePlan, 0, in.Upstream))
	dataIDs := make([]string, 0, n)
	for i := range n {
		dataID := id + "." + string(domain.StreamRoleData)
		if n > 1 {
			dataID += "_" + strconv.Itoa(i)
		}
		tasks = append(tasks, task(dataID, domain.StreamRoleData, i, []string{planID}))
		dataIDs = append(dataIDs, dataID)
	}
	commit := task(id+"."+string(domain.StreamRoleCommit), domain.StreamRoleCommit, 0, dataIDs)
	// The commit task names the load mode, so a merge shows as one in the
	// grid and the graph without a task of its own (its id is unchanged).
	commit.DisplayName = string(domain.StreamRoleCommit) + " · " + string(def.Mode)
	if n > 1 {
		commit.TriggerRule = domain.TriggerRuleNoneFailedMinOneSuccess
	}
	tasks = append(tasks, commit)
	return tasks, domain.TaskGroupSpec{GroupID: id, Parent: in.Parent}, def
}

// Connections returns the managed connections a stream uses, sorted, each
// once.
func Connections(s *domain.StreamConfig) []string {
	conns := []string{s.Source.Connection, s.Sink.Connection}
	if s.Sink.Catalog != nil {
		conns = append(conns, s.Sink.Catalog.Connection)
	}
	slices.Sort(conns)
	return slices.Compact(conns)
}

func spec(s *domain.StreamConfig, sql string) domain.StreamSpec {
	out := domain.StreamSpec{
		Source: domain.StreamSource{
			ConnID: s.Source.Connection,
			Table:  s.Source.Table,
			Query:  s.Source.Query,
		},
		Sink: domain.StreamSink{
			ConnID: s.Sink.Connection,
			Path:   s.Sink.Path,
			Format: orDefault(s.Sink.Format, domain.StreamFormatParquet),
			Table:  s.Sink.Table,
		},
		Mode:             orDefault(s.Mode, domain.StreamModeReplace),
		Key:              slices.Clone(s.MergeKey()),
		CursorColumn:     s.CursorColumn,
		OnSchemaChange:   schemaChange(s.OnSchemaChange),
		UnknownTypes:     s.UnknownTypes,
		OnBadValue:       s.OnBadValue,
		SafetyLagSeconds: cloneInt(s.SafetyLagSeconds),
	}
	if p := s.Sink.PartitionBy; p != nil {
		out.Sink.PartitionBy = &domain.StreamPartitionBy{Field: p.Field, Granularity: orDefault(p.Granularity, "day")}
	}
	out.Sink.ClusterBy = slices.Clone(s.Sink.ClusterBy)
	if c := s.Sink.Catalog; c != nil {
		out.Sink.Catalog = &domain.StreamCatalog{
			ConnID:    c.Connection,
			Namespace: strings.Split(c.Namespace, "."),
			Table:     c.Table,
		}
	}
	if s.DataTasks > 1 {
		out.DataTasks = s.DataTasks
	}
	if sql != "" {
		out.Transform = &domain.StreamTransform{SQL: sql}
	}
	return out
}

// schemaChange is the setting the engine gets: fail when unset, and dbt's
// ignore for its earlier name ignore_new.
func schemaChange(c domain.StreamSchemaChange) domain.StreamSchemaChange {
	switch c {
	case "":
		return domain.StreamSchemaFail
	case domain.StreamSchemaIgnoreNew:
		return domain.StreamSchemaIgnore
	default:
		return c
	}
}

func orDefault[T ~string](v, def T) T {
	if v == "" {
		return def
	}
	return v
}
