package lineage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/dexadata/dexaflow/internal/lineage/dataset"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// TaskRef names one task of one DAG run, for the lookup of its datasets.
type TaskRef struct {
	TenantID string
	DagID    string
	RunID    string
	TaskID   string
}

// DatasetSource returns the input and output datasets a task that succeeded
// reported (ADR 0059 Amendment C). Nil lists with a nil error mean the task
// reported none.
type DatasetSource interface {
	TaskDatasets(ctx context.Context, ref TaskRef) (inputs, outputs []Dataset, err error)
}

// XComFetcher reads one XCom value; *xcom.Service implements it.
type XComFetcher interface {
	Fetch(ctx context.Context, key xcom.Key) (xcom.Entry, error)
}

// XComDatasets reads the dataset report the agent stored as the reserved
// dataset.XComKey XCom of the task's last successful try.
type XComDatasets struct {
	xcoms XComFetcher
}

var _ DatasetSource = XComDatasets{}

// NewXComDatasets returns a DatasetSource over xcoms.
func NewXComDatasets(xcoms XComFetcher) XComDatasets {
	return XComDatasets{xcoms: xcoms}
}

// TaskDatasets reads and names the task's report. A relation the naming
// conventions cannot name is left out (see dataset.Name).
func (x XComDatasets) TaskDatasets(ctx context.Context, ref TaskRef) (inputs, outputs []Dataset, err error) {
	entry, err := x.xcoms.Fetch(ctx, xcom.Key{
		TenantID: ref.TenantID, DagID: ref.DagID, RunID: ref.RunID, TaskID: ref.TaskID, Name: dataset.XComKey,
	})
	if errors.Is(err, xcom.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("reading the dataset report: %w", err)
	}
	var report dataset.Report
	if err := json.Unmarshal(entry.Value, &report); err != nil {
		return nil, nil, fmt.Errorf("decoding the dataset report: %w", err)
	}
	if err := report.Check(); err != nil {
		return nil, nil, err
	}
	// The agent cuts a report already; a report from anywhere else is held
	// to the same bound.
	report.Trim()
	return named(report.Location, report.Inputs), named(report.Location, report.Outputs), nil
}

func named(loc dataset.Location, rels []dataset.Relation) []Dataset {
	var out []Dataset
	for _, rel := range rels {
		if ns, name, ok := dataset.Name(loc, rel); ok {
			out = append(out, Dataset{Namespace: ns, Name: name})
		}
	}
	return out
}
