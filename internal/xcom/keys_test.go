package xcom

import (
	"context"
	"errors"
	"testing"
)

type listingIndex struct{ fakeIndexForKeys }

type fakeIndexForKeys struct{}

func (fakeIndexForKeys) RecordXCom(context.Context, IndexEntry) error { return nil }

func (listingIndex) ListXComKeys(_ context.Context, _, _ string, ids []string) ([]TaskKeys, error) {
	out := make([]TaskKeys, len(ids))
	for i, id := range ids {
		out[i] = TaskKeys{TaskID: id, Complete: true}
	}
	return out, nil
}

func TestListKeysNeedsAListingIndex(t *testing.T) {
	if _, err := NewService(nil, fakeIndexForKeys{}, 0).ListKeys(context.Background(), "t", "r", []string{"a"}); !errors.Is(err, ErrKeysUnsupported) {
		t.Errorf("err = %v, want ErrKeysUnsupported", err)
	}
	got, err := NewService(nil, listingIndex{}, 0).ListKeys(context.Background(), "t", "r", []string{"a"})
	if err != nil || len(got) != 1 || got[0].TaskID != "a" {
		t.Errorf("ListKeys = %v, %v", got, err)
	}
}

// TestKeysComplete pins which tasks stored every key they pushed (#3110).
func TestKeysComplete(t *testing.T) {
	cases := []struct {
		state   string
		started bool
		want    bool
	}{
		{"success", true, true},
		{"skipped", false, true},
		{"upstream_failed", false, true},
		{"removed", false, true},
		{"skipped", true, false},
		{"failed", true, false},
		{"running", true, false},
		{"up_for_retry", true, false},
	}
	for _, c := range cases {
		if got := KeysComplete(c.state, c.started); got != c.want {
			t.Errorf("KeysComplete(%q, started %v) = %v, want %v", c.state, c.started, got, c.want)
		}
	}
}
