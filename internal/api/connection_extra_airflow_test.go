package api

import (
	"encoding/json"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestRedactExtraWritesItAsAirflowDoes is #3112. Airflow's ConnectionResponse
// loads extra, redacts it and writes it back with Python's json.dumps: the
// keys in the order they were stored, ", " and ": " between them, non-ASCII
// escaped, and no HTML escaping. Dexaflow wrote Go's compact, key-sorted form.
func TestRedactExtraWritesItAsAirflowDoes(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"sslmode":"require"}`, `{"sslmode": "require"}`},
		{`{"b": 1, "a": 2.5, "c": [true, null, {}], "d": []}`, `{"b": 1, "a": 2.5, "c": [true, null, {}], "d": []}`},
		{`{"z":{"token":"x","keep":"<a&b>"},"y":"\u00e9\ud83d\ude00\n"}`,
			`{"z": {"token": "***", "keep": "<a&b>"}, "y": "\u00e9\ud83d\ude00\n"}`},
		{`{"opts":[{"password":"p"}],"schema":"public"}`, `{"opts": [{"password": "***"}], "schema": "public"}`},
	} {
		if got := redactExtra(tc.in); got != tc.want {
			t.Errorf("redactExtra(%s)\n got %s\nwant %s", tc.in, got, tc.want)
		}
	}
}

// A connection reads team_name, null with no teams, as Airflow 3.3's
// ConnectionResponse does (#3112).
func TestConnectionReadsTeamName(t *testing.T) {
	b, err := json.Marshal(toConnectionDTO(domain.Connection{ConnID: "c", ConnType: "http"}))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if v, ok := m["team_name"]; !ok || v != nil {
		t.Errorf("team_name = %#v (present %v), want null", v, ok)
	}
}
