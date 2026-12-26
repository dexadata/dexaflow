package dbt

import (
	"strings"
	"testing"
)

// A fused group's dbt build runs under the runtime's resume step, after the
// profile step and with every flag of the command (#569); node tasks, an
// image's own profiles.yml and resume_retries: false keep the plain command.
func TestRenderResumesFusedGroups(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want string
	}{
		{"managed connection", Options{Granularity: GranularityFolder, Connection: "wh", Profile: "shop", ProjectDir: "transform", Resume: true},
			"python -m leoflow_runtime --dbt-profile wh shop && python -m leoflow_runtime --dbt-resume dbt build --select stg_a stg_b --project-dir transform"},
		{"lite default duckdb", Options{Granularity: GranularityLevel, Local: true, Profile: "shop", Resume: true},
			"python -m leoflow_runtime --dbt-default-duckdb shop dexaflow_local.duckdb && python -m leoflow_runtime --dbt-resume dbt build --select stg_a stg_b"},
		{"own profiles.yml", Options{Granularity: GranularityFolder, ProfilesDir: "transform", Resume: true},
			"dbt build --select stg_a stg_b --profiles-dir transform"},
		{"resume_retries false", Options{Granularity: GranularityFolder, Connection: "wh", Profile: "shop"},
			"python -m leoflow_runtime --dbt-profile wh shop && dbt build --select stg_a stg_b"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tasks, err := Render(loadManifest(t, "manifest_wide.json"), c.opts)
			if err != nil {
				t.Fatal(err)
			}
			var got string
			for _, task := range tasks {
				if strings.Contains(task.Entrypoint, "stg_a stg_b") {
					got = task.Entrypoint
				}
			}
			if got != c.want {
				t.Errorf("entrypoint = %q\nwant         %q", got, c.want)
			}
		})
	}
}

func TestRenderNodeTasksAreNotResumed(t *testing.T) {
	tasks, err := Render(loadManifest(t, "manifest_wide.json"), Options{Connection: "wh", Profile: "shop", Resume: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if strings.Contains(task.Entrypoint, "--dbt-resume") {
			t.Errorf("%s: %q", task.TaskID, task.Entrypoint)
		}
	}
}
