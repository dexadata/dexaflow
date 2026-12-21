package config

import (
	"strings"
	"testing"
)

// The #1930 switches bind from the environment, with today's behavior as
// the default.
func TestLoadServerReadsUIBehaviorFromEnv(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if c.UI.HidePausedDagsByDefault || c.UI.RequireConfirmationDagChange || c.UI.DefaultWrap ||
		c.UI.DashboardAlert != "" || c.UI.RerunWithLatestVersion != "" || c.UI.ExternalLogURL != "" {
		t.Errorf("defaults = %+v, want every #1930 switch off", c.UI)
	}
	t.Setenv("LEOFLOW_UI_HIDE_PAUSED_DAGS_BY_DEFAULT", "true")
	t.Setenv("DEXAFLOW_UI_REQUIRE_CONFIRMATION_DAG_CHANGE", "true")
	t.Setenv("DEXAFLOW_UI_DEFAULT_WRAP", "true")
	t.Setenv("DEXAFLOW_UI_DASHBOARD_ALERT", `[{"text":"Maintenance at 22:00","category":"info"}]`)
	t.Setenv("DEXAFLOW_UI_RERUN_WITH_LATEST_VERSION", "false")
	t.Setenv("DEXAFLOW_UI_EXTERNAL_LOG_URL", "https://kibana.example/app?q={dag_id}")
	t.Setenv("DEXAFLOW_UI_EXTERNAL_LOG_NAME", "Kibana")
	c, err = LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	u := c.UI
	if !u.HidePausedDagsByDefault || !u.RequireConfirmationDagChange || !u.DefaultWrap ||
		!strings.Contains(u.DashboardAlert, "Maintenance") || u.RerunWithLatestVersion != "false" ||
		u.ExternalLogURL != "https://kibana.example/app?q={dag_id}" || u.ExternalLogName != "Kibana" {
		t.Errorf("UI = %+v, want the values from the environment", u)
	}
}

func TestValidateUIBehavior(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*UISection)
		wantErr string
	}{
		{"unset", func(*UISection) {}, ""},
		{"alerts", func(u *UISection) {
			u.DashboardAlert = `[{"text":"a","category":"info"},{"text":"b","category":"error"}]`
		}, ""},
		{"alert not json", func(u *UISection) { u.DashboardAlert = `[{` }, "ui.dashboard_alert"},
		{"alert not an array", func(u *UISection) { u.DashboardAlert = `{"text":"a"}` }, "ui.dashboard_alert"},
		{"alert null", func(u *UISection) { u.DashboardAlert = `null` }, "not null"},
		{"alert empty text", func(u *UISection) { u.DashboardAlert = `[{"text":" ","category":"info"}]` }, "text"},
		{"alert bad category", func(u *UISection) { u.DashboardAlert = `[{"text":"a","category":"danger"}]` }, "category"},
		{"alert unknown key", func(u *UISection) { u.DashboardAlert = `[{"text":"a","category":"info","html":"x"}]` }, "html"},
		{"rerun true", func(u *UISection) { u.RerunWithLatestVersion = "true" }, ""},
		{"rerun typo", func(u *UISection) { u.RerunWithLatestVersion = "yes" }, "ui.rerun_with_latest_version"},
		{"external log", func(u *UISection) {
			u.ExternalLogURL = "https://grafana.example/explore?dag={dag_id}&run={run_id}&task={task_id}&try={try_number}&mi={map_index}"
			u.ExternalLogName = "Grafana"
		}, ""},
		{"external log unknown placeholder", func(u *UISection) { u.ExternalLogURL = "https://g.example/{dag}" }, "{dag}"},
		{"external log javascript", func(u *UISection) { u.ExternalLogURL = "javascript:alert({dag_id})" }, "ui.external_log_url"},
		{"external log relative", func(u *UISection) { u.ExternalLogURL = "/logs/{dag_id}" }, "ui.external_log_url"},
		{"name without url", func(u *UISection) { u.ExternalLogName = "Kibana" }, "ui.external_log_name"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &ServerConfig{}
			c.Auth.JWT.Secret = testJWTSecret
			tc.mutate(&c.UI)
			err := c.Validate()
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("Validate() = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("Validate() = %v, want an error mentioning %q", err, tc.wantErr)
			}
		})
	}
}
