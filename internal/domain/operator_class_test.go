package domain

import "testing"

func TestAirflowClass(t *testing.T) {
	cases := []struct {
		name          string
		task          TaskSpec
		module, class string
	}{
		{"provider operator", TaskSpec{Type: TaskTypeAirflowOperator, OperatorClass: "airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator"},
			"airflow.providers.google.cloud.operators.bigquery", "BigQueryInsertJobOperator"},
		{"class without module", TaskSpec{Type: TaskTypeAirflowOperator, OperatorClass: "MyOperator"}, "", "MyOperator"},
		{"provider operator without class", TaskSpec{Type: TaskTypeAirflowOperator}, "", "airflow_operator"},
		{"python", TaskSpec{Type: TaskTypePython}, "airflow.providers.standard.operators.python", "PythonOperator"},
		{"branch", TaskSpec{Type: TaskTypePython, Branch: &BranchSpec{Kind: BranchKindBranch}}, "airflow.providers.standard.operators.python", "BranchPythonOperator"},
		{"short circuit", TaskSpec{Type: TaskTypePython, Branch: &BranchSpec{Kind: BranchKindShortCircuit}}, "airflow.providers.standard.operators.python", "ShortCircuitOperator"},
		{"bash", TaskSpec{Type: TaskTypeBash}, "airflow.providers.standard.operators.bash", "BashOperator"},
		{"marker", TaskSpec{Type: TaskTypeBash, ExternalTaskMarker: &ExternalTaskMarkerSpec{ExternalDagID: "d", ExternalTaskID: "t"}}, "airflow.providers.standard.sensors.external_task", "ExternalTaskMarker"},
		{"external wait", TaskSpec{Type: TaskTypeExternalWait}, "airflow.providers.standard.sensors.external_task", "ExternalTaskSensor"},
		{"trigger", TaskSpec{Type: TaskTypeTriggerDagRun}, "airflow.providers.standard.operators.trigger_dagrun", "TriggerDagRunOperator"},
		{"latest only", TaskSpec{Type: TaskTypeLatestOnly}, "airflow.providers.standard.operators.latest_only", "LatestOnlyOperator"},
		{"weekday", TaskSpec{Type: TaskTypeTimeBranch, TimeBranch: &TimeBranchSpec{Kind: TimeBranchDayOfWeek}}, "airflow.providers.standard.operators.weekday", "BranchDayOfWeekOperator"},
		{"datetime branch", TaskSpec{Type: TaskTypeTimeBranch, TimeBranch: &TimeBranchSpec{Kind: TimeBranchDateTime}}, "airflow.providers.standard.operators.datetime", "BranchDateTimeOperator"},
		{"time branch without spec", TaskSpec{Type: TaskTypeTimeBranch}, "", "time_branch"},
		{"time sensor", TaskSpec{Type: TaskTypeTimeWait, TimeWait: &TimeWaitSpec{Kind: TimeWaitTimeOfDay}}, "airflow.providers.standard.sensors.time", "TimeSensor"},
		{"time wait without spec", TaskSpec{Type: TaskTypeTimeWait}, "", "time_wait"},
		{"unknown type", TaskSpec{Type: "custom"}, "", "custom"},
	}
	for _, tc := range cases {
		module, class := tc.task.AirflowClass()
		if module != tc.module || class != tc.class {
			t.Errorf("%s: AirflowClass = %q %q, want %q %q", tc.name, module, class, tc.module, tc.class)
		}
		if got := tc.task.OperatorName(); got != tc.class {
			t.Errorf("%s: OperatorName = %q, want %q", tc.name, got, tc.class)
		}
	}
}

func TestLegacyOperatorName(t *testing.T) {
	cases := map[string]string{
		"python":                    "PythonOperator",
		"bash":                      "BashOperator",
		"external_wait":             "ExternalTaskSensor",
		"trigger_dag_run":           "TriggerDagRunOperator",
		"latest_only":               "LatestOnlyOperator",
		"airflow_operator":          "airflow_operator", // the class was never stored
		"time_wait":                 "time_wait",
		"on_failure":                "on_failure", // a callback row's kind
		"dag_callback":              "dag_callback",
		"BigQueryInsertJobOperator": "BigQueryInsertJobOperator",
		"":                          "",
	}
	for stored, want := range cases {
		if got := LegacyOperatorName(stored); got != want {
			t.Errorf("LegacyOperatorName(%q) = %q, want %q", stored, got, want)
		}
	}
}

func TestOperatorNamePrefersDisplayName(t *testing.T) {
	cases := []struct {
		task TaskSpec
		want string
	}{
		{TaskSpec{Type: TaskTypeBash, OperatorDisplayName: "EmptyOperator"}, "EmptyOperator"},
		{TaskSpec{Type: TaskTypePython, OperatorDisplayName: "@task"}, "@task"},
		{TaskSpec{Type: TaskTypePython, Branch: &BranchSpec{Kind: BranchKindBranch}, OperatorDisplayName: "@task.branch"}, "@task.branch"},
		{TaskSpec{Type: TaskTypeBash}, "BashOperator"},
	}
	for _, tc := range cases {
		if got := tc.task.OperatorName(); got != tc.want {
			t.Errorf("OperatorName(%+v) = %q, want %q", tc.task, got, tc.want)
		}
	}
}
