package domain

import "testing"

// TestOperatorClassName pins the operator field of a task instance as Airflow
// 3.3 serves it (#3112): the class behind a TaskFlow decorator, the class a
// type stored before #2847 stands for, and any other class as stored.
func TestOperatorClassName(t *testing.T) {
	cases := map[string]string{
		"@task":                     "_PythonDecoratedOperator",
		"@task.branch":              "_BranchPythonDecoratedOperator",
		"@task.short_circuit":       "_ShortCircuitDecoratedOperator",
		"@task.bash":                "_BashDecoratedOperator",
		"@task.sensor":              "DecoratedSensorOperator",
		"EmptyOperator":             "EmptyOperator",
		"python":                    "PythonOperator",
		"bash":                      "BashOperator",
		"BigQueryInsertJobOperator": "BigQueryInsertJobOperator",
		"":                          "",
	}
	for stored, want := range cases {
		if got := OperatorClassName(stored); got != want {
			t.Errorf("OperatorClassName(%q) = %q, want %q", stored, got, want)
		}
	}
}
