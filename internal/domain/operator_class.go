package domain

import "strings"

// AirflowClass is the Airflow operator or sensor a task stands for, as the
// module that defines it and the short class name, the pair Airflow serves as
// a task's class_ref and whose class it shows as the task's operator.
//
// A captured provider operator carries its own dotted class (ADR 0040). The
// other task types name the standard provider class they were compiled from.
// module is empty when no Airflow class stands behind the task (a native type,
// or a captured class with no module); class is then the best name there is,
// the task type itself when nothing else is known.
func (t TaskSpec) AirflowClass() (module, class string) {
	if c, ok := operatorDisplayClasses[t.OperatorDisplayName]; ok {
		return c.module, c.class
	}
	switch t.Type {
	case TaskTypeAirflowOperator:
		if t.OperatorClass != "" {
			if i := strings.LastIndex(t.OperatorClass, "."); i > 0 {
				return t.OperatorClass[:i], t.OperatorClass[i+1:]
			}
			return "", t.OperatorClass
		}
	case TaskTypePython:
		return t.pythonClass()
	case TaskTypeBash:
		if t.ExternalTaskMarker != nil {
			return "airflow.providers.standard.sensors.external_task", "ExternalTaskMarker"
		}
		return "airflow.providers.standard.operators.bash", "BashOperator"
	case TaskTypeExternalWait:
		return "airflow.providers.standard.sensors.external_task", "ExternalTaskSensor"
	case TaskTypeTriggerDagRun:
		return "airflow.providers.standard.operators.trigger_dagrun", "TriggerDagRunOperator"
	case TaskTypeLatestOnly:
		return "airflow.providers.standard.operators.latest_only", "LatestOnlyOperator"
	case TaskTypeTimeBranch:
		if module, class, ok := t.timeBranchClass(); ok {
			return module, class
		}
	case TaskTypeTimeWait:
		if module, class, ok := t.timeSensorClass(); ok {
			return module, class
		}
	default:
	}
	return "", string(t.Type)
}

// operatorDisplayClasses maps each operator name a compiled task may carry
// (TaskSpec.OperatorDisplayName, #2912) to the class Airflow serves as its
// class_ref: the decorated operator behind a TaskFlow decorator, and
// EmptyOperator.
var operatorDisplayClasses = map[string]struct{ module, class string }{
	"EmptyOperator":       {"airflow.providers.standard.operators.empty", "EmptyOperator"},
	"@task":               {"airflow.providers.standard.decorators.python", "_PythonDecoratedOperator"},
	"@task.branch":        {"airflow.providers.standard.decorators.branch_python", "_BranchPythonDecoratedOperator"},
	"@task.short_circuit": {"airflow.providers.standard.decorators.short_circuit", "_ShortCircuitDecoratedOperator"},
	"@task.bash":          {"airflow.providers.standard.decorators.bash", "_BashDecoratedOperator"},
	"@task.sensor":        {"airflow.providers.standard.decorators.sensor", "DecoratedSensorOperator"},
}

// pythonClass is the standard python operator a python task was compiled
// from: a branch property names the branch operator (ADR 0064 D5).
func (t TaskSpec) pythonClass() (module, class string) {
	const python = "airflow.providers.standard.operators.python"
	switch {
	case t.Branch != nil && t.Branch.Kind == BranchKindShortCircuit:
		return python, "ShortCircuitOperator"
	case t.Branch != nil:
		return python, "BranchPythonOperator"
	}
	return python, "PythonOperator"
}

// timeBranchClass is the operator a time_branch task came from (#2349).
func (t TaskSpec) timeBranchClass() (module, class string, ok bool) {
	if t.TimeBranch == nil {
		return "", "", false
	}
	switch t.TimeBranch.Kind {
	case TimeBranchDateTime:
		return "airflow.providers.standard.operators.datetime", "BranchDateTimeOperator", true
	case TimeBranchDayOfWeek:
		return "airflow.providers.standard.operators.weekday", "BranchDayOfWeekOperator", true
	}
	return "", "", false
}

// timeSensorClass is the time sensor a time_wait task was compiled from
// (ADR 0103 item 8, #2345).
func (t TaskSpec) timeSensorClass() (module, class string, ok bool) {
	if t.TimeWait == nil {
		return "", "", false
	}
	switch t.TimeWait.Kind {
	case TimeWaitDelta:
		return "airflow.providers.standard.sensors.time_delta", "TimeDeltaSensor", true
	case TimeWaitFromStart:
		return "airflow.providers.standard.sensors.time_delta", "WaitSensor", true
	case TimeWaitTimeOfDay:
		return "airflow.providers.standard.sensors.time", "TimeSensor", true
	case TimeWaitDateTime:
		return "airflow.providers.standard.sensors.date_time", "DateTimeSensor", true
	}
	return "", "", false
}

// OperatorName is the operator the UI shows for a task, as Airflow does: the
// decorator name of a TaskFlow task ("@task"), else the short class
// (BigQueryInsertJobOperator, ExternalTaskSensor, EmptyOperator).
func (t TaskSpec) OperatorName() string {
	if _, ok := operatorDisplayClasses[t.OperatorDisplayName]; ok {
		return t.OperatorDisplayName
	}
	_, class := t.AirflowClass()
	return class
}

// LegacyOperatorName names the operator of a task instance recorded before
// task instances carried the class (#2847), when only the task type was
// stored. A type that maps to one class without the rest of the spec gets that
// class; any other value is returned as it was stored.
func LegacyOperatorName(stored string) string {
	switch TaskType(stored) {
	case TaskTypePython, TaskTypeBash, TaskTypeExternalWait, TaskTypeTriggerDagRun, TaskTypeLatestOnly:
		return TaskSpec{Type: TaskType(stored)}.OperatorName()
	default:
		return stored
	}
}

// OperatorClassName is the operator field of a task instance as Airflow serves
// it (#3112): the class of the operator the instance ran, where the stored
// operator is the name the UI shows (OperatorName). A TaskFlow decorator's name
// gives the decorated operator's class, a type stored before #2847 the class it
// stands for, and any other class stays as stored.
func OperatorClassName(stored string) string {
	if c, ok := operatorDisplayClasses[stored]; ok {
		return c.class
	}
	return LegacyOperatorName(stored)
}
