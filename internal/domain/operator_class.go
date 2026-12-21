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
	if t.Type == TaskTypeAirflowOperator && t.OperatorClass != "" {
		if i := strings.LastIndex(t.OperatorClass, "."); i > 0 {
			return t.OperatorClass[:i], t.OperatorClass[i+1:]
		}
		return "", t.OperatorClass
	}
	switch t.Type {
	case TaskTypePython:
		const python = "airflow.providers.standard.operators.python"
		switch {
		case t.Branch != nil && t.Branch.Kind == BranchKindShortCircuit:
			return python, "ShortCircuitOperator"
		case t.Branch != nil:
			return python, "BranchPythonOperator"
		}
		return python, "PythonOperator"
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
		if t.TimeBranch != nil {
			switch t.TimeBranch.Kind {
			case TimeBranchDateTime:
				return "airflow.providers.standard.operators.datetime", "BranchDateTimeOperator"
			case TimeBranchDayOfWeek:
				return "airflow.providers.standard.operators.weekday", "BranchDayOfWeekOperator"
			}
		}
	case TaskTypeTimeWait:
		if t.TimeWait != nil {
			switch t.TimeWait.Kind {
			case TimeWaitDelta:
				return "airflow.providers.standard.sensors.time_delta", "TimeDeltaSensor"
			case TimeWaitFromStart:
				return "airflow.providers.standard.sensors.time_delta", "WaitSensor"
			case TimeWaitTimeOfDay:
				return "airflow.providers.standard.sensors.time", "TimeSensor"
			case TimeWaitDateTime:
				return "airflow.providers.standard.sensors.date_time", "DateTimeSensor"
			}
		}
	default:
	}
	return "", string(t.Type)
}

// OperatorName is the short operator class the UI shows for a task, as
// Airflow does: BigQueryInsertJobOperator, ExternalTaskSensor, PythonOperator.
func (t TaskSpec) OperatorName() string {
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
