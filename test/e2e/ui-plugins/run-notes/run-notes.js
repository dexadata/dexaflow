// A react_app bundle: an ES module that sets globalThis.AirflowPlugin to a
// React function component. The UI renders it on the task instance page with
// the dagId, runId, taskId and mapIndex of that page. A string is a valid
// React child, so this one needs no React of its own.
globalThis.AirflowPlugin = ({ dagId, runId, taskId }) =>
  `Run notes for ${taskId} in ${dagId}/${runId}`;
