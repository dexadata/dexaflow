package domain

// LiteProjectLink is the name of the symlink `dexaflow lite` keeps inside each
// DAG's venv directory (<venvs root>/<dag_id>/), pointing at the DAG's project
// directory. The subprocess executor follows it to give a task the files
// beside dag.py (helper modules, SQL, templates) that a build would copy into
// the image, since Lite runs each task from a temporary directory that holds
// the version's dag.py.
const LiteProjectLink = "dexaflow-project"
