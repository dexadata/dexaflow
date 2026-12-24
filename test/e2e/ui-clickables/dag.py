"""The DAG the clickable steps of ui-smoke.js drive (#2907 to #2914).

Both tasks succeed, so clearing the whole run must run both again (#2907).
doc_md must show behind the "Dag Docs" button (#2910), and the owner comes
from default_args alone, since dexaflow.yaml names none (#2914).
"""

import time

from airflow.sdk import DAG, task

DOC = """# Clickables fixture

Docs for the UI clickable checks.
"""


@task
def first():
    # Long enough for the page of second, still waiting, to load and poll
    # the dependencies blocking it.
    time.sleep(15)
    return 1


@task
def second():
    return 2


with DAG("ui_clickables", schedule=None, catchup=False, tags=["e2e"], doc_md=DOC,
         default_args={"owner": "clickers"}):
    first() >> second()
