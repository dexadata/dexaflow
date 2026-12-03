"""Shim of `airflow.utils`.

It holds ``edgemodifier`` (the pre-3 home of ``Label``) and ``task_group`` (the
pre-3 home of ``TaskGroup``, #2338); other ``airflow.utils`` imports fail on
their own module name, which says what was imported.
"""
