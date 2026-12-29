"""Plays a DAG run with Airflow's own scheduling code.

Airflow decides which tasks are ready, which are skipped and how the run ends.
This module only plays the worker: it picks the next task to finish, in the same
order as the simulator, and gives it a state.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone

import airflow

from false_green.graph import Graph, Skips
from false_green.loader import to_graph
from false_green.simulate import Choice, Failure

AIRFLOW_3 = int(airflow.__version__.split(".")[0]) >= 3

if AIRFLOW_3:
    from airflow.sdk import DAG, BaseOperator
else:
    from airflow import DAG
    from airflow.models.baseoperator import BaseOperator

FINISHED = {"success", "failed", "skipped", "upstream_failed"}

_numbers = itertools.count()


class Work(BaseOperator):
    def execute(self, context):
        pass


def init_db() -> None:
    from airflow.utils.db import initdb

    initdb()


def build(graph: Graph) -> DAG:
    """An Airflow DAG with this shape. Raises when Airflow does not allow it."""
    dag = DAG(f"{graph.id}_{next(_numbers)}", schedule=None, start_date=datetime(2026, 1, 1))
    with dag:
        operators = {}
        for task in graph.tasks.values():
            operator = Work(task_id=task.id, trigger_rule=task.rule)
            if task.is_setup:
                operator.as_setup()
            if task.is_teardown:
                operator.as_teardown(on_failure_fail_dagrun=task.fails_run)
            operators[task.id] = operator
        for task in graph.tasks.values():
            for parent in sorted(task.upstream):
                operators[parent] >> operators[task.id]
    dag.validate() if hasattr(dag, "validate") else None
    dag.validate_setup_teardown()
    return dag


def play(
    dag: DAG, graph: Graph, choices: Mapping[str, Choice], failure: Failure | None
) -> tuple[dict[str, str], str]:
    """Returns the state of every task, and of the run."""
    from airflow.utils.session import create_session

    order = {name: index for index, name in enumerate(graph.tasks)}

    with create_session() as session:
        run = _create_run(dag, session)
        running: set[str] = set()

        while True:
            while True:
                before = _states(run, session)
                ready, _ = run.update_state(session=session, execute_callbacks=False)
                for ti in ready:
                    ti.state = "running"
                    running.add(ti.task_id)
                session.flush()
                if _states(run, session) == before:
                    break
            if not running or _value(run.state) != "running":
                break

            candidates = sorted(running, key=order.__getitem__)
            name = candidates[0]
            if failure and failure.task in running:
                others = [other for other in candidates if other != failure.task]
                name = others[0] if failure.last and others else failure.task
            running.remove(name)

            tis = {ti.task_id: ti for ti in run.get_task_instances(session=session)}
            if failure and name == failure.task:
                tis[name].state = "failed"
            else:
                tis[name].state = "success"
                for skipped in _skipped(graph, name, choices):
                    if skipped not in running and tis[skipped].state is None:
                        tis[skipped].state = "skipped"
            session.flush()

        result = {k: v for k, v in _states(run, session).items() if v in FINISHED}
        state = _value(run.state)
        session.rollback()
        return result, state


def _skipped(graph: Graph, name: str, choices: Mapping[str, Choice]) -> set[str]:
    # test_real_operators.py checks this part with the real branching operators.
    if name not in choices:
        return set()
    direct = set(graph.downstream[name])
    if graph.tasks[name].skips is Skips.BRANCH:
        choice = choices[name]
        followed = {choice} if isinstance(choice, str) else set(choice)
        return direct - followed - {n for task in followed for n in graph.descendants(task)}
    names = graph.descendants(name) if graph.tasks[name].skips is Skips.ALL else direct
    return {n for n in names if not graph.tasks[n].is_teardown}


def _states(run, session) -> dict[str, str | None]:
    return {ti.task_id: _value(ti.state) for ti in run.get_task_instances(session=session)}


def _value(state) -> str | None:
    return None if state is None else str(getattr(state, "value", state))


def _create_run(dag: DAG, session):
    from airflow.utils.state import DagRunState
    from airflow.utils.types import DagRunType

    number = next(_numbers)
    when = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=number)

    if not AIRFLOW_3:
        return dag.create_dagrun(
            run_id=f"run_{number}",
            run_type=DagRunType.MANUAL,
            execution_date=when,
            data_interval=(when, when),
            state=DagRunState.RUNNING,
            session=session,
        )

    from airflow.models.dag import DagModel
    from airflow.models.dagbundle import DagBundleModel
    from airflow.models.serialized_dag import SerializedDagModel
    from airflow.serialization import serialized_objects
    from airflow.utils.types import DagRunTriggeredByType

    session.merge(DagBundleModel(name="tests"))
    session.flush()
    session.merge(DagModel(dag_id=dag.dag_id, bundle_name="tests", fileloc=__file__))
    session.flush()
    # Airflow 3.0 has other names for these two.
    lazy = getattr(serialized_objects.LazyDeserializedDAG, "from_dag", lambda dag: dag)
    serialization = getattr(
        serialized_objects, "DagSerialization", serialized_objects.SerializedDAG
    )
    SerializedDagModel.write_dag(lazy(dag), bundle_name="tests", session=session)
    session.commit()
    stored = serialization.deserialize_dag(serialization.serialize_dag(dag))
    run = stored.create_dagrun(
        run_id=f"run_{number}",
        run_type=DagRunType.MANUAL,
        run_after=when,
        logical_date=when,
        data_interval=(when, when),
        triggered_by=DagRunTriggeredByType.TEST,
        state=DagRunState.RUNNING,
        session=session,
    )
    run.dag = stored
    return run


__all__ = ["build", "init_db", "play", "to_graph"]
