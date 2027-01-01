"""Runs real DAGs with real branching operators through dag.test()."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")

import airflow
import airflow_runner as runner

from false_green import check
from false_green.loader import _dag_bag, to_graph

DAGS = Path(__file__).parent / "dags"


@pytest.fixture(scope="module")
def bag():
    runner.init_db()
    bag = _dag_bag(str(DAGS))
    assert not bag.import_errors
    return bag


# The DAG, the task that fails, and whether the run ends green anyway.
@pytest.mark.parametrize(
    ("name", "failing", "green"),
    [
        ("cleanup_last", "load", True),
        ("cleanup_as_teardown", "load", False),
        ("alert_task", "load", True),
        ("documented_watcher", "load", False),
        ("healthy", "load_a", False),
        ("branch_join", "full", False),
        ("branch_join_all_success", "full", True),
        ("branch_to_several", "load_eu", True),
        ("branch_to_known", "load_eu", True),
        ("branch_to_nothing", "audit", True),
        ("branch_without_return", "audit", True),
        ("branch_to_group", "regions.load_eu", True),
        ("short_circuit", "audit", True),
        ("short_circuit_watch_all", "audit", True),
        ("short_circuit_watch_audit", "audit", False),
        ("mapped", "push", True),
    ],
)
def test_the_answer_matches_a_real_run(bag, name, failing, green):
    dag = bag.dags[name]
    hidden = {item.task for item in check(dag).hidden}
    assert (failing in hidden) == green

    if not hasattr(dag, "test"):
        pytest.skip("Airflow 3.0.0 cannot test DAGs that use airflow.sdk")

    if name == "branch_to_group" and airflow.__version__.startswith("2.9."):
        pytest.skip("Airflow 2.9 cannot branch to a task group")

    run = dag.test(run_conf={"fail": ["a" if name == "mapped" else failing]})
    states = {
        str(getattr(ti.state, "value", ti.state))
        for ti in run.get_task_instances()
        if ti.task_id == failing
    }
    assert "failed" in states
    assert str(getattr(run.state, "value", run.state)) == ("success" if green else "failed")


def test_only_mapped_tasks_are_read_as_mapped(bag):
    tasks = to_graph(bag.dags["mapped"]).tasks
    assert {name for name, task in tasks.items() if task.mapped} == {"push"}


def test_a_branch_never_follows_what_it_does_not_name(bag):
    hidden = {item.task: item for item in check(bag.dags["branch_to_known"]).hidden}
    assert set(hidden) == {"load_eu", "load_us"}
    assert hidden["load_eu"].choices == (("choose_region", ("load_eu", "load_us")),)
