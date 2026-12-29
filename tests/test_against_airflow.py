"""Compares the simulator with Airflow's scheduler on random DAGs.

Each DAG gets random dependencies, trigger rules, branches, setups and teardowns.
One task fails, and both sides have to agree on every task and on the run.

Set FALSE_GREEN_RUNS and FALSE_GREEN_SEED to try more or other DAGs.
"""

from __future__ import annotations

import os
import random
from dataclasses import replace

import pytest

pytest.importorskip("airflow")

import airflow_runner as runner

from false_green.analyze import _scenarios
from false_green.graph import Graph, Skips, Task
from false_green.rules import RULES
from false_green.simulate import Failure, simulate

RUNS = int(os.environ.get("FALSE_GREEN_RUNS", 300))
SEED = int(os.environ.get("FALSE_GREEN_SEED", 1))


@pytest.fixture(scope="module", autouse=True)
def database():
    runner.init_db()


def known_rules() -> list[str]:
    from airflow.utils.trigger_rule import TriggerRule

    installed = {str(getattr(rule, "value", rule)) for rule in TriggerRule}
    return sorted(RULES & installed)


def random_graph(rng: random.Random, rules: list[str]) -> Graph:
    names = [f"t{index}" for index in range(rng.randint(2, 7))]
    tasks: dict[str, Task] = {}
    for index, name in enumerate(names):
        parents = [other for other in names[:index] if rng.random() < 0.45]
        rule = rng.choice(rules) if rng.random() < 0.5 else "all_success"
        skips = rng.choice(list(Skips)) if rng.random() < 0.3 else Skips.NOTHING
        several = rng.random() < 0.5
        tasks[name] = Task(name, frozenset(parents), rule, skips, several=several)

    if rng.random() < 0.4 and len(names) > 2:
        setup, teardown = names[0], names[-1]
        tasks[setup] = replace(tasks[setup], is_setup=True, skips=Skips.NOTHING, rule="all_success")
        tasks[teardown] = replace(
            tasks[teardown],
            is_teardown=True,
            rule="all_done_setup_success",
            fails_run=rng.random() < 0.3,
            upstream=tasks[teardown].upstream | ({setup} if rng.random() < 0.7 else set()),
        )
    return Graph.of("random", tasks.values())


def test_random_dags_end_the_same_way():
    rng = random.Random(SEED)
    rules = known_rules()
    compared = green = 0

    while compared < RUNS:
        graph = random_graph(rng, rules)
        try:
            dag = runner.build(graph)
        except Exception:  # Airflow refuses some setup and teardown combinations.
            continue

        # Read the DAG back, so the loader is part of the test. The skips are not
        # in the operators here.
        loaded = runner.to_graph(dag)
        graph = Graph.of(
            "random",
            [
                replace(loaded.tasks[task.id], skips=task.skips, several=task.several)
                for task in graph.tasks.values()
            ],
        )

        choices = rng.choice(list(_scenarios(graph)))
        failure = Failure(rng.choice(list(graph.tasks)), last=rng.random() < 0.5)

        ours = simulate(graph, choices, failure)
        states, state = runner.play(dag, graph, choices, failure)

        assert (dict(ours.states), ours.green) == (states, state == "success"), (
            f"{graph.tasks}\n{choices}\n{failure}"
        )
        compared += 1
        green += ours.green and ours.states[failure.task] == "failed"

    # The sample has to contain what this package looks for.
    assert green > RUNS / 50
