"""Plays one DAG run on paper: one task fails, the rest succeed when they run."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from .graph import Graph, Skips, Task
from .rules import FAILED, RUN, SKIPPED, SUCCESS, UPSTREAM_FAILED, WAIT, Parents, decide

#: State of a mapped task in which some instances failed and others succeeded.
PARTLY_FAILED = "partly_failed"

#: What a task that can skip others does in a run. A branch follows a task, or several,
#: or none with an empty tuple. For the other tasks, None means that they skip.
Choice = str | tuple[str, ...] | None

BAD = frozenset({FAILED, UPSTREAM_FAILED, PARTLY_FAILED})


@dataclass(frozen=True)
class Failure:
    task: str
    #: Whether the task finishes after everything that does not have to wait for it.
    last: bool = False
    #: Only some of its mapped instances fail.
    partly: bool = False


@dataclass(frozen=True)
class Run:
    states: Mapping[str, str]
    green: bool


def simulate(graph: Graph, choices: Mapping[str, Choice], failure: Failure | None = None) -> Run:
    """Run the DAG to its end.

    ``choices`` says what each task that can skip others does: the tasks it
    follows, or None to skip. A task that is not in it skips nothing.
    """
    states: dict[str, str] = {}
    running: set[str] = set()
    order = {name: index for index, name in enumerate(graph.tasks)}

    while True:
        settled = True
        for task in graph.tasks.values():
            if task.id in states or task.id in running:
                continue
            verdict = _verdict(graph, task, states)
            if verdict == RUN:
                running.add(task.id)
            elif verdict != WAIT:
                states[task.id] = verdict
                settled = False
        if not settled:
            continue
        if not running:
            break

        name = _next(sorted(running, key=order.__getitem__), failure)
        running.remove(name)
        if failure and name == failure.task:
            states[name] = PARTLY_FAILED if failure.partly else FAILED
        elif graph.tasks[name].always_fails:
            states[name] = FAILED
        else:
            states[name] = SUCCESS
            for skipped in _skipped_by(graph, graph.tasks[name], choices):
                if skipped not in running:
                    states.setdefault(skipped, SKIPPED)

    # Tasks that can never start are a deadlock, which Airflow marks as failed.
    stuck = len(states) < len(graph.tasks)
    return Run(states, green=not stuck and not any(states[leaf] in BAD for leaf in graph.leaves()))


def _next(running: list[str], failure: Failure | None) -> str:
    if failure is None or failure.task not in running:
        return running[0]
    if not failure.last:
        return failure.task
    return next((name for name in running if name != failure.task), failure.task)


def _verdict(graph: Graph, task: Task, states: Mapping[str, str]) -> str:
    blocked = False
    # Airflow does not look at setups for a task that always runs.
    if not task.is_teardown and task.rule != "always":
        setups = [states.get(name) for name in task.setups - task.upstream]
        if any(state in BAD for state in setups):
            return UPSTREAM_FAILED
        if SKIPPED in setups:
            return SKIPPED
        blocked = None in setups

    verdict = decide(task.rule, _parents(graph, task, states))
    return WAIT if blocked and verdict == RUN else verdict


def _parents(graph: Graph, task: Task, states: Mapping[str, str]) -> Parents:
    parents = [graph.tasks[name] for name in task.upstream]
    counts = Parents(total=len(parents), setups=sum(parent.is_setup for parent in parents))
    for parent in parents:
        state = states.get(parent.id)
        if state == PARTLY_FAILED:
            counts.total += 1
            counts.setups += parent.is_setup
            counts.add(FAILED, is_setup=parent.is_setup)
            counts.add(SUCCESS, is_setup=parent.is_setup)
        elif state is not None:
            counts.add(state, is_setup=parent.is_setup)
    return counts


def _skipped_by(graph: Graph, task: Task, choices: Mapping[str, Choice]) -> set[str]:
    if task.id not in choices:
        return set()
    direct = set(graph.downstream[task.id])
    if task.skips is Skips.BRANCH:
        choice = choices[task.id]
        assert choice is not None
        for follow in (choice,) if isinstance(choice, str) else choice:
            direct -= {follow} | graph.descendants(follow)
        return direct
    skipped = graph.descendants(task.id) if task.skips is Skips.ALL else direct
    return {name for name in skipped if not graph.tasks[name].is_teardown}
