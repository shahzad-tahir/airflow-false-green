"""Finds the tasks that can fail in a run that Airflow marks as successful."""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, replace
from itertools import combinations, islice, product
from math import prod

from .graph import Graph, Skips, Task
from .simulate import BAD, Choice, Failure, Run, simulate

#: Rules that pass a failure on in every case, as long as nothing is skipped.
PASS_ON = frozenset({"all_success", "none_failed", "none_failed_min_one_success"})

MAX_SCENARIOS = 256

#: With more tasks after a branch than this, only some of the combinations are tried.
MAX_FOLLOWED = 8

Choices = Mapping[str, Choice]


@dataclass(frozen=True)
class Masker:
    """A task that ran or was skipped although a task before it had failed."""

    task: str
    rule: str
    state: str


@dataclass(frozen=True)
class Hidden:
    task: str
    maskers: tuple[Masker, ...]
    #: What the branching and short-circuit tasks have to do for it to happen.
    choices: tuple[tuple[str, Choice], ...] = ()
    #: It only happens when this task finishes after the tasks beside it.
    only_when_last: bool = False
    #: It only happens when some mapped instances fail and others succeed.
    only_when_partly: bool = False


@dataclass(frozen=True)
class Fix:
    """A change that was simulated and leaves none of the tasks hidden."""

    kind: str  # "teardown", "watcher" or "watchers" (one for each task)
    tasks: tuple[str, ...]


@dataclass(frozen=True)
class Report:
    dag: str
    file: str | None
    hidden: tuple[Hidden, ...]
    fix: Fix | None = None
    #: False when there were too many branch combinations to try them all.
    complete: bool = True


def analyze(graph: Graph, ignore: Collection[str] = ()) -> Report:
    """Check one DAG, leaving out the tasks in ``ignore``."""
    hidden = tuple(_hidden(graph, ignore))
    fix = _fix(graph, hidden, ignore)
    return Report(graph.id, graph.file, hidden, fix, _count(graph) <= MAX_SCENARIOS)


def _hidden(graph: Graph, ignore: Collection[str]) -> Iterator[Hidden]:
    skippers = [task for task in graph.tasks.values() if task.skips is not Skips.NOTHING]
    if not skippers and all(
        task.rule in PASS_ON or task.is_teardown for task in graph.tasks.values()
    ):
        return

    scenarios = list(_scenarios(graph))
    leaves = set(graph.leaves())

    for task in graph.tasks.values():
        # A failing teardown is ignored by design, and a leaf always counts.
        if not task.can_fail or task.always_fails or task.is_teardown:
            continue
        if task.id in leaves or task.id in ignore:
            continue
        found = _first_green(graph, task, scenarios)
        if found:
            yield found


def _first_green(graph: Graph, task: Task, scenarios: list[Choices]) -> Hidden | None:
    # From the most ordinary failure to the least, so the report shows the simplest one.
    for partly in (False, True) if task.mapped else (False,):
        for last in (False, True):
            for choices in scenarios:
                run = simulate(graph, choices, Failure(task.id, last, partly))
                if not run.green or run.states[task.id] not in BAD:
                    continue
                return Hidden(
                    task.id,
                    tuple(_maskers(graph, run)),
                    tuple(_needed(graph, choices, Failure(task.id, last, partly))),
                    only_when_last=last,
                    only_when_partly=partly,
                )
    return None


def _needed(graph: Graph, choices: Choices, failure: Failure) -> Iterator[tuple[str, Choice]]:
    """Leave out the choices that make no difference to the result."""
    options = _options(graph)
    for name, choice in choices.items():
        others = [other for other in options[name] if other != choice]
        runs = [simulate(graph, _with(choices, name, other), failure) for other in others]
        if not all(run.green and run.states[failure.task] in BAD for run in runs):
            yield name, choice


def _maskers(graph: Graph, run: Run) -> Iterator[Masker]:
    for task in graph.tasks.values():
        if run.states[task.id] in BAD or (task.is_teardown and not task.fails_run):
            continue
        if any(run.states[parent] in BAD for parent in task.upstream):
            yield Masker(task.id, task.rule, run.states[task.id])


#: Stands for "skips nothing" among the options of a short circuit.
_PASS = "\0pass"


def _options(graph: Graph) -> dict[str, list[Choice]]:
    options: dict[str, list[Choice]] = {}
    for task in graph.tasks.values():
        children = graph.downstream[task.id]
        if task.skips is Skips.BRANCH and children:
            options[task.id] = _branches(task, children)
        elif task.skips in (Skips.DIRECT, Skips.ALL) and children:
            options[task.id] = [_PASS, None]
    return options


def _branches(task: Task, children: tuple[str, ...]) -> list[Choice]:
    if task.follows is not None:
        followed = [tuple(sorted(names)) for names in task.follows]
    elif task.several:
        # From one task to all of them, so that the report shows the simplest case.
        sizes = list(range(1, len(children) + 1))
        if len(children) > MAX_FOLLOWED:
            sizes = [1, 2, len(children)]
        followed = [names for size in sizes for names in combinations(children, size)]
    else:
        return list(children)
    return [names[0] if len(names) == 1 else names for names in followed]


def _with(choices: Choices, name: str, choice: Choice) -> Choices:
    rest = {key: value for key, value in choices.items() if key != name}
    return rest if choice == _PASS else {**rest, name: choice}


def _count(graph: Graph) -> int:
    return prod(
        2 ** len(graph.downstream[name]) - 1
        if graph.tasks[name].several and graph.tasks[name].follows is None
        else len(options)
        for name, options in _options(graph).items()
    )


def _scenarios(graph: Graph) -> Iterator[Choices]:
    options = _options(graph)

    def build(picks: tuple[Choice, ...]) -> Choices:
        return {name: pick for name, pick in zip(options, picks, strict=True) if pick != _PASS}

    if _count(graph) <= MAX_SCENARIOS:
        yield from (build(picks) for picks in product(*options.values()))
        return

    # Too many to try them all: change one task at a time, then fill up in order.
    first = tuple(choices[0] for choices in options.values())
    yield build(first)
    for index, choices in enumerate(options.values()):
        for choice in choices[1:]:
            yield build((*first[:index], choice, *first[index + 1 :]))
    yield from (build(picks) for picks in islice(product(*options.values()), 1, MAX_SCENARIOS))


def _fix(graph: Graph, hidden: tuple[Hidden, ...], ignore: Collection[str]) -> Fix | None:
    if not hidden:
        return None

    # Cleanup at the end of the DAG is what teardowns are for.
    leaves = set(graph.leaves())
    cleanup = {
        masker.task
        for item in hidden
        for masker in item.maskers
        if masker.rule in ("all_done", "always") and masker.task in leaves
    }
    if cleanup:
        changed = graph
        for name in cleanup:
            changed = changed.with_task(
                replace(graph.tasks[name], is_teardown=True, rule="all_done_setup_success")
            )
        if not any(_hidden(changed, ignore)):
            return Fix("teardown", tuple(sorted(cleanup)))

    names = tuple(item.task for item in hidden)
    watched = graph.with_task(_watcher("\0watcher", names))
    if not any(_hidden(watched, ignore)):
        return Fix("watcher", names)

    watched = graph
    for name in names:
        watched = watched.with_task(_watcher(f"\0watcher {name}", (name,)))
    return Fix("watchers", names) if not any(_hidden(watched, ignore)) else None


def _watcher(name: str, tasks: tuple[str, ...]) -> Task:
    return Task(name, upstream=frozenset(tasks), rule="one_failed", always_fails=True)
