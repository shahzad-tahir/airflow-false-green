"""The parts of a DAG that decide the state of its runs, without Airflow."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace
from enum import Enum


class Skips(Enum):
    """How a task can skip the tasks after it."""

    NOTHING = "nothing"
    BRANCH = "branch"  # follows some direct downstream tasks, skips the others
    DIRECT = "direct"  # may skip its direct downstream tasks
    ALL = "all"  # may skip everything downstream, whatever the trigger rules say


@dataclass(frozen=True)
class Task:
    id: str
    upstream: frozenset[str] = frozenset()
    rule: str = "all_success"
    skips: Skips = Skips.NOTHING
    #: For a branch: the sets of tasks it can follow, if they are known.
    follows: tuple[frozenset[str], ...] | None = None
    #: For a branch without ``follows``: whether it can follow several tasks at once.
    several: bool = False
    mapped: bool = False
    #: Airflow marks empty operators as done without running them.
    can_fail: bool = True
    #: A "watcher": it only runs to fail, so that the run fails too.
    always_fails: bool = False
    is_setup: bool = False
    is_teardown: bool = False
    fails_run: bool = False  # on_failure_fail_dagrun, for teardowns
    #: Setups that have to succeed first even when they are not direct parents.
    setups: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Graph:
    id: str
    tasks: dict[str, Task]
    file: str | None = None
    downstream: dict[str, tuple[str, ...]] = field(init=False, compare=False)

    def __post_init__(self) -> None:
        downstream: dict[str, list[str]] = {name: [] for name in self.tasks}
        for task in self.tasks.values():
            for parent in task.upstream:
                downstream[parent].append(task.id)
        object.__setattr__(self, "downstream", {k: tuple(sorted(v)) for k, v in downstream.items()})

    @classmethod
    def of(cls, id: str, tasks: Iterable[Task], file: str | None = None) -> Graph:
        return cls(id, {task.id: task for task in tasks}, file)

    def with_task(self, task: Task) -> Graph:
        return replace(self, tasks={**self.tasks, task.id: task})

    def descendants(self, name: str) -> set[str]:
        found: set[str] = set()
        queue = [name]
        while queue:
            for child in self.downstream[queue.pop()]:
                if child not in found:
                    found.add(child)
                    queue.append(child)
        return found

    def leaves(self) -> Iterator[str]:
        """The tasks whose states decide the state of the run.

        Same as DagRun._tis_for_dagrun_state in Airflow: a teardown neither counts
        nor hides the task before it, unless it has on_failure_fail_dagrun.
        """
        for task in self.tasks.values():
            if self._counts(task) and not any(
                self._counts(self.tasks[child]) for child in self.downstream[task.id]
            ):
                yield task.id

    @staticmethod
    def _counts(task: Task) -> bool:
        return not task.is_teardown or task.fails_run
