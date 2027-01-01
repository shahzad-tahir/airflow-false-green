"""Reads DAGs with the installed Airflow and turns them into graphs."""

from __future__ import annotations

import ast
import inspect
import textwrap
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .branches import literal_returns, returns_several
from .graph import Graph, Skips, Task
from .rules import ALIASES, RULES


@dataclass(frozen=True)
class Loaded:
    graphs: list[Graph]
    #: Files that Airflow could not import, with the error.
    errors: dict[str, str] = field(default_factory=dict)


def load(path: str | Path) -> Loaded:
    """Import every DAG in a file or folder, the way Airflow does."""
    bag = _dag_bag(str(Path(path).resolve()))
    graphs = [to_graph(bag.dags[name]) for name in sorted(bag.dags)]
    return Loaded(graphs, dict(bag.import_errors))


def _dag_bag(folder: str) -> Any:
    try:
        from airflow.dag_processing.dagbag import DagBag  # Airflow 3.2 and later
    except ImportError:
        from airflow.models.dagbag import DagBag

    try:
        return DagBag(dag_folder=folder, include_examples=False)
    except TypeError:  # The argument is gone in recent versions, and so are the examples.
        return DagBag(dag_folder=folder)


def to_graph(dag: Any) -> Graph:
    """Convert an Airflow DAG object."""
    return Graph.of(
        dag.dag_id,
        [_to_task(dag.task_dict[name]) for name in dag.task_dict],
        file=getattr(dag, "fileloc", None),
    )


def _to_task(task: Any) -> Task:
    rule = str(getattr(task.trigger_rule, "value", task.trigger_rule))
    rule = ALIASES.get(rule, rule)
    if rule not in RULES:
        raise ValueError(f"{task.dag_id}.{task.task_id} has an unknown trigger rule: {rule}")

    skips = _skips(task)
    follows, several = _follows(task) if skips is Skips.BRANCH else (None, False)

    return Task(
        id=task.task_id,
        upstream=frozenset(task.upstream_task_ids),
        rule=rule,
        skips=skips,
        follows=follows,
        several=several,
        mapped=_is_mapped(task),
        can_fail=not getattr(task, "inherits_from_empty_operator", False),
        always_fails=_always_fails(task),
        is_setup=bool(task.is_setup),
        is_teardown=bool(task.is_teardown),
        fails_run=bool(getattr(task, "on_failure_fail_dagrun", False)),
        setups=frozenset(setup.task_id for setup in task.get_upstreams_only_setups()),
    )


def _is_mapped(task: Any) -> bool:
    if any(base.__name__ == "MappedOperator" for base in type(task).__mro__):
        return True
    group = task.task_group
    while group is not None:
        if type(group).__name__ == "MappedTaskGroup":
            return True
        group = group.parent_group
    return False


def _always_fails(task: Any) -> bool:
    """Whether this is a watcher: a function that ends in ``raise``, or ``exit 1``."""
    command = getattr(task, "bash_command", None)
    if isinstance(command, str):
        return command.strip() in ("exit 1", "false")

    definition = _source(getattr(task, "python_callable", None))
    return (
        isinstance(definition, ast.FunctionDef)
        and isinstance(definition.body[-1], ast.Raise)
        and not any(isinstance(node, ast.Return) for node in ast.walk(definition))
    )


def _follows(task: Any) -> tuple[tuple[frozenset[str], ...] | None, bool]:
    """The sets of tasks a branch can follow if its code shows them, and whether it can
    follow several at once."""
    definition = _source(
        getattr(task, "python_callable", None) or getattr(task, "choose_branch", None)
    )
    if definition is None:
        return None, False
    follows = literal_returns(definition)
    if follows is not None:
        follows = tuple(dict.fromkeys(_expand_groups(task.dag, names) for names in follows))
        if all(name in task.dag.task_dict for names in follows for name in names):
            return follows, False
    return None, returns_several(definition)


def _expand_groups(dag: Any, names: frozenset[str]) -> frozenset[str]:
    """Following a task group means following all tasks it starts with (Airflow 2.10 and later)."""
    found: set[str] = set()
    for name in names:
        group = dag.task_group_dict.get(name) if name not in dag.task_dict else None
        found |= {name} if group is None else {root.task_id for root in group.get_roots()}
    return frozenset(found)


def _source(function: Any) -> ast.stmt | None:
    """The definition of a function, if Python can find it."""
    if function is None:
        return None
    try:
        tree = ast.parse(textwrap.dedent(inspect.getsource(inspect.unwrap(function))))
    except (OSError, TypeError, SyntaxError):
        return None
    return tree.body[0]


def _skips(task: Any) -> Skips:
    # A mapped operator keeps the class that it will create, and its arguments.
    operator = getattr(task, "operator_class", type(task))
    names = {base.__name__ for base in getattr(operator, "__mro__", ())}

    if "ShortCircuitOperator" in names:
        arguments = getattr(task, "partial_kwargs", None) or vars(task)
        return Skips.ALL if arguments.get("ignore_downstream_trigger_rules", True) else Skips.DIRECT
    if "LatestOnlyOperator" in names:
        return Skips.DIRECT
    if names & {"BranchMixIn", "BaseBranchOperator", "BranchPythonOperator"}:
        return Skips.BRANCH
    return Skips.NOTHING
