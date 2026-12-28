"""Remembers the findings a project already has, so that only new ones are reported."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from pathlib import Path

from .analyze import Report

#: The tasks per DAG. Joining the two ids with a dot would be ambiguous, as both may contain dots.
Baseline = Mapping[str, frozenset[str]]


def read(path: Path) -> Baseline:
    """Raises OSError or ValueError when the file cannot be used."""
    content = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(content, dict) or not all(
        isinstance(tasks, list) and all(isinstance(task, str) for task in tasks)
        for tasks in content.values()
    ):
        raise ValueError("expected an object with a list of task ids for each DAG id")
    return {dag: frozenset(tasks) for dag, tasks in content.items()}


def write(path: Path, reports: Iterable[Report]) -> int:
    """Save every finding and return how many there are."""
    found: dict[str, set[str]] = {}
    for report in reports:
        if report.hidden:
            found.setdefault(report.dag, set()).update(item.task for item in report.hidden)
    # Sorted and one task per line, so that a change is easy to review.
    content = {dag: sorted(tasks) for dag, tasks in sorted(found.items())}
    path.write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8")
    return sum(len(tasks) for tasks in content.values())
