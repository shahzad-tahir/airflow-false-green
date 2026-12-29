"""Turns reports into text, JSON or GitHub annotations."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from dataclasses import asdict

from .analyze import Hidden, Report
from .rules import SKIPPED


def reasons(hidden: Hidden) -> list[str]:
    lines = [
        f"{masker.task} is skipped instead of failing (trigger_rule={masker.rule})"
        if masker.state == SKIPPED
        else f"{masker.task} still succeeds (trigger_rule={masker.rule})"
        for masker in hidden.maskers
    ]
    conditions = [
        f"{task} skips the tasks after it" if choice is None else f"{task} follows {_names(choice)}"
        for task, choice in hidden.choices
    ]
    if hidden.only_when_partly:
        conditions.append("some of its mapped instances succeed")
    if hidden.only_when_last:
        conditions.append(f"{hidden.task} fails after the tasks beside it are done")
    if conditions:
        lines.append("happens when " + ", and ".join(conditions))
    return lines


def fix(report: Report) -> str | None:
    if report.fix is None:
        return None
    tasks = report.fix.tasks
    if report.fix.kind == "teardown":
        calls = ", ".join(f"{task}.as_teardown()" for task in tasks)
        return (
            f"if it only cleans up, use {calls}, so that it no longer decides the state of the "
            "run. If its own failure matters too, add a watcher"
        )
    if report.fix.kind == "watcher":
        names = tasks[0] if len(tasks) == 1 else f"[{', '.join(tasks)}]"
        return f"add a task that fails when these do: {names} >> watcher()"
    return "add a separate task that fails for each of these: " + ", ".join(
        f"{task} >> watcher()" for task in tasks
    )


def as_text(reports: list[Report], known: int = 0) -> Iterator[str]:
    for report in reports:
        if report.hidden:
            yield f"{report.dag}  {_path(report.file)}"
        for hidden in report.hidden:
            yield f"  {hidden.task} can fail in a green run"
            yield from (f"    {line}" for line in reasons(hidden))
        advice = fix(report)
        if advice:
            yield f"  Fix: {advice}"
        if report.hidden:
            yield ""
        if not report.complete:
            yield f"{report.dag} has too many branch combinations, so only some were checked."
            yield ""

    tasks = sum(len(report.hidden) for report in reports)
    dags = sum(bool(report.hidden) for report in reports)
    checked = f"Checked {count(len(reports), 'DAG')}."
    new = "new " if known else ""
    if tasks:
        found = f"{count(tasks, f'{new}task')} in {count(dags, 'DAG')}"
        yield f"{checked} {found} can fail in a green run."
    else:
        yield f"{checked} No {new}task can fail in a green run."
    if known:
        yield f"{count(known, 'known task')} in the baseline still can."


def as_json(reports: list[Report]) -> str:
    return json.dumps([{**asdict(report), "advice": fix(report)} for report in reports], indent=2)


def as_github(reports: list[Report]) -> Iterator[str]:
    for report in reports:
        for hidden in report.hidden:
            title = _escape(f"{report.dag}.{hidden.task} can fail in a green run")
            title = title.replace(":", "%3A").replace(",", "%2C")
            file = _escape(_path(report.file)).replace(":", "%3A").replace(",", "%2C")
            advice = fix(report)
            lines = [*reasons(hidden), *([f"Fix: {advice}"] if advice else [])]
            yield f"::error file={file},title={title}::{_escape(chr(10).join(lines))}"


def _names(choice: str | tuple[str, ...]) -> str:
    if isinstance(choice, str):
        return choice
    return " and ".join(choice) or "no task"


def _path(file: str | None) -> str:
    if not file:
        return ""
    try:
        relative = os.path.relpath(file)
    except ValueError:  # Another drive on Windows.
        return file
    return file if relative.startswith("..") else relative


def count(number: int, noun: str) -> str:
    return f"{number} {noun}" if number == 1 else f"{number} {noun}s"


def _escape(text: str) -> str:
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
