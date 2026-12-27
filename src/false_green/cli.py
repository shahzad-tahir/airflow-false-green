from __future__ import annotations

import argparse
import contextlib
import sys
from collections.abc import Sequence
from dataclasses import replace
from fnmatch import fnmatchcase
from pathlib import Path

from . import report
from .analyze import analyze
from .graph import Graph

OK, FOUND, COULD_NOT_CHECK = 0, 1, 2


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="false-green",
        description="Find Airflow tasks that can fail while the DAG run still ends green.",
    )
    parser.add_argument("path", nargs="+", help="DAG files or folders")
    parser.add_argument(
        "--ignore",
        action="append",
        default=[],
        metavar="DAG.TASK",
        help="leave out a task whose failure may be hidden; * works, and it can be repeated",
    )
    parser.add_argument(
        "--watcher",
        action="append",
        default=[],
        metavar="DAG.TASK",
        help="a task that always fails when it runs, if that is not visible in its code",
    )
    parser.add_argument("--format", choices=["text", "json", "github"], default="text")
    options = parser.parse_args(argv)

    missing = [path for path in options.path if not Path(path).exists()]
    if missing:
        return _problem(f"No such file or folder: {', '.join(missing)}")

    graphs: list[Graph] = []
    errors: dict[str, str] = {}
    # Airflow and the DAG files may print, which would end up in the JSON.
    with contextlib.redirect_stdout(sys.stderr):
        try:
            from .loader import load

            for path in options.path:
                loaded = load(path)
                graphs += loaded.graphs
                errors |= loaded.errors
        except ModuleNotFoundError as error:
            if error.name != "airflow":
                raise
            return _problem("Airflow is not installed here. Install this in the same environment.")

    reports = []
    for graph in graphs:
        graph = _mark_watchers(graph, options.watcher)
        ignored = {task for task in graph.tasks if _matches(graph, task, options.ignore)}
        reports.append(analyze(graph, ignored))

    if options.format == "json":
        print(report.as_json(reports))
    else:
        lines = report.as_text if options.format == "text" else report.as_github
        for line in lines(reports):
            print(line)

    for file, message in errors.items():
        _problem(f"Airflow could not import {file}:\n{message}")
    if errors:
        return COULD_NOT_CHECK
    if not graphs:
        return _problem("No DAGs found.")
    return FOUND if any(item.hidden for item in reports) else OK


def _matches(graph: Graph, task: str, patterns: list[str]) -> bool:
    return any(fnmatchcase(f"{graph.id}.{task}", pattern) for pattern in patterns)


def _mark_watchers(graph: Graph, patterns: list[str]) -> Graph:
    for name, task in graph.tasks.items():
        if _matches(graph, name, patterns):
            graph = graph.with_task(replace(task, always_fails=True))
    return graph


def _problem(message: str) -> int:
    print(message, file=sys.stderr)
    return COULD_NOT_CHECK


if __name__ == "__main__":
    sys.exit(main())
