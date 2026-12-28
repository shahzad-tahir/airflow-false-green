from __future__ import annotations

import argparse
import contextlib
import sys
from collections.abc import Sequence
from dataclasses import replace
from fnmatch import fnmatchcase
from pathlib import Path

from . import baseline, report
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
    known_findings = parser.add_mutually_exclusive_group()
    known_findings.add_argument(
        "--baseline",
        type=Path,
        metavar="FILE",
        help="report only what is not in this file",
    )
    known_findings.add_argument(
        "--write-baseline",
        type=Path,
        metavar="FILE",
        help="save everything found now to this file, for --baseline",
    )
    parser.add_argument("--format", choices=["text", "json", "github"], default="text")
    options = parser.parse_args(argv)

    missing = [path for path in options.path if not Path(path).exists()]
    if missing:
        return _problem(f"No such file or folder: {', '.join(missing)}")

    accepted: baseline.Baseline = {}
    if options.baseline:
        try:
            accepted = baseline.read(options.baseline)
        except (OSError, ValueError) as error:
            return _problem(f"Could not read the baseline {options.baseline}: {error}")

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
    known = 0
    outdated: list[str] = []
    for graph in graphs:
        graph = _mark_watchers(graph, options.watcher)
        ignored = {task for task in graph.tasks if _matches(graph, task, options.ignore)}
        result = analyze(graph, ignored)
        in_baseline = accepted.get(graph.id, frozenset())
        if in_baseline:
            hidden = {item.task for item in result.hidden}
            known += len(hidden & in_baseline)
            outdated += [f"{graph.id}.{task}" for task in sorted(in_baseline - hidden - ignored)]
            # Again without the known ones, so that the advice is about the new ones only.
            result = analyze(graph, ignored | in_baseline)
        reports.append(result)

    if options.write_baseline:
        # A DAG that did not load would be missing from the file and fail the next check.
        if not errors and graphs:
            try:
                count = baseline.write(options.write_baseline, reports)
            except OSError as error:
                return _problem(f"Could not write the baseline: {error}")
            print(f"Saved {report.count(count, 'task')} to {options.write_baseline}.")
            return OK
    elif options.format == "json":
        print(report.as_json(reports))
    else:
        text = options.format == "text"
        for line in report.as_text(reports, known) if text else report.as_github(reports):
            print(line)
    if outdated:
        print(
            f"No longer a problem, so they can leave the baseline: {', '.join(outdated)}",
            file=sys.stderr,
        )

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
