"""Find Airflow tasks that can fail while the DAG run still ends green."""

from __future__ import annotations

from typing import Any

from .analyze import Hidden, Report, analyze

__all__ = ["Hidden", "Report", "analyze", "check"]


def check(dag: Any) -> Report:
    """Check one Airflow DAG object, for example in a test."""
    from .loader import to_graph

    return analyze(to_graph(dag))
