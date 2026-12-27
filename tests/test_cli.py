import json
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from false_green.cli import main

DAGS = str(Path(__file__).parent / "dags")

HEALTHY = """
from datetime import datetime
from airflow.models.baseoperator import BaseOperator
from airflow import DAG
print("a DAG file that prints")
with DAG("fine", schedule=None, start_date=datetime(2026, 1, 1)):
    BaseOperator(task_id="a") >> BaseOperator(task_id="b")
"""


@pytest.fixture(scope="module", autouse=True)
def database():
    import airflow_runner

    airflow_runner.init_db()


def test_text(capsys):
    assert main([DAGS]) == 1
    out = capsys.readouterr().out
    assert "cleanup_last" in out
    assert "cleanup still succeeds (trigger_rule=all_done)" in out
    assert "cleanup.as_teardown()" in out
    assert "has_new_rows skips the tasks after it" in out


def test_json_is_not_mixed_with_other_output(capsys, tmp_path):
    (tmp_path / "fine.py").write_text(HEALTHY)
    assert main([str(tmp_path), "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["dag"] == "fine"


def test_github(capsys):
    main([DAGS, "--format", "github"])
    assert capsys.readouterr().out.startswith("::error file=")


def test_ignore(capsys):
    assert main([DAGS, "--ignore", "*"]) == 0


def test_named_watcher(capsys):
    main([DAGS, "--format", "json", "--watcher", "alert_task.send_alert"])
    reports = {item["dag"]: item for item in json.loads(capsys.readouterr().out)}
    assert not reports["alert_task"]["hidden"]


def test_what_cannot_be_checked(capsys, tmp_path):
    assert main([str(tmp_path / "nope")]) == 2
    assert main([str(tmp_path)]) == 2
    (tmp_path / "broken.py").write_text("from airflow import DAG\nraise ValueError('broken here')")
    assert main([str(tmp_path)]) == 2
    assert "broken here" in capsys.readouterr().err
