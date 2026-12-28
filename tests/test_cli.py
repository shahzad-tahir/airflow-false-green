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


def test_baseline_reports_only_what_is_new(capsys, tmp_path):
    file = tmp_path / "baseline.json"
    assert main([DAGS, "--write-baseline", str(file)]) == 0
    saved = json.loads(file.read_text())
    assert saved["cleanup_last"] == ["extract", "load"]
    assert "healthy" not in saved
    capsys.readouterr()

    assert main([DAGS, "--baseline", str(file)]) == 0
    captured = capsys.readouterr()
    assert "No new task can fail in a green run." in captured.out
    assert "in the baseline still can." in captured.out
    assert "No longer a problem" not in captured.err

    saved["cleanup_last"] = ["extract"]
    file.write_text(json.dumps(saved))
    assert main([DAGS, "--baseline", str(file), "--format", "json"]) == 1
    reports = json.loads(capsys.readouterr().out)
    found = [(item["dag"], task["task"]) for item in reports for task in item["hidden"]]
    assert found == [("cleanup_last", "load")]


def test_baseline_names_what_was_fixed(capsys, tmp_path):
    (tmp_path / "fine.py").write_text(HEALTHY)
    file = tmp_path / "baseline.json"
    # "elsewhere" is not among the checked files, so nothing is known about it.
    file.write_text('{"fine": ["a", "removed"], "elsewhere": ["b"]}')
    assert main([str(tmp_path / "fine.py"), "--baseline", str(file)]) == 0
    err = capsys.readouterr().err
    assert "fine.a, fine.removed" in err
    assert "elsewhere" not in err

    main([str(tmp_path / "fine.py"), "--baseline", str(file), "--ignore", "fine.*"])
    assert "fine.a" not in capsys.readouterr().err


def test_baseline_is_not_written_from_an_incomplete_check(tmp_path):
    dags = tmp_path / "dags"
    dags.mkdir()
    (dags / "fine.py").write_text(HEALTHY)
    (dags / "broken.py").write_text("from airflow import DAG\nraise ValueError('broken here')")
    file = tmp_path / "baseline.json"
    file.write_text("{}")
    assert main([str(dags), "--write-baseline", str(file)]) == 2
    assert file.read_text() == "{}"


@pytest.mark.parametrize("content", [None, "not json", "[]", '{"dag": "task"}', '{"dag": [1]}'])
def test_unusable_baseline(capsys, tmp_path, content):
    file = tmp_path / "baseline.json"
    if content is not None:
        file.write_text(content)
    assert main([DAGS, "--baseline", str(file)]) == 2
    assert "Could not read the baseline" in capsys.readouterr().err
