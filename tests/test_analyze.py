from dataclasses import replace

import pytest

from false_green.analyze import Fix, Masker, analyze
from false_green.graph import Graph, Skips, Task
from false_green.report import reasons


def task(name, *upstream, rule="all_success", **options):
    return Task(name, frozenset(upstream), rule, **options)


def hidden(*tasks, **options):
    return {item.task: item for item in analyze(Graph.of("dag", tasks), **options).hidden}


def test_failures_pass_through_a_plain_dag():
    assert not hidden(task("a"), task("b", "a"), task("c", "b", rule="none_failed"))


def test_cleanup_hides_everything_before_it():
    tasks = [task("a"), task("b", "a"), task("cleanup", "b", rule="all_done")]
    found = hidden(*tasks)

    assert set(found) == {"a", "b"}
    assert found["b"].maskers == (Masker("cleanup", "all_done", "success"),)
    assert analyze(Graph.of("dag", tasks)).fix == Fix("teardown", ("cleanup",))


def test_a_leaf_beside_the_cleanup_keeps_the_run_red():
    assert set(
        hidden(task("a"), task("b", "a"), task("c", "a"), task("cleanup", "b", rule="all_done"))
    ) == {"b"}


def test_an_alert_task_hides_failures_and_needs_a_watcher():
    report = analyze(Graph.of("dag", [task("a"), task("alert", "a", rule="one_failed")]))
    assert [item.task for item in report.hidden] == ["a"]
    assert report.fix == Fix("watcher", ("a",))


def test_a_watcher_makes_the_run_fail():
    watcher = task("watcher", "a", "cleanup", rule="one_failed", always_fails=True)
    assert not hidden(task("a"), task("cleanup", "a", rule="all_done"), watcher)


def test_only_the_choices_that_matter_are_reported():
    found = hidden(
        task("unrelated", skips=Skips.BRANCH),
        task("x", "unrelated"),
        task("y", "unrelated"),
        task("audit"),
        task("check", skips=Skips.ALL),
        task("publish", "audit", "check"),
    )
    assert set(found) == {"audit"}
    assert found["audit"].choices == (("check", None),)
    assert found["audit"].maskers == (Masker("publish", "all_success", "skipped"),)


def test_some_failures_are_only_hidden_when_they_come_last():
    found = hidden(task("a"), task("b"), task("join", "a", "b", rule="one_done"))
    assert not found["a"].only_when_last

    found = hidden(
        task("choose", skips=Skips.BRANCH),
        task("a", "choose"),
        task("b", "choose"),
        task("join", "a", "b"),
    )
    assert set(found) == {"a", "b"}
    assert not found["a"].only_when_last


def test_one_failed_instance_of_a_mapped_task():
    found = hidden(task("push", mapped=True), task("notify", "push", rule="one_success"))
    assert found["push"].only_when_partly


@pytest.mark.parametrize("change", [{"can_fail": False}, {"is_teardown": True}])
def test_tasks_that_cannot_be_hidden(change):
    a = replace(task("a"), **change)
    assert "a" not in hidden(a, task("cleanup", "a", rule="all_done"))


def test_ignored_tasks_do_not_shape_the_fix():
    graph = Graph.of(
        "dag",
        [
            task("optional"),
            task("load", "optional", rule="all_done"),
            task("cleanup", "load", rule="all_done"),
        ],
    )
    report = analyze(graph, ignore={"optional"})
    assert [item.task for item in report.hidden] == ["load"]
    assert report.fix == Fix("teardown", ("cleanup",))


def test_one_watcher_is_not_enough_after_a_short_circuit():
    """A watcher for both tasks would be skipped together with "b"."""
    report = analyze(
        Graph.of(
            "dag",
            [
                task("a"),
                task("check", skips=Skips.ALL, can_fail=False),
                task("b", "check"),
                task("c"),
                task("join", "a", "b", "c", rule="one_success"),
            ],
        )
    )
    assert [item.task for item in report.hidden] == ["a", "b", "c"]
    assert report.fix == Fix("watchers", ("a", "b", "c"))


def test_a_branch_that_follows_several_tasks():
    def tasks(**branch):
        return [
            task("choose", skips=Skips.BRANCH, **branch),
            task("a", "choose"),
            task("b", "choose"),
            task("join", "a", "b", rule="one_success"),
        ]

    assert not hidden(*tasks())
    assert not hidden(*tasks(follows=(frozenset("a"), frozenset("b"))))

    graph = Graph.of("dag", tasks(several=True))
    report = analyze(graph)
    assert [item.task for item in report.hidden] == ["a", "b"]
    assert "happens when choose follows a and b" in reasons(report.hidden[0])


def test_a_branch_to_very_many_tasks_is_sampled():
    names = [f"t{index}" for index in range(30)]
    report = analyze(
        Graph.of(
            "dag",
            [
                task("choose", skips=Skips.BRANCH, several=True),
                *(task(name, "choose") for name in names),
                task("join", *names, rule="one_success"),
            ],
        )
    )
    assert not report.complete
    assert [item.task for item in report.hidden] == names


def test_too_many_branches_are_sampled():
    tasks = []
    for index in range(10):
        tasks += [
            task(f"choose{index}", skips=Skips.BRANCH),
            task(f"a{index}", f"choose{index}"),
            task(f"b{index}", f"choose{index}"),
        ]
    assert not analyze(Graph.of("dag", tasks)).complete


def test_always_runs_even_when_a_setup_before_it_failed():
    found = hidden(
        task("setup", is_setup=True),
        task("work", "setup", setups=frozenset({"setup"})),
        task("notify", "work", rule="always", setups=frozenset({"setup"})),
    )
    assert set(found) == {"setup", "work"}
