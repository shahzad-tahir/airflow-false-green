"""DAGs that are run for real in test_real_operators.py. Tasks named in the
"fail" Airflow variable of a run fail."""

from datetime import datetime

try:
    from airflow.sdk import DAG, TaskGroup, task
except ImportError:
    from airflow import DAG
    from airflow.decorators import task
    from airflow.utils.task_group import TaskGroup


def step(name, **options):
    @task(task_id=name, **options)
    def run(**context):
        if context["ti"].task_id in (context["dag_run"].conf or {}).get("fail", []):
            raise RuntimeError(f"{name} fails")

    return run()


def dag(name):
    return DAG(name, schedule=None, start_date=datetime(2026, 1, 1), catchup=False)


def watcher(name="watcher"):
    @task(task_id=name, trigger_rule="one_failed", retries=0)
    def run():
        raise RuntimeError("A task before this one failed.")

    return run()


with dag("cleanup_last"):
    step("extract") >> step("load") >> step("cleanup", trigger_rule="all_done")

with dag("cleanup_as_teardown"):
    step("extract") >> step("load") >> step("cleanup", trigger_rule="all_done").as_teardown()

with dag("alert_task"):
    tasks = [step("extract"), step("load")]
    tasks[0] >> tasks[1]
    tasks >> step("send_alert", trigger_rule="one_failed")

with dag("documented_watcher"):
    tasks = [step("extract"), step("load"), step("cleanup", trigger_rule="all_done")]
    tasks[0] >> tasks[1] >> tasks[2]
    tasks >> watcher()

with dag("healthy"):
    step("extract") >> [step("load_a"), step("load_b")] >> step("report")


def branching(name):
    with dag(name) as result:

        @task.branch
        def choose():
            return "full"

        step("done", trigger_rule="none_failed") << [
            step("full") << (choice := choose()),
            step("delta") << choice,
        ]
    return result


branch_ok = branching("branch_join")

with dag("branch_join_all_success"):

    @task.branch
    def choose():
        return "full"

    choice = choose()
    # "delta" is skipped at once, and so is "done", before "full" has failed.
    choice >> [step("full"), step("delta")] >> step("done")


def branch_to(name, *result):
    """A branch to load_eu and load_us, in a DAG where one of them is enough."""
    with dag(name):

        @task.branch
        def choose():
            branches = [*result]
            return branches

        choose() >> [step("load_eu"), step("load_us")] >> step("report", trigger_rule="one_success")


branch_to("branch_to_several", "load_eu", "load_us")

with dag("branch_to_known"):

    @task.branch
    def choose_region(**context):
        if (context["dag_run"].conf or {}).get("nothing"):
            return None
        return ["load_eu", "load_us"]

    (
        choose_region()
        >> [step("load_eu"), step("load_us"), step("load_asia")]
        >> step("report", trigger_rule="one_success")
    )

with dag("branch_to_nothing"):

    @task.branch
    def choose_nothing():
        return []

    # Following nothing skips "publish", whatever happens to "audit".
    [step("audit"), choose_nothing()] >> step("publish")


with dag("branch_without_return"):

    @task.branch
    def choose_on_monday(**context):
        if (context["dag_run"].conf or {}).get("monday"):
            return "publish"

    [step("audit"), choose_on_monday()] >> step("publish")

with dag("branch_to_group"):

    @task.branch
    def choose_group(**context):
        return "summary" if (context["dag_run"].conf or {}).get("summary") else "regions"

    with TaskGroup("regions") as regions:
        loads = [step("load_eu"), step("load_us")]
    loads >> step("report", trigger_rule="one_success")
    choose_group() >> [regions, step("summary")]


def short_circuit(name, watch):
    with dag(name):

        @task.short_circuit
        def has_new_rows():
            return False

        audit = step("audit")
        rows = has_new_rows()
        publish = step("publish")
        [audit, rows] >> publish
        if watch == "all":
            [audit, rows, publish] >> watcher()
        if watch == "audit":
            audit >> watcher()


short_circuit("short_circuit", None)
short_circuit("short_circuit_watch_all", "all")
short_circuit("short_circuit_watch_audit", "audit")

with dag("mapped"):

    @task
    def push(store, **context):
        if store in (context["dag_run"].conf or {}).get("fail", []):
            raise RuntimeError(f"{store} fails")

    push.expand(store=["a", "b"]) >> step("notify", trigger_rule="one_success")
