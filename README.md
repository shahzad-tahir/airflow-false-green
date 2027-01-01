# airflow-false-green

[![tests](https://github.com/shahzad-tahir/airflow-false-green/actions/workflows/tests.yml/badge.svg)](https://github.com/shahzad-tahir/airflow-false-green/actions/workflows/tests.yml)

Find Airflow tasks that can fail while the DAG run still ends green.

Airflow decides whether a run succeeded by looking only at the **last** tasks of the DAG. Add a cleanup step that always runs, and it becomes the last task:

```python
extract() >> load() >> drop_temp_tables()  # trigger_rule="all_done"
```

Now `load` can fail every night. `drop_temp_tables` succeeds, so the run is marked `success`, `on_failure_callback` on the DAG stays silent, and DAGs that wait for this one carry on without the data.

```
$ false-green dags/

nightly_export  dags/nightly_export.py
  extract can fail in a green run
    drop_temp_tables still succeeds (trigger_rule=all_done)
  load can fail in a green run
    drop_temp_tables still succeeds (trigger_rule=all_done)
  Fix: if it only cleans up, use drop_temp_tables.as_teardown(), so that it no longer decides the state of the run. If its own failure matters too, add a watcher

Checked 1 DAG. 2 tasks in 1 DAG can fail in a green run.
```

## Install

It reads your DAGs with your own Airflow, so install it in the same environment. It works with Airflow 2.9 and later, including Airflow 3, and has no dependencies of its own.

```bash
pip install git+https://github.com/shahzad-tahir/airflow-false-green
```

The command imports your DAG files, as Airflow does. If a file reads Variables or Connections at the top level, they have to be available.

## In CI

```yaml
- run: false-green dags/ --format github
```

It exits with 0 when no failure can be hidden, 1 when one can, and 2 when it could not check something, such as a DAG file that does not import.

If you already test your DAGs with pytest:

```python
from false_green import check


def test_no_hidden_failures(dagbag):
    for dag in dagbag.dags.values():
        assert not check(dag).hidden
```

Some failures are meant to be hidden, for example when a fallback task takes over. List them with `--ignore`, which accepts `*`:

```bash
false-green dags/ --ignore "nightly_export.refresh_cache" --ignore "sandbox_*"
```

### Start with a project that already has findings

Save what is there today, commit the file, and let CI fail only on new ones:

```bash
false-green dags/ --write-baseline false-green.json
false-green dags/ --baseline false-green.json
```

The file lists task ids per DAG, so moving a DAG file does not bring its findings back. When you fix one, the check tells you that it can leave the baseline. Write the file with the same paths and options as the check, because it is replaced each time. Nothing is saved when a DAG file does not import.

## It is more than a search for `all_done`

The tool plays every DAG run on paper. It lets one task fail, applies the trigger rules, and looks at how the run ends. It repeats this for every task, every branch, and with the failure coming first or last. That finds cases that are hard to see in the code:

- **An alert task hides the failure it reports.** With `tasks >> send_alert` and `trigger_rule="one_failed"`, the alert is the last task. It succeeds, so the run does too.
- **A short circuit skips the evidence.** With `[audit, has_new_rows] >> publish`, `has_new_rows` can skip `publish` before `audit` fails. A skipped last task counts as success.
- **A branch follows several tasks.** When `choose` returns `["load_eu", "load_us"]` and the join after them uses `one_success`, one load can fail while the other lets the run succeed. The same goes for a task group that starts with several tasks.
- **A branch follows nothing.** A branch function that ends without a `return` skips the tasks directly after it. With `[audit, choose()] >> publish`, that hides a failed `audit`.
- **The watcher is skipped too.** The Airflow docs suggest a [watcher task](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html) after all other tasks. A `ShortCircuitOperator` skips everything after it by default, and that includes the watcher.
- **One of many mapped tasks fails.** After `push.expand(...)`, a task with `one_success` runs as soon as one instance succeeds.

## Fixes

Every fix it prints has been tried on the same simulation and leaves no hidden failure in that DAG. There are two:

**Teardown**, for tasks that only clean up. Airflow leaves teardowns out when it decides the state of the run. That goes for their own failures as well, unless you pass `on_failure_fail_dagrun=True`.

```python
extract() >> load() >> drop_temp_tables().as_teardown()
```

**Watcher**, for everything else. It is a task whose only job is to fail:

```python
@task(trigger_rule="one_failed", retries=0)
def watcher():
    raise AirflowException("A task before this one failed.")


[extract, load] >> watcher()
```

A task counts as a watcher when its function always ends in `raise`, or its Bash command is `exit 1`. If yours works differently, name it with `--watcher "dag.task"`.

## Is it right?

The rules are not taken from the documentation. [`tests/test_against_airflow.py`](tests/test_against_airflow.py) builds random DAGs with random trigger rules, branches, setups and teardowns, plays each one through Airflow's own scheduling code, and requires the same state for every task and for the run. [`tests/test_real_operators.py`](tests/test_real_operators.py) does the same with the real branching, short-circuit and mapped operators through `dag.test()`. CI repeats this on several Airflow versions.

To try more random DAGs:

```bash
FALSE_GREEN_RUNS=2000 FALSE_GREEN_SEED=42 pytest tests/test_against_airflow.py
```

## Limits

- It looks at one failing task at a time.
- It reads what a branch can follow from the `return` statements of its function. Ids of tasks and task groups written out there are taken as they are. When the function returns a list that it builds, every combination is tried. Otherwise the branch is assumed to follow one task.
- It cannot see a task that skips itself with `AirflowSkipException`, or one that catches its own errors.
- Inside mapped task groups, it treats the group as if it ran once.
- When a DAG has more than 256 combinations of branches, it checks a sample and says so.

## License

MIT
