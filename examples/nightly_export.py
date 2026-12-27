from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule="@daily", start_date=datetime(2026, 1, 1), catchup=False)
def nightly_export():
    @task
    def extract(): ...

    @task
    def load(): ...

    @task(trigger_rule="all_done")
    def drop_temp_tables(): ...

    extract() >> load() >> drop_temp_tables()


nightly_export()
