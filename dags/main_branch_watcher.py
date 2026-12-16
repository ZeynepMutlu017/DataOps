import pendulum
import requests
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Variable, task

with DAG(
    dag_id="main_branch_watcher",
    schedule="*/2 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Istanbul"),
    catchup=False,
    max_active_runs=1,
) as dag:

    @task.short_circuit
    def is_there_new_commit():
        url = "https://api.github.com/repos/ZeynepMutlu017/DataOps/commits/main"
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        latest_sha = response.json()["sha"]

        last_sha = Variable.get("last_main_commit_sha", default=None)
        if latest_sha == last_sha:
            print("Yeni commit yok")
            return False

        print("Yeni commit:", latest_sha)
        Variable.set("last_main_commit_sha", latest_sha)
        return True

    trigger_pipeline = TriggerDagRunOperator(
        task_id="trigger_pipeline",
        trigger_dag_id="dirty_store_transactions_pipeline",
    )

    is_there_new_commit() >> trigger_pipeline