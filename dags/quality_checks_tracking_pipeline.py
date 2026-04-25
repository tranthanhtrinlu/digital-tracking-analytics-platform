from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="quality_checks_tracking_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    run_quality_checks = BashOperator(
        task_id="run_quality_checks",
        bash_command="cd /mnt/e/projects/digital-tracking-analytics-platform && python jobs/data_quality_checks.py"
    )