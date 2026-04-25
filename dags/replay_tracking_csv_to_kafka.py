from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="replay_tracking_csv_to_kafka",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    replay_csv = BashOperator(
        task_id="replay_csv_to_kafka",
        bash_command="cd /mnt/e/projects/digital-tracking-analytics-platform && python scripts/replay_csv_to_kafka.py"
    )