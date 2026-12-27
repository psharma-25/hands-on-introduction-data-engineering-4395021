'''Extract DAG'''

from datetime import datetime
from airflow.operators.bash import BashOperator
from airflow import DAG

with DAG(
    'extract_dag',
    schedule_interval=None,
    start_date=datetime(2026,12,1),
    catchup=False) as dag:

    extract_task = BashOperator(
        task_id='extract_task',
        bash_command='wget "https://raw.githubusercontent.com/LinkedInLearning/hands-on-introduction-data-engineering-4395021/main/data/top-level-domain-names.csv" -O '
        '/workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-extract-data.csv'
    )