from datetime import datetime
from airflow.operators.bash import BashOperator
from airflow import DAG

with DAG(
    dag_id='load_dag',
    description='Load transformed CSV into SQLite',
    start_date=datetime(2026, 12, 27),
    schedule_interval=None,
    catchup=False
) as dag:

    load_task = BashOperator(
        task_id='load_task',
        bash_command="""
        set -e

        sqlite3 /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-load-db.db <<'EOF'
.mode csv
.import --skip 1 /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-transformed-data.csv top_level_domains
EOF
        """
    )