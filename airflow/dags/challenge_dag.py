from datetime import datetime, date
import pandas as pd

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def transform_data():
    """Transform extracted data."""

    today = date.today()

    df = pd.read_csv(
        "/workspaces/hands-on-introduction-data-engineering-4395021/lab/challenge/challenge-extract-data.csv"
    )

    count_df = (
        df.groupby("GICS Sector")
        .size()
        .reset_index(name="count")
    )

    count_df["Date"] = today.strftime("%Y-%m-%d")

    count_df.to_csv(
        "/workspaces/hands-on-introduction-data-engineering-4395021/lab/challenge/challenge-transform-data.csv",
        index=False
    )


with DAG(
    dag_id="challenge_dag",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False
) as dag:

    extract_task = BashOperator(
        task_id="extract_task",
        bash_command=(
            'wget "https://raw.githubusercontent.com/datasets/'
            's-and-p-500-companies/main/data/constituents.csv" '
            '-O /workspaces/hands-on-introduction-data-engineering-4395021/'
            'lab/challenge/challenge-extract-data.csv'
        )
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform_data
    )

    load_task = BashOperator(
        task_id="load_task",
        bash_command="""
set -e
sqlite3 /workspaces/hands-on-introduction-data-engineering-4395021/lab/challenge/challenge-load-db.db <<'EOF'
.mode csv
.import /workspaces/hands-on-introduction-data-engineering-4395021/lab/challenge/challenge-transform-data.csv sp_500_sector_count
EOF
"""
    )

    extract_task >> transform_task >> load_task