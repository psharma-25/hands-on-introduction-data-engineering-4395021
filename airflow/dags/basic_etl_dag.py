'''Basic ETL DAG'''

from datetime import datetime, date
from pathlib import Path

import pandas as pd

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


BASE_DIR = Path(
    "/workspaces/hands-on-introduction-data-engineering-4395021/lab/end-to-end"
)

EXTRACT_FILE = BASE_DIR / "basic-etl-extract-data.csv"
TRANSFORM_FILE = BASE_DIR / "basic-etl-transform-data.csv"
DATABASE_FILE = BASE_DIR / "basic-etl-load-db.db"


def transform_data():
    """Read CSV data, filter generic domains, and save transformed data."""

    today = date.today()

    df = pd.read_csv(EXTRACT_FILE)

    generic_type_df = df[df["Type"] == "generic"].copy()

    generic_type_df["Date"] = today.strftime("%Y-%m-%d")

    generic_type_df.to_csv(TRANSFORM_FILE, index=False)


with DAG(
    dag_id="basic_etl_dag",
    description="Extract, Transform and Load CSV data into SQLite",
    schedule_interval=None,
    start_date=datetime(2026, 12, 27),
    catchup=False
) as dag:

    extract_task = BashOperator(
        task_id="extract_task",
        bash_command=(
            f'mkdir -p "{BASE_DIR}" && '
            'wget "https://raw.githubusercontent.com/LinkedInLearning/'
            'hands-on-introduction-data-engineering-4395021/main/data/'
            'top-level-domain-names.csv" '
            f'-O "{EXTRACT_FILE}"'
        )
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform_data
    )

    load_task = BashOperator(
        task_id="load_task",
        bash_command=f"""
        set -e

        sqlite3 "{DATABASE_FILE}" <<'EOF'
        .mode csv
        .import "{TRANSFORM_FILE}" top_level_domains
        EOF
        """
    )

    extract_task >> transform_task >> load_task