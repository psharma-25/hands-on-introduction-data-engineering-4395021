'''Financials ETL DAG'''

from datetime import datetime, date
from pathlib import Path
import sqlite3

import pandas as pd

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


BASE_DIR = Path(
    "/workspaces/hands-on-introduction-data-engineering-4395021/lab/end-to-end"
)

EXTRACT_FILE = BASE_DIR / "financials-etl-extract-data.csv"
TRANSFORM_FILE = BASE_DIR / "financials-etl-transform-data.csv"
DATABASE_FILE = BASE_DIR / "financials-etl-load-db.db"


def transform_data():
    """Filter S&P 500 Financials companies and add processing date."""

    df = pd.read_csv(EXTRACT_FILE)

    financials_df = df[
        df["GICS Sector"] == "Financials"
    ].copy()

    financials_df["Date"] = date.today().strftime("%Y-%m-%d")

    financials_df.to_csv(TRANSFORM_FILE, index=False)

    print(f"Transformed {len(financials_df)} Financials records")


def load_data():
    """Load transformed data into SQLite."""

    df = pd.read_csv(TRANSFORM_FILE)

    with sqlite3.connect(DATABASE_FILE) as conn:
        df.to_sql(
            "constituents",
            conn,
            if_exists="replace",
            index=False
        )

    print(f"Loaded {len(df)} records into SQLite")


with DAG(
    dag_id="financials_etl_dag",
    description="ETL pipeline for S&P 500 Financials companies",
    schedule_interval=None,
    start_date=datetime(2026, 12, 27),
    catchup=False
) as dag:

    extract_task = BashOperator(
        task_id="extract_task",
        bash_command=(
            f'mkdir -p "{BASE_DIR}" && '
            'wget '
            '"https://raw.githubusercontent.com/datasets/'
            's-and-p-500-companies/main/data/constituents.csv" '
            f'-O "{EXTRACT_FILE}"'
        )
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform_data
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load_data
    )

    extract_task >> transform_task >> load_task