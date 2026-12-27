'''Transform DAG'''

from datetime import datetime, date
import pandas as pd
from airflow.operators.python import PythonOperator
from airflow import DAG

with DAG(
    dag_id='transform_dag',
    schedule_interval=None,
    start_date=datetime(2026, 12, 26),
    catchup=False
) as dag:

    def transform_data():
        """Read the CSV file and write transformed data."""

        today = date.today()

        df = pd.read_csv(
            '/workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-extract-data.csv'
        )

        generic_type_df = df[df["Type"] == "generic"].copy()

        generic_type_df["Date"] = today.strftime("%Y-%m-%d")

        generic_type_df.to_csv(
            '/workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-transformed-data.csv',
            index=False
        )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform_data
    )