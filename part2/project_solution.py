from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

SCRIPTS_DIR = Path(__file__).resolve().parent

with DAG(
    dag_id="vs_fp_batch_datalake",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["vs", "goit-de-fp"],
) as dag:
    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application=str(SCRIPTS_DIR / "landing_to_bronze.py"),
        conn_id="spark_default",
        verbose=False,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=str(SCRIPTS_DIR / "bronze_to_silver.py"),
        conn_id="spark_default",
        verbose=False,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=str(SCRIPTS_DIR / "silver_to_gold.py"),
        conn_id="spark_default",
        verbose=False,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
