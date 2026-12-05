"""
DAG unique : controle Bronze -> Silver -> Iceberg -> Gold -> validation.
Le mode d'execution Spark est configurable : par defaut spark-submit en local[*].
A adapter via les variables d'env du conteneur Airflow :
    SPARK_SUBMIT_CMD   (spark-submit --master local[*])
    SPARK_PACKAGES     (voir ci-dessous, a aligner sur la version Spark reelle)
    PIPELINE_SCRIPT    (/opt/airflow/scripts/lakehouse_pipeline.py)
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = os.environ.get("SPARK_SUBMIT_CMD", "spark-submit --master local[*]")
PACKAGES = os.environ.get(
    "SPARK_PACKAGES",
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.hadoop:hadoop-aws:3.3.4",
)
SCRIPT = os.environ.get("PIPELINE_SCRIPT", "/opt/airflow/scripts/lakehouse_pipeline.py")


def spark_task(task_id, step):
    return BashOperator(
        task_id=task_id,
        bash_command=f'{SPARK_SUBMIT} --packages "{PACKAGES}" "{SCRIPT}" {step}',
    )


with DAG(
    dag_id="synthea_lakehouse_pipeline",
    description="Synthea : Bronze -> Silver -> Iceberg -> Gold -> validation",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "synthea"],
) as dag:
    check = spark_task("controle_bronze", "check")
    silver = spark_task("transformation_silver", "silver")
    iceberg = spark_task("tables_iceberg", "iceberg")
    gold = spark_task("construction_gold", "gold")
    validate = spark_task("validation", "validate")

    check >> silver >> iceberg >> gold >> validate
