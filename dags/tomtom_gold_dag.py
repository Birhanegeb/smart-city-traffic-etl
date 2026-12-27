from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from common.config import DEFAULT_ARGS
from datetime import datetime

SPARK_CONF = {
    "spark.master": "spark://spark-master:7077",
    "spark.executor.memory": "512m",
    "spark.executor.cores": "2",
    "spark.driver.memory": "512m",
    "spark.hadoop.fs.permissions.umask-mode": "000",
    "spark.hadoop.fs.permissions.enabled": "false",
    "spark.sql.warehouse.dir": "/opt/data"
}
with DAG(
    dag_id="tomtom_gold_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    # One run at a time: each run replaces the current hour in PostgreSQL
    max_active_runs=1,
    tags=["spark", "tomtom", "gold"],
) as dag:

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="/opt/spark-apps/gold_job.py",
        conn_id="spark_default",
        jars="/opt/spark/drivers/postgresql-42.7.11.jar",
        conf=SPARK_CONF,
    )