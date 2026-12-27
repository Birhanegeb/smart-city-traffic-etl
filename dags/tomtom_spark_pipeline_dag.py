from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from common.config import DEFAULT_ARGS
from datetime import datetime
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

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
    dag_id="tomtom_spark_pipeline",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 7, 1),
    schedule_interval=None,
    catchup=False,
    tags=["spark", "tomtom", "pipeline"],
) as dag:

    ingestion = SparkSubmitOperator(
        task_id="ingestion",
        application="/opt/spark-apps/bronze_job.py",
        conn_id="spark_default",
        conf=SPARK_CONF,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="/opt/spark-apps/silver_job.py",
        conn_id="spark_default",
        conf=SPARK_CONF,
    )

    # Gold recalculates the whole hour each time, so every batch reaches it
    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_dag",
        trigger_dag_id="tomtom_gold_dag",
        wait_for_completion=False,
    )

    ingestion >> bronze_to_silver >> trigger_gold
