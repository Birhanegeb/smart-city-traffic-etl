from dags.tomtom_gold_dag import dag as gold_dag
from dags.tomtom_spark_pipeline_dag import dag as spark_dag


def test_gold_is_triggered_after_every_silver_run():
    trigger = spark_dag.get_task("trigger_gold_dag")

    assert trigger.trigger_dag_id == gold_dag.dag_id
    assert trigger.upstream_task_ids == {"bronze_to_silver"}
    assert set(spark_dag.task_ids) == {
        "ingestion", "bronze_to_silver", "trigger_gold_dag",
    }


def test_gold_runs_do_not_overlap():
    assert gold_dag.max_active_runs == 1
