import pytest
from pyspark.sql import SparkSession

from batches import not_yet_written


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("batch-rerun-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_rerun_adds_only_missing_rows(spark, tmp_path):
    path = tmp_path / "layer"

    def load(rows):
        batch_ts = rows[0][1]
        df = spark.createDataFrame(rows, "city string, batch_ts string, category string")
        (
            not_yet_written(df, str(path), batch_ts)
            .write.mode("append").partitionBy("city").parquet(str(path))
        )
        return spark.read.parquet(str(path)).count()

    # Two identical rows in one batch are both kept
    first = [("berlin", "20260812T030000", "8"), ("berlin", "20260812T030000", "8")]
    second = [("berlin", "20260812T031500", "1")]

    assert load(first) == 2
    assert load(first) == 2
    assert load(second) == 3
    assert load(second) == 3

    # A run that stopped after one city is completed by the retry
    assert load(second + [("bremen", "20260812T031500", "7")]) == 4


def test_empty_layer_directory_is_accepted(spark, tmp_path):
    df = spark.createDataFrame(
        [("berlin", "20260812T030000")], "city string, batch_ts string"
    )
    assert not_yet_written(df, str(tmp_path), "20260812T030000").count() == 1
