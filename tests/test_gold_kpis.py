import pytest
from pyspark.sql import SparkSession

from kpis import aggregate_kpis


COLUMNS = (
    "city string, road_id string, frc string, batch_ts string, "
    "current_speed int, free_flow_speed int, travel_time int, "
    "free_flow_travel_time int, confidence double, road_closure boolean, "
    "speed_ratio double"
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("gold-kpi-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def road(road_id, batch_ts, travel_time, free_flow_travel_time):
    return ("berlin", road_id, "FRC1", batch_ts, 25, 50,
            travel_time, free_flow_travel_time, 0.9, False, 0.5)


def test_delay_is_current_minus_free_flow_travel_time(spark):
    df = spark.createDataFrame([
        road("slow", "20260906T120000", 120, 60),
        road("slow", "20260906T121500", 100, 60),
        road("clear", "20260906T120000", 60, 60),
        road("before-fix", "20260906T120000", 120, None),
    ], COLUMNS)

    rows = {row.road_id: row for row in aggregate_kpis(df).collect()}

    assert len(rows) == 3
    assert rows["slow"].current_travel_time == 110
    assert rows["slow"].free_flow_travel_time == 60
    assert rows["slow"].delay_seconds == 50
    assert rows["clear"].delay_seconds == 0
    assert rows["before-fix"].delay_seconds is None
