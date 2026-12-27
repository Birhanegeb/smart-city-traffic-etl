"""Hourly traffic KPIs for the Gold layer."""
from pyspark.sql.functions import (
    avg, col, count, sum, to_timestamp, when,
    max as spark_max, round as spark_round,
)


def aggregate_kpis(df):
    """Average one hour of Silver rows into one row per city and road.

    delay_seconds is current minus free-flow travel time. It is null for
    data ingested before free_flow_travel_time was collected.
    """
    gold = (
        df.groupBy("city", "road_id", "frc")
          .agg(
              to_timestamp(spark_max(
                  to_timestamp(col("batch_ts"), "yyyyMMdd'T'HHmmss")
              )).alias("observation_ts"),
              (avg("current_speed")).alias("current_speed"),
              (avg("free_flow_speed")).alias("free_flow_speed"),
              (avg("travel_time")).alias("current_travel_time"),
              (avg("free_flow_travel_time")).alias("free_flow_travel_time"),
              (avg("confidence")).alias("confidence"),
              sum(when(col("road_closure") == True, 1).otherwise(0)).alias("road_closure"),
              (avg("speed_ratio")).alias("speed_ratio"),
              sum(when(col("speed_ratio") < 0.80, 1).otherwise(0)).alias("congested_segments"),
              count("*").alias("road_segments"),
          )
    )

    return (
        gold
        .withColumn("current_speed", spark_round(col("current_speed"), 2))
        .withColumn("free_flow_speed", spark_round(col("free_flow_speed"), 2))
        .withColumn("current_travel_time", spark_round(col("current_travel_time"), 2))
        .withColumn("free_flow_travel_time", spark_round(col("free_flow_travel_time"), 2))
        .withColumn("confidence", spark_round(col("confidence"), 3))
        .withColumn("speed_ratio", spark_round(col("speed_ratio"), 3))
        .withColumn("congestion_percent",
            spark_round((col("congested_segments") / col("road_segments")) * 100, 2))
        .withColumn("delay_seconds",
            spark_round((col("current_travel_time") - col("free_flow_travel_time")), 2))
        .withColumn("road_closure", col("road_closure").cast("boolean"))
        .withColumn("congestion_level",
            when(col("speed_ratio") >= 0.9, "free")
            .when(col("speed_ratio") >= 0.7, "moderate")
            .when(col("speed_ratio") >= 0.5, "heavy")
            .otherwise("severe"))
    )
