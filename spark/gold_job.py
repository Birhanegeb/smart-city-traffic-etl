from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    when, col, to_timestamp, max as spark_max,
    date_trunc, lit
)
import time
import psycopg2
from datetime import datetime, timedelta

from db_config import jdbc_options, pg_conn
from kpis import aggregate_kpis


def delete_hour(table, batch_ts):
    """Remove rows an earlier run wrote to PostgreSQL for the hour of batch_ts."""
    hour = datetime.strptime(batch_ts, "%Y%m%dT%H%M%S").replace(minute=0, second=0)
    conn = psycopg2.connect(**pg_conn())
    cur = conn.cursor()
    cur.execute(
        f"DELETE FROM {table} WHERE observation_ts >= %s AND observation_ts < %s",
        (hour, hour + timedelta(hours=1)),
    )
    conn.commit()
    cur.close()
    conn.close()


def write_metrics(dag_id, task_id, batch_id, city, records_read,
                  records_written, records_dropped, spark_time, status, error=None):
    conn = psycopg2.connect(**pg_conn())
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO pipeline_metrics (
            dag_id, task_id, batch_id, city,
            ingestion_timestamp, records_read, records_written,
            records_dropped, rows_processed, spark_execution_time,
            total_execution_time, status, error_message
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """, (
        dag_id, task_id, batch_id, city,
        datetime.utcnow(), records_read, records_written,
        records_dropped, records_written, spark_time,
        spark_time, status, error
    ))
    conn.commit()
    cur.close()
    conn.close()

spark = (
    SparkSession.builder
    .appName("tomtom_gold_layer")
    .getOrCreate()
)

silver_path = "/opt/data/silver/tomtom_segments"
gold_path = "/opt/data/gold/traffic_dashboard"

start_time = time.time()

# mergeSchema: partitions written before free_flow_travel_time was added
# do not have that column and are read as null
df = spark.read.option("mergeSchema", "true").parquet(silver_path)
if "free_flow_travel_time" not in df.columns:
    # No partition has the column yet, so the delay stays null
    df = df.withColumn("free_flow_travel_time", lit(None).cast("int"))
records_read = df.count()

# ---------------------------
# FILTER TO CURRENT HOUR
# All 15-min batches from the latest hour
# ---------------------------
latest_batch = df.agg(spark_max("batch_ts")).collect()[0][0]
latest_ts = to_timestamp(lit(latest_batch), "yyyyMMdd'T'HHmmss")

df = df.filter(
    date_trunc("hour",
        to_timestamp(col("batch_ts"), "yyyyMMdd'T'HHmmss")
    ) == date_trunc("hour", latest_ts)
)

# Silver written before reruns were made safe can hold the same reading twice
df = df.dropDuplicates(["city", "batch_ts", "road_id"])

# ---------------------------
# GOLD POINTS (for heatmap)
# ---------------------------
gold_points = (
    df.select("city", "lat", "lon", "speed_ratio", "batch_ts")
      .withColumn("congestion_level",
          when(col("speed_ratio") >= 0.9, "free")
          .when(col("speed_ratio") >= 0.7, "moderate")
          .when(col("speed_ratio") >= 0.5, "heavy")
          .otherwise("severe"))
      .withColumnRenamed("batch_ts", "observation_ts")
      .withColumn("observation_ts", to_timestamp(col("observation_ts"), "yyyyMMdd'T'HHmmss"))
)

# Delete first, so a rerun replaces the hour
delete_hour("traffic_points", latest_batch)
(
    gold_points.write
        .format("jdbc")
        .options(**jdbc_options("traffic_points"))
        .mode("append")
        .save()
)

# ---------------------------
# AGGREGATE METRICS (hourly average across all 15-min batches)
# ---------------------------
gold = aggregate_kpis(df)

# ---------------------------
# WRITE GOLD PARQUET
# ---------------------------
(
    gold.write
        .mode("overwrite")
        .partitionBy("city")
        .parquet(gold_path)
)

records_written = gold.count()
records_dropped = records_read - records_written
spark_time = round(time.time() - start_time, 2)

# ---------------------------
# WRITE GOLD TO POSTGRESQL
# ---------------------------
delete_hour("traffic_kpis", latest_batch)
(
    gold.select(
        "city", "road_id", "observation_ts", "frc",
        "current_speed", "free_flow_speed",
        "current_travel_time", "free_flow_travel_time",
        "confidence", "road_closure", "delay_seconds",
        "speed_ratio", "congestion_level"
    )
    .write
    .format("jdbc")
    .options(**jdbc_options("traffic_kpis"))
    .mode("append")
    .save()
)

for row in gold.select("city").distinct().collect():
    city_name = row[0]
    city_count = gold.filter(col("city") == city_name).count()
    write_metrics(
        dag_id="tomtom_gold_dag",
        task_id="silver_to_gold",
        batch_id=latest_batch,
        city=city_name,
        records_read=records_read,
        records_written=city_count,
        records_dropped=records_dropped,
        spark_time=spark_time,
        status="success"
    )

print(
    f"stage=gold records_read={records_read} "
    f"records_written={records_written} records_dropped={records_dropped} "
    f"elapsed_seconds={spark_time}"
)
spark.stop()