"""Makes the Spark jobs safe to rerun for the same batch."""
import os

from pyspark.sql.functions import col


def not_yet_written(df, path, batch_ts):
    """Return the rows of df whose city is not stored at path for this batch.

    These Parquet layers are append-only. When Airflow retries a task, or a run
    is repeated, the cities that were already written are left out, so the
    append adds nothing twice and earlier batches are never rewritten.
    """
    if not os.path.isdir(path):
        return df

    # The explicit schema lets Spark read a directory that is still empty
    written = (
        df.sparkSession.read.schema(df.schema).parquet(path)
        .filter(col("batch_ts") == batch_ts)
        .select("city")
        .distinct()
        .collect()
    )
    return df.filter(~col("city").isin([row.city for row in written]))
