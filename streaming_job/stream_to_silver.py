"""Spark Structured Streaming job: silver layer -- dedupe, cast types, add ingestion_ts.

Usage:
    spark-submit streaming_job/stream_to_silver.py

Reads the parsed-but-untransformed events already landed in the Delta
Lake bronze table (see streaming_job/stream_to_bronze.py) and produces
the silver layer: a deduped, explicitly-typed table with an added
`ingestion_ts` column recording when each row was processed into
silver. This is the cleaned table the gold layer (a later ROADMAP
increment) will aggregate from.

Three separate, independently-testable transforms make up the silver
pipeline:

- `cast_event_types` re-asserts the expected Spark type for every
  column coming out of bronze. Bronze already types its columns via
  `streaming_job.stream_to_bronze.EVENT_SCHEMA`, but silver re-casts
  explicitly rather than trusting bronze's schema to never drift --
  if a future bronze change widens/narrows a type, silver's cast is
  the single place that enforces what the rest of the lakehouse can
  rely on.
- `dedupe_events` drops duplicate events by `event_id` using
  Structured Streaming's watermark-bounded `dropDuplicates`, so Spark
  only has to keep per-`event_id` dedup state for `watermark_delay`
  after that event's event-time before it can be safely discarded.
  Duplicates can occur from producer retries or at-least-once Kafka
  delivery landing the same event in bronze more than once.
- `add_ingestion_timestamp` stamps each row with the wall-clock time it
  was processed into silver, as `ingestion_ts` -- useful for
  downstream freshness checks and for distinguishing event-time
  (`timestamp`) from processing-time.

`transform_bronze_to_silver` composes the three in order (cast, then
dedupe, then stamp) and `write_to_silver`/`run_silver` mirror
`write_to_bronze`/`run_bronze` from the bronze job: write to the Delta
Lake silver table (append-only), dispatching on whether the input
DataFrame is streaming or batch so the same function is usable from a
real streaming query and from unit tests.

Full execution requires a running Spark runtime (with `delta-spark`
so `format("delta")` is registered) and a bronze Delta table to read
from (itself requiring `docker compose up -d` and a running bronze
job); the transform logic itself has no streaming-broker dependency
and is covered by tests/test_stream_to_silver.py, which exercises
`cast_event_types`, `dedupe_events`, `add_ingestion_timestamp`, and
`write_to_silver` against a local-mode SparkSession and batch
DataFrames standing in for bronze micro-batches.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import DoubleType, StringType, TimestampType

DEFAULT_BRONZE_PATH = "data/lakehouse/bronze/clickstream_events"
DEFAULT_SILVER_PATH = "data/lakehouse/silver/clickstream_events"
DEFAULT_SILVER_CHECKPOINT_PATH = "data/lakehouse/_checkpoints/silver_clickstream_events"
DEFAULT_DEDUPE_WATERMARK_DELAY = "10 minutes"

# Columns present on the bronze table (see
# streaming_job.stream_to_bronze.EVENT_SCHEMA) that silver re-casts
# explicitly rather than trusting bronze's typing to never drift.
_STRING_COLUMNS = (
    "event_id",
    "user_id",
    "session_id",
    "event_type",
    "category",
    "product_id",
)


def build_spark_session(app_name="realtime-streaming-lakehouse-silver"):
    """Create (or fetch) the SparkSession used by this job."""
    return SparkSession.builder.appName(app_name).getOrCreate()


def read_bronze_stream(spark, bronze_path=None):
    """Open a streaming DataFrame reading the Delta Lake bronze table.

    Structured Streaming treats a Delta table as a stream source out of
    the box: each micro-batch picks up new files committed to
    `bronze_path` since the last processed offset.
    """
    bronze_path = bronze_path or os.environ.get("BRONZE_PATH", DEFAULT_BRONZE_PATH)
    return spark.readStream.format("delta").load(bronze_path)


def cast_event_types(bronze_df):
    """Re-assert the expected Spark type for every bronze column.

    Works on both streaming and batch DataFrames -- `withColumn` with a
    `.cast(...)` is a plain column expression, not an aggregation, so it
    carries over unchanged whichever kind of DataFrame it's applied to.
    """
    typed = bronze_df
    for column_name in _STRING_COLUMNS:
        typed = typed.withColumn(column_name, col(column_name).cast(StringType()))
    typed = typed.withColumn("price", col("price").cast(DoubleType()))
    typed = typed.withColumn("timestamp", col("timestamp").cast(TimestampType()))
    return typed


def dedupe_events(typed_df, watermark_delay=DEFAULT_DEDUPE_WATERMARK_DELAY):
    """Drop duplicate events by `event_id`, bounded by a watermark.

    `withWatermark` on the `timestamp` event-time column tells Spark how
    long to keep per-`event_id` dedup state around before it can safely
    forget about a given id -- without it, a streaming `dropDuplicates`
    would have to retain state for every `event_id` ever seen, forever.
    On a batch DataFrame `withWatermark` is a no-op (there's no
    incremental state to bound), which is what makes this testable
    without a running streaming query -- see
    tests/test_stream_to_silver.py.
    """
    return typed_df.withWatermark("timestamp", watermark_delay).dropDuplicates(["event_id"])


def add_ingestion_timestamp(df):
    """Stamp each row with the wall-clock time it was processed into silver."""
    return df.withColumn("ingestion_ts", current_timestamp())


def transform_bronze_to_silver(bronze_df, watermark_delay=DEFAULT_DEDUPE_WATERMARK_DELAY):
    """Compose the full bronze -> silver transform: cast, dedupe, stamp.

    Returns a DataFrame with the same columns as the bronze source
    (now explicitly re-typed) plus `ingestion_ts`, deduped by
    `event_id`.
    """
    typed = cast_event_types(bronze_df)
    deduped = dedupe_events(typed, watermark_delay=watermark_delay)
    return add_ingestion_timestamp(deduped)


def write_to_silver(
    silver_df,
    silver_path=None,
    checkpoint_path=None,
    output_mode="append",
    trigger_interval=None,
):
    """Persist the transformed silver DataFrame to the Delta Lake silver table.

    Dispatches on `silver_df.isStreaming`, mirroring
    `streaming_job.stream_to_bronze.write_to_bronze`:

    - Streaming DataFrame: starts a `writeStream` query writing to
      `silver_path` in Delta format, using `checkpoint_path` to track
      progress. Returns the running `StreamingQuery`.
    - Batch DataFrame (e.g. a micro-batch stand-in used in tests): does
      a plain `write.format("delta")` to `silver_path` and returns
      `None`.

    `silver_path`/`checkpoint_path` default to `DEFAULT_SILVER_PATH` /
    `DEFAULT_SILVER_CHECKPOINT_PATH`, overridable via the `SILVER_PATH`
    / `SILVER_CHECKPOINT_PATH` environment variables or direct
    arguments (tests pass a temp directory explicitly).
    """
    silver_path = silver_path or os.environ.get("SILVER_PATH", DEFAULT_SILVER_PATH)

    if silver_df.isStreaming:
        checkpoint_path = checkpoint_path or os.environ.get(
            "SILVER_CHECKPOINT_PATH", DEFAULT_SILVER_CHECKPOINT_PATH
        )
        writer = (
            silver_df.writeStream.format("delta")
            .option("checkpointLocation", checkpoint_path)
            .outputMode(output_mode)
        )
        if trigger_interval:
            writer = writer.trigger(processingTime=trigger_interval)
        return writer.start(silver_path)

    silver_df.write.format("delta").mode(output_mode).save(silver_path)
    return None


def run_silver(
    bronze_path=None,
    silver_path=None,
    checkpoint_path=None,
    trigger_interval=None,
    watermark_delay=DEFAULT_DEDUPE_WATERMARK_DELAY,
):
    """Build and start the read-bronze -> transform -> write-silver query.

    This is the silver-layer counterpart to
    `streaming_job.stream_to_bronze.run_bronze`: reads the Delta bronze
    table as a stream, applies `transform_bronze_to_silver`, and writes
    the result to the Delta silver table. Returns the running
    `StreamingQuery` so callers can `.awaitTermination()` or stop it.
    """
    spark = build_spark_session()
    bronze = read_bronze_stream(spark, bronze_path=bronze_path)
    silver = transform_bronze_to_silver(bronze, watermark_delay=watermark_delay)
    return write_to_silver(
        silver,
        silver_path=silver_path,
        checkpoint_path=checkpoint_path,
        trigger_interval=trigger_interval,
    )


def main():
    query = run_silver()
    query.awaitTermination()


if __name__ == "__main__":
    main()
