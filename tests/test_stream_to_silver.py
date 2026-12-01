"""Unit tests for streaming_job/stream_to_silver.py.

Exercises `cast_event_types`, `dedupe_events`, `add_ingestion_timestamp`,
and `write_to_silver` against a local-mode SparkSession using batch
DataFrames standing in for bronze micro-batches -- no broker, streaming
query, or real bronze table required, so these run in plain `pytest`.
"""
import json

import pytest

# pyspark is a heavy dependency and is not installed everywhere (it is pulled
# in by requirements.txt and by the project's Docker environment). Skip the
# whole module rather than breaking collection of the other test files.
pytest.importorskip("pyspark", reason="pyspark not installed")

from pyspark.sql import Row, SparkSession  # noqa: E402

from producer.produce_events import generate_event  # noqa: E402
from streaming_job.stream_to_bronze import parse_events  # noqa: E402
from streaming_job.stream_to_silver import (  # noqa: E402
    add_ingestion_timestamp,
    cast_event_types,
    dedupe_events,
    transform_bronze_to_silver,
    write_to_silver,
)

try:
    from delta import configure_spark_with_delta_pip  # noqa: E402
except ImportError:  # delta-spark not installed in this environment
    configure_spark_with_delta_pip = None


@pytest.fixture(scope="module")
def spark():
    builder = SparkSession.builder.appName("test-stream-to-silver").master("local[1]")
    if configure_spark_with_delta_pip is not None:
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        builder = configure_spark_with_delta_pip(builder)
    session = builder.getOrCreate()
    yield session
    session.stop()


def _bronze_df(spark, events):
    """Build a batch DataFrame shaped like the bronze table's output

    (i.e. already run through `parse_events`, same as a real bronze
    micro-batch would be before landing in the Delta bronze table).
    """
    rows = [Row(value=json.dumps(event)) for event in events]
    raw_df = spark.createDataFrame(rows)
    return parse_events(raw_df)


def test_cast_event_types_preserves_values(spark):
    event = generate_event()
    bronze_df = _bronze_df(spark, [event])

    typed = cast_event_types(bronze_df).collect()

    assert len(typed) == 1
    row = typed[0]
    assert row["event_id"] == event["event_id"]
    assert row["category"] == event["category"]
    assert row["price"] == pytest.approx(event["price"])


def test_cast_event_types_output_dtypes(spark):
    event = generate_event()
    bronze_df = _bronze_df(spark, [event])

    typed = cast_event_types(bronze_df)
    dtypes = dict(typed.dtypes)

    assert dtypes["event_id"] == "string"
    assert dtypes["price"] == "double"
    assert dtypes["timestamp"] == "timestamp"


def test_dedupe_events_drops_duplicate_event_ids(spark):
    event = generate_event()
    duplicate = dict(event)  # same event_id, simulating a redelivered record
    other = generate_event()
    bronze_df = _bronze_df(spark, [event, duplicate, other])
    typed = cast_event_types(bronze_df)

    deduped = dedupe_events(typed).collect()

    assert {row["event_id"] for row in deduped} == {event["event_id"], other["event_id"]}
    assert len(deduped) == 2


def test_dedupe_events_keeps_distinct_ids(spark):
    events = [generate_event() for _ in range(4)]
    bronze_df = _bronze_df(spark, events)
    typed = cast_event_types(bronze_df)

    deduped = dedupe_events(typed).collect()

    assert {row["event_id"] for row in deduped} == {e["event_id"] for e in events}


def test_add_ingestion_timestamp_adds_column(spark):
    event = generate_event()
    bronze_df = _bronze_df(spark, [event])
    typed = cast_event_types(bronze_df)

    stamped = add_ingestion_timestamp(typed)

    assert "ingestion_ts" in stamped.columns
    assert dict(stamped.dtypes)["ingestion_ts"] == "timestamp"
    row = stamped.collect()[0]
    assert row["ingestion_ts"] is not None


def test_transform_bronze_to_silver_dedupes_and_stamps(spark):
    event = generate_event()
    duplicate = dict(event)
    bronze_df = _bronze_df(spark, [event, duplicate])

    silver = transform_bronze_to_silver(bronze_df).collect()

    assert len(silver) == 1
    assert silver[0]["event_id"] == event["event_id"]
    assert silver[0]["ingestion_ts"] is not None


def test_write_to_silver_persists_transformed_events_as_delta(spark, tmp_path):
    pytest.importorskip("delta", reason="delta-spark not installed")

    events = [generate_event() for _ in range(3)]
    bronze_df = _bronze_df(spark, events)
    silver = transform_bronze_to_silver(bronze_df)
    silver_path = str(tmp_path / "silver" / "clickstream_events")

    result = write_to_silver(silver, silver_path=silver_path)

    assert result is None  # batch write path: no streaming query to hand back
    written = spark.read.format("delta").load(silver_path)
    assert {row["event_id"] for row in written.collect()} == {e["event_id"] for e in events}
    assert "ingestion_ts" in written.columns


def test_write_to_silver_appends_across_multiple_batches(spark, tmp_path):
    pytest.importorskip("delta", reason="delta-spark not installed")

    first_batch = [generate_event() for _ in range(2)]
    second_batch = [generate_event() for _ in range(2)]
    silver_path = str(tmp_path / "silver" / "clickstream_events")

    write_to_silver(transform_bronze_to_silver(_bronze_df(spark, first_batch)), silver_path=silver_path)
    write_to_silver(transform_bronze_to_silver(_bronze_df(spark, second_batch)), silver_path=silver_path)

    written = spark.read.format("delta").load(silver_path)
    expected_ids = {e["event_id"] for e in first_batch + second_batch}
    assert {row["event_id"] for row in written.collect()} == expected_ids
    assert written.count() == 4
