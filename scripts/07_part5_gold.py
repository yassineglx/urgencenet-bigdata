"""Partie 5: KPIs fenêtrés Silver -> Gold (Delta Lake)."""

from __future__ import annotations

import argparse
import json

from delta_tables import create_table, merge_batch
from pyspark.sql import functions as F

from src.common.spark_session import create_spark_session
from src.common.storage import load_config

WATERMARK = "10 minutes"

TUMBLING_KEYS = ["window_start", "facility_id"]
TUMBLING_SCHEMA = """
    window_start TIMESTAMP, window_end TIMESTAMP, facility_id STRING, facility_name STRING,
    city STRING, hospital_group STRING, arrivals BIGINT, care_count BIGINT, avg_wait_minutes DOUBLE
"""
SLIDING_KEYS = ["window_start", "facility_id"]
SLIDING_SCHEMA = """
    window_start TIMESTAMP, window_end TIMESTAMP, facility_id STRING, facility_name STRING,
    city STRING, hospital_group STRING, triaged BIGINT, priority_cases BIGINT, priority_share DOUBLE
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true", help="Drain the current Silver data and exit.")
    args = parser.parse_args()

    config = load_config()
    gold = f"{config.s3a_bucket}/gold"
    sliding_path = f"{gold}/kpi_priority_sliding"
    session_path = f"{gold}/kpi_desk_sessions"
    spark = create_spark_session(
        "UrgenceNet-Part5-Gold",
        config=config,
        extra_conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        },
    )
    spark.sparkContext.setLogLevel("WARN")
    queries = []

    try:
        create_table(spark, config.gold_kpi_facility_10min, TUMBLING_SCHEMA)
        create_table(spark, sliding_path, SLIDING_SCHEMA)

        # Silver is deduplicated and enriched; its _spark_metadata log makes the
        # file source read only committed files.
        silver_schema = spark.read.parquet(config.silver_urgences_clean).schema
        events = (
            spark.readStream.schema(silver_schema)
            .parquet(config.silver_urgences_clean)
            .withWatermark("event_time", WATERMARK)
        )
        facility = ["facility_id", "facility_name", "city", "hospital_group"]

        tumbling = (
            events.where(F.col("status").isin("ARRIVED", "CARE_STARTED"))
            .groupBy(F.window("event_time", "10 minutes").alias("w"), *facility)
            .agg(
                F.count(F.when(F.col("status") == "ARRIVED", 1)).alias("arrivals"),
                F.count(F.when(F.col("status") == "CARE_STARTED", 1)).alias("care_count"),
                F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))).alias("avg_wait_minutes"),
            )
            .select(
                F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                *facility, "arrivals", "care_count", "avg_wait_minutes",
            )
        )
        sliding = (
            events.where((F.col("status") == "TRIAGED") & F.col("priority").isNotNull())
            .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), *facility)
            .agg(
                F.count("*").alias("triaged"),
                F.count(F.when(F.col("priority") <= 2, 1)).alias("priority_cases"),
            )
            .select(
                F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                *facility, "triaged", "priority_cases",
                (F.col("priority_cases") / F.col("triaged")).alias("priority_share"),
            )
        )
        # Session windows do not support update mode: a session is appended once the
        # watermark has passed its end (last event + 5 minutes).
        sessions = (
            events.where((F.col("status") == "TRIAGED") & F.col("desk_id").isNotNull())
            .groupBy(F.session_window("event_time", "5 minutes").alias("w"), "desk_id", "city")
            .agg(
                F.count("*").alias("triage_count"),
                F.min("event_time").alias("first_event"),
                F.max("event_time").alias("last_event"),
            )
            .select(
                "desk_id", "city", "first_event", "last_event", "triage_count",
                ((F.unix_timestamp("last_event") - F.unix_timestamp("first_event")) / 60).alias("duration_minutes"),
            )
        )

        def start(writer, name):
            writer = writer.queryName(name).option("checkpointLocation", f"{config.checkpoints_dir}/part5/{name}")
            if args.available_now:
                writer = writer.trigger(availableNow=True)
            else:
                writer = writer.trigger(processingTime="10 seconds")
            queries.append(writer.start())

        # Update mode re-emits the full value of every changed window, so MERGE on the
        # window key stays idempotent if a batch is replayed.
        start(
            tumbling.writeStream.outputMode("update").foreachBatch(
                merge_batch(config.gold_kpi_facility_10min, TUMBLING_KEYS)
            ),
            "gold_tumbling",
        )
        start(
            sliding.writeStream.outputMode("update").foreachBatch(merge_batch(sliding_path, SLIDING_KEYS)),
            "gold_sliding",
        )
        start(
            sessions.writeStream.outputMode("append").format("delta").option("path", session_path),
            "gold_sessions",
        )

        if args.available_now:
            for query in queries:
                query.awaitTermination()
                for batch in query.recentProgress:
                    print("GOLD_BATCH " + json.dumps({
                        "query": query.name,
                        "batch_id": batch["batchId"],
                        "input_rows": batch["numInputRows"],
                        "dropped_by_watermark": [o["numRowsDroppedByWatermark"] for o in batch["stateOperators"]],
                    }), flush=True)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
