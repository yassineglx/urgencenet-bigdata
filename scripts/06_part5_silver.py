"""Partie 5: clean and enrich the Kafka stream, then persist Silver Parquet."""

from __future__ import annotations

import argparse
import json

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from src.batch.dataframe_analysis import (
    join_events_with_facilities,
    read_facilities_df,
    wait_band_native_expr,
)
from src.common.schemas import URGENCES_EVENT_SCHEMA, VALID_STATUSES
from src.common.spark_session import create_spark_session
from src.common.storage import load_config


class SilverProgress(StreamingQueryListener):
    """Log Kafka offsets and dropped rows for every non-empty micro-batch."""

    def onQueryStarted(self, event):
        print(f"SILVER_STARTED run_id={event.runId}", flush=True)

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        if progress["numInputRows"] == 0:
            return
        state = progress["stateOperators"][0]
        print(
            "SILVER_PROGRESS " + json.dumps({
                "batch_id": progress["batchId"],
                "timestamp": progress["timestamp"],
                "input_rows": progress["numInputRows"],
                "start": progress["sources"][0]["startOffset"],
                "end": progress["sources"][0]["endOffset"],
                "watermark": progress.get("eventTime", {}).get("watermark"),
                "dropped_by_watermark": state["numRowsDroppedByWatermark"],
                "dropped_duplicates": state.get("customMetrics", {}).get("numDroppedDuplicateRows"),
            }, sort_keys=True),
            flush=True,
        )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"SILVER_TERMINATED run_id={event.runId}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true", help="Drain the current Kafka backlog and exit.")
    args = parser.parse_args()

    config = load_config()
    spark = create_spark_session("UrgenceNet-Part5-Silver", config=config)
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(SilverProgress())
    query = None

    try:
        facilities = read_facilities_df(spark, config.facilities_local_path)
        events = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
            .option("subscribe", config.kafka_topic)
            .option("startingOffsets", "earliest")
            .load()
            .select(
                F.from_json(F.col("value").cast("string"), URGENCES_EVENT_SCHEMA).alias("event"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
            )
            .select("event.*", "kafka_partition", "kafka_offset")
            .where(
                F.col("visit_id").isNotNull()
                & F.col("facility_id").isNotNull()
                & F.col("city").isNotNull()
                & F.col("event_time").isNotNull()
                & F.col("status").isin(*VALID_STATUSES)
            )
        )
        deduplicated = (
            events.withWatermark("event_time", "10 minutes")
            .dropDuplicatesWithinWatermark(["visit_id", "status"])
        )
        silver = (
            join_events_with_facilities(deduplicated, F.broadcast(facilities))
            .withColumn("wait_band", wait_band_native_expr())
            .withColumn("event_date_utc", F.to_date("event_time"))
        )
        writer = (
            silver.writeStream.queryName("part5_silver")
            .format("parquet")
            .outputMode("append")
            .partitionBy("city", "event_date_utc")
            .option("path", config.silver_urgences_clean)
            .option("checkpointLocation", f"{config.checkpoints_dir}/part5/silver")
        )
        if args.available_now:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="5 seconds")
        query = writer.start()
        query.awaitTermination()

        if args.available_now:
            for batch in query.recentProgress:
                print(
                    "SILVER_BATCH " + json.dumps({
                        "batch_id": batch["batchId"],
                        "input_rows": batch["numInputRows"],
                        "sources": [
                            {"start": source["startOffset"], "end": source["endOffset"]}
                            for source in batch["sources"]
                        ],
                        "state": batch["stateOperators"],
                    }, sort_keys=True),
                    flush=True,
                )
    except KeyboardInterrupt:
        pass
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
