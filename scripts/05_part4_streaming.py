"""Partie 4: Kafka ingestion, raw Bronze archive, and event-time observations."""

from __future__ import annotations

import argparse
import json

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from src.common.schemas import URGENCES_EVENT_SCHEMA
from src.common.spark_session import create_spark_session
from src.common.storage import load_config


class WatermarkProgress(StreamingQueryListener):
    """Log the watermark and dropped-row counts beside the console output."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        progress = event.progress
        if progress.name.startswith("part4_watermark"):
            print(
                "WATERMARK "
                + json.dumps(
                    {
                        "batch_id": progress.batchId,
                        "input_rows": progress.numInputRows,
                        "event_time": progress.eventTime,
                        "rows_dropped": sum(
                            operator.numRowsDroppedByWatermark
                            for operator in progress.stateOperators
                        ),
                    },
                    sort_keys=True,
                ),
                flush=True,
            )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--trigger", default="5 seconds", help="Micro-batch interval.")
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        help="Limit Kafka offsets per micro-batch.",
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process the existing backlog and exit, reusing the configured checkpoints.",
    )
    parser.add_argument(
        "--watermark-topic",
        help="Run only the watermark query on a separate Kafka topic for a controlled test.",
    )
    args = parser.parse_args()

    if args.max_offsets_per_trigger is not None and args.max_offsets_per_trigger < 1:
        parser.error("--max-offsets-per-trigger must be positive")

    config = load_config()
    spark = create_spark_session("UrgenceNet-Part4-Streaming", config=config)
    spark.sparkContext.setLogLevel("WARN")
    listener = WatermarkProgress()
    spark.streams.addListener(listener)
    queries = []

    def start(writer, name, mode, **options):
        writer = (
            writer.queryName(name)
            .outputMode(mode)
            .option("checkpointLocation", f"{config.checkpoints_dir}/part4/{name}")
        )
        if args.available_now:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=args.trigger)
        queries.append(writer.start(**options))

    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
            .option("subscribe", args.watermark_topic or config.kafka_topic)
            .option("startingOffsets", args.starting_offsets)
        )
        if args.max_offsets_per_trigger is not None:
            source = source.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        raw = source.load().selectExpr(
            "CAST(value AS STRING) AS value", "partition", "offset"
        )
        events = raw.select(
            F.from_json("value", URGENCES_EVENT_SCHEMA).alias("event"),
            "partition",
            "offset",
        ).select("event.*", "partition", "offset")
        triaged = events.where(
            (F.col("status") == "TRIAGED") & F.col("priority").isNotNull()
        )

        if not args.watermark_topic:
            start(events.writeStream.format("console"), "part4_events", "append")
            # Kafka values are already JSON. A text sink preserves each JSON line verbatim.
            start(
                raw.select("value").writeStream.format("text"),
                "part4_bronze",
                "append",
                path=config.bronze_urgences_raw,
            )
            counts = triaged.groupBy("city", "priority").count()
            start(
                counts.writeStream.format("console").option("numRows", 30),
                "part4_triage_totals",
                "complete",
            )

        windowed = (
            triaged.where(F.col("event_time").isNotNull())
            .withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "5 minutes"), "city")
            .count()
        )
        watermark_name = "part4_watermark"
        if args.watermark_topic:
            watermark_name += f"_{args.watermark_topic}"
        start(windowed.writeStream.format("console"), watermark_name, "update")

        if args.available_now:
            for query in queries:
                query.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
