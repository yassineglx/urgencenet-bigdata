"""Batch audit of Silver against Kafka: uniqueness, completeness, accounting of every message."""

import argparse
import json

from pyspark.sql import functions as F

from src.common.schemas import URGENCES_EVENT_SCHEMA
from src.common.spark_session import create_spark_session
from src.common.storage import load_config

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--logs", nargs="+", required=True, help="Silver logs containing SILVER_PROGRESS lines")
args = parser.parse_args()

config = load_config()
spark = create_spark_session("UrgenceNet-Part5-Audit", config=config, master="local[2]")
spark.sparkContext.setLogLevel("ERROR")
kafka = (
    spark.read.format("kafka").option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
    .option("subscribe", config.kafka_topic).option("startingOffsets", "earliest").load()
    .select(F.from_json(F.col("value").cast("string"), URGENCES_EVENT_SCHEMA).alias("e"), "partition", "offset")
    .select("e.visit_id", "e.status", "e.event_time", "partition", "offset").cache()
)
silver = spark.read.parquet(config.silver_urgences_clean).cache()
recent = silver.join(
    kafka.select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset")),
    ["kafka_partition", "kafka_offset"], "left_semi").cache()

batches = {}
for path in args.logs:
    for line in open(path):
        if line.startswith("SILVER_PROGRESS "):
            record = json.loads(line.split(" ", 1)[1])
            batches[record["batch_id"]] = record
late = sum(b["dropped_by_watermark"] for b in batches.values())
dups = sum(b["dropped_duplicates"] or 0 for b in batches.values())

messages = kafka.count()
missing = kafka.select("visit_id", "status").distinct().join(
    recent.select("visit_id", "status"), ["visit_id", "status"], "left_anti").count()
n = recent.count()
print("SILVER_TOTAL", silver.count(), "cles_distinctes", silver.select("visit_id", "status").distinct().count(),
      "offsets_distincts", silver.select("kafka_partition", "kafka_offset").distinct().count())
print("KAFKA_DISPONIBLE", messages, "cles_distinctes", kafka.select("visit_id", "status").distinct().count())
print("KAFKA_PLAGE", kafka.groupBy("partition").agg(F.min("offset"), F.max("offset")).orderBy("partition").collect())
print("SILVER_DEPUIS_KAFKA", n, "lignes_lues_par_spark", sum(b["input_rows"] for b in batches.values()))
print("ECARTES_WATERMARK", late, "ECARTES_DOUBLONS", dups)
print("BILAN", f"{messages} = {n} + {dups} + {late} ->", "equilibre" if messages == n + dups + late else "ECART")
print("CLES_ABSENTES_DE_SILVER", missing)
spark.stop()
