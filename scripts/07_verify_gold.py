"""Batch read-back of the Gold Delta tables: samples, totals and DESCRIBE HISTORY."""

from pyspark.sql import functions as F

from src.common.spark_session import create_spark_session
from src.common.storage import load_config

config = load_config()
gold = f"{config.s3a_bucket}/gold"
spark = create_spark_session(
    "UrgenceNet-Part5-Gold-Verify",
    config=config,
    extra_conf={
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    },
)
spark.sparkContext.setLogLevel("ERROR")

kpi = spark.read.format("delta").load(config.gold_kpi_facility_10min)
silver = spark.read.parquet(config.silver_urgences_clean)
print("== kpi_facility_10min")
print("TOTALS", kpi.agg(
    F.count("*").alias("rows"), F.countDistinct("window_start", "facility_id").alias("distinct_keys"),
    F.sum("arrivals").alias("arrivals"), F.sum("care_count").alias("care_count"),
).first().asDict())
print("SILVER", silver.agg(
    F.count("*").alias("rows"),
    F.count(F.when(F.col("status") == "ARRIVED", 1)).alias("arrivals"),
    F.count(F.when(F.col("status") == "CARE_STARTED", 1)).alias("care_count"),
).first().asDict())
kpi.select(
    "window_start", "window_end", "facility_id", "city", "hospital_group", "arrivals", "care_count",
    F.round("avg_wait_minutes", 2).alias("avg_wait"),
).orderBy(F.desc("arrivals"), "window_start", "facility_id").show(12, False)
print("== DESCRIBE HISTORY kpi_facility_10min")
spark.sql(f"DESCRIBE HISTORY delta.`{config.gold_kpi_facility_10min}`").select(
    "version", "timestamp", "operation", "isolationLevel",
    F.col("operationMetrics.numTargetRowsInserted").alias("inserted"),
    F.col("operationMetrics.numTargetRowsUpdated").alias("updated"),
    F.col("operationMetrics.numOutputRows").alias("output_rows"),
    "engineInfo",
).show(30, False)

print("== kpi_priority_sliding")
sliding = spark.read.format("delta").load(f"{gold}/kpi_priority_sliding")
print("TOTALS", sliding.agg(F.count("*").alias("rows"), F.countDistinct("window_start", "facility_id").alias("keys")).first().asDict())
sliding.select(
    "window_start", "window_end", "facility_id", "hospital_group", "triaged", "priority_cases",
    F.round("priority_share", 3).alias("priority_share"),
).orderBy(F.desc("triaged"), "window_start", "facility_id").show(10, False)

print("== kpi_desk_sessions (sessions closes par le watermark)")
sessions = spark.read.format("delta").load(f"{gold}/kpi_desk_sessions")
print("TOTALS", sessions.agg(F.count("*").alias("sessions"), F.countDistinct("desk_id").alias("desks"), F.sum("triage_count").alias("triages")).first().asDict())
sessions.withColumn("duration_minutes", F.round("duration_minutes", 2)).orderBy(
    F.desc("duration_minutes"), "desk_id").show(10, False)
spark.stop()
