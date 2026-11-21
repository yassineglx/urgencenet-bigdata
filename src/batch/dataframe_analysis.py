"""Partie 3 — Spark SQL & DataFrames batch analytics for UrgenceNet.ma.

Implements every required structured-API operation from Official PDF Section 3.3:
1. Read `urgences_history.jsonl` and `facilities.json` with explicit `StructType`
   schemas (no schema inference, UTC timestamps).
2. Recompute average `wait_minutes` per city via DataFrame API and Spark SQL.
3. Join events with `facilities` and aggregate care count & avg wait by `type` and `city`.
4. Compare Python UDF `wait_band(wait_minutes)` vs native `when`/`otherwise`.
5. Recompute waiting time between `ARRIVED` and `CARE_STARTED` via self-join and
   validate coherence against `wait_minutes`.
6. Deduplicate with `dropDuplicates(['visit_id', 'status'])`, audit payload
   consistency, and write Silver Parquet partitioned by `city` to MinIO.
7. Capture full `explain(True)` output on the join (Parsed, Analyzed, Catalyst
   Optimized, and Physical plans).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.common.schemas import FACILITIES_SCHEMA, URGENCES_EVENT_SCHEMA


def read_events_df(spark: SparkSession, input_uri: str) -> DataFrame:
    """Read Bronze JSONL events using the explicit `URGENCES_EVENT_SCHEMA` (no inference)."""
    return spark.read.schema(URGENCES_EVENT_SCHEMA).json(input_uri)


def read_facilities_df(spark: SparkSession, facilities_uri: str) -> DataFrame:
    """Read `facilities.json` using the explicit `FACILITIES_SCHEMA` (no inference)."""
    return (
        spark.read.option("multiLine", "true")
        .schema(FACILITIES_SCHEMA)
        .json(facilities_uri)
    )


def avg_wait_by_city_df(events_df: DataFrame) -> DataFrame:
    """Recompute care intake count and average wait time per city via DataFrame API."""
    return (
        events_df.filter(
            (F.col("status") == "CARE_STARTED") & F.col("wait_minutes").isNotNull()
        )
        .groupBy("city")
        .agg(
            F.count("*").alias("care_count"),
            F.sum("wait_minutes").alias("sum_wait_minutes"),
            F.avg("wait_minutes").alias("avg_wait_minutes"),
        )
        .orderBy(F.desc("care_count"), F.asc("city"))
    )


def avg_wait_by_city_sql(spark: SparkSession, events_df: DataFrame, view_name: str = "urgences_events") -> DataFrame:
    """Recompute care intake count and average wait time per city via Spark SQL."""
    events_df.createOrReplaceTempView(view_name)
    return spark.sql(
        f"""
        SELECT
            city,
            COUNT(*) AS care_count,
            SUM(wait_minutes) AS sum_wait_minutes,
            AVG(wait_minutes) AS avg_wait_minutes
        FROM {view_name}
        WHERE status = 'CARE_STARTED'
          AND wait_minutes IS NOT NULL
        GROUP BY city
        ORDER BY care_count DESC, city ASC
        """
    )


def join_events_with_facilities(events_df: DataFrame, facilities_df: DataFrame) -> DataFrame:
    """Join events with the 40-facility reference dataset on `facility_id`."""
    fac_ref = facilities_df.select(
        "facility_id",
        F.col("name").alias("facility_name"),
        "hospital_group",
        F.col("type").alias("facility_type"),
        "beds",
    )
    return events_df.join(fac_ref, on="facility_id", how="inner")


def aggregate_by_facility_type_and_city(joined_df: DataFrame) -> DataFrame:
    """Compute care count and average waiting time by facility type and city."""
    return (
        joined_df.filter(
            (F.col("status") == "CARE_STARTED") & F.col("wait_minutes").isNotNull()
        )
        .groupBy("city", "facility_type")
        .agg(
            F.count("*").alias("care_count"),
            F.avg("wait_minutes").alias("avg_wait_minutes"),
            F.min("wait_minutes").alias("min_wait_minutes"),
            F.max("wait_minutes").alias("max_wait_minutes"),
        )
        .orderBy(F.asc("city"), F.asc("facility_type"))
    )


def wait_band_py(wait_minutes: int | float | None) -> str | None:
    """Pure Python implementation of `wait_band` for Spark Python UDF."""
    if wait_minutes is None:
        return None
    if wait_minutes < 15:
        return "court"
    if wait_minutes <= 45:
        return "moyen"
    return "long"


wait_band_udf = F.udf(wait_band_py, StringType())


def wait_band_native_expr(col_name: str = "wait_minutes") -> Column:
    """Catalyst/Tungsten native `when`/`otherwise` equivalent of `wait_band`."""
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit(None).cast(StringType()))
        .when(c < 15, F.lit("court"))
        .when(c <= 45, F.lit("moyen"))
        .otherwise(F.lit("long"))
    )


def reconstruct_wait_time_self_join(dedup_events_df: DataFrame) -> DataFrame:
    """Recompute delay between `ARRIVED` and `CARE_STARTED` per `visit_id` via self-join."""
    arrived_df = dedup_events_df.filter(F.col("status") == "ARRIVED").select(
        "visit_id",
        F.col("event_time").alias("arrived_time"),
    )
    care_df = dedup_events_df.filter(F.col("status") == "CARE_STARTED").select(
        "visit_id",
        "city",
        "facility_id",
        F.col("event_time").alias("care_started_time"),
        "wait_minutes",
    )
    return arrived_df.join(care_df, on="visit_id", how="inner").withColumn(
        "recalculated_wait_minutes",
        (F.unix_timestamp("care_started_time") - F.unix_timestamp("arrived_time")) / F.lit(60.0),
    ).withColumn(
        "abs_diff_minutes",
        F.abs(F.col("recalculated_wait_minutes") - F.col("wait_minutes")),
    )


def deduplicate_events(events_df: DataFrame) -> DataFrame:
    """Deduplicate events on `(visit_id, status)` as required by Official PDF §3.3.2."""
    return events_df.dropDuplicates(["visit_id", "status"])


def count_conflicting_duplicate_groups(events_df: DataFrame) -> int:
    """Check whether any duplicate `(visit_id, status)` key has differing payload rows."""
    payload_cols = [c for c in events_df.columns if c not in ("visit_id", "status")]
    payload_struct = F.struct(*payload_cols)
    conflicts = (
        events_df.groupBy("visit_id", "status")
        .agg(
            F.count("*").alias("row_count"),
            F.countDistinct(payload_struct).alias("distinct_payloads"),
        )
        .filter((F.col("row_count") > 1) & (F.col("distinct_payloads") > 1))
        .count()
    )
    return int(conflicts)


def get_full_explain_text(df: DataFrame) -> str:
    """Return the exact full `explain(True)` output (Parsed, Analyzed, Optimized, Physical)."""
    return str(df._jdf.queryExecution().toString())
