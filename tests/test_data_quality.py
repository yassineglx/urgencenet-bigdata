"""Automated data quality and PySpark compatibility tests for UrgenceNet.ma.

Verifies `data/reference/facilities.json`, `producer.py` historical generation,
all 10 PDF data-quality criteria, and minimal Spark RDD / DataFrame compatibility
(Parts 2 & 3 schemas, joins, deduplication, and wait-time reconstruction).
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from producer import generate_history_file
from scripts.validate_dataset import (
    ALLOWED_CITIES,
    ALLOWED_GROUPS,
    ALLOWED_TYPES,
    validate_events,
    validate_facilities,
)
from src.common.schemas import FACILITIES_SCHEMA, URGENCES_EVENT_SCHEMA

FACILITIES_PATH = PROJECT_ROOT / "data" / "reference" / "facilities.json"


def test_facilities_reference_meets_all_pdf_constraints() -> None:
    """Check 40 unique facilities across 4 cities, 3 hospital groups, and 4 types."""
    fac_map, errors = validate_facilities(FACILITIES_PATH)
    assert errors == [], f"Facility validation errors: {errors}"
    assert len(fac_map) == 40

    cities = {f["city"] for f in fac_map.values()}
    groups = {f["hospital_group"] for f in fac_map.values()}
    types = {f["type"] for f in fac_map.values()}

    assert cities == ALLOWED_CITIES
    assert groups == ALLOWED_GROUPS
    assert types == ALLOWED_TYPES

    # Verify every city includes all 4 establishment types
    for city in ALLOWED_CITIES:
        city_types = {f["type"] for f in fac_map.values() if f["city"] == city}
        assert city_types == ALLOWED_TYPES, f"{city} missing types: {ALLOWED_TYPES - city_types}"

    # Verify official PDF example facility IDs exist consistently
    assert fac_map["F-012"]["city"] == "Casablanca"
    assert "F-031" in fac_map


def test_producer_history_50000_passes_all_data_quality_checks(tmp_path: Path) -> None:
    """Run producer in file mode for 50,000 events and validate all 10 quality rules."""
    out_file = tmp_path / "urgences_history.jsonl"
    summary = generate_history_file(
        output_path=out_file,
        total_events=50000,
        facilities_path=FACILITIES_PATH,
        seed=42,
        late_rate=0.05,
        duplicate_rate=0.02,
    )

    assert summary["total_events"] == 50000
    assert 11500 <= summary["distinct_visits"] <= 13000

    fac_map, fac_errors = validate_facilities(FACILITIES_PATH)
    assert fac_errors == []

    metrics, ev_errors = validate_events(out_file, fac_map, expected_events=50000)
    assert ev_errors == [], f"Data quality errors: {ev_errors}"
    assert metrics["total_events"] == 50000
    assert metrics["unique_events"] == 49000
    assert metrics["duplicate_events"] == 1000
    assert 1.5 <= metrics["duplicate_rate_pct"] <= 2.5
    assert 4.0 <= metrics["late_rate_unique_pct"] <= 6.0
    assert metrics["max_observed_lateness_seconds"] <= 900.0
    assert metrics["late_over_10min_events"] > 0


def test_spark_rdd_and_dataframe_compatibility(tmp_path: Path) -> None:
    """Verify generated JSONL & facilities.json work with Spark RDD & DataFrame APIs."""
    sample_file = tmp_path / "urgences_sample.jsonl"
    generate_history_file(
        output_path=sample_file,
        total_events=2000,
        facilities_path=FACILITIES_PATH,
        seed=7,
        late_rate=0.05,
        duplicate_rate=0.02,
    )

    spark = (
        SparkSession.builder.appName("UrgenceNet-DataQuality-Test")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        sc = spark.sparkContext

        # Part 2 compatibility: sc.textFile + json.loads + CARE_STARTED / TRIAGED filters
        rdd = sc.textFile(str(sample_file)).map(json.loads)
        assert rdd.count() == 2000
        care_rdd = rdd.filter(lambda e: e["status"] == "CARE_STARTED")
        triaged_rdd = rdd.filter(lambda e: e["status"] == "TRIAGED")
        assert care_rdd.count() > 0
        assert triaged_rdd.count() > 0

        # Part 3 compatibility: explicit StructType schemas (no inference)
        events_df = spark.read.schema(URGENCES_EVENT_SCHEMA).json(str(sample_file))
        facilities_df = (
            spark.read.option("multiLine", "true")
            .schema(FACILITIES_SCHEMA)
            .json(str(FACILITIES_PATH))
        )
        assert events_df.count() == 2000
        assert facilities_df.count() == 40
        assert events_df.filter(F.col("event_time").isNull()).count() == 0

        # Deduplication using dropDuplicates(['visit_id', 'status'])
        dedup_df = events_df.dropDuplicates(["visit_id", "status"])
        assert dedup_df.count() == 1960

        # Join with facilities reference
        joined_df = dedup_df.join(
            facilities_df.select("facility_id", "type", "hospital_group"),
            on="facility_id",
            how="inner",
        )
        assert joined_df.count() == 1960

        # Wait-time reconstruction between ARRIVED and CARE_STARTED
        arrived = dedup_df.filter(F.col("status") == "ARRIVED").select(
            "visit_id", F.col("event_time").alias("arrived_time")
        )
        care = dedup_df.filter(F.col("status") == "CARE_STARTED").select(
            "visit_id", F.col("event_time").alias("care_time"), "wait_minutes"
        )
        reconstructed = arrived.join(care, on="visit_id", how="inner").withColumn(
            "calc_wait_min",
            (F.unix_timestamp("care_time") - F.unix_timestamp("arrived_time")) / F.lit(60.0),
        )
        mismatches = reconstructed.filter(
            F.abs(F.col("calc_wait_min") - F.col("wait_minutes")) > 1e-6
        ).count()
        assert mismatches == 0

        # Parquet write partitioned by city
        parquet_out = tmp_path / "silver_parquet"
        dedup_df.write.mode("overwrite").partitionBy("city").parquet(str(parquet_out))
        partition_dirs = sorted(p.name for p in parquet_out.iterdir() if p.is_dir())
        assert partition_dirs == [
            "city=Casablanca",
            "city=Marrakech",
            "city=Rabat",
            "city=Tanger",
        ]
    finally:
        spark.stop()
