"""Unit and integration tests for Partie 2 (RDD) and Partie 3 (DataFrames/SQL) logic."""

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

from src.batch.dataframe_analysis import (
    aggregate_by_facility_type_and_city,
    avg_wait_by_city_df,
    avg_wait_by_city_sql,
    count_conflicting_duplicate_groups,
    deduplicate_events,
    get_full_explain_text,
    join_events_with_facilities,
    read_events_df,
    read_facilities_df,
    reconstruct_wait_time_self_join,
    wait_band_native_expr,
    wait_band_py,
    wait_band_udf,
)
from src.batch.rdd_analysis import (
    build_avg_wait_by_city_aggregate_rdd,
    build_avg_wait_by_city_reduce_rdd,
    build_care_counts_by_city_rdd,
    build_facility_care_counts_rdd,
    build_priority_counts_triaged_rdd,
    filter_care_started,
    filter_valid_wait_care_started,
    load_events_rdd,
)

FACILITIES_PATH = PROJECT_ROOT / "data" / "reference" / "facilities.json"


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.appName("UrgenceNet-BatchLogic-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture()
def sample_jsonl(tmp_path: Path) -> Path:
    """Create a small deterministic JSONL fixture with duplicates, nulls, and transfers."""
    events = [
        # Visit 1 (Casablanca, F-011, wait=10 -> court)
        {
            "visit_id": "V-0000001",
            "patient_id": "P-00001",
            "facility_id": "F-011",
            "city": "Casablanca",
            "status": "ARRIVED",
            "priority": None,
            "wait_minutes": None,
            "department": "Traumatologie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T10:00:00Z",
        },
        {
            "visit_id": "V-0000001",
            "patient_id": "P-00001",
            "facility_id": "F-011",
            "city": "Casablanca",
            "status": "TRIAGED",
            "priority": 1,
            "wait_minutes": None,
            "department": "Traumatologie",
            "desk_id": "T-CAS-01",
            "transfer_to": None,
            "event_time": "2026-11-10T10:03:00Z",
        },
        {
            "visit_id": "V-0000001",
            "patient_id": "P-00001",
            "facility_id": "F-011",
            "city": "Casablanca",
            "status": "CARE_STARTED",
            "priority": 1,
            "wait_minutes": 10,
            "department": "Traumatologie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T10:10:00Z",
        },
        # Exact duplicate of Visit 1 CARE_STARTED
        {
            "visit_id": "V-0000001",
            "patient_id": "P-00001",
            "facility_id": "F-011",
            "city": "Casablanca",
            "status": "CARE_STARTED",
            "priority": 1,
            "wait_minutes": 10,
            "department": "Traumatologie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T10:10:00Z",
        },
        # Visit 2 (Casablanca, F-012, wait=45 -> moyen)
        {
            "visit_id": "V-0000002",
            "patient_id": "P-00002",
            "facility_id": "F-012",
            "city": "Casablanca",
            "status": "ARRIVED",
            "priority": None,
            "wait_minutes": None,
            "department": "Cardiologie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T11:00:00Z",
        },
        {
            "visit_id": "V-0000002",
            "patient_id": "P-00002",
            "facility_id": "F-012",
            "city": "Casablanca",
            "status": "TRIAGED",
            "priority": 3,
            "wait_minutes": None,
            "department": "Cardiologie",
            "desk_id": "T-CAS-02",
            "transfer_to": None,
            "event_time": "2026-11-10T11:05:00Z",
        },
        {
            "visit_id": "V-0000002",
            "patient_id": "P-00002",
            "facility_id": "F-012",
            "city": "Casablanca",
            "status": "CARE_STARTED",
            "priority": 3,
            "wait_minutes": 45,
            "department": "Cardiologie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T11:45:00Z",
        },
        # Visit 3 (Rabat, F-023, wait=60 -> long)
        {
            "visit_id": "V-0000003",
            "patient_id": "P-00003",
            "facility_id": "F-023",
            "city": "Rabat",
            "status": "ARRIVED",
            "priority": None,
            "wait_minutes": None,
            "department": "Pédiatrie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T12:00:00Z",
        },
        {
            "visit_id": "V-0000003",
            "patient_id": "P-00003",
            "facility_id": "F-023",
            "city": "Rabat",
            "status": "TRIAGED",
            "priority": 5,
            "wait_minutes": None,
            "department": "Pédiatrie",
            "desk_id": "T-RAB-01",
            "transfer_to": None,
            "event_time": "2026-11-10T12:08:00Z",
        },
        {
            "visit_id": "V-0000003",
            "patient_id": "P-00003",
            "facility_id": "F-023",
            "city": "Rabat",
            "status": "CARE_STARTED",
            "priority": 5,
            "wait_minutes": 60,
            "department": "Pédiatrie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T13:00:00Z",
        },
        # Edge case: CARE_STARTED with null wait_minutes (must be skipped in average)
        {
            "visit_id": "V-0000004",
            "patient_id": "P-00004",
            "facility_id": "F-023",
            "city": "Rabat",
            "status": "CARE_STARTED",
            "priority": 2,
            "wait_minutes": None,
            "department": "Pédiatrie",
            "desk_id": None,
            "transfer_to": None,
            "event_time": "2026-11-10T14:00:00Z",
        },
    ]
    out = tmp_path / "fixture.jsonl"
    out.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
    return out


def test_wait_band_boundary_values_python_and_native(spark: SparkSession) -> None:
    """Verify exact <15 (court), 15..45 (moyen), >45 (long), and null handling."""
    cases = [
        (None, None),
        (0, "court"),
        (14, "court"),
        (15, "moyen"),
        (30, "moyen"),
        (45, "moyen"),
        (46, "long"),
        (120, "long"),
    ]
    for val, expected in cases:
        assert wait_band_py(val) == expected

    df = spark.createDataFrame([(v,) for v, _ in cases], schema="wait_minutes INT")
    checked = df.select(
        "wait_minutes",
        wait_band_udf(F.col("wait_minutes")).alias("udf_band"),
        wait_band_native_expr("wait_minutes").alias("native_band"),
    ).collect()
    for row, (_, expected) in zip(checked, cases):
        assert row["udf_band"] == expected
        assert row["native_band"] == expected


def test_rdd_and_dataframe_sql_equivalence_and_null_handling(
    spark: SparkSession, sample_jsonl: Path
) -> None:
    """Verify Partie 2 RDD, Partie 3 DataFrame, and Partie 3 SQL agree exactly."""
    sc = spark.sparkContext
    events_rdd = load_events_rdd(sc, str(sample_jsonl))
    care_rdd = filter_care_started(events_rdd)
    valid_care_rdd = filter_valid_wait_care_started(care_rdd)

    # Casablanca has 3 CARE_STARTED (10, 10, 45 => avg 65/3 = 21.6667); Rabat has 2 CARE_STARTED (1 valid=60, 1 null)
    care_counts = dict(build_care_counts_by_city_rdd(care_rdd).collect())
    assert care_counts == {"Casablanca": 3, "Rabat": 2}

    avg_reduce = dict(build_avg_wait_by_city_reduce_rdd(valid_care_rdd).collect())
    avg_agg = dict(build_avg_wait_by_city_aggregate_rdd(valid_care_rdd).collect())
    assert avg_reduce.keys() == avg_agg.keys() == {"Casablanca", "Rabat"}
    assert abs(avg_reduce["Casablanca"][0] - (65.0 / 3.0)) < 1e-6
    assert abs(avg_agg["Casablanca"][0] - (65.0 / 3.0)) < 1e-6
    assert avg_reduce["Rabat"] == (60.0, 1, 60.0)
    assert avg_agg["Rabat"] == (60.0, 1, 60.0)

    # Priority counts must consider TRIAGED only
    priorities = dict(build_priority_counts_triaged_rdd(events_rdd).collect())
    assert priorities == {1: 1, 3: 1, 5: 1}

    # Top facilities ordering
    top_facs = build_facility_care_counts_rdd(care_rdd).takeOrdered(2, key=lambda kv: (-kv[1], kv[0]))
    assert top_facs == [("F-011", 2), ("F-023", 2)]

    # Cross-check with Partie 3 DataFrame & SQL
    events_df = read_events_df(spark, str(sample_jsonl))
    df_res = {r["city"]: (r["avg_wait_minutes"], r["care_count"]) for r in avg_wait_by_city_df(events_df).collect()}
    sql_res = {r["city"]: (r["avg_wait_minutes"], r["care_count"]) for r in avg_wait_by_city_sql(spark, events_df).collect()}
    assert df_res == sql_res
    for city in ("Casablanca", "Rabat"):
        assert abs(df_res[city][0] - avg_reduce[city][0]) < 1e-6
        assert df_res[city][1] == avg_reduce[city][1]


def test_part3_join_dedup_self_join_and_explain(spark: SparkSession, sample_jsonl: Path) -> None:
    """Verify facilities join, BroadcastHashJoin plan, dedup audit, and self-join."""
    events_df = read_events_df(spark, str(sample_jsonl))
    facilities_df = read_facilities_df(spark, str(FACILITIES_PATH))

    assert count_conflicting_duplicate_groups(events_df) == 0
    dedup_df = deduplicate_events(events_df)
    assert events_df.count() == 11
    assert dedup_df.count() == 10

    joined_df = join_events_with_facilities(dedup_df, facilities_df)
    plan_txt = get_full_explain_text(joined_df)
    assert "Parsed Logical Plan" in plan_txt
    assert "Optimized Logical Plan" in plan_txt
    assert "Physical Plan" in plan_txt
    assert "BroadcastHashJoin" in plan_txt

    agg_df = aggregate_by_facility_type_and_city(joined_df)
    rows = {(r["city"], r["facility_type"]): r["avg_wait_minutes"] for r in agg_df.collect()}
    assert rows[("Casablanca", "CHU")] == 10.0
    assert rows[("Casablanca", "HOPITAL_REGIONAL")] == 45.0
    assert rows[("Rabat", "CHU")] == 60.0

    reconstructed = reconstruct_wait_time_self_join(dedup_df)
    assert reconstructed.count() == 3
    assert reconstructed.filter(F.col("abs_diff_minutes") > 1e-6).count() == 0
