"""Unit tests for explicit schemas and Medallion storage path configuration."""

from pyspark.sql.types import IntegerType, StringType, StructType, TimestampType

from src.common.schemas import URGENCES_EVENT_SCHEMA, VALID_STATUSES
from src.common.storage import PlatformConfig


def test_urgences_event_schema_fields_match_official_pdf() -> None:
    """Verify exact 11 field names and data types from Official PDF Section 2.1."""
    assert isinstance(URGENCES_EVENT_SCHEMA, StructType)
    fields = {f.name: f for f in URGENCES_EVENT_SCHEMA.fields}

    expected_order = [
        "visit_id",
        "patient_id",
        "facility_id",
        "city",
        "status",
        "priority",
        "wait_minutes",
        "department",
        "desk_id",
        "transfer_to",
        "event_time",
    ]
    assert [f.name for f in URGENCES_EVENT_SCHEMA.fields] == expected_order

    assert isinstance(fields["visit_id"].dataType, StringType)
    assert isinstance(fields["patient_id"].dataType, StringType)
    assert isinstance(fields["facility_id"].dataType, StringType)
    assert isinstance(fields["city"].dataType, StringType)
    assert isinstance(fields["status"].dataType, StringType)
    assert isinstance(fields["priority"].dataType, IntegerType)
    assert isinstance(fields["wait_minutes"].dataType, IntegerType)
    assert isinstance(fields["department"].dataType, StringType)
    assert isinstance(fields["desk_id"].dataType, StringType)
    assert isinstance(fields["transfer_to"].dataType, StringType)
    assert isinstance(fields["event_time"].dataType, TimestampType)

    # Optional fields must be nullable
    for optional_field in ("priority", "wait_minutes", "department", "desk_id", "transfer_to"):
        assert fields[optional_field].nullable is True


def test_valid_statuses_match_lifecycle() -> None:
    assert VALID_STATUSES == (
        "ARRIVED",
        "TRIAGED",
        "CARE_STARTED",
        "DISCHARGED",
        "TRANSFERRED",
    )


def test_medallion_storage_paths() -> None:
    cfg = PlatformConfig(minio_bucket="lake")
    assert cfg.bronze_history_dir == "s3a://lake/bronze/history"
    assert cfg.bronze_history_file == "s3a://lake/bronze/history/urgences_history.jsonl"
    assert cfg.bronze_urgences_raw == "s3a://lake/bronze/urgences_raw"
    assert cfg.silver_urgences_history == "s3a://lake/silver/urgences_history"
    assert cfg.silver_urgences_clean == "s3a://lake/silver/urgences_clean"
    assert cfg.gold_kpi_facility_10min == "s3a://lake/gold/kpi_facility_10min"
    assert cfg.gold_graph_analysis == "s3a://lake/gold/graph_analysis"
    assert cfg.checkpoints_dir == "s3a://lake/checkpoints"
