"""Explicit Spark StructType schemas for UrgenceNet.ma datasets.

The event schema matches the exact 11 fields documented in Section 2.1 of the
official project PDF. The facilities schema will be cross-checked against the
provided facilities.json file before executing Partie 3.
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Explicit schema for urgences_history.jsonl and Kafka topic `urgences`
URGENCES_EVENT_SCHEMA = StructType(
    [
        StructField("visit_id", StringType(), nullable=False),
        StructField("patient_id", StringType(), nullable=False),
        StructField("facility_id", StringType(), nullable=False),
        StructField("city", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("priority", IntegerType(), nullable=True),
        StructField("wait_minutes", IntegerType(), nullable=True),
        StructField("department", StringType(), nullable=True),
        StructField("desk_id", StringType(), nullable=True),
        StructField("transfer_to", StringType(), nullable=True),
        StructField("event_time", TimestampType(), nullable=False),
    ]
)

VALID_STATUSES = (
    "ARRIVED",
    "TRIAGED",
    "CARE_STARTED",
    "DISCHARGED",
    "TRANSFERRED",
)

# Provisional explicit schema for facilities.json (Official PDF Section 2.1).
# Field names must be verified against the provided facilities.json in Phase 3.
FACILITIES_SCHEMA = StructType(
    [
        StructField("facility_id", StringType(), nullable=False),
        StructField("name", StringType(), nullable=False),
        StructField("city", StringType(), nullable=False),
        StructField("hospital_group", StringType(), nullable=False),
        StructField("type", StringType(), nullable=False),
        StructField("beds", IntegerType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
    ]
)
