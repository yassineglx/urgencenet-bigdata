"""Centralized storage, Kafka, and environment configuration for UrgenceNet.ma.

All paths mirror the Medallion architecture specified in the official project PDF
(Section 2.2) so that Parties 1-3 (batch) and future Parties 4-6 (streaming and
graph analysis) share consistent conventions.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PlatformConfig:
    """Runtime settings loaded from environment variables with Docker defaults."""

    # Spark cluster
    spark_master_url: str = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    spark_driver_host: str = os.getenv("SPARK_DRIVER_HOST", "")

    # MinIO / S3A object storage
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key: str = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_secret_key: str = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
    minio_bucket: str = os.getenv("MINIO_BUCKET", "lake")

    # Kafka (KRaft)
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "urgences")
    kafka_expected_partitions: int = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3"))

    # Local paths inside workspace/containers
    workspace_dir: str = os.getenv("WORKSPACE_DIR", "/workspace")
    facilities_local_path: str = os.getenv(
        "FACILITIES_PATH", "/workspace/data/reference/facilities.json"
    )
    history_local_path: str = os.getenv(
        "HISTORY_LOCAL_PATH", "/workspace/data/generated/urgences_history.jsonl"
    )

    # Medallion S3A URIs (Official PDF Section 2.2)
    @property
    def s3a_bucket(self) -> str:
        return f"s3a://{self.minio_bucket}"

    @property
    def bronze_history_dir(self) -> str:
        return f"{self.s3a_bucket}/bronze/history"

    @property
    def bronze_history_file(self) -> str:
        return f"{self.bronze_history_dir}/urgences_history.jsonl"

    @property
    def bronze_urgences_raw(self) -> str:
        return f"{self.s3a_bucket}/bronze/urgences_raw"

    @property
    def silver_urgences_history(self) -> str:
        return f"{self.s3a_bucket}/silver/urgences_history"

    @property
    def silver_urgences_clean(self) -> str:
        return f"{self.s3a_bucket}/silver/urgences_clean"

    @property
    def gold_kpi_facility_10min(self) -> str:
        return f"{self.s3a_bucket}/gold/kpi_facility_10min"

    @property
    def gold_graph_analysis(self) -> str:
        return f"{self.s3a_bucket}/gold/graph_analysis"

    @property
    def checkpoints_dir(self) -> str:
        return f"{self.s3a_bucket}/checkpoints"


def load_config() -> PlatformConfig:
    """Load fresh platform configuration from current environment variables."""
    return PlatformConfig(
        spark_master_url=os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        spark_driver_host=os.getenv("SPARK_DRIVER_HOST", ""),
        minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        minio_access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        minio_secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
        minio_bucket=os.getenv("MINIO_BUCKET", "lake"),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        kafka_topic=os.getenv("KAFKA_TOPIC", "urgences"),
        kafka_expected_partitions=int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3")),
        workspace_dir=os.getenv("WORKSPACE_DIR", "/workspace"),
        facilities_local_path=os.getenv(
            "FACILITIES_PATH", "/workspace/data/reference/facilities.json"
        ),
        history_local_path=os.getenv(
            "HISTORY_LOCAL_PATH", "/workspace/data/generated/urgences_history.jsonl"
        ),
    )
