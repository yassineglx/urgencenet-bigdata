"""Reusable SparkSession builder configured for the standalone cluster and MinIO S3A."""

from __future__ import annotations

import socket
from typing import Mapping

from pyspark.sql import SparkSession

from src.common.storage import PlatformConfig, load_config


def create_spark_session(
    app_name: str,
    master: str | None = None,
    extra_conf: Mapping[str, str] | None = None,
    config: PlatformConfig | None = None,
) -> SparkSession:
    """Create a SparkSession connected to the configured Spark Master and MinIO S3A."""
    cfg = config or load_config()
    target_master = master or cfg.spark_master_url

    builder = (
        SparkSession.builder.appName(app_name)
        .master(target_master)
        # Preserve UTC across all timestamp parsing and Parquet writes
        .config("spark.sql.session.timeZone", "UTC")
        # S3A configuration for MinIO (path-style access, HTTP inside Docker network)
        .config("spark.hadoop.fs.s3a.endpoint", cfg.minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", cfg.minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )

    # Ensure standalone executors can reach the driver inside Docker networks
    if target_master.startswith("spark://"):
        driver_host = cfg.spark_driver_host or socket.gethostname()
        builder = builder.config("spark.driver.host", driver_host).config(
            "spark.driver.bindAddress", "0.0.0.0"
        )

    if extra_conf:
        for key, value in extra_conf.items():
            builder = builder.config(key, value)

    return builder.getOrCreate()
