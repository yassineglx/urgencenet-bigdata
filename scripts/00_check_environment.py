#!/usr/bin/env python3
"""Partie 1 verification script: Spark cluster, MinIO bucket, and Kafka topic.

Connects a SparkSession to spark://spark-master:7077, prints the four required
cluster properties (Spark version, master, appName, sc.defaultParallelism),
verifies executor task execution, verifies S3A access to MinIO bucket `lake`,
and verifies Kafka topic `urgences` partition count.
"""

from __future__ import annotations

import argparse
import json
import platform
import socket
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config as BotoConfig
from kafka import KafkaConsumer

# Ensure project root is importable when executed directly
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.spark_session import create_spark_session
from src.common.storage import load_config


def check_minio_bucket(endpoint: str, access_key: str, secret_key: str, bucket: str) -> dict:
    """Verify MinIO reachability and existence of the required bucket."""
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    exists = bucket in buckets
    objects = []
    if exists:
        resp = s3.list_objects_v2(Bucket=bucket, MaxKeys=20)
        objects = [obj["Key"] for obj in resp.get("Contents", [])]
    return {
        "endpoint": endpoint,
        "buckets": buckets,
        "required_bucket": bucket,
        "bucket_exists": exists,
        "sample_objects": objects,
    }


def check_kafka_topic(bootstrap_servers: str, topic: str, expected_partitions: int) -> dict:
    """Verify Kafka reachability and partition count for the required topic."""
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers.split(","),
        request_timeout_ms=10000,
        api_version_auto_timeout_ms=10000,
    )
    try:
        topics = sorted(consumer.topics())
        partitions = consumer.partitions_for_topic(topic)
        partition_ids = sorted(partitions) if partitions is not None else []
        return {
            "bootstrap_servers": bootstrap_servers,
            "topics": topics,
            "required_topic": topic,
            "topic_exists": topic in topics,
            "partitions": partition_ids,
            "partition_count": len(partition_ids),
            "expected_partitions": expected_partitions,
            "partition_count_ok": len(partition_ids) == expected_partitions,
        }
    finally:
        consumer.close()


def check_spark_s3a(spark, bucket_uri: str) -> bool:
    """Verify Spark JVM can access the MinIO bucket through Hadoop S3A."""
    sc = spark.sparkContext
    jvm = sc._jvm
    hadoop_conf = sc._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(bucket_uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    path = jvm.org.apache.hadoop.fs.Path(bucket_uri)
    return bool(fs.exists(path))


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify UrgenceNet.ma Partie 1 environment.")
    parser.add_argument(
        "--app-name",
        default="UrgenceNet-Part1-EnvCheck",
        help="Spark application name.",
    )
    parser.add_argument(
        "--save-json",
        type=Path,
        default=None,
        help="Optional path to save structured verification output.",
    )
    args = parser.parse_args()

    cfg = load_config()
    print("=" * 72)
    print("UrgenceNet.ma — Partie 1 : Verification de l'environnement")
    print("=" * 72)

    spark = create_spark_session(app_name=args.app_name, config=cfg)
    try:
        sc = spark.sparkContext
        jvm_java_version = sc._jvm.java.lang.System.getProperty("java.version")
        scala_version = sc._jvm.scala.util.Properties.versionNumberString()
        hadoop_version = sc._jvm.org.apache.hadoop.util.VersionInfo.getVersion()

        # Execute a real distributed RDD task across cluster executors
        rdd = sc.parallelize(range(1, 101), numSlices=max(sc.defaultParallelism, 4))
        distributed_sum = rdd.sum()
        executor_hosts = sorted(
            rdd.mapPartitions(lambda _: [socket.gethostname()]).distinct().collect()
        )

        s3a_accessible = check_spark_s3a(spark, f"{cfg.s3a_bucket}/")
        minio_info = check_minio_bucket(
            cfg.minio_endpoint,
            cfg.minio_access_key,
            cfg.minio_secret_key,
            cfg.minio_bucket,
        )
        kafka_info = check_kafka_topic(
            cfg.kafka_bootstrap_servers,
            cfg.kafka_topic,
            cfg.kafka_expected_partitions,
        )

        result = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "spark": {
                "version": spark.version,
                "master": sc.master,
                "appName": sc.appName,
                "defaultParallelism": sc.defaultParallelism,
                "applicationId": sc.applicationId,
                "uiWebUrl": sc.uiWebUrl,
                "python_version": platform.python_version(),
                "java_version": jvm_java_version,
                "scala_version": scala_version,
                "hadoop_version": hadoop_version,
                "distributed_sum_1_to_100": distributed_sum,
                "executor_hosts": executor_hosts,
                "s3a_bucket_accessible": s3a_accessible,
            },
            "minio": minio_info,
            "kafka": kafka_info,
        }

        print(f"Spark version          : {result['spark']['version']}")
        print(f"Spark master           : {result['spark']['master']}")
        print(f"Application name       : {result['spark']['appName']}")
        print(f"sc.defaultParallelism  : {result['spark']['defaultParallelism']}")
        print(f"Application ID         : {result['spark']['applicationId']}")
        print(f"Python / Java / Scala  : {platform.python_version()} / {jvm_java_version} / {scala_version}")
        print(f"Hadoop version         : {hadoop_version}")
        print(f"Distributed RDD sum    : {distributed_sum} (expected 5050)")
        print(f"Executor hosts used    : {', '.join(executor_hosts)}")
        print(f"Spark S3A lake access  : {s3a_accessible}")
        print("-" * 72)
        print(
            f"MinIO bucket '{cfg.minio_bucket}'    : "
            f"{'OK' if minio_info['bucket_exists'] else 'MISSING'} "
            f"(buckets={minio_info['buckets']})"
        )
        print(
            f"Kafka topic '{cfg.kafka_topic}' : "
            f"{'OK' if kafka_info['partition_count_ok'] else 'ERROR'} "
            f"(partitions={kafka_info['partitions']})"
        )
        print("=" * 72)

        if args.save_json:
            args.save_json.parent.mkdir(parents=True, exist_ok=True)
            args.save_json.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            print(f"Saved JSON report to {args.save_json}")

        all_ok = (
            result["spark"]["master"] == cfg.spark_master_url
            and result["spark"]["defaultParallelism"] >= 2
            and distributed_sum == 5050
            and s3a_accessible
            and minio_info["bucket_exists"]
            and kafka_info["topic_exists"]
            and kafka_info["partition_count_ok"]
        )
        if not all_ok:
            print("ERROR: One or more Partie 1 checks failed.", file=sys.stderr)
            return 1

        print("ALL PARTIE 1 CHECKS PASSED.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
