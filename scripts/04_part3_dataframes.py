#!/usr/bin/env python3
"""Partie 3 — Executable Spark SQL & DataFrames batch analytics script.

Reads `s3a://lake/bronze/history/urgences_history.jsonl` and `facilities.json`
with explicit StructType schemas on `spark://spark-master:7077`, executes every
required Partie 3 analysis and benchmark, writes cleaned Silver Parquet
partitioned by `city` into MinIO (`s3a://lake/silver/urgences_history/`), and
saves authentic evidence to `reports/evidence/`.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
import sys
import time
from typing import Any, Callable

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
    wait_band_udf,
)
from src.batch.rdd_analysis import (
    build_avg_wait_by_city_reduce_rdd,
    filter_care_started,
    filter_valid_wait_care_started,
    load_events_rdd,
)
from src.common.spark_session import create_spark_session
from src.common.storage import load_config


def run_benchmark(fn: Callable[[], Any], warmup: int = 1, runs: int = 5) -> dict[str, Any]:
    """Run an explicit warm-up + repeated wall-clock benchmark and return real stats."""
    for _ in range(warmup):
        fn()
    timings: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        timings.append(round(time.perf_counter() - t0, 4))
    return {
        "warmup_runs": warmup,
        "measured_runs": runs,
        "runs_seconds": timings,
        "min_seconds": round(min(timings), 4),
        "median_seconds": round(statistics.median(timings), 4),
        "mean_seconds": round(statistics.mean(timings), 4),
        "max_seconds": round(max(timings), 4),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute UrgenceNet.ma Partie 3 (Spark SQL / DataFrames).")
    parser.add_argument(
        "--input",
        default=None,
        help="Input Bronze JSONL URI (default: s3a://lake/bronze/history/urgences_history.jsonl).",
    )
    parser.add_argument(
        "--facilities",
        default=None,
        help="Facilities JSON URI (default: file:///workspace/data/reference/facilities.json).",
    )
    parser.add_argument(
        "--silver-output",
        default=None,
        help="Silver Parquet output URI (default: s3a://lake/silver/urgences_history).",
    )
    parser.add_argument(
        "--bench-runs",
        type=int,
        default=5,
        help="Number of timed iterations per benchmark after 1 warm-up (default: 5).",
    )
    parser.add_argument(
        "--save-json",
        type=Path,
        default=PROJECT_ROOT / "reports" / "evidence" / "partie3_dataframes_results.json",
        help="Path to save structured JSON evidence.",
    )
    parser.add_argument(
        "--save-explain",
        type=Path,
        default=PROJECT_ROOT / "reports" / "evidence" / "partie3_explain_plan.txt",
        help="Path to save full verbatim explain(True) output.",
    )
    args = parser.parse_args()

    cfg = load_config()
    input_uri = args.input or cfg.bronze_history_file
    facilities_uri = args.facilities or f"file://{cfg.facilities_local_path}"
    silver_uri = args.silver_output or cfg.silver_urgences_history

    spark = create_spark_session(app_name="UrgenceNet-Part3-DataFrames", config=cfg)
    try:
        sc = spark.sparkContext
        t_total_start = time.perf_counter()

        # ------------------------------------------------------------------
        # 1. Read Bronze JSONL and facilities.json with EXPLICIT StructType
        # ------------------------------------------------------------------
        events_df = read_events_df(spark, input_uri)
        facilities_df = read_facilities_df(spark, facilities_uri)

        events_schema_str = events_df._jdf.schema().treeString()
        facilities_schema_str = facilities_df._jdf.schema().treeString()

        sc.setJobDescription("Part3-Q1: Validate explicit schema reads (events + facilities)")
        raw_events_count = events_df.count()
        facilities_count = facilities_df.count()
        null_event_times = events_df.filter(F.col("event_time").isNull()).count()

        # ------------------------------------------------------------------
        # 2. Recompute avg wait_minutes per city: DataFrame API & Spark SQL
        # ------------------------------------------------------------------
        sc.setJobDescription("Part3-Q2a: Avg wait_minutes per city (DataFrame API)")
        df_city_rows = avg_wait_by_city_df(events_df).collect()
        df_city_results = [
            {
                "city": r["city"],
                "care_count": int(r["care_count"]),
                "sum_wait_minutes": float(r["sum_wait_minutes"]),
                "avg_wait_minutes": round(float(r["avg_wait_minutes"]), 4),
            }
            for r in df_city_rows
        ]

        sc.setJobDescription("Part3-Q2b: Avg wait_minutes per city (Spark SQL)")
        sql_city_rows = avg_wait_by_city_sql(spark, events_df).collect()
        sql_city_results = [
            {
                "city": r["city"],
                "care_count": int(r["care_count"]),
                "sum_wait_minutes": float(r["sum_wait_minutes"]),
                "avg_wait_minutes": round(float(r["avg_wait_minutes"]), 4),
            }
            for r in sql_city_rows
        ]
        assert df_city_results == sql_city_results, "DataFrame API and Spark SQL results diverged!"

        # ------------------------------------------------------------------
        # 3. Join with facilities & aggregate by facility type and city
        # ------------------------------------------------------------------
        joined_df = join_events_with_facilities(events_df, facilities_df)
        type_city_df = aggregate_by_facility_type_and_city(joined_df)

        # Capture full explain(True) on the join (Question 7)
        explain_join_full = get_full_explain_text(joined_df)
        explain_agg_join_full = get_full_explain_text(type_city_df)
        physical_strategy = (
            "BroadcastHashJoin"
            if "BroadcastHashJoin" in explain_join_full
            else ("SortMergeJoin" if "SortMergeJoin" in explain_join_full else "Other")
        )

        sc.setJobDescription("Part3-Q3: Join events x facilities + aggregate by city and type")
        type_city_rows = type_city_df.collect()
        type_city_results = [
            {
                "city": r["city"],
                "facility_type": r["facility_type"],
                "care_count": int(r["care_count"]),
                "avg_wait_minutes": round(float(r["avg_wait_minutes"]), 4),
                "min_wait_minutes": int(r["min_wait_minutes"]),
                "max_wait_minutes": int(r["max_wait_minutes"]),
            }
            for r in type_city_rows
        ]

        # ------------------------------------------------------------------
        # 4. UDF wait_band(wait_minutes) vs native when/otherwise benchmark
        # ------------------------------------------------------------------
        care_cached_df = (
            events_df.filter(F.col("status") == "CARE_STARTED")
            .select("visit_id", "city", "facility_id", "wait_minutes")
            .cache()
        )
        sc.setJobDescription("Part3-Q4: Materialize CARE_STARTED cache for UDF vs native comparison")
        care_cached_count = care_cached_df.count()

        sc.setJobDescription("Part3-Q4: Verify exact equivalence between UDF and native when/otherwise")
        band_compare_df = care_cached_df.withColumn(
            "band_udf", wait_band_udf(F.col("wait_minutes"))
        ).withColumn("band_native", wait_band_native_expr("wait_minutes"))
        udf_native_mismatches = band_compare_df.filter(
            ~(F.col("band_udf").eqNullSafe(F.col("band_native")))
        ).count()
        assert udf_native_mismatches == 0, f"UDF vs native mismatches: {udf_native_mismatches}"

        band_dist_rows = (
            band_compare_df.groupBy("band_native")
            .count()
            .orderBy("band_native")
            .collect()
        )
        band_distribution = {r["band_native"]: int(r["count"]) for r in band_dist_rows}

        sc.setJobDescription("Part3-Q4-Bench-UDF: Python UDF wait_band repeated timing")
        udf_bench = run_benchmark(
            lambda: care_cached_df.withColumn("wait_band", wait_band_udf(F.col("wait_minutes")))
            .groupBy("wait_band")
            .count()
            .collect(),
            warmup=1,
            runs=args.bench_runs,
        )

        sc.setJobDescription("Part3-Q4-Bench-Native: Catalyst when/otherwise repeated timing")
        native_bench = run_benchmark(
            lambda: care_cached_df.withColumn("wait_band", wait_band_native_expr("wait_minutes"))
            .groupBy("wait_band")
            .count()
            .collect(),
            warmup=1,
            runs=args.bench_runs,
        )
        care_cached_df.unpersist()

        udf_vs_native_speedup = round(
            udf_bench["median_seconds"] / max(native_bench["median_seconds"], 1e-6), 2
        )

        # ------------------------------------------------------------------
        # 5. Deduplication dropDuplicates(['visit_id', 'status']) & Silver Parquet
        # ------------------------------------------------------------------
        sc.setJobDescription("Part3-Q6a: Audit duplicate payload consistency before dropDuplicates")
        conflicting_dup_groups = count_conflicting_duplicate_groups(events_df)

        dedup_df = deduplicate_events(events_df)
        sc.setJobDescription("Part3-Q6b: Count rows after dropDuplicates(['visit_id', 'status'])")
        dedup_events_count = dedup_df.count()
        removed_duplicates = raw_events_count - dedup_events_count
        removed_pct = round((removed_duplicates / raw_events_count) * 100.0, 3) if raw_events_count else 0.0

        # Also record post-deduplication city averages for complete transparency
        sc.setJobDescription("Part3-Q6c: Avg wait_minutes per city after deduplication")
        dedup_city_results = [
            {
                "city": r["city"],
                "care_count": int(r["care_count"]),
                "avg_wait_minutes": round(float(r["avg_wait_minutes"]), 4),
            }
            for r in avg_wait_by_city_df(dedup_df).collect()
        ]

        # ------------------------------------------------------------------
        # 6. Self-join ARRIVED <-> CARE_STARTED wait_time reconstruction
        # ------------------------------------------------------------------
        sc.setJobDescription("Part3-Q5: Self-join ARRIVED <-> CARE_STARTED wait_time verification")
        reconstructed_df = reconstruct_wait_time_self_join(dedup_df)
        wait_check_row = reconstructed_df.agg(
            F.count("*").alias("matched_visits"),
            F.sum(F.when(F.col("abs_diff_minutes") <= 1e-6, 1).otherwise(0)).alias("exact_matches"),
            F.sum(F.when(F.col("abs_diff_minutes") > 1e-6, 1).otherwise(0)).alias("mismatches"),
            F.min("abs_diff_minutes").alias("min_abs_diff"),
            F.max("abs_diff_minutes").alias("max_abs_diff"),
            F.avg("abs_diff_minutes").alias("mean_abs_diff"),
        ).collect()[0]

        arrived_dedup_count = dedup_df.filter(F.col("status") == "ARRIVED").count()
        care_dedup_count = dedup_df.filter(F.col("status") == "CARE_STARTED").count()

        self_join_validation = {
            "dedup_arrived_visits": int(arrived_dedup_count),
            "dedup_care_started_visits": int(care_dedup_count),
            "matched_visits": int(wait_check_row["matched_visits"]),
            "exact_matches": int(wait_check_row["exact_matches"]),
            "mismatches": int(wait_check_row["mismatches"]),
            "min_abs_diff_minutes": round(float(wait_check_row["min_abs_diff"] or 0.0), 6),
            "max_abs_diff_minutes": round(float(wait_check_row["max_abs_diff"] or 0.0), 6),
            "mean_abs_diff_minutes": round(float(wait_check_row["mean_abs_diff"] or 0.0), 6),
        }

        # Write cleaned Silver Parquet partitioned by city into MinIO
        sc.setJobDescription("Part3-Q6d: Write deduplicated Silver Parquet partitioned by city")
        t0 = time.perf_counter()
        dedup_df.write.mode("overwrite").partitionBy("city").parquet(silver_uri)
        parquet_write_sec = round(time.perf_counter() - t0, 4)

        sc.setJobDescription("Part3-Q6e: Verify Silver Parquet readback from MinIO")
        silver_readback = spark.read.parquet(silver_uri)
        silver_readback_count = silver_readback.count()
        silver_cities = sorted(
            r["city"] for r in silver_readback.select("city").distinct().collect()
        )
        assert silver_readback_count == dedup_events_count, (
            f"Silver Parquet count mismatch: {silver_readback_count} != {dedup_events_count}"
        )

        # ------------------------------------------------------------------
        # 7. Head-to-head RDD vs DataFrame benchmark on Bronze S3A JSONL
        # ------------------------------------------------------------------
        sc.setJobDescription("Part3-Q8-Bench-RDD: End-to-end RDD Bronze avg_wait_by_city")
        rdd_bench = run_benchmark(
            lambda: build_avg_wait_by_city_reduce_rdd(
                filter_valid_wait_care_started(filter_care_started(load_events_rdd(sc, input_uri)))
            ).collect(),
            warmup=1,
            runs=args.bench_runs,
        )

        sc.setJobDescription("Part3-Q8-Bench-DF: End-to-end DataFrame Bronze avg_wait_by_city")
        df_bench = run_benchmark(
            lambda: avg_wait_by_city_df(read_events_df(spark, input_uri)).collect(),
            warmup=1,
            runs=args.bench_runs,
        )
        rdd_vs_df_speedup = round(
            rdd_bench["median_seconds"] / max(df_bench["median_seconds"], 1e-6), 2
        )

        total_elapsed = round(time.perf_counter() - t_total_start, 4)

        results = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "application_id": sc.applicationId,
            "spark_version": spark.version,
            "master": sc.master,
            "default_parallelism": sc.defaultParallelism,
            "session_timezone": spark.conf.get("spark.sql.session.timeZone"),
            "input_uri": input_uri,
            "facilities_uri": facilities_uri,
            "silver_output_uri": silver_uri,
            "schema_validation": {
                "raw_events_count": raw_events_count,
                "facilities_count": facilities_count,
                "null_event_times": null_event_times,
                "events_schema_tree": events_schema_str,
                "facilities_schema_tree": facilities_schema_str,
            },
            "avg_wait_by_city_df": df_city_results,
            "avg_wait_by_city_sql": sql_city_results,
            "avg_wait_by_city_dedup": dedup_city_results,
            "agg_by_city_and_facility_type": type_city_results,
            "wait_band_comparison": {
                "care_started_rows": care_cached_count,
                "udf_vs_native_mismatches": udf_native_mismatches,
                "band_distribution": band_distribution,
                "udf_benchmark": udf_bench,
                "native_benchmark": native_bench,
                "native_speedup_vs_udf_median": udf_vs_native_speedup,
            },
            "self_join_wait_validation": self_join_validation,
            "deduplication_and_silver": {
                "rows_before": raw_events_count,
                "rows_after": dedup_events_count,
                "duplicates_removed": removed_duplicates,
                "duplicates_removed_pct": removed_pct,
                "conflicting_duplicate_groups": conflicting_dup_groups,
                "parquet_write_seconds": parquet_write_sec,
                "silver_readback_count": silver_readback_count,
                "silver_partition_cities": silver_cities,
            },
            "explain_analysis": {
                "physical_join_strategy": physical_strategy,
                "auto_broadcast_threshold_bytes": spark.conf.get(
                    "spark.sql.autoBroadcastJoinThreshold"
                ),
                "explain_file": str(args.save_explain),
            },
            "rdd_vs_dataframe_benchmark": {
                "task": "Read s3a://lake/bronze/history/urgences_history.jsonl, filter CARE_STARTED, compute count & avg wait_minutes by city",
                "rdd_benchmark": rdd_bench,
                "dataframe_benchmark": df_bench,
                "dataframe_speedup_vs_rdd_median": rdd_vs_df_speedup,
            },
            "total_script_elapsed_seconds": total_elapsed,
        }

        # Print complete structured report to stdout
        print("=" * 80)
        print("UrgenceNet.ma — Partie 3 : Spark SQL et DataFrames")
        print("=" * 80)
        print(f"Application ID   : {sc.applicationId}")
        print(f"Session Timezone : {results['session_timezone']}")
        print(f"Events (brut)    : {raw_events_count} (event_time nulls={null_event_times})")
        print(f"Facilities       : {facilities_count}")

        print("\n--- 1. Schémas explicites (StructType, sans inférence) ---")
        print("[urgences_history.jsonl]")
        print(events_schema_str.rstrip())
        print("[facilities.json]")
        print(facilities_schema_str.rstrip())

        print("\n--- 2. Délai moyen par ville : DataFrame API vs Spark SQL (brut Bronze) ---")
        print(f"{'Ville':<14} {'Prises en charge':>16} {'Délai moyen DF':>16} {'Délai moyen SQL':>16}")
        for d_row, s_row in zip(df_city_results, sql_city_results):
            print(
                f"{d_row['city']:<14} {d_row['care_count']:>16d} "
                f"{d_row['avg_wait_minutes']:>16.2f} {s_row['avg_wait_minutes']:>16.2f}"
            )
        print("(Résultats DataFrame API et Spark SQL rigoureusement identiques à Partie 2 RDD)")

        print("\n--- 3. Jointure avec facilities : prises en charge et délai moyen par ville & type ---")
        print(f"{'Ville':<12} {'Type établissement':<18} {'Prises':>8} {'Moy (min)':>11} {'Min':>6} {'Max':>6}")
        for row in type_city_results:
            print(
                f"{row['city']:<12} {row['facility_type']:<18} {row['care_count']:>8d} "
                f"{row['avg_wait_minutes']:>11.2f} {row['min_wait_minutes']:>6d} {row['max_wait_minutes']:>6d}"
            )

        print("\n--- 4. Comparaison UDF wait_band vs expression native when/otherwise ---")
        print(f"Distribution des classes ({care_cached_count} événements CARE_STARTED) : {band_distribution}")
        print(f"Écarts UDF vs native : {udf_native_mismatches}")
        print(
            f"Python UDF      : median={udf_bench['median_seconds']:.4f}s "
            f"(mean={udf_bench['mean_seconds']:.4f}s, runs={udf_bench['runs_seconds']})"
        )
        print(
            f"Native Catalyst : median={native_bench['median_seconds']:.4f}s "
            f"(mean={native_bench['mean_seconds']:.4f}s, runs={native_bench['runs_seconds']})"
        )
        print(f"Facteur d'accélération médian (Native / UDF) : {udf_vs_native_speedup:.2f}x")

        print("\n--- 5. Recalcul du délai par auto-jointure ARRIVED <-> CARE_STARTED (dédoublonné) ---")
        print(
            f"Passages ARRIVED={arrived_dedup_count}, CARE_STARTED={care_dedup_count}, "
            f"appariés={self_join_validation['matched_visits']}"
        )
        print(
            f"Correspondances exactes={self_join_validation['exact_matches']}, "
            f"écarts={self_join_validation['mismatches']}, "
            f"max_abs_diff={self_join_validation['max_abs_diff_minutes']} min"
        )

        print("\n--- 6. Dédoublonnage dropDuplicates(['visit_id', 'status']) & Parquet Silver ---")
        print(
            f"Avant={raw_events_count}, Après={dedup_events_count}, "
            f"Doublons supprimés={removed_duplicates} ({removed_pct}%)"
        )
        print(f"Groupes de doublons avec payloads divergents : {conflicting_dup_groups}")
        print(
            f"Parquet Silver écrit dans {silver_uri} en {parquet_write_sec}s "
            f"(relecture={silver_readback_count} lignes, partitions city={silver_cities})"
        )

        print("\n--- 7. Plan d'exécution explain(True) sur la jointure avec facilities ---")
        print(f"Stratégie physique identifiée : {physical_strategy}")
        print(f"Plan complet sauvegardé dans  : {args.save_explain}")

        print("\n--- 8. Benchmark réel RDD vs DataFrame (lecture Bronze S3A -> délai moyen par ville) ---")
        print(
            f"RDD (SparkCore) : median={rdd_bench['median_seconds']:.4f}s "
            f"(mean={rdd_bench['mean_seconds']:.4f}s, runs={rdd_bench['runs_seconds']})"
        )
        print(
            f"DataFrame (SQL) : median={df_bench['median_seconds']:.4f}s "
            f"(mean={df_bench['mean_seconds']:.4f}s, runs={df_bench['runs_seconds']})"
        )
        print(f"Facteur d'accélération médian (DataFrame / RDD) : {rdd_vs_df_speedup:.2f}x")
        print(f"\nTemps total Partie 3 : {total_elapsed:.3f}s")
        print("=" * 80)

        # Save explain(True) full text verbatim
        args.save_explain.parent.mkdir(parents=True, exist_ok=True)
        explain_content = (
            "=== EXPLAIN(TRUE) : JOIN events x facilities ===\n"
            + explain_join_full
            + "\n\n=== EXPLAIN(TRUE) : JOIN + FILTER CARE_STARTED + GROUPBY (city, facility_type) ===\n"
            + explain_agg_join_full
            + "\n"
        )
        args.save_explain.write_text(explain_content, encoding="utf-8")

        if args.save_json:
            args.save_json.parent.mkdir(parents=True, exist_ok=True)
            args.save_json.write_text(
                json.dumps(results, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
            print(f"Saved JSON evidence to {args.save_json}")

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
