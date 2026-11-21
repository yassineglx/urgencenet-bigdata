#!/usr/bin/env python3
"""Partie 2 — Executable SparkCore / RDD batch analytics script.

Reads `s3a://lake/bronze/history/urgences_history.jsonl` from MinIO on the
standalone Spark 3.5.5 cluster (`spark://spark-master:7077`), computes all
required RDD aggregations, prints the RDD lineage (`toDebugString()`), and
saves structured JSON & text evidence into `reports/evidence/`.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.batch.rdd_analysis import (
    RDD_OPERATIONS_CLASSIFICATION,
    build_avg_wait_by_city_aggregate_rdd,
    build_avg_wait_by_city_reduce_rdd,
    build_care_counts_by_city_rdd,
    build_facility_care_counts_rdd,
    build_priority_counts_triaged_rdd,
    filter_care_started,
    filter_valid_wait_care_started,
    load_events_rdd,
    load_facility_lookup,
)
from src.common.spark_session import create_spark_session
from src.common.storage import load_config


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute UrgenceNet.ma Partie 2 (SparkCore RDD).")
    parser.add_argument(
        "--input",
        default=None,
        help="Input JSONL URI (default: s3a://lake/bronze/history/urgences_history.jsonl).",
    )
    parser.add_argument(
        "--facilities",
        type=Path,
        default=None,
        help="Path to facilities.json for Top 5 display enrichment.",
    )
    parser.add_argument(
        "--save-json",
        type=Path,
        default=PROJECT_ROOT / "reports" / "evidence" / "partie2_rdd_results.json",
        help="Path to save structured JSON results.",
    )
    args = parser.parse_args()

    cfg = load_config()
    input_uri = args.input or cfg.bronze_history_file
    facilities_path = args.facilities or Path(cfg.facilities_local_path)
    facility_lookup = load_facility_lookup(facilities_path)

    spark = create_spark_session(app_name="UrgenceNet-Part2-RDD", config=cfg)
    try:
        sc = spark.sparkContext
        t_total_start = time.perf_counter()

        events_rdd = load_events_rdd(sc, input_uri)
        care_rdd = filter_care_started(events_rdd)
        valid_care_rdd = filter_valid_wait_care_started(care_rdd)

        # 1. Input & CARE_STARTED quality counters
        sc.setJobDescription("Part2-Q1: Count raw events and CARE_STARTED validity")
        total_events = events_rdd.count()
        total_care_started = care_rdd.count()
        valid_care_started = valid_care_rdd.count()
        null_wait_care_started = total_care_started - valid_care_started

        # 2. Care count per city (map + reduceByKey)
        sc.setJobDescription("Part2-Q3: Care intakes per city (map + reduceByKey)")
        t0 = time.perf_counter()
        care_counts_rdd = build_care_counts_by_city_rdd(care_rdd)
        care_counts_by_city = sorted(care_counts_rdd.collect(), key=lambda x: (-x[1], x[0]))
        t_care_counts = time.perf_counter() - t0

        # 3. Single-pass average wait_minutes per city (reduceByKey)
        sc.setJobDescription("Part2-Q4: Avg wait_minutes per city (single-pass reduceByKey)")
        t0 = time.perf_counter()
        avg_wait_rdd = build_avg_wait_by_city_reduce_rdd(valid_care_rdd)
        avg_wait_lineage = avg_wait_rdd.toDebugString().decode("utf-8")
        avg_wait_raw = avg_wait_rdd.collect()
        t_avg_wait_reduce = time.perf_counter() - t0

        # Cross-check with aggregateByKey
        sc.setJobDescription("Part2-Q4b: Avg wait_minutes per city cross-check (aggregateByKey)")
        t0 = time.perf_counter()
        avg_wait_agg_rdd = build_avg_wait_by_city_aggregate_rdd(valid_care_rdd)
        avg_wait_agg_map = {c: vals for c, vals in avg_wait_agg_rdd.collect()}
        t_avg_wait_agg = time.perf_counter() - t0

        avg_wait_by_city = []
        for city, (avg_val, cnt, total_wait) in sorted(avg_wait_raw, key=lambda x: (-x[1][1], x[0])):
            agg_avg, agg_cnt, _ = avg_wait_agg_map[city]
            assert cnt == agg_cnt and abs(avg_val - agg_avg) < 1e-9, (
                f"Mismatch between reduceByKey and aggregateByKey for {city}"
            )
            avg_wait_by_city.append(
                {
                    "city": city,
                    "care_count": cnt,
                    "sum_wait_minutes": round(total_wait, 2),
                    "avg_wait_minutes": round(avg_val, 4),
                }
            )

        # 4. Priority distribution on TRIAGED events only (reduceByKey)
        sc.setJobDescription("Part2-Q5: Visits by priority on TRIAGED events (reduceByKey)")
        t0 = time.perf_counter()
        priority_rdd = build_priority_counts_triaged_rdd(events_rdd)
        priority_raw = sorted(priority_rdd.collect(), key=lambda x: x[0])
        t_priority = time.perf_counter() - t0
        total_triaged = sum(c for _, c in priority_raw)
        priority_distribution = [
            {
                "priority": prio,
                "triaged_count": cnt,
                "share_pct": round((cnt / total_triaged) * 100.0, 2) if total_triaged else 0.0,
            }
            for prio, cnt in priority_raw
        ]

        # 5. Top 5 facilities by number of care intakes (takeOrdered)
        sc.setJobDescription("Part2-Q6: Top 5 facilities by care intakes (takeOrdered)")
        t0 = time.perf_counter()
        facility_counts_rdd = build_facility_care_counts_rdd(care_rdd)
        top5_raw = facility_counts_rdd.takeOrdered(5, key=lambda kv: (-kv[1], kv[0]))
        t_top5 = time.perf_counter() - t0
        top5_facilities = []
        for rank, (fid, cnt) in enumerate(top5_raw, start=1):
            meta = facility_lookup.get(fid, {})
            top5_facilities.append(
                {
                    "rank": rank,
                    "facility_id": fid,
                    "name": meta.get("name", "N/A"),
                    "city": meta.get("city", "N/A"),
                    "type": meta.get("type", "N/A"),
                    "care_count": cnt,
                }
            )

        total_elapsed = time.perf_counter() - t_total_start

        results = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "application_id": sc.applicationId,
            "spark_version": spark.version,
            "master": sc.master,
            "default_parallelism": sc.defaultParallelism,
            "input_uri": input_uri,
            "input_partitions": events_rdd.getNumPartitions(),
            "counts": {
                "total_raw_events": total_events,
                "care_started_events": total_care_started,
                "care_started_valid_wait": valid_care_started,
                "care_started_null_wait": null_wait_care_started,
                "triaged_events_with_priority": total_triaged,
            },
            "note_conventions": (
                "Partie 2 operates directly on the raw Bronze JSONL history "
                "(before Partie 3 dropDuplicates deduplication), matching the "
                "chronological order of the assignment. wait_minutes is filtered "
                "on CARE_STARTED non-null numeric values; priorities are counted "
                "strictly on TRIAGED events."
            ),
            "care_counts_by_city": [{"city": c, "care_count": n} for c, n in care_counts_by_city],
            "avg_wait_by_city": avg_wait_by_city,
            "priority_distribution_triaged": priority_distribution,
            "top5_facilities": top5_facilities,
            "lineage_avg_wait_by_city": avg_wait_lineage,
            "operations_classification": RDD_OPERATIONS_CLASSIFICATION,
            "timings_seconds": {
                "care_counts_by_city": round(t_care_counts, 4),
                "avg_wait_reduce_by_key": round(t_avg_wait_reduce, 4),
                "avg_wait_aggregate_by_key": round(t_avg_wait_agg, 4),
                "priority_distribution": round(t_priority, 4),
                "top5_facilities": round(t_top5, 4),
                "total_script_elapsed": round(total_elapsed, 4),
            },
        }

        # Print clean formatted summary for terminal & evidence capture
        print("=" * 78)
        print("UrgenceNet.ma — Partie 2 : Traitement batch avec SparkCore (RDD)")
        print("=" * 78)
        print(f"Application ID        : {sc.applicationId}")
        print(f"Master / Parallelism  : {sc.master} / {sc.defaultParallelism}")
        print(f"Source Bronze         : {input_uri} (partitions={events_rdd.getNumPartitions()})")
        print(f"Total événements bruts: {total_events}")
        print(
            f"Événements CARE_STARTED: {total_care_started} "
            f"(wait_minutes valides={valid_care_started}, nulls={null_wait_care_started})"
        )
        print(f"Événements TRIAGED    : {total_triaged}")

        print("\n--- 1 & 2. Prises en charge et délai d'attente moyen par ville (reduceByKey) ---")
        print(f"{'Ville':<14} {'Prises en charge':>16} {'Somme (min)':>14} {'Délai moyen (min)':>18}")
        for row in avg_wait_by_city:
            print(
                f"{row['city']:<14} {row['care_count']:>16d} "
                f"{row['sum_wait_minutes']:>14.1f} {row['avg_wait_minutes']:>18.2f}"
            )
        print(
            f"(Cross-check aggregateByKey identique — reduceByKey={t_avg_wait_reduce:.3f}s, "
            f"aggregateByKey={t_avg_wait_agg:.3f}s)"
        )

        print("\n--- 3. Répartition des passages par priorité (TRIAGED uniquement) ---")
        print(f"{'Priorité':<10} {'Passages (TRIAGED)':>20} {'Part (%)':>10}")
        for row in priority_distribution:
            print(f"{row['priority']:<10d} {row['triaged_count']:>20d} {row['share_pct']:>9.2f}%")

        print("\n--- 4. Top 5 des établissements par nombre de prises en charge (takeOrdered) ---")
        print(f"{'Rang':<5} {'ID':<7} {'Ville':<12} {'Type':<17} {'Prises en charge':>16}  Nom")
        for row in top5_facilities:
            print(
                f"{row['rank']:<5d} {row['facility_id']:<7} {row['city']:<12} "
                f"{row['type']:<17} {row['care_count']:>16d}  {row['name']}"
            )

        print("\n--- 5. Lineage RDD (toDebugString() sur délai moyen par ville) ---")
        print(avg_wait_lineage)

        print("\n--- 6. Classification Transformations (lazy) vs Actions ---")
        for item in RDD_OPERATIONS_CLASSIFICATION:
            shuf = "Oui (wide)" if item["shuffle"] else "Non"
            print(f"  - {item['operation']:<22} | {item['kind']:<22} | Shuffle: {shuf:<10} | {item['role']}")

        print(f"\nTemps total Partie 2 : {total_elapsed:.3f}s")
        print("=" * 78)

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
