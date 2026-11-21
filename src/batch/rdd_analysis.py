"""Partie 2 — Pure SparkCore / RDD batch analytics for UrgenceNet.ma.

Implements every required low-level RDD computation from Official PDF Section 3.2:
1. Load JSONL via `sc.textFile()` and parse each line with `json.loads`.
2. Filter `CARE_STARTED` events with explicit null handling on `wait_minutes`.
3. Count care intakes (`CARE_STARTED`) per city using `map` + `reduceByKey`.
4. Compute average waiting time per city in a single pass accumulating `(sum, count)`
   via `reduceByKey` (and `aggregateByKey` helper for cross-check) — never mean-of-means.
5. Count visits by priority level from `TRIAGED` events only (`reduceByKey`).
6. Compute Top 5 facilities by care intake count (`takeOrdered`).
7. Expose `toDebugString()` RDD lineage and lazy transformation vs action metadata.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pyspark import RDD, SparkContext


def load_events_rdd(sc: SparkContext, input_uri: str) -> RDD:
    """Load JSONL lines with `sc.textFile()` and parse each line using `json.loads`."""
    return sc.textFile(input_uri).map(json.loads)


def filter_care_started(events_rdd: RDD) -> RDD:
    """Keep only `CARE_STARTED` events."""
    return events_rdd.filter(lambda ev: ev.get("status") == "CARE_STARTED")


def filter_valid_wait_care_started(care_rdd: RDD) -> RDD:
    """Keep `CARE_STARTED` events with non-null numeric `wait_minutes`."""
    return care_rdd.filter(
        lambda ev: ev.get("wait_minutes") is not None
        and not isinstance(ev.get("wait_minutes"), bool)
        and isinstance(ev.get("wait_minutes"), (int, float))
    )


def build_care_counts_by_city_rdd(care_rdd: RDD) -> RDD:
    """Build `(city, count)` RDD using `map` + `reduceByKey`."""
    return (
        care_rdd.filter(lambda ev: ev.get("city") is not None)
        .map(lambda ev: (ev["city"], 1))
        .reduceByKey(lambda a, b: a + b)
    )


def build_avg_wait_by_city_reduce_rdd(valid_care_rdd: RDD) -> RDD:
    """Single-pass average waiting time per city using `(sum, count)` + `reduceByKey`.

    Returns an RDD of `(city, (avg_wait_minutes, count, sum_wait_minutes))`.
    """
    return (
        valid_care_rdd.filter(lambda ev: ev.get("city") is not None)
        .map(lambda ev: (ev["city"], (float(ev["wait_minutes"]), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda pair: (pair[0] / pair[1], pair[1], pair[0]))
    )


def build_avg_wait_by_city_aggregate_rdd(valid_care_rdd: RDD) -> RDD:
    """Alternative single-pass average waiting time per city using `aggregateByKey`.

    Returns an RDD of `(city, (avg_wait_minutes, count, sum_wait_minutes))`.
    """
    zero = (0.0, 0)
    seq_op = lambda acc, val: (acc[0] + float(val), acc[1] + 1)
    comb_op = lambda a, b: (a[0] + b[0], a[1] + b[1])
    return (
        valid_care_rdd.filter(lambda ev: ev.get("city") is not None)
        .map(lambda ev: (ev["city"], ev["wait_minutes"]))
        .aggregateByKey(zero, seq_op, comb_op)
        .mapValues(lambda pair: (pair[0] / pair[1], pair[1], pair[0]))
    )


def build_priority_counts_triaged_rdd(events_rdd: RDD) -> RDD:
    """Count visits by priority level from `TRIAGED` events only via `reduceByKey`."""
    return (
        events_rdd.filter(
            lambda ev: ev.get("status") == "TRIAGED" and ev.get("priority") is not None
        )
        .map(lambda ev: (int(ev["priority"]), 1))
        .reduceByKey(lambda a, b: a + b)
    )


def build_facility_care_counts_rdd(care_rdd: RDD) -> RDD:
    """Build `(facility_id, care_count)` RDD using `map` + `reduceByKey`."""
    return (
        care_rdd.filter(lambda ev: ev.get("facility_id") is not None)
        .map(lambda ev: (ev["facility_id"], 1))
        .reduceByKey(lambda a, b: a + b)
    )


def load_facility_lookup(facilities_path: Path) -> dict[str, dict[str, Any]]:
    """Load facility metadata dictionary for human-readable Top 5 presentation."""
    if not facilities_path.exists():
        return {}
    records = json.loads(facilities_path.read_text(encoding="utf-8"))
    return {r["facility_id"]: r for r in records}


RDD_OPERATIONS_CLASSIFICATION = [
    {"operation": "sc.textFile()", "kind": "Transformation (lazy)", "shuffle": False, "role": "Lecture partitionnée depuis MinIO S3A"},
    {"operation": "map(json.loads)", "kind": "Transformation (lazy)", "shuffle": False, "role": "Parsing JSON ligne par ligne (narrow)"},
    {"operation": "filter(...)", "kind": "Transformation (lazy)", "shuffle": False, "role": "Filtrage CARE_STARTED / TRIAGED et valeurs non nulles (narrow)"},
    {"operation": "map(key, value)", "kind": "Transformation (lazy)", "shuffle": False, "role": "Projection en paires clé-valeur (narrow)"},
    {"operation": "reduceByKey(...)", "kind": "Transformation (lazy)", "shuffle": True, "role": "Agrégation par clé avec pré-agrégation locale + shuffle (wide)"},
    {"operation": "aggregateByKey(...)", "kind": "Transformation (lazy)", "shuffle": True, "role": "Agrégation en un passage (somme, effectif) + shuffle (wide)"},
    {"operation": "mapValues(...)", "kind": "Transformation (lazy)", "shuffle": False, "role": "Division somme/effectif en préservant le partitionnement (narrow)"},
    {"operation": "count()", "kind": "Action", "shuffle": False, "role": "Déclenche l'exécution et renvoie le nombre total d'éléments"},
    {"operation": "collect()", "kind": "Action", "shuffle": False, "role": "Déclenche l'exécution et rapatrie les résultats agrégés au Driver"},
    {"operation": "takeOrdered(5, ...)", "kind": "Action", "shuffle": False, "role": "Déclenche l'exécution et renvoie le Top 5 trié au Driver"},
]
