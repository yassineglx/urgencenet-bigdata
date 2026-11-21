#!/usr/bin/env python3
"""Data quality validation script for UrgenceNet.ma reference & generated datasets.

Validates `data/reference/facilities.json` and `urgences_history.jsonl` against
every constraint specified in the EMSI Big Data 2 project PDF without modifying
any records. Exits non-zero if any check fails.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from typing import Any

REQUIRED_EVENT_FIELDS = {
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
}

REQUIRED_FACILITY_FIELDS = {
    "facility_id",
    "name",
    "city",
    "hospital_group",
    "type",
    "beds",
    "latitude",
    "longitude",
}

ALLOWED_STATUSES = {"ARRIVED", "TRIAGED", "CARE_STARTED", "DISCHARGED", "TRANSFERRED"}
ALLOWED_GROUPS = {"GHT-Nord", "GHT-Atlantique", "GHT-Sud"}
ALLOWED_TYPES = {"CHU", "HOPITAL_REGIONAL", "CLINIQUE", "CENTRE_SANTE"}
ALLOWED_CITIES = {"Casablanca", "Rabat", "Marrakech", "Tanger"}

CITY_COORD_BOUNDS = {
    "Tanger": (35.5, 36.0, -6.1, -5.5),
    "Casablanca": (33.3, 33.8, -7.9, -7.3),
    "Rabat": (33.8, 34.2, -7.1, -6.6),
    "Marrakech": (31.4, 31.9, -8.3, -7.7),
}


def parse_utc_timestamp(raw: Any) -> datetime | None:
    """Parse strict ISO 8601 UTC timestamp (`YYYY-MM-DDTHH:MM:SSZ`)."""
    if not isinstance(raw, str) or not raw.endswith("Z"):
        return None
    try:
        return datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def validate_facilities(facilities_path: Path) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Validate facilities.json and return (facility_map, errors)."""
    errors: list[str] = []
    if not facilities_path.exists():
        return {}, [f"Facilities file not found: {facilities_path}"]

    try:
        raw = json.loads(facilities_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return {}, [f"Invalid JSON in {facilities_path}: {exc}"]

    if not isinstance(raw, list):
        return {}, [f"Expected a JSON array in {facilities_path}, got {type(raw).__name__}"]

    if len(raw) != 40:
        errors.append(f"Expected exactly 40 facilities, found {len(raw)}")

    fac_map: dict[str, dict[str, Any]] = {}
    for idx, rec in enumerate(raw):
        if not isinstance(rec, dict):
            errors.append(f"Facility record #{idx} is not a JSON object")
            continue

        missing = REQUIRED_FACILITY_FIELDS - set(rec.keys())
        if missing:
            errors.append(f"Facility #{idx} missing fields: {sorted(missing)}")
            continue

        fid = rec["facility_id"]
        if not isinstance(fid, str) or not fid:
            errors.append(f"Facility #{idx} has invalid facility_id: {fid!r}")
        elif fid in fac_map:
            errors.append(f"Duplicate facility_id: {fid}")
        else:
            fac_map[fid] = rec

        if rec["city"] not in ALLOWED_CITIES:
            errors.append(f"Facility {fid} invalid city: {rec['city']!r}")
        if rec["hospital_group"] not in ALLOWED_GROUPS:
            errors.append(f"Facility {fid} invalid hospital_group: {rec['hospital_group']!r}")
        if rec["type"] not in ALLOWED_TYPES:
            errors.append(f"Facility {fid} invalid type: {rec['type']!r}")

        beds, lat, lon = rec["beds"], rec["latitude"], rec["longitude"]
        if not isinstance(beds, int) or isinstance(beds, bool) or beds <= 0:
            errors.append(f"Facility {fid} invalid beds: {beds!r}")
        if not isinstance(lat, (int, float)) or isinstance(lat, bool):
            errors.append(f"Facility {fid} invalid latitude: {lat!r}")
        if not isinstance(lon, (int, float)) or isinstance(lon, bool):
            errors.append(f"Facility {fid} invalid longitude: {lon!r}")
        elif rec["city"] in CITY_COORD_BOUNDS:
            min_lat, max_lat, min_lon, max_lon = CITY_COORD_BOUNDS[rec["city"]]
            if not (min_lat <= lat <= max_lat and min_lon <= lon <= max_lon):
                errors.append(
                    f"Facility {fid} coords ({lat}, {lon}) outside plausible bounds for {rec['city']}"
                )

    return fac_map, errors


def validate_events(
    events_path: Path,
    fac_map: dict[str, dict[str, Any]],
    expected_events: int | None = 50000,
) -> tuple[dict[str, Any], list[str]]:
    """Validate a generated JSONL dataset and return (metrics, errors)."""
    errors: list[str] = []
    if not events_path.exists():
        return {}, [f"Events file not found: {events_path}"]

    total_lines = 0
    parse_errors = 0
    missing_field_errors = 0
    unknown_facility_errors = 0
    city_mismatch_errors = 0
    unknown_transfer_errors = 0
    self_transfer_errors = 0
    invalid_status_errors = 0
    invalid_priority_errors = 0
    invalid_wait_errors = 0
    invalid_desk_errors = 0
    invalid_timestamp_errors = 0

    status_counts: Counter[str] = Counter()
    city_counts: Counter[str] = Counter()
    priority_counts: Counter[int] = Counter()
    seen_keys: set[tuple[str, str]] = set()
    duplicate_rows = 0

    # Track late events on first-occurrence (unique) events via stream arrival watermark
    max_seen_event_time: datetime | None = None
    late_unique_events = 0
    late_over_10min = 0
    max_lateness_seconds = 0.0
    lateness_over_15min = 0

    # Track visit-level lifecycle consistency
    visit_events: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    visit_meta: dict[str, tuple[str, str, str, str]] = {}
    visit_meta_inconsistencies = 0

    sample_events: list[dict[str, Any]] = []

    with events_path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            total_lines += 1
            try:
                ev = json.loads(raw_line)
            except json.JSONDecodeError:
                parse_errors += 1
                continue

            if not isinstance(ev, dict) or set(ev.keys()) != REQUIRED_EVENT_FIELDS:
                missing_field_errors += 1
                continue

            if len(sample_events) < 5:
                sample_events.append(ev)

            fid = ev["facility_id"]
            if fid not in fac_map:
                unknown_facility_errors += 1
            elif ev["city"] != fac_map[fid]["city"]:
                city_mismatch_errors += 1

            status = ev["status"]
            if status not in ALLOWED_STATUSES:
                invalid_status_errors += 1
                continue
            status_counts[status] += 1
            city_counts[ev["city"]] += 1

            # Field-by-status domain rules
            priority = ev["priority"]
            if status == "ARRIVED":
                if priority is not None:
                    invalid_priority_errors += 1
            else:
                if not isinstance(priority, int) or isinstance(priority, bool) or not (1 <= priority <= 5):
                    invalid_priority_errors += 1
                elif status == "TRIAGED":
                    priority_counts[priority] += 1

            wait_min = ev["wait_minutes"]
            if status == "CARE_STARTED":
                if not isinstance(wait_min, int) or isinstance(wait_min, bool) or wait_min < 0:
                    invalid_wait_errors += 1
            elif wait_min is not None:
                invalid_wait_errors += 1

            desk_id = ev["desk_id"]
            if status == "TRIAGED":
                if not isinstance(desk_id, str) or not desk_id:
                    invalid_desk_errors += 1
            elif desk_id is not None:
                invalid_desk_errors += 1

            transfer_to = ev["transfer_to"]
            if status == "TRANSFERRED":
                if transfer_to not in fac_map:
                    unknown_transfer_errors += 1
                elif transfer_to == fid:
                    self_transfer_errors += 1
            elif transfer_to is not None:
                unknown_transfer_errors += 1

            ev_dt = parse_utc_timestamp(ev["event_time"])
            if ev_dt is None:
                invalid_timestamp_errors += 1
                continue

            key = (ev["visit_id"], status)
            if key in seen_keys:
                duplicate_rows += 1
            else:
                seen_keys.add(key)
                if max_seen_event_time is not None and ev_dt < max_seen_event_time:
                    lateness = (max_seen_event_time - ev_dt).total_seconds()
                    late_unique_events += 1
                    if lateness > max_lateness_seconds:
                        max_lateness_seconds = lateness
                    if lateness > 600:
                        late_over_10min += 1
                    if lateness > 900:
                        lateness_over_15min += 1
                if max_seen_event_time is None or ev_dt > max_seen_event_time:
                    max_seen_event_time = ev_dt

                vid = ev["visit_id"]
                meta = (ev["patient_id"], fid, ev["city"], ev["department"])
                if vid in visit_meta and visit_meta[vid] != meta:
                    visit_meta_inconsistencies += 1
                else:
                    visit_meta[vid] = meta
                visit_events[vid][status] = {"dt": ev_dt, "wait_minutes": wait_min}

    # Lifecycle & wait_minutes consistency across unique visits
    lifecycle_errors = 0
    wait_time_mismatch_errors = 0
    for vid, stages in visit_events.items():
        stage_keys = set(stages.keys())
        valid_full = (
            stage_keys == {"ARRIVED", "TRIAGED", "CARE_STARTED", "DISCHARGED"}
            or stage_keys == {"ARRIVED", "TRIAGED", "CARE_STARTED", "TRANSFERRED"}
        )
        valid_partial = stage_keys in (
            {"ARRIVED"},
            {"ARRIVED", "TRIAGED"},
            {"ARRIVED", "TRIAGED", "CARE_STARTED"},
        )
        if not (valid_full or valid_partial):
            lifecycle_errors += 1
            continue

        if "ARRIVED" in stages and "TRIAGED" in stages:
            if not (stages["ARRIVED"]["dt"] <= stages["TRIAGED"]["dt"]):
                lifecycle_errors += 1
        if "TRIAGED" in stages and "CARE_STARTED" in stages:
            if not (stages["TRIAGED"]["dt"] <= stages["CARE_STARTED"]["dt"]):
                lifecycle_errors += 1
        if "ARRIVED" in stages and "CARE_STARTED" in stages:
            delta_min = (stages["CARE_STARTED"]["dt"] - stages["ARRIVED"]["dt"]).total_seconds() / 60.0
            if abs(delta_min - stages["CARE_STARTED"]["wait_minutes"]) > 1e-6:
                wait_time_mismatch_errors += 1
        end_status = "TRANSFERRED" if "TRANSFERRED" in stages else ("DISCHARGED" if "DISCHARGED" in stages else None)
        if end_status and "CARE_STARTED" in stages:
            if not (stages["CARE_STARTED"]["dt"] <= stages[end_status]["dt"]):
                lifecycle_errors += 1

    unique_events = len(seen_keys)
    distinct_visits = len(visit_events)
    dup_rate = duplicate_rows / total_lines if total_lines else 0.0
    late_rate_unique = late_unique_events / unique_events if unique_events else 0.0

    # Aggregate assertion checks
    if expected_events is not None and total_lines != expected_events:
        errors.append(f"Expected {expected_events} lines, found {total_lines}")
    if parse_errors:
        errors.append(f"JSON parse errors: {parse_errors}")
    if missing_field_errors:
        errors.append(f"Schema field mismatch rows: {missing_field_errors}")
    if unknown_facility_errors:
        errors.append(f"Unknown facility_id rows: {unknown_facility_errors}")
    if city_mismatch_errors:
        errors.append(f"Facility city mismatch rows: {city_mismatch_errors}")
    if unknown_transfer_errors:
        errors.append(f"Invalid transfer_to rows: {unknown_transfer_errors}")
    if self_transfer_errors:
        errors.append(f"Self-transfer rows: {self_transfer_errors}")
    if invalid_status_errors:
        errors.append(f"Invalid status rows: {invalid_status_errors}")
    if invalid_priority_errors:
        errors.append(f"Invalid priority rows: {invalid_priority_errors}")
    if invalid_wait_errors:
        errors.append(f"Invalid wait_minutes rows: {invalid_wait_errors}")
    if invalid_desk_errors:
        errors.append(f"Invalid desk_id rows: {invalid_desk_errors}")
    if invalid_timestamp_errors:
        errors.append(f"Invalid UTC timestamp rows: {invalid_timestamp_errors}")
    if visit_meta_inconsistencies:
        errors.append(f"Inconsistent visit metadata across stages: {visit_meta_inconsistencies}")
    if lifecycle_errors:
        errors.append(f"Lifecycle sequence/order violations: {lifecycle_errors}")
    if wait_time_mismatch_errors:
        errors.append(f"CARE_STARTED - ARRIVED vs wait_minutes mismatches: {wait_time_mismatch_errors}")
    if lateness_over_15min:
        errors.append(f"Late events exceeding 15 minutes (900s): {lateness_over_15min}")

    if expected_events == 50000:
        if not (11500 <= distinct_visits <= 13000):
            errors.append(f"Distinct visits ({distinct_visits}) outside ~12,000 target range [11500, 13000]")
        if not (0.015 <= dup_rate <= 0.025):
            errors.append(f"Duplicate rate ({dup_rate:.4%}) outside ~2% target range [1.5%, 2.5%]")
        if not (0.040 <= late_rate_unique <= 0.060):
            errors.append(f"Late-event rate ({late_rate_unique:.4%}) outside ~5% target range [4.0%, 6.0%]")

    metrics = {
        "events_path": str(events_path),
        "facilities_count": len(fac_map),
        "total_events": total_lines,
        "unique_events": unique_events,
        "distinct_visits": distinct_visits,
        "duplicate_events": duplicate_rows,
        "duplicate_rate_pct": round(dup_rate * 100.0, 3),
        "late_unique_events": late_unique_events,
        "late_rate_unique_pct": round(late_rate_unique * 100.0, 3),
        "late_over_10min_events": late_over_10min,
        "max_observed_lateness_seconds": round(max_lateness_seconds, 1),
        "status_counts": dict(status_counts),
        "city_counts": dict(city_counts),
        "triaged_priority_counts": dict(sorted(priority_counts.items())),
        "sample_events": sample_events,
        "validation_passed": len(errors) == 0,
        "errors": errors,
    }
    return metrics, errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate UrgenceNet.ma generated datasets.")
    parser.add_argument(
        "--facilities",
        type=Path,
        default=Path("data/reference/facilities.json"),
        help="Path to facilities.json",
    )
    parser.add_argument(
        "--events",
        type=Path,
        default=Path("urgences_history.jsonl"),
        help="Path to urgences_history.jsonl",
    )
    parser.add_argument(
        "--expected-events",
        type=int,
        default=50000,
        help="Expected line count (pass 0 to skip exact line-count check).",
    )
    parser.add_argument(
        "--save-json",
        type=Path,
        default=None,
        help="Optional path to save validation report JSON.",
    )
    args = parser.parse_args()

    fac_map, fac_errors = validate_facilities(args.facilities)
    expected = None if args.expected_events == 0 else args.expected_events
    metrics, ev_errors = validate_events(args.events, fac_map, expected_events=expected)
    all_errors = fac_errors + ev_errors
    metrics["validation_passed"] = len(all_errors) == 0
    metrics["errors"] = all_errors

    print("=" * 72)
    print("UrgenceNet.ma — Data Quality Validation Report")
    print("=" * 72)
    print(f"Facilities file        : {args.facilities} ({len(fac_map)} records)")
    print(f"Events file            : {args.events}")
    print(f"Total events           : {metrics.get('total_events')}")
    print(f"Unique (visit,status)  : {metrics.get('unique_events')}")
    print(f"Distinct visits        : {metrics.get('distinct_visits')}")
    print(
        f"Duplicate events       : {metrics.get('duplicate_events')} "
        f"({metrics.get('duplicate_rate_pct')}%)"
    )
    print(
        f"Observed late (unique) : {metrics.get('late_unique_events')} "
        f"({metrics.get('late_rate_unique_pct')}%, "
        f">10min={metrics.get('late_over_10min_events')}, "
        f"max={metrics.get('max_observed_lateness_seconds')}s)"
    )
    print(f"Status distribution    : {metrics.get('status_counts')}")
    print(f"City distribution      : {metrics.get('city_counts')}")
    print(f"TRIAGED priorities     : {metrics.get('triaged_priority_counts')}")
    print("=" * 72)

    if args.save_json:
        args.save_json.parent.mkdir(parents=True, exist_ok=True)
        args.save_json.write_text(json.dumps(metrics, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"Saved validation report to {args.save_json}")

    if all_errors:
        print("VALIDATION FAILED:", file=sys.stderr)
        for err in all_errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print("ALL DATA QUALITY CHECKS PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
