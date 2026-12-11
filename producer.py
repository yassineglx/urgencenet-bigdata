#!/usr/bin/env python3
"""Synthetic emergency-event generator for UrgenceNet.ma.

Student-created replacement for the referenced course `producer.py` script,
implemented strictly according to the EMSI Big Data 2 project specification.
All generated records are synthetic educational data with pseudonymized IDs.

Examples:
    # Historical batch dataset (default output: ./urgences_history.jsonl)
    python3 producer.py --mode file --n 50000

    # Real-time Kafka stream inside Docker network (default: kafka:9092)
    python3 producer.py --mode kafka --rate 20

    # Real-time Kafka stream from host machine
    python3 producer.py --mode kafka --rate 20 --bootstrap-servers localhost:9092
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import random
import signal
import sys
import time
from typing import Any

LOGGER = logging.getLogger("urgencenet.producer")

DEFAULT_FACILITIES_PATH = (
    Path(__file__).resolve().parent / "data" / "reference" / "facilities.json"
)
DEFAULT_OUTPUT_FILE = Path("urgences_history.jsonl")

DEPARTMENTS = (
    "Traumatologie",
    "Cardiologie",
    "Pédiatrie",
    "Médecine interne",
    "Neurologie",
    "Pneumologie",
    "Chirurgie générale",
    "Obstétrique",
)

CITY_DESK_CODES = {
    "Casablanca": "CAS",
    "Rabat": "RAB",
    "Marrakech": "MAR",
    "Tanger": "TAN",
}

FACILITY_TRAFFIC_WEIGHTS = {
    "CHU": 5.0,
    "HOPITAL_REGIONAL": 3.2,
    "CLINIQUE": 1.8,
    "CENTRE_SANTE": 1.0,
}

TRANSFER_PROBABILITY_BY_TYPE = {
    "CENTRE_SANTE": 0.30,
    "CLINIQUE": 0.20,
    "HOPITAL_REGIONAL": 0.14,
    "CHU": 0.08,
}

TYPE_WAIT_OFFSET = {
    "CHU": 6,
    "HOPITAL_REGIONAL": 3,
    "CLINIQUE": -4,
    "CENTRE_SANTE": -2,
}

CITY_WAIT_OFFSET = {
    "Casablanca": 4,
    "Rabat": 1,
    "Marrakech": -1,
    "Tanger": -2,
}

PRIORITY_LEVELS = (1, 2, 3, 4, 5)
PRIORITY_WEIGHTS = (0.06, 0.16, 0.34, 0.28, 0.16)
PRIORITY_WAIT_RANGES = {
    1: (4, 14),
    2: (10, 26),
    3: (18, 46),
    4: (30, 66),
    5: (44, 92),
}

MAX_LATE_SECONDS = 15 * 60  # Up to 15 minutes late (offline triage tablet)
MIN_LATE_SECONDS = 90  # At least 1.5 minutes so delay is clearly observable


@dataclass(frozen=True)
class Facility:
    facility_id: str
    name: str
    city: str
    hospital_group: str
    type: str
    beds: int
    latitude: float
    longitude: float


def format_utc(dt: datetime) -> str:
    """Format a timezone-aware datetime as ISO 8601 UTC (YYYY-MM-DDTHH:MM:SSZ)."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_facilities(path: Path) -> list[Facility]:
    """Load and validate the 40-facility reference dataset from JSON or JSONL."""
    if not path.exists():
        raise FileNotFoundError(
            f"Reference facilities file not found: {path}. "
            "Pass --facilities <path> or ensure data/reference/facilities.json exists."
        )

    raw_text = path.read_text(encoding="utf-8").strip()
    if raw_text.startswith("["):
        records = json.loads(raw_text)
    else:
        records = [json.loads(line) for line in raw_text.splitlines() if line.strip()]

    facilities = [
        Facility(
            facility_id=str(item["facility_id"]),
            name=str(item["name"]),
            city=str(item["city"]),
            hospital_group=str(item["hospital_group"]),
            type=str(item["type"]),
            beds=int(item["beds"]),
            latitude=float(item["latitude"]),
            longitude=float(item["longitude"]),
        )
        for item in records
    ]
    if not facilities:
        raise ValueError(f"Facilities reference file is empty: {path}")
    return facilities


class FacilityIndex:
    """Lookup tables supporting realistic facility selection and transfers."""

    def __init__(self, facilities: list[Facility]) -> None:
        self.all: list[Facility] = facilities
        self.weights: list[float] = [
            FACILITY_TRAFFIC_WEIGHTS.get(f.type, 1.0) for f in facilities
        ]
        self.by_group: dict[str, list[Facility]] = {}
        self.chus: list[Facility] = []
        self.non_chus: list[Facility] = []
        for fac in facilities:
            self.by_group.setdefault(fac.hospital_group, []).append(fac)
            if fac.type == "CHU":
                self.chus.append(fac)
            else:
                self.non_chus.append(fac)

    def pick_facility(self, rng: random.Random) -> Facility:
        return rng.choices(self.all, weights=self.weights, k=1)[0]

    def pick_transfer_target(self, source: Facility, rng: random.Random) -> Facility:
        """Choose a valid destination facility different from `source`.

        Most transfers occur within the same hospital_group (typically toward
        CHUs or regional hospitals). Inter-group transfers mostly target a CHU,
        with a small (~1%) rate toward non-CHU facilities for graph anomaly realism.
        """
        roll = rng.random()
        same_group_others = [
            f for f in self.by_group.get(source.hospital_group, [])
            if f.facility_id != source.facility_id
        ]
        other_group_chus = [
            f for f in self.chus
            if f.hospital_group != source.hospital_group and f.facility_id != source.facility_id
        ]
        other_group_non_chus = [
            f for f in self.non_chus
            if f.hospital_group != source.hospital_group and f.facility_id != source.facility_id
        ]

        if roll < 0.88 and same_group_others:
            # Prefer higher-capacity targets (CHU / HOPITAL_REGIONAL) inside the group
            tier_weights = [
                5.0 if f.type == "CHU" else (3.0 if f.type == "HOPITAL_REGIONAL" else 1.0)
                for f in same_group_others
            ]
            return rng.choices(same_group_others, weights=tier_weights, k=1)[0]

        if roll < 0.99 and other_group_chus:
            return rng.choice(other_group_chus)

        if other_group_non_chus:
            return rng.choice(other_group_non_chus)

        fallback = [f for f in self.all if f.facility_id != source.facility_id]
        return rng.choice(fallback)


def build_visit_events(
    visit_index: int,
    arrived_at: datetime,
    facility_index: FacilityIndex,
    rng: random.Random,
    patient_pool_size: int = 9500,
) -> list[dict[str, Any]]:
    """Generate the 4 consistent lifecycle events for a single emergency visit."""
    facility = facility_index.pick_facility(rng)
    visit_id = f"V-{visit_index:07d}"
    patient_id = f"P-{rng.randint(1, patient_pool_size):05d}"
    department = rng.choice(DEPARTMENTS)
    priority = rng.choices(PRIORITY_LEVELS, weights=PRIORITY_WEIGHTS, k=1)[0]

    low, high = PRIORITY_WAIT_RANGES[priority]
    raw_wait = (
        rng.randint(low, high)
        + TYPE_WAIT_OFFSET.get(facility.type, 0)
        + CITY_WAIT_OFFSET.get(facility.city, 0)
    )
    wait_minutes = max(2, raw_wait)

    # Maintain strict chronological order within each visit and exact wait_minutes match
    max_triage_sec = min(wait_minutes * 60 - 30, 900)
    triage_offset_sec = rng.randint(30, max(30, max_triage_sec))
    t_arrived = arrived_at.replace(microsecond=0)
    t_triaged = t_arrived + timedelta(seconds=triage_offset_sec)
    t_care_started = t_arrived + timedelta(minutes=wait_minutes)
    care_duration_min = rng.randint(15, 120)
    t_end = t_care_started + timedelta(minutes=care_duration_min)

    city_code = CITY_DESK_CODES.get(facility.city, "GEN")
    desk_id = f"T-{city_code}-{rng.randint(1, 6):02d}"

    is_transfer = rng.random() < TRANSFER_PROBABILITY_BY_TYPE.get(facility.type, 0.15)
    end_status = "TRANSFERRED" if is_transfer else "DISCHARGED"
    transfer_to = (
        facility_index.pick_transfer_target(facility, rng).facility_id
        if is_transfer
        else None
    )

    base = {
        "visit_id": visit_id,
        "patient_id": patient_id,
        "facility_id": facility.facility_id,
        "city": facility.city,
        "department": department,
    }

    return [
        {
            **base,
            "status": "ARRIVED",
            "priority": None,
            "wait_minutes": None,
            "desk_id": None,
            "transfer_to": None,
            "event_time": format_utc(t_arrived),
        },
        {
            **base,
            "status": "TRIAGED",
            "priority": priority,
            "wait_minutes": None,
            "desk_id": desk_id,
            "transfer_to": None,
            "event_time": format_utc(t_triaged),
        },
        {
            **base,
            "status": "CARE_STARTED",
            "priority": priority,
            "wait_minutes": wait_minutes,
            "desk_id": None,
            "transfer_to": None,
            "event_time": format_utc(t_care_started),
        },
        {
            **base,
            "status": end_status,
            "priority": priority,
            "wait_minutes": None,
            "desk_id": None,
            "transfer_to": transfer_to,
            "event_time": format_utc(t_end),
        },
    ]


def generate_history_file(
    output_path: Path,
    total_events: int,
    facilities_path: Path,
    seed: int,
    late_rate: float,
    duplicate_rate: float,
) -> dict[str, Any]:
    """Generate a reproducible historical JSONL dataset with exact `total_events` lines."""
    if total_events <= 0:
        raise ValueError("--n must be a positive integer.")
    if not (0.0 <= late_rate < 1.0):
        raise ValueError("--late-rate must be in [0.0, 1.0).")
    if not (0.0 <= duplicate_rate < 0.5):
        raise ValueError("--duplicate-rate must be in [0.0, 0.5).")

    rng = random.Random(seed)
    facilities = load_facilities(facilities_path)
    facility_index = FacilityIndex(facilities)

    duplicate_count = round(total_events * duplicate_rate)
    unique_count = total_events - duplicate_count
    full_visits = unique_count // 4
    remainder = unique_count % 4

    # Spread visits across a realistic 14-day UTC historical window
    window_start = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    window_span_sec = 14 * 24 * 3600

    unique_events: list[dict[str, Any]] = []
    for visit_idx in range(1, full_visits + 1):
        arrived_at = window_start + timedelta(seconds=rng.randint(0, window_span_sec))
        unique_events.extend(build_visit_events(visit_idx, arrived_at, facility_index, rng))

    if remainder > 0:
        arrived_at = window_start + timedelta(seconds=rng.randint(0, window_span_sec))
        partial = build_visit_events(full_visits + 1, arrived_at, facility_index, rng)
        unique_events.extend(partial[:remainder])

    # Mark exact `late_rate` share of unique events as delayed (up to 15 minutes)
    late_count = round(len(unique_events) * late_rate)
    late_indices = set(rng.sample(range(len(unique_events)), k=late_count))

    # Build (emission_time, seq_tie_breaker, event_dict) entries
    scheduled: list[tuple[datetime, int, dict[str, Any]]] = []
    emission_times: list[datetime] = []
    for idx, event in enumerate(unique_events):
        ev_time = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
        if idx in late_indices:
            delay_sec = rng.randint(MIN_LATE_SECONDS, MAX_LATE_SECONDS)
            em_time = ev_time + timedelta(seconds=delay_sec)
        else:
            em_time = ev_time
        emission_times.append(em_time)
        scheduled.append((em_time, idx, event))

    # Inject exact duplicates (same visit_id & status) emitted 5-30s after the original
    dup_source_indices = rng.sample(range(len(unique_events)), k=duplicate_count)
    for offset, src_idx in enumerate(dup_source_indices, start=1):
        dup_event = dict(unique_events[src_idx])
        dup_em_time = emission_times[src_idx] + timedelta(seconds=rng.randint(5, 30))
        scheduled.append((dup_em_time, len(unique_events) + offset, dup_event))

    # Sort by emission time to reproduce realistic stream arrival ordering
    scheduled.sort(key=lambda item: (item[0], item[1]))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as fh:
        for _, _, event in scheduled:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")

    distinct_visits = full_visits + (1 if remainder > 0 else 0)
    summary = {
        "output_path": str(output_path),
        "total_events": len(scheduled),
        "unique_events": len(unique_events),
        "distinct_visits": distinct_visits,
        "duplicate_events": duplicate_count,
        "duplicate_rate": round(duplicate_count / len(scheduled), 4),
        "simulated_late_events": late_count,
        "simulated_late_rate_unique": round(late_count / len(unique_events), 4),
        "facilities_loaded": len(facilities),
        "seed": seed,
    }
    LOGGER.info(
        "Generated %d events (%d distinct visits, %d duplicates [%.2f%%], %d late [%.2f%%]) -> %s",
        summary["total_events"],
        summary["distinct_visits"],
        summary["duplicate_events"],
        summary["duplicate_rate"] * 100.0,
        summary["simulated_late_events"],
        summary["simulated_late_rate_unique"] * 100.0,
        output_path,
    )
    return summary


def build_live_visit_steps(
    visit_index: int,
    facility_index: FacilityIndex,
    rng: random.Random,
    patient_pool_size: int = 9500,
) -> list[dict[str, Any]]:
    """Build the 4 lifecycle payloads for a live Kafka visit (timestamps stamped at send time)."""
    # Reuse exact same domain attributes & distributions as batch visits
    dummy_start = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    return build_visit_events(
        visit_index=visit_index,
        arrived_at=dummy_start,
        facility_index=facility_index,
        rng=rng,
        patient_pool_size=patient_pool_size,
    )


def stream_to_kafka(
    bootstrap_servers: str,
    topic: str,
    rate: float,
    facilities_path: Path,
    seed: int | None,
    late_rate: float,
    duplicate_rate: float,
    max_events: int | None,
    visit_start: int = 1,
) -> dict[str, Any]:
    """Stream synthetic emergency events to Kafka at ~`rate` events/second.

    On-time events are stamped with current UTC wall-clock time so Spark
    Structured Streaming watermarks advance smoothly. Approximately `late_rate`
    (~5%) of events are backdated by 1.5 to 15 minutes (simulating offline
    triage tablets), and approximately `duplicate_rate` (~2%) of events are
    exact re-transmissions of recent `(visit_id, status)` pairs.
    """
    if rate <= 0:
        raise ValueError("--rate must be greater than 0.")
    if visit_start < 1:
        raise ValueError("--visit-start must be at least 1.")

    try:
        from kafka import KafkaProducer
        from kafka.errors import KafkaError, NoBrokersAvailable
    except ImportError as exc:
        raise RuntimeError(
            "The 'kafka-python' package is required for --mode kafka. "
            "Install it with `pip install kafka-python` or run producer.py inside "
            "the Docker Jupyter container (`docker compose exec jupyter python3 /workspace/producer.py ...`)."
        ) from exc

    rng = random.Random(seed)
    facilities = load_facilities(facilities_path)
    facility_index = FacilityIndex(facilities)

    servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
    LOGGER.info(
        "Connecting to Kafka bootstrap servers=%s, topic=%s, target_rate=%.1f events/s",
        servers,
        topic,
        rate,
    )

    try:
        producer = KafkaProducer(
            bootstrap_servers=servers,
            value_serializer=lambda payload: json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            acks="all",
            retries=3,
            request_timeout_ms=10000,
            api_version_auto_timeout_ms=10000,
        )
    except (NoBrokersAvailable, KafkaError, OSError) as exc:
        raise ConnectionError(
            f"Unable to connect to Kafka at '{bootstrap_servers}': {exc}. "
            "Inside Docker, use '--bootstrap-servers kafka:9092'. "
            "From the host machine, use '--bootstrap-servers localhost:9092' "
            "after starting the cluster with `docker compose up -d`."
        ) from exc

    stop_requested = False

    def _handle_stop(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        LOGGER.info("Received signal %d — flushing pending messages and stopping...", signum)
        stop_requested = True

    prev_sigint = signal.signal(signal.SIGINT, _handle_stop)
    prev_sigterm = signal.signal(signal.SIGTERM, _handle_stop)

    # Maintain multiple concurrent active visits so lifecycle events interleave naturally
    active_visits: deque[deque[dict[str, Any]]] = deque()
    recent_events: deque[dict[str, Any]] = deque(maxlen=500)
    visit_counter = visit_start
    sent_count = 0
    dup_count = 0
    late_count = 0
    interval = 1.0 / rate
    start_monotonic = time.monotonic()

    try:
        while not stop_requested:
            if max_events is not None and sent_count >= max_events:
                break

            # Keep a pool of concurrent active visits
            while len(active_visits) < 12:
                active_visits.append(
                    deque(build_live_visit_steps(visit_counter, facility_index, rng))
                )
                visit_counter += 1

            # Decide whether to emit a duplicate (~2%) or advance a visit lifecycle
            if recent_events and rng.random() < duplicate_rate:
                event = dict(rng.choice(recent_events))
                dup_count += 1
            else:
                visit_queue = active_visits.popleft()
                event = visit_queue.popleft()
                now_utc = datetime.now(timezone.utc).replace(microsecond=0)
                if rng.random() < late_rate:
                    delay_sec = rng.randint(MIN_LATE_SECONDS, MAX_LATE_SECONDS)
                    event["event_time"] = format_utc(now_utc - timedelta(seconds=delay_sec))
                    late_count += 1
                else:
                    event["event_time"] = format_utc(now_utc)
                if visit_queue:
                    active_visits.append(visit_queue)
                recent_events.append(dict(event))

            future = producer.send(topic, key=event["visit_id"], value=event)
            # Confirm delivery on first event and periodically so connection errors surface immediately
            if sent_count == 0 or sent_count % 100 == 0:
                future.get(timeout=10)

            sent_count += 1
            if sent_count % 200 == 0:
                elapsed = max(time.monotonic() - start_monotonic, 1e-6)
                LOGGER.info(
                    "Sent %d events to '%s' (%.1f events/s, duplicates=%d, late=%d)",
                    sent_count,
                    topic,
                    sent_count / elapsed,
                    dup_count,
                    late_count,
                )

            target_time = start_monotonic + sent_count * interval
            sleep_sec = target_time - time.monotonic()
            if sleep_sec > 0:
                time.sleep(sleep_sec)

        producer.flush(timeout=15)
    except KafkaError as exc:
        raise ConnectionError(f"Kafka publish error on topic '{topic}': {exc}") from exc
    finally:
        producer.close(timeout=10)
        signal.signal(signal.SIGINT, prev_sigint)
        signal.signal(signal.SIGTERM, prev_sigterm)

    elapsed = max(time.monotonic() - start_monotonic, 1e-6)
    summary = {
        "bootstrap_servers": bootstrap_servers,
        "topic": topic,
        "events_sent": sent_count,
        "duplicates_sent": dup_count,
        "late_events_sent": late_count,
        "elapsed_seconds": round(elapsed, 3),
        "achieved_rate_eps": round(sent_count / elapsed, 2),
    }
    LOGGER.info(
        "Kafka producer stopped cleanly: sent=%d, duplicates=%d, late=%d, elapsed=%.2fs, rate=%.2f events/s",
        summary["events_sent"],
        summary["duplicates_sent"],
        summary["late_events_sent"],
        summary["elapsed_seconds"],
        summary["achieved_rate_eps"],
    )
    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="UrgenceNet.ma synthetic emergency-event generator (file & Kafka modes)."
    )
    parser.add_argument(
        "--mode",
        choices=("file", "kafka"),
        required=True,
        help="Generation mode: 'file' for historical JSONL, 'kafka' for live streaming.",
    )
    parser.add_argument(
        "--n",
        type=int,
        default=50000,
        help="Number of JSONL events to generate in file mode (default: 50000).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=20.0,
        help="Target events per second in kafka mode (default: 20).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_FILE,
        help="Output JSONL path in file mode (default: urgences_history.jsonl).",
    )
    parser.add_argument(
        "--facilities",
        type=Path,
        default=DEFAULT_FACILITIES_PATH,
        help="Path to the 40-facility reference JSON file.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or 'kafka:9092').",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "urgences"),
        help="Target Kafka topic name (default: KAFKA_TOPIC or 'urgences').",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible generation in file mode (default: 42).",
    )
    parser.add_argument(
        "--late-rate",
        type=float,
        default=0.05,
        help="Target proportion of late events up to 15 minutes (default: 0.05).",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.02,
        help="Target proportion of duplicate (visit_id, status) events (default: 0.02).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Optional maximum number of events to publish in kafka mode (default: unlimited).",
    )
    parser.add_argument(
        "--visit-start",
        type=int,
        default=1,
        help=(
            "First visit number in kafka mode (default: 1). Every run restarts at this number, "
            "so pick an unused range to avoid reusing (visit_id, status) keys."
        ),
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        if args.mode == "file":
            generate_history_file(
                output_path=args.output,
                total_events=args.n,
                facilities_path=args.facilities,
                seed=args.seed,
                late_rate=args.late_rate,
                duplicate_rate=args.duplicate_rate,
            )
        else:
            stream_to_kafka(
                bootstrap_servers=args.bootstrap_servers,
                topic=args.topic,
                rate=args.rate,
                facilities_path=args.facilities,
                seed=args.seed,
                late_rate=args.late_rate,
                duplicate_rate=args.duplicate_rate,
                max_events=args.max_events,
                visit_start=args.visit_start,
            )
    except (FileNotFoundError, ValueError, RuntimeError, ConnectionError) as exc:
        LOGGER.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
