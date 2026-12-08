from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import time
from typing import Any

from kafka import KafkaProducer

from src.pipeline.config import settings


@dataclass(frozen=True)
class ReplayEvent:
  event_id: str
  event_timestamp: str
  entity_id: str
  temperature_c: float


def generate_replay_dataset(
    output_path: Path,
    seed: int = 42,
    num_events: int = 120,
    num_entities: int = 4,
    span_seconds: int = 3600,
) -> list[ReplayEvent]:
  rng = random.Random(seed)
  base_time = datetime(2026, 12, 8, 16, 0, 0, tzinfo=timezone.utc)
  entities = [f"sensor-{i}" for i in range(1, num_entities + 1)]
  events: list[ReplayEvent] = []

  step = span_seconds / max(num_events, 1)
  for idx in range(num_events):
    entity_id = entities[idx % num_entities]
    ev_ts = base_time + timedelta(seconds=idx * step)
    value = round(18.0 + rng.uniform(0.0, 14.0), 2)
    events.append(
        ReplayEvent(
            event_id=f"evt-{seed}-{idx:05d}",
            event_timestamp=ev_ts.isoformat(),
            entity_id=entity_id,
            temperature_c=value,
        )
    )

  output_path.parent.mkdir(parents=True, exist_ok=True)
  with output_path.open("w", encoding="utf-8") as f:
    for ev in events:
      f.write(json.dumps(asdict(ev)) + "\n")

  return events


def load_replay_dataset(path: Path) -> list[ReplayEvent]:
  events: list[ReplayEvent] = []
  with path.open("r", encoding="utf-8") as f:
    for line in f:
      line = line.strip()
      if not line:
        continue
      raw = json.loads(line)
      events.append(
          ReplayEvent(
              event_id=str(raw["event_id"]),
              event_timestamp=str(raw["event_timestamp"]),
              entity_id=str(raw["entity_id"]),
              temperature_c=float(raw["temperature_c"]),
          )
      )
  return events


def build_fault_plan(
    total_events: int,
    seed: int = 42,
    late_ratio: float = 0.06,
    malformed_ratio: float = 0.02,
) -> dict[int, str]:
  """Returns index -> fault_type ('late_within', 'late_beyond', 'malformed')."""
  rng = random.Random(seed)
  indices = list(range(total_events))
  rng.shuffle(indices)

  num_late = max(int(total_events * late_ratio), 1 if total_events > 0 else 0)
  num_malformed = max(
      int(total_events * malformed_ratio), 1 if total_events > 0 else 0
  )

  plan: dict[int, str] = {}
  for i in indices[:num_late]:
    # Half within 30s allowed lateness, half beyond 30s (e.g. 45s-120s behind watermark)
    plan[i] = "late_within" if rng.random() < 0.5 else "late_beyond"

  for i in indices[num_late : num_late + num_malformed]:
    plan[i] = "malformed"

  return plan


def serialize_event_with_fault(
    ev: ReplayEvent,
    fault_type: str | None,
    watermark_ts: datetime,
    allowed_lateness_seconds: int,
    rng: random.Random,
) -> tuple[bytes, str]:
  if fault_type == "malformed":
    mode = rng.choice(["bad_json", "missing_field", "bad_number"])
    if mode == "bad_json":
      return b'{"event_id": "' + ev.event_id.encode("utf-8") + b'", broken', "malformed_json"
    if mode == "missing_field":
      payload: dict[str, Any] = {
          "event_id": ev.event_id,
          "entity_id": ev.entity_id,
      }
      return json.dumps(payload).encode("utf-8"), "missing_timestamp_or_value"
    payload = {
        "event_id": ev.event_id,
        "event_timestamp": ev.event_timestamp,
        "entity_id": ev.entity_id,
        "temperature_c": "not-a-number",
    }
    return json.dumps(payload).encode("utf-8"), "invalid_numeric"

  ev_dt = datetime.fromisoformat(ev.event_timestamp)
  if fault_type == "late_within":
    shift_sec = rng.uniform(5.0, max(allowed_lateness_seconds - 2.0, 6.0))
    shifted_dt = watermark_ts - timedelta(seconds=shift_sec)
    payload = asdict(ev) | {"event_timestamp": shifted_dt.isoformat()}
    return json.dumps(payload).encode("utf-8"), "late_within"

  if fault_type == "late_beyond":
    shift_sec = allowed_lateness_seconds + rng.uniform(15.0, 60.0)
    shifted_dt = watermark_ts - timedelta(seconds=shift_sec)
    payload = asdict(ev) | {"event_timestamp": shifted_dt.isoformat()}
    return json.dumps(payload).encode("utf-8"), "late_beyond"

  return json.dumps(asdict(ev)).encode("utf-8"), "normal"


def replay_events(
    replay_file: Path,
    seed: int = 42,
    speed_factor: float = 60.0,
    late_ratio: float = 0.06,
    malformed_ratio: float = 0.02,
    bootstrap_servers: str | None = None,
    topic: str | None = None,
    allowed_lateness_seconds: int | None = None,
) -> dict[str, int]:
  events = load_replay_dataset(replay_file)
  if not events:
    return {"total": 0, "normal": 0, "late": 0, "malformed": 0}

  servers = bootstrap_servers or settings.kafka_bootstrap_servers
  target_topic = topic or settings.kafka_topic
  lateness = (
      allowed_lateness_seconds
      if allowed_lateness_seconds is not None
      else settings.allowed_lateness_seconds
  )

  rng = random.Random(seed + 1000)
  fault_plan = build_fault_plan(
      total_events=len(events),
      seed=seed,
      late_ratio=late_ratio,
      malformed_ratio=malformed_ratio,
  )

  producer = KafkaProducer(
      bootstrap_servers=servers,
      key_serializer=lambda k: k.encode("utf-8"),
  )

  max_seen_ts = datetime.fromisoformat(events[0].event_timestamp)
  prev_ev_ts = datetime.fromisoformat(events[0].event_timestamp)
  counts = {"total": 0, "normal": 0, "late": 0, "malformed": 0}

  try:
    for idx, ev in enumerate(events):
      cur_ev_ts = datetime.fromisoformat(ev.event_timestamp)
      if idx > 0 and speed_factor > 0:
        delta_sec = max((cur_ev_ts - prev_ev_ts).total_seconds(), 0.0)
        sleep_sec = min(delta_sec / speed_factor, 0.25)
        if sleep_sec > 0:
          time.sleep(sleep_sec)
      prev_ev_ts = cur_ev_ts

      fault = fault_plan.get(idx)
      raw_bytes, kind = serialize_event_with_fault(
          ev=ev,
          fault_type=fault,
          watermark_ts=max_seen_ts,
          allowed_lateness_seconds=lateness,
          rng=rng,
      )

      if cur_ev_ts > max_seen_ts:
        max_seen_ts = cur_ev_ts

      producer.send(target_topic, key=ev.entity_id, value=raw_bytes)
      counts["total"] += 1
      if kind in ("late_within", "late_beyond"):
        counts["late"] += 1
      elif kind.startswith("malformed") or kind in (
          "missing_timestamp_or_value",
          "invalid_numeric",
      ):
        counts["malformed"] += 1
      else:
        counts["normal"] += 1

    producer.flush()
  finally:
    producer.close()

  return counts


def main() -> None:
  parser = argparse.ArgumentParser(
      description="Replay events to Kafka with fault injection"
  )
  parser.add_argument(
      "--replay-file",
      type=Path,
      default=Path("data/replay_events.jsonl"),
      help="Path to replay JSONL dataset",
  )
  parser.add_argument(
      "--seed",
      type=int,
      default=42,
      help="Deterministic random seed",
  )
  parser.add_argument(
      "--num-events",
      type=int,
      default=120,
      help="Number of events to generate if replay file does not exist",
  )
  parser.add_argument(
      "--speed-factor",
      type=float,
      default=60.0,
      help="Replay speed multiplier (e.g. 60 = 1 hour per minute)",
  )
  parser.add_argument(
      "--late-ratio",
      type=float,
      default=0.06,
      help="Share of late events (default >= 0.05)",
  )
  parser.add_argument(
      "--malformed-ratio",
      type=float,
      default=0.02,
      help="Share of malformed events (default >= 0.01)",
  )
  parser.add_argument(
      "--regenerate",
      action="store_true",
      help="Regenerate replay dataset file before replaying",
  )
  args = parser.parse_args()

  if args.regenerate or not args.replay_file.exists():
    generate_replay_dataset(
        output_path=args.replay_file,
        seed=args.seed,
        num_events=args.num_events,
    )

  stats = replay_events(
      replay_file=args.replay_file,
      seed=args.seed,
      speed_factor=args.speed_factor,
      late_ratio=args.late_ratio,
      malformed_ratio=args.malformed_ratio,
  )
  print("Replay completed:", stats)


if __name__ == "__main__":
  main()