from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import time

import pandas as pd
import psycopg

from src.pipeline.config import settings
from src.pipeline.producer import (
    build_fault_plan,
    load_replay_dataset,
    serialize_event_with_fault,
)
from src.pipeline.schemas import StreamEvent
from src.pipeline.windowing import get_tumbling_window, is_within_allowed_lateness


def _parse_iso_utc(ts_str: str) -> datetime:
  dt = datetime.fromisoformat(ts_str)
  if dt.tzinfo is None:
    return dt.replace(tzinfo=timezone.utc)
  return dt.astimezone(timezone.utc)


def _to_utc_datetime(val: object) -> datetime:
  if isinstance(val, datetime):
    return (
        val.astimezone(timezone.utc)
        if val.tzinfo
        else val.replace(tzinfo=timezone.utc)
    )
  return _parse_iso_utc(str(val))


def _check_within_lateness(
    ev_dt: datetime, watermark_ts: datetime, lateness_sec: int
) -> bool:
  try:
    return bool(is_within_allowed_lateness(ev_dt, watermark_ts, lateness_sec))
  except TypeError:
    return bool(
        is_within_allowed_lateness(ev_dt.isoformat(), watermark_ts, lateness_sec)
    )


def _compute_window_bounds(
    ev_dt: datetime, win_sec: int
) -> tuple[datetime, datetime]:
  try:
    win = get_tumbling_window(ev_dt, win_sec)
  except TypeError:
    win = get_tumbling_window(ev_dt.isoformat(), win_sec)

  if hasattr(win, "start") and hasattr(win, "end"):
    return _to_utc_datetime(win.start), _to_utc_datetime(win.end)

  if isinstance(win, tuple) and len(win) == 2:
    return _to_utc_datetime(win[0]), _to_utc_datetime(win[1])

  win_start = _to_utc_datetime(win)
  return win_start, win_start + timedelta(seconds=win_sec)


def compute_expected_aggregations(
    replay_file: Path,
    seed: int = 42,
    late_ratio: float = 0.06,
    malformed_ratio: float = 0.02,
    window_size_seconds: int | None = None,
    allowed_lateness_seconds: int | None = None,
) -> pd.DataFrame:
  win_sec = window_size_seconds or settings.window_size_seconds
  lateness_sec = (
      allowed_lateness_seconds
      if allowed_lateness_seconds is not None
      else settings.allowed_lateness_seconds
  )

  events = load_replay_dataset(replay_file)
  if not events:
    return pd.DataFrame(
        columns=[
            "window_start",
            "window_end",
            "entity_id",
            "event_count",
            "avg_value",
        ]
    )

  fault_plan = build_fault_plan(
      total_events=len(events),
      seed=seed,
      late_ratio=late_ratio,
      malformed_ratio=malformed_ratio,
  )
  rng = random.Random(seed + 1000)

  max_seen_ts: datetime | None = None
  rows: list[dict[str, object]] = []

  for idx, ev in enumerate(events):
    fault = fault_plan.get(idx)
    raw_bytes, kind = serialize_event_with_fault(
        ev=ev,
        fault_type=fault,
        watermark_ts=(
            max_seen_ts
            if max_seen_ts is not None
            else _parse_iso_utc(events[0].event_timestamp)
        ),
        allowed_lateness_seconds=lateness_sec,
        rng=rng,
    )

    if kind.startswith("malformed") or kind in (
        "missing_timestamp_or_value",
        "invalid_numeric",
    ):
      continue

    try:
      raw_obj = json.loads(raw_bytes.decode("utf-8"))
      if isinstance(raw_obj, dict) and "numeric_value" not in raw_obj:
        if "temperature_c" in raw_obj:
          raw_obj["numeric_value"] = raw_obj["temperature_c"]
        elif "value" in raw_obj:
          raw_obj["numeric_value"] = raw_obj["value"]
      parsed = StreamEvent.model_validate(raw_obj)
    except Exception:
      continue

    parsed_dt = _to_utc_datetime(parsed.event_timestamp)
    next_wm = (
        parsed_dt if max_seen_ts is None else max(max_seen_ts, parsed_dt)
    )
    max_seen_ts = next_wm

    if not _check_within_lateness(parsed_dt, max_seen_ts, lateness_sec):
      continue

    win_start, win_end = _compute_window_bounds(parsed_dt, win_sec)
    rows.append({
        "window_start": win_start,
        "window_end": win_end,
        "entity_id": parsed.entity_id,
        "value": float(parsed.numeric_value),
    })

  if not rows:
    return pd.DataFrame(
        columns=[
            "window_start",
            "window_end",
            "entity_id",
            "event_count",
            "avg_value",
        ]
    )

  df = pd.DataFrame(rows)
  df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
  df["window_end"] = pd.to_datetime(df["window_end"], utc=True)

  agg = (
      df.groupby(["window_start", "window_end", "entity_id"], as_index=False)
      .agg(event_count=("value", "count"), avg_value=("value", "mean"))
      .sort_values(["window_start", "entity_id"])
      .reset_index(drop=True)
  )
  agg["avg_value"] = agg["avg_value"].round(4)
  return agg


def fetch_db_aggregations(dsn: str) -> pd.DataFrame:
  query = """
      SELECT window_start, window_end, entity_id, event_count, avg_value
      FROM window_aggregations
      ORDER BY window_start, entity_id;
  """
  with psycopg.connect(dsn) as conn:
    with conn.cursor() as cur:
      cur.execute(query)
      cols = [desc[0] for desc in cur.description]
      data = cur.fetchall()

  if not data:
    return pd.DataFrame(columns=cols)

  df = pd.DataFrame(data, columns=cols)
  df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
  df["window_end"] = pd.to_datetime(df["window_end"], utc=True)
  df["avg_value"] = df["avg_value"].astype(float).round(4)
  return df


def measure_throughput(sample_count: int = 5000) -> dict[str, float]:
  """Measures local validation + window/lateness logic speed (events/sec)."""
  base = datetime(2026, 12, 8, 16, 0, 0, tzinfo=timezone.utc)
  wm = base + timedelta(minutes=10)
  raw_items = [
      {
          "event_id": f"bench-{i}",
          "event_timestamp": (base + timedelta(seconds=i % 600)).isoformat(),
          "entity_id": f"sensor-{(i % 4) + 1}",
          "numeric_value": 20.0 + (i % 10) * 0.5,
      }
      for i in range(sample_count)
  ]

  start = time.perf_counter()
  for item in raw_items:
    ev = StreamEvent.model_validate(item)
    ev_dt = _to_utc_datetime(ev.event_timestamp)
    _ = _compute_window_bounds(ev_dt, settings.window_size_seconds)
    _ = _check_within_lateness(ev_dt, wm, settings.allowed_lateness_seconds)
  elapsed = max(time.perf_counter() - start, 1e-6)
  return {
      "sample_events": float(sample_count),
      "elapsed_seconds": round(elapsed, 4),
      "logic_events_per_sec": round(sample_count / elapsed, 1),
  }


def main() -> None:
  parser = argparse.ArgumentParser(
      description="Verify window aggregations with Pandas and measure throughput"
  )
  parser.add_argument(
      "--replay-file",
      type=Path,
      default=Path("data/replay_events.jsonl"),
  )
  parser.add_argument("--seed", type=int, default=42)
  parser.add_argument("--benchmark-count", type=int, default=5000)
  args = parser.parse_args()

  expected_df = compute_expected_aggregations(
      replay_file=args.replay_file, seed=args.seed
  )
  db_df = fetch_db_aggregations(settings.postgres_dsn)

  print("=== Pandas Expected Windows ===")
  print(expected_df.to_string(index=False))
  print("\n=== PostgreSQL window_aggregations ===")
  print(db_df.to_string(index=False))

  expected_counts = (
      expected_df[["window_start", "entity_id", "event_count"]]
      .sort_values(["window_start", "entity_id"])
      .reset_index(drop=True)
  )
  db_counts = (
      db_df[["window_start", "entity_id", "event_count"]]
      .sort_values(["window_start", "entity_id"])
      .reset_index(drop=True)
  )
  expected_counts["event_count"] = expected_counts["event_count"].astype(
      "int64"
  )
  db_counts["event_count"] = db_counts["event_count"].astype("int64")
  matches = expected_counts.equals(db_counts)
  print("\nCounts match PostgreSQL:", matches)
  if not matches:
    print("\n--- Diff (Expected vs DB) ---")
    print(
        expected_counts.compare(db_counts)
        if len(expected_counts) == len(db_counts)
        else f"Rows -> expected: {len(expected_counts)}, db: {len(db_counts)}"
    )

  metrics = measure_throughput(sample_count=args.benchmark_count)
  print("\n=== Throughput Measurement ===")
  print(metrics)


if __name__ == "__main__":
  main()