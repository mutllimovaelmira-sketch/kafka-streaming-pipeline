from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random

import psycopg
import pytest

from src.pipeline.config import settings
from src.pipeline.consumer import _parse_dt, process_message
from src.pipeline.producer import (
    build_fault_plan,
    load_replay_dataset,
    serialize_event_with_fault,
)
from src.pipeline.schemas import StreamEvent
from src.pipeline.verify_and_measure import (
    compute_expected_aggregations,
    measure_throughput,
)
from src.pipeline.windowing import get_tumbling_window, is_within_allowed_lateness


def test_tumbling_window_60s_boundaries():
  dt = datetime(2026, 12, 8, 16, 0, 45, tzinfo=timezone.utc)
  win = get_tumbling_window(dt, 60)
  start = win.start if hasattr(win, "start") else win[0]
  end = win.end if hasattr(win, "end") else win[1]
  assert start == datetime(2026, 12, 8, 16, 0, 0, tzinfo=timezone.utc)
  assert end == datetime(2026, 12, 8, 16, 1, 0, tzinfo=timezone.utc)


def test_allowed_lateness_30s_rule():
  watermark = datetime(2026, 12, 8, 16, 5, 0, tzinfo=timezone.utc)
  on_time_or_within = watermark - timedelta(seconds=30)
  too_late = watermark - timedelta(seconds=31)

  assert is_within_allowed_lateness(on_time_or_within, watermark, 30) is True
  assert is_within_allowed_lateness(too_late, watermark, 30) is False


def test_schema_maps_temperature_c_to_numeric_value():
  ev = StreamEvent.model_validate({
      "event_id": "evt-1",
      "event_timestamp": "2026-12-08T16:00:00+00:00",
      "entity_id": "sensor-1",
      "temperature_c": 26.95,
  })
  assert ev.numeric_value == pytest.approx(26.95)
  assert _parse_dt("2026-12-08T16:00:00Z") == datetime(
      2026, 12, 8, 16, 0, 0, tzinfo=timezone.utc
  )


def test_replay_dataset_and_throughput_benchmark():
  replay_path = Path("data/replay_events.jsonl")
  if replay_path.exists():
    events = load_replay_dataset(replay_path)
    assert len(events) > 0
    plan = build_fault_plan(total_events=len(events), seed=42)
    rng = random.Random(42 + 1000)
    raw_bytes, kind = serialize_event_with_fault(
        ev=events[0],
        fault_type=plan.get(0),
        watermark_ts=_parse_dt(events[0].event_timestamp),
        allowed_lateness_seconds=30,
        rng=rng,
    )
    assert isinstance(raw_bytes, bytes)
    assert isinstance(kind, str)

    df = compute_expected_aggregations(replay_file=replay_path, seed=42)
    assert not df.empty

  metrics = measure_throughput(sample_count=500)
  assert metrics["sample_events"] == 500.0
  assert metrics["logic_events_per_sec"] > 0


@pytest.mark.integration
def test_consumer_routes_valid_late_and_dlq_to_postgres():
  try:
    conn = psycopg.connect(settings.postgres_dsn)
  except Exception as exc:
    pytest.skip(f"PostgreSQL unavailable: {exc}")

  with conn:
    with conn.cursor() as cur:
      cur.execute(
          "TRUNCATE TABLE window_aggregations, late_events, dead_letter_events"
          " RESTART IDENTITY;"
      )
    conn.commit()

    wm = datetime(2026, 12, 8, 16, 5, 0, tzinfo=timezone.utc)
    valid_msg = json.dumps({
        "event_id": "it-1",
        "event_timestamp": "2026-12-08T16:04:40+00:00",
        "entity_id": "sensor-1",
        "numeric_value": 24.5,
    }).encode("utf-8")
    late_msg = json.dumps({
        "event_id": "it-2",
        "event_timestamp": "2026-12-08T16:04:00+00:00",
        "entity_id": "sensor-1",
        "numeric_value": 21.0,
    }).encode("utf-8")
    bad_msg = b"{not-valid-json"

    wm = process_message(conn, valid_msg, wm)
    wm = process_message(conn, late_msg, wm)
    process_message(conn, bad_msg, wm)

    with conn.cursor() as cur:
      cur.execute("SELECT COUNT(*) FROM window_aggregations;")
      agg_cnt = cur.fetchone()[0]
      cur.execute("SELECT COUNT(*) FROM late_events;")
      late_cnt = cur.fetchone()[0]
      cur.execute("SELECT COUNT(*) FROM dead_letter_events;")
      dlq_cnt = cur.fetchone()[0]

    assert agg_cnt == 1
    assert late_cnt == 1
    assert dlq_cnt == 1