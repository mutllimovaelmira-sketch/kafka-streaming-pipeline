from datetime import datetime, timezone
import json
import logging
import signal
from typing import Any

from kafka import KafkaConsumer
import psycopg
from pydantic import ValidationError

from .config import settings
from .schemas import StreamEvent
from .windowing import get_tumbling_window, is_within_allowed_lateness

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

_RUNNING = True


def _handle_stop(signum: int, frame: Any) -> None:
  global _RUNNING
  _RUNNING = False


def _parse_dt(value: Any) -> datetime | None:
  if value is None:
    return None
  if isinstance(value, datetime):
    return (
        value.astimezone(timezone.utc)
        if value.tzinfo
        else value.replace(tzinfo=timezone.utc)
    )
  if isinstance(value, (int, float)):
    return datetime.fromtimestamp(value, tz=timezone.utc)
  if isinstance(value, str):
    cleaned = value.strip()
    if cleaned.endswith("Z"):
      cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    return (
        dt.astimezone(timezone.utc)
        if dt.tzinfo
        else dt.replace(tzinfo=timezone.utc)
    )
  return None


def insert_dead_letter(
    conn: psycopg.Connection, raw_payload: str, reason: str
) -> None:
  with conn.cursor() as cur:
    cur.execute(
        """
        INSERT INTO dead_letter_events (raw_payload, reason)
        VALUES (%s, %s)
        """,
        (raw_payload, reason),
    )


def insert_late_event(
    conn: psycopg.Connection,
    event: StreamEvent,
    window_start: datetime,
    window_end: datetime,
    watermark_ts: datetime,
) -> None:
  with conn.cursor() as cur:
    cur.execute(
        """
        INSERT INTO late_events (
            event_id, event_timestamp, entity_id, numeric_value,
            window_start, window_end, watermark_ts
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            event.event_id,
            event.event_timestamp,
            event.entity_id,
            event.numeric_value,
            window_start,
            window_end,
            watermark_ts,
        ),
    )


def upsert_window_aggregation(
    conn: psycopg.Connection,
    event: StreamEvent,
    window_start: datetime,
    window_end: datetime,
) -> None:
  with conn.cursor() as cur:
    cur.execute(
        """
        INSERT INTO window_aggregations (
            window_start, window_end, entity_id,
            event_count, sum_value, avg_value, updated_at
        )
        VALUES (%s, %s, %s, 1, %s, %s, NOW())
        ON CONFLICT (window_start, window_end, entity_id)
        DO UPDATE SET
            event_count = window_aggregations.event_count + 1,
            sum_value = window_aggregations.sum_value + EXCLUDED.sum_value,
            avg_value = (window_aggregations.sum_value + EXCLUDED.sum_value)
                        / (window_aggregations.event_count + 1),
            updated_at = NOW()
        """,
        (
            window_start,
            window_end,
            event.entity_id,
            event.numeric_value,
            event.numeric_value,
        ),
    )


def process_message(
    conn: psycopg.Connection,
    raw_value: bytes | None,
    watermark_ts: datetime | None,
) -> datetime | None:
  if raw_value is None:
    insert_dead_letter(conn, "", "Empty message payload (None)")
    conn.commit()
    logger.warning("Empty message received -> dead_letter_events")
    return watermark_ts

  raw_str = raw_value.decode("utf-8", errors="replace")
  try:
    payload = json.loads(raw_str)
  except json.JSONDecodeError as exc:
    insert_dead_letter(conn, raw_str, f"Invalid JSON: {exc}")
    conn.commit()
    logger.warning("Invalid JSON -> dead_letter_events: %s", exc)
    return watermark_ts

  if isinstance(payload, dict) and "numeric_value" not in payload:
    if "temperature_c" in payload:
      payload["numeric_value"] = payload["temperature_c"]
    elif "value" in payload:
      payload["numeric_value"] = payload["value"]

  try:
    event = StreamEvent.model_validate(payload)
  except ValidationError as exc:
    insert_dead_letter(conn, raw_str, f"Schema validation error: {exc}")
    conn.commit()
    logger.warning("Schema validation error -> dead_letter_events: %s", exc)
    return watermark_ts

  ev_dt = _parse_dt(event.event_timestamp) or datetime.now(timezone.utc)
  next_watermark = ev_dt if watermark_ts is None else max(watermark_ts, ev_dt)
  window = get_tumbling_window(ev_dt)

  if is_within_allowed_lateness(ev_dt, next_watermark):
    upsert_window_aggregation(conn, event, window.start, window.end)
    conn.commit()
    logger.info(
        "Aggregated event_id=%s entity_id=%s window=[%s, %s)",
        event.event_id,
        event.entity_id,
        window.start,
        window.end,
    )
  else:
    insert_late_event(
        conn, event, window.start, window.end, next_watermark
    )
    conn.commit()
    logger.info(
        "Late event recorded event_id=%s entity_id=%s watermark=%s",
        event.event_id,
        event.entity_id,
        next_watermark,
    )

  return next_watermark


def run_consumer() -> None:
  global _RUNNING
  _RUNNING = True
  signal.signal(signal.SIGINT, _handle_stop)

  bootstrap = [
      s.strip() for s in settings.kafka_bootstrap_servers.split(",") if s.strip()
  ]
  group_id = (
      f"{settings.student_id.lower()}-consumer-group"
      if getattr(settings, "student_id", None)
      else "streaming-consumer-group"
  )

  consumer = KafkaConsumer(
      settings.kafka_topic,
      bootstrap_servers=bootstrap,
      auto_offset_reset="earliest",
      enable_auto_commit=False,
      group_id=group_id,
      consumer_timeout_ms=1000,
  )
  watermark_ts: datetime | None = None

  logger.info(
      "Starting consumer group=%s topic=%s bootstrap=%s window=%ss lateness=%ss",
      group_id,
      settings.kafka_topic,
      bootstrap,
      settings.window_size_seconds,
      settings.allowed_lateness_seconds,
  )

  try:
    with psycopg.connect(settings.postgres_dsn) as conn:
      while _RUNNING:
        records = consumer.poll(timeout_ms=1000)
        for _tp, messages in records.items():
          for msg in messages:
            if not _RUNNING:
              break
            try:
              watermark_ts = process_message(conn, msg.value, watermark_ts)
              consumer.commit()
            except Exception:
              conn.rollback()
              logger.exception(
                  "Failed to process message at offset=%s; offset not committed",
                  msg.offset,
              )
  except KeyboardInterrupt:
    logger.info("Consumer interrupted by user")
  finally:
    try:
      consumer.close(autocommit=False)
    except Exception:
      logger.debug("Ignored consumer socket close error on Windows")


if __name__ == "__main__":
  run_consumer()