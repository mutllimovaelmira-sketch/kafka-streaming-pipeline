from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from .config import settings


@dataclass(frozen=True)
class WindowSpec:
  start: datetime
  end: datetime


def _ensure_utc(dt: datetime) -> datetime:
  if dt.tzinfo is None:
    return dt.replace(tzinfo=timezone.utc)
  return dt.astimezone(timezone.utc)


def get_tumbling_window(
    event_time: datetime, window_seconds: int | None = None
) -> WindowSpec:
  size = window_seconds or settings.window_size_seconds
  ts = _ensure_utc(event_time)
  epoch_sec = int(ts.timestamp())
  window_start_sec = (epoch_sec // size) * size
  start = datetime.fromtimestamp(window_start_sec, tz=timezone.utc)
  end = start + timedelta(seconds=size)
  return WindowSpec(start=start, end=end)


def is_within_allowed_lateness(
    event_time: datetime,
    watermark: datetime,
    allowed_lateness_seconds: int | None = None,
) -> bool:
  lateness = (
      allowed_lateness_seconds
      if allowed_lateness_seconds is not None
      else settings.allowed_lateness_seconds
  )
  ev_ts = _ensure_utc(event_time)
  wm_ts = _ensure_utc(watermark)
  return ev_ts >= (wm_ts - timedelta(seconds=lateness))