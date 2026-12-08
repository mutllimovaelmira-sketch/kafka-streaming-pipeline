from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field, model_validator


class StreamEvent(BaseModel):
  event_id: str = Field(default_factory=lambda: str(uuid4()))
  event_timestamp: datetime = Field(
      default_factory=lambda: datetime.now(timezone.utc)
  )
  entity_id: str = Field(..., min_length=1)
  numeric_value: float

  @model_validator(mode="before")
  @classmethod
  def _map_numeric_value(cls, data: Any) -> Any:
    if isinstance(data, dict) and "numeric_value" not in data:
      if "temperature_c" in data:
        data = {**data, "numeric_value": data["temperature_c"]}
      elif "value" in data:
        data = {**data, "numeric_value": data["value"]}
    return data