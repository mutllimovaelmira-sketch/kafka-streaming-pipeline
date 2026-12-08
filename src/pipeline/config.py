from dataclasses import dataclass
from pathlib import Path
import os

try:
  from dotenv import load_dotenv

  env_path = Path(__file__).resolve().parents[2] / ".env"
  if env_path.exists():
    load_dotenv(dotenv_path=env_path, override=False)
except ImportError:
  pass


def _get_env(name: str, default: str) -> str:
  value = os.getenv(name)
  return value.strip() if value and value.strip() else default


@dataclass(frozen=True)
class Settings:
  student_id: str = _get_env("STUDENT_ID", "M2026200631")
  postgres_user: str = _get_env("POSTGRES_USER", "pipeline_user")
  postgres_password: str = _get_env("POSTGRES_PASSWORD", "pipeline_pass")
  postgres_db: str = _get_env("POSTGRES_DB", "streaming_db")
  postgres_host: str = _get_env("POSTGRES_HOST", "localhost")
  postgres_port: int = int(_get_env("POSTGRES_PORT", "5432"))
  kafka_bootstrap_servers: str = _get_env(
      "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
  )
  kafka_topic: str = _get_env("KAFKA_TOPIC", "sensor_events")
  window_size_seconds: int = int(_get_env("WINDOW_SIZE_SECONDS", "60"))
  allowed_lateness_seconds: int = int(_get_env("ALLOWED_LATENESS_SECONDS", "30"))

  @property
  def postgres_dsn(self) -> str:
    return (
        f"postgresql://{self.postgres_user}:{self.postgres_password}"
        f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
    )


settings = Settings()