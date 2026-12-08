# Fault-Tolerant Kafka-to-PostgreSQL Streaming Pipeline (`M2026200631`)

**Student:** Elmira Mütəllimova  
**Student ID:** `M2026200631` (`22 mod 3 = 1` -> `60s` tumbling window, `30s` allowed lateness)  
**Deadline:** 25.12.2026

Data Engineering individual project (`M2026200631`) implementing a fault-tolerant streaming pipeline in **Python 3.12** with **Apache Kafka** and **PostgreSQL** in Docker, using **60-second tumbling windows**, **30-second allowed lateness**, **Pandas** reconciliation, and **throughput measurement**. See [`DESIGN.md`](DESIGN.md) for architecture answers and repository line/file references.

## Parameters (`Student ID mod 3`)

- **Student ID:** `M2026200631` (digit sum `22`, `22 mod 3 = 1`)
- **Tumbling Window Size:** `60` seconds (`WINDOW_SIZE_SECONDS=60`)
- **Allowed Lateness:** `30` seconds (`ALLOWED_LATENESS_SECONDS=30`)

## Architecture & Data Flow

- **Event Source & Producer (`src.pipeline.producer`):** Reads timestamped replay events from `data/replay_events.jsonl` and publishes them to Kafka at a configurable replay speed (`--speed-factor`) with deterministic fault injection (`--seed`), including late events (both within and beyond the 30s lateness window) and malformed payloads. Messages are keyed by `entity_id` so events for the same entity route to the same partition and preserve per-entity ordering.
- **Event Schema & Consumer (`src.pipeline.consumer`):** Uses `poll()`-based consumption on Windows with manual offset commits (`enable_auto_commit=False`) executed only after PostgreSQL commits succeed. Validates incoming payloads via `Pydantic` (`StreamEvent`), mapping `temperature_c` or `value` to `numeric_value`, tracks the watermark and 60-second tumbling windows per entity, upserts window aggregates into `window_aggregations`, routes past-lateness events to `late_events`, and writes malformed or invalid payloads to `dead_letter_events` with failure reasons.
- **Verification & Benchmark (`src.pipeline.verify_and_measure`):** Recomputes expected 60-second window counts from `data/replay_events.jsonl` using **Pandas**, verifies exact match against `window_aggregations` in PostgreSQL (`Counts match PostgreSQL: True`), and measures local validation, windowing, and lateness throughput.

## PostgreSQL Tables

- `window_aggregations`: Stores 60-second tumbling window aggregations per `entity_id` (`window_start`, `window_end`, `entity_id`, `event_count`, `sum_value`, `avg_value`), updated idempotently via conflict key `(window_start, window_end, entity_id)`.
- `late_events`: Stores valid events arriving after the 30-second allowed lateness window along with window and watermark metadata.
- `dead_letter_events`: Stores malformed, empty, or schema-invalid messages together with `raw_payload` and the validation failure reason.

## Running Locally (PowerShell / Windows)

1. Start PostgreSQL, Kafka, and pipeline services via Docker Compose (configured with service healthchecks and a named `pgdata` volume):

   ```powershell
   docker compose up -d --build