# Fault-Tolerant Kafka-to-PostgreSQL Streaming Pipeline (`M2026200631`)

Data Engineering course project (`M2026200631`) implementing a fault-tolerant streaming pipeline in **Python 3.12** with **Kafka** and **PostgreSQL** in Docker, using **60-second tumbling windows**, **30-second allowed lateness**, **Pandas** reconciliation, and **throughput measurement**. See [`DESIGN.md`](DESIGN.md) for full architecture and failure-handling details.

## Architecture Overview

- **Producer (`src.pipeline.producer`)**: Streams replay events from `data/replay_events.jsonl` into Kafka with configurable replay speed (`--speed-factor`) and deterministic fault injection (`--seed`), including late events and malformed payloads.
- **Consumer (`src.pipeline.consumer`)**: Uses `poll()`-based consumption on Windows with manual offset commits (`enable_auto_commit=False`) only after successful PostgreSQL transactions, `Pydantic` (`StreamEvent`) schema validation with `temperature_c` / `value` fallback mapping to `numeric_value`, watermark tracking, 60s tumbling window upserts (`window_aggregations`), late event routing (`late_events`), and dead-letter handling (`dead_letter_events`).
- **Verification & Benchmark (`src.pipeline.verify_and_measure`)**: Reconciles expected Pandas window counts against `window_aggregations` in PostgreSQL and measures local validation, windowing, and lateness evaluation throughput.

## Running Locally (PowerShell / Windows)

1. Start Kafka and PostgreSQL via Docker Compose:

   ```powershell
   docker compose up -d
