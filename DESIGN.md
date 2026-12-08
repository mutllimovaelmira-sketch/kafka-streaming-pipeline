# System Design — Kafka-to-PostgreSQL Streaming Pipeline (`M2026200631`)

## Overview

This document describes the architecture, data flow, failure handling, and verification approach for the `M2026200631` streaming pipeline that ingests JSON events from Apache Kafka, validates and normalizes schemas, computes 60-second tumbling window aggregations with watermark and allowed-lateness tracking, and persists results idempotently to PostgreSQL.

```text
Kafka Topic (raw JSON events)
        │
        ▼
Consumer Loop (poll=1000ms, SIGINT, autocommit=False)
        │
        ├── Invalid JSON / Empty / Schema Error ──► dead_letter_events
        │
        ▼
StreamEvent Normalization & Validation (Pydantic)
        │
        ▼
Watermark & Allowed Lateness (60s tumbling window, 30s lateness)
        │
        ├── ev_dt < watermark_ts - 30s ─────────► late_events
        │
        ▼
PostgreSQL Transaction (BEGIN -> UPSERT window_aggregations -> COMMIT)
        │
        └── On DB error ────────────────────────► ROLLBACK (offset not committed)
---

## 1. Windowing, Watermark, and Allowed Lateness

* **Tumbling Window (`60s`)**: Events are bucketed into non-overlapping 60-second UTC intervals aligned to minute boundaries (`[window_start, window_end)`).
* **Watermark**: Tracked in UTC as the maximum valid `event_timestamp` observed so far (`max(watermark_ts, ev_dt)`).
* **Allowed Lateness (`30s`)**: An event is accepted into `window_aggregations` when `ev_dt >= watermark_ts - 30s`. Events older than `watermark_ts - 30s` are written to `late_events` with `window_start`, `window_end`, and `watermark_ts` preserved for audit and late-data analysis.

---

## 2. Schema Normalization and Dead-Letter Queue (`dead_letter_events`)

* Incoming payloads are decoded and parsed as JSON.
* `StreamEvent` validates required fields (`event_id`, `event_timestamp`, `entity_id`, `numeric_value`) and normalizes alternate numeric keys (`temperature_c` or `value` mapped to `numeric_value`) prior to validation.
* Empty payloads, invalid JSON, or schema validation failures do not crash the consumer; they are persisted to `dead_letter_events` along with `raw_payload` and the failure `reason`.

---

## 3. Fault Tolerance and Exactly-Once / Idempotent Behavior

* **Manual Offset Commits**: `enable_auto_commit=False` ensures Kafka offsets are committed only after `conn.commit()` succeeds in PostgreSQL. If database execution fails, `conn.rollback()` runs and the offset is not committed.
* **Idempotent Upserts**: `window_aggregations` uses `ON CONFLICT (window_start, window_end, entity_id) DO UPDATE` to maintain `event_count`, `sum_value`, and `avg_value` consistently under retries or replays.
* **Windows Stability**: The consumer loop uses `poll(timeout_ms=1000)`, signal handling (`SIGINT`), and a guarded `consumer.close(autocommit=False)` block to avoid `kafka-python` socket/file-descriptor issues on Windows.

---

## 4. Target Tables and Operational Boundaries

| Target / Component | Purpose | Key Behavior / Notes |
| --- | --- | --- |
| `window_aggregations` | Stores 60s tumbling window metrics per `entity_id` | Upserted via `(window_start, window_end, entity_id)` conflict key (`event_count`, `sum_value`, `avg_value`) |
| `late_events` | Captures events arriving past `watermark_ts - 30s` | Preserves `window_start`, `window_end`, and `watermark_ts` for late-data inspection |
| `dead_letter_events` | Captures malformed, empty, or schema-invalid messages | Stores `raw_payload` and failure `reason` without halting the consumer |

---

## 5. Verification and Throughput

* `verify_and_measure` compares expected window counts computed via `pandas` against `window_aggregations` (`Counts match PostgreSQL: True`) and benchmarks validation, windowing, and lateness logic (`~81,000+` to `150,000+` logic events/sec on sample runs).
