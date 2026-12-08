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
