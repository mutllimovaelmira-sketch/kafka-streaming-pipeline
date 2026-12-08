### 4. `DESIGN.md`

Layihənin kök qovluğunda `DESIGN.md` faylı yarat:

```markdown
# System Design — Kafka-to-PostgreSQL Streaming Pipeline (`M2026200631`)

## 1. Windowing, Watermark, and Allowed Lateness

- **Tumbling Window (`60s`)**: Events are bucketed into non-overlapping 60-second UTC intervals aligned to minute boundaries (`[window_start, window_end)`).
- **Watermark**: Tracked in UTC as the maximum valid `event_timestamp` observed so far (`max(watermark_ts, ev_dt)`).
- **Allowed Lateness (`30s`)**: An event is accepted into `window_aggregations` when `ev_dt >= watermark_ts - 30s`. Events older than `watermark_ts - 30s` are written to `late_events` with `window_start`, `window_end`, and `watermark_ts` preserved for audit and late-data analysis.

## 2. Schema Normalization and Dead-Letter Queue (`dead_letter_events`)

- Incoming payloads are decoded and parsed as JSON.
- `StreamEvent` validates required fields (`event_id`, `event_timestamp`, `entity_id`, `numeric_value`) and normalizes alternate numeric keys (`temperature_c` or `value` mapped to `numeric_value`) prior to validation.
- Empty payloads, invalid JSON, or schema validation failures do not crash the consumer; they are persisted to `dead_letter_events` along with `raw_payload` and the failure `reason`.

## 3. Fault Tolerance and Exactly-Once / Idempotent Behavior

- **Manual Offset Commits**: `enable_auto_commit=False` ensures Kafka offsets are committed only after `conn.commit()` succeeds in PostgreSQL. If database execution fails, `conn.rollback()` runs and the offset is not committed.
- **Idempotent Upserts**: `window_aggregations` uses `ON CONFLICT (window_start, window_end, entity_id) DO UPDATE` to maintain `event_count`, `sum_value`, and `avg_value` consistently under retries or replays.
- **Windows Stability**: The consumer loop uses `poll(timeout_ms=1000)`, signal handling (`SIGINT`), and a guarded `consumer.close(autocommit=False)` block to avoid `kafka-python` socket/file-descriptor issues on Windows.

## 4. Verification and Throughput

- `verify_and_measure` compares expected window counts computed via `pandas` against `window_aggregations` (`Counts match PostgreSQL: True`) and benchmarks validation, windowing, and lateness logic (`~81,000+` to `150,000+` logic events/sec on sample runs).