# Signals API

Base URL: `https://signals.<your-domain>` (ingest) and
`https://meliora-signals-sink.<account>.workers.dev` (the Worker).

Every response is JSON with the shared error envelope:
`{"error":{"code":"…","message":"…","request_id":"…"}}`.

## Ingest

### `POST /v1/events`

`Authorization: Bearer <SIGNALS_INGEST_TOKENS>`

```json
{
  "app": "desktop",
  "app_version": "1.0.43",
  "device_id": "8b1c…",
  "session_id": "3f2a…",
  "events": [
    { "name": "turn.completed", "at": "2026-11-29T20:00:00Z", "value": 1.2,
      "props": { "model": "fast", "ms": 1840 } }
  ]
}
```

- `events` is required, at most `SIGNALS_MAX_EVENTS` (100).
- `name` must be 1–64 characters of `a-z`, `A-Z`, `0-9`, `.`, `_`, `-`.
- `at` is RFC 3339; missing means now. A malformed timestamp rejects that event,
  not the batch.
- `value` is a number stored as the second double.
- `props` must be valid JSON and at most `SIGNALS_MAX_EVENT_BYTES`; it is stored
  as a string. Send counts and durations, never text from a conversation.

`202`:

```json
{ "accepted": 12, "queued": 12 }
```

`accepted` counts events that became points; invalid events are counted in the
service's `signals_events_rejected_total` and skipped. `429 queue_full` with
`Retry-After: 5` means the buffer is full — the batch was not stored; retry it.

Status codes: `202` accepted, `400` no valid events / too many / malformed body,
`401` missing or wrong token, `429` backpressure.

### `GET /healthz` · `GET /readyz`

`/readyz` checks the sink (Worker health). Ingest without a destination answers
`503`, because accepting points it cannot send is a lie.

### `GET /metrics`

Prometheus text:

```
signals_batches_received_total
signals_events_received_total
signals_events_accepted_total
signals_events_rejected_total
signals_events_sent_total
signals_events_abandoned_total
signals_batches_failed_total
signals_queue_depth
```

`events_abandoned_total > 0` is the one to alert on: those points are gone.

## Sink (Worker)

Both routes require the same signature as the rest of Meliora's internal calls:

```
X-Meliora-Timestamp: <unix seconds>
X-Meliora-Signature: <hex HMAC-SHA256 of "<ts>\nPOST\n<path>\n<sha256 hex of body>">
```

The timestamp must be within 5 minutes. The signature covers the exact body, so
a modified point invalidates the request.

### `POST /ingest`

```json
{
  "points": [
    { "indexes": ["device-1"],
      "blobs": ["desktop", "1.0.43", "turn.completed", "device-1", "session-1", "{\"model\":\"fast\"}"],
      "doubles": [1796232000, 1.2] }
  ]
}
```

At most 250 points per call; at most 20 blobs, 20 doubles and one index per
point; blobs are strings (≤16 KiB each). These are Analytics Engine's own limits:
it drops what is over them without an error, so such points are counted in
`rejected` here. `202 {"accepted":n,"rejected":m}`.

### `POST /jobs`

```json
{ "kind": "signals.digest", "payload": { "scope": "daily", "window": 86400 } }
```

`202 {"queued":1}`. The consumer writes a `digest.produced` point for a
`signals.digest` job and acknowledges everything else.

## Dataset contract

Dataset: `meliora_telemetry`. One row per event:

| Column | Value |
| --- | --- |
| `index1` | `device_id` (or empty) |
| `blob1` | `app` |
| `blob2` | `app_version` |
| `blob3` | `event.name` |
| `blob4` | `device_id` |
| `blob5` | `session_id` |
| `blob6` | `props` JSON string (empty when absent) |
| `double1` | event time, unix seconds |
| `double2` | `event.value` |

Example query — events per day for the last week:

```sql
SELECT toStartOfDay(timestamp) AS day, blob3 AS event, count() AS n
FROM meliora_telemetry
WHERE timestamp > NOW() - INTERVAL '7' DAY
GROUP BY day, event
ORDER BY day DESC, n DESC
```

Adding a blob is a schema change for every query: append to the end, never
insert in the middle.
