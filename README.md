# Meliora Signals

Telemetry ingest and background jobs, split from the authority: a small Go
service that validates and batches points, and a Cloudflare Worker that writes
them to Analytics Engine and enqueues jobs. The tightest free-tier quota in the
plan lives here — Queues' 10k operations/day — which is why batching is a design
constraint, not an optimisation.

```
Go 1.27 (no dependencies) · Cloudflare Worker (no runtime dependencies)
```

---

## What it is responsible for

| Owns | Implementation | Free tier |
| --- | --- | --- |
| Ingest, validation and batching of telemetry | Go service, `/v1/events` | Cloud Run requests only |
| Writing points | Worker `/ingest` → `ANALYTICS.writeDataPoint` | 100k points/day |
| Background jobs (digests, fan-out) | Worker `/jobs` → `QUEUE.send` | 10k ops/day |
| Daily heartbeat | Worker cron `17 3 * * *` | one point/day |
| Retry, backpressure, counters | Go `internal/ingest` + `/metrics` | — |

**Not** its job: reading telemetry (Analytics Engine's SQL API is the read path,
used by Grafana or `wrangler`), deciding what to do with a digest (the queue
consumer is the seam where that is added), or being a backup for the
authority's `telemetry_events` table. Points are ephemeral analytics, not
records.

## How it functions

```
Desktop ──POST /v1/events──▶ Meliora Signals (Go) ──signed batch──▶ Worker
                                                                    ├─▶ Analytics Engine
                                                                    └─▶ Queues ──▶ consumer
```

1. An app posts a batch with its ingest token. Unknown fields are ignored, so a
   newer client is not a 400.
2. Each event becomes one Analytics Engine point:
   - **indexes:** `[device_id]` (Analytics Engine takes one)
   - **blobs:** `[app, app_version, event.name, device_id, session_id, props JSON]`
   - **doubles:** `[unix seconds of event.at, event.value]`
   That order is the contract; the SQL that reads the dataset depends on it, and
   it is documented in [`docs/API.md`](docs/API.md).
3. Valid points are queued in a bounded buffer. A full buffer answers `429` with
   `Retry-After` — backpressure instead of silent loss.
4. The flusher sends batches of 50 (or every 2 s) to the Worker, signed with
   `SIGNALS_SINK_SECRET`. A 5xx or a network error is retried with exponential
   backoff; a 4xx is final, because the batch is wrong. A batch that fails every
   attempt is counted as abandoned and logged, never retried forever.
5. The Worker verifies the signature, clamps points to Analytics Engine's limits
   and writes them. Missing bindings answer `503`: a Worker that accepts a batch
   it cannot store is worse than one that refuses it.
6. Jobs go through the same signature to `/jobs`, which is the only place
   `QUEUE` can be written from. The queue consumer acknowledges every message;
   an unknown job kind is dropped deliberately.

## Quick start

```bash
cd "MelioraSignals [microservice]"

# The Go service, with the log sink (nothing is stored, batching is visible)
SIGNALS_SINK=log SIGNALS_INGEST_TOKENS=dev-token go run .
```

```bash
curl -s localhost:8080/healthz
curl -s localhost:8080/metrics
curl -s -X POST localhost:8080/v1/events \
  -H 'Authorization: Bearer dev-token' -H 'Content-Type: application/json' \
  -d '{"app":"desktop","app_version":"1.0.43","device_id":"dev-1",
       "events":[{"name":"turn.completed","value":1.2,"props":{"model":"fast"}}]}'
```

The Worker alone (bindings are local Miniflare emulation):

```bash
cd worker
npm install
npm test                  # node:test, no build step
npx wrangler dev          # local Worker on 8787
```

## Configuration

Go service — full list in [`.env.example`](.env.example):

| Variable | Default | Meaning |
| --- | --- | --- |
| `SIGNALS_INGEST_TOKENS` | — | comma-separated bearer tokens apps ingest with; required outside development |
| `SIGNALS_SINK` | `worker` | `worker` or `log` (development only) |
| `SIGNALS_SINK_URL` | — | the Worker's `/ingest` URL, `https://` only |
| `SIGNALS_SINK_SECRET` | — | HMAC secret shared with the Worker |
| `SIGNALS_QUEUE_SIZE` | `5000` | buffer ceiling; full means `429` |
| `SIGNALS_BATCH_SIZE` | `50` | points per signed call |
| `SIGNALS_FLUSH_INTERVAL` | `2s` | maximum delay before flushing |
| `SIGNALS_MAX_EVENTS` | `100` | events per HTTP request |
| `SIGNALS_MAX_EVENT_BYTES` | `16384` | props ceiling per event |
| `SIGNALS_MAX_ATTEMPTS` | `5` | sink attempts per batch |
| `SIGNALS_REQUEST_TIMEOUT` | `10s` | one sink call |
| `PORT` / `HOST` | `8080` / `0.0.0.0` | listen address |
| `ENV` / `LOG_LEVEL` | `development` / `info` | boot checks and logs |

Worker — `worker/wrangler.jsonc`:

| Binding | Kind | Name |
| --- | --- | --- |
| `ANALYTICS` | Analytics Engine dataset | `meliora_telemetry` |
| `QUEUE` | Queues producer + consumer | `meliora-jobs` |
| `SIGNALS_SINK_SECRET` | secret | set with `wrangler secret put` |

## Deployment

### The Worker first

```bash
cd worker
npm install
npx wrangler queues create meliora-jobs        # once
npx wrangler secret put SIGNALS_SINK_SECRET    # paste the same value the Go service uses
npx wrangler deploy
```

`wrangler deploy` prints the Worker URL. `wrangler tail` streams its logs.

### The Go service

```bash
gcloud builds submit --tag REGION-docker.pkg.dev/PROJECT/meliora/signals:v1 \
  "MelioraSignals [microservice]"

gcloud run deploy meliora-signals \
  --image REGION-docker.pkg.dev/PROJECT/meliora/signals:v1 \
  --region REGION \
  --set-env-vars SIGNALS_SINK=worker,SIGNALS_SINK_URL=https://meliora-signals-sink.ACCOUNT.workers.dev/ingest,ENV=production \
  --set-secrets SIGNALS_SINK_SECRET=signals-sink:latest,SIGNALS_INGEST_TOKENS=signals-ingest-tokens:latest \
  --min-instances 0 --max-instances 3 --concurrency 40
```

### How **not** to deploy

- **Do not deploy with `SIGNALS_SINK=log`.** It accepts points and stores
  nothing; the boot log warns for exactly this reason.
- **Do not expose `/v1/events` without tokens.** Outside development the process
  refuses to start without `SIGNALS_INGEST_TOKENS`.
- **Do not share an ingest token between the desktop and a public website.** A
  token in a browser bundle is a token anyone can spend your quota with. The
  desktop keeps its token in the keychain; a website should get its own token
  and its own rate limit.
- **Do not increase `SIGNALS_BATCH_SIZE` to "save requests" without checking
  Queues.** Points are cheap; queue operations are the 10k/day ceiling. A batch
  is one Worker request either way; the queue is only written for jobs.
- **Do not add an Analytics Engine binding to the Go service.** Bindings only
  exist inside Workers; the split is what keeps Cloudflare credentials out of a
  container.
- **Do not put queued job bodies behind a retry loop that never ends.** The
  consumer has `max_retries: 3`; a poison message must reach the dead-letter
  path, not the front of the queue forever.
- **Do not send personal data here.** Telemetry is counts, durations and ids; a
  prompt, an email or a file name does not belong in a data point. The privacy
  checker exists upstream for a reason.

## Development

```bash
make test        # go test ./...
make worker-test # node --test worker/
make check       # gofmt, go vet, both test suites
npm --prefix worker install   # once, for wrangler
```

The Go tests cover validation, mapping, tokens, batching, backpressure and
abandoned-batch accounting. The Worker tests cover signature verification
(including a tampered body and a stale timestamp), point clamping, missing
bindings and job enqueueing.

## Quotas, honestly

| Resource | Free | What uses it |
| --- | --- | --- |
| Analytics Engine points | 100k/day | one per event |
| Queues operations | 10k/day | one per job produced, one per batch consumed |
| Worker requests | 100k/day | one per Go batch (50 points) |
| Cloud Run requests | 2M/month | one per app POST |

At 50 points per Worker call, a million points a day is 20k Worker requests —
still in the free tier but far past the points ceiling. The point count is the
first limit here, not the request count.
