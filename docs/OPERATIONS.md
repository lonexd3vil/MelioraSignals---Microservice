# Signals operations

## Two processes, one pipeline

| Piece | Runs on | Fails how |
| --- | --- | --- |
| Go ingest | Cloud Run, scale to zero | `503` on `/readyz` if the Worker is not answering; `429` when the buffer is full |
| Worker | Cloudflare edge | `503` when a binding is missing; `401` when the signature or timestamp is wrong |

The Go service deliberately holds no Cloudflare credentials. Rotating one side
without the other is the most common breakage: `SIGNALS_SINK_SECRET` must match
the Worker's secret exactly.

## Free-tier arithmetic

| Resource | Free | One event costs | One job costs |
| --- | --- | --- | --- |
| Analytics Engine points | 100k/day | 1 point | — |
| Queues operations | 10k/day | — | 1 write + 1 read per batch |
| Worker requests | 100k/day | 1 per 50 events (batch) | 1 per job |
| Cloud Run requests | 2M/month | 1 per app POST | — |

A digest job's queue read is per batch of up to 10 messages, so 10k ops/day is
about 5k jobs in the worst case (one write and one read each).

## Failure modes

| Symptom | Meaning | Action |
| --- | --- | --- |
| `signals_events_abandoned_total` rising | the Worker refused batches | `wrangler tail` the Worker; check the secret and the bindings |
| `signals_queue_depth` near `SIGNALS_QUEUE_SIZE` | sink slower than ingest | check Worker errors; the `429` is protecting memory |
| `/readyz` 503 | Worker health failed | open `https://…/healthz` directly; check `SIGNALS_SINK_URL` ends in `/ingest` |
| Worker `401` for every batch | secret mismatch or clock drift | compare the secrets; the skew window is 5 minutes |
| Worker `503` "binding is missing" | `wrangler.jsonc` changed without a deploy, or the queue was never created | `npx wrangler queues create meliora-jobs`, then deploy |
| Points written but queries see nothing | the dataset name changed | the dataset is `meliora_telemetry`; a second deploy with a new name starts empty |
| Duplicates | a client retried a `429` batch that had partly landed | acceptable: analytics counts tolerate it; the alternative is loss |

## Rotating the sink secret

1. `npx wrangler secret put SIGNALS_SINK_SECRET` with the new value.
2. Update `SIGNALS_SINK_SECRET` on Cloud Run in the same window. The Go service
   signs with one secret; there is no previous-secret window here because the
   Worker is the only verifier and the deploy is atomic.
3. Watch `signals_batches_failed_total` for a minute after.

Rotating ingest tokens: add the new token to `SIGNALS_INGEST_TOKENS` (comma
separated), roll clients, remove the old token, deploy.

## Pausing telemetry

Remove the ingest tokens and deploy: every call becomes `401`, and clients that
treat telemetry as best-effort just stop sending. Do not scale the service to
zero to "pause" it — the cold start on resume is not the problem; the `401` is
clearer.

## Cost guard

The one setting that can surprise you is `SIGNALS_BATCH_SIZE`: smaller batches
mean more Worker requests, not more points. The points are the quota. If the
point count is the problem, reduce what clients send, not the batch size.

## Reading the data

Cloudflare's Analytics Engine SQL API is the read path:

```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT/analytics_engine/sql" \
  -H "Authorization: Bearer $CF_API_TOKEN" \
  -d "SELECT blob3 AS event, count() FROM meliora_telemetry GROUP BY event ORDER BY 2 DESC LIMIT 20"
```

The token needs "Account Analytics: Read". That is the only place telemetry is
queried; this service does not expose a read API.
