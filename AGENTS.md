# Working rules

Commands live in `README.md`. These are the rules a change is checked against.

## Telemetry is best-effort, never invisible

- **Backpressure, not loss.** A full queue answers `429`; a sink failure is
  counted and logged. A code path that drops a point without incrementing a
  counter is a bug, even if the counter seems pedantic.
- **Never invent a retry that cannot end.** Batches retry `SIGNALS_MAX_ATTEMPTS`
  times, then are abandoned. A poison batch must not hold the flusher.
- **The `429` is a promise.** A rejected batch was not stored; a client may retry
  it. Do not answer `202` when the points were not queued.

## No personal data

- **Points are counts, durations and ids.** If a field could contain a prompt, a
  file name, an email or a message, it does not belong in a blob. The privacy
  checker runs before data leaves the desktop; telemetry must not route around
  it.
- **Props are strings, not structured columns.** Do not grow a per-feature
  column set: quoting props in SQL is cheaper than a schema migration across
  every dashboard.

## The dataset contract is append-only

- Blob, double and index positions are public API (the SQL that reads them). Add
  at the end; never reorder. A reorder requires a new dataset name and a
  backfill plan.
- The Worker clamps `indexes`, `blobs` and `doubles` to Analytics Engine's
  limits. Clamping is intentional; rejecting a whole batch for one over-long
  blob is worse.

## Worker and Go agree

- **One signing rule.** `<ts>\nPOST\n<path>\n<sha256(body)>` is shared with
  Inbox; a change must move both, or the split stops verifying each other.
- **No Cloudflare credentials in the Go service.** Bindings live in the Worker.
  A new capability that needs one is a new Worker route, not an API token in an
  environment variable.
- **The Worker is dependency-free runtime code.** Wrangler may be a dev
  dependency; the deployed bundle gets no packages.

## Tests

- Go: validation, mapping (the column order above), backpressure and
  abandoned-batch accounting.
- Worker: signature verification including a tampered body and a stale
  timestamp, clamping, missing bindings, and the job route.
- Neither suite may reach the network. Live verification is the smoke test in
  `docs/OPERATIONS.md`.
