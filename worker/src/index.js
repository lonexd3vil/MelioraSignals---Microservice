/**
 * Meliora Signals sink.
 *
 * The Go ingest service batches telemetry and signs it; this Worker is the only
 * thing that holds an Analytics Engine binding. It also owns the queue producer,
 * because Queues can only be written from a Worker.
 *
 * Routes:
 *   GET  /healthz   liveness
 *   POST /ingest    signed batch of points  → ANALYTICS.writeDataPoint
 *   POST /jobs      signed job              → QUEUE.send
 *
 * Cron: a daily heartbeat point, so a silent pipeline is visible as a gap
 * rather than as an assumption.
 */

// Analytics Engine takes 250 points from one call of a Worker, and one index per
// point. It drops anything over that without an error, so it is refused here.
const MAX_POINTS = 250;
const MAX_BLOBS = 20;
const MAX_DOUBLES = 20;
const MAX_INDEXES = 1;
const MAX_SKEW_SECONDS = 300;
const TIMESTAMP_HEADER = "x-meliora-timestamp";
const SIGNATURE_HEADER = "x-meliora-signature";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === "GET" && url.pathname === "/healthz") {
      return json(200, { status: "ok", service: "meliora-signals-sink" });
    }
    if (request.method === "POST" && url.pathname === "/ingest") {
      return ingest(request, env);
    }
    if (request.method === "POST" && url.pathname === "/jobs") {
      return enqueue(request, env);
    }
    return json(404, { error: { code: "not_found", message: "no such route" } });
  },

  async scheduled(event, env) {
    // A daily point with no doubles is enough to tell "no telemetry" from
    // "telemetry pipeline is broken".
    env.ANALYTICS.writeDataPoint({
      indexes: ["signals"],
      blobs: ["signals-sink", "cron", "heartbeat", new Date(event.scheduledTime).toISOString()],
      doubles: [1],
    });
  },

  async queue(batch, env) {
    // Consumers exist so a produced job is not swallowed by a queue with no
    // reader. The real work (digests, fan-out) is added per job kind; an
    // unknown kind is acknowledged, not retried forever.
    for (const message of batch.messages) {
      const body = message.body ?? {};
      if (body.kind === "signals.digest") {
        env.ANALYTICS.writeDataPoint({
          indexes: ["signals"],
          blobs: ["signals-sink", "digest", "produced", String(body.scope ?? "daily")],
          doubles: [1, Number(body.window ?? 0)],
        });
      }
      message.ack();
    }
  },
};

async function ingest(request, env) {
  const raw = await request.text();
  const verified = await verify(request, env, raw);
  if (!verified.ok) return verified.response;

  let body;
  try {
    body = JSON.parse(raw);
  } catch {
    return errorResponse(400, "bad_request", "the body is not valid JSON");
  }
  const points = Array.isArray(body.points) ? body.points : [];
  if (points.length === 0) return errorResponse(400, "bad_request", "points is required");
  if (points.length > MAX_POINTS) {
    return errorResponse(413, "payload_too_large", `at most ${MAX_POINTS} points per batch`);
  }
  if (!env.ANALYTICS || typeof env.ANALYTICS.writeDataPoint !== "function") {
    // A missing binding is a deployment mistake. Saying so is better than
    // accepting the batch and dropping it.
    return errorResponse(503, "unavailable", "the Analytics Engine binding is missing");
  }

  let accepted = 0;
  let rejected = 0;
  for (const point of points) {
    if (!validPoint(point)) {
      rejected += 1;
      continue;
    }
    env.ANALYTICS.writeDataPoint({
      indexes: clampList(point.indexes, MAX_INDEXES).map((value) => String(value)),
      blobs: clampList(point.blobs, MAX_BLOBS).map((value) => String(value)),
      doubles: clampList(point.doubles, MAX_DOUBLES).map(Number),
    });
    accepted += 1;
  }
  return json(202, { accepted, rejected });
}

async function enqueue(request, env) {
  const raw = await request.text();
  const verified = await verify(request, env, raw);
  if (!verified.ok) return verified.response;

  let body;
  try {
    body = JSON.parse(raw);
  } catch {
    return errorResponse(400, "bad_request", "the body is not valid JSON");
  }
  if (!body.kind || typeof body.kind !== "string") {
    return errorResponse(400, "bad_request", "kind is required");
  }
  if (!env.QUEUE || typeof env.QUEUE.send !== "function") {
    return errorResponse(503, "unavailable", "the queue binding is missing");
  }
  await env.QUEUE.send({ kind: body.kind, payload: body.payload ?? {}, at: Date.now() });
  return json(202, { queued: 1 });
}

/**
 * Verifies the shared HMAC. The canonical string is the same one the Go
 * services use, so one helper could sign for all of them:
 *   <unix seconds>\nPOST\n<path>\n<sha256 hex of body>
 */
export async function verify(request, env, rawBody) {
  const secret = env.SIGNALS_SINK_SECRET;
  if (!secret) {
    return {
      ok: false,
      response: errorResponse(503, "unavailable", "SIGNALS_SINK_SECRET is not configured"),
    };
  }
  const timestamp = request.headers.get(TIMESTAMP_HEADER) ?? "";
  const signature = request.headers.get(SIGNATURE_HEADER) ?? "";
  if (!timestamp || !signature) {
    return { ok: false, response: errorResponse(401, "unauthorized", "a signed request is required") };
  }
  const seconds = Number(timestamp);
  if (!Number.isFinite(seconds) || Math.abs(Date.now() / 1000 - seconds) > MAX_SKEW_SECONDS) {
    return { ok: false, response: errorResponse(401, "unauthorized", "the request timestamp is stale") };
  }

  const expected = await sign(secret, seconds, request.method, new URL(request.url).pathname, rawBody);
  if (!constantTimeEqual(expected, signature.toLowerCase())) {
    return { ok: false, response: errorResponse(401, "unauthorized", "the request signature is not valid") };
  }
  return { ok: true };
}

export async function sign(secret, seconds, method, path, body) {
  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(body));
  const canonical = `${seconds}\n${method.toUpperCase()}\n${path}\n${hex(digest)}`;
  const signature = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(canonical));
  return hex(signature);
}

function hex(buffer) {
  return [...new Uint8Array(buffer)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}

function constantTimeEqual(a, b) {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i += 1) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

export function validPoint(point) {
  if (!point || typeof point !== "object") return false;
  if (!Array.isArray(point.blobs) || point.blobs.length === 0) return false;
  if (point.blobs.length > MAX_BLOBS) return false;
  if (Array.isArray(point.doubles) && point.doubles.length > MAX_DOUBLES) return false;
  if (Array.isArray(point.indexes) && point.indexes.length > MAX_INDEXES) return false;
  return point.blobs.every((blob) => typeof blob === "string" && blob.length <= 16 * 1024);
}

function clampList(value, limit) {
  return Array.isArray(value) ? value.slice(0, limit) : [];
}

function json(status, payload) {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
  });
}

function errorResponse(status, code, message) {
  return json(status, { error: { code, message } });
}
