import { test } from "node:test";
import assert from "node:assert/strict";

import worker, { sign, validPoint, verify } from "../src/index.js";

const SECRET = "worker-test-secret";

function fakeEnv(overrides = {}) {
  const points = [];
  const jobs = [];
  return {
    env: {
      SIGNALS_SINK_SECRET: SECRET,
      // As the real one: too much is dropped, and nobody is told.
      ANALYTICS: {
        writeDataPoint: (point) => {
          if ((point.indexes?.length ?? 0) <= 1 && points.length < 250) points.push(point);
        },
      },
      QUEUE: { send: async (job) => jobs.push(job) },
      ...overrides,
    },
    points,
    jobs,
  };
}

async function signedRequest(path, body, secret = SECRET, seconds = Math.floor(Date.now() / 1000)) {
  const headers = {
    "content-type": "application/json",
    "x-meliora-timestamp": String(seconds),
    "x-meliora-signature": await sign(secret, seconds, "POST", path, body),
  };
  return new Request(`https://signals.example.com${path}`, { method: "POST", headers, body });
}

test("a signed batch reaches Analytics Engine", async () => {
  const { env, points } = fakeEnv();
  const body = JSON.stringify({
    points: [
      { indexes: ["device-1"], blobs: ["desktop", "turn.completed"], doubles: [1] },
      { indexes: ["device-1"], blobs: ["desktop", "panel.opened"], doubles: [2] },
    ],
  });
  const response = await worker.fetch(await signedRequest("/ingest", body), env);
  assert.equal(response.status, 202);
  const answer = await response.json();
  assert.equal(answer.accepted, 2);
  assert.equal(points.length, 2);
  assert.equal(points[0].blobs[1], "turn.completed");
});

test("what Analytics Engine would drop is refused, not accepted", async () => {
  const { env, points } = fakeEnv();
  const send = async (list) => {
    const response = await worker.fetch(
      await signedRequest("/ingest", JSON.stringify({ points: list })), env);
    return [response.status, await response.json()];
  };
  const point = { indexes: ["device-1"], blobs: ["desktop"] };
  assert.deepEqual(await send([{ ...point, indexes: ["device-1", "name"] }]), [202, { accepted: 0, rejected: 1 }]);
  assert.equal((await send(Array(251).fill(point)))[0], 413);
  assert.deepEqual(await send(Array(250).fill(point)), [202, { accepted: 250, rejected: 0 }]);
  assert.equal(points.length, 250);
});

test("the heartbeat arrives", async () => {
  const { env, points } = fakeEnv();
  await worker.scheduled({ scheduledTime: Date.now() }, env);
  assert.equal(points.length, 1);
});

test("a bad signature is refused", async () => {
  const { env, points } = fakeEnv();
  const body = JSON.stringify({ points: [{ blobs: ["desktop"] }] });
  const request = await signedRequest("/ingest", body, "wrong-secret");
  const response = await worker.fetch(request, env);
  assert.equal(response.status, 401);
  assert.equal(points.length, 0);
});

test("a stale timestamp is refused", async () => {
  const { env } = fakeEnv();
  const body = JSON.stringify({ points: [{ blobs: ["desktop"] }] });
  const old = Math.floor(Date.now() / 1000) - 3600;
  const request = await signedRequest("/ingest", body, SECRET, old);
  const response = await worker.fetch(request, env);
  assert.equal(response.status, 401);
});

test("the signature covers the body", async () => {
  const { env } = fakeEnv();
  const body = JSON.stringify({ points: [{ blobs: ["desktop"] }] });
  const request = await signedRequest("/ingest", body);
  const tampered = new Request(request.url, {
    method: "POST",
    headers: request.headers,
    body: JSON.stringify({ points: [{ blobs: ["desktop"], doubles: [99] }] }),
  });
  const response = await worker.fetch(tampered, env);
  assert.equal(response.status, 401);
});

test("an invalid point is counted, not written", async () => {
  const { env, points } = fakeEnv();
  const body = JSON.stringify({
    points: [{ blobs: ["desktop"] }, { blobs: [] }, { nonsense: true }],
  });
  const response = await worker.fetch(await signedRequest("/ingest", body), env);
  assert.equal(response.status, 202);
  const answer = await response.json();
  assert.equal(answer.accepted, 1);
  assert.equal(answer.rejected, 2);
  assert.equal(points.length, 1);
});

test("a missing binding is a 503, not a silent drop", async () => {
  const { env } = fakeEnv({ ANALYTICS: undefined });
  const body = JSON.stringify({ points: [{ blobs: ["desktop"] }] });
  const response = await worker.fetch(await signedRequest("/ingest", body), env);
  assert.equal(response.status, 503);
});

test("jobs are enqueued", async () => {
  const { env, jobs } = fakeEnv();
  const body = JSON.stringify({ kind: "signals.digest", payload: { scope: "daily" } });
  const response = await worker.fetch(await signedRequest("/jobs", body), env);
  assert.equal(response.status, 202);
  assert.equal(jobs.length, 1);
  assert.equal(jobs[0].kind, "signals.digest");
});

test("health is public and says nothing else", async () => {
  const { env } = fakeEnv();
  const response = await worker.fetch(new Request("https://signals.example.com/healthz"), env);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { status: "ok", service: "meliora-signals-sink" });
});

test("point validation mirrors the Go service", () => {
  assert.equal(validPoint({ blobs: ["a"] }), true);
  assert.equal(validPoint({ blobs: [] }), false);
  assert.equal(validPoint({}), false);
  assert.equal(validPoint({ blobs: new Array(21).fill("a") }), false);
  assert.equal(validPoint({ blobs: ["a"], doubles: new Array(21).fill(1) }), false);
});

test("verify rejects a request with no secret configured", async () => {
  const { env } = fakeEnv({ SIGNALS_SINK_SECRET: undefined });
  const body = "{}";
  const request = await signedRequest("/ingest", body);
  const result = await verify(request, env, body);
  assert.equal(result.ok, false);
  assert.equal(result.response.status, 503);
});
