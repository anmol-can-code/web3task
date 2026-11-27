# Distributed Webhook Dispatcher

Accepts events over HTTP, queues them durably, and delivers them to third-party URLs in the
background with exponential-backoff retries and per-domain rate limiting.

**Live URL:** https://web3task-swvg.onrender.com
**Interactive API docs (try endpoints in the browser):** https://web3task-swvg.onrender.com/docs
**Health check:** https://web3task-swvg.onrender.com/health

## Quick test (30 seconds)

```bash
BASE=https://web3task-swvg.onrender.com

# 1. Submit a job whose target fails twice, then succeeds
curl -i -X POST $BASE/api/webhooks/dispatch -H "Content-Type: application/json" -d '{
  "destinationUrl": "'$BASE'/mock/receiver?mode=flaky&fail_first=2",
  "eventId": "demo_1",
  "payload": {"event": "user.signup", "userId": "usr_999"}
}'
# -> 202 {"status":"queued","jobId":"job_..."}

# 2. ~10 seconds later, view the result and attempt log
curl $BASE/api/webhooks/jobs/<jobId>
# -> "status":"delivered", 3 attempts: 503, 503, 200 (backoff 2s then 4s)
```
## Verified on the live deployment
- `POST /dispatch` returns 202 in milliseconds even when the target takes 10s (`mode=slow`).
- Flaky target: 2 failures then success, delivered on attempt 3 with 2s/4s backoff.
- Always-failing target: marked `failed` after 4 attempts (1 try + 3 retries).
- 400 from the target is treated as permanent and not retried.
- Invalid input returns 422; re-sending the same `eventId` returns the existing job (idempotent).
- Rate limiting: a burst to one host is paced (burst of 5, then ~2/sec).

## Run locally

```bash
pip install -r requirements.txt
ALLOW_PRIVATE_HOSTS=true uvicorn main:app --port 8000
```
`ALLOW_PRIVATE_HOSTS=true` is only needed to let the dispatcher call `localhost` (the built-in mock receiver).
It is off by default (SSRF protection).

## Test the endpoints

Set `BASE=https://YOUR-APP.onrender.com` (or `http://localhost:8000`).

**1. Happy path**
```bash
curl -i -X POST $BASE/api/webhooks/dispatch -H "Content-Type: application/json" -d '{
  "destinationUrl": "'$BASE'/mock/receiver?mode=ok",
  "eventId": "evt_123456",
  "payload": { "event": "user.signup", "userId": "usr_999" }
}'
# -> 202 {"status":"queued","jobId":"job_..."}
```

**2. Retries with backoff** (target returns 503 twice, then 200 -> delivered on attempt 3)
```bash
curl -X POST $BASE/api/webhooks/dispatch -H "Content-Type: application/json" -d '{
  "destinationUrl": "'$BASE'/mock/receiver?mode=flaky&fail_first=2",
  "eventId": "evt_flaky_1", "payload": {"event":"order.paid"}}'
```

**3. Non-blocking** (target sleeps 10s; the POST still returns 202 in milliseconds)
```bash
curl -w "\n%{time_total}s\n" -X POST $BASE/api/webhooks/dispatch -H "Content-Type: application/json" -d '{
  "destinationUrl": "'$BASE'/mock/receiver?mode=slow&delay=10",
  "eventId": "evt_slow_1", "payload": {"x":1}}'
```

**4. Other mock modes:** `mode=fail` (always 500, ends `failed` after 4 attempts), `mode=ratelimit` (429 + Retry-After), `mode=bad` (400, not retried).

**5. Inspect delivery status / attempt log**
```bash
curl $BASE/api/webhooks/jobs/<jobId>     # job + every delivery attempt
curl $BASE/api/webhooks/jobs?limit=20    # recent jobs
```

**6. Validation** -> `422`
```bash
curl -i -X POST $BASE/api/webhooks/dispatch -H "Content-Type: application/json" -d '{"destinationUrl":"ftp://x","eventId":"","payload":{}}'
```

**7. Rate limiting:** fire 30 distinct eventIds at the same destination host; deliveries are paced
(burst of 5, then ~2/sec) rather than sent all at once. Watch the logs or `/api/webhooks/jobs`.

## Architecture

```
client -> POST /dispatch -> validate -> INSERT job (SQLite) -> 202 {jobId}
                                              |
              asyncio worker loop (every 250ms) polls due jobs
                 -> per-domain token bucket (throttled? leave queued)
                 -> httpx POST to destinationUrl (5s timeout)
                 -> success / retry (2s,4s,8s) / permanent fail -> log attempt row
```

- **Background execution:** a single asyncio worker task started in FastAPI's lifespan. The request
  handler only validates and writes a row, so latency is independent of the downstream server.
  Up to 20 deliveries run concurrently.
- **State persistence:** SQLite (WAL mode). `jobs` holds state + `next_attempt_at`; `delivery_attempts`
  is the audit log (status, response code, error, duration, attempt number). The queue survives restarts;
  on boot, jobs stuck in `delivering` are reset to `retrying`.
- **Retries:** 5xx, 429 and timeouts/network errors are retried up to 3 times (4 attempts total) after
  2s, 4s, 8s. `Retry-After` on a 429 is honored (capped at 60s). Other 4xx are permanent failures.
  Retries are scheduled via `next_attempt_at` in the DB, not `sleep()`, so no worker slot is blocked while waiting.
- **Rate limiting:** token bucket per destination hostname (default burst 5, refill 2/sec, configurable).
  A throttled job is simply left in the queue and picked up on a later tick; it does not consume an attempt.
- **Idempotency:** unique `(eventId, destinationUrl)`; resubmitting returns the existing job with `duplicate: true`.
- **Security:** only http(s) URLs; hostnames resolving to private/loopback/link-local IPs are rejected (SSRF).
- **Observability:** JSON structured log line per queue/attempt event.

### Trade-offs / what I'd do next
- Single process by design (in-memory rate limiter, in-process worker). To scale horizontally: Postgres with
  `SELECT ... FOR UPDATE SKIP LOCKED` (or Redis/SQS) for the queue and a Redis-backed token bucket.
- Render's free tier has an ephemeral disk, so SQLite data resets on redeploy (fine for this exercise;
  use Postgres for real durability). Free instances also sleep when idle: hit `/health` first to wake it.
- Add HMAC signing of payloads, a dead-letter replay endpoint, and jitter on the backoff.

## Config (env vars)
`MAX_RETRIES=3`, `REQUEST_TIMEOUT=5`, `DOMAIN_RATE_PER_SEC=2`, `DOMAIN_BURST=5`, `MAX_CONCURRENCY=20`,
`ALLOW_PRIVATE_HOSTS=false`, `DB_PATH=webhooks.db`

## Deploy (Render)
Push to GitHub -> Render -> New Web Service -> select repo (`render.yaml` is picked up automatically), or set
build `pip install -r requirements.txt` and start `uvicorn main:app --host 0.0.0.0 --port $PORT`.
Keep it to **one instance**.
