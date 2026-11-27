"""Distributed Webhook Dispatcher Engine.

FastAPI ingestion API + SQLite-backed durable queue + asyncio background worker
with exponential backoff retries and per-destination-domain token-bucket rate limiting.
Run as a SINGLE process (the worker and the rate limiter live in-process).
"""
import asyncio
import ipaddress
import json
import logging
import os
import sqlite3
import socket
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, Field

# ----------------------------------------------------------------- config
DB_PATH = os.getenv("DB_PATH", "webhooks.db")
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))          # retries after the first attempt
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "5"))  # seconds per delivery attempt
DOMAIN_RATE = float(os.getenv("DOMAIN_RATE_PER_SEC", "2"))  # tokens/sec per destination host
DOMAIN_BURST = float(os.getenv("DOMAIN_BURST", "5"))        # bucket capacity per host
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "20"))
ALLOW_PRIVATE_HOSTS = os.getenv("ALLOW_PRIVATE_HOSTS", "false").lower() == "true"

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("dispatcher")


def jlog(event: str, **fields):
    """Structured (JSON) log line."""
    log.info(json.dumps({"event": event, "ts": datetime.now(timezone.utc).isoformat(), **fields}))


# --------------------------------------------------------------- database
db = sqlite3.connect(DB_PATH, check_same_thread=False, isolation_level=None)
db.row_factory = sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")
db.executescript(
    """
    CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL,
        destination_url TEXT NOT NULL,
        payload TEXT NOT NULL,
        status TEXT NOT NULL,              -- queued | delivering | retrying | delivered | failed
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at REAL NOT NULL,
        last_status_code INTEGER,
        last_error TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL
    );
    CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idem ON jobs(event_id, destination_url);
    CREATE INDEX IF NOT EXISTS idx_jobs_due ON jobs(status, next_attempt_at);
    CREATE TABLE IF NOT EXISTS delivery_attempts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL,
        attempt_no INTEGER NOT NULL,
        status TEXT NOT NULL,              -- success | retrying | failed
        response_code INTEGER,
        error TEXT,
        duration_ms INTEGER,
        created_at REAL NOT NULL
    );
    """
)


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat() if ts else None


def job_view(r: sqlite3.Row) -> dict:
    return {
        "jobId": r["id"],
        "eventId": r["event_id"],
        "destinationUrl": r["destination_url"],
        "status": r["status"],
        "attempts": r["attempts"],
        "lastStatusCode": r["last_status_code"],
        "lastError": r["last_error"],
        "nextAttemptAt": iso(r["next_attempt_at"]) if r["status"] in ("queued", "retrying") else None,
        "createdAt": iso(r["created_at"]),
        "updatedAt": iso(r["updated_at"]),
    }


# ----------------------------------------------------------- rate limiter
class TokenBucket:
    """Per-key token bucket. take() returns 0 if a token was consumed, else seconds to wait."""

    def __init__(self, rate: float, burst: float):
        self.rate, self.burst = rate, burst
        self.state: dict[str, tuple[float, float]] = {}

    def take(self, key: str) -> float:
        now = time.monotonic()
        tokens, last = self.state.get(key, (self.burst, now))
        tokens = min(self.burst, tokens + (now - last) * self.rate)
        if tokens >= 1:
            self.state[key] = (tokens - 1, now)
            return 0.0
        self.state[key] = (tokens, now)
        return (1 - tokens) / self.rate


limiter = TokenBucket(DOMAIN_RATE, DOMAIN_BURST)


# ----------------------------------------------------------------- worker
async def deliver(client: httpx.AsyncClient, row: sqlite3.Row):
    job_id, url = row["id"], row["destination_url"]
    attempt = row["attempts"] + 1
    code, err, retry_after = None, None, None
    start = time.monotonic()
    try:
        resp = await client.post(
            url,
            content=row["payload"],
            headers={
                "Content-Type": "application/json",
                "User-Agent": "WebhookDispatcher/1.0",
                "X-Webhook-Event-Id": row["event_id"],
                "X-Webhook-Attempt": str(attempt),
            },
        )
        code = resp.status_code
        if code == 429:
            try:
                retry_after = min(float(resp.headers.get("retry-after", "")), 60)
            except ValueError:
                pass
    except httpx.TimeoutException:
        err = "timeout"
    except httpx.HTTPError as e:
        err = f"{type(e).__name__}: {e}"
    except Exception as e:  # never leave a job stuck in 'delivering'
        err = f"unexpected {type(e).__name__}: {e}"
    ms = int((time.monotonic() - start) * 1000)
    now = time.time()

    if code is not None and 200 <= code < 300:
        status, next_at = "delivered", now
        att_status = "success"
    elif code is not None and code < 500 and code != 429:
        status, next_at = "failed", now  # permanent client error, retrying won't help
        att_status = "failed"
        err = err or f"non-retryable status {code}"
    elif attempt <= MAX_RETRIES:
        delay = max(2 ** attempt, retry_after or 0)  # 2s, 4s, 8s
        status, next_at = "retrying", now + delay
        att_status = "retrying"
        err = err or f"retryable status {code}"
    else:
        status, next_at = "failed", now
        att_status = "failed"
        err = err or f"retries exhausted (last status {code})"

    db.execute(
        "INSERT INTO delivery_attempts(job_id,attempt_no,status,response_code,error,duration_ms,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (job_id, attempt, att_status, code, err, ms, now),
    )
    db.execute(
        "UPDATE jobs SET status=?,attempts=?,next_attempt_at=?,last_status_code=?,last_error=?,updated_at=? WHERE id=?",
        (status, attempt, next_at, code, err, now, job_id),
    )
    jlog("delivery_attempt", jobId=job_id, attempt=attempt, status=att_status,
         responseCode=code, error=err, durationMs=ms, url=url,
         nextAttemptInSec=round(next_at - now, 1) if status == "retrying" else None)


async def worker_loop():
    inflight: set[asyncio.Task] = set()
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, follow_redirects=False) as client:
        while True:
            try:
                rows = db.execute(
                    "SELECT * FROM jobs WHERE status IN ('queued','retrying') AND next_attempt_at<=? "
                    "ORDER BY next_attempt_at LIMIT 100",
                    (time.time(),),
                ).fetchall()
                for r in rows:
                    if len(inflight) >= MAX_CONCURRENCY:
                        break
                    host = urlparse(r["destination_url"]).hostname or ""
                    if limiter.take(host) > 0:
                        continue  # domain throttled: leave job queued, try next tick
                    db.execute("UPDATE jobs SET status='delivering',updated_at=? WHERE id=?",
                               (time.time(), r["id"]))
                    t = asyncio.create_task(deliver(client, r))
                    inflight.add(t)
                    t.add_done_callback(inflight.discard)
            except Exception as e:
                jlog("worker_error", error=str(e))
            await asyncio.sleep(0.25)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Crash recovery: anything mid-delivery when we died gets retried.
    db.execute("UPDATE jobs SET status='retrying',next_attempt_at=? WHERE status='delivering'", (time.time(),))
    task = asyncio.create_task(worker_loop())
    yield
    task.cancel()


app = FastAPI(title="Distributed Webhook Dispatcher", lifespan=lifespan)


# -------------------------------------------------------------------- API
class DispatchRequest(BaseModel):
    destinationUrl: str = Field(min_length=1, max_length=2048)
    eventId: str = Field(min_length=1, max_length=200)
    payload: dict


async def validate_destination(url: str):
    p = urlparse(url)
    if p.scheme not in ("http", "https") or not p.hostname:
        raise HTTPException(422, "destinationUrl must be a valid http(s) URL")
    if ALLOW_PRIVATE_HOSTS:
        return
    try:  # basic SSRF protection: refuse private/loopback/link-local targets
        infos = await asyncio.get_running_loop().getaddrinfo(p.hostname, p.port or 443)
    except socket.gaierror:
        raise HTTPException(422, "destinationUrl host could not be resolved")
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved:
            raise HTTPException(422, "destinationUrl resolves to a non-public address")


@app.post("/api/webhooks/dispatch", status_code=202)
async def dispatch(req: DispatchRequest):
    await validate_destination(req.destinationUrl)
    now = time.time()
    job_id = f"job_{uuid.uuid4().hex[:16]}"
    try:
        db.execute(
            "INSERT INTO jobs(id,event_id,destination_url,payload,status,attempts,next_attempt_at,created_at,updated_at) "
            "VALUES(?,?,?,?, 'queued',0,?,?,?)",
            (job_id, req.eventId, req.destinationUrl, json.dumps(req.payload), now, now, now),
        )
    except sqlite3.IntegrityError:  # idempotency: same eventId + destination already accepted
        row = db.execute("SELECT * FROM jobs WHERE event_id=? AND destination_url=?",
                         (req.eventId, req.destinationUrl)).fetchone()
        return {"status": row["status"], "jobId": row["id"], "duplicate": True}
    jlog("job_queued", jobId=job_id, eventId=req.eventId, url=req.destinationUrl)
    return {"status": "queued", "jobId": job_id}


@app.get("/api/webhooks/jobs/{job_id}")
def get_job(job_id: str):
    row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not row:
        raise HTTPException(404, "job not found")
    attempts = db.execute("SELECT * FROM delivery_attempts WHERE job_id=? ORDER BY attempt_no", (job_id,)).fetchall()
    return {**job_view(row), "deliveryAttempts": [
        {"attempt": a["attempt_no"], "status": a["status"], "responseCode": a["response_code"],
         "error": a["error"], "durationMs": a["duration_ms"], "at": iso(a["created_at"])}
        for a in attempts]}


@app.get("/api/webhooks/jobs")
def list_jobs(limit: int = Query(20, ge=1, le=100)):
    rows = db.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
    return [job_view(r) for r in rows]


@app.get("/health")
def health():
    return {"ok": True}


# ----------------------------------------------------- built-in mock receiver
_mock_hits: dict[str, int] = {}


@app.post("/mock/receiver")
async def mock_receiver(request: Request, mode: str = "ok", fail_first: int = 2, delay: float = 10):
    """Test target. mode=ok | flaky (5xx for the first `fail_first` hits per eventId) |
    ratelimit (429 w/ Retry-After for first `fail_first` hits) | slow (sleeps `delay`s) | fail (always 500) | bad (400)."""
    event_id = request.headers.get("x-webhook-event-id", "unknown")
    _mock_hits[event_id] = _mock_hits.get(event_id, 0) + 1
    n = _mock_hits[event_id]
    if mode == "fail":
        raise HTTPException(500, "mock failure")
    if mode == "bad":
        raise HTTPException(400, "mock bad request")
    if mode == "flaky" and n <= fail_first:
        raise HTTPException(503, f"mock flaky failure #{n}")
    if mode == "ratelimit" and n <= fail_first:
        raise HTTPException(429, "mock rate limited", headers={"Retry-After": "1"})
    if mode == "slow":
        await asyncio.sleep(delay)
    return {"received": True, "hit": n}
