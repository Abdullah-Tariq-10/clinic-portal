"""
Community Clinic Triage Portal — main.py
=========================================
Single FastAPI monolith. No serverless functions, no external services,
no paid APIs. Designed to run as one process on a persistent low-tier VM
(e.g. Oracle Cloud Ampere A1 free tier) behind nothing more than Docker.

Run locally:
    uvicorn main:app --reload

Environment variables (see docker-compose.yml for defaults):
    DATABASE_URL      postgres connection string (asyncpg format)
    ADMIN_PASSWORD    password for the /admin dashboard (HTTP Basic)
    ADMIN_USERNAME    username for the /admin dashboard (default: "staff")
    CLINIC_TZ         IANA timezone name (default: Asia/Karachi)
    WHATSAPP_VERIFY_TOKEN   token for the Meta webhook GET verification handshake
"""

import asyncio
import hashlib
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

import asyncpg
from fastapi import FastAPI, HTTPException, Request, Depends, Query
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse, FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/clinic"
)
ADMIN_USERNAME = os.environ.get("ADMIN_USERNAME", "staff")
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "changeme")
TZ = ZoneInfo(os.environ.get("CLINIC_TZ", "Asia/Karachi"))
WHATSAPP_VERIFY_TOKEN = os.environ.get("WHATSAPP_VERIFY_TOKEN", "changeme-verify-token")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

SSE_HEARTBEAT_SECONDS = 15
MAX_BOOKING_RETRIES = 5


# ---------------------------------------------------------------------------
# DB pool + SSE broadcaster lifecycle
# ---------------------------------------------------------------------------

class Broadcaster:
    """Fan-out of the latest state snapshot to every connected SSE client.

    Each subscriber gets a maxsize=1 queue: we only ever care about the
    *current* state, not a backlog of missed events (this matches the
    product goal — a patient's phone should always show the freshest
    number, not a replay of everything that happened while it was
    reconnecting on a flaky 3G link).
    """

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue] = set()

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=1)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)

    def publish(self, payload: str) -> None:
        for q in list(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass


broadcaster = Broadcaster()


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    yield
    await app.state.pool.close()


app = FastAPI(title="Community Clinic Triage Portal", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
security = HTTPBasic()


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


def require_staff(credentials: HTTPBasicCredentials = Depends(security)) -> str:
    valid_user = secrets.compare_digest(credentials.username, ADMIN_USERNAME)
    valid_pass = secrets.compare_digest(credentials.password, ADMIN_PASSWORD)
    if not (valid_user and valid_pass):
        raise HTTPException(
            status_code=401,
            detail="Invalid credentials",
            headers={"WWW-Authenticate": "Basic"},
        )
    return credentials.username


# ---------------------------------------------------------------------------
# Domain helpers
# ---------------------------------------------------------------------------

def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def compute_clinic_state(row: asyncpg.Record) -> dict:
    """Turn the single clinic_settings row + wall clock into the
    open/closed state the frontend renders. This is the one place that
    decides clinic-wide bookability — see the state-precedence design
    from the spec review (clinic gates everything else)."""
    now = datetime.now(TZ)
    today_open = datetime.combine(now.date(), row["open_time"], tzinfo=TZ)
    today_close = datetime.combine(now.date(), row["close_time"], tzinfo=TZ)

    base = {
        "open_time": row["open_time"].strftime("%H:%M"),
        "close_time": row["close_time"].strftime("%H:%M"),
    }

    if row["override"] == "force_closed":
        return {
            **base,
            "status": "closed",
            "reason": "manual",
            "override_reason": row["override_reason"],
            "reopen_at": None,
        }

    is_open = (row["override"] == "force_open") or (today_open <= now <= today_close)

    if is_open:
        return {**base, "status": "open", "reason": None, "override_reason": None, "reopen_at": None}

    reopen_at = today_open if now < today_open else today_open + timedelta(days=1)
    return {
        **base,
        "status": "closed",
        "reason": "outside_hours",
        "override_reason": None,
        "reopen_at": reopen_at.isoformat(),
    }


def effective_counters(doctor: asyncpg.Record, today: date) -> dict:
    """Resolve a doctor's ticket counters for `today`, handling the
    day-rollover case in Python (no DB write needed just to read) —
    if the stored counters are from a previous day, today's effective
    counts are simply zero/one, and the actual row gets stamped with
    today's date the next time it's written (on booking)."""
    if doctor["ticket_counter_date"] == today:
        return {
            "next_ticket_number": doctor["next_ticket_number"],
            "active_ticket_count": doctor["active_ticket_count"],
            "waiting_ticket_count": doctor["waiting_ticket_count"],
        }
    return {"next_ticket_number": 1, "active_ticket_count": 0, "waiting_ticket_count": 0}


def build_wait_estimate(waiting_count: int, avg_minutes: int, delayed: bool) -> dict:
    if waiting_count == 0 and not delayed:
        return {"state": "no_wait"}
    multiplier = 1.5 if delayed else 1.0
    minutes = max(1, round(waiting_count * avg_minutes * multiplier)) if waiting_count > 0 else round(
        avg_minutes * 0.5
    )
    return {"state": "estimated", "minutes": minutes}


async def get_full_state(conn: asyncpg.Connection) -> dict:
    """Single source of truth for both the initial GET /api/state response
    and every SSE broadcast, so the two channels can never disagree."""
    clinic_row = await conn.fetchrow("SELECT * FROM clinic_settings WHERE id = 1")
    clinic = compute_clinic_state(clinic_row)

    doctor_rows = await conn.fetch(
        "SELECT * FROM doctors WHERE is_active ORDER BY display_order, id"
    )

    today = datetime.now(TZ).date()
    doctors = []
    for d in doctor_rows:
        counters = effective_counters(d, today)
        waiting_count = counters["waiting_ticket_count"]
        active_count = counters["active_ticket_count"]
        slots_remaining = max(0, d["daily_capacity"] - active_count)

        effective_status = d["status"]
        if effective_status == "available" and slots_remaining == 0:
            effective_status = "full"

        bookable = effective_status in ("available", "delayed") and slots_remaining > 0 and clinic["status"] == "open"

        wait_estimate = (
            build_wait_estimate(waiting_count, d["avg_consult_minutes"], effective_status == "delayed")
            if effective_status in ("available", "delayed")
            else {"state": "unavailable"}
        )

        doctors.append(
            {
                "id": d["id"],
                "name": d["name"],
                "status": effective_status,
                "bookable": bookable,
                "waiting_count": waiting_count,
                "slots_remaining": slots_remaining,
                "daily_capacity": d["daily_capacity"],
                "wait_estimate": wait_estimate,
            }
        )

    return {
        "clinic": clinic,
        "doctors": doctors,
        "server_time": datetime.now(TZ).isoformat(),
    }


async def broadcast_state(pool: asyncpg.Pool) -> None:
    import json

    async with pool.acquire() as conn:
        state = await get_full_state(conn)
    broadcaster.publish(json.dumps(state))


# ---------------------------------------------------------------------------
# Pydantic request bodies
# ---------------------------------------------------------------------------

class BookRequest(BaseModel):
    doctor_id: int


class DoctorStatusUpdate(BaseModel):
    status: str = Field(pattern="^(available|delayed|full|paused)$")


class ClinicOverrideUpdate(BaseModel):
    override: str = Field(pattern="^(none|force_closed|force_open)$")
    override_reason: str | None = None


# ---------------------------------------------------------------------------
# Patient-facing pages
# ---------------------------------------------------------------------------

@app.get("/", response_class=FileResponse)
async def index():
    return FileResponse(os.path.join(BASE_DIR, "index.html"))


@app.get("/healthz")
async def healthz():
    return {"ok": True}


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

@app.get("/api/state")
async def api_state(pool: asyncpg.Pool = Depends(get_pool)):
    async with pool.acquire() as conn:
        return JSONResponse(await get_full_state(conn))


@app.get("/sse/stream")
async def sse_stream(request: Request, pool: asyncpg.Pool = Depends(get_pool)):
    """One-way SSE push. Sends the current snapshot immediately on
    connect, then pushes fresh snapshots whenever broadcast_state() is
    called, with a heartbeat comment to keep idle connections alive
    through proxies on 3G networks."""
    import json

    queue = broadcaster.subscribe()

    async def event_generator():
        try:
            async with pool.acquire() as conn:
                initial = await get_full_state(conn)
            yield f"data: {json.dumps(initial)}\n\n"

            while True:
                if await request.is_disconnected():
                    break
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=SSE_HEARTBEAT_SECONDS)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    yield ": heartbeat\n\n"
        finally:
            broadcaster.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # disable nginx buffering if proxied
            "Connection": "keep-alive",
        },
    )


@app.post("/api/book")
async def api_book(body: BookRequest, pool: asyncpg.Pool = Depends(get_pool)):
    token = secrets.token_urlsafe(8)
    token_hash = hash_token(token)

    last_error: HTTPException | None = None

    for attempt in range(MAX_BOOKING_RETRIES):
        try:
            async with pool.acquire() as conn:
                async with conn.transaction(isolation="repeatable_read"):
                    today = datetime.now(TZ).date()

                    doctor = await conn.fetchrow(
                        "SELECT * FROM doctors WHERE id = $1 AND is_active FOR UPDATE",
                        body.doctor_id,
                    )
                    if doctor is None:
                        raise HTTPException(404, "Doctor not found")

                    clinic_row = await conn.fetchrow("SELECT * FROM clinic_settings WHERE id = 1")
                    clinic = compute_clinic_state(clinic_row)
                    if clinic["status"] != "open":
                        raise HTTPException(409, "Clinic is closed")

                    if doctor["status"] == "paused":
                        raise HTTPException(409, "This doctor has paused walk-ins")
                    if doctor["status"] == "full":
                        raise HTTPException(409, "This doctor's list is full for today")

                    counters = effective_counters(doctor, today)
                    if counters["active_ticket_count"] >= doctor["daily_capacity"]:
                        raise HTTPException(409, "This doctor's list is full for today")

                    next_number = counters["next_ticket_number"]
                    ahead = counters["waiting_ticket_count"]  # everyone currently waiting was issued before me

                    # Single UPDATE on the row we already hold FOR UPDATE —
                    # this is the entire serialization point. Because we
                    # read `doctor` and write these same counters under the
                    # same lock, no concurrent transaction can observe or
                    # produce an inconsistent intermediate state.
                    await conn.execute(
                        "UPDATE doctors SET ticket_counter_date = $1, next_ticket_number = $2, "
                        "active_ticket_count = $3, waiting_ticket_count = $4, updated_at = now() "
                        "WHERE id = $5",
                        today,
                        next_number + 1,
                        counters["active_ticket_count"] + 1,
                        counters["waiting_ticket_count"] + 1,
                        doctor["id"],
                    )
                    await conn.execute(
                        "INSERT INTO tickets (doctor_id, ticket_date, ticket_number, status, token_hash) "
                        "VALUES ($1, $2, $3, 'booked', $4)",
                        doctor["id"],
                        today,
                        next_number,
                        token_hash,
                    )

            wait_estimate = build_wait_estimate(
                ahead, doctor["avg_consult_minutes"], doctor["status"] == "delayed"
            )

            asyncio.create_task(broadcast_state(pool))

            return {
                "ok": True,
                "doctor_name": doctor["name"],
                "slot_number": next_number,
                "wait_estimate": wait_estimate,
                "cancel_url": f"/cancel/{token}",
            }

        except HTTPException as e:
            last_error = e
            break
        except (
            asyncpg.exceptions.SerializationError,
            asyncpg.exceptions.DeadlockDetectedError,
            asyncpg.exceptions.UniqueViolationError,
        ):
            await asyncio.sleep(0.05 * (attempt + 1))
            continue

    if last_error:
        raise last_error
    raise HTTPException(503, "High demand right now — please try again in a moment")


@app.get("/cancel/{token}", response_class=HTMLResponse)
async def cancel_slot(token: str, pool: asyncpg.Pool = Depends(get_pool)):
    token_hash = hash_token(token)

    async with pool.acquire() as conn:
        async with conn.transaction():
            ticket = await conn.fetchrow(
                "SELECT t.id, t.doctor_id, t.ticket_date, t.ticket_number, d.name AS doctor_name "
                "FROM tickets t JOIN doctors d ON d.id = t.doctor_id "
                "WHERE t.token_hash = $1 AND t.status = 'booked' FOR UPDATE OF t",
                token_hash,
            )
            if ticket is not None:
                await conn.execute(
                    "UPDATE tickets SET status = 'cancelled', resolved_at = now(), token_hash = NULL "
                    "WHERE id = $1",
                    ticket["id"],
                )
                # Lock the doctor row (same serialization point booking uses)
                # before touching its counters. Only decrement if the
                # counters still pertain to the day this ticket was issued —
                # if the doctor's counter has already rolled to a later day,
                # yesterday's counts are moot and will be zeroed on next
                # booking regardless, so a decrement here would be wrong.
                doctor = await conn.fetchrow(
                    "SELECT ticket_counter_date, active_ticket_count, waiting_ticket_count "
                    "FROM doctors WHERE id = $1 FOR UPDATE",
                    ticket["doctor_id"],
                )
                if doctor and doctor["ticket_counter_date"] == ticket["ticket_date"]:
                    await conn.execute(
                        "UPDATE doctors SET "
                        "active_ticket_count = GREATEST(0, active_ticket_count - 1), "
                        "waiting_ticket_count = GREATEST(0, waiting_ticket_count - 1), "
                        "updated_at = now() WHERE id = $1",
                        ticket["doctor_id"],
                    )

    if ticket is not None:
        asyncio.create_task(broadcast_state(pool))
        title = "Slot cancelled"
        message = (
            f"Token #{ticket['ticket_number']} for {ticket['doctor_name']} has been cancelled. "
            "This immediately frees a place on today's list for the next patient."
        )
    else:
        title = "Link no longer active"
        message = (
            "This cancellation link has already been used, or the visit is already complete. "
            "No changes were made."
        )

    return _simple_page(title, message)


def _simple_page(title: str, message: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} — Clinic Triage</title>
<link rel="stylesheet" href="/static/style.css">
</head>
<body>
<main class="confirm-page">
  <div class="confirm-card">
    <h1>{title}</h1>
    <p>{message}</p>
    <a class="btn btn-primary" href="/">Back to queue</a>
  </div>
</main>
</body>
</html>"""


# ---------------------------------------------------------------------------
# Admin (staff) — password protected via HTTP Basic
# ---------------------------------------------------------------------------

@app.get("/admin", response_class=FileResponse)
async def admin_page(_: str = Depends(require_staff)):
    return FileResponse(os.path.join(BASE_DIR, "admin.html"))


@app.put("/admin/api/doctors/{doctor_id}/status")
async def admin_update_doctor_status(
    doctor_id: int,
    body: DoctorStatusUpdate,
    _: str = Depends(require_staff),
    pool: asyncpg.Pool = Depends(get_pool),
):
    async with pool.acquire() as conn:
        result = await conn.execute(
            "UPDATE doctors SET status = $1, updated_at = now() WHERE id = $2 AND is_active",
            body.status,
            doctor_id,
        )
    if result == "UPDATE 0":
        raise HTTPException(404, "Doctor not found")
    await broadcast_state(pool)
    return {"ok": True}


@app.post("/admin/api/doctors/{doctor_id}/complete-next")
async def admin_complete_next(
    doctor_id: int,
    _: str = Depends(require_staff),
    pool: asyncpg.Pool = Depends(get_pool),
):
    """Mark the earliest booked ticket for this doctor as completed —
    advances the queue so wait estimates for everyone behind stay accurate.
    Completed tickets still count toward daily_capacity (they consumed
    the doctor's time), so only waiting_ticket_count is decremented."""
    today = datetime.now(TZ).date()
    async with pool.acquire() as conn:
        async with conn.transaction():
            ticket = await conn.fetchrow(
                "SELECT id, ticket_number FROM tickets WHERE doctor_id = $1 AND ticket_date = $2 "
                "AND status = 'booked' ORDER BY ticket_number ASC LIMIT 1 FOR UPDATE",
                doctor_id,
                today,
            )
            if ticket is None:
                raise HTTPException(409, "No patients waiting for this doctor")
            await conn.execute(
                "UPDATE tickets SET status = 'completed', resolved_at = now() WHERE id = $1",
                ticket["id"],
            )
            doctor = await conn.fetchrow(
                "SELECT ticket_counter_date, waiting_ticket_count FROM doctors WHERE id = $1 FOR UPDATE",
                doctor_id,
            )
            if doctor and doctor["ticket_counter_date"] == today:
                await conn.execute(
                    "UPDATE doctors SET waiting_ticket_count = GREATEST(0, waiting_ticket_count - 1), "
                    "updated_at = now() WHERE id = $1",
                    doctor_id,
                )
    await broadcast_state(pool)
    return {"ok": True, "completed_slot_number": ticket["ticket_number"]}


@app.put("/admin/api/clinic")
async def admin_update_clinic(
    body: ClinicOverrideUpdate,
    _: str = Depends(require_staff),
    pool: asyncpg.Pool = Depends(get_pool),
):
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE clinic_settings SET override = $1, override_reason = $2, updated_at = now() WHERE id = 1",
            body.override,
            body.override_reason,
        )
    await broadcast_state(pool)
    return {"ok": True}


@app.get("/admin/api/state")
async def admin_state(_: str = Depends(require_staff), pool: asyncpg.Pool = Depends(get_pool)):
    async with pool.acquire() as conn:
        return JSONResponse(await get_full_state(conn))


# ---------------------------------------------------------------------------
# Bonus: WhatsApp Cloud API webhook placeholder (free-tier channel, see
# spec review — optional bonus path, not required for core booking flow)
# ---------------------------------------------------------------------------

@app.get("/webhook/whatsapp")
async def whatsapp_verify(
    hub_mode: str = Query(None, alias="hub.mode"),
    hub_verify_token: str = Query(None, alias="hub.verify_token"),
    hub_challenge: str = Query(None, alias="hub.challenge"),
):
    """Meta's webhook verification handshake: GET with hub.challenge,
    echoed back only if the verify token matches."""
    if hub_mode == "subscribe" and hub_verify_token == WHATSAPP_VERIFY_TOKEN:
        return int(hub_challenge) if hub_challenge and hub_challenge.isdigit() else hub_challenge
    raise HTTPException(403, "Verification failed")


@app.post("/webhook/whatsapp")
async def whatsapp_receive(request: Request):
    """Placeholder for future conversational triage. Currently just
    accepts and acknowledges — no conversational logic implemented in v1."""
    _payload = await request.json()
    # Intentionally not processed in v1 — future work: parse Meta's
    # message payload and route to a booking/cancellation intent.
    return {"status": "received"}
