-- ============================================================================
-- Community Clinic Triage Portal — schema.sql
-- ----------------------------------------------------------------------------
-- Design notes:
--   * No PII. Bookings are anonymous — a ticket row holds only a hash of a
--     cancellation token, never a name/phone/email.
--   * Tickets are issued ON DEMAND at booking time (ticket_number = next
--     integer for that doctor/day), NOT pre-generated. This matters for
--     correctness: an earlier draft pre-generated a fixed row per capacity
--     slot and reopened the SAME slot number on cancellation, which let a
--     newly-arrived patient's new booking reuse a low, already-passed
--     ticket number — silently placing them ahead of people who had
--     already been waiting longer. Issuing a fresh, always-increasing
--     ticket_number on every booking (cancelled or completed numbers are
--     never reissued) keeps ticket order == true arrival order, while
--     still freeing up daily_capacity immediately on cancellation, per
--     the "abandoned slots return to the public pool" requirement.
--   * Capacity is enforced by counting non-cancelled tickets for the day
--     (booked + completed) against doctor.daily_capacity, not by a fixed
--     table of slot rows.
--   * clinic_settings is a single-row table (id=1) so clinic-wide state
--     (open/closed override + hours) has one unambiguous source of truth.
--   * doctor.status is a STAFF-set override (available/delayed/full/paused)
--     layered on top of the mechanical capacity count — a doctor can be
--     marked 'full' or 'paused' by staff even with capacity remaining.
-- ============================================================================

CREATE TYPE clinic_override AS ENUM ('none', 'force_closed', 'force_open');
CREATE TYPE doctor_status   AS ENUM ('available', 'delayed', 'full', 'paused');
CREATE TYPE ticket_status   AS ENUM ('booked', 'completed', 'cancelled');

-- ----------------------------------------------------------------------------
-- clinic_settings — singleton row. open_time/close_time drive the default
-- open/closed state; `override` lets staff force-close (emergency,
-- holiday) or force-open (stay late) without touching the schedule.
-- ----------------------------------------------------------------------------
CREATE TABLE clinic_settings (
    id              SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    open_time       TIME NOT NULL DEFAULT '09:00',
    close_time      TIME NOT NULL DEFAULT '17:00',
    override        clinic_override NOT NULL DEFAULT 'none',
    override_reason TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO clinic_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

-- ----------------------------------------------------------------------------
-- doctors
-- ----------------------------------------------------------------------------
CREATE TABLE doctors (
    id                   SERIAL PRIMARY KEY,
    name                 TEXT NOT NULL,
    status               doctor_status NOT NULL DEFAULT 'available',
    avg_consult_minutes  SMALLINT NOT NULL DEFAULT 10 CHECK (avg_consult_minutes > 0),
    daily_capacity       SMALLINT NOT NULL DEFAULT 30 CHECK (daily_capacity > 0),
    is_active            BOOLEAN NOT NULL DEFAULT TRUE,
    display_order        SMALLINT NOT NULL DEFAULT 0,

    -- Denormalized per-day counters, mutated ONLY while this row is held
    -- via SELECT ... FOR UPDATE (see main.py). This is deliberate, not an
    -- optimization: a plain aggregate read (COUNT/MAX over `tickets`)
    -- inside a REPEATABLE READ transaction uses the snapshot from when
    -- the transaction *started*, even after that transaction was blocked
    -- and later unblocked by this row's lock — verified in testing, it
    -- produced duplicate ticket numbers under concurrent load. A row
    -- that is itself explicitly locked with FOR UPDATE is the one
    -- exception: Postgres always returns the latest committed version of
    -- that specific row once the lock is acquired. Colocating the
    -- counters here, rather than deriving them from `tickets`, is what
    -- makes them race-free under concurrent bookings.
    ticket_counter_date   DATE NOT NULL DEFAULT CURRENT_DATE,
    next_ticket_number    SMALLINT NOT NULL DEFAULT 1,
    active_ticket_count   SMALLINT NOT NULL DEFAULT 0,  -- booked + completed, for capacity
    waiting_ticket_count  SMALLINT NOT NULL DEFAULT 0,  -- booked only, for queue display

    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------------------
-- tickets — issued on demand at booking time, numbered 1..N in strict
-- arrival order per doctor per day. ticket_number is NEVER reused, even
-- after a cancellation, so queue order always matches true arrival order.
-- ----------------------------------------------------------------------------
CREATE TABLE tickets (
    id             SERIAL PRIMARY KEY,
    doctor_id      INT NOT NULL REFERENCES doctors(id) ON DELETE CASCADE,
    ticket_date    DATE NOT NULL,
    ticket_number  SMALLINT NOT NULL,
    status         ticket_status NOT NULL DEFAULT 'booked',
    token_hash     TEXT UNIQUE,
    booked_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at    TIMESTAMPTZ,
    UNIQUE (doctor_id, ticket_date, ticket_number)
);

-- Fast "how many people are ahead of me" / waiting-count lookups.
CREATE INDEX idx_tickets_booked_lookup
    ON tickets (doctor_id, ticket_date, ticket_number)
    WHERE status = 'booked';

-- Fast lookup for the cancellation endpoint (token -> ticket).
CREATE INDEX idx_tickets_token
    ON tickets (token_hash)
    WHERE token_hash IS NOT NULL;

-- ----------------------------------------------------------------------------
-- Seed data — two doctors so the demo has something to show immediately.
-- Safe to delete/replace in production; not required by the app.
-- ----------------------------------------------------------------------------
INSERT INTO doctors (name, status, avg_consult_minutes, daily_capacity, display_order) VALUES
    ('Dr. Ayesha Raza',  'available', 10, 25, 1),
    ('Dr. Bilal Ahmed',  'available', 15, 20, 2)
ON CONFLICT DO NOTHING;
