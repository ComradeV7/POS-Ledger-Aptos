"""Day close: a DAY_CLOSED event freezes a business date; later money becomes adjustments."""
import asyncio
import logging
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from . import config, db
from .bizdate import business_date
from .errors import ApplyError

log = logging.getLogger("closer")


def close_moment(day: date) -> datetime:
    """When `day` closes: 02:00 the next morning (+ grace). Fixed per date, so every replica
    builds the identical event and the second copy is a plain duplicate."""
    local = datetime.combine(day + timedelta(days=1), time(config.BUSINESS_DAY_START_HOUR),
                             tzinfo=ZoneInfo(config.STORE_TZ))
    return (local + timedelta(minutes=config.CLOSE_GRACE_MIN)).astimezone(timezone.utc)


def close_event(store_id: int, day: date) -> dict:
    return {"event_id": f"close:{store_id}:{day.isoformat()}", "type": "DAY_CLOSED",
            "closes_date": day.isoformat(), "occurred_at": close_moment(day).isoformat()}


def ready_date(now: datetime) -> date:
    """Latest business date that may be closed at `now`."""
    return business_date(now - timedelta(minutes=config.CLOSE_GRACE_MIN)) - timedelta(days=1)


def apply_close(cur, ev: dict) -> None:
    """Closing a date closes every earlier date too."""
    store, day = ev["store_id"], ev["business_date"]
    if ev["event_id"] != f"close:{store}:{day.isoformat()}":
        raise ApplyError("DAY_CLOSED must use the id close:<store>:<date>")

    cur.execute(
        """INSERT INTO store_state (store_id, closed_through) VALUES (%s, %s)
           ON CONFLICT (store_id) DO UPDATE
           SET closed_through = GREATEST(store_state.closed_through, EXCLUDED.closed_through)""",
        (store, day))
    cur.execute("UPDATE day_totals SET status = 'CLOSED' "
                "WHERE store_id = %s AND business_date <= %s AND status = 'OPEN'", (store, day))
    # the closed date gets a row even if it had no sales, so it reports as CLOSED with 0
    cur.execute("INSERT INTO day_totals (store_id, business_date, status) VALUES (%s, %s, 'CLOSED') "
                "ON CONFLICT DO NOTHING", (store, day))


def close_due(now: datetime, stores: list[int] | None = None) -> int:
    """Emit DAY_CLOSED for every known store that has an unclosed finished day."""
    from .ingest import ingest_batch
    target = ready_date(now)
    with db.pool.connection() as conn:
        rows = conn.execute(
            "SELECT store_id FROM store_state WHERE store_id > 0 "
            "AND (closed_through IS NULL OR closed_through < %s) ORDER BY store_id", (target,)).fetchall()
    due = [r[0] for r in rows if stores is None or r[0] in stores]
    for store in due:
        ingest_batch(store, [close_event(store, target)], internal=True)
    return len(due)


async def closer_loop() -> None:
    """Runs in every replica. Both fire at 02:00; the fixed event id keeps one copy."""
    while True:
        try:
            n = await asyncio.to_thread(close_due, datetime.now(timezone.utc))
            if n:
                log.info("closed a day for %d stores", n)
        except Exception:
            log.exception("closer failed, will retry")
        await asyncio.sleep(config.CLOSE_POLL_SECONDS)
