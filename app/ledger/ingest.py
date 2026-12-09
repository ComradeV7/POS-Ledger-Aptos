import json

from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from . import apply as apply_mod
from . import db
from .bizdate import business_date
from .events import INTERNAL_ONLY, Event, EventType, canonical, content_hash

ACCEPTED, DUPLICATE, REJECTED = "ACCEPTED", "DUPLICATE", "REJECTED"


def ingest_batch(store_id: int, raw_events: list[dict], received_at=None, internal=False) -> dict:
    """Ingest one store's batch in a single transaction.

    Returns {"results": one status per event, "cards": gift card balances, "accounts": loyalty
    balances} for what the batch touched. They are read after the batch applied, in the same
    transaction, so a hub can treat them as the acknowledgement for exactly these events.
    received_at is None in production (the database clock is used).
    internal=True lets the ledger itself send events terminals may not (DAY_CLOSED, card issue).
    """
    results = []
    with db.pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        db.lock_for_ingest(cur, store_id)
        cards = _lock_cards(cur, raw_events)
        accounts = _lock_accounts(cur, raw_events)

        for raw in raw_events:
            status, reason, event_id = _ingest_one(conn, cur, store_id, raw, received_at, internal)
            results.append({"event_id": event_id, "status": status,
                            **({"reason": reason} if reason else {})})
        card_balances = _balances(cur, "gift_cards", "card_id", "balance_minor", cards)
        account_balances = _balances(cur, "loyalty_accounts", "account_id", "balance_points", accounts)
        if any(r["status"] == ACCEPTED for r in results):
            db.notify_changed(cur)
    return {"results": results, "cards": card_balances, "accounts": account_balances}


def _ids(raw_events, field) -> list[str]:
    return sorted({r[field] for r in raw_events if isinstance(r, dict) and isinstance(r.get(field), str)})


# Locks are taken cards first, then accounts, each in sorted order, before anything is inserted:
# two batches that share them can't deadlock, and seq order matches commit order per card.

def _lock_cards(cur, raw_events) -> list[str]:
    cards = _ids(raw_events, "card_id")
    if cards:
        cur.execute("SELECT card_id FROM gift_cards WHERE card_id = ANY(%s) ORDER BY card_id FOR UPDATE",
                    (cards,))
    return cards


def _lock_accounts(cur, raw_events) -> list[str]:
    """An account has no row until its first event, so lock by key rather than by row."""
    accounts = _ids(raw_events, "account_id")
    if accounts:
        cur.execute("SELECT pg_advisory_xact_lock(%s, k) FROM "
                    "(SELECT DISTINCT hashtext(a) AS k FROM unnest(%s::text[]) a ORDER BY 1) s",
                    (db.ACCOUNT_LOCK_CLASS, accounts))
    return accounts


def _balances(cur, table, key, column, ids) -> dict:
    if not ids:
        return {}
    cur.execute(f"SELECT {key}, {column} FROM {table} WHERE {key} = ANY(%s)", (ids,))
    return dict(cur.fetchall())


def _ingest_one(conn, cur, store_id: int, raw: dict, received_at=None, internal=False):
    try:
        ev = Event.model_validate(raw)
    except ValidationError as e:
        return _reject(cur, store_id, raw, "INVALID", _first_error(e))
    if ev.type in INTERNAL_ONLY and not internal:
        return _reject(cur, store_id, raw, "INVALID", f"{ev.type.value} is created by the ledger only",
                       ev.event_id)

    try:
        # savepoint: if apply fails, the event row vanishes with it
        with conn.transaction():
            row = insert_event(cur, store_id, ev, received_at)
            if row is None:
                outcome = None                 # resend, nothing was inserted
            else:
                apply_mod.apply(cur, row)
                outcome = ACCEPTED
    except apply_mod.ApplyError as e:
        # logged out here: a log row written inside the savepoint would be rolled back too
        return _reject(cur, store_id, raw, "INVALID", str(e), ev.event_id)
    except UniqueViolation:
        # a second SALE for this sale_id under a new event_id: first writer wins
        return _reject(cur, store_id, raw, "CONFLICT",
                       f"sale_id {ev.sale_id} already has a SALE", ev.event_id)

    if outcome == ACCEPTED:
        return ACCEPTED, None, ev.event_id
    return _handle_resend(cur, store_id, ev, raw)


def insert_event(cur, store_id: int, ev: Event, received_at=None, outcome=None) -> dict | None:
    """Insert into the log. Returns the stored row, or None if (store, event_id) already exists."""
    # a DAY_CLOSED event is "about" the date it closes, not the time it was made
    day = ev.closes_date if ev.type == EventType.DAY_CLOSED else business_date(ev.occurred_at)
    cur.execute(
        """INSERT INTO events (store_id, event_id, type, sale_id, card_id, account_id,
                               amount, points, occurred_at, business_date, payload, payload_hash,
                               received_at, outcome)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, COALESCE(%s, now()), %s)
           ON CONFLICT (store_id, event_id) DO NOTHING
           RETURNING seq, store_id, event_id, type, sale_id, card_id, account_id,
                     amount, points, occurred_at, business_date, received_at, payload, outcome""",
        (store_id, ev.event_id, ev.type.value, ev.sale_id, ev.card_id, ev.account_id,
         ev.amount, ev.points, ev.occurred_at, day,
         Jsonb(json.loads(canonical(ev))), content_hash(ev), received_at, outcome),
    )
    r = cur.fetchone()
    if r is None:
        return None
    return dict(zip([d.name for d in cur.description], r))


def _handle_resend(cur, store_id: int, ev: Event, raw: dict):
    cur.execute("SELECT payload_hash FROM events WHERE store_id=%s AND event_id=%s",
                (store_id, ev.event_id))
    same = cur.fetchone()[0] == content_hash(ev)
    if same:
        _log(cur, store_id, ev.event_id, "DUPLICATE", None, raw)
        return DUPLICATE, None, ev.event_id
    # same ID, different content: keep the first version, refuse the second
    return _reject(cur, store_id, raw, "CONFLICT",
                   "event_id already used with different content", ev.event_id)


def _reject(cur, store_id, raw, kind, reason, event_id=None):
    event_id = event_id or (raw.get("event_id") if isinstance(raw, dict) else None)
    _log(cur, store_id, event_id, kind, reason, raw)
    return REJECTED, f"{kind}: {reason}", event_id


def _log(cur, store_id, event_id, kind, reason, raw):
    cur.execute(
        "INSERT INTO ingest_log (store_id, event_id, kind, reason, raw) VALUES (%s,%s,%s,%s,%s)",
        (store_id, event_id, kind, reason, Jsonb(raw if isinstance(raw, (dict, list)) else str(raw))),
    )


def _first_error(e: ValidationError) -> str:
    err = e.errors()[0]
    loc = ".".join(str(p) for p in err["loc"])
    return f"{loc}: {err['msg']}" if loc else err["msg"]
