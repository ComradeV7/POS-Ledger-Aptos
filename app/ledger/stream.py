"""Live stream: committed events as server-sent events, resumable after any disconnect.

How nothing gets missed or shown early
  * Postgres NOTIFY only says "something committed"; the data itself is read from the tables.
  * Event seq is assigned at insert, not at commit, so a later seq can commit before an earlier one.
    Reading "seq > last seen" could skip the slow one forever. Instead every event stores the id of
    the transaction that wrote it (txid) and a reader only takes events whose txid is below the
    oldest transaction still running. Everything below that line is final. Events go out in
    (txid, seq) order and that pair is the cursor, so a client resumes exactly where it stopped.
  * Each message reads events, audit lines, day totals and flags in one REPEATABLE READ snapshot, so
    the totals shown are consistent with the events beside them.
"""
import asyncio
import json
import logging
from datetime import date

import psycopg

from . import config, db, reports

log = logging.getLogger("ledger.stream")

BATCH = 500             # events per message
MAX_BACKLOG = 2000      # a client further behind than this is told to reload, not replayed
HEARTBEAT_S = 15        # keeps proxies from closing an idle stream
COALESCE_S = 0.2        # a burst of commits becomes one message
BLOCKED_RETRY_S = 1.0   # events exist but an older transaction hasn't finished: look again soon

_HORIZON = "txid < pg_snapshot_xmin(pg_current_snapshot())"


# ---- waking sleepers: one LISTEN connection per replica, shared by every client ----

class Broadcaster:
    def __init__(self):
        self._waiters: set[asyncio.Event] = set()

    def subscribe(self) -> asyncio.Event:
        event = asyncio.Event()
        self._waiters.add(event)
        return event

    def unsubscribe(self, event: asyncio.Event) -> None:
        self._waiters.discard(event)

    def notify(self) -> None:
        for event in self._waiters:
            event.set()


bcast = Broadcaster()


async def listen_loop() -> None:
    """Forward NOTIFY to waiting clients; reconnect if the connection drops."""
    while True:
        try:
            async with await psycopg.AsyncConnection.connect(config.DATABASE_URL, autocommit=True) as conn:
                await conn.execute("LISTEN ledger")
                bcast.notify()                      # anything committed while we were away
                async for _ in conn.notifies():
                    bcast.notify()
        except asyncio.CancelledError:
            raise
        except Exception as e:                      # noqa: BLE001 - keep the stream alive
            log.warning("listener lost (%s), retrying", e)
            await asyncio.sleep(1)


# ---- cursors: "txid.seq" ----

def parse_cursor(text: str | None) -> tuple[int, int] | None:
    try:
        txid, seq = (text or "").split(".")
        return int(txid), int(seq)
    except ValueError:
        return None


def fmt_cursor(txid, seq) -> str:
    return f"{txid}.{seq}"


def start_cursor(store_id: int | None, backfill: int) -> tuple[int, int]:
    """The cursor just before the last `backfill` events (0 = just after the newest), so a new
    viewer sees recent history. Fewer events than that: from the very start."""
    with db.pool.connection() as conn:
        row = conn.execute(
            f"""SELECT txid::text::bigint AS t, seq FROM events
                WHERE {_HORIZON} AND (%(s)s::int IS NULL OR store_id = %(s)s)
                ORDER BY txid DESC, seq DESC OFFSET %(n)s LIMIT 1""",
            {"s": store_id, "n": backfill}).fetchone()
    return row or (0, 0)


def newest_seq() -> int:
    with db.pool.connection() as conn:
        return conn.execute("SELECT coalesce(max(seq), 0) FROM events").fetchone()[0]


# ---- one step: everything committed after the cursor ----

def fetch_changes(cursor: tuple[int, int], store_id: int | None = None, limit: int = BATCH) -> dict:
    """Events after `cursor` (and their effects), as one consistent snapshot."""
    after, store = (str(cursor[0]), cursor[1]), {"s": store_id}
    with db.pool.connection() as conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur = conn.cursor()
        # txid is cast to text only for the wire; ordering must use the real xid8 column
        events = db.fetch_dicts(
            cur,
            f"""SELECT seq, txid::text AS txid_text, store_id, event_id, type, sale_id, card_id, account_id,
                       amount, points, outcome, business_date, occurred_at
                FROM events WHERE (txid, seq) > (%(t)s::xid8, %(q)s) AND {_HORIZON}
                  AND (%(s)s::int IS NULL OR store_id = %(s)s)
                ORDER BY txid, seq LIMIT %(n)s""",
            {**store, "t": after[0], "q": after[1], "n": limit})
        more = len(events) == limit
        if more:
            new = (int(events[-1]["txid_text"]), events[-1]["seq"])
        else:
            # we have everything matching up to the horizon, so skip ahead to it: the next read
            # starts at the present instead of rescanning other stores' history
            cur.execute(f"SELECT txid::text::bigint AS t, seq FROM events WHERE {_HORIZON} "
                        "ORDER BY txid DESC, seq DESC LIMIT 1")
            new = max(cursor, cur.fetchone() or cursor)

        blocked = False
        if not events:                              # nothing final yet: is something waiting on an older transaction?
            cur.execute("SELECT EXISTS (SELECT 1 FROM events WHERE (txid, seq) > (%(t)s::xid8, %(q)s) "
                        "AND (%(s)s::int IS NULL OR store_id = %(s)s))", {**store, "t": after[0], "q": after[1]})
            blocked = cur.fetchone()[0]
        _attach_lines(cur, events)
        days = reports.days_many(cur, _touched_days(events))
        _attach_flags(cur, events)
        return {"cursor": new, "events": events, "days": days, "more": more, "blocked": blocked,
                "flag_counts": _flag_counts(cur, store_id)}


def _attach_lines(cur, events: list[dict]) -> None:
    """What each event did to the books: one line per business date it moved money on."""
    if not events:
        return
    by_key = {(e["store_id"], e["event_id"]): e for e in events}
    for e in events:
        e["lines"] = []
    cur.execute(
        """SELECT a.store_id, a.event_id, a.original_date, a.posting_date, a.disposition, a.delta_minor
           FROM event_audit a JOIN unnest(%s::int[], %s::text[]) k(store_id, event_id)
             ON a.store_id = k.store_id AND a.event_id = k.event_id
           ORDER BY a.original_date""",
        ([k[0] for k in by_key], [k[1] for k in by_key]))
    for store, event_id, original, posting, disposition, delta in cur.fetchall():
        by_key[(store, event_id)]["lines"].append(
            {"original_date": original.isoformat(), "posting_date": posting.isoformat(),
             "disposition": disposition, "delta_minor": delta})


def _touched_days(events: list[dict]) -> list[tuple[int, date]]:
    days = []
    for e in events:
        for line in e["lines"]:
            days += [(e["store_id"], date.fromisoformat(line["posting_date"])),
                     (e["store_id"], date.fromisoformat(line["original_date"]))]
        if e["type"] == "DAY_CLOSED":                 # a close changes the status, not a posting
            days.append((e["store_id"], e["business_date"]))
    return days


def _attach_flags(cur, events: list[dict]) -> None:
    """Flags that belong to these events: by sale, by the event itself, by card, by account."""
    for e in events:
        e["flags"] = []
    if not events:
        return
    cur.execute(
        """SELECT flag, subject_type, subject_id, sale_id FROM flags
           WHERE sale_id = ANY(%(sales)s)
              OR (subject_type = 'event' AND subject_id = ANY(%(keys)s))
              OR (subject_type = 'card' AND subject_id = ANY(%(cards)s))
              OR (subject_type = 'account' AND subject_id = ANY(%(accounts)s))""",
        {"sales": [e["sale_id"] for e in events if e["sale_id"]],
         "keys": [f"{e['store_id']}:{e['event_id']}" for e in events],
         "cards": [e["card_id"] for e in events if e["card_id"]],
         "accounts": [e["account_id"] for e in events if e["account_id"]]})
    found = cur.fetchall()
    for e in events:
        key = f"{e['store_id']}:{e['event_id']}"
        e["flags"] = sorted({f for f, kind, subject, sale in found
                             if (sale and sale == e["sale_id"]) or (kind == "event" and subject == key)
                             or (kind == "card" and subject == e["card_id"])
                             or (kind == "account" and subject == e["account_id"])})


def _flag_counts(cur, store_id: int | None) -> dict:
    cur.execute("SELECT flag, count(*) FROM flags WHERE (%(s)s::int IS NULL OR store_id = %(s)s) "
                "GROUP BY flag ORDER BY flag", {"s": store_id})
    return dict(cur.fetchall())


# ---- the response body ----

def sse(event: str, data: dict, cursor: tuple[int, int] | None = None) -> str:
    head = f"event: {event}\n" + (f"id: {fmt_cursor(*cursor)}\n" if cursor else "")
    return head + "data: " + json.dumps(data, separators=(",", ":"), default=_json_default) + "\n\n"


def _json_default(o):
    if hasattr(o, "isoformat"):
        return o.isoformat()
    raise TypeError(type(o))


def _wire(change: dict) -> dict:
    events = [{k: v for k, v in e.items() if v is not None and k != "txid_text"} for e in change["events"]]
    return {"events": events, "days": change["days"], "flag_counts": change["flag_counts"]}


async def event_stream(request, store_id: int | None, resume: str | None, backfill: int):
    """Async generator behind GET /v1/stream."""
    wake = bcast.subscribe()
    try:
        yield "retry: 1000\n\n"
        cursor = parse_cursor(resume)
        if cursor and await asyncio.to_thread(newest_seq) - cursor[1] > MAX_BACKLOG:
            cursor = await asyncio.to_thread(start_cursor, store_id, 0)
            yield sse("reset", {"reason": "too far behind: reload the board"}, cursor)
        elif cursor is None:
            cursor = await asyncio.to_thread(start_cursor, store_id, backfill)
        # no id on hello: the first data message carries the real cursor
        yield sse("hello", {"store_id": store_id, "resumed": resume is not None and parse_cursor(resume) is not None})

        last_counts = None
        while not await request.is_disconnected():
            wake.clear()                              # before reading: a commit during the read re-wakes us
            change = await asyncio.to_thread(fetch_changes, cursor, store_id)
            cursor = change["cursor"]
            if change["events"] or change["flag_counts"] != last_counts:
                last_counts = change["flag_counts"]
                yield sse("ledger", _wire(change), cursor)
            if change["more"]:
                continue
            try:
                await asyncio.wait_for(wake.wait(), BLOCKED_RETRY_S if change["blocked"] else HEARTBEAT_S)
                await asyncio.sleep(COALESCE_S)
            except asyncio.TimeoutError:
                if not change["blocked"]:
                    yield ": ping\n\n"
    finally:
        bcast.unsubscribe(wake)
