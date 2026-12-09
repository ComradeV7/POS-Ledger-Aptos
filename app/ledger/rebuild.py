"""Rebuild, hash and snapshot the read models.

Everything except `events` and `ingest_log` is derived. Rebuild replays the event log through the
same apply() that ingest uses, so the result is identical every time. It never reads the clock:
day closes are events, and received_at is stored on each event.
"""
import hashlib
import json
import time

from . import db
from .apply import apply

# (table, columns hashed, order). Natural keys only, never surrogate ids, and COLLATE "C" so the
# order can't change with the database's locale.
TABLES = [
    ("store_state", "store_id, closed_through", "store_id"),
    ("sale_booked", "sale_id, business_date, booked_minor", 'sale_id COLLATE "C", business_date'),
    ("day_totals", "store_id, business_date, status, regular_net_minor, adjustments_minor",
     "store_id, business_date"),
    ("adjustments", "store_id, original_date, posting_date, sale_id, trigger_event_id, delta_minor",
     'store_id, trigger_event_id COLLATE "C", original_date'),
    ("event_audit", "store_id, event_id, original_date, posting_date, sale_id, disposition, delta_minor, reason",
     'store_id, event_id COLLATE "C", original_date'),
    ("flags", "flag, subject_type, subject_id, sale_id, store_id, business_date, detail",
     'flag COLLATE "C", subject_type COLLATE "C", subject_id COLLATE "C"'),
    ("gift_cards", "card_id, balance_minor, initial_minor, offline_limit_minor", 'card_id COLLATE "C"'),
    ("card_offline_stores", "card_id, store_id", 'card_id COLLATE "C", store_id'),
    ("loyalty_accounts", "account_id, balance_points", 'account_id COLLATE "C"'),
]
KEEP_SNAPSHOTS = 3
REPLAY_COLUMNS = ("seq", "store_id", "event_id", "type", "sale_id", "card_id", "account_id", "amount",
                  "points", "occurred_at", "business_date", "received_at", "payload", "outcome")


class RebuildError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status, self.message = status, message


# ---- hashing ----

def _table_hash(conn, table, cols, order, snapshot_id=None) -> str:
    """SHA-256 over the table's rows in key order. Streams, so memory stays flat at any size."""
    src = table if snapshot_id is None else f"snap_{table}"
    where = "" if snapshot_id is None else f"WHERE snapshot_id = {int(snapshot_id)}"
    digest = hashlib.sha256()
    with conn.cursor(name=f"h_{table}") as cur:
        cur.itersize = 5000
        cur.execute(f"SELECT {cols} FROM {src} {where} ORDER BY {order}")
        for row in cur:
            digest.update(json.dumps(row, default=str, separators=(",", ":")).encode())
            digest.update(b"\n")
    return digest.hexdigest()


def hashes(conn, snapshot_id=None) -> dict:
    """Per-table hashes, one combined state hash, and the totals hash finance cares about."""
    per_table = {t: _table_hash(conn, t, cols, order, snapshot_id) for t, cols, order in TABLES}
    combined = hashlib.sha256(json.dumps(per_table, sort_keys=True).encode()).hexdigest()
    return {"totals_sha256": per_table["day_totals"], "state_sha256": combined, "tables": per_table}


def current_hashes() -> dict:
    """Hashes of the live read models, from one consistent snapshot (ingest keeps running)."""
    with db.pool.connection() as conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return hashes(conn)


# ---- rebuild ----

def rebuild(mode: str = "scratch", verify: bool = True) -> dict:
    """mode 'scratch' replays the whole log; 'snapshot' restores the latest snapshot and replays
    only what came after it. Both must land on the hashes the live tables had.

    verify=False skips hashing the state before and after (a snapshot is still checked before it
    is restored). The benchmark uses it to time the rebuild itself."""
    if mode not in ("scratch", "snapshot"):
        raise RebuildError(422, "mode must be 'scratch' or 'snapshot'")
    started = time.monotonic()
    # READ COMMITTED on purpose: after the lock is granted every statement must see everything
    # that committed while we waited, which a REPEATABLE READ snapshot taken earlier would not.
    with db.pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (db.REBUILD_KEY,))   # pauses ingest + redeem
        before = hashes(conn) if verify else None

        after_seq, snap = 0, None
        if mode == "snapshot":
            snap = _latest_snapshot(cur)
            _verify_snapshot(conn, snap)
            after_seq = snap["upto_seq"]
        _clear(cur)                                           # DELETE, not TRUNCATE: see _clear
        if snap:
            _restore(cur, snap["id"])
        replayed = _replay(conn, after_seq)
        after = hashes(conn) if verify else None

    # which tables the log disagreed with: where to look when a rebuild finds drift
    changed = [t for t in before["tables"] if before["tables"][t] != after["tables"][t]] if verify else None
    return {"mode": mode, "match": (before["state_sha256"] == after["state_sha256"]) if verify else None,
            "changed_tables": changed,
            "events_replayed": replayed, "snapshot_id": snap["id"] if snap else None,
            "seconds": round(time.monotonic() - started, 2), "before": before, "after": after}


def _clear(cur) -> None:
    # DELETE keeps concurrent snapshot readers working; TRUNCATE would wait for them and
    # then break them. Readers keep seeing the old rows until this transaction commits.
    for table, _, _ in TABLES:
        cur.execute(f"DELETE FROM {table}")


def _replay(conn, after_seq: int) -> int:
    """Re-apply events in seq order. Online decisions are reused from events.outcome."""
    n = 0
    work = conn.cursor()
    with conn.cursor(name="replay") as src:
        src.itersize = 2000
        src.execute(f"SELECT {', '.join(REPLAY_COLUMNS)} FROM events WHERE seq > %s ORDER BY seq",
                    (after_seq,))
        for row in src:
            apply(work, dict(zip(REPLAY_COLUMNS, row)))
            n += 1
    return n


# ---- snapshots ----

def take_snapshot() -> dict:
    """Copy every read model at the current watermark. Pauses ingest while it copies."""
    with db.pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (db.REBUILD_KEY,))
        # in-flight batches have finished (we hold the exclusive lock), so max(seq) is complete
        cur.execute("SELECT coalesce(max(seq), 0) FROM events")
        upto = cur.fetchone()[0]
        h = hashes(conn)
        cur.execute("""INSERT INTO snapshots (upto_seq, totals_sha256, state_sha256, table_hashes)
                       VALUES (%s, %s, %s, %s) RETURNING id, created_at""",
                    (upto, h["totals_sha256"], h["state_sha256"], json.dumps(h["tables"])))
        snap_id, created = cur.fetchone()
        for table, cols, _ in TABLES:
            cur.execute(f"INSERT INTO snap_{table} (snapshot_id, {cols}) SELECT %s, {cols} FROM {table}",
                        (snap_id,))
        cur.execute("DELETE FROM snapshots WHERE id NOT IN "
                    "(SELECT id FROM snapshots ORDER BY id DESC LIMIT %s)", (KEEP_SNAPSHOTS,))
    return {"snapshot_id": snap_id, "upto_seq": upto, "created_at": created.isoformat(),
            "totals_sha256": h["totals_sha256"], "state_sha256": h["state_sha256"]}


def _latest_snapshot(cur) -> dict:
    snaps = db.fetch_dicts(cur, "SELECT id, upto_seq, table_hashes FROM snapshots ORDER BY id DESC LIMIT 1")
    if not snaps:
        raise RebuildError(409, "no snapshot to restore: take one first")
    return snaps[0]


def _verify_snapshot(conn, snap: dict) -> None:
    """Refuse a snapshot whose rows no longer match the hashes recorded when it was taken, or that
    was taken before a read model existed (restoring it would silently leave that model empty)."""
    missing = [t for t, _, _ in TABLES if t not in snap["table_hashes"]]
    if missing:
        raise RebuildError(409, f"snapshot {snap['id']} predates {', '.join(missing)}; "
                                "rebuild from scratch and take a new one")
    actual = hashes(conn, snapshot_id=snap["id"])["tables"]
    bad = [t for t, h in snap["table_hashes"].items() if actual[t] != h]
    if bad:
        raise RebuildError(409, f"snapshot {snap['id']} is damaged ({', '.join(bad)}); rebuild from scratch")


def _restore(cur, snap_id: int) -> None:
    for table, cols, _ in TABLES:
        cur.execute(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM snap_{table} WHERE snapshot_id = %s",
                    (snap_id,))
