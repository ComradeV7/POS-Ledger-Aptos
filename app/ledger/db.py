from pathlib import Path

from psycopg_pool import ConnectionPool

from . import config

# Advisory lock keys. Shared and exclusive take the same key on purpose.
REBUILD_KEY = 7_000_001     # ingest: shared, rebuild/snapshot: exclusive
STORE_LOCK_CLASS = 1        # two-int form: (class, store_id)
ACCOUNT_LOCK_CLASS = 2      # two-int form: (class, hash of loyalty account id)
SCHEMA_LOCK_KEY = 7_000_002

pool: ConnectionPool | None = None


def open_pool(url: str | None = None) -> ConnectionPool:
    """url is only passed by tests and the benchmark, to work on a scratch database."""
    global pool
    pool = ConnectionPool(url or config.DATABASE_URL, min_size=2, max_size=20, open=True,
                          kwargs={"autocommit": True})  # we open transactions explicitly
    pool.wait()
    return pool


def apply_schema() -> None:
    sql = (Path(__file__).parent / "schema.sql").read_text()
    with pool.connection() as conn:
        # two replicas start together; only one runs the DDL at a time
        conn.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_LOCK_KEY,))
        try:
            conn.execute(sql)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_LOCK_KEY,))


def fetch_dicts(cur, sql: str, params=()) -> list[dict]:
    cur.execute(sql, params)
    names = [d.name for d in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def lock_for_ingest(cur, store_id: int) -> None:
    """Shared rebuild lock first, then the store lock. Same order everywhere."""
    cur.execute("SELECT pg_advisory_xact_lock_shared(%s)", (REBUILD_KEY,))
    # one store is processed serially, so seq order matches commit order within a store
    cur.execute("SELECT pg_advisory_xact_lock(%s, %s)", (STORE_LOCK_CLASS, store_id))


def notify_changed(cur) -> None:
    """Wake live-stream listeners when this transaction commits (a rollback sends nothing)."""
    cur.execute("SELECT pg_notify('ledger', '')")
