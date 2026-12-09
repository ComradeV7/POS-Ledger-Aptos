import itertools
import os
import random
import uuid
from contextlib import contextmanager

import httpx
import psycopg
import pytest

API1, API2 = os.environ["API1_URL"], os.environ["API2_URL"]
DB_URL = os.environ["DATABASE_URL"]

_stores = itertools.count(random.randint(10_000, 900_000_000), 1000)


@contextmanager
def scratch_database():
    """A throwaway database with the schema applied and the ledger's pool pointed at it.

    Rebuild and snapshots are global operations, so their heavy tests run here instead of on the
    shared database every other test uses."""
    from ledger import db as ledger_db
    previous = ledger_db.pool                  # a test may nest this inside another scratch database
    name = f"scratch_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(DB_URL, autocommit=True)
    admin.execute(f"CREATE DATABASE {name}")
    url = DB_URL.rsplit("/", 1)[0] + f"/{name}"
    ledger_db.open_pool(url)
    try:
        ledger_db.apply_schema()
        yield url
    finally:
        ledger_db.pool.close()
        ledger_db.pool = previous
        admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
        admin.close()


def new_store() -> int:
    """A fresh store id (ids are spaced apart so tests can use store+1.. freely)."""
    return next(_stores)


@pytest.fixture(scope="session", autouse=True)
def closer_is_off():
    """The real 02:00 closer would close the fixed past dates tests use. `make test` turns it off."""
    for api in (API1, API2):
        health = httpx.get(f"{api}/health", timeout=30).json()
        assert health["auto_close"] is False, "start the stack with AUTO_CLOSE=0 (make test)"


@pytest.fixture
def store_id() -> int:
    """A fresh store per test, so tests never see each other's rows."""
    return new_store()


@pytest.fixture
def other_store() -> int:
    return new_store()


@pytest.fixture
def db():
    with psycopg.connect(DB_URL, autocommit=True) as conn:
        yield conn


@pytest.fixture
def post():
    """post(store, events, api=API1, received_at=None, full=False) -> list of per-event results
    (or the whole reply with card balances when full=True).

    Sale ids are globally unique in the real system, so this prefixes them with the store:
    test code writes "s-1" and the ledger sees "<store>:s-1".
    """
    with httpx.Client(timeout=60) as client:
        def _post(store, events, api=API1, received_at=None, full=False):
            events = [{**e, "sale_id": f"{store}:{e['sale_id']}"} if e.get("sale_id") else e
                      for e in events]
            body = {"events": events}
            if received_at:
                body["received_at"] = received_at
            r = client.post(f"{api}/v1/stores/{store}/batches", json=body)
            r.raise_for_status()
            return r.json() if full else r.json()["results"]
        yield _post


def sale(event_id="e-101", sale_id="s-1", amount=1250, at="2026-11-23T21:00:00+05:30"):
    return {"event_id": event_id, "type": "SALE", "sale_id": sale_id,
            "amount": amount, "occurred_at": at}


def original_date_totals(conn, store):
    """Regular total plus adjustments linked to each original date. After day closes, this (not
    the per-posting-day total) is what must equal the true net."""
    out = {}
    for d, r in conn.execute("SELECT business_date, regular_net_minor FROM day_totals WHERE store_id=%s",
                             (store,)):
        out[d.isoformat()] = out.get(d.isoformat(), 0) + r
    for d, a in conn.execute("SELECT original_date, sum(delta_minor) FROM adjustments WHERE store_id=%s "
                             "GROUP BY original_date", (store,)):
        out[d.isoformat()] = out.get(d.isoformat(), 0) + a
    return {k: v for k, v in out.items() if v}


def count_events(db, store):
    return db.execute("SELECT count(*) FROM events WHERE store_id=%s", (store,)).fetchone()[0]
