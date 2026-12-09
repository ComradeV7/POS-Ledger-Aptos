"""The app against the independent oracle: the 'correct net daily totals' check."""
import random

import psycopg
import pytest
from hypothesis import given, settings, strategies as st

from conftest import DB_URL, API1, API2, new_store
from harness.generate import generate
from harness.oracle import compute
from ledger import db as ledger_db
from ledger import ingest

OWNED = ("OVER_RETURN", "RETURN_AGAINST_VOID")


def db_state(db, lo, hi):
    """Day totals and booking flags the app holds for stores lo..hi."""
    totals = {(s, d.isoformat()): r + a for s, d, r, a in db.execute(
        """SELECT store_id, business_date, regular_net_minor, adjustments_minor FROM day_totals
           WHERE store_id BETWEEN %s AND %s""", (lo, hi))}
    flags = set(db.execute(
        """SELECT flag, subject_id FROM flags WHERE flag = ANY(%s) AND sale_id IN
           (SELECT sale_id FROM events WHERE store_id BETWEEN %s AND %s)""", (list(OWNED), lo, hi)))
    return {k: v for k, v in totals.items() if v}, flags


def test_generated_workload_matches_oracle(post, db):
    import httpx
    base = new_store()
    w = generate(8_000, seed=11, stores=40, outages=5, store_base=base)
    want = compute(w.stream())

    with httpx.Client(timeout=60) as client:
        for i, b in enumerate(w.batches):                      # shuffled, duplicated, late
            api = API1 if i % 2 == 0 else API2                 # alternate replicas
            r = client.post(f"{api}/v1/stores/{b.store_id}/batches",
                            json={"events": b.events, "received_at": b.arrive_at.isoformat()})
            r.raise_for_status()

    totals, flags = db_state(db, base + 1, base + 40)
    assert totals == {k: v for k, v in want.net.items() if v}
    assert flags == {(f, s) for f, s in want.flags}
    assert db.execute("SELECT count(*) FROM flags WHERE flag='LATE_OVER_48H' AND subject_id ~ %s",
                      (f"^({'|'.join(str(base + i) for i in range(1, 41))}):",)).fetchone()[0] == 0


def test_workload_with_day_closes_matches_oracle(db):
    """Late events land after their day closed: closed days must not move, and for every
    original date regular + linked adjustments must equal the true net."""
    import httpx
    from conftest import original_date_totals
    from harness.generate import with_closes

    base = new_store()
    stores = list(range(base + 1, base + 41))
    w = with_closes(generate(8_000, seed=12, stores=40, outages=5, store_base=base), stores)
    want = compute(w.stream())

    frozen = {}
    closed_sql = ("SELECT store_id, business_date, regular_net_minor, adjustments_minor FROM day_totals "
                  "WHERE store_id BETWEEN %s AND %s AND status = 'CLOSED'")
    with httpx.Client(timeout=60) as client:
        for i, b in enumerate(w.batches):
            api = API1 if i % 2 == 0 else API2
            if b.close_date:
                client.post(f"{api}/v1/stores/{b.store_id}/close", json={"date": b.close_date}) \
                    .raise_for_status()
                for s, d, r, a in db.execute(closed_sql, (base + 1, base + 40)):
                    frozen.setdefault((s, d), (r, a))          # figures the moment it closed
            else:
                client.post(f"{api}/v1/stores/{b.store_id}/batches",
                            json={"events": b.events, "received_at": b.arrive_at.isoformat()}) \
                    .raise_for_status()

    for store in stores:
        expected = {d: v for (s, d), v in want.net.items() if s == store and v}
        assert original_date_totals(db, store) == expected
    now_closed = {(s, d): (r, a) for s, d, r, a in db.execute(closed_sql, (base + 1, base + 40))}
    assert now_closed == frozen                                  # no closed day ever changed
    n_adj = db.execute("SELECT count(*) FROM adjustments WHERE store_id BETWEEN %s AND %s",
                       (base + 1, base + 40)).fetchone()[0]
    assert n_adj > 0                                             # the scenario really had late money


# --- property: any order, any resends, any batching => same answer as the oracle ---

@pytest.fixture(scope="module", autouse=True)
def pool():
    ledger_db.open_pool()
    ledger_db.apply_schema()
    yield
    ledger_db.pool.close()


raw_events = st.lists(
    st.tuples(st.sampled_from(["SALE", "RETURN", "VOID"]), st.integers(0, 3),
              st.integers(1, 3000), st.integers(0, 3)),
    min_size=1, max_size=25)


@given(raw_events, st.randoms(use_true_random=False))
@settings(max_examples=60, deadline=None)
def test_any_arrival_order_matches_oracle(raw, rnd):
    store = new_store()
    events, sales = [], set()
    for i, (kind, n, amount, day) in enumerate(raw):
        sid = f"{store}-s{n}"
        if kind == "SALE":
            if sid in sales:
                continue
            sales.add(sid)
        e = {"event_id": f"e{i}", "type": kind, "sale_id": sid,
             "occurred_at": f"2026-11-{20 + day}T12:00:00+05:30"}
        if kind != "VOID":
            e["amount"] = amount
        events.append(e)

    stream = events + rnd.sample(events, len(events) // 2)     # resends
    rnd.shuffle(stream)
    i = 0
    while i < len(stream):                                      # random batch boundaries
        n = rnd.randint(1, 6)
        ingest.ingest_batch(store, stream[i:i + n])
        i += n

    want = compute((store, e) for e in events)
    with psycopg.connect(DB_URL, autocommit=True) as conn:
        totals, flags = db_state(conn, store, store)
    assert totals == {k: v for k, v in want.net.items() if v}
    assert flags == want.flags
