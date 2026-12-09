import threading
from datetime import datetime, timezone

import httpx
import psycopg
import pytest
from hypothesis import given, settings, strategies as st

from conftest import API1, API2, DB_URL, new_store, original_date_totals, sale
from harness.oracle import compute
from ledger import dayclose, db as ledger_db, ingest

MON, TUE, WED = "2026-11-23", "2026-11-24", "2026-11-25"
AT_MON = "2026-11-23T21:00:00+05:30"
AT_WED = "2026-11-25T12:00:00+05:30"


def ev(event_id, kind, sale_id, amount=None, at=AT_MON):
    e = {"event_id": event_id, "type": kind, "sale_id": sale_id, "occurred_at": at}
    if amount is not None:
        e["amount"] = amount
    return e


def close(store, date, api=API1):
    r = httpx.post(f"{api}/v1/stores/{store}/close", json={"date": date}, timeout=30)
    r.raise_for_status()
    return r.json()


def day(store, date, api=API1):
    return httpx.get(f"{api}/v1/stores/{store}/days/{date}", timeout=30).json()


def adjustments(db, store):
    return db.execute("""SELECT original_date::text, posting_date::text, delta_minor, trigger_event_id
                         FROM adjustments WHERE store_id=%s ORDER BY trigger_event_id, original_date""",
                      (store,)).fetchall()


# ---- the worked examples ----

def test_late_sale_after_close_is_an_adjustment_on_the_next_day(post, db, store_id):
    # Monday $10 sells, Monday closes, then a Monday 21:00 sale of $4.50 arrives on Tuesday
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    close(store_id, MON)
    monday_before = day(store_id, MON)
    post(store_id, [sale("late", "s-2", 450, AT_MON)])

    assert day(store_id, MON) == monday_before                       # Monday did not move
    assert monday_before["status"] == "CLOSED" and monday_before["total_minor"] == 1000
    tue = day(store_id, TUE)
    assert (tue["regular_net_minor"], tue["adjustments_minor"], tue["status"]) == (0, 450, "OPEN")
    assert adjustments(db, store_id) == [(MON, TUE, 450, "late")]    # linked to Monday


def test_return_on_a_later_open_day_is_a_normal_return(post, store_id):
    # sell $10 Monday, close Monday, return $4 on Wednesday
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    close(store_id, MON)
    post(store_id, [ev("r", "RETURN", "s-1", 400, AT_WED)])
    assert day(store_id, MON)["total_minor"] == 1000
    wed = day(store_id, WED)
    assert (wed["regular_net_minor"], wed["adjustments_minor"]) == (-400, 0)


def test_return_dated_on_a_closed_day_becomes_an_adjustment(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    close(store_id, MON)
    post(store_id, [ev("r", "RETURN", "s-1", 400, AT_MON)])          # Monday-dated, arrives late
    assert day(store_id, MON)["regular_net_minor"] == 1000
    assert day(store_id, TUE)["adjustments_minor"] == -400
    assert db.execute("SELECT booked_minor FROM sale_booked WHERE sale_id=%s",
                      (f"{store_id}:s-1",)).fetchone()[0] == 600     # booked tracks Monday's true net


def test_void_after_close_reverses_through_an_adjustment(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    close(store_id, MON)
    post(store_id, [ev("v", "VOID", "s-1")])
    assert day(store_id, MON)["total_minor"] == 1000
    assert day(store_id, TUE)["adjustments_minor"] == -1000
    line = db.execute("SELECT disposition, reason FROM event_audit WHERE store_id=%s AND event_id='v'",
                      (store_id,)).fetchone()
    assert line == ("LATE_ADJUSTMENT", f"{MON} was already closed")


# ---- close semantics ----

def test_closing_a_date_closes_every_earlier_date(post, store_id):
    post(store_id, [sale("a", "s-1", 100, AT_MON), sale("b", "s-2", 200, "2026-11-24T12:00:00+05:30")])
    close(store_id, TUE)
    assert day(store_id, MON)["status"] == day(store_id, TUE)["status"] == "CLOSED"
    assert day(store_id, WED)["status"] == "OPEN"
    # a Monday event now lands after the latest closed day (Wednesday), not on Tuesday
    post(store_id, [sale("late", "s-3", 50, AT_MON)])
    assert day(store_id, WED)["adjustments_minor"] == 50


def test_a_closed_day_with_no_sales_still_reports_closed(store_id, post):
    post(store_id, [sale("a", "s-1", 100, AT_MON)])
    close(store_id, WED)
    assert day(store_id, TUE) == {"store_id": store_id, "business_date": TUE, "status": "CLOSED",
                                  "regular_net_minor": 0, "adjustments_minor": 0, "total_minor": 0}


def test_closing_twice_stores_one_event(db, store_id, post):
    post(store_id, [sale("a", "s-1", 100, AT_MON)])
    assert close(store_id, MON)["status"] == "ACCEPTED"
    assert close(store_id, MON)["status"] == "DUPLICATE"
    assert close(store_id, MON, api=API2)["status"] == "DUPLICATE"
    n = db.execute("SELECT count(*) FROM events WHERE store_id=%s AND type='DAY_CLOSED'", (store_id,))
    assert n.fetchone()[0] == 1


def test_both_replicas_closing_at_once_keep_one_copy(db, store_id, post):
    post(store_id, [sale("a", "s-1", 100, AT_MON)])
    out = []
    ts = [threading.Thread(target=lambda api=api: out.append(close(store_id, MON, api)["status"]))
          for api in (API1, API2)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sorted(out) == ["ACCEPTED", "DUPLICATE"]


def test_terminals_cannot_send_a_day_close(post, store_id):
    forged = {"event_id": f"close:{store_id}:{MON}", "type": "DAY_CLOSED", "closes_date": MON,
              "occurred_at": "2026-11-24T02:00:00+05:30"}
    res = post(store_id, [forged])
    assert res[0]["status"] == "REJECTED" and "ledger only" in res[0]["reason"]


def test_day_close_event_validation(store_id):
    r = httpx.post(f"{API1}/v1/stores/{store_id}/close", json={"date": "not-a-date"})
    assert r.status_code == 422


def test_a_closed_row_cannot_be_updated_even_by_sql(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    close(store_id, MON)
    with pytest.raises(psycopg.errors.RaiseException, match="is closed"):
        db.execute("UPDATE day_totals SET regular_net_minor = 1 WHERE store_id=%s AND business_date=%s",
                   (store_id, MON))


def test_sales_in_a_store_are_not_closed_by_another_stores_close(post, store_id, other_store):
    post(store_id, [sale("a", "s-1", 100, AT_MON)])
    post(other_store, [sale("a", "s-1", 100, AT_MON)])
    close(store_id, MON)
    assert day(other_store, MON)["status"] == "OPEN"


# ---- the closer loop ----

@pytest.fixture(scope="module", autouse=True)
def pool():
    ledger_db.open_pool()
    ledger_db.apply_schema()
    yield
    ledger_db.pool.close()


def local(s):
    return datetime.fromisoformat(s)


def test_ready_date_flips_at_0200(pool):
    assert str(dayclose.ready_date(local("2026-11-24T01:59:00+05:30"))) == "2026-11-22"
    assert str(dayclose.ready_date(local("2026-11-24T02:00:00+05:30"))) == "2026-11-23"


def test_closer_closes_finished_days_only(pool, post, store_id):
    post(store_id, [sale("a", "s-1", 100, AT_MON)])
    assert dayclose.close_due(local("2026-11-24T01:59:00+05:30"), stores=[store_id]) == 1  # closes Sun
    assert day(store_id, MON)["status"] == "OPEN"                       # Monday not finished yet
    assert dayclose.close_due(local("2026-11-24T02:00:00+05:30"), stores=[store_id]) == 1
    assert day(store_id, MON)["status"] == "CLOSED"
    assert dayclose.close_due(local("2026-11-24T09:00:00+05:30"), stores=[store_id]) == 0  # nothing left


def test_two_closers_firing_together_leave_one_close(pool, db, post, store_id):
    post(store_id, [sale("a", "s-1", 100, AT_MON)])
    now = local("2026-11-24T02:30:00+05:30")
    for _ in range(2):                                                   # both replicas fire
        dayclose.close_due(now, stores=[store_id])
    n = db.execute("SELECT count(*) FROM events WHERE store_id=%s AND event_id=%s",
                   (store_id, f"close:{store_id}:{MON}")).fetchone()[0]
    assert n == 1
    assert db.execute("SELECT count(*) FROM ingest_log WHERE store_id=%s AND kind='CONFLICT'",
                      (store_id,)).fetchone()[0] == 0                    # a duplicate, never a conflict


# ---- property: closes at any point, any order => original-date totals still exact ----

actions = st.lists(
    st.one_of(
        st.tuples(st.just("ev"), st.sampled_from(["SALE", "RETURN", "VOID"]), st.integers(0, 3),
                  st.integers(1, 3000), st.integers(0, 3)),
        st.tuples(st.just("close"), st.integers(0, 3))),
    min_size=1, max_size=30)


@given(actions, st.randoms(use_true_random=False))
@settings(max_examples=60, deadline=None)
def test_closes_never_change_the_true_net_or_closed_days(raw, rnd):
    store = new_store()
    events, sales, plan = [], set(), []
    for i, a in enumerate(raw):
        if a[0] == "close":
            plan.append(("close", f"2026-11-{20 + a[1]}"))
            continue
        _, kind, n, amount, d = a
        sid = f"{store}-s{n}"
        if kind == "SALE":
            if sid in sales:
                continue
            sales.add(sid)
        e = {"event_id": f"e{i}", "type": kind, "sale_id": sid,
             "occurred_at": f"2026-11-{20 + d}T12:00:00+05:30"}
        if kind != "VOID":
            e["amount"] = amount
        events.append(e)
        plan.append(("ev", e))
        if rnd.random() < 0.3:
            plan.append(("ev", e))                                       # a resend

    frozen = {}                                                         # closed day -> figures at close
    with psycopg.connect(DB_URL, autocommit=True) as conn:
        for kind, item in plan:
            if kind == "ev":
                ingest.ingest_batch(store, [item])
            else:
                ingest.ingest_batch(store, [dayclose.close_event(store, datetime.fromisoformat(item).date())],
                                    internal=True)
                for d, st_, r, a in conn.execute(
                        "SELECT business_date::text, status, regular_net_minor, adjustments_minor "
                        "FROM day_totals WHERE store_id=%s AND status='CLOSED'", (store,)):
                    frozen.setdefault(d, (r, a))
        # a closed day's stored figures never change after it closed
        for d, r, a in conn.execute("SELECT business_date::text, regular_net_minor, adjustments_minor "
                                    "FROM day_totals WHERE store_id=%s AND status='CLOSED'", (store,)):
            assert (r, a) == frozen[d]
        want = compute((store, e) for e in events)
        assert original_date_totals(conn, store) == {k[1]: v for k, v in want.net.items() if v}
