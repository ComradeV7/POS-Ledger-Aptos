import threading

import httpx
import psycopg
import pytest

from conftest import API1, API2, DB_URL, new_store, sale
from helpers import populate
from conftest import scratch_database
from ledger import db as ledger_db

MON, TUE = "2026-11-23", "2026-11-24"
AT_MON = "2026-11-23T21:00:00+05:30"
RECEIVED = "2026-11-24T00:00:00+00:00"      # pretend "now" is the day after, so nothing is 48h late


def explain(store, date, api=API1, **params):
    r = httpx.get(f"{api}/v1/stores/{store}/days/{date}/explain", params=params, timeout=30)
    r.raise_for_status()
    return r.json()


def close(store, date):
    httpx.post(f"{API1}/v1/stores/{store}/close", json={"date": date}, timeout=30).raise_for_status()


def flags(path="/v1/flags", **params):
    r = httpx.get(f"{API1}{path}", params=params, timeout=30)
    r.raise_for_status()
    return r.json()


# ---- explain ----

def test_explain_lists_every_line_and_reconciles(post, store_id):
    post(store_id, [sale("a", "s-1", 1000, AT_MON), sale("b", "s-2", 500, AT_MON),
                    {"event_id": "r", "type": "RETURN", "sale_id": "s-1", "amount": 200, "occurred_at": AT_MON}])
    x = explain(store_id, MON)
    assert x["total_minor"] == 1300 and x["reconciles"] is True and x["line_count"] == 3
    assert [(l["event_id"], l["delta_minor"], l["kind"]) for l in x["lines"]] == \
        [("a", 1000, "REGULAR"), ("b", 500, "REGULAR"), ("r", -200, "REGULAR")]
    assert x["linked_adjustments"] == [] and x["duplicates_ignored"] == 0


def test_late_sale_explains_both_days(post, store_id):
    """Monday closed, then a Monday sale arrives: Tuesday's total shows it as an adjustment line that
    points back at Monday, and Monday lists it as linked money without having changed."""
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    close(store_id, MON)
    post(store_id, [sale("late", "s-2", 450, AT_MON)])

    tue = explain(store_id, TUE)
    assert (tue["regular_net_minor"], tue["adjustments_minor"], tue["total_minor"]) == (0, 450, 450)
    assert tue["reconciles"] is True
    (line,) = tue["lines"]
    assert (line["event_id"], line["kind"], line["original_date"], line["disposition"]) == \
        ("late", "ADJUSTMENT", MON, "LATE_ADJUSTMENT")
    assert MON in line["reason"] and "closed" in line["reason"]

    mon = explain(store_id, MON)
    assert mon["status"] == "CLOSED" and mon["total_minor"] == 1000 and mon["reconciles"] is True
    assert [(a["event_id"], a["posting_date"], a["delta_minor"]) for a in mon["linked_adjustments"]] == [("late", TUE, 450)]
    assert mon["net_including_linked_adjustments_minor"] == 1450


def test_duplicates_are_counted_not_listed(post, store_id):
    post(store_id, [sale("a", "s-1", 1000, AT_MON)])
    for api in (API1, API2):
        post(store_id, [sale("a", "s-1", 1000, AT_MON)], api=api)
    x = explain(store_id, MON)
    assert x["duplicates_ignored"] == 2 and x["line_count"] == 1 and x["total_minor"] == 1000


def test_parked_return_is_explained_with_zero_money(post, store_id):
    post(store_id, [{"event_id": "r", "type": "RETURN", "sale_id": "s-1", "amount": 300, "occurred_at": AT_MON}])
    x = explain(store_id, MON)
    assert x["total_minor"] == 0 and x["reconciles"] is True
    assert [(l["disposition"], l["delta_minor"]) for l in x["lines"]] == [("PARKED_ORPHAN", 0)]


def test_empty_and_unknown_days_reconcile_at_zero(store_id):
    x = explain(store_id, MON)
    assert (x["total_minor"], x["line_count"], x["lines"], x["reconciles"], x["status"]) == (0, 0, [], True, "OPEN")


def test_paging_does_not_change_the_reconciliation(post, store_id):
    post(store_id, [sale(f"e{i:02d}", f"s-{i}", 100 + i, AT_MON) for i in range(12)])
    whole = explain(store_id, MON)
    pages = [explain(store_id, MON, limit=5, offset=o) for o in (0, 5, 10)]
    assert [len(p["lines"]) for p in pages] == [5, 5, 2]
    assert [l for p in pages for l in p["lines"]] == whole["lines"]
    assert all(p["reconciles"] and p["line_count"] == 12 for p in pages)


def test_bad_paging_is_a_422(store_id):
    for params in ({"limit": 0}, {"limit": 100_000}, {"offset": -1}):
        r = httpx.get(f"{API1}/v1/stores/{store_id}/days/{MON}/explain", params=params, timeout=30)
        assert r.status_code == 422


def test_explain_reconciles_for_every_store_day_of_a_noisy_workload():
    """The doc's promise: line items sum to the stored total, for every day of every store."""
    with scratch_database() as url:
        populate(6_000_000, n=2500, stores=15)
        with psycopg.connect(url, autocommit=True) as c:
            days = c.execute("SELECT DISTINCT store_id, business_date FROM day_totals "
                             "UNION SELECT store_id, original_date FROM adjustments").fetchall()
        assert len(days) > 50
        from ledger import reports
        bad = [(s, d) for s, d in days if not reports.explain_day(s, d)["reconciles"]]
        assert bad == []


def test_explaining_while_batches_commit_never_shows_a_torn_day(post, store_id):
    """Each batch moves the total and its lines together; a REPEATABLE READ reader must always agree."""
    stop, torn = threading.Event(), []

    def writer():
        i = 0
        while not stop.is_set():
            post(store_id, [sale(f"w{i}-{k}", f"s-{i}-{k}", 10, AT_MON) for k in range(20)])
            i += 1

    t = threading.Thread(target=writer)
    t.start()
    try:
        for _ in range(60):
            x = explain(store_id, MON, api=(API1, API2)[_ % 2], limit=1)
            if not x["reconciles"]:
                torn.append(x)
    finally:
        stop.set()
        t.join()
    assert torn == []


# ---- flags ----

def test_flags_carry_store_and_business_date_and_filter(post, store_id, other_store):
    post(store_id, [{"event_id": "r", "type": "RETURN", "sale_id": "s-1", "amount": 50, "occurred_at": AT_MON},
                    sale("a", "s-1", 100, AT_MON)], received_at=RECEIVED)
    post(store_id, [{"event_id": "r2", "type": "RETURN", "sale_id": "s-1", "amount": 80, "occurred_at": AT_MON}],
         received_at=RECEIVED)                                      # 130 back on a 100 sale: over-return
    post(other_store, [sale("o", "s-9", 100, "2026-11-20T12:00:00+05:30")], received_at=RECEIVED)   # >48h late

    mine = flags(f"/v1/stores/{store_id}/flags")
    assert mine["counts"] == {"OVER_RETURN": 1} and mine["total"] == 1
    f = mine["flags"][0]
    assert (f["store_id"], f["business_date"], f["subject_id"]) == (store_id, MON, f"{store_id}:s-1")

    assert flags(f"/v1/stores/{other_store}/flags")["counts"] == {"LATE_OVER_48H": 1}
    assert flags(f"/v1/stores/{store_id}/flags", flag="LATE_OVER_48H")["total"] == 0
    assert flags(f"/v1/stores/{store_id}/flags", date_from=TUE)["total"] == 0
    assert flags(f"/v1/stores/{store_id}/flags", date_from=MON, date_to=MON)["total"] == 1
    assert flags(store_id=other_store)["counts"] == {"LATE_OVER_48H": 1}     # the fleet-wide endpoint


def test_flags_paging(post, store_id):
    post(store_id, [{"event_id": f"o{i}", "type": "LOYALTY_BURN", "account_id": f"acct-{store_id}-{i}", "points": 5,
                     "occurred_at": AT_MON} for i in range(7)], received_at=RECEIVED)
    page = flags(f"/v1/stores/{store_id}/flags", limit=3, offset=6)
    assert page["total"] == 7 and len(page["flags"]) == 1
    assert httpx.get(f"{API1}/v1/flags", params={"limit": 0}, timeout=30).status_code == 422


def test_flag_for_a_rejected_event_is_not_invented(post, store_id):
    post(store_id, [{"event_id": "bad", "type": "SALE", "occurred_at": AT_MON}], received_at=RECEIVED)
    assert flags(f"/v1/stores/{store_id}/flags")["total"] == 0
