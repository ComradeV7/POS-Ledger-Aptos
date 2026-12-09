import itertools
import random
import threading
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from conftest import API1, API2, new_store
from harness import oracle

AT = "2026-12-09T10:00:00+00:00"
_ids = itertools.count(1)


@pytest.fixture
def account():
    return f"acct-{new_store()}"


def earn(points, account, event_id=None):
    return {"event_id": event_id or f"ev-{next(_ids)}", "type": "LOYALTY_EARN", "account_id": account,
            "points": points, "occurred_at": AT}


def burn_event(points, account, event_id=None):
    return {"event_id": event_id or f"ev-{next(_ids)}", "type": "LOYALTY_BURN", "account_id": account,
            "points": points, "occurred_at": AT}


def balance(account, api=API1):
    return httpx.get(f"{api}/v1/loyalty/{account}", timeout=30).json()["balance_points"]


def burn_online(account, key, points, api=API1):
    return httpx.post(f"{api}/v1/loyalty/{account}/burn", timeout=30,
                      json={"event_id": f"{account}:{key}", "points": points, "occurred_at": AT})


def negative_flags(account, store):
    r = httpx.get(f"{API1}/v1/stores/{store}/flags", params={"flag": "LOYALTY_NEGATIVE"}, timeout=30).json()
    return [f for f in r["flags"] if f["subject_id"] == account]


# ---- convergence and the negative-balance policy ----

def test_500_minus_300_minus_300_is_minus_100_in_every_order(post):
    for i, order in enumerate(itertools.permutations([("e", 500), ("b", 300), ("c", 300)])):
        store, acct = new_store(), f"acct-perm-{new_store()}"
        events = [earn(p, acct, f"{k}{j}") if k == "e" else burn_event(p, acct, f"{k}{j}")
                  for j, (k, p) in enumerate(order)]
        for e in events:                      # one batch per event: the worst case for ordering
            post(store, [e])
        assert balance(acct) == -100, order
        assert len(negative_flags(acct, store)) == 1


def test_negative_flag_clears_when_earns_repay_the_debt(post, store_id, account):
    post(store_id, [earn(500, account, "a"), burn_event(300, account, "b"), burn_event(300, account, "c")])
    flags = negative_flags(account, store_id)
    assert len(flags) == 1 and flags[0]["detail"] == "balance -100"

    post(store_id, [earn(100, account, "d")])         # exactly back to zero
    assert balance(account) == 0 and negative_flags(account, store_id) == []

    post(store_id, [burn_event(1, account, "e")])     # and it can go negative again
    assert len(negative_flags(account, store_id)) == 1


def test_online_burn_is_declined_while_negative_and_approved_after_repaying(post, store_id, account):
    post(store_id, [earn(500, account, "a"), burn_event(300, account, "b"), burn_event(300, account, "c")])
    declined = burn_online(account, "k1", 1)
    assert declined.json()["status"] == "DECLINED" and declined.json()["balance_points"] == -100

    post(store_id, [earn(250, account, "d")])         # balance 150
    ok = burn_online(account, "k2", 100).json()
    assert ok["status"] == "APPROVED" and ok["balance_points"] == 50
    assert burn_online(account, "k3", 51).json()["status"] == "DECLINED"


def test_a_declined_online_burn_changes_nothing_and_stays_declined_on_retry(post, store_id, account):
    post(store_id, [earn(100, account, "a")])
    first = burn_online(account, "k", 500).json()
    assert first["status"] == "DECLINED" and balance(account) == 100
    post(store_id, [earn(1000, account, "b")])        # now it would be affordable...
    again = burn_online(account, "k", 500, api=API2).json()
    assert again["status"] == "DECLINED" and again["replayed"] is True     # ...but the decision stands
    assert balance(account) == 1100


def test_online_burn_retries_are_idempotent_across_replicas(post, store_id, account):
    post(store_id, [earn(100, account, "a")])
    results = [burn_online(account, "k", 60, api=api).json() for api in (API1, API2, API1)]
    assert [r["status"] for r in results] == ["APPROVED"] * 3
    assert [r["replayed"] for r in results] == [False, True, True]
    assert balance(account) == 40


def test_changed_retry_of_an_online_burn_is_a_conflict(post, store_id, account):
    post(store_id, [earn(100, account, "a")])
    assert burn_online(account, "k", 10).status_code == 200
    assert burn_online(account, "k", 20).status_code == 409


def test_bad_online_burns_are_rejected(account):
    assert burn_online(account, "k", 0).status_code == 422
    assert burn_online(account, "k", -5).status_code == 422
    r = httpx.post(f"{API1}/v1/loyalty/{account}/burn", timeout=30,
                   json={"event_id": "x", "points": 1.5, "occurred_at": AT})
    assert r.status_code == 422


def test_concurrent_online_burns_never_overdraw(post, store_id, account):
    post(store_id, [earn(100, account, "a")])
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda i: burn_online(account, f"k{i}", 30, api=(API1, API2)[i % 2]).json(),
                                range(8)))
    approved = [r for r in results if r["status"] == "APPROVED"]
    assert len(approved) == 3 and balance(account) == 10          # 100 // 30


def test_unknown_account_has_zero_points():
    r = httpx.get(f"{API1}/v1/loyalty/nobody-{new_store()}", timeout=30).json()
    assert (r["balance_points"], r["negative"]) == (0, False)


def test_loyalty_does_not_touch_money(post, store_id, account, db):
    post(store_id, [earn(500, account, "a"), burn_event(900, account, "b")])
    assert db.execute("SELECT count(*) FROM day_totals WHERE store_id=%s", (store_id,)).fetchone()[0] == 0
    assert db.execute("SELECT count(*) FROM sale_booked WHERE sale_id LIKE %s", (f"{store_id}:%",)).fetchone()[0] == 0


def test_duplicate_loyalty_events_count_once(post, store_id, account):
    e = earn(70, account, "dup")
    for api in (API1, API2, API1):
        post(store_id, [e], api=api)
    assert balance(account) == 70


def test_loyalty_event_missing_fields_is_rejected_alone(post, store_id, account):
    bad = {"event_id": "bad", "type": "LOYALTY_EARN", "occurred_at": AT}
    results = post(store_id, [earn(5, account, "ok"), bad])
    assert [r["status"] for r in results] == ["ACCEPTED", "REJECTED"]
    assert balance(account) == 5


def test_opposite_lock_order_batches_do_not_deadlock(post):
    """Two stores touch accounts A and B in opposite order, many times, at once."""
    s1, s2 = new_store(), new_store()
    a, b = f"acct-A-{new_store()}", f"acct-B-{new_store()}"
    errors = []

    def run(store, first, second, api):
        try:
            for i in range(25):
                post(store, [earn(1, first, f"{i}a"), earn(1, second, f"{i}b")], api=api)
        except Exception as e:          # noqa: BLE001 - any failure is a test failure
            errors.append(e)

    threads = [threading.Thread(target=run, args=(s1, a, b, API1)), threading.Thread(target=run, args=(s2, b, a, API2))]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    assert balance(a) == balance(b) == 50


# ---- property: any shuffle, any duplication, same balance as the oracle ----

@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(deltas=st.lists(st.integers(-400, 400).filter(bool), min_size=1, max_size=12),
       seed=st.integers(0, 10_000), dup=st.integers(0, 3))
def test_balance_matches_oracle_under_shuffle_and_duplication(post, deltas, seed, dup):
    store, acct = new_store(), f"acct-prop-{new_store()}"
    events = [earn(d, acct, f"e{i}") if d > 0 else burn_event(-d, acct, f"e{i}") for i, d in enumerate(deltas)]
    sent = events + random.Random(seed).sample(events, min(dup, len(events)))
    random.Random(seed + 1).shuffle(sent)
    chunks = [sent[i:i + 3] for i in range(0, len(sent), 3)]
    for i, chunk in enumerate(chunks):
        post(store, chunk, api=(API1, API2)[i % 2])

    want = oracle.compute((store, e) for e in sent)
    assert balance(acct) == want.loyalty[acct] == sum(deltas)
    assert bool(negative_flags(acct, store)) == (("LOYALTY_NEGATIVE", acct) in want.flags)
