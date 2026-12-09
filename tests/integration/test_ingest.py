import threading

import httpx
import pytest

from conftest import API1, API2, count_events, sale


def statuses(results):
    return [r["status"] for r in results]


def test_same_event_three_times_is_stored_once(post, db, store_id):
    # worked example: e-101 arrives three times, effect is counted once
    assert statuses(post(store_id, [sale()] * 3)) == ["ACCEPTED", "DUPLICATE", "DUPLICATE"]
    assert statuses(post(store_id, [sale()])) == ["DUPLICATE"]
    assert count_events(db, store_id) == 1


def test_resent_batch_changes_nothing(post, db, store_id):
    # lost reply: hub never saw the response and resends the committed batch
    batch = [sale(f"e-{i}", f"s-{i}") for i in range(20)]
    assert set(statuses(post(store_id, batch))) == {"ACCEPTED"}
    assert set(statuses(post(store_id, batch))) == {"DUPLICATE"}
    assert count_events(db, store_id) == 20


def test_same_id_different_content_is_a_conflict(post, db, store_id):
    post(store_id, [sale(amount=1250)])
    res = post(store_id, [sale(amount=9999)])
    assert res[0]["status"] == "REJECTED" and "CONFLICT" in res[0]["reason"]
    assert db.execute("SELECT amount FROM events WHERE store_id=%s", (store_id,)).fetchone()[0] == 1250
    kinds = db.execute("SELECT kind FROM ingest_log WHERE store_id=%s", (store_id,)).fetchall()
    assert kinds == [("CONFLICT",)]


def test_same_instant_in_other_offset_is_still_a_duplicate(post, db, store_id):
    post(store_id, [sale(at="2026-11-23T21:00:00+05:30")])
    res = post(store_id, [sale(at="2026-11-23T15:30:00+00:00")])
    assert statuses(res) == ["DUPLICATE"]


def test_event_ids_are_per_store(post, store_id, other_store):
    post(store_id, [sale()])
    assert statuses(post(other_store, [sale()])) == ["ACCEPTED"]


def test_bad_event_does_not_block_the_batch(post, db, store_id):
    batch = [
        sale("ok-1", "s-1"),
        sale("bad-float", "s-2", amount=12.5),                       # floats are never accepted
        {"event_id": "bad-type", "type": "NOPE", "occurred_at": "2026-11-23T21:00:00+05:30"},
        {"event_id": "bad-naive", "type": "SALE", "sale_id": "s-3", "amount": 5,
         "occurred_at": "2026-11-23T21:00:00"},                      # no time zone
        sale("ok-2", "s-4"),
    ]
    assert statuses(post(store_id, batch)) == ["ACCEPTED", "REJECTED", "REJECTED", "REJECTED", "ACCEPTED"]
    assert count_events(db, store_id) == 2
    n = db.execute("SELECT count(*) FROM ingest_log WHERE store_id=%s AND kind='INVALID'",
                   (store_id,)).fetchone()[0]
    assert n == 3


def test_missing_required_fields_are_rejected(post, store_id):
    res = post(store_id, [{"event_id": "r-1", "type": "RETURN", "amount": 5,
                           "occurred_at": "2026-11-23T21:00:00+05:30"}])
    assert res[0]["status"] == "REJECTED" and "sale_id" in res[0]["reason"]


def test_business_date_rolls_over_at_0200(post, db, store_id):
    post(store_id, [sale("a", "s-a", at="2026-11-24T01:59:00+05:30"),
                    sale("b", "s-b", at="2026-11-24T02:00:00+05:30")])
    rows = db.execute("SELECT event_id, business_date::text FROM events WHERE store_id=%s ORDER BY seq",
                      (store_id,)).fetchall()
    assert rows == [("a", "2026-11-23"), ("b", "2026-11-24")]


def test_oversized_batch_is_refused(store_id):
    events = [sale(f"e-{i}", f"s-{i}") for i in range(501)]
    r = httpx.post(f"{API1}/v1/stores/{store_id}/batches", json={"events": events})
    assert r.status_code == 413


def test_same_batch_hits_both_replicas_at_once(db, store_id):
    batch = [sale(f"e-{i}", f"{store_id}:s-{i}") for i in range(200)]
    out = {}

    def send(name, api):
        out[name] = httpx.post(f"{API1 if api == 1 else API2}/v1/stores/{store_id}/batches",
                               json={"events": batch}, timeout=60).json()["results"]

    threads = [threading.Thread(target=send, args=(n, i)) for n, i in (("a", 1), ("b", 2))]
    [t.start() for t in threads]
    [t.join() for t in threads]

    assert count_events(db, store_id) == 200
    # each event is accepted by exactly one replica and a duplicate on the other
    for a, b in zip(out["a"], out["b"]):
        assert sorted([a["status"], b["status"]]) == ["ACCEPTED", "DUPLICATE"]


def test_health(post):
    assert httpx.get(f"{API1}/health").json()["status"] == "ok"
    assert httpx.get(f"{API2}/health").json()["status"] == "ok"
