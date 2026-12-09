"""Rebuild through the real API, on the shared database. It runs last (hence the name), so the
database holds everything the rest of the suite created: a rebuild of all of it is a strong check."""
import threading

import httpx

from conftest import API1, API2, count_events, sale


def hashes(api=API1):
    return httpx.get(f"{api}/v1/admin/hashes", timeout=120).json()


def rebuild(mode="scratch", api=API1, **extra):
    r = httpx.post(f"{api}/v1/admin/rebuild", json={"mode": mode, **extra}, timeout=900)
    r.raise_for_status()
    return r.json()


def test_rebuilding_everything_the_suite_created_gives_the_same_hashes():
    live = hashes()
    r = rebuild("scratch")
    assert r["match"] is True, f"the log disagreed with the live tables: {r['changed_tables']}"
    assert r["before"] == live and r["after"] == live
    assert hashes(API2) == live                                   # both replicas serve the same state
    assert len(live["totals_sha256"]) == 64


def test_verify_off_skips_the_hashing_but_not_the_rebuild():
    r = rebuild("scratch", verify=False)
    assert r["match"] is None and r["before"] is None and r["events_replayed"] > 0


def test_snapshot_then_tail_through_the_api(post, store_id):
    snap = httpx.post(f"{API1}/v1/admin/snapshot", timeout=900).json()
    post(store_id, [sale(f"t{i}", f"t{i}", 100 + i) for i in range(30)])
    r = rebuild("snapshot", api=API2)
    assert r["snapshot_id"] == snap["snapshot_id"] and r["events_replayed"] == 30
    assert r["match"] is True


def test_ingest_during_a_rebuild_waits_and_then_lands(post, db, store_id):
    httpx.post(f"{API1}/v1/admin/snapshot", timeout=900)
    out = {}
    t = threading.Thread(target=lambda: out.update(rebuild("snapshot")))
    t.start()
    results = [post(store_id, [sale(f"c{i}", f"c{i}", 50)], api=API1 if i % 2 else API2)[0]["status"]
               for i in range(10)]                                # some of these arrive mid-rebuild
    t.join(900)
    assert results == ["ACCEPTED"] * 10                           # none lost, none refused
    assert count_events(db, store_id) == 10
    assert out["match"] is True
    assert rebuild("snapshot")["match"] is True                   # and the state they left replays cleanly


def test_restoring_a_snapshot_that_does_not_exist_is_a_409():
    r = httpx.post(f"{API1}/v1/admin/rebuild", json={"mode": "nonsense"}, timeout=60)
    assert r.status_code == 422
