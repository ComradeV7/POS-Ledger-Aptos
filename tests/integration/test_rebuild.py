import threading
import time
from datetime import datetime, timezone

import psycopg
import pytest

from conftest import original_date_totals, scratch_database, sale
from harness.oracle import compute
from helpers import populate
from ledger import db as ledger_db, giftcards, ingest, rebuild

BASE, STORES = 5_000_000, 25


@pytest.fixture(scope="module")
def world():
    """One populated scratch database shared by the tests that don't destroy its events."""
    with scratch_database() as url:
        stream = populate(BASE, n=3000, stores=STORES)
        yield {"url": url, "stream": stream}


def q(url, sql, params=()):
    with psycopg.connect(url, autocommit=True) as c:
        cur = c.execute(sql, params)
        return cur.fetchall() if cur.description else []     # UPDATE/DELETE return no rows


def event_count(url):
    return q(url, "SELECT count(*) FROM events")[0][0]


# ---- rebuild reproduces the live state, exactly, every time ----

def test_rebuild_from_the_log_reproduces_the_live_read_models(world):
    live = rebuild.current_hashes()
    r = rebuild.rebuild("scratch")
    assert r["match"] is True
    assert r["before"] == live and r["after"] == live            # every table, not just totals
    assert r["events_replayed"] == event_count(world["url"])


def test_rebuilding_twice_gives_the_same_hash(world):
    a, b = rebuild.rebuild("scratch"), rebuild.rebuild("scratch")
    assert a["after"]["totals_sha256"] == b["after"]["totals_sha256"]
    assert a["after"]["state_sha256"] == b["after"]["state_sha256"]


def test_the_rebuilt_totals_are_also_correct_not_just_consistent(world):
    rebuild.rebuild("scratch")
    want = compute(world["stream"])
    with psycopg.connect(world["url"], autocommit=True) as c:
        for store in range(BASE + 1, BASE + STORES + 1):
            expected = {d: v for (s, d), v in want.net.items() if s == store and v}
            assert original_date_totals(c, store) == expected
    assert q(world["url"], "SELECT count(*) FROM adjustments")[0][0] > 0     # late money was in play


def test_every_kind_of_state_was_exercised(world):
    # guard: the equality above means little if the workload never produced these
    kinds = {r[0] for r in q(world["url"], "SELECT DISTINCT flag FROM flags")}
    assert {"CARD_OVERSPEND", "OFFLINE_UNASSIGNED_STORE", "LATE_OVER_48H", "LOYALTY_NEGATIVE"} <= kinds
    assert q(world["url"], "SELECT count(*) FROM loyalty_accounts")[0][0] == 2
    assert q(world["url"], "SELECT count(*) FROM events WHERE type='LOYALTY_BURN' AND outcome='DECLINED'")[0][0] == 1
    dispositions = {r[0] for r in q(world["url"], "SELECT DISTINCT disposition FROM event_audit")}
    assert {"COUNTED", "PARKED_ORPHAN", "UNPARKED_APPLIED", "VOIDED", "LATE_ADJUSTMENT"} <= dispositions
    assert q(world["url"], "SELECT count(*) FROM events WHERE type='GIFTCARD_REDEEM' AND outcome='DECLINED'")[0][0] > 0


def test_rebuild_heals_a_damaged_read_model(world):
    good = rebuild.current_hashes()
    q(world["url"], "UPDATE sale_booked SET booked_minor = booked_minor + 1 WHERE sale_id = "
                    "(SELECT sale_id FROM sale_booked LIMIT 1)")
    q(world["url"], "DELETE FROM flags WHERE flag = 'CARD_OVERSPEND'")
    assert rebuild.current_hashes()["state_sha256"] != good["state_sha256"]

    r = rebuild.rebuild("scratch")
    assert r["match"] is False                                    # it noticed the drift...
    assert r["after"] == good                                     # ...and put the true state back


def test_orphan_audit_trail_is_the_same_after_replay(world):
    # replay must see only the events up to each one, not the future: a parked return stays "parked"
    store = BASE + 900
    ingest.ingest_batch(store, [{"event_id": "r1", "type": "RETURN", "sale_id": f"{store}-s", "amount": 300,
                                 "occurred_at": "2026-11-05T12:00:00+05:30"}])
    ingest.ingest_batch(store, [sale("s1", f"{store}-s", 1000, "2026-11-04T12:00:00+05:30")])
    lines = lambda: q(world["url"], "SELECT event_id, original_date::text, disposition, delta_minor "
                                    "FROM event_audit WHERE store_id=%s ORDER BY event_id, original_date", (store,))
    live = lines()
    assert ("r1", "2026-11-05", "PARKED_ORPHAN", 0) in live
    rebuild.rebuild("scratch")
    assert lines() == live


# ---- readers and writers while a rebuild runs ----

def test_readers_never_see_a_half_built_state_and_are_not_blocked(world):
    url = world["url"]
    expected_rows = q(url, "SELECT count(*) FROM day_totals")[0][0]
    seen, stop = set(), threading.Event()

    def poll():
        with psycopg.connect(url, autocommit=True) as c:
            while not stop.is_set():
                seen.add(c.execute("SELECT count(*) FROM day_totals").fetchone()[0])

    # a long-running snapshot reader: TRUNCATE would make the rebuild wait for it (and then break it)
    reader = psycopg.connect(url)
    reader.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    before = reader.execute("SELECT count(*), sum(regular_net_minor) FROM day_totals").fetchone()

    t = threading.Thread(target=poll)
    t.start()
    started = time.monotonic()
    rebuild.rebuild("scratch")
    took = time.monotonic() - started
    stop.set(); t.join()

    assert reader.execute("SELECT count(*), sum(regular_net_minor) FROM day_totals").fetchone() == before
    reader.close()
    assert seen == {expected_rows}, seen                         # never empty, never partial
    assert took < 60                                              # the open reader did not stall it


def test_rebuild_waits_for_running_batches_and_makes_new_ones_wait_for_it(world):
    url, order = world["url"], []
    holder = psycopg.connect(url, autocommit=True)
    holder.execute("SELECT pg_advisory_lock_shared(%s)", (ledger_db.REBUILD_KEY,))   # an ingest in flight

    t_rebuild = threading.Thread(target=lambda: (rebuild.rebuild("scratch"), order.append("rebuild")))
    t_rebuild.start()
    time.sleep(1.0)
    store = BASE + 901
    t_ingest = threading.Thread(target=lambda: (ingest.ingest_batch(store, [sale("w1", f"{store}-w", 100)]),
                                                order.append("ingest")))
    t_ingest.start()
    time.sleep(1.0)
    assert order == []                                            # both are waiting: lock held

    holder.execute("SELECT pg_advisory_unlock_shared(%s)", (ledger_db.REBUILD_KEY,))
    t_rebuild.join(120); t_ingest.join(120)
    holder.close()
    assert order == ["rebuild", "ingest"]                         # rebuild went first, ingest resumed after
    assert q(url, "SELECT count(*) FROM events WHERE store_id=%s", (store,))[0][0] == 1


# ---- saved decisions are replayed, never re-decided ----

def test_online_outcomes_come_from_the_log_not_from_replay():
    with scratch_database() as url:
        giftcards.issue_card("c1", 3000, [1])
        assert giftcards.redeem_online("c1", "c1:a", 2000, datetime(2026, 12, 9, tzinfo=timezone.utc))["status"] == "APPROVED"
        assert giftcards.get_card("c1")["balance_minor"] == 1000
        # rewrite the saved decision: replay must follow the log, not decide again from the balance
        q(url, "UPDATE events SET outcome = 'DECLINED' WHERE event_id = 'c1:a'")
        rebuild.rebuild("scratch")
        assert giftcards.get_card("c1")["balance_minor"] == 3000


# ---- snapshots ----

def test_snapshot_plus_tail_equals_a_full_rebuild(world):
    url = world["url"]
    snap = rebuild.take_snapshot()
    assert snap["upto_seq"] == q(url, "SELECT max(seq) FROM events")[0][0]

    store = BASE + 902                                            # traffic after the snapshot
    ingest.ingest_batch(store, [sale(f"t{i}", f"{store}-t{i}", 100 + i, "2026-11-05T12:00:00+05:30") for i in range(40)])
    ingest.ingest_batch(store, [{"event_id": "tv", "type": "VOID", "sale_id": f"{store}-t0",
                                 "occurred_at": "2026-11-05T13:00:00+05:30"}])
    tail = q(url, "SELECT count(*) FROM events WHERE seq > %s", (snap["upto_seq"],))[0][0]
    assert tail == 41

    live = rebuild.current_hashes()
    fast = rebuild.rebuild("snapshot")
    assert fast["events_replayed"] == tail and fast["snapshot_id"] == snap["snapshot_id"]
    assert fast["match"] is True and fast["after"] == live        # same state, replaying 41 not thousands

    full = rebuild.rebuild("scratch")
    assert full["events_replayed"] == event_count(url) and full["after"] == fast["after"]


def test_snapshot_with_nothing_new_replays_nothing(world):
    rebuild.take_snapshot()
    r = rebuild.rebuild("snapshot")
    assert r["events_replayed"] == 0 and r["match"] is True


def test_a_damaged_snapshot_is_refused_and_nothing_changes(world):
    snap = rebuild.take_snapshot()
    live = rebuild.current_hashes()
    q(world["url"], "UPDATE snap_day_totals SET regular_net_minor = regular_net_minor + 1 "
                    "WHERE snapshot_id = %s AND ctid = (SELECT min(ctid) FROM snap_day_totals WHERE snapshot_id = %s)",
      (snap["snapshot_id"], snap["snapshot_id"]))
    with pytest.raises(rebuild.RebuildError) as e:
        rebuild.rebuild("snapshot")
    assert e.value.status == 409 and "damaged" in e.value.message
    assert rebuild.current_hashes() == live                       # the refusal rolled everything back
    assert rebuild.rebuild("scratch")["match"] is True            # and the log can still rebuild


def test_only_the_latest_snapshots_are_kept(world):
    for _ in range(rebuild.KEEP_SNAPSHOTS + 2):
        last = rebuild.take_snapshot()
    ids = [r[0] for r in q(world["url"], "SELECT id FROM snapshots ORDER BY id")]
    assert len(ids) == rebuild.KEEP_SNAPSHOTS and ids[-1] == last["snapshot_id"]
    assert q(world["url"], "SELECT count(DISTINCT snapshot_id) FROM snap_day_totals")[0][0] <= rebuild.KEEP_SNAPSHOTS


def test_restoring_without_a_snapshot_is_a_clear_error():
    with scratch_database():
        with pytest.raises(rebuild.RebuildError) as e:
            rebuild.rebuild("snapshot")
        assert e.value.status == 409 and "no snapshot" in e.value.message


def test_an_empty_ledger_rebuilds_to_nothing():
    with scratch_database():
        r = rebuild.rebuild("scratch")
        assert r["events_replayed"] == 0 and r["match"] is True


def test_unknown_mode_is_refused():
    with scratch_database():
        with pytest.raises(rebuild.RebuildError) as e:
            rebuild.rebuild("everything")
        assert e.value.status == 422
