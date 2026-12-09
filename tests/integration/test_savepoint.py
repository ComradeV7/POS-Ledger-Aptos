"""The ingest_log trap: a failed event must undo its row but still be logged.

These tests replace apply() with a fake, so they run in a scratch database: events stored with a
fake apply have no read-model effects, and must not pollute the database other tests share."""
import psycopg
import pytest

from conftest import sale, scratch_database
from ledger import apply as apply_mod
from ledger import ingest

STORE = 1


@pytest.fixture
def scratch():
    with scratch_database() as url, psycopg.connect(url, autocommit=True) as conn:
        yield conn


def test_failed_apply_rolls_back_event_but_keeps_log(monkeypatch, scratch):
    def flaky_apply(cur, row):
        if row["event_id"] == "boom":
            raise apply_mod.ApplyError("cannot apply this one")

    monkeypatch.setattr(apply_mod, "apply", flaky_apply)

    results = ingest.ingest_batch(STORE, [sale("a", "s-a"), sale("boom", "s-b"), sale("c", "s-c")])["results"]

    assert [r["status"] for r in results] == ["ACCEPTED", "REJECTED", "ACCEPTED"]
    # the failed event left no row behind...
    ids = [r[0] for r in scratch.execute("SELECT event_id FROM events ORDER BY seq")]
    assert ids == ["a", "c"]
    # ...but its rejection is in the log (written outside the savepoint)
    log = scratch.execute("SELECT event_id, kind FROM ingest_log").fetchall()
    assert log == [("boom", "INVALID")]


def test_rejected_event_can_be_fixed_and_resent(monkeypatch, scratch):
    # because the failed row was rolled back, the same ID is free to be accepted later
    calls = {"n": 0}

    def fail_once(cur, row):
        calls["n"] += 1
        if calls["n"] == 1:
            raise apply_mod.ApplyError("first try fails")

    monkeypatch.setattr(apply_mod, "apply", fail_once)
    x = sale("x", "s-x")
    assert ingest.ingest_batch(STORE, [x])["results"][0]["status"] == "REJECTED"
    assert ingest.ingest_batch(STORE, [x])["results"][0]["status"] == "ACCEPTED"
    assert scratch.execute("SELECT count(*) FROM events").fetchone()[0] == 1
