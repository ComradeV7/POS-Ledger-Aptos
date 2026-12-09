import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import psycopg
import pytest

from conftest import API1, API2, DB_URL, new_store, sale

MON, TUE = "2026-11-23", "2026-11-24"
AT_MON = "2026-11-23T21:00:00+05:30"
RECEIVED = "2026-11-24T00:00:00+00:00"          # "now" is the day after, so nothing is flagged late


class Listener:
    """Reads /v1/stream in a thread and keeps every message: (event, id, data)."""

    def __init__(self, api=API1, headers=None, **params):
        self.messages, self.error, self.last_id, self._resp = [], None, None, None
        self._args = (f"{api}/v1/stream", params, headers or {})
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        assert self.wait(lambda: any(m[0] == "hello" for m in self.messages)), self.error

    def _run(self):
        url, params, headers = self._args
        try:
            with httpx.Client(timeout=httpx.Timeout(10, read=None)) as client, \
                    client.stream("GET", url, params=params, headers=headers) as r:
                self._resp = r
                event = eid = None
                data = []
                for line in r.iter_lines():
                    if line.startswith(":"):
                        continue
                    if line == "":
                        if event:
                            self.messages.append((event, eid, json.loads("\n".join(data))))
                            self.last_id = eid or self.last_id
                        event, eid, data = None, None, []
                        continue
                    key, _, value = line.partition(": ")
                    if key == "event":
                        event = value
                    elif key == "id":
                        eid = value
                    elif key == "data":
                        data.append(value)
        except Exception as e:                     # noqa: BLE001 - closing the stream ends the read
            self.error = e

    def wait(self, predicate, timeout=15):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if predicate():
                return True
            time.sleep(0.05)
        return False

    def events(self):
        return [e for kind, _, d in list(self.messages) if kind == "ledger" for e in d["events"]]

    def days(self):
        """What a page would show: the latest figure sent for each store-day."""
        out = {}
        for kind, _, d in list(self.messages):
            if kind == "ledger":
                for day in d["days"]:
                    out[(day["store_id"], day["business_date"])] = day
        return out

    def counts(self):
        return [d["flag_counts"] for kind, _, d in list(self.messages) if kind == "ledger"][-1]

    def close(self):
        try:
            self._resp.close()
        except Exception:                          # noqa: BLE001
            pass
        self._thread.join(5)


@pytest.fixture
def listen():
    made = []

    def _make(**kw):
        listener = Listener(**kw)
        made.append(listener)
        return listener
    yield _make
    for listener in made:
        listener.close()


def close_day(store, date):
    httpx.post(f"{API1}/v1/stores/{store}/close", json={"date": date}, timeout=30).raise_for_status()


def ret(event_id, sale_id, amount):
    return {"event_id": event_id, "type": "RETURN", "sale_id": sale_id, "amount": amount, "occurred_at": AT_MON}


# ---- what a message carries ----

def test_a_batch_arrives_with_its_effect_on_the_books(post, listen, store_id):
    ls = listen(store_id=store_id, backfill=0)
    post(store_id, [sale("a", "s-1", 1000, AT_MON), ret("r", "s-1", 300)], received_at=RECEIVED)
    assert ls.wait(lambda: len(ls.events()) == 2), ls.messages

    by_id = {e["event_id"]: e for e in ls.events()}
    assert [(l["disposition"], l["delta_minor"]) for l in by_id["a"]["lines"]] == [("COUNTED", 1000)]
    assert [(l["disposition"], l["delta_minor"]) for l in by_id["r"]["lines"]] == [("COUNTED", -300)]
    day = ls.days()[(store_id, MON)]
    assert (day["status"], day["regular_net_minor"], day["adjustments_minor"], day["total_minor"]) == ("OPEN", 700, 0, 700)


def test_late_money_shows_on_both_days_and_the_close_shows_as_closed(post, listen, store_id):
    post(store_id, [sale("a", "s-1", 1000, AT_MON)], received_at=RECEIVED)
    ls = listen(store_id=store_id, backfill=0)
    close_day(store_id, MON)
    assert ls.wait(lambda: any(e["type"] == "DAY_CLOSED" for e in ls.events()))
    assert ls.days()[(store_id, MON)]["status"] == "CLOSED"

    post(store_id, [sale("late", "s-2", 450, AT_MON)], received_at=RECEIVED)
    assert ls.wait(lambda: any(e["event_id"] == "late" for e in ls.events()))
    late = next(e for e in ls.events() if e["event_id"] == "late")
    (line,) = late["lines"]
    assert (line["disposition"], line["original_date"], line["posting_date"]) == ("LATE_ADJUSTMENT", MON, TUE)
    days = ls.days()
    assert days[(store_id, TUE)]["adjustments_minor"] == 450 and days[(store_id, TUE)]["status"] == "OPEN"
    assert days[(store_id, MON)]["total_minor"] == 1000          # Monday did not move


def test_flags_ride_along_with_the_events_that_caused_them(post, listen, store_id):
    ls = listen(store_id=store_id, backfill=0)
    post(store_id, [sale("a", "s-1", 100, AT_MON), ret("r1", "s-1", 80), ret("r2", "s-1", 80)], received_at=RECEIVED)
    assert ls.wait(lambda: len(ls.events()) == 3)
    flagged = {e["event_id"]: e["flags"] for e in ls.events()}
    assert flagged["a"] == flagged["r1"] == flagged["r2"] == ["OVER_RETURN"]       # the flag belongs to the sale
    assert ls.counts() == {"OVER_RETURN": 1}


def test_loyalty_and_gift_events_stream_without_money_lines(post, listen, store_id):
    ls = listen(store_id=store_id, backfill=0)
    acct = f"acct-{store_id}"
    post(store_id, [{"event_id": "b", "type": "LOYALTY_BURN", "account_id": acct, "points": 50,
                     "occurred_at": AT_MON}], received_at=RECEIVED)
    assert ls.wait(lambda: len(ls.events()) == 1)
    (e,) = ls.events()
    assert e["lines"] == [] and e["flags"] == ["LOYALTY_NEGATIVE"] and e["points"] == 50
    assert ls.counts() == {"LOYALTY_NEGATIVE": 1}


def test_a_batch_that_changes_nothing_sends_nothing(post, listen, store_id):
    ls = listen(store_id=store_id, backfill=0)
    post(store_id, [{"event_id": "bad", "type": "SALE", "occurred_at": AT_MON}], received_at=RECEIVED)
    time.sleep(1.5)
    assert ls.events() == []


def test_a_new_viewer_gets_recent_history(post, listen, store_id):
    post(store_id, [sale(f"e{i}", f"s-{i}", 100, AT_MON) for i in range(8)], received_at=RECEIVED)
    ls = listen(store_id=store_id, backfill=5)
    assert ls.wait(lambda: len(ls.events()) == 5)
    assert [e["event_id"] for e in ls.events()] == [f"e{i}" for i in range(3, 8)]      # the newest five, in order
    assert ls.days()[(store_id, MON)]["total_minor"] == 800


def test_bad_parameters_and_the_page():
    assert httpx.get(f"{API1}/v1/stream", params={"store_id": 0}, timeout=10).status_code == 422
    assert httpx.get(f"{API1}/v1/stream", params={"backfill": 500}, timeout=10).status_code == 422
    page = httpx.get(f"{API1}/live", timeout=10)
    assert page.status_code == 200 and "POS Ledger" in page.text and "EventSource" in page.text
    assert httpx.get(f"{API2}/", timeout=10).headers["location"] == "/live"


# ---- nothing lost, nothing doubled, nothing early ----

def test_every_event_arrives_exactly_once_under_concurrent_writers(post, listen):
    stores = [new_store() for _ in range(6)]
    ls = listen(backfill=0)                                      # everyone's events

    def writer(i):
        store = stores[i]
        for k in range(25):
            events = [sale(f"{k}-{j}", f"s-{k}-{j}", 100 + j, AT_MON) for j in range(4)]
            post(store, events, api=(API1, API2)[(i + k) % 2], received_at=RECEIVED)
    with ThreadPoolExecutor(6) as pool:
        list(pool.map(writer, range(6)))

    sent = {(s, f"{k}-{j}") for s in stores for k in range(25) for j in range(4)}
    mine = lambda: [e for e in ls.events() if e["store_id"] in stores]
    assert ls.wait(lambda: len(mine()) >= len(sent), timeout=40), f"{len(mine())} of {len(sent)}"
    time.sleep(1)                                                # and no late stragglers or repeats

    got = [(e["store_id"], e["event_id"]) for e in mine()]
    assert len(got) == len(set(got)) == len(sent) and set(got) == sent
    for s in stores:                                             # per store, the order it was committed in
        seqs = [e["seq"] for e in mine() if e["store_id"] == s]
        assert seqs == sorted(seqs)

    # the totals the stream last said are the totals the API says
    shown = {k: v for k, v in ls.days().items() if k[0] in stores}
    assert shown
    for (s, d), v in shown.items():
        api = httpx.get(f"{API1}/v1/stores/{s}/days/{d}", timeout=30).json()
        assert (v["status"], v["total_minor"]) == (api["status"], api["total_minor"])


def test_stream_holds_back_events_behind_an_unfinished_transaction(post, listen, store_id):
    """seq is handed out at insert, so a later event can commit before an earlier one. The stream
    must wait for the older transaction instead of skipping past it."""
    ls = listen(store_id=store_id, backfill=0)
    holder = psycopg.connect(DB_URL)                             # opens a transaction that owns an older id
    holder.execute("SELECT pg_current_xact_id()")
    try:
        post(store_id, [sale("a", "s-1", 100, AT_MON)], received_at=RECEIVED)
        time.sleep(2.5)
        assert ls.events() == []                                 # committed, but not provably final yet
    finally:
        holder.rollback()
        holder.close()
    assert ls.wait(lambda: len(ls.events()) == 1, timeout=10)    # released as soon as the older one ends


# ---- reconnecting ----

def test_a_reconnect_resumes_exactly_where_it_stopped_even_on_the_other_replica(post, listen, store_id):
    first = listen(store_id=store_id, backfill=0)
    post(store_id, [sale(f"x{i}", f"s-x{i}", 100, AT_MON) for i in range(3)], received_at=RECEIVED)
    assert first.wait(lambda: len(first.events()) == 3)
    resume_from = first.last_id
    first.close()

    post(store_id, [sale(f"y{i}", f"s-y{i}", 100, AT_MON) for i in range(3)], received_at=RECEIVED)   # missed
    post(store_id, [sale(f"z{i}", f"s-z{i}", 100, AT_MON) for i in range(2)], received_at=RECEIVED)

    second = listen(api=API2, headers={"Last-Event-ID": resume_from}, store_id=store_id)
    assert second.wait(lambda: len(second.events()) == 5)
    time.sleep(1)
    assert sorted(e["event_id"] for e in second.events()) == ["y0", "y1", "y2", "z0", "z1"]
    assert next(d for k, _, d in second.messages if k == "hello")["resumed"] is True


def test_a_client_too_far_behind_is_told_to_reload(post, listen, db):
    if db.execute("SELECT coalesce(max(seq), 0) FROM events").fetchone()[0] < 2_100:
        store = new_store()
        for n in range(5):
            post(store, [sale(f"p{n}-{i}", f"s-{n}-{i}", 1, AT_MON) for i in range(500)], received_at=RECEIVED)
    ls = listen(headers={"Last-Event-ID": "1.1"}, backfill=0)
    kinds = [k for k, _, _ in ls.messages]
    assert kinds[:2] == ["reset", "hello"]                       # not millions of events replayed
    store = new_store()
    post(store, [sale("fresh", "s-1", 5, AT_MON)], received_at=RECEIVED)
    assert ls.wait(lambda: any(e["event_id"] == "fresh" for e in ls.events()))
