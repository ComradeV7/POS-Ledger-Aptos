import threading
from datetime import datetime, timezone

import httpx
import pytest
from hypothesis import given, settings, strategies as st

from conftest import API1, API2, new_store
from hub.offline import Hub
from ledger import db as ledger_db, giftcards, ingest

K, L = 2, 2500            # the defaults: worst case K x L = $50


def now():
    return datetime.now(timezone.utc).isoformat()


def issue(card, balance, stores, limit=None, api=API1):
    body = {"card_id": card, "balance_minor": balance, "offline_stores": stores}
    if limit is not None:
        body["offline_limit_minor"] = limit
    return httpx.post(f"{api}/v1/giftcards", json=body, timeout=30)


def card_of(card):
    return httpx.get(f"{API1}/v1/giftcards/{card}", timeout=30).json()


def redeem(card, key, amount, api=API1):
    """Online redemption. Idempotency keys are global, so the test key is prefixed with the card.
    occurred_at is fixed because a terminal resends the identical event on every retry."""
    return httpx.post(f"{api}/v1/giftcards/{card}/redeem", timeout=30,
                      json={"event_id": f"{card}:{key}", "amount": amount,
                            "occurred_at": "2026-12-09T10:00:00+00:00"})


def hub_for(store, card):
    h = Hub(store)
    c = card_of(card)
    h.learn(card, c["balance_minor"], c["offline_limit_minor"], c["offline_stores"])
    return h


def sync(hub, store, post):
    """Upload what the hub has pending and let it process the acknowledgement."""
    pending = hub.pending()
    if pending:
        hub.ack(post(store, pending, full=True))


@pytest.fixture
def card_id():
    return f"card-{new_store()}"


@pytest.fixture(scope="module", autouse=True)
def pool():
    ledger_db.open_pool()
    ledger_db.apply_schema()
    yield
    ledger_db.pool.close()


# ---- issuing ----

def test_issue_and_read_a_card(card_id, store_id, other_store):
    r = issue(card_id, 3000, [store_id, other_store])
    assert r.status_code == 200
    c = r.json()
    assert (c["balance_minor"], c["offline_stores"], c["offline_limit_minor"]) == (3000, sorted([store_id, other_store]), L)
    assert c["max_overspend_minor"] == K * L == 5000 and c["flagged"] is False
    assert card_of(card_id) == c


def test_issuing_the_same_card_twice_is_idempotent_but_changed_terms_conflict(card_id, store_id):
    first = issue(card_id, 3000, [store_id]).json()
    assert issue(card_id, 3000, [store_id], api=API2).json() == first
    assert issue(card_id, 9999, [store_id]).status_code == 409


def test_policy_limits_are_enforced_at_issue(card_id, store_id, other_store):
    assert issue(card_id, 3000, [1, 2, 3]).status_code == 422                 # more than K stores
    assert issue(card_id, 3000, [store_id], limit=L + 1).status_code == 422   # above L
    assert issue(card_id, 3000, [store_id, store_id]).status_code == 422      # duplicate store
    assert issue(card_id, 0, [store_id]).status_code == 422                   # no balance
    assert httpx.get(f"{API1}/v1/giftcards/{card_id}").status_code == 404     # nothing was created


def test_terminals_cannot_issue_cards(post, store_id, card_id):
    forged = {"event_id": "x", "type": "GIFTCARD_ISSUED", "card_id": card_id, "amount": 99999,
              "offline_stores": [store_id], "offline_limit": L, "occurred_at": now()}
    assert post(store_id, [forged])[0]["status"] == "REJECTED"
    assert httpx.get(f"{API1}/v1/giftcards/{card_id}").status_code == 404


# ---- offline: the $30 card, $25 at each of two stores ----

def test_two_offline_stores_overspend_by_20_and_it_is_flagged(post, db, card_id, store_id, other_store):
    issue(card_id, 3000, [store_id, other_store])
    x, y = hub_for(store_id, card_id), hub_for(other_store, card_id)

    assert x.try_spend(card_id, 2500, f"{store_id}:1:1", now())      # both stores are offline
    assert y.try_spend(card_id, 2500, f"{other_store}:1:1", now())
    assert not x.try_spend(card_id, 1, f"{store_id}:1:2", now())     # a store can't go past L

    sync(y, other_store, post)                                       # reconnect in either order
    sync(x, store_id, post)

    c = card_of(card_id)
    assert c["balance_minor"] == -2000 and c["overspend_minor"] == 2000 and c["flagged"] is True
    assert c["overspend_minor"] <= c["max_overspend_minor"]
    flag = db.execute("SELECT detail FROM flags WHERE flag='CARD_OVERSPEND' AND subject_id=%s",
                      (card_id,)).fetchone()
    assert flag == ("overspent by 2000",)
    assert x.allowance(card_id) == 0                                 # X heard the final balance
    assert y.allowance(card_id) == 500                               # Y synced first: stale, but bounded
    y.learn(card_id, **{"balance_minor": c["balance_minor"], "offline_limit_minor": L,
                        "offline_stores": c["offline_stores"]})
    assert y.allowance(card_id) == 0                                 # once it hears, nobody gets allowance
    # a payment method, not a sale: day totals are untouched
    assert db.execute("SELECT count(*) FROM day_totals WHERE store_id IN (%s, %s)",
                      (store_id, other_store)).fetchone()[0] == 0


def test_upload_order_does_not_change_the_outcome(post, card_id, store_id, other_store):
    issue(card_id, 3000, [store_id, other_store])
    x, y = hub_for(store_id, card_id), hub_for(other_store, card_id)
    x.try_spend(card_id, 2500, f"{store_id}:1:1", now())
    y.try_spend(card_id, 2500, f"{other_store}:1:1", now())
    sync(x, store_id, post)
    sync(y, other_store, post)
    assert card_of(card_id)["balance_minor"] == -2000


def test_ack_returns_the_balance_after_the_batch_and_a_resend_changes_nothing(post, card_id, store_id):
    issue(card_id, 3000, [store_id])
    ev = {"event_id": f"{store_id}:1:1", "type": "GIFTCARD_REDEEM", "card_id": card_id, "amount": 1200,
          "occurred_at": now()}
    first = post(store_id, [ev], full=True)
    assert first["results"][0]["status"] == "ACCEPTED" and first["cards"] == {card_id: 1800}
    again = post(store_id, [ev], full=True)                          # reply was lost, hub resends
    assert again["results"][0]["status"] == "DUPLICATE" and again["cards"] == {card_id: 1800}


def test_spend_at_an_unassigned_store_is_applied_and_flagged(post, db, card_id, store_id, other_store):
    issue(card_id, 3000, [store_id])
    ev = {"event_id": f"{other_store}:1:1", "type": "GIFTCARD_REDEEM", "card_id": card_id, "amount": 500,
          "occurred_at": now()}
    assert post(other_store, [ev])[0]["status"] == "ACCEPTED"        # the goods have left
    assert card_of(card_id)["balance_minor"] == 2500
    assert db.execute("SELECT count(*) FROM flags WHERE flag='OFFLINE_UNASSIGNED_STORE' AND subject_id=%s",
                      (f"{other_store}:{other_store}:1:1",)).fetchone()[0] == 1


def test_spend_on_a_card_nobody_issued_is_rejected(post, store_id):
    ev = {"event_id": "x", "type": "GIFTCARD_REDEEM", "card_id": f"ghost-{store_id}", "amount": 500,
          "occurred_at": now()}
    res = post(store_id, [ev])[0]
    assert res["status"] == "REJECTED" and "unknown card" in res["reason"]


# ---- online: exact ----

def test_two_online_redemptions_of_20_on_a_30_card_approve_exactly_one(card_id, store_id):
    issue(card_id, 3000, [store_id])
    out, gate = [], threading.Barrier(2)

    def go(event_id, api):
        gate.wait()
        out.append(redeem(card_id, event_id, 2000, api).json()["status"])

    ts = [threading.Thread(target=go, args=(f"on-{i}", api)) for i, api in enumerate((API1, API2))]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sorted(out) == ["APPROVED", "DECLINED"]
    assert card_of(card_id)["balance_minor"] == 1000                 # $10 left, never overspent


def test_many_concurrent_online_redemptions_never_overspend(card_id, store_id):
    issue(card_id, 3000, [store_id])
    out = []
    ts = [threading.Thread(target=lambda i=i: out.append(
              redeem(card_id, f"on-{i}", 500, API1 if i % 2 else API2).json()["status"]))
          for i in range(20)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert out.count("APPROVED") == 6 and out.count("DECLINED") == 14
    assert card_of(card_id)["balance_minor"] == 0


def test_online_retry_returns_the_saved_decision(card_id, store_id):
    issue(card_id, 3000, [store_id])
    first = redeem(card_id, "on-1", 2000).json()
    assert (first["status"], first["balance_minor"], first["replayed"]) == ("APPROVED", 1000, False)
    for api in (API1, API2, API1):
        again = redeem(card_id, "on-1", 2000, api).json()
        assert (again["status"], again["replayed"]) == ("APPROVED", True)
    assert card_of(card_id)["balance_minor"] == 1000                 # charged once


def test_a_declined_decision_stays_declined_on_retry(card_id, store_id):
    issue(card_id, 1000, [store_id])
    assert redeem(card_id, "on-big", 2000).json()["status"] == "DECLINED"
    redeem(card_id, "on-other", 100)                                 # nothing changes the past
    assert redeem(card_id, "on-big", 2000).json()["status"] == "DECLINED"
    assert card_of(card_id)["balance_minor"] == 900


def test_reusing_an_event_id_for_a_different_amount_is_refused(card_id, store_id):
    issue(card_id, 3000, [store_id])
    redeem(card_id, "on-1", 500)
    assert redeem(card_id, "on-1", 700).status_code == 409
    assert card_of(card_id)["balance_minor"] == 2500


def test_an_overspent_card_declines_online_redemptions(post, card_id, store_id):
    issue(card_id, 1000, [store_id])
    ev = {"event_id": f"{store_id}:1:1", "type": "GIFTCARD_REDEEM", "card_id": card_id, "amount": 1500,
          "occurred_at": now()}
    post(store_id, [ev])
    assert card_of(card_id)["balance_minor"] == -500
    assert redeem(card_id, "on-1", 1).json()["status"] == "DECLINED"


def test_online_redeem_validation(card_id, store_id):
    issue(card_id, 1000, [store_id])
    assert redeem(card_id, "on-1", 0).status_code == 422
    assert redeem(f"ghost-{store_id}", "on-2", 5).status_code == 404
    naive = httpx.post(f"{API1}/v1/giftcards/{card_id}/redeem",
                       json={"event_id": f"{card_id}:on-3", "amount": 5, "occurred_at": "2026-11-23T10:00:00"})
    assert naive.status_code == 422


# ---- locking: batches sharing cards in opposite order must not deadlock ----

def test_batches_touching_the_same_cards_in_opposite_order_do_not_deadlock(post):
    s1, s2 = new_store(), new_store()
    a, b = f"card-a{s1}", f"card-b{s1}"
    issue(a, 100_000, [s1, s2]); issue(b, 100_000, [s1, s2])
    errors = []

    def run(store, first, second):
        try:
            for i in range(30):
                evs = [{"event_id": f"{store}:1:{i}:{c}", "type": "GIFTCARD_REDEEM", "card_id": c,
                        "amount": 10, "occurred_at": now()} for c in (first, second)]
                post(store, evs, api=API1 if i % 2 else API2)
        except Exception as e:                                       # a deadlock would surface here
            errors.append(e)

    ts = [threading.Thread(target=run, args=(s1, a, b)), threading.Thread(target=run, args=(s2, b, a))]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert errors == []
    assert card_of(a)["balance_minor"] == card_of(b)["balance_minor"] == 100_000 - 60 * 10


# ---- the cap: random spends, syncs, lost replies and online redemptions ----

# Amounts are percentages of the card's limit, so random runs actually press against the rules.
steps = st.lists(
    st.one_of(
        st.tuples(st.just("spend"), st.integers(0, 1), st.sampled_from([20, 50, 100])),
        st.tuples(st.just("spend"), st.integers(0, 1), st.sampled_from([20, 50, 100])),
        st.tuples(st.just("sync"), st.integers(0, 1)),
        st.tuples(st.just("lost"), st.integers(0, 1)),        # uploaded, but the reply never arrives
        st.tuples(st.just("online"), st.sampled_from([20, 50, 100, 200]))),
    max_size=60)


def unacked(hub, card):
    return sum(e["amount"] for e in hub.cards[card]["unacked"].values())


@given(st.integers(100, 2500), st.integers(1, 150), steps)
@settings(max_examples=200, deadline=None)
def test_offline_overspend_never_exceeds_k_times_l(limit, balance_pct, actions):
    balance = max(1, limit * balance_pct // 100)
    stores = [new_store(), new_store()]
    card = f"card-{stores[0]}"
    giftcards.issue_card(card, balance, stores, offline_limit_minor=limit)
    hubs = [hub_for(s, card) for s in stores]
    cap = len(stores) * limit                                        # K x L for this card
    n = 0
    # the test's own record of spend each store has made but never seen acknowledged,
    # kept apart from the hub's bookkeeping so a hub bug can't hide itself
    unseen = [{}, {}]

    for act in actions:
        n += 1
        if act[0] == "spend":
            i, amount, event_id = act[1], max(1, limit * act[2] // 100), f"{stores[act[1]]}:1:{n}"
            if hubs[i].try_spend(card, amount, event_id, now()):
                unseen[i][event_id] = amount
        elif act[0] in ("sync", "lost"):
            i = act[1]
            pending = hubs[i].pending()
            if pending:
                reply = ingest.ingest_batch(stores[i], pending)
                if act[0] == "sync":                                 # a lost reply acknowledges nothing
                    hubs[i].ack(reply)
                    for r in reply["results"]:
                        if r["status"] in ("ACCEPTED", "DUPLICATE"):
                            unseen[i].pop(r["event_id"], None)
        else:
            giftcards.redeem_online(card, f"{card}:on-{n}", max(1, limit * act[1] // 100),
                                    datetime.now(timezone.utc))
        # the mechanism: no store ever holds more than L the server hasn't acknowledged
        assert all(sum(u.values()) <= limit for u in unseen)
        assert all(unacked(h, card) <= limit for h in hubs)
        # the promise: so the balance can never fall below -K x L
        assert giftcards.get_card(card)["balance_minor"] >= -cap

    for i in (0, 1):                                                 # everyone reconnects
        pending = hubs[i].pending()
        if pending:
            hubs[i].ack(ingest.ingest_batch(stores[i], pending))
    final = giftcards.get_card(card)
    assert final["balance_minor"] >= -final["max_overspend_minor"]
    assert final["flagged"] == (final["balance_minor"] < 0)          # every overspend is flagged
    assert all(h.pending() == [] for h in hubs)                      # and every upload was acknowledged
