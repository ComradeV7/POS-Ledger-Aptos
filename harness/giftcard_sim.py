"""Gift cards under the worst case: cards presented at 2-5 stores while every store is offline.

Real hubs (hub/offline.py, counters on disk) decide each offline spend. Afterwards the stores come
back online and sync, and online redemptions run against the result. Checked against the rules:
  * offline spend on one card never exceeds K x L, whatever the balance
  * overspend (balance below zero) is at most K x L and always flagged
  * the final balance equals issued - approved online - applied offline, to the cent
"""
import os
import random
import threading
from dataclasses import dataclass, field

from hub.offline import Hub
from harness.net import Gateway

K, L = 2, 2500           # the defaults in ledger/config.py


@dataclass
class Card:
    card_id: str
    balance: int
    assigned: list[int]
    present: list[int]                                          # stores where someone tries to spend
    offline_spent: int = 0
    online_approved: int = 0
    attempts: int = 0
    declined: int = 0
    log: list = field(default_factory=list)


def run(gw: Gateway, seed: int, workdir: str, store_base: int, wait_before_sync: threading.Event,
        n_cards: int = 40) -> dict:
    rnd = random.Random(seed)
    stores = [store_base + i for i in range(1, 41)]
    hubs = {s: Hub(s, os.path.join(workdir, f"hub-{s}.json")) for s in stores}
    cards = [_issue(gw, rnd, store_base, i, stores) for i in range(n_cards)]

    # each hub looks the card up while it still has a connection
    for c in cards:
        info = gw.get(f"/v1/giftcards/{c.card_id}").json()
        for s in c.present:
            hubs[s].learn(c.card_id, info["balance_minor"], info["offline_limit_minor"], info["offline_stores"])

    _offline_spending(rnd, hubs, cards)
    wait_before_sync.wait(timeout=600)                         # stores reconnect together, mid-chaos

    # online redemptions before the offline spend has been uploaded: the server can't know about it
    for c in cards:
        _online(gw, rnd, c, "pre")
    for s, hub in hubs.items():                                # now every hub uploads
        pending = hub.pending()
        if pending:
            hub.ack(gw.post(f"/v1/stores/{s}/batches", json={"events": pending}).json())
    for c in cards:                                            # and more online, now against the true balance
        _online(gw, rnd, c, "post")

    return _verify(gw, cards, hubs)


def _issue(gw, rnd, store_base, i, stores) -> Card:
    present = rnd.sample(stores, rnd.randint(2, 5))
    card = Card(f"gc-{store_base}-{i}", rnd.randrange(1000, 6000), present[:K], present)
    r = gw.post("/v1/giftcards", json={"card_id": card.card_id, "balance_minor": card.balance,
                                       "offline_stores": card.assigned, "offline_limit_minor": L})
    r.raise_for_status()
    return card


def _offline_spending(rnd, hubs, cards) -> None:
    attempts = [(c, s, n) for c in cards for s in c.present for n in range(rnd.randint(2, 6))]
    rnd.shuffle(attempts)
    for c, s, n in attempts:
        amount = rnd.randrange(200, 2800)                      # some are above L on their own
        c.attempts += 1
        if rnd.random() < 0.05:                                # a hub restarts and reads its counter from disk
            hubs[s] = Hub(s, hubs[s].path)
        event_id = f"{s}:gc:{c.card_id}:{n}:{c.attempts}"
        if hubs[s].try_spend(c.card_id, amount, event_id, "2026-12-09T10:00:00+00:00"):
            c.offline_spent += amount
        else:
            c.declined += 1


def _online(gw, rnd, c: Card, phase: str) -> None:
    for n in range(2):
        amount = rnd.randrange(100, 2000)
        r = gw.post(f"/v1/giftcards/{c.card_id}/redeem",
                    json={"event_id": f"{c.card_id}:{phase}:{n}", "amount": amount,
                          "occurred_at": "2026-12-09T11:00:00+00:00"})
        r.raise_for_status()
        if r.json()["status"] == "APPROVED":
            c.online_approved += amount


def _verify(gw, cards, hubs) -> dict:
    out = {"cards": len(cards), "attempts": 0, "declined": 0, "over_cap": [], "wrong_balance": [],
           "unflagged": [], "overspent_cards": 0, "max_overspend": 0, "unsynced": 0}
    flagged = {f["subject_id"] for f in gw.get("/v1/flags", params={"flag": "CARD_OVERSPEND", "limit": 5000}).json()["flags"]}
    for c in cards:
        server = gw.get(f"/v1/giftcards/{c.card_id}").json()
        out["attempts"] += c.attempts
        out["declined"] += c.declined
        if c.offline_spent > K * L:
            out["over_cap"].append((c.card_id, c.offline_spent))
        if server["balance_minor"] != c.balance - c.online_approved - c.offline_spent:
            out["wrong_balance"].append((c.card_id, server["balance_minor"],
                                         c.balance - c.online_approved - c.offline_spent))
        if server["balance_minor"] < 0:
            out["overspent_cards"] += 1
            out["max_overspend"] = max(out["max_overspend"], -server["balance_minor"])
            if c.card_id not in flagged:
                out["unflagged"].append(c.card_id)
        elif c.card_id in flagged:
            out["unflagged"].append(c.card_id)                 # flagged but not overspent: also wrong
    out["unsynced"] = sum(len(h.pending()) for h in hubs.values())
    out["friction_pct"] = round(100 * out["declined"] / max(1, out["attempts"]), 1)
    return out
