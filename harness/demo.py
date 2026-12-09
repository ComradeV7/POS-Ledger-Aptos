"""Steady, varied traffic for watching the live page: make demo

A scripted opening lights every flag box within seconds, store 101 closes its day at ~10 s so the
"late adjustment" chip shows up on cue, then the random mix carries on and one more store closes
every 30 s. Every action is printed, so you can compare it with what the page shows.

    python -m harness.demo --rate 4 --stores 5        (stores 101..105; Ctrl+C to stop)
"""
import argparse
import itertools
import os
import random
import time
from datetime import datetime, timezone

from harness.net import Gateway
from harness.oracle import business_date

BASE = 100


class Demo:
    def __init__(self, gw: Gateway, stores: list[int]):
        self.gw, self.stores = gw, stores
        self.rnd, self.ids = random.Random(), itertools.count(int(time.time()))
        self.recent: dict[int, list] = {s: [] for s in stores}      # (sale_id, amount) a return can refer to
        self.cards = self._issue_cards(3)

    # ---- sending ----

    def event(self, kind: str, **fields) -> dict:
        return {"event_id": f"d{next(self.ids)}", "type": kind,
                "occurred_at": datetime.now(timezone.utc).isoformat(), **fields}

    def send(self, store: int, ev: dict, what: str, tag: str = "") -> None:
        r = self.gw.post(f"/v1/stores/{store}/batches", json={"events": [ev]})
        print(f"{tag}store {store}: {what} -> {r.json()['results'][0]['status']}", flush=True)

    def sale(self, store: int, amount: int | None = None, tag: str = "") -> None:
        sale_id, amount = f"demo-{next(self.ids)}", amount or self.rnd.randrange(300, 9000)
        self.recent[store].append((sale_id, amount))
        del self.recent[store][:-20]
        self.send(store, self.event("SALE", sale_id=sale_id, amount=amount), f"sale ${amount / 100:.2f}", tag)

    def close_day(self, store: int, tag: str = "") -> None:
        day = business_date(datetime.now(timezone.utc).isoformat())
        self.gw.post(f"/v1/stores/{store}/close", json={"date": day}).raise_for_status()
        print(f"{tag}store {store}: closed {day}; its next sale is a LATE ADJUSTMENT", flush=True)

    # ---- the scripted opening: one of everything, so each flag box lights up ----

    def opening(self) -> None:
        s1, s2 = self.stores[0], self.stores[1]
        self.sale(s1, 5000, "[beat 1] ")
        sale_id, amount = self.recent[s1][-1]
        self.send(s1, self.event("RETURN", sale_id=sale_id, amount=amount + 500),
                  "RETURN LARGER THAN THE SALE (over return)", "[beat 1] ")
        acct = f"demo-acct-{next(self.ids)}"
        self.send(s1, self.event("LOYALTY_BURN", account_id=acct, points=400),
                  f"burn 400 pts on an empty account (loyalty negative)", "[beat 1] ")
        card, pair = self.cards[0]                                   # $30 card, two stores each spend $20 offline
        for store in pair:
            self.send(store, self.event("GIFTCARD_REDEEM", card_id=card, amount=2000),
                      f"offline gift card $20.00 on a $30.00 card (card overspend)", "[beat 1] ")

    # ---- the random mix ----

    def random_event(self) -> None:
        store, roll = self.rnd.choice(self.stores), self.rnd.random()
        recent = self.recent[store]
        if roll < 0.55 or not recent:
            self.sale(store)
        elif roll < 0.75:
            sale_id, amount = self.rnd.choice(recent)
            part = self.rnd.randrange(1, amount + 1)
            self.send(store, self.event("RETURN", sale_id=sale_id, amount=part), f"return ${part / 100:.2f}")
        elif roll < 0.82:
            self.send(store, self.event("VOID", sale_id=self.rnd.choice(recent)[0]), "void")
        elif roll < 0.88:
            sale_id, amount = self.rnd.choice(recent)
            self.send(store, self.event("RETURN", sale_id=sale_id, amount=amount + 500), "RETURN LARGER THAN THE SALE")
        elif roll < 0.94:
            acct, points = f"demo-acct-{self.rnd.randrange(1, 4)}", self.rnd.randrange(100, 600)
            self.send(store, self.event("LOYALTY_BURN", account_id=acct, points=points), f"burn {points} pts on {acct}")
        else:
            card, pair = self.rnd.choice(self.cards[1:])
            amount = self.rnd.randrange(500, 2500)
            self.send(self.rnd.choice(pair), self.event("GIFTCARD_REDEEM", card_id=card, amount=amount),
                      f"offline gift card ${amount / 100:.2f}")

    def _issue_cards(self, n: int) -> list:
        cards = []
        for i in range(n):
            card, pair = f"demo-card-{next(self.ids)}", self.stores[i:i + 2]
            self.gw.post("/v1/giftcards", json={"card_id": card, "balance_minor": 3000, "offline_stores": pair,
                                                "offline_limit_minor": 2500}).raise_for_status()
            cards.append((card, pair))
        return cards


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=3, help="random events per second")
    ap.add_argument("--stores", type=int, default=5)
    ap.add_argument("--first-close", type=float, default=10, help="seconds until store 101 closes its day (0 = never)")
    ap.add_argument("--close-every", type=float, default=30, help="seconds between later closes, one new store each (0 = never)")
    args = ap.parse_args()

    stores = [BASE + i for i in range(1, args.stores + 1)]
    demo = Demo(Gateway(os.environ.get("NGINX_URL", "http://nginx:80"), timeout=30), stores)
    print(f"stores {stores[0]}..{stores[-1]}; open http://localhost:8080/live and type a store id to filter", flush=True)
    demo.opening()

    start = time.monotonic()
    next_close = args.first_close or None
    to_close, followup = list(stores), None
    while True:
        now = time.monotonic() - start
        if next_close is not None and now >= next_close and to_close:
            store = to_close.pop(0)
            demo.close_day(store, "[beat 2] ")
            followup = (now + 2, store)                          # a sale right after: the late-adjustment chip
            next_close = now + args.close_every if args.close_every else None
        if followup and now >= followup[0]:
            demo.sale(followup[1], tag="[beat 2] ")
            followup = None
        demo.random_event()
        time.sleep(1 / args.rate)


if __name__ == "__main__":
    main()
