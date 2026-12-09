"""Offline rules a store's hub follows for gift cards.

All terminals in a store share one hub, so each card has one counter per store.
A store may hold at most min(L, max(0, last known balance)) of spend the server hasn't
acknowledged. The counter is saved to disk and drops only when the server acknowledges
the upload. A hub that loses its file knows nothing about any card, so it declines
everything until it looks the card up online again (fail closed).

Known limit: that lookup starts a fresh allowance. Spend the hub had already authorised but not yet
uploaded is forgotten along with the file (the goods are gone and the event never reaches the
server), so after one loss a store can hand out up to L it never reported plus up to L more.
A crash mid-write is NOT such a case: the file is replaced atomically and written before the goods
are released. A stale backup restored over the file loses the same way a deleted file does.
"""
import json
import os

ACKS = ("ACCEPTED", "DUPLICATE")    # a rejected event was NOT applied, so it can't release allowance


class Hub:
    def __init__(self, store_id: int, path: str | None = None):
        self.store_id, self.path = store_id, path
        # card_id -> {"balance", "limit", "assigned", "unacked": {event_id: {"amount", "occurred_at"}}}
        self.cards: dict = {}
        self._load()

    # ---- what the server tells us ----

    def learn(self, card_id: str, balance_minor: int, offline_limit_minor: int, offline_stores: list[int]):
        """Record card terms from an online lookup (GET /v1/giftcards/{id})."""
        card = self.cards.setdefault(card_id, {"unacked": {}})
        card.update(balance=balance_minor, limit=offline_limit_minor,
                    assigned=self.store_id in offline_stores)
        self._save()

    def ack(self, response: dict) -> None:
        """Apply the server's reply to a batch: release acknowledged spend, refresh balances."""
        for r in response["results"]:
            if r["status"] in ACKS:
                for card in self.cards.values():
                    card["unacked"].pop(r["event_id"], None)
        for card_id, balance in response.get("cards", {}).items():
            if card_id in self.cards:
                self.cards[card_id]["balance"] = balance
        self._save()

    # ---- offline decisions ----

    def allowance(self, card_id: str) -> int:
        card = self.cards.get(card_id)
        if not card or "balance" not in card or not card["assigned"]:
            return 0                       # unknown card or not one of the K stores: decline
        cap = min(card["limit"], max(0, card["balance"]))
        return max(0, cap - sum(e["amount"] for e in card["unacked"].values()))

    def try_spend(self, card_id: str, amount: int, event_id: str, occurred_at: str) -> bool:
        if amount <= 0 or amount > self.allowance(card_id):
            return False
        self.cards[card_id]["unacked"][event_id] = {"amount": amount, "occurred_at": occurred_at}
        self._save()                       # on disk before we let the goods go
        return True

    def pending(self) -> list[dict]:
        """Events to upload. They stay pending (and keep counting) until acknowledged."""
        out = []
        for card_id, card in self.cards.items():
            for event_id, e in card["unacked"].items():
                out.append({"event_id": event_id, "type": "GIFTCARD_REDEEM", "card_id": card_id,
                            "amount": e["amount"], "occurred_at": e["occurred_at"]})
        return out

    # ---- durable state ----

    def _load(self) -> None:
        if not self.path or not os.path.exists(self.path):
            return
        try:
            with open(self.path) as f:
                self.cards = json.load(f)["cards"]
        except (ValueError, KeyError, OSError):
            # unreadable counter: set it aside and start empty, which declines every card
            os.replace(self.path, self.path + ".corrupt")
            self.cards = {}

    def _save(self) -> None:
        if not self.path:
            return
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"store_id": self.store_id, "cards": self.cards}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)         # atomic: a crash leaves the old or the new file, never half
