"""Fill a ledger with a realistic mix, in-process (no HTTP), for rebuild and snapshot tests."""
import random
from datetime import date, datetime, timezone

from harness.generate import generate, with_closes
from ledger import dayclose, giftcards, ingest, loyalty

NOW = lambda: datetime.now(timezone.utc)
SALE_AT = "2026-11-02T12:00:00+05:30"


def populate(base: int, n: int = 3000, seed: int = 5, stores: int = 25) -> list:
    """Noisy sales traffic with day closes, a very late event, and gift cards (offline overspend,
    online approvals and declines, an unassigned store). Returns the (store, event) stream for the
    oracle: everything that carries money in a sale."""
    w = with_closes(generate(n, seed, stores=stores, outages=3, store_base=base),
                    range(base + 1, base + stores + 1))
    for b in w.batches:
        if b.close_date:
            ingest.ingest_batch(b.store_id, [dayclose.close_event(b.store_id, date.fromisoformat(b.close_date))],
                                internal=True)
        else:
            ingest.ingest_batch(b.store_id, b.events, received_at=b.arrive_at)

    stream = list(w.stream())
    late = {"event_id": f"{base + 1}:9:1", "type": "SALE", "sale_id": f"{base + 1}-late", "amount": 777,
            "occurred_at": SALE_AT}
    ingest.ingest_batch(base + 1, [late], received_at=datetime(2026, 11, 20, tzinfo=timezone.utc))
    stream.append((base + 1, late))        # 18 days late: accepted, flagged, and a closed-day adjustment

    _gift_cards(base, random.Random(seed), stores)
    stream += _loyalty(base)
    return stream


def _loyalty(base: int) -> list:
    """One account left at -100 (flagged) and one that dipped negative and was repaid (flag cleared),
    plus online burns: one declined while negative, one approved."""
    def ev(kind, store, event_id, account, points):
        return (store, {"event_id": event_id, "type": kind, "account_id": account, "points": points,
                        "occurred_at": SALE_AT})

    neg, repaid = f"acct-{base}-neg", f"acct-{base}-repaid"
    sent = [ev("LOYALTY_EARN", base + 2, "l1", neg, 500), ev("LOYALTY_BURN", base + 3, "l2", neg, 300),
            ev("LOYALTY_BURN", base + 4, "l3", neg, 300),
            ev("LOYALTY_EARN", base + 2, "l4", repaid, 100), ev("LOYALTY_BURN", base + 3, "l5", repaid, 300),
            ev("LOYALTY_EARN", base + 4, "l6", repaid, 250)]
    for store, e in sent:
        ingest.ingest_batch(store, [e])
    at = datetime(2026, 12, 9, 10, tzinfo=timezone.utc)
    loyalty.burn_online(neg, f"{neg}:k1", 50, at)          # declined: balance is negative
    loyalty.burn_online(repaid, f"{repaid}:k1", 20, at)    # approved: 50 points available
    online = lambda acct, key, pts: (0, {"event_id": f"{acct}:{key}", "type": "LOYALTY_BURN",
                                         "account_id": acct, "points": pts, "occurred_at": at.isoformat()})
    return sent + [online(repaid, "k1", 20)]               # a declined burn changes nothing, so it is left out


def _gift_cards(base: int, rnd: random.Random, stores: int) -> None:
    for i in range(6):
        card = f"card-{base}-{i}"
        s1, s2 = base + 1 + i, base + 2 + i
        giftcards.issue_card(card, rnd.randrange(1000, 6000), [s1, s2], 2500)
        for store in (s1, s2):                                     # both stores spend offline
            events = [{"event_id": f"{store}:7:{card}:{k}", "type": "GIFTCARD_REDEEM", "card_id": card,
                       "amount": rnd.randrange(100, 2500), "occurred_at": NOW().isoformat()}
                      for k in range(rnd.randrange(1, 3))]
            ingest.ingest_batch(store, events)
        for k in range(3):                                         # and some online, some declined
            giftcards.redeem_online(card, f"{card}:on{k}", rnd.randrange(200, 3000),
                                    datetime(2026, 12, 9, 10, k, tzinfo=timezone.utc))
    stranger = base + stores                                      # a store the card isn't assigned to
    ingest.ingest_batch(stranger, [{"event_id": f"{stranger}:7:x", "type": "GIFTCARD_REDEEM",
                                    "card_id": f"card-{base}-0", "amount": 50, "occurred_at": NOW().isoformat()}])
