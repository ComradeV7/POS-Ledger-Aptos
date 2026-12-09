"""Gift cards.

Offline: each of a card's K stores may hold at most L of spend the server hasn't acknowledged,
so the balance can never fall below -K x L. Uploaded offline spend is always applied (the goods
have left); a negative balance is flagged. Online redemption is exact: one row lock, one decision.
"""
from datetime import datetime

from pydantic import ValidationError

from . import config, db
from .errors import ApplyError, ClientError as CardError
from .events import Event
from .flags import raise_flag


# ---- applying events (shared by ingest and rebuild) ----

def apply_issue(cur, ev: dict) -> None:
    p = ev["payload"]
    cur.execute(
        """INSERT INTO gift_cards (card_id, balance_minor, initial_minor, offline_limit_minor)
           VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING card_id""",
        (ev["card_id"], ev["amount"], ev["amount"], p["offline_limit"]))
    if cur.fetchone() is None:
        raise ApplyError(f"card {ev['card_id']} is already issued")
    for store in p["offline_stores"]:
        cur.execute("INSERT INTO card_offline_stores (card_id, store_id) VALUES (%s, %s)",
                    (ev["card_id"], store))


def apply_redeem(cur, ev: dict) -> None:
    # outcome is set only for online redemptions, whose decision was saved with the event;
    # replay reuses it. No outcome means an uploaded offline spend: always applied.
    if ev["outcome"] == "DECLINED":
        return
    cur.execute("UPDATE gift_cards SET balance_minor = balance_minor - %s WHERE card_id = %s "
                "RETURNING balance_minor", (ev["amount"], ev["card_id"]))
    row = cur.fetchone()
    if row is None:
        raise ApplyError(f"unknown card {ev['card_id']}")
    balance = row[0]

    if ev["outcome"] is None:
        cur.execute("SELECT 1 FROM card_offline_stores WHERE card_id = %s AND store_id = %s",
                    (ev["card_id"], ev["store_id"]))
        if cur.fetchone() is None:     # breaks the cap's assumption, so say so
            raise_flag(cur, "OFFLINE_UNASSIGNED_STORE", "event", f"{ev['store_id']}:{ev['event_id']}",
                       ev["store_id"], ev["business_date"],
                       f"store {ev['store_id']} is not assigned to card {ev['card_id']}")
    if balance < 0:
        # the detail deepens as more spend is uploaded; the last write is the final overspend
        raise_flag(cur, "CARD_OVERSPEND", "card", ev["card_id"], ev["store_id"], ev["business_date"],
                   f"overspent by {-balance}")


# ---- central operations ----

def issue_card(card_id: str, balance_minor: int, offline_stores: list[int],
               offline_limit_minor: int | None = None) -> dict:
    from .ingest import ingest_batch
    limit = offline_limit_minor if offline_limit_minor is not None else config.GIFT_OFFLINE_LIMIT_MINOR
    stores = sorted(set(offline_stores))
    if balance_minor <= 0:
        raise CardError(422, "balance_minor must be positive")
    if len(stores) != len(offline_stores) or any(s < 1 for s in stores):
        raise CardError(422, "offline_stores must be distinct real store ids")
    if len(stores) > config.GIFT_MAX_OFFLINE_STORES:
        raise CardError(422, f"a card may be offline at most {config.GIFT_MAX_OFFLINE_STORES} stores (K)")
    if not 0 < limit <= config.GIFT_OFFLINE_LIMIT_MINOR:
        raise CardError(422, f"offline_limit_minor must be 1..{config.GIFT_OFFLINE_LIMIT_MINOR} (L)")

    existing = get_card(card_id, missing_ok=True)
    if existing:
        same = (existing["initial_minor"], existing["offline_stores"], existing["offline_limit_minor"]) \
            == (balance_minor, stores, limit)
        if not same:
            raise CardError(409, f"card {card_id} already issued with different terms")
        return existing                                    # retry of the same issue

    ev = {"event_id": f"issue:{card_id}", "type": "GIFTCARD_ISSUED", "card_id": card_id,
          "amount": balance_minor, "offline_stores": stores, "offline_limit": limit,
          "occurred_at": datetime.now().astimezone().isoformat()}
    result = ingest_batch(config.ONLINE_STORE_ID, [ev], internal=True)["results"][0]
    if result["status"] == "REJECTED":
        existing = get_card(card_id, missing_ok=True)      # lost a race with the same issue
        if existing:
            return existing
        raise CardError(422, result["reason"])
    return get_card(card_id)


def get_card(card_id: str, missing_ok: bool = False) -> dict | None:
    with db.pool.connection() as conn:
        with conn.transaction():       # one snapshot for all three reads
            row = conn.execute(
                "SELECT balance_minor, initial_minor, offline_limit_minor FROM gift_cards WHERE card_id = %s",
                (card_id,)).fetchone()
            stores = [r[0] for r in conn.execute(
                "SELECT store_id FROM card_offline_stores WHERE card_id = %s ORDER BY store_id", (card_id,))]
    if row is None:
        if missing_ok:
            return None
        raise CardError(404, f"unknown card {card_id}")
    balance, initial, limit = row
    return {"card_id": card_id, "balance_minor": balance, "initial_minor": initial,
            "offline_limit_minor": limit, "offline_stores": stores,
            "max_overspend_minor": limit * len(stores),     # the hard cap, K x L
            "overspend_minor": max(0, -balance), "flagged": balance < 0}


def redeem_online(card_id: str, event_id: str, amount: int, occurred_at: datetime) -> dict:
    """Exact online redemption. Retrying the same event_id returns the saved decision."""
    from .online import decide_once
    try:
        ev = Event.model_validate({"event_id": event_id, "type": "GIFTCARD_REDEEM", "card_id": card_id,
                                   "amount": amount, "occurred_at": occurred_at})
    except ValidationError as e:
        raise CardError(422, e.errors()[0]["msg"])
    with db.pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock_shared(%s)", (db.REBUILD_KEY,))
        # one lock per card: concurrent redemptions queue here, so each sees the true balance
        cur.execute("SELECT balance_minor FROM gift_cards WHERE card_id = %s FOR UPDATE", (card_id,))
        row = cur.fetchone()
        if row is None:
            raise CardError(404, f"unknown card {card_id}")

        outcome, replayed = decide_once(cur, ev, row[0], amount)
        cur.execute("SELECT balance_minor FROM gift_cards WHERE card_id = %s", (card_id,))
        return {"event_id": event_id, "status": outcome, "balance_minor": cur.fetchone()[0],
                "replayed": replayed}
