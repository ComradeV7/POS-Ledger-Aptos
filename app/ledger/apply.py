from datetime import timedelta

from . import booking, dayclose, giftcards, loyalty
from .errors import ApplyError  # noqa: F401  (re-exported: ingest catches apply.ApplyError)
from .flags import raise_flag

MONEY = {"SALE", "RETURN", "VOID"}
LATE_AFTER = timedelta(hours=48)
SYSTEM = {"DAY_CLOSED", "GIFTCARD_ISSUED"}      # created by the ledger, never late


def apply(cur, ev: dict) -> None:
    """Apply one stored event to the read models. Ingest and rebuild both call this."""
    if ev["store_id"] > 0:
        _know_store(cur, ev["store_id"])
    if ev["type"] not in SYSTEM:
        _flag_if_late(cur, ev)

    kind = ev["type"]
    if kind in MONEY:
        booking.apply_money_event(cur, ev)
    elif kind == "DAY_CLOSED":
        dayclose.apply_close(cur, ev)
    elif kind == "GIFTCARD_ISSUED":
        giftcards.apply_issue(cur, ev)
    elif kind == "GIFTCARD_REDEEM":
        giftcards.apply_redeem(cur, ev)
    elif kind in ("LOYALTY_EARN", "LOYALTY_BURN"):
        loyalty.apply_loyalty(cur, ev)


def _know_store(cur, store_id: int) -> None:
    # the closer walks store_state, so every store that ever sent an event gets a row
    cur.execute("INSERT INTO store_state (store_id) VALUES (%s) ON CONFLICT DO NOTHING", (store_id,))


def _flag_if_late(cur, ev: dict) -> None:
    # accepted anyway, because the money is real; finance just gets to see it
    if ev["received_at"] - ev["occurred_at"] > LATE_AFTER:
        raise_flag(cur, "LATE_OVER_48H", "event", f"{ev['store_id']}:{ev['event_id']}", ev["store_id"],
                   ev["business_date"], f"received {ev['received_at'] - ev['occurred_at']} after it happened",
                   sale_id=ev["sale_id"])
