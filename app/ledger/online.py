"""Online decisions (gift card redemption, loyalty burn): exact, and made once per event_id.

The caller holds the lock for the thing being spent and passes its balance. The decision is saved
on the event, so a retry gets the same answer and a rebuild replays it instead of deciding again.
"""
from . import config, db
from .errors import ClientError
from .events import Event, content_hash


def decide_once(cur, ev: Event, balance: int, cost: int) -> tuple[str, bool]:
    """Returns (APPROVED | DECLINED, replayed)."""
    from .apply import apply
    from .ingest import insert_event

    cur.execute("SELECT payload_hash, outcome FROM events WHERE store_id = %s AND event_id = %s",
                (config.ONLINE_STORE_ID, ev.event_id))
    seen = cur.fetchone()
    if seen:
        if seen[0] != content_hash(ev):
            raise ClientError(409, f"event_id {ev.event_id} was used for a different request")
        return seen[1], True

    outcome = "APPROVED" if balance >= cost else "DECLINED"
    stored = insert_event(cur, config.ONLINE_STORE_ID, ev, outcome=outcome)
    apply(cur, stored)                         # the same path rebuild uses
    db.notify_changed(cur)
    return outcome, False
