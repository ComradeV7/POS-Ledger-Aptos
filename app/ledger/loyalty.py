"""Loyalty points.

A balance is the sum of every unique earn and burn. Events are deduplicated by event_id and
addition commutes, so every arrival order gives the same balance.

Negative balance policy:
  * offline burns are always recorded (the customer already got the discount), so a balance can
    go negative: 500 - 300 - 300 = -100;
  * the account is flagged LOYALTY_NEGATIVE while it is below zero;
  * online burns are declined unless the balance covers them, so none succeed while it is negative;
  * later earns repay the debt, and the flag clears once the balance is back to zero or more.
There is no clawback when a sale is returned or voided: earns are independent events.
"""
from datetime import datetime

from pydantic import ValidationError

from . import db
from .errors import ClientError
from .events import Event
from .flags import clear_flag, raise_flag


def apply_loyalty(cur, ev: dict) -> None:
    if ev["outcome"] == "DECLINED":            # a saved online decision: nothing happened
        return
    delta = ev["points"] if ev["type"] == "LOYALTY_EARN" else -ev["points"]
    cur.execute(
        """INSERT INTO loyalty_accounts (account_id, balance_points) VALUES (%s, %s)
           ON CONFLICT (account_id)
           DO UPDATE SET balance_points = loyalty_accounts.balance_points + EXCLUDED.balance_points
           RETURNING balance_points""",
        (ev["account_id"], delta))
    balance = cur.fetchone()[0]

    if balance < 0:
        raise_flag(cur, "LOYALTY_NEGATIVE", "account", ev["account_id"], ev["store_id"],
                   ev["business_date"], f"balance {balance}")
    elif balance - delta < 0:                  # it was negative and this event repaid it
        clear_flag(cur, "LOYALTY_NEGATIVE", "account", ev["account_id"])


def get_account(account_id: str) -> dict:
    with db.pool.connection() as conn:
        row = conn.execute("SELECT balance_points FROM loyalty_accounts WHERE account_id = %s",
                           (account_id,)).fetchone()
    balance = row[0] if row else 0             # an account with no events simply has nothing yet
    return {"account_id": account_id, "balance_points": balance, "negative": balance < 0}


def burn_online(account_id: str, event_id: str, points: int, occurred_at: datetime) -> dict:
    """Exact online burn: approved only if the balance covers it. Retries return the saved decision."""
    from .online import decide_once
    try:
        ev = Event.model_validate({"event_id": event_id, "type": "LOYALTY_BURN", "account_id": account_id,
                                   "points": points, "occurred_at": occurred_at})
    except ValidationError as e:
        raise ClientError(422, e.errors()[0]["msg"])

    with db.pool.connection() as conn, conn.transaction():
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock_shared(%s)", (db.REBUILD_KEY,))
        # an account may not have a row yet, so lock by key: concurrent burns queue and each sees
        # the true balance
        cur.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))", (db.ACCOUNT_LOCK_CLASS, account_id))
        cur.execute("SELECT balance_points FROM loyalty_accounts WHERE account_id = %s", (account_id,))
        row = cur.fetchone()
        balance = row[0] if row else 0

        outcome, replayed = decide_once(cur, ev, balance, points)
        cur.execute("SELECT balance_points FROM loyalty_accounts WHERE account_id = %s", (account_id,))
        row = cur.fetchone()
        return {"event_id": event_id, "status": outcome, "balance_points": row[0] if row else 0,
                "replayed": replayed}
