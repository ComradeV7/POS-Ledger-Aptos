"""Reference model: what the ledger *should* say, computed from raw events.

Deliberately imports nothing from the app, so an app bug can't hide inside it.
It is order-independent by construction: it reads every event first, then decides.
"""
import hashlib
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Iterable
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Kolkata")


def business_date(occurred_at: str) -> str:
    """Local wall-clock time minus 2 hours, then take the date."""
    local = datetime.fromisoformat(occurred_at).astimezone(TZ).replace(tzinfo=None)
    return (local - timedelta(hours=2)).date().isoformat()


@dataclass
class Expected:
    # (store_id, business_date) -> net minor units; voided and parked sales add nothing
    net: dict = field(default_factory=dict)
    parked: set = field(default_factory=set)     # sale_ids with a return/void but no sale yet
    voided: set = field(default_factory=set)
    flags: set = field(default_factory=set)      # (flag, subject)
    duplicates_ignored: int = 0
    loyalty: dict = field(default_factory=dict)  # account_id -> points; negative balances are flagged

    def day(self, store_id: int, date: str) -> int:
        return self.net.get((store_id, date), 0)

    def checksum(self) -> str:
        return checksum_of(self.net)


def checksum_of(net: dict) -> str:
    """Hash of every non-zero store-day total, in a fixed order."""
    lines = [f"{s}|{d}|{v}" for (s, d), v in sorted(net.items()) if v]
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def compute(stream: Iterable[tuple[int, dict]]) -> Expected:
    """stream: (store_id, event) pairs in any order, duplicates allowed."""
    seen = set()
    dups = 0
    sales = {}                       # sale_id -> (store, date, amount)
    voids = set()
    returns = defaultdict(list)      # sale_id -> [(store, event_id, date, amount)]
    points = defaultdict(int)

    for store, ev in stream:
        key = (store, ev["event_id"])
        if key in seen:
            dups += 1
            continue
        seen.add(key)
        kind = ev["type"]
        if kind == "SALE":
            sales[ev["sale_id"]] = (store, business_date(ev["occurred_at"]), ev["amount"])
        elif kind == "VOID":
            voids.add(ev["sale_id"])
        elif kind == "RETURN":
            returns[ev["sale_id"]].append(
                (store, ev["event_id"], business_date(ev["occurred_at"]), ev["amount"]))
        elif kind == "LOYALTY_EARN":
            points[ev["account_id"]] += ev["points"]
        elif kind == "LOYALTY_BURN":
            points[ev["account_id"]] -= ev["points"]

    out = Expected(duplicates_ignored=dups, loyalty=dict(points))
    out.flags |= {("LOYALTY_NEGATIVE", acct) for acct, bal in points.items() if bal < 0}
    net = defaultdict(int)

    for sale_id in voids | set(returns):
        if sale_id not in sales:
            out.parked.add(sale_id)

    for sale_id, (store, date, amount) in sales.items():
        rets = returns.get(sale_id, [])
        if sale_id in voids:
            out.voided.add(sale_id)
            for r_store, r_id, _, _ in rets:
                out.flags.add(("RETURN_AGAINST_VOID", f"{r_store}:{r_id}"))
            continue                                   # contributes nothing
        net[(store, date)] += amount
        for r_store, _, r_date, r_amount in rets:
            net[(r_store, r_date)] -= r_amount         # a return counts on its own date
        if sum(r[3] for r in rets) > amount:
            out.flags.add(("OVER_RETURN", sale_id))    # applied, but flagged

    out.net = dict(net)
    return out
