"""Seeded workload: duplicates, orphan returns, early voids, 48h shuffle, store outages.

Same seed => same workload, so any failure can be replayed.
    python -m harness.generate --n 100000 --seed 1
"""
import argparse
import random
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
START = datetime(2026, 11, 1, 6, 0, tzinfo=IST)
DAYS = 10
H = timedelta(hours=1)

# Worst case lateness: 34h jitter + 6h resend + 6h outage + 1h batching = 47h (< 48h).
MAX_JITTER_H = 34
BATCH_MAX, BATCH_WINDOW = 100, H


@dataclass
class Batch:
    store_id: int
    arrive_at: datetime
    events: list
    close_date: str | None = None   # set => this is a day close for that date (sent via /close)


@dataclass
class Workload:
    batches: list
    stats: dict = field(default_factory=dict)

    def stream(self):
        """(store_id, event) for every delivered event, duplicates included."""
        for b in self.batches:
            for ev in b.events:
                yield b.store_id, ev


def generate(n: int = 100_000, seed: int = 1, stores: int = 300, outages: int = 20,
             dup_rate: float = 0.12, orphan_rate: float = 0.03, store_base: int = 0) -> Workload:
    """Store ids are store_base+1 .. store_base+stores (a base keeps repeated runs apart)."""
    rng = random.Random(seed)
    unique = round(n * (1 - dup_rate))
    n_sales = round(unique * 0.72)
    n_void = round(unique * 0.04)
    n_ret = unique - n_sales - n_void

    sales = _make_sales(rng, n_sales, stores, store_base)
    voids = _make_voids(rng, sales, n_void)
    rets = _make_returns(rng, sales, n_ret)
    events = sales + voids + rets
    _assign_ids(rng, events)

    # base delay: most events arrive fast, some very late
    for e in events:
        e["_delay"] = timedelta(hours=rng.uniform(0, 1) if rng.random() < 0.7
                                else rng.uniform(1, MAX_JITTER_H))
    _force_early(rng, sales, rets, "return", round(n * orphan_rate))
    _force_early(rng, sales, voids, "void", n_void // 3)

    deliveries = [(e["_store"], e, e["occurred_at_dt"] + e["_delay"]) for e in events]
    deliveries += _duplicates(rng, deliveries, n - unique)
    deliveries = _apply_outages(rng, deliveries, stores, outages, store_base)

    batches = _batch(deliveries)
    return Workload(batches, _stats(batches, sales))


def with_closes(w: Workload, store_ids, days: int = 15, grace_min: int = 0) -> Workload:
    """Add a day close per store per date at 02:00 (+grace) the next morning, in arrival order.

    Anything that arrives after its date's close becomes an adjustment."""
    closes = []
    first = START.date()
    for store in store_ids:
        for i in range(days):
            day = first + timedelta(days=i)
            at = datetime.combine(day + timedelta(days=1), datetime.min.time().replace(hour=2),
                                  tzinfo=IST) + timedelta(minutes=grace_min)
            closes.append(Batch(store, at, [], close_date=day.isoformat()))
    merged = sorted(w.batches + closes, key=lambda b: b.arrive_at)   # stable: ties keep data first
    return Workload(merged, w.stats)


def _make_sales(rng, count, stores, store_base):
    out = []
    for i in range(count):
        store = store_base + rng.randrange(1, stores + 1)
        at = START + timedelta(seconds=rng.randrange(DAYS * 86400))
        out.append({"type": "SALE", "sale_id": f"{store}-S{i}", "amount": rng.randrange(50, 50_000),
                    "occurred_at_dt": at, "_store": store})
    return out


def _make_voids(rng, sales, count):
    out = []
    for s in rng.sample(sales, count):
        at = s["occurred_at_dt"] + timedelta(minutes=rng.randrange(1, 90))
        out.append({"type": "VOID", "sale_id": s["sale_id"], "occurred_at_dt": at,
                    "_store": s["_store"]})
    return out


def _make_returns(rng, sales, count):
    out = []
    for _ in range(count):
        s = rng.choice(sales)
        amount = rng.randrange(1, s["amount"] + 1)
        if rng.random() < 0.02:                       # sometimes a return exceeds the sale
            amount = s["amount"] + rng.randrange(1, 500)
        at = s["occurred_at_dt"] + timedelta(minutes=rng.randrange(30, 3 * 24 * 60))
        out.append({"type": "RETURN", "sale_id": s["sale_id"], "amount": amount,
                    "occurred_at_dt": at, "_store": s["_store"]})
    return out


def _assign_ids(rng, events):
    """Terminal ids are assigned once per event: store:terminal:local_seq."""
    seq = defaultdict(int)
    for e in sorted(events, key=lambda e: e["occurred_at_dt"]):
        terminal = rng.randrange(1, 9)
        seq[(e["_store"], terminal)] += 1
        e["event_id"] = f"{e['_store']}:{terminal}:{seq[(e['_store'], terminal)]}"


def _force_early(rng, sales, dependents, kind, count):
    """Make `count` return/void events arrive before the sale they refer to."""
    by_id = {s["sale_id"]: s for s in sales}
    # only dependents close enough to their sale that holding the sale back fits under the cap
    limit = timedelta(hours=MAX_JITTER_H - 3)
    pool = [e for e in dependents
            if e["occurred_at_dt"] - by_id[e["sale_id"]]["occurred_at_dt"] <= limit]
    for e in rng.sample(pool, min(count, len(pool))):
        e["_delay"] = timedelta(hours=rng.uniform(0, 0.5))
        sale = by_id[e["sale_id"]]
        # sale is held back long enough that the dependent is surely first
        need = (e["occurred_at_dt"] - sale["occurred_at_dt"]) + e["_delay"] + H
        sale["_delay"] = max(sale["_delay"], need)


def _duplicates(rng, deliveries, count):
    out = []
    for store, e, arrive in rng.sample(deliveries, count):
        extra = timedelta(0) if rng.random() < 0.3 else timedelta(hours=rng.uniform(0, 6))
        out.append((store, e, arrive + extra))
    return out


def _apply_outages(rng, deliveries, stores, count, store_base):
    """A store that is offline holds its events until the link is back."""
    windows = defaultdict(list)
    for _ in range(count):
        start = START + timedelta(seconds=rng.randrange(DAYS * 86400))
        windows[store_base + rng.randrange(1, stores + 1)].append(
            (start, start + timedelta(hours=rng.uniform(1, 6))))
    out = []
    for store, e, arrive in deliveries:
        for lo, hi in windows.get(store, ()):
            if lo <= arrive < hi:
                arrive = hi
        out.append((store, e, arrive))
    return out


def _batch(deliveries):
    """The hub uploads per store: up to 100 events, or whatever piled up in an hour."""
    per_store = defaultdict(list)
    for d in deliveries:
        per_store[d[0]].append(d)
    batches = []
    for store, items in per_store.items():
        items.sort(key=lambda d: d[2])
        group = []
        for d in items:
            if group and (len(group) >= BATCH_MAX or d[2] - group[0][2] > BATCH_WINDOW):
                batches.append(_close(store, group))
                group = []
            group.append(d)
        if group:
            batches.append(_close(store, group))
    batches.sort(key=lambda b: b.arrive_at)
    return batches


def _close(store, group):
    return Batch(store, group[-1][2], [_wire(e) for _, e, _ in group])


def _wire(e):
    """The event as a terminal sends it (no internal fields)."""
    out = {"event_id": e["event_id"], "type": e["type"], "sale_id": e["sale_id"],
           "occurred_at": e["occurred_at_dt"].isoformat()}
    if "amount" in e:
        out["amount"] = e["amount"]
    return out


def _stats(batches, sales):
    first = {}
    for b in batches:
        for ev in b.events:
            first.setdefault((ev["type"], ev["sale_id"], ev["event_id"]), b.arrive_at)
    sale_at = {k[1]: t for k, t in first.items() if k[0] == "SALE"}
    orphans = sum(1 for (typ, sid, _), t in first.items()
                  if typ != "SALE" and t < sale_at.get(sid, datetime.max.replace(tzinfo=IST)))
    return {"batches": len(batches), "events": sum(len(b.events) for b in batches),
            "unique": len(first), "orphans_first_arrival": orphans, "sales": len(sales)}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100_000)
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()
    w = generate(args.n, args.seed)
    print(w.stats)
