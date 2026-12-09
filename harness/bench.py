"""Snapshot benchmark: how much faster is snapshot + tail than replaying the whole log?

Events are seeded straight into Postgres with COPY (going through HTTP would take hours at this
size) in a throwaway database, so the real ledger is never touched.

    python -m harness.bench --n 200000 --tail 50000
"""
import argparse
import itertools
import os
import random
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone

import psycopg

from ledger import db, rebuild

IST = timezone(timedelta(hours=5, minutes=30))
COLUMNS = "store_id, event_id, type, sale_id, amount, occurred_at, business_date, received_at, payload, payload_hash"


def gen_rows(total: int, stores: int, days: int, seed: int = 1):
    """Plausible traffic in arrival order: sales, returns, voids, a few late (after-close) events,
    and a DAY_CLOSED per store each morning."""
    rnd = random.Random(seed)
    day0 = datetime(2026, 11, 1, tzinfo=IST)
    recent = deque(maxlen=50_000)            # (store, sale_id, amount) that returns/voids can refer to
    voided, i = set(), 0
    per_day = max(1, total // days)

    def row(store, kind, sale_id, amount, at, biz, event_id=None):
        return (store, event_id or f"{store}:1:{i}", kind, sale_id, amount, at, biz, at + timedelta(minutes=5),
                "{}", "bench")

    for d in range(days):
        day = day0 + timedelta(days=d)
        if d:                                                          # yesterday closes at 02:00
            closes = (day0 + timedelta(days=d - 1)).date()
            for s in range(1, stores + 1):
                yield row(s, "DAY_CLOSED", None, None, day + timedelta(hours=2), closes,
                          event_id=f"close:{s}:{closes.isoformat()}")
        for _ in range(per_day - (stores if d else 0)):
            i += 1
            late = d > 0 and rnd.random() < 0.05                       # belongs to yesterday: an adjustment
            biz_day = day - timedelta(days=1) if late else day
            at = biz_day + timedelta(hours=6, seconds=rnd.randrange(17 * 3600))
            r = rnd.random()
            if r < 0.72 or not recent:
                store, amount = rnd.randrange(1, stores + 1), rnd.randrange(50, 50_000)
                sale_id = f"{store}-S{i}"
                recent.append((store, sale_id, amount))
                yield row(store, "SALE", sale_id, amount, at, biz_day.date())
            else:
                store, sale_id, amount = rnd.choice(recent)
                if r < 0.95 or sale_id in voided:
                    yield row(store, "RETURN", sale_id, rnd.randrange(1, amount + 1), at, biz_day.date())
                else:
                    voided.add(sale_id)
                    yield row(store, "VOID", sale_id, None, at, biz_day.date())


def seed(url: str, rows) -> int:
    n = 0
    with psycopg.connect(url, autocommit=True) as conn, conn.cursor().copy(
            f"COPY events ({COLUMNS}) FROM STDIN") as cp:
        for r in rows:
            cp.write_row(r)
            n += 1
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=200_000, help="events in the snapshot")
    ap.add_argument("--tail", type=int, default=50_000, help="events after the snapshot")
    ap.add_argument("--stores", type=int, default=300)
    ap.add_argument("--days", type=int, default=14)
    args = ap.parse_args()

    admin_url = os.environ["DATABASE_URL"]
    name = f"bench_{uuid.uuid4().hex[:8]}"
    url = admin_url.rsplit("/", 1)[0] + f"/{name}"
    with psycopg.connect(admin_url, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
    db.open_pool(url)
    try:
        db.apply_schema()
        rows = gen_rows(args.n + args.tail, args.stores, args.days)

        t = time.monotonic()
        seeded = seed(url, itertools.islice(rows, args.n))
        print(f"seeded {seeded:,} events with COPY in {time.monotonic() - t:.1f}s")

        # verify=False: time the rebuild itself, not the hashing around it
        first = rebuild.rebuild("scratch", verify=False)          # builds the read models the first time
        rate = first["events_replayed"] / first["seconds"]
        print(f"full replay of {first['events_replayed']:,} events: {first['seconds']}s ({rate:,.0f} events/s)")

        t = time.monotonic()
        snap = rebuild.take_snapshot()
        print(f"snapshot at seq {snap['upto_seq']:,}: {time.monotonic() - t:.1f}s (includes hashing the state)")

        seed(url, rows)                                           # the tail that arrives afterwards
        total = args.n + args.tail

        full = rebuild.rebuild("scratch", verify=False)
        full_hash = rebuild.current_hashes()
        fast = rebuild.rebuild("snapshot", verify=False)
        fast_hash = rebuild.current_hashes()
        print(f"\nafter {total:,} events:")
        print(f"  full replay        {full['seconds']:>8}s   replayed {full['events_replayed']:>9,}")
        print(f"  snapshot + tail    {fast['seconds']:>8}s   replayed {fast['events_replayed']:>9,}")
        print(f"  speed-up           {full['seconds'] / fast['seconds']:.1f}x")

        # the tail was COPYed in without apply(), so only the two rebuilds can be compared
        same = full_hash["state_sha256"] == fast_hash["state_sha256"]
        print(f"  identical state hash from both paths: {'PASS' if same else 'FAIL'}")
        print(f"  totals sha256: {fast_hash['totals_sha256']}")

        # a straight-line projection from the measured replay rate, labelled as such
        for big in (1_000_000, 10_000_000):
            print(f"  projected full replay at {big:>10,} events: {big / rate / 60:6.1f} min "
                  f"(snapshot + {args.tail:,} tail: ~{args.tail / rate:.0f}s + snapshot restore)")
        if not same:
            raise SystemExit(1)
    finally:
        db.pool.close()
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


if __name__ == "__main__":
    main()
