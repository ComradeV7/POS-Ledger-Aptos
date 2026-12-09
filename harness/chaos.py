"""Chaos run: everything hostile at once, then check the ledger against the independent oracle.

    make chaos                       (full run: 100k events, 300 stores, 20 outages)
    make chaos ARGS="--n 20000 --stores 60"

What runs together, through nginx and both replicas:
  * a seeded workload: 12% duplicates, 3% early returns, voids, outages, up to 47h late, and a
    day close per store per day, with batches delivered concurrently across stores
  * 40 gift cards at 2-5 stores that were all offline, then synced mid-chaos
  * loyalty events for shared accounts, shuffled and duplicated, uploaded concurrently
  * the $100 probe store read at ~50 req/s the whole time
  * api2 is SIGKILLed half way through, and restarted a few seconds later
Then: full rebuild twice, and snapshot + tail, comparing SHA-256 hashes.
"""
import argparse
import os
import random
import sys
import tempfile
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

import httpx
import psycopg

from harness import giftcard_sim, loyalty_sim, oracle
from harness.dockerctl import Docker
from harness.generate import generate, with_closes
from harness.net import Gateway
from harness.probe import Probe
from harness.report import Report

NGINX = os.environ.get("NGINX_URL", "http://nginx:80")
API1 = os.environ.get("API1_URL", "http://api1:8000")
API2 = os.environ.get("API2_URL", "http://api2:8000")
DB_URL = os.environ["DATABASE_URL"]
OWNED_FLAGS = ("OVER_RETURN", "RETURN_AGAINST_VOID")


# ---- delivering the workload ----

class Delivery:
    """Stores are sharded over workers, so one store's batches stay in arrival order (as a real
    hub's would) while different stores race each other."""

    def __init__(self, gw: Gateway, batches: list, workers: int):
        self.gw, self.total, self.workers = gw, len(batches), workers
        self.shards = defaultdict(list)
        for b in batches:
            self.shards[b.store_id % workers].append(b)
        self.done = 0
        self.finished = False
        self.statuses = Counter()
        self.failed: list = []
        self.closed: dict = {}            # (store, date) -> (status, total) as it was when the day closed
        self._lock = threading.Lock()

    def run(self) -> None:
        with ThreadPoolExecutor(self.workers) as pool:
            list(pool.map(self._shard, self.shards.values()))
        self.finished = True

    def _shard(self, batches) -> None:
        for b in batches:
            try:
                self._close(b) if b.close_date else self._send(b)
            except Exception as e:                      # noqa: BLE001 - a lost batch is reported, not fatal
                with self._lock:
                    self.failed.append((b.store_id, repr(e)))
            with self._lock:
                self.done += 1

    def _send(self, b) -> None:
        r = self.gw.post(f"/v1/stores/{b.store_id}/batches",
                         json={"events": b.events, "received_at": b.arrive_at.isoformat()})
        r.raise_for_status()
        with self._lock:
            self.statuses.update(x["status"] for x in r.json()["results"])

    def _close(self, b) -> None:
        self.gw.post(f"/v1/stores/{b.store_id}/close", json={"date": b.close_date}).raise_for_status()
        day = self.gw.get(f"/v1/stores/{b.store_id}/days/{b.close_date}").json()
        with self._lock:
            self.closed[(b.store_id, b.close_date)] = (day["status"], day["total_minor"])


def chaos_monkey(delivery: Delivery, docker: Docker | None, at: float, down_for: float,
                 killed: threading.Event, log: dict) -> None:
    """Wait until `at` of the batches are delivered, SIGKILL api2, bring it back later."""
    try:
        while delivery.done < delivery.total * at and not delivery.finished:
            time.sleep(0.2)
        if docker is None:
            return
        log["killed_after_batches"] = delivery.done
        t0 = time.monotonic()
        docker.kill("api2")
        killed.set()
        time.sleep(down_for)
        docker.start("api2")
        log["restarted"] = _wait_healthy(API2)
        log["down_seconds"] = round(time.monotonic() - t0, 1)
    except Exception as e:                              # noqa: BLE001
        log["error"] = repr(e)
    finally:
        killed.set()                                    # never leave the sims waiting


def _wait_healthy(url: str, seconds: int = 90) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{url}/health", timeout=3).status_code == 200:
                return True
        except httpx.TransportError:
            pass
        time.sleep(0.5)
    return False


def in_thread(fn, out: dict, key: str) -> threading.Thread:
    def run():
        try:
            out[key] = fn()
        except Exception as e:                          # noqa: BLE001 - surfaced as a FAIL in the report
            out[key] = {"crashed": repr(e)}
    t = threading.Thread(target=run)
    t.start()
    return t


# ---- reading the ledger back ----

def db_totals(conn, lo: int, hi: int) -> dict:
    """Regular total plus adjustments linked to each original date: what each business date earned."""
    net = defaultdict(int)
    for s, d, r in conn.execute("SELECT store_id, business_date, regular_net_minor FROM day_totals "
                                "WHERE store_id BETWEEN %s AND %s", (lo, hi)):
        net[(s, d.isoformat())] += r
    for s, d, a in conn.execute("SELECT store_id, original_date, sum(delta_minor) FROM adjustments "
                                "WHERE store_id BETWEEN %s AND %s GROUP BY 1, 2", (lo, hi)):
        net[(s, d.isoformat())] += a
    return {k: v for k, v in net.items() if v}


def diff(got: dict, want: dict) -> list:
    return [(k, got.get(k, 0), want.get(k, 0)) for k in sorted(set(got) | set(want)) if got.get(k, 0) != want.get(k, 0)]


def closed_day_drift(gw: Gateway, closed: dict) -> list:
    def look(item):
        (store, date), (status, total) = item
        now = gw.get(f"/v1/stores/{store}/days/{date}").json()
        return None if (now["status"], now["total_minor"]) == (status, total) else (store, date, total, now["total_minor"])
    with ThreadPoolExecutor(16) as pool:
        return [d for d in pool.map(look, closed.items()) if d]


def explain_failures(gw: Gateway, closed: dict, sample: int, seed: int) -> list:
    keys = random.Random(seed).sample(sorted(closed), min(sample, len(closed)))
    def look(k):
        x = gw.get(f"/v1/stores/{k[0]}/days/{k[1]}/explain", params={"limit": 1}).json()
        return None if x["reconciles"] else k
    with ThreadPoolExecutor(16) as pool:
        return [k for k in pool.map(look, keys) if k]


# ---- the run ----

def preflight() -> Docker | None:
    for name, url in (("nginx", NGINX), ("api1", API1), ("api2", API2)):
        if not _wait_healthy(url, seconds=90):               # the stack may have just been started
            sys.exit(f"{name} did not become healthy at {url}")
        h = httpx.get(f"{url}/health", timeout=10).json()
        if h.get("auto_close") is not False:
            sys.exit(f"{name} has the 02:00 closer on: start the stack with AUTO_CLOSE=0 (make chaos does)")
    return Docker() if Docker.available() else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100_000)
    ap.add_argument("--stores", type=int, default=300)
    ap.add_argument("--outages", type=int, default=20)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--kill-at", type=float, default=0.5, help="fraction of batches delivered before api2 is killed")
    ap.add_argument("--down-for", type=float, default=8, help="seconds api2 stays dead")
    args = ap.parse_args()

    report, started = Report(), time.monotonic()
    docker = preflight()
    base = random.randrange(10_000, 800_000_000)            # fresh store ids: reruns never collide
    lo, hi = base + 1, base + args.stores
    gift_base, loy_base, probe_store, tail_store = base + 1_000, base + 2_000, base + 3_000, base + 3_001

    w = with_closes(generate(args.n, args.seed, stores=args.stores, outages=args.outages, store_base=base),
                    range(lo, hi + 1))
    stream = list(w.stream())
    unique = len({(s, e["event_id"]) for s, e in stream})
    report.info("workload", f"{len(stream)} events delivered, {unique} unique, {w.stats['batches']} batches, "
                            f"{w.stats['orphans_first_arrival']} returns/voids arrive before their sale, "
                            f"{args.stores} stores, seed {args.seed}")

    gw = Gateway(NGINX)
    delivery = Delivery(gw, w.batches, args.workers)
    probe = Probe(gw, probe_store)
    killed, log, sims = threading.Event(), {}, {}
    workdir = tempfile.mkdtemp(prefix="hubs-")

    probe.start()
    threads = [
        threading.Thread(target=chaos_monkey, args=(delivery, docker, args.kill_at, args.down_for, killed, log)),
        in_thread(lambda: giftcard_sim.run(gw, args.seed, workdir, gift_base, killed), sims, "gift"),
        in_thread(lambda: loyalty_sim.run(gw, args.seed, loy_base, killed), sims, "loyalty"),
    ]
    threads[0].start()
    progress = threading.Thread(target=_progress, args=(delivery,), daemon=True)
    progress.start()
    delivery.run()
    for t in threads:
        t.join()
    probe.stop_writing()                                    # a rebuild blocks writers; readers carry on

    with psycopg.connect(DB_URL, autocommit=True) as conn:
        check_delivery_and_money(report, conn, delivery, w, stream, unique, gw, lo, hi, gw.retries)
        check_replica_kill(report, docker, log, delivery, gw, probe, probe_store)
        check_sims(report, sims)
        check_rebuild(report, conn, gw, delivery, lo, hi, tail_store, stream)
    probe.stop()
    check_probe(report, probe, gw)

    report.info("elapsed", f"{time.monotonic() - started:.0f}s")
    return report.finish()


def _progress(delivery: Delivery) -> None:
    while not delivery.finished:
        time.sleep(10)
        print(f"  ... {delivery.done}/{delivery.total} batches", flush=True)


# ---- checks ----

def check_delivery_and_money(report, conn, delivery, w, stream, unique, gw, lo, hi, retries) -> None:
    bad = {s: n for s, n in delivery.statuses.items() if s not in ("ACCEPTED", "DUPLICATE")}
    report.check("every batch delivered, none rejected", not delivery.failed and not bad,
                 f"{delivery.total} batches, {retries} client resends, statuses {dict(delivery.statuses)}"
                 + (f", FAILED {delivery.failed[:3]}" if delivery.failed else ""))

    stored = conn.execute("SELECT count(*) FROM events WHERE store_id BETWEEN %s AND %s "
                          "AND type IN ('SALE','VOID','RETURN')", (lo, hi)).fetchone()[0]
    dups = conn.execute("SELECT count(*) FROM ingest_log WHERE kind='DUPLICATE' AND store_id BETWEEN %s AND %s",
                        (lo, hi)).fetchone()[0]
    sent_dups = len(stream) - unique
    report.check("exactly-once: one stored event per unique event", stored == unique and dups >= sent_dups,
                 f"{stored} stored vs {unique} unique; {dups} duplicates ignored (>= {sent_dups} sent)")

    want = oracle.compute(stream)
    got = db_totals(conn, lo, hi)
    d = diff(got, want.net)
    report.check("daily totals match the oracle", not d,
                 f"{len(got)} store-days, checksum {oracle.checksum_of(got)[:16]} vs {want.checksum()[:16]}"
                 + (f"; first mismatches {d[:3]}" if d else ""))

    flags = {(f, s) for f, s in conn.execute("SELECT flag, subject_id FROM flags WHERE flag = ANY(%s) "
                                             "AND store_id BETWEEN %s AND %s", (list(OWNED_FLAGS), lo, hi))}
    late = conn.execute("SELECT count(*) FROM flags WHERE flag='LATE_OVER_48H' AND store_id BETWEEN %s AND %s",
                        (lo, hi)).fetchone()[0]
    report.check("over-return / return-against-void flags match the oracle",
                 flags == {f for f in want.flags if f[0] in OWNED_FLAGS} and late == 0,
                 f"{len(flags)} flags; {late} flagged >48h late (the generator stays under 48h)")

    dispositions = dict(conn.execute("SELECT disposition, count(*) FROM event_audit WHERE store_id BETWEEN %s AND %s "
                                     "GROUP BY 1", (lo, hi)).fetchall())
    report.info("audit trail", ", ".join(f"{k} {v}" for k, v in sorted(dispositions.items())))

    drift = closed_day_drift(gw, delivery.closed)
    adjustments = conn.execute("SELECT count(*), coalesce(sum(delta_minor),0) FROM adjustments WHERE store_id BETWEEN %s AND %s",
                               (lo, hi)).fetchone()
    expected_closes = sum(1 for b in w.batches if b.close_date)
    report.check("closed days never changed", not drift and len(delivery.closed) == expected_closes
                 and all(s == "CLOSED" for s, _ in delivery.closed.values()),
                 f"{len(delivery.closed)} closed store-days re-read, {len(drift)} drifted; "
                 f"{adjustments[0]} late adjustments posted instead")

    bad = explain_failures(gw, delivery.closed, 300, 7)
    report.check("explain lines add up to the stored total", not bad, f"300 sampled store-days, {len(bad)} failed")


def check_replica_kill(report, docker, log, delivery, gw, probe, probe_store) -> None:
    if docker is None:
        report.skip("replica killed mid-run", "no docker socket in the harness container")
        return
    # after the restart both replicas must serve the same, correct figure
    same = all(httpx.get(f"{u}/v1/stores/{probe_store}/days/{day}", timeout=30).json()["total_minor"] == want
               for u in (API1, API2) for day, want in probe.expected_by_day().items())
    report.check("api2 killed mid-run, work finished, api2 came back",
                 "error" not in log and log.get("restarted") is True and not delivery.failed and same,
                 f"SIGKILL after {log.get('killed_after_batches')} of {delivery.total} batches, "
                 f"down {log.get('down_seconds')}s, {gw.retries} client resends, "
                 + (log["error"] if "error" in log else "api1 and api2 agree again"))


def check_sims(report, sims) -> None:
    g = sims.get("gift", {})
    if "crashed" in g:
        report.check("gift cards: offline cap, exact online, flags", False, g["crashed"])
    else:
        ok = not g["over_cap"] and not g["wrong_balance"] and not g["unflagged"] and not g["unsynced"] \
            and g["max_overspend"] <= giftcard_sim.K * giftcard_sim.L
        report.check("gift cards: offline spend <= K x L, balances exact, overspend flagged", ok,
                     f"{g['cards']} cards, {g['overspent_cards']} overspent (worst ${g['max_overspend'] / 100:.2f}, "
                     f"cap ${giftcard_sim.K * giftcard_sim.L / 100:.2f}); over cap {g['over_cap'][:2]}, "
                     f"wrong balance {g['wrong_balance'][:2]}, flag mismatch {g['unflagged'][:2]}, unsynced {g['unsynced']}")
        report.info("gift card friction", f"{g['friction_pct']}% of {g['attempts']} offline attempts declined "
                                          f"(the price of the cap)")
    l = sims.get("loyalty", {})
    if "crashed" in l:
        report.check("loyalty balances converge", False, l["crashed"])
    else:
        report.check("loyalty balances equal the oracle, negatives flagged", not l["wrong"] and not l["flag_mismatch"],
                     f"{l['accounts']} accounts, {l['events']} events (12% duplicated, shuffled, 8 uploaders), "
                     f"{l['negative']} negative; wrong {l['wrong'][:2]}, flag mismatch {l['flag_mismatch'][:2]}")


def check_rebuild(report, conn, gw, delivery, lo, hi, tail_store, stream) -> None:
    admin = Gateway(API1, timeout=3600)
    try:
        t0 = time.monotonic()
        r1 = admin.post("/v1/admin/rebuild", json={"mode": "scratch", "verify": True}, tries=1).json()
        full = time.monotonic() - t0
        report.check("rebuild from the log reproduces the live state", r1["match"] is True,
                     f"{r1['events_replayed']} events in {full:.0f}s; changed tables {r1.get('changed_tables')}")

        r2 = admin.post("/v1/admin/rebuild", json={"mode": "scratch", "verify": True}, tries=1).json()
        same = r2["after"] == r1["after"]
        report.check("second rebuild gives an identical SHA-256", same,
                     f"totals {r1['after']['totals_sha256'][:16]}  state {r1['after']['state_sha256'][:16]}")

        admin.post("/v1/admin/snapshot", tries=1).raise_for_status()
        tail = [{"event_id": f"tail:{i}", "type": "SALE", "sale_id": f"tail-{tail_store}-{i}", "amount": 100 + i,
                 "occurred_at": "2026-12-09T10:00:00+00:00"} for i in range(25)]
        gw.post(f"/v1/stores/{tail_store}/batches", json={"events": tail}).raise_for_status()
        t0 = time.monotonic()
        r3 = admin.post("/v1/admin/rebuild", json={"mode": "snapshot", "verify": True}, tries=1).json()
        fast = time.monotonic() - t0
        report.check("snapshot + tail rebuild matches the live state", r3["match"] is True and r3["events_replayed"] == 25,
                     f"replayed {r3['events_replayed']} events in {fast:.1f}s vs {full:.0f}s for the full log")
    except Exception as e:                              # noqa: BLE001
        report.check("rebuild checks ran", False, repr(e))
        return

    want = oracle.compute(stream)
    d = diff(db_totals(conn, lo, hi), want.net)
    report.check("after rebuilds: totals still match the oracle", not d, f"{len(d)} mismatches")
    drift = closed_day_drift(gw, delivery.closed)
    report.check("after rebuilds: closed days still unchanged", not drift, f"{len(drift)} drifted")


def check_probe(report, probe: Probe, gw: Gateway) -> None:
    totals = sum(gw.get(f"/v1/stores/{probe.store}/days/{d}").json()["total_minor"] for d in probe.acked)
    report.check("probe store: never a partial batch, never backwards", not probe.violations,
                 f"{probe.reads} reads, {len(probe.violations)} violations"
                 + (f": {probe.violations[:2]}" if probe.violations else ""))
    report.check("probe store: reads kept working through the kill and the rebuild", probe.errors == 0,
                 f"{probe.errors} failed reads; p50 {probe.percentile(0.5) * 1000:.0f} ms, "
                 f"p99 {probe.percentile(0.99) * 1000:.0f} ms, worst {max(probe.latencies, default=0) * 1000:.0f} ms")
    report.check("probe store: final total is exactly what was acknowledged", totals == probe.expected_total(),
                 f"${totals / 100:.2f} stored, ${probe.expected_total() / 100:.2f} acknowledged "
                 f"({sum(probe.acked.values())} batches of $100)")


if __name__ == "__main__":
    sys.exit(main())
