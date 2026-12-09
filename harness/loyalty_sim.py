"""Loyalty under chaos: earns and burns for shared accounts, duplicated and shuffled, uploaded
concurrently by many stores through both replicas. Every balance must equal the oracle's.
"""
import random
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from harness import oracle
from harness.net import Gateway


def run(gw: Gateway, seed: int, store_base: int, wait_before_sync, n_accounts: int = 60) -> dict:
    rnd = random.Random(seed)
    stores = [store_base + i for i in range(1, 21)]
    at = datetime.now(timezone.utc).isoformat()

    sent = []                                                   # (store, event)
    for a in range(n_accounts):
        account = f"loy-{store_base}-{a}"
        for i in range(rnd.randint(3, 10)):
            kind = "LOYALTY_EARN" if rnd.random() < 0.45 else "LOYALTY_BURN"
            store = rnd.choice(stores)                          # accounts are used at many stores
            sent.append((store, {"event_id": f"{account}:{i}", "type": kind, "account_id": account,
                                 "points": rnd.randrange(50, 500), "occurred_at": at}))
    sent += rnd.sample(sent, round(len(sent) * 0.12))           # same event, same store, again
    rnd.shuffle(sent)

    by_store: dict[int, list] = {}
    for store, ev in sent:
        by_store.setdefault(store, []).append(ev)
    batches = [(s, evs[i:i + 8]) for s, evs in by_store.items() for i in range(0, len(evs), 8)]
    rnd.shuffle(batches)

    wait_before_sync.wait(timeout=600)
    with ThreadPoolExecutor(8) as pool:                         # concurrent, overlapping accounts
        for r in pool.map(lambda b: gw.post(f"/v1/stores/{b[0]}/batches", json={"events": b[1]}), batches):
            r.raise_for_status()

    want = oracle.compute(sent)
    wrong, missing_flag = [], []
    flags = {f["subject_id"] for f in gw.get("/v1/flags", params={"flag": "LOYALTY_NEGATIVE", "limit": 5000}).json()["flags"]}
    for account, balance in want.loyalty.items():
        got = gw.get(f"/v1/loyalty/{account}").json()["balance_points"]
        if got != balance:
            wrong.append((account, got, balance))
        if (balance < 0) != (account in flags):
            missing_flag.append(account)
    return {"accounts": len(want.loyalty), "events": len(sent), "negative": sum(v < 0 for v in want.loyalty.values()),
            "wrong": wrong, "flag_mismatch": missing_flag}
