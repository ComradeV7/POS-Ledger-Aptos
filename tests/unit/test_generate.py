from datetime import datetime, timedelta

from harness.generate import generate
from harness.oracle import compute

N = 20_000


def test_same_seed_same_workload():
    a, b = generate(2_000, seed=7, stores=20, outages=3), generate(2_000, seed=7, stores=20, outages=3)
    assert [x.events for x in a.batches] == [x.events for x in b.batches]
    assert generate(2_000, seed=8, stores=20, outages=3).batches[0].events != a.batches[0].events


def test_shape_matches_the_spec():
    w = generate(N, seed=1)
    stats = w.stats
    assert stats["events"] == N
    assert abs((N - stats["unique"]) / N - 0.12) < 0.005          # 12% duplicates
    assert stats["orphans_first_arrival"] >= 0.02 * N              # ~3% orphans, some lost to outages
    assert all(len(b.events) <= 100 for b in w.batches)
    assert all(b.store_id for b in w.batches)


def test_nothing_arrives_more_than_48h_late():
    w = generate(N, seed=2)
    occurred = {}
    for _, e in w.stream():
        occurred[e["event_id"]] = datetime.fromisoformat(e["occurred_at"])
    for b in w.batches:
        for e in b.events:
            assert b.arrive_at - occurred[e["event_id"]] <= timedelta(hours=48)


def test_batches_are_in_arrival_order_and_come_from_one_store():
    w = generate(5_000, seed=3, stores=30)
    times = [b.arrive_at for b in w.batches]
    assert times == sorted(times)
    for b in w.batches:
        assert all(e["event_id"].split(":")[0] == str(b.store_id) for e in b.events)


def test_oracle_sees_through_the_noise():
    # the delivered (noisy) stream must give the same answer as the clean unique events
    w = generate(N, seed=4)
    noisy = compute(w.stream())
    clean, seen = [], set()
    for s, e in w.stream():
        if (s, e["event_id"]) not in seen:
            seen.add((s, e["event_id"]))
            clean.append((s, e))
    assert compute(clean).checksum() == noisy.checksum()
    assert noisy.duplicates_ignored == N - len(seen)
    assert noisy.parked == set()               # every sale eventually arrives
    assert noisy.voided and noisy.flags
