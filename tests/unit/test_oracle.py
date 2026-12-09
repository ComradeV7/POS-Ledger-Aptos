import random

from hypothesis import given, settings, strategies as st

from harness.oracle import business_date, compute

AT = "2026-11-23T21:00:00+05:30"          # business date 2026-11-23


def ev(event_id, kind, sale_id, amount=None, at=AT):
    e = {"event_id": event_id, "type": kind, "sale_id": sale_id, "occurred_at": at}
    if amount is not None:
        e["amount"] = amount
    return e


def run(events, store=12):
    return compute((store, e) for e in events)


def test_duplicate_sale_counts_once():
    out = run([ev("e-101", "SALE", "s-1", 1250)] * 3)
    assert out.day(12, "2026-11-23") == 1250 and out.duplicates_ignored == 2


def test_void_before_sale_gives_zero():
    out = run([ev("v-7", "VOID", "s-40"), ev("e-1", "SALE", "s-40", 900)])
    assert out.day(12, "2026-11-23") == 0 and "s-40" in out.voided


def test_orphan_return_is_parked_then_resolved():
    only_return = run([ev("r-9", "RETURN", "s-55", 300, "2026-11-24T10:00:00+05:30")])
    assert only_return.parked == {"s-55"} and only_return.net == {}
    both = run([ev("r-9", "RETURN", "s-55", 300, "2026-11-24T10:00:00+05:30"),
                ev("e-2", "SALE", "s-55", 1000)])
    assert both.day(12, "2026-11-23") == 1000 and both.day(12, "2026-11-24") == -300
    assert both.parked == set()


def test_return_counts_on_its_own_date():
    out = run([ev("a", "SALE", "s-1", 1000), ev("b", "RETURN", "s-1", 400, "2026-11-25T12:00:00+05:30")])
    assert out.net == {(12, "2026-11-23"): 1000, (12, "2026-11-25"): -400}


def test_return_against_void_is_flagged_and_contributes_nothing():
    out = run([ev("a", "SALE", "s-1", 1000), ev("b", "VOID", "s-1"), ev("c", "RETURN", "s-1", 100)])
    assert out.net == {} and ("RETURN_AGAINST_VOID", "12:c") in out.flags


def test_over_return_is_applied_and_flagged():
    out = run([ev("a", "SALE", "s-1", 1000), ev("b", "RETURN", "s-1", 700), ev("c", "RETURN", "s-1", 700)])
    assert out.day(12, "2026-11-23") == -400 and ("OVER_RETURN", "s-1") in out.flags


def test_business_date_boundary():
    assert business_date("2026-11-24T01:59:59+05:30") == "2026-11-23"
    assert business_date("2026-11-24T02:00:00+05:30") == "2026-11-24"


def test_same_event_id_in_two_stores_is_two_events():
    out = compute([(1, ev("e-1", "SALE", "1-s", 100)), (2, ev("e-1", "SALE", "2-s", 100))])
    assert out.duplicates_ignored == 0 and out.day(1, "2026-11-23") == 100


# The oracle itself must not care about order or resends: shuffle + duplicate, same answer.
event_strategy = st.lists(
    st.tuples(st.sampled_from(["SALE", "RETURN", "VOID"]), st.integers(0, 4), st.integers(1, 5000),
              st.integers(0, 3)),
    max_size=40)


@given(event_strategy, st.randoms())
@settings(max_examples=200)
def test_oracle_is_order_and_duplicate_independent(raw, rnd):
    events, sale_seen = [], set()
    for i, (kind, sale, amount, day) in enumerate(raw):
        sid = f"s-{sale}"
        if kind == "SALE":
            if sid in sale_seen:
                continue                      # one SALE per sale_id
            sale_seen.add(sid)
        at = f"2026-11-{20 + day}T12:00:00+05:30"
        events.append(ev(f"e-{i}", kind, sid, None if kind == "VOID" else amount, at))
    shuffled = events + rnd.sample(events, len(events) // 2)      # add resends
    rnd.shuffle(shuffled)
    a, b = run(events), run(shuffled)
    assert (a.net, a.parked, a.voided, a.flags) == (b.net, b.parked, b.voided, b.flags)
    assert a.checksum() == b.checksum()


def test_loyalty_balance_is_order_independent_and_negative_is_flagged():
    def l(event_id, kind, points):
        return {"event_id": event_id, "type": kind, "account_id": "a-1", "points": points, "occurred_at": AT}

    stream = [(1, l("e", "LOYALTY_EARN", 500)), (2, l("b", "LOYALTY_BURN", 300)), (3, l("c", "LOYALTY_BURN", 300))]
    for order in ([0, 1, 2], [2, 1, 0], [1, 0, 2]):
        out = compute([stream[i] for i in order] + [stream[0]])       # plus a duplicate
        assert out.loyalty == {"a-1": -100}
        assert ("LOYALTY_NEGATIVE", "a-1") in out.flags
    assert compute(stream[:2]).loyalty == {"a-1": 200}
    assert compute(stream[:2]).flags == set()
