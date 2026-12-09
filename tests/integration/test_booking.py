import httpx

from conftest import API1, API2, sale

D1, D2 = "2026-11-23", "2026-11-24"
AT1, AT2 = "2026-11-23T21:00:00+05:30", "2026-11-24T12:00:00+05:30"


def ev(event_id, kind, sale_id, amount=None, at=AT1):
    e = {"event_id": event_id, "type": kind, "sale_id": sale_id, "occurred_at": at}
    if amount is not None:
        e["amount"] = amount
    return e


def total(store, date):
    return httpx.get(f"{API1}/v1/stores/{store}/days/{date}").json()["total_minor"]


def audit(db, store):
    return db.execute("""SELECT event_id, disposition, original_date::text, delta_minor
                         FROM event_audit WHERE store_id=%s ORDER BY event_id, original_date""",
                      (store,)).fetchall()


def flags(db, store):
    """Booking flags only; lateness has its own test (these dates are in the past)."""
    return set(db.execute("""SELECT flag, subject_id FROM flags
                             WHERE flag IN ('OVER_RETURN', 'RETURN_AGAINST_VOID') AND sale_id IN
                             (SELECT sale_id FROM events WHERE store_id=%s)""", (store,)).fetchall())


def audit_adds_up(db, store):
    """Audit lines per posting day must equal the stored total: this is what 'explain' relies on."""
    bad = db.execute("""SELECT d.business_date FROM day_totals d
                        LEFT JOIN (SELECT posting_date, sum(delta_minor) s FROM event_audit
                                   WHERE store_id=%s GROUP BY posting_date) a
                          ON a.posting_date = d.business_date
                        WHERE d.store_id=%s
                          AND d.regular_net_minor + d.adjustments_minor <> coalesce(a.s, 0)""",
                     (store, store)).fetchall()
    assert bad == []


def test_duplicate_sale_counts_once(post, db, store_id):
    post(store_id, [sale("e-101", "s-1", 1250)] * 3)
    assert total(store_id, D1) == 1250                   # not 3750
    audit_adds_up(db, store_id)


def test_void_before_sale_ends_at_zero(post, db, store_id):
    post(store_id, [ev("v-7", "VOID", "s-40")])
    assert total(store_id, D1) == 0
    post(store_id, [sale("e-1", "s-40", 900)])
    assert total(store_id, D1) == 0
    assert audit(db, store_id) == [("e-1", "VOIDED", D1, 0), ("v-7", "PARKED_ORPHAN", D1, 0)]
    assert db.execute("SELECT count(*) FROM sale_booked WHERE sale_id=%s",
                      (f"{store_id}:s-40",)).fetchone()[0] == 0
    audit_adds_up(db, store_id)


def test_orphan_return_is_parked_then_applied(post, db, store_id):
    post(store_id, [ev("r-9", "RETURN", "s-55", 300, AT2)])
    assert total(store_id, D2) == 0                      # parked, nothing counted
    post(store_id, [sale("e-2", "s-55", 1000)])
    assert (total(store_id, D1), total(store_id, D2)) == (1000, -300)
    # the parked return's money is attributed to the sale event that released it
    assert audit(db, store_id) == [("e-2", "UNPARKED_APPLIED", D1, 1000),
                                   ("e-2", "UNPARKED_APPLIED", D2, -300),
                                   ("r-9", "PARKED_ORPHAN", D2, 0)]
    audit_adds_up(db, store_id)


def test_return_counts_on_its_own_date(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000), ev("b", "RETURN", "s-1", 400, AT2)])
    assert (total(store_id, D1), total(store_id, D2)) == (1000, -400)
    audit_adds_up(db, store_id)


def test_void_reverses_sale_and_returns(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000), ev("b", "RETURN", "s-1", 400, AT2)])
    post(store_id, [ev("v", "VOID", "s-1")])
    assert (total(store_id, D1), total(store_id, D2)) == (0, 0)
    audit_adds_up(db, store_id)


def test_over_return_is_applied_and_flagged_until_void(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000), ev("b", "RETURN", "s-1", 700),
                    ev("c", "RETURN", "s-1", 700)])
    assert total(store_id, D1) == -400                   # applied, not clamped
    assert flags(db, store_id) == {("OVER_RETURN", f"{store_id}:s-1")}
    post(store_id, [ev("v", "VOID", "s-1")])             # a void cancels everything
    assert total(store_id, D1) == 0
    assert flags(db, store_id) == {("RETURN_AGAINST_VOID", f"{store_id}:b"),
                                   ("RETURN_AGAINST_VOID", f"{store_id}:c")}
    audit_adds_up(db, store_id)


def test_return_against_voided_sale_is_flagged(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000), ev("v", "VOID", "s-1")])
    post(store_id, [ev("r", "RETURN", "s-1", 100)])
    assert total(store_id, D1) == 0
    assert flags(db, store_id) == {("RETURN_AGAINST_VOID", f"{store_id}:r")}
    assert ("r", "VOIDED", D1, 0) in audit(db, store_id)


def test_second_sale_with_same_sale_id_is_a_conflict(post, db, store_id):
    post(store_id, [sale("a", "s-1", 1000)])
    res = post(store_id, [sale("b", "s-1", 5000)])       # new event_id, same sale
    assert res[0]["status"] == "REJECTED" and "CONFLICT" in res[0]["reason"]
    assert total(store_id, D1) == 1000                   # first writer wins
    kinds = db.execute("SELECT kind FROM ingest_log WHERE store_id=%s", (store_id,)).fetchall()
    assert kinds == [("CONFLICT",)]


def test_events_over_48h_late_are_accepted_and_flagged(post, db, store_id):
    occurred = "2026-11-23T21:00:00+05:30"
    post(store_id, [sale("late", "s-1", 500, occurred)], received_at="2026-11-26T09:00:00+05:30")
    post(store_id, [sale("ok", "s-2", 700, occurred)], received_at="2026-11-25T20:00:00+05:30")
    assert total(store_id, D1) == 1200                   # the money is real, both count
    late = db.execute("SELECT subject_id FROM flags WHERE flag='LATE_OVER_48H' AND subject_id LIKE %s",
                      (f"{store_id}:%",)).fetchall()
    assert late == [(f"{store_id}:late",)]


def test_bad_apply_input_missing_amount_never_reaches_booking(post, store_id):
    res = post(store_id, [{"event_id": "x", "type": "SALE", "sale_id": "s-1", "occurred_at": AT1}])
    assert res[0]["status"] == "REJECTED"
    assert total(store_id, D1) == 0


def test_both_replicas_book_the_same_totals(post, store_id):
    post(store_id, [sale("a", "s-1", 1000)], api=API1)
    post(store_id, [ev("b", "RETURN", "s-1", 250)], api=API2)
    assert httpx.get(f"{API2}/v1/stores/{store_id}/days/{D1}").json()["total_minor"] == 750
