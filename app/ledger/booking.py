"""Book the difference: work out what a sale should contribute from the events we have,
compare with what is booked, post only the gap. Order of arrival can't matter."""
from datetime import timedelta

from . import db
from .flags import clear_flag, raise_flag

COUNTED, PARKED, UNPARKED, VOIDED = "COUNTED", "PARKED_ORPHAN", "UNPARKED_APPLIED", "VOIDED"
LATE_ADJUSTMENT = "LATE_ADJUSTMENT"
OWNED_FLAGS = ("OVER_RETURN", "RETURN_AGAINST_VOID")   # flags this module keeps in sync


def desired(history: list[dict]) -> dict:
    """{business_date: net} that one sale should contribute, given its events so far."""
    sale = _find(history, "SALE")
    if sale is None or _find(history, "VOID"):
        return {}                              # parked (no sale yet) or voided
    out = {sale["business_date"]: sale["amount"]}
    for r in history:
        if r["type"] == "RETURN":              # a return counts on its own date
            out[r["business_date"]] = out.get(r["business_date"], 0) - r["amount"]
    return out


def apply_money_event(cur, ev: dict) -> None:
    history = _history(cur, ev)
    sale = _find(history, "SALE")
    store = sale["store_id"] if sale else ev["store_id"]
    # the first event we see for a sale has nothing booked and nothing flagged yet: skip two reads
    first = len(history) == 1
    postings = _rebook(cur, ev, store, desired(history), first)
    _audit(cur, ev, history, postings)
    if not first:
        _sync_flags(cur, ev["sale_id"], history)


def _history(cur, ev: dict) -> list[dict]:
    # only events up to this one: a rebuild must see what ingest saw, not the future
    return db.fetch_dicts(
        cur, """SELECT type, store_id, event_id, business_date, amount FROM events
                WHERE sale_id = %s AND seq <= %s ORDER BY seq""",
        (ev["sale_id"], ev["seq"]))


def _rebook(cur, ev, store, want: dict, first: bool = False) -> list[tuple]:
    """Post the gap per date. Returns (original_date, posting_date, delta, is_adjustment)."""
    sale_id = ev["sale_id"]
    if first:
        have = {}
    else:
        cur.execute("SELECT business_date, booked_minor FROM sale_booked WHERE sale_id = %s", (sale_id,))
        have = dict(cur.fetchall())
    postings = []
    for date in sorted(want.keys() | have.keys()):
        delta = want.get(date, 0) - have.get(date, 0)
        if not delta:
            continue
        posting_date, adjusted = _post(cur, ev, store, date, delta)
        postings.append((date, posting_date, delta, adjusted))
        # booked tracks the date's total whether it was posted regularly or as an adjustment
        _save_booked(cur, sale_id, date, want.get(date, 0))
    return postings


def _post(cur, ev, store, date, delta) -> tuple:
    """Add delta to a store-day. A closed date is never touched: the money goes to the
    next open day as an adjustment linked back to the date it belongs to."""
    cur.execute("SELECT closed_through FROM store_state WHERE store_id = %s", (store,))
    row = cur.fetchone()
    closed = row[0] if row else None

    if closed is None or date > closed:
        cur.execute(
            """INSERT INTO day_totals (store_id, business_date, regular_net_minor)
               VALUES (%s, %s, %s)
               ON CONFLICT (store_id, business_date)
               DO UPDATE SET regular_net_minor = day_totals.regular_net_minor + EXCLUDED.regular_net_minor""",
            (store, date, delta))
        return date, False

    posting = closed + timedelta(days=1)
    cur.execute(
        """INSERT INTO day_totals (store_id, business_date, adjustments_minor)
           VALUES (%s, %s, %s)
           ON CONFLICT (store_id, business_date)
           DO UPDATE SET adjustments_minor = day_totals.adjustments_minor + EXCLUDED.adjustments_minor""",
        (store, posting, delta))
    cur.execute(
        """INSERT INTO adjustments (store_id, original_date, posting_date, sale_id, trigger_event_id,
                                    delta_minor) VALUES (%s,%s,%s,%s,%s,%s)""",
        (store, date, posting, ev["sale_id"], ev["event_id"], delta))
    return posting, True


def _save_booked(cur, sale_id, date, booked):
    if booked == 0:
        cur.execute("DELETE FROM sale_booked WHERE sale_id = %s AND business_date = %s", (sale_id, date))
        return
    cur.execute(
        """INSERT INTO sale_booked (sale_id, business_date, booked_minor) VALUES (%s, %s, %s)
           ON CONFLICT (sale_id, business_date) DO UPDATE SET booked_minor = EXCLUDED.booked_minor""",
        (sale_id, date, booked))


def _audit(cur, ev, history, postings) -> None:
    disposition, reason = _classify(ev, history)
    # an event that moved no money still gets a line, so "why is this 0?" has an answer
    rows = postings or [(ev["business_date"], ev["business_date"], 0, False)]
    for original, posting, delta, adjusted in rows:
        line_disposition, line_reason = disposition, reason
        if adjusted:                       # late money gets its own label and a plain reason
            line_disposition, line_reason = LATE_ADJUSTMENT, f"{original} was already closed"
        cur.execute(
            """INSERT INTO event_audit (store_id, event_id, original_date, posting_date, sale_id,
                                        disposition, delta_minor, reason)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
            (ev["store_id"], ev["event_id"], original, posting, ev["sale_id"],
             line_disposition, delta, line_reason))


def _classify(ev, history) -> tuple[str, str | None]:
    kind = ev["type"]
    if _find(history, "SALE") is None:
        return PARKED, f"{kind.lower()} arrived before its sale"
    if _find(history, "VOID"):
        return VOIDED, {"SALE": "void arrived first", "RETURN": "return against a voided sale",
                        "VOID": "sale voided"}[kind]
    if kind == "SALE" and len(history) > 1:
        return UNPARKED, "applied returns that were waiting"
    return COUNTED, None


def _sync_flags(cur, sale_id, history) -> None:
    """Flags are a function of the sale's events, so recompute and diff (a void clears OVER_RETURN)."""
    want = {}                                  # (flag, subject_type, subject_id) -> (store, business date)
    sale = _find(history, "SALE")
    returns = [e for e in history if e["type"] == "RETURN"]
    if sale and _find(history, "VOID"):
        for r in returns:
            want[("RETURN_AGAINST_VOID", "event", f"{r['store_id']}:{r['event_id']}")] = \
                (r["store_id"], r["business_date"])
    elif sale and sum(r["amount"] for r in returns) > sale["amount"]:
        want[("OVER_RETURN", "sale", sale_id)] = (sale["store_id"], sale["business_date"])

    cur.execute("SELECT flag, subject_type, subject_id FROM flags WHERE sale_id = %s AND flag = ANY(%s)",
                (sale_id, list(OWNED_FLAGS)))
    have = set(cur.fetchall())
    for flag, kind, subject in have - want.keys():
        clear_flag(cur, flag, kind, subject)
    for (flag, kind, subject), (store, day) in want.items():
        if (flag, kind, subject) not in have:
            raise_flag(cur, flag, kind, subject, store, day, sale_id=sale_id)


def _find(history, kind):
    return next((e for e in history if e["type"] == kind), None)
