"""Read-side reports: a day's total, why it is that total, and the flags raised.

Reports that run more than one query use REPEATABLE READ, so they see a single point in time and
never a half-applied batch.
"""
from datetime import date

from . import db
from .errors import ClientError

MAX_LIMIT = 5000


def _repeatable_read(conn):
    # must be the first statement of the transaction
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")


def _day_row(cur, store_id: int, day: date) -> tuple:
    """(status, regular, adjustments). A date at or before closed_through reports CLOSED even if it
    never had a row."""
    cur.execute(
        """SELECT coalesce(d.status, CASE WHEN s.closed_through >= %(day)s THEN 'CLOSED' ELSE 'OPEN' END),
                  coalesce(d.regular_net_minor, 0), coalesce(d.adjustments_minor, 0)
           FROM (SELECT %(store)s::int AS store_id) q
           LEFT JOIN day_totals d ON d.store_id = q.store_id AND d.business_date = %(day)s
           LEFT JOIN store_state s ON s.store_id = q.store_id""",
        {"store": store_id, "day": day})
    return cur.fetchone()


def days_many(cur, pairs) -> list[dict]:
    """Totals for many (store, date) pairs in one statement; same rules as _day_row."""
    pairs = sorted(set(pairs))
    if not pairs:
        return []
    cur.execute(
        """SELECT p.store_id, p.day,
                  coalesce(d.status, CASE WHEN s.closed_through >= p.day THEN 'CLOSED' ELSE 'OPEN' END),
                  coalesce(d.regular_net_minor, 0), coalesce(d.adjustments_minor, 0)
           FROM unnest(%s::int[], %s::date[]) AS p(store_id, day)
           LEFT JOIN day_totals d ON d.store_id = p.store_id AND d.business_date = p.day
           LEFT JOIN store_state s ON s.store_id = p.store_id
           ORDER BY 1, 2""",
        ([s for s, _ in pairs], [d for _, d in pairs]))
    return [{"store_id": s, "business_date": d.isoformat(), "status": status, "regular_net_minor": reg,
             "adjustments_minor": adj, "total_minor": reg + adj} for s, d, status, reg, adj in cur.fetchall()]


def day_total(store_id: int, day: date) -> dict:
    with db.pool.connection() as conn:       # one statement: one snapshot
        status, regular, adjustments = _day_row(conn.cursor(), store_id, day)
    return {"store_id": store_id, "business_date": day.isoformat(), "status": status,
            "regular_net_minor": regular, "adjustments_minor": adjustments,
            "total_minor": regular + adjustments}


def explain_day(store_id: int, day: date, limit: int = 500, offset: int = 0) -> dict:
    """Every posting behind a day's total, and a check that they add up to it.

    The check is computed in SQL over all lines, so paging the lines can't hide a discrepancy."""
    _check_page(limit, offset)
    with db.pool.connection() as conn, conn.transaction():
        _repeatable_read(conn)
        cur = conn.cursor()
        status, regular, adjustments = _day_row(cur, store_id, day)

        # what was posted onto this day: its own regular money, and late money from closed days
        cur.execute(
            """SELECT count(*),
                      coalesce(sum(delta_minor) FILTER (WHERE original_date = posting_date), 0),
                      coalesce(sum(delta_minor) FILTER (WHERE original_date <> posting_date), 0)
               FROM event_audit WHERE store_id = %s AND posting_date = %s""", (store_id, day))
        line_count, lines_regular, lines_adjustment = cur.fetchone()

        lines = db.fetch_dicts(
            cur,
            """SELECT a.event_id, e.type, a.sale_id, a.disposition, a.original_date, a.delta_minor, a.reason
               FROM event_audit a JOIN events e ON e.store_id = a.store_id AND e.event_id = a.event_id
               WHERE a.store_id = %s AND a.posting_date = %s
               ORDER BY e.seq, a.original_date LIMIT %s OFFSET %s""",
            (store_id, day, limit, offset))

        # the other direction: money that belongs to this day but landed on a later one
        linked = db.fetch_dicts(
            cur,
            """SELECT trigger_event_id AS event_id, sale_id, posting_date, delta_minor FROM adjustments
               WHERE store_id = %s AND original_date = %s ORDER BY posting_date, trigger_event_id""",
            (store_id, day))

        cur.execute(
            """SELECT count(*) FROM ingest_log WHERE store_id = %s AND kind = 'DUPLICATE' AND event_id IN
                      (SELECT event_id FROM event_audit WHERE store_id = %s AND posting_date = %s)""",
            (store_id, store_id, day))
        duplicates = cur.fetchone()[0]

    for line in lines:
        line["kind"] = "ADJUSTMENT" if line["original_date"] != day else "REGULAR"
        line["original_date"] = line["original_date"].isoformat()
    for adj in linked:
        adj["posting_date"] = adj["posting_date"].isoformat()

    return {
        "store_id": store_id, "business_date": day.isoformat(), "status": status,
        "regular_net_minor": regular, "adjustments_minor": adjustments, "total_minor": regular + adjustments,
        # the lines must add up to the stored figures, regular and adjustments separately
        "reconciles": lines_regular == regular and lines_adjustment == adjustments,
        "lines_regular_minor": lines_regular, "lines_adjustment_minor": lines_adjustment,
        "line_count": line_count, "limit": limit, "offset": offset, "lines": lines,
        "linked_adjustments": linked,
        "net_including_linked_adjustments_minor": regular + sum(a["delta_minor"] for a in linked),
        "duplicates_ignored": duplicates,
    }


def list_flags(store_id: int | None = None, flag: str | None = None, date_from: date | None = None,
               date_to: date | None = None, limit: int = 200, offset: int = 0) -> dict:
    _check_page(limit, offset)
    where, params = ["true"], {}
    for column, op, name, value in (("store_id", "=", "store", store_id), ("flag", "=", "flag", flag),
                                    ("business_date", ">=", "date_from", date_from),
                                    ("business_date", "<=", "date_to", date_to)):
        if value is not None:
            where.append(f"{column} {op} %({name})s")
            params[name] = value
    clause = " AND ".join(where)

    with db.pool.connection() as conn, conn.transaction():
        _repeatable_read(conn)
        cur = conn.cursor()
        cur.execute(f"SELECT flag, count(*) FROM flags WHERE {clause} GROUP BY flag ORDER BY flag", params)
        counts = dict(cur.fetchall())
        rows = db.fetch_dicts(
            cur,
            f"""SELECT flag, subject_type, subject_id, store_id, business_date, sale_id, detail FROM flags
                WHERE {clause} ORDER BY business_date NULLS LAST, flag, subject_id LIMIT %(limit)s OFFSET %(offset)s""",
            {**params, "limit": limit, "offset": offset})
    for r in rows:
        r["business_date"] = r["business_date"].isoformat() if r["business_date"] else None
    return {"total": sum(counts.values()), "counts": counts, "limit": limit, "offset": offset, "flags": rows}


def _check_page(limit: int, offset: int) -> None:
    if not 1 <= limit <= MAX_LIMIT or offset < 0:
        raise ClientError(422, f"limit must be 1..{MAX_LIMIT} and offset 0 or more")
