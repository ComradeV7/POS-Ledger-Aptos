"""Writing flags: exceptions finance and fraud teams want to filter on.

Only flags derived from stored events live here, so a rebuild reproduces them. Rejected events
(ID conflicts) stay in ingest_log.
"""


def raise_flag(cur, flag, subject_type, subject_id, store_id, business_date, detail=None, sale_id=None):
    """Create the flag, or refresh its detail (an overspend deepens as more spend is uploaded)."""
    cur.execute(
        """INSERT INTO flags (flag, subject_type, subject_id, sale_id, store_id, business_date, detail)
           VALUES (%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (flag, subject_type, subject_id)
           DO UPDATE SET detail = EXCLUDED.detail, store_id = EXCLUDED.store_id,
                         business_date = EXCLUDED.business_date""",
        (flag, subject_type, subject_id, sale_id, store_id, business_date, detail))


def clear_flag(cur, flag, subject_type, subject_id):
    cur.execute("DELETE FROM flags WHERE flag = %s AND subject_type = %s AND subject_id = %s",
                (flag, subject_type, subject_id))
