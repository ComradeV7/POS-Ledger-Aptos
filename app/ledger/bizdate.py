from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from . import config


def business_date(occurred_at: datetime) -> date:
    """Business date of an aware timestamp: local time, day rolls over at 02:00."""
    local = occurred_at.astimezone(ZoneInfo(config.STORE_TZ))
    # compare the wall-clock hour, so 23h/25h DST days can't skew the date
    if local.hour < config.BUSINESS_DAY_START_HOUR:
        return local.date() - timedelta(days=1)
    return local.date()
