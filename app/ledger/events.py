import hashlib
import json
from datetime import date, datetime, timezone
from enum import Enum

from pydantic import BaseModel, ConfigDict, StrictInt, field_validator, model_validator


class EventType(str, Enum):
    SALE = "SALE"
    RETURN = "RETURN"
    VOID = "VOID"
    GIFTCARD_ISSUED = "GIFTCARD_ISSUED"
    GIFTCARD_REDEEM = "GIFTCARD_REDEEM"
    LOYALTY_EARN = "LOYALTY_EARN"
    LOYALTY_BURN = "LOYALTY_BURN"
    DAY_CLOSED = "DAY_CLOSED"


# Only the ledger itself may create these; a terminal batch carrying one is rejected.
INTERNAL_ONLY = {EventType.GIFTCARD_ISSUED, EventType.DAY_CLOSED}


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str
    type: EventType
    occurred_at: datetime
    sale_id: str | None = None
    card_id: str | None = None
    account_id: str | None = None
    amount: StrictInt | None = None    # StrictInt: a float amount is rejected, never rounded
    points: StrictInt | None = None
    closes_date: date | None = None                 # DAY_CLOSED: the business date being closed
    offline_stores: list[StrictInt] | None = None   # GIFTCARD_ISSUED: the K stores
    offline_limit: StrictInt | None = None          # GIFTCARD_ISSUED: L, per store

    @field_validator("event_id")
    @classmethod
    def _id_not_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("event_id is blank")
        return v

    @field_validator("occurred_at")
    @classmethod
    def _aware_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("occurred_at needs a time zone offset")
        return v.astimezone(timezone.utc)   # same instant => same hash

    @model_validator(mode="after")
    def _required_fields(self) -> "Event":
        need = _REQUIRED.get(self.type, ())
        missing = [f for f in need if getattr(self, f) is None]
        if missing:
            raise ValueError(f"{self.type.value} needs {', '.join(missing)}")
        for f in ("amount", "points", "offline_limit"):
            if f in need and getattr(self, f) <= 0:
                raise ValueError(f"{f} must be positive")
        return self


_REQUIRED = {
    EventType.SALE: ("sale_id", "amount"),
    EventType.RETURN: ("sale_id", "amount"),
    EventType.VOID: ("sale_id",),
    EventType.GIFTCARD_ISSUED: ("card_id", "amount", "offline_stores", "offline_limit"),
    EventType.GIFTCARD_REDEEM: ("card_id", "amount"),
    EventType.LOYALTY_EARN: ("account_id", "points"),
    EventType.LOYALTY_BURN: ("account_id", "points"),
    EventType.DAY_CLOSED: ("closes_date",),
}


def canonical(ev: Event) -> str:
    # exclude_none keeps hashes of older event shapes stable when fields are added
    return json.dumps(ev.model_dump(mode="json", exclude_none=True), sort_keys=True,
                      separators=(",", ":"))


def content_hash(ev: Event) -> str:
    """Same content => same hash, so a resend is a duplicate and a changed event is a conflict."""
    return hashlib.sha256(canonical(ev).encode()).hexdigest()
