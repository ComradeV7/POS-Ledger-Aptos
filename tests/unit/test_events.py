import os

import pytest
from pydantic import ValidationError

os.environ.setdefault("DATABASE_URL", "unused")

from ledger.events import Event, content_hash  # noqa: E402


def make(**kw):
    base = {"event_id": "e-1", "type": "SALE", "sale_id": "s-1", "amount": 100,
            "occurred_at": "2026-11-23T21:00:00+05:30"}
    return Event.model_validate({**base, **kw})


def test_hash_ignores_offset_spelling():
    assert content_hash(make()) == content_hash(make(occurred_at="2026-11-23T15:30:00Z"))


def test_hash_changes_with_content():
    assert content_hash(make()) != content_hash(make(amount=101))


@pytest.mark.parametrize("bad", [{"amount": 12.5}, {"amount": "100"}, {"amount": 0},
                                 {"amount": -5}, {"occurred_at": "2026-11-23T21:00:00"},
                                 {"event_id": "  "}, {"unknown_field": 1}])
def test_bad_events_are_rejected(bad):
    with pytest.raises(ValidationError):
        make(**bad)
