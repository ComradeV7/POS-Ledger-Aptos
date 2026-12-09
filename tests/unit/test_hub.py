import json
import os

from hub.offline import Hub

NOW = "2026-11-23T21:00:00+05:30"


def hub_with_card(path=None, store=7, balance=3000, limit=2500, stores=(7, 9)):
    h = Hub(store, path)
    h.learn("c1", balance, limit, list(stores))
    return h


def test_unknown_card_is_declined_offline():
    assert Hub(7).try_spend("c1", 100, "e1", NOW) is False


def test_spend_is_capped_at_the_per_card_limit():
    h = hub_with_card()                                   # $30 balance, $25 limit
    assert h.try_spend("c1", 2500, "e1", NOW)
    assert not h.try_spend("c1", 1, "e2", NOW)            # unacked 2500 + 1 > min(2500, 3000)


def test_spend_is_capped_at_the_last_known_balance():
    h = hub_with_card(balance=1000)
    assert not h.try_spend("c1", 1001, "e1", NOW)
    assert h.try_spend("c1", 600, "e2", NOW) and h.try_spend("c1", 400, "e3", NOW)
    assert not h.try_spend("c1", 1, "e4", NOW)


def test_empty_or_negative_balance_gives_no_allowance():
    assert hub_with_card(balance=0).allowance("c1") == 0
    assert hub_with_card(balance=-2000).allowance("c1") == 0


def test_store_not_assigned_to_the_card_declines():
    h = hub_with_card(store=8)                            # card is assigned to 7 and 9
    assert h.allowance("c1") == 0 and not h.try_spend("c1", 100, "e1", NOW)


def test_bad_amounts_are_declined():
    h = hub_with_card()
    assert not h.try_spend("c1", 0, "e1", NOW) and not h.try_spend("c1", -5, "e2", NOW)


def test_counter_drops_only_when_the_server_acknowledges():
    h = hub_with_card()
    h.try_spend("c1", 2500, "e1", NOW)
    assert h.allowance("c1") == 0                         # no ack yet: nothing is released
    assert len(h.pending()) == 1                          # and the event stays queued for resend

    h.ack({"results": [{"event_id": "e1", "status": "ACCEPTED"}], "cards": {"c1": 500}})
    assert h.pending() == []
    assert h.allowance("c1") == 500                       # fresh balance 500 < limit


def test_a_duplicate_reply_also_acknowledges():
    # lost reply: the resend comes back DUPLICATE, and that must release the counter
    h = hub_with_card()
    h.try_spend("c1", 1000, "e1", NOW)
    h.ack({"results": [{"event_id": "e1", "status": "DUPLICATE"}], "cards": {"c1": 2000}})
    assert h.pending() == []


def test_a_rejected_event_does_not_release_allowance():
    h = hub_with_card()
    h.try_spend("c1", 1000, "e1", NOW)
    h.ack({"results": [{"event_id": "e1", "status": "REJECTED"}], "cards": {}})
    assert len(h.pending()) == 1                          # not applied centrally, so still counted


def test_pending_events_are_ready_to_upload():
    h = hub_with_card()
    h.try_spend("c1", 700, "e1", NOW)
    assert h.pending() == [{"event_id": "e1", "type": "GIFTCARD_REDEEM", "card_id": "c1",
                            "amount": 700, "occurred_at": NOW}]


def test_counter_survives_a_restart(tmp_path):
    path = str(tmp_path / "hub.json")
    h = hub_with_card(path)
    h.try_spend("c1", 2000, "e1", NOW)

    after_crash = Hub(7, path)                            # new process, same disk
    assert after_crash.allowance("c1") == 500
    assert len(after_crash.pending()) == 1


def test_lost_counter_fails_closed(tmp_path):
    path = str(tmp_path / "hub.json")
    h = hub_with_card(path)
    h.try_spend("c1", 2000, "e1", NOW)
    os.remove(path)                                       # disk replaced / file deleted

    fresh = Hub(7, path)
    assert fresh.try_spend("c1", 1, "e2", NOW) is False   # knows nothing, so declines everything


def test_corrupt_counter_fails_closed_and_is_kept_for_inspection(tmp_path):
    path = tmp_path / "hub.json"
    hub_with_card(str(path)).try_spend("c1", 100, "e1", NOW)
    path.write_text("{ half a file")

    fresh = Hub(7, str(path))
    assert fresh.allowance("c1") == 0
    assert (tmp_path / "hub.json.corrupt").exists()


def test_the_file_is_always_whole_json(tmp_path):
    path = tmp_path / "hub.json"
    h = hub_with_card(str(path))
    for i in range(20):
        h.try_spend("c1", 10, f"e{i}", NOW)
        json.loads(path.read_text())                      # never half-written
