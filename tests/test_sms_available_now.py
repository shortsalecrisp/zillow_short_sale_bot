"""The alternate SMS endpoint must respect the same narrow callback window."""

from datetime import datetime, timedelta, timezone

import pytest

from test_internal_sms_endpoint import CHATBOT_HEADERS, FakeSendResult, _chatbot_row, _import_webhook_server


REPLY = "Thanks. Let me finish up what i was doing and will call you shortly."
INVITATION = "Do you have some time for a quick call to go over your listing and what we do?"


@pytest.fixture
def turn(monkeypatch):
    module, sheet, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())

    def no_model(*args, **kwargs):
        pytest.fail("Callback acknowledgment must be deterministic")

    monkeypatch.setattr(module, "_sms_openai_decision", no_model)
    sheet.rows[2] = _chatbot_row(first="Taylor", last="Sample", phone="2025550101",
                                 address="123 Example Lane", email="")

    def run(text, *, age=20, duplicate=False, **fields):
        for field, value in {"last_outbound_text": INVITATION, **fields}.items():
            sheet.rows[2][CHATBOT_HEADERS.index(field)] = value
        if duplicate:
            sheet.rows[3] = list(sheet.rows[2])
        message = {"phone": "2025550101", "message": text, "message_id": "now-1"}
        if age is not None:
            message["received_at"] = (datetime.now(timezone.utc) - timedelta(seconds=age)).isoformat()
        result = module._sms_handle_incoming(message, "offline-1")
        return result, dict(zip(CHATBOT_HEADERS, sheet.rows[2]))

    return run


@pytest.mark.parametrize("text", [
    "Call me now", "Can you call me now?", "I'm available now.", "I'm free for the next 15 minutes",
    "I have 10 minutes right now", "Now works", "I can talk now", "Yes, now works for me.",
])
def test_current_callback_is_acked_once_and_handed_off(turn, text):
    result, row = turn(text)
    assert result["should_reply"] and result["reply_text"] == REPLY
    assert result["response_id"] == "available_now_ack"
    assert result["handoff_needed"] and result["alert_needed"]
    assert row["callback_requested"] == "yes" and row["call_booking_status"] == "call_now"
    assert row["human_override"] == "TRUE"
    assert not turn(text)[0]["should_reply"]


@pytest.mark.parametrize("fields", [
    {"age": None}, {"age": 610}, {"age": -2}, {"duplicate": True}, {"response_status": "Email only"},
    {"listing_address": ""}, {"call_eligible": "queued"}, {"auto_reply_count": "3"},
    {"ai_state": "handoff", "human_override": "TRUE", "handoff_flag": "TRUE"},
])
def test_no_promise_outside_an_eligible_live_turn(turn, fields):
    result, _ = turn("Call me now", **fields)
    assert result.get("reply_text") != REPLY


@pytest.mark.parametrize("text", ["Please call me", "I will call you now", "Please call me tomorrow at 3 pm", "STOP"])
def test_do_not_extend_new_promise_to_other_callback_intents(turn, text):
    result, _ = turn(text)
    assert result.get("reply_text") != REPLY
