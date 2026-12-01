import json

from test_internal_sms_endpoint import _import_webhook_server, FakeSendResult


def test_buyer_affordability_right_now_is_not_call_availability(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    decision = module._sms_fast_decision({}, "Oh wow Okay, thanks most buyers don't have that much right now")
    assert decision["handoff_needed"] is False
    assert "buyer-paid fee" in decision["reply_text"]


def test_under_contract_status_update_is_not_existing_help(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    decision = module._sms_fast_decision(
        {}, "This property is going under contract. Need to change status on MLS my apologies"
    )
    assert decision["reply_text"] == module.SMS_LISTING_STATUS_UPDATE_REPLY
    assert decision["lead_status"] == "R"
    assert decision["handoff_needed"] is False
    assert "without inferring existing short-sale help" in decision["reason"]


def test_explicit_voice_message_request_is_silent_human_review(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    decision = module._sms_fast_decision(
        {},
        "I already have help. Can you send me a voice text and let me know how you get paid?",
    )
    assert decision["reply_text"] == ""
    assert decision["block_reply"] is True
    assert decision["handoff_needed"] is True
    assert decision["alert_needed"] is True
    assert decision["handoff_type"] == "VOICE MESSAGE REQUEST"
    assert decision["call_booking_status"] == "interested_no_call"
    assert decision["callback_time"] == ""


def test_existing_help_and_ordinary_text_requests_keep_their_prior_routes(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    covered = module._sms_fast_decision({}, "I already have a negotiator handling this file.")
    assert covered["reply_text"] == module.SMS_ALREADY_HAS_HELP_REPLY
    assert covered["lead_status"] == "H"
    ordinary = module._sms_fast_decision({}, "Can you text me your website?")
    assert ordinary["handoff_type"] != "VOICE MESSAGE REQUEST"


def test_terminal_affirmations_require_a_delivered_closeout(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    closeout = module.SMS_ALREADY_HAS_HELP_REPLY
    row = {
        "ai_state": "done", "call_booking_status": "closed_no_interest", "mailshake_status": "H",
        "last_outbound_text": closeout,
        "history_json": json.dumps([{"role": "assistant", "text": closeout, "receipt_id": "synthetic"}]),
    }
    for message in ("I'm most definitely will", "I most definitely will"):
        decision = module._sms_fast_decision(row, message)
        assert decision["block_reply"] and decision["preserve_existing_state"]
        assert decision["lead_status"] == "H"
        assert not module._sms_is_reinforcing_decline_after_closeout(message, dict(row, history_json="[]"))
    assert not module._sms_is_reinforcing_decline_after_closeout("I most definitely will. Can you send me your website?", row)


def test_exact_unresolved_replay_and_non_actionable_reaction(monkeypatch):
    module, sheet, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    phone = "5550101001"
    inbound = "How long does this short sale take?"
    outbox = sheet.spreadsheet.worksheet("sms_pending_sends")
    entry = ["", "uncertain", "request", "first", phone, "Original", inbound] + [""] * 9 + ["inbound-queue", "2"]
    outbox.rows[2] = entry
    assert module._sms_has_unsettled_exact_reply(sheet, phone, 2, inbound)
    assert not module._sms_has_unsettled_exact_reply(sheet, phone, 3, inbound)
    assert not module._sms_has_unsettled_exact_reply(sheet, phone, 2, inbound + " Please call me.")
    entry[1] = "sent"
    assert not module._sms_has_unsettled_exact_reply(sheet, phone, 2, inbound)
    outbound = "Let me know if I can help with anything—happy to connect whenever works for you!"
    flattened = outbound.replace("anything—happy", "anythinghappy")
    replay = f"Liked {flattened} to {flattened}"
    context = {"history_json": json.dumps([{"role": "assistant", "text": outbound}])}
    assert module._sms_is_reaction_to_last_outbound(replay, context)
    assert not module._sms_is_reaction_to_last_outbound(replay + " STOP", context)
    assert module._sms_extract_reaction_suffix(replay + " STOP") == "STOP"
    assert module._sms_extract_reaction_suffix(replay + " Can you call tomorrow?") == "Can you call tomorrow?"
    assert module._sms_is_self_directed_followup_courtesy("Thanks for reading out. I'll be sure to follow up")
    assert not module._sms_is_self_directed_followup_courtesy("I'll follow up. Can you call tomorrow?")
