"""Offline release checks. No vendor access, CRM writes or real outreach."""
import hashlib
import json
from unittest.mock import Mock

import pytest

import followup_comparison as policy
import video_followup as video
from test_followup_delivery_review import fixture, run
from test_video_followup_scheduler import ORIGINAL_FALLBACK, harness

AFTER = "2027-01-05T14:00:00.000Z"
TEXT_PHONE = "2125550100"
VIDEO_PHONE = "2125550103"
REVIEW = (
    "Hey Jim, one thing I can help with on 123 Main St is reviewing where things stand "
    "with the lender and identifying anything that could hold up the sale. "
    "Would a quick review be helpful?"
)
VIDEO = (
    "Hi, just following up again and i wanted you to see i am a real person and i REALLY can help "
    "you with your short sale. Let me know if you got a second to chat.\n"
    "https://go.crispshortsales.com/v/" + "e" * 32
)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    for target in ("socket.socket.connect", "socket.socket.connect_ex", "socket.create_connection",
                   "video_followup.get_service"):
        monkeypatch.setattr(target, Mock(side_effect=AssertionError("Offline only")))
    monkeypatch.setattr(policy, "COMPARISON_START", AFTER)
    monkeypatch.setenv("VIDEO_FOLLOWUP_ENABLED", "false")


def send(h, phone=TEXT_PHONE, **overrides):
    args = dict(phone=phone, first="Jim", address="123   Main St, Albany, NY",
                row_idx=12, follow_up=True, stable_id="listing-12", initial_sent_at=AFTER)
    return h.namespace["send_sms"](**{**args, **overrides})


def test_stable_assignment_and_exact_inclusive_start():
    assert policy.assigned_arm("+1 (212) 555-0100") == policy.assigned_arm(TEXT_PHONE) == "text"
    assert policy.assigned_arm(VIDEO_PHONE) == "video"
    assert policy.is_prospective("2027-01-05T09:00:00-05:00")
    assert not policy.is_prospective("2027-01-05T08:59:59.999-05:00")
    assert not policy.is_prospective("2027-01-05T14:00:00")
    with pytest.raises(ValueError):
        policy.assigned_arm("123")


def test_text_skips_paid_work_and_preserves_frozen_episode_key_on_move(monkeypatch):
    monkeypatch.setenv("VIDEO_FOLLOWUP_ENABLED", "true")
    config = Mock(side_effect=AssertionError("No media work on text arm"))
    monkeypatch.setattr(video, "Config", config)
    select = Mock(side_effect=AssertionError("No video selection"))
    monkeypatch.setattr(video, "select_for_followup", select)
    video.prepare_for_followup(row=12, stable_id="listing-12", phone=TEXT_PHONE,
                               first_name="Jim", initial_sent_at=AFTER)
    h = harness()
    h.queue.side_effect = [{"ok": False, "response": {"retryable": True}},
                           {"ok": True, "status": "queued"}, {"ok": True, "duplicate": True}]
    assert send(h)["status"] == "queued"
    assert h.queue.call_args_list[0] == h.queue.call_args_list[1]
    original = h.queue.call_args.kwargs
    send(h, row_idx=32)
    assert original["message"] == REVIEW
    assert original["followup_context"]["video_variant"] == "text"
    assert original["followup_context"]["message_id"] == h.queue.call_args.kwargs["followup_context"]["message_id"]
    for guard in (config, select, h.direct_sender, h.sheet_write):
        guard.assert_not_called()


def test_video_stays_unchanged_and_retains_existing_terminal_hold(monkeypatch):
    h = harness()
    def select(fallback, **kwargs):
        assert fallback == REVIEW
        return VIDEO, {**video.snapshot(**kwargs), "video_variant": "video", "video_job_id": "e" * 32}
    monkeypatch.setattr(video, "select_for_followup", select)
    send(h, VIDEO_PHONE)
    assert h.queue.call_args.kwargs["message"] == VIDEO
    monkeypatch.setattr(video, "select_for_followup", lambda *a, **kw: (None, {}))
    assert send(h, VIDEO_PHONE)["status"] == "blocked"
    assert h.queue.call_count == 1


def test_unavailable_video_falls_back_to_revised_text_and_same_identity(caplog):
    h = harness()
    with caplog.at_level("INFO"):
        send(h, VIDEO_PHONE)
    payload = h.queue.call_args.kwargs
    assert payload["message"] == REVIEW
    assert payload["followup_context"]["video_variant"] == "text"
    assert "assigned=video selected=text reason=video_unavailable" in caplog.text
    assert "delivered" not in caplog.text


def test_text_only_prospective_and_historical_receipt_paths(monkeypatch):
    h = harness()
    select = Mock(side_effect=AssertionError("No media in text-only mode"))
    monkeypatch.setattr(video, "select_for_followup", select)
    context = dict(video.snapshot(row=12, stable_id="listing-12", phone=VIDEO_PHONE,
                                  first_name="Jim", initial_sent_at=AFTER),
                   video_variant="text", video_job_id="")
    send(h, VIDEO_PHONE, text_followup_context=context)
    assert h.queue.call_args.kwargs["message"] == REVIEW
    assert h.queue.call_args.kwargs["followup_context"] is context
    send(h, initial_sent_at="", text_followup_context=context)
    assert h.queue.call_args.kwargs["message"] == ORIGINAL_FALLBACK
    select.assert_not_called()


@pytest.mark.parametrize("kwargs", [{"first": ""}, {"address": ""}, {"address": "Undisclosed"},
                                    {"first": "https://example.invalid"}, {"stable_id": ""}])
def test_bad_personalization_cannot_create_outreach(kwargs):
    h = harness()
    assert send(h, **kwargs)["status"] == "blocked"
    h.queue.assert_not_called()


def survey(phone, message, status="sent", readback=True, job_id="e" * 32, later=None):
    row, initial = fixture()
    row[0], row[2], row[4], row[22] = "Jim", phone, "123 Main St", AFTER
    initial[4], initial[0], initial[13], initial[14] = phone, AFTER, AFTER, AFTER
    initial[5] = row[11] = "initial"
    proof = run([row], [initial])["items"][0]["current_initial_receipt"]
    followup = list(initial)
    identity = video.snapshot(row=2, stable_id=row[27], phone=phone, first_name="Jim", initial_sent_at=AFTER)
    followup[1:4] = [status, identity["request_id"], identity["message_id"]]
    followup[5] = message
    followup[6] = "__scheduled_followup__:" + json.dumps({
        "stable_id": row[27], "initial_receipt": proof,
        "followup_key": identity["followup_key"], "initial_sent_at": AFTER,
        "video_variant": "video" if message == VIDEO else "text",
        "video_job_id": job_id if message == VIDEO else "",
    })
    followup[13] = "2027-01-05T20:00:00Z"
    followup[14] = "2027-01-05T20:00:10Z" if status == "sent" else ""
    if readback:
        row[8], row[23], row[11] = "x", followup[14], message
    entries = [initial, followup]
    if later:
        bot = [""] * 19
        bot[:7] = ["2027-01-05T20:01:00Z", "sent", "reply-request", "reply-message", phone,
                   "Do you have an offer?", "Yes, please"]
        bot[10], bot[13], bot[14], bot[16] = "fixture-lease", "2027-01-05T20:02:00Z", "2027-01-05T20:02:05Z", "inbound"
        row[11] = bot[5]
        digest = hashlib.sha256("|".join([bot[i] for i in (2, 3, 10, 4, 5)]).encode()).hexdigest()[:32]
        history = {"role": "assistant", "text": bot[5], "receipt_id": digest, "ts": "2027-01-05T20:02:02Z"}
        if later == "bad_receipt":
            history["receipt_id"] = "wrong"
        if later == "wrong_phone":
            bot[4] = VIDEO_PHONE
        if later == "unconfirmed":
            bot[1] = "send_started"
        if later == "bad_history_time":
            history["ts"] = AFTER
        if later == "bad_x":
            row[23] = AFTER
        if later == "duplicate":
            entries.append(list(bot))
        if later == "different_followup_id":
            followup[3] = "followup-video-wrong"
        row[17] = json.dumps([history])
        entries.append(bot)
    result = run([row], entries)
    item = (result["items"] + result["verified_sent"])[0]
    if later:
        assert item["status"] == "blocked" and item["reason"] == "sent_receipt_sheet_readback_needed"
    return item["followup_comparison"]


def test_comparison_distinguishes_assignment_fallback_delivery_and_missing_evidence():
    assert survey(TEXT_PHONE, REVIEW) == dict(version=policy.VERSION, assigned_arm="text",
                                           delivered_arm="text", video_fallback=False)
    assert survey(VIDEO_PHONE, REVIEW) == dict(version=policy.VERSION, assigned_arm="video",
                                            delivered_arm="text", video_fallback=True)
    assert survey(VIDEO_PHONE, VIDEO)["delivered_arm"] == "video"
    for result in (survey(VIDEO_PHONE, VIDEO, job_id="b" * 32),
                   survey(VIDEO_PHONE, REVIEW, readback=False),
                   survey(VIDEO_PHONE, REVIEW, status="queued"),
                   survey(VIDEO_PHONE, ORIGINAL_FALLBACK)):
        assert result["delivered_arm"] is None and result["video_fallback"] is None


def test_later_bot_sent_receipt_allows_reporting_without_changing_recovery():
    observed = survey(TEXT_PHONE, REVIEW, later="verified")
    assert observed["delivered_arm"] == "text" and observed["readback"] == "later_bot_receipt"
    for invalid in ("bad_receipt", "wrong_phone", "unconfirmed", "bad_history_time",
                    "bad_x", "duplicate", "different_followup_id"):
        assert survey(TEXT_PHONE, REVIEW, later=invalid)["delivered_arm"] is None
