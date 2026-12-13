"""Synthetic local receipts only. No app or provider imports."""
import hashlib
import json

import pytest

from followup_comparison import VIDEO_INTRO, render_text
from scripts.agent_followup_comparison import scorecard, timestamp
from test_followup_delivery_review import fixture, parse, run

PHONE = "2125550103"
START = "2027-03-02T12:00:00.000Z"
SENT = "2027-03-02T20:00:00Z"
END = "2027-03-09T20:00:00Z"


def capture(phone=PHONE, video=False):
    row, initial = fixture()
    row[0], row[2], row[4], row[22] = "Lee", phone, "100 Example St", START
    initial[4], initial[0], initial[13], initial[14] = phone, START, START, START
    initial[5] = row[11] = "First message"
    receipt = run([row], [initial])["items"][0]["current_initial_receipt"]
    follow = list(initial)
    key = hashlib.sha256(json.dumps([row[27], phone, START], separators=(",", ":")).encode()).hexdigest()
    message = "followup-video-" + key[:24]
    follow[1:4] = ["sent", "scheduler-" + message, message]
    follow[0] = follow[13] = follow[14] = SENT
    job = "b" * 32
    follow[5] = (VIDEO_INTRO + " https://go.crispshortsales.com/v/" + job
                 if video else render_text(row[0], row[4]))
    follow[6] = "__scheduled_followup__:" + json.dumps({
        "stable_id": row[27], "initial_receipt": receipt, "initial_sent_at": START, "followup_key": key,
        "video_variant": "video" if video else "text", "video_job_id": job if video else "",
    })
    row[8], row[23], row[11] = "x", SENT, follow[5]
    survey = run([row], [initial, follow], now=parse(END))
    survey["complete"] = True
    return survey, {"complete": True, "from": START, "through": END, "values": []}


def reply(text, q="q", ts="2027-03-02T20:30:00Z", reason=""):
    return [ts, "processed", q, "", "msg", PHONE, text, ts] + [""] * 7 + [reason]


def test_measure_once_by_assignment_and_actual_with_privacy():
    survey, data = capture()
    item = survey["verified_sent"][0]
    data["values"] = [reply("Yes"), reply("Yes"), reply("Stop!", "q2"), reply("details", "q3")]
    data["reviewed"] = {"q3": {"episode_key": item["episode_key"], "outcome": "qualified"}}
    result = scorecard(survey, data)
    sent = result["by_assignment"]["video"]
    assert sent == result["by_message_sent"]["text"]
    assert sent == dict(verified_sends=1, mature=1, video_fallbacks=1, replied=1,
                        opt_out=1, review_requests=0, qualified_by_reviewer=1)
    for private in (PHONE, "details", item["stable_id"], item["episode_key"]):
        assert private not in json.dumps(result)


def test_verified_video_excludes_replays_reactions_and_late_or_early_events():
    survey, data = capture(video=True)
    data["values"] = [reply("STOP", "a", START), reply("STOP", "b", END),
                      reply("Yes", "c", reason="Durably handled inbound replay ignored"),
                      reply("Liked", "d", reason="Reaction-only artifact")]
    sent = scorecard(survey, data)["by_message_sent"]["video"]
    assert sent["mature"] == 1 and sent["video_fallbacks"] == sent["replied"] == 0


def test_review_acceptance_is_not_qualification():
    survey, data = capture("2125550100")
    event = reply("Yes", reason="Agent accepted a listing review by text without requesting a call")
    event[5] = "2125550100"
    data["values"] = [event]
    sent = scorecard(survey, data)["by_assignment"]["text"]
    assert sent["review_requests"] == 1 and sent["qualified_by_reviewer"] == 0


@pytest.mark.parametrize("case", ["ambiguous", "forged", "pending", "partial", "immature"])
def test_held_or_unmatured_episodes_cannot_populate_outcomes(case):
    survey, data = capture()
    item = survey["verified_sent"][0]
    if case == "ambiguous":
        survey["items"].append({"phone": PHONE})
    if case == "forged":
        item["episode_key"] = "invalid"
    if case == "pending":
        survey["items"].append(survey["verified_sent"].pop())
    if case == "partial":
        data["from"] = "2027-03-03T00:00:00Z"
    if case == "immature":
        data["through"] = "2027-03-09T19:59:59Z"
    result = scorecard(survey, data)
    assert result["by_assignment"]["video"]["mature"] == 0
    assert sum(result["excluded"].values()) == 1


def test_capture_and_offset_guards():
    survey, data = capture()
    data["complete"] = False
    with pytest.raises(ValueError):
        scorecard(survey, data)
    assert timestamp(46356.5) == parse("2026-11-30T17:00:00Z")
    with pytest.raises(ValueError):
        timestamp("2026-11-30T17:00:00")


def test_later_bot_receipt_reports_only_when_verified_without_changing_ledger():
    survey, data = capture()
    item = survey["verified_sent"].pop()
    survey["items"].append(item)
    item.update(status="blocked", reason="sent_receipt_sheet_readback_needed",
                initial_contact_readback_verified=False)
    data["values"] = [reply("STOP", reason="Agent accepted a listing review by text without requesting a call")]
    assert scorecard(survey, data)["by_assignment"]["video"]["verified_sends"] == 0
    item["followup_comparison"]["readback"] = "later_bot_receipt"
    before = json.dumps(survey)
    sent = scorecard(survey, data)["by_assignment"]["video"]
    assert sent["mature"] == sent["opt_out"] == 1
    assert sent["review_requests"] == sent["qualified_by_reviewer"] == 0
    assert json.dumps(survey) == before
    item["current_initial_receipt"]["phone"] = "2125550100"
    assert scorecard(survey, data)["by_assignment"]["video"]["verified_sends"] == 0
