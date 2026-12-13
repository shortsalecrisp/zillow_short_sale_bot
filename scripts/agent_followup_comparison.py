"""Offline seven-day scorecard for verified second texts. No outreach or contact data in output.

Run with python -m scripts.agent_followup_comparison SURVEY.json INBOUND.json.
SURVEY is one complete review_followup_delivery capture. INBOUND is a complete
export {"complete":true, "from":ISO, "through":ISO, "values":[...]} containing
sms_inbound_queue A2:P rows. Use offset-aware ISO bounds, and ISO or unformatted
Sheets date serials (New York) in A. Optional "reviewed" maps queue IDs to
{"episode_key":..., "outcome":"review_request"|"qualified"|"automated"|"opt_out"}.
Only score matched, mature sent episodes. These are not all assigned leads.
Replied includes opt-outs. Review requests require an explicit bot disposition
or human coding. Replies and opt-outs alone never count as qualified.
"""
import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from followup_comparison import VERSION, assigned_arm, is_prospective


def timestamp(value):
    if isinstance(value, (float, int)) and not isinstance(value, bool):
        local = datetime(1899, 12, 30) + timedelta(days=value)
        zone = ZoneInfo("America/New_York")
        if local.replace(tzinfo=zone, fold=0).utcoffset() != local.replace(tzinfo=zone, fold=1).utcoffset():
            raise ValueError("Ambiguous local time")
        return local.replace(tzinfo=zone).astimezone(timezone.utc)
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if not dt.tzinfo:
        raise ValueError("Missing timezone")
    return dt.astimezone(timezone.utc)


def verified(item):
    tag = item["followup_comparison"]
    phone = item["phone"]
    identity = [item["stable_id"], phone, item["initial_request_id"], item["initial_message_id"]]
    digest = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    assigned, actual = tag["assigned_arm"], tag["delivered_arm"]
    # A digest-matched later bot receipt can replace L without closing the
    # operational ledger item. Only the survey can emit a delivered arm.
    proof = item["current_initial_receipt"]
    status = (item["status"], item["reason"])
    return (status in {("sent", "sent_receipt_verified"),
                       ("blocked", "sent_receipt_sheet_readback_needed")}
            and item["row"] >= 2 and all(identity) and re.fullmatch(r"[0-9]{10}", phone)
            and digest == item["episode_key"] and proof["status"] == "sent"
            and proof["schema"] == "initial-sms-receipt-v1"
            and [proof[k] for k in ("stable_id", "phone", "request_id", "message_id")] == identity
            and timestamp(proof["send_started_at"]) <= timestamp(item["initial_sent_at"]) <= timestamp(proof["sent_at"])
            and item["request_id"] == "scheduler-" + item["message_id"]
            and item["message_id"].startswith("followup-video-")
            and timestamp(item["current_initial_receipt"]["sent_at"]) <= timestamp(item["sent_at"])
            and tag["version"] == VERSION and assigned == assigned_arm(phone)
            and actual in {assigned, "text"} and tag["video_fallback"] is (assigned != actual))


def scorecard(survey, inbound):
    if (survey["schema"] != "followup-delivery-review-v1" or survey["complete"] is not True
            or inbound["complete"] is not True):
        raise ValueError("Complete captures required")
    start = timestamp(inbound["from"])
    cutoff = min(timestamp(survey["observed_at"]), timestamp(inbound["through"]))
    if start >= cutoff:
        raise ValueError("No common observation window")
    events = defaultdict(list)
    for raw in inbound["values"]:
        if not raw:
            continue
        if len(raw) < 7:
            raise ValueError("Incomplete inbound row")
        row = list(raw) + [""] * 16
        phone = re.sub(r"\D", "", str(row[5]))
        if not re.fullmatch(r"1?[0-9]{10}", phone):
            continue
        when = timestamp(row[0])
        if start <= when < cutoff:
            events[phone[-10:]].append((when, row))
    metrics = ("verified_sends", "mature", "video_fallbacks", "replied", "opt_out",
               "review_requests", "qualified_by_reviewer")
    groups = {name: {arm: dict.fromkeys(metrics, 0) for arm in ("text", "video")}
              for name in ("by_assignment", "by_message_sent")}
    held = Counter()
    population = survey["verified_sent"] + survey["items"]
    sent = [item for item in survey["verified_sent"] if is_prospective(item.get("initial_sent_at"))]
    for item in survey["items"]:
        if not item.get("followup_comparison"):
            continue
        if (item["status"] == "blocked" and item["reason"] == "sent_receipt_sheet_readback_needed"
                and item["followup_comparison"].get("readback") == "later_bot_receipt"
                and item["followup_comparison"].get("delivered_arm")
                and is_prospective(item.get("initial_sent_at"))):
            sent.append(item)
        else:
            held["pending_or_blocked_comparisons"] += 1
    phones = Counter(i.get("phone") for i in population)
    unique = {k: Counter(i.get(k) for i in sent)
              for k in ("row", "episode_key", "request_id", "message_id")}
    for item in sent:
        if not item.get("followup_comparison") or not verified(item):
            held["unverified_or_out_of_scope"] += 1
            continue
        phone = item["phone"]
        if phones[phone] != 1 or any(c[item[k]] != 1 for k, c in unique.items()):
            held["ambiguous_identity"] += 1
            continue
        tag = item["followup_comparison"]
        counts = [groups["by_assignment"][tag["assigned_arm"]],
                  groups["by_message_sent"][tag["delivered_arm"]]]
        sent_at = timestamp(item["sent_at"])
        end = sent_at + timedelta(days=7)
        if sent_at > timestamp(survey["observed_at"]):
            raise ValueError("Future send in survey")
        for count in counts:
            count["verified_sends"] += 1
            count["video_fallbacks"] += int(tag["video_fallback"])
        if sent_at < start or end > cutoff:
            held["incomplete_window" if sent_at < start else "immature"] += 1
            continue
        flags = {"mature"}
        seen = set()
        for when, row in sorted(events[phone], key=lambda pair: pair[0]):
            if not sent_at <= when < end:
                continue
            key, text, reason = row[2], str(row[6]).strip(), str(row[15]).lower()
            if row[1] == "coalesced" or re.search(r"replay ignored|reaction.only", reason):
                continue
            if row[1] != "processed" or not key or not text:
                held["unresolved_inbound"] += 1
                flags.clear()
                break
            if key in seen:
                continue
            seen.add(key)
            review = inbound.get("reviewed", {}).get(key, {})
            if review and review["episode_key"] != item["episode_key"]:
                raise ValueError("Review refers to a different episode")
            outcome = review.get("outcome")
            if outcome == "opt_out" or re.fullmatch(r"(stop|unsubscribe)[.!]*", text, re.I):
                flags.update(("replied", "opt_out"))
                continue
            if outcome == "automated":
                continue
            flags.add("replied")
            if outcome == "review_request" or reason == "agent accepted a listing review by text without requesting a call":
                flags.add("review_requests")
            if outcome == "qualified":
                flags.add("qualified_by_reviewer")
        for count in counts:
            for metric in flags:
                count[metric] += 1
    return dict(version=VERSION, through=cutoff.isoformat(), excluded=dict(held), **groups)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("survey", type=Path)
    parser.add_argument("inbound", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(scorecard(json.loads(args.survey.read_text()),
                                   json.loads(args.inbound.read_text())), indent=2))
    except (OSError, KeyError, ValueError, TypeError, OverflowError, AttributeError):
        parser.error("Invalid or incomplete local inputs. Check the capture scope, identities and timestamps.")
