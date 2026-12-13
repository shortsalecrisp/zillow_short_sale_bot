"""Read-only, aggregate SMS opener comparison. No contact or scheduling actions.

Groups reflect observable outbox enrollments. A queue item is not a verified
send. A timing signal is a candidate for review, never callback permission,
an attended call, a qualified conversation, or a file attribution.
"""
import hashlib
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

from followup_delivery_review import (
    _later_bot_receipt, _observed_arm, _prior_phone_initial, _receipt, metadata,
)
from opener_comparison import END, START, VERSION, assigned_arm, in_window, render_opener

INITIAL = "__initial_outreach__:"
FOLLOWUP = "__scheduled_followup__:"
DAY = timedelta(days=1)
WEEK = timedelta(days=7)
TIME = re.compile(
    r"\b(?:now|today|tomorrow|tonight|this (?:morning|evening|afternoon)|"
    r"(?:mon|tues?|wed(?:nes)?|thu(?:rs)?|fri|sat(?:ur)?|sun)(?:day)?|"
    r"in \d+ (?:mins?|minutes?|hours?)|(?:at|after|before|around) \d{1,2}|"
    r"\d{1,2}:\d\d|\d{1,2}\s*[ap]\.?m)\b"
)
CALL = re.compile(r"\b(?:call|talk|chat|speak|free|available|reach me|ring me)\b")
NEGATIVE = re.compile(
    r"\b(?:no|not|never|don't|do not|cannot|can't|won't|unable|busy|unavailable|"
    r"email only|text only|opt out|wrong number|foreclosure|auction|deadline|"
    r"i(?:'ll| will) call you|i(?:'m| am) driving|out of (?:the )?office|"
    r"(?:house|home|listing|property|it) is (?:still )?available)\b"
)
STOP = re.compile(r"\b(?:stop(?:all)?|unsubscribe|opt ?out|remove me|do not contact me)\b")
NOISE = re.compile(r"replay ignored|reaction.only|automated routing|automatic reply|auto.reply|out of office")


def _phone(raw):
    digits = re.sub(r"\D", "", str(raw))
    return digits[-10:] if re.fullmatch(r"1?[0-9]{10}", digits) else ""


def _timing_candidate(text, reason):
    return (not NEGATIVE.search(text) and TIME.search(text) is not None and
            (CALL.search(text) is not None or
             re.search(r"callback (?:timing|window)|immediate callback requested", reason) is not None or
             re.fullmatch(r"(?:yes[, ]+)?(?:right )?now(?: works)?[.!?]*", text) is not None))


def _outcomes(events, sent, end, second, parse_time):
    """Return one set per unique recipient. Ignore anything beyond this window."""
    flags, seen = set(), set()
    for event in events:
        stamp = parse_time(event[0])
        if not stamp:
            return None
        if not sent <= stamp < end or event[1] == "coalesced":
            continue
        msg = str(event[6]).lower().strip().replace("’", "'")
        reason = str(event[15]).lower()
        if NOISE.search(reason) or re.search(r"\breply stop to (?:end|unsubscribe|cancel)\b", msg):
            continue
        if event[1] != "processed" or not event[2] or not msg:
            return None
        if event[2] in seen:
            return None
        seen.add(event[2])
        flags.add("replied")
        if (re.fullmatch(r"(?:please )?(?:stop(?:all)?|cancel|quit|end)[.! ]*", msg)
                or re.search(r"\b(?:unsubscribe|opt ?out|remove me|do not contact me|stop (?:texting|calling|messaging))\b", msg)
                or reason in {"explicit opt-out", "opt-out / stop request"}):
            flags.add("opt_out")
        elif not STOP.search(msg) and _timing_candidate(msg, reason):
            flags.add("timing_candidates")
            if second is None or stamp < second:
                flags.add("timing_before_second_sms")
    return flags


def _verify(row, initial, related, parse_time, ids, now, arm):
    """Match initial body, immutable IDs, H/W and L or its exact later receipt."""
    agent, address = str(row[0]).strip(), str(row[4]).strip()
    anchor = parse_time(row[22])
    stable = str(row[27]).strip()
    if (not agent or not address or not stable or not anchor or str(row[7]).lower() != "x"
            or "CODEX_CORRECTED_PHONE_CONTACT_V1" in str(row[25])
            or not isinstance(initial[3], str) or initial[2] != "render-" + initial[3]
            or not _prior_phone_initial(initial, stable, anchor, parse_time, ids)):
        return None
    try:
        expected = render_opener(arm, agent, address)
    except ValueError:
        return None
    if (initial[5] != expected or not initial[3].endswith("-" + hashlib.sha256(expected.encode()).hexdigest()[:16])):
        return None
    sent = parse_time(initial[14])
    if sent > now:
        return None
    seconds = [entry for entry in related if (str(entry[6]).startswith(FOLLOWUP)
               or str(entry[3]).startswith(("followup-", "crm-followup-")))]
    if len(seconds) > 1:
        return None
    if seconds and seconds[0][1] == "sent":
        followup = seconds[0]
        if not _observed_arm(row, followup, metadata(followup, FOLLOWUP),
                             _receipt(initial, stable, parse_time), related, parse_time, ids):
            return None
        second = parse_time(followup[14])
        return (sent, second) if sent <= second <= now else None
    if row[8] or row[23] or (seconds and seconds[0][1] in {"uncertain", "send_started", "receipt_pending"}):
        return None
    if row[11] != expected and not _later_bot_receipt(row, related, sent, parse_time, ids):
        return None
    return sent, None


def score_openers(rows, entries, inbound, *, parse_time, now):
    """Requires complete, stable snapshots without headers. Return counts only."""
    fields = ("enrolled", "verified_sends", "mature_24h", "replied_24h", "opt_out_24h",
              "timing_candidates_24h", "timing_before_second_sms_24h",
              "mature_7d", "replied_7d", "opt_out_7d", "replies_needing_review_7d")
    groups = {arm: dict.fromkeys(fields, 0) for arm in ("full", "medium")}
    held = Counter()
    leads, attempts, events = defaultdict(list), defaultdict(list), defaultdict(list)
    for row in rows:
        if len(row) > 2 and _phone(row[2]):
            leads[_phone(row[2])].append(list(row) + [""] * max(0, 28-len(row)))
    outbox = [list(row) + [""] * max(0, 19-len(row)) for row in entries if row]
    ids = [Counter(str(e[i]) for e in outbox if e[i]) for i in (2, 3)]
    for entry in outbox:
        attempts[_phone(entry[4])].append(entry)
    for row in inbound:
        if len(row) > 5 and _phone(row[5]):
            events[_phone(row[5])].append(list(row) + [""] * max(0, 16-len(row)))
    for phone, same in attempts.items():
        initial = [e for e in same if str(e[6]).startswith(INITIAL)]
        tagged = [e for e in initial if "opener_comparison" in metadata(e, INITIAL)]
        if not tagged:
            continue
        if not phone or len(initial) != 1:
            held["ambiguous_initial"] += 1
            continue
        entry = tagged[0]
        tag = metadata(entry, INITIAL)["opener_comparison"]
        arm = assigned_arm(phone)
        enrolled = tag.get("enrolled_at") if isinstance(tag, dict) else None
        created = parse_time(entry[0])
        if (not enrolled or not in_window(enrolled) or not created or not parse_time(enrolled)
                or created < parse_time(START) or parse_time(enrolled) > created + timedelta(minutes=1)
                or created > now or tag.get("version") != VERSION
                or tag.get("assigned_arm") != arm):
            held["invalid_enrollment"] += 1
            continue
        group = groups[arm]
        group["enrolled"] += 1
        if entry[1] != "sent":
            held["not_sent"] += 1
            continue
        if len(leads[phone]) != 1:
            held["ambiguous_current_phone"] += 1
            continue
        verified = _verify(leads[phone][0], entry, same, parse_time, ids, now, arm)
        if not verified:
            held["receipt_or_copy_mismatch"] += 1
            continue
        group["verified_sends"] += 1
        sent, second = verified
        for window, period in ((DAY, "24h"), (WEEK, "7d")):
            end = sent.astimezone(timezone.utc) + window
            if end > now:
                continue
            outcome = _outcomes(events[phone], sent, end, second, parse_time)
            if outcome is None:
                held["unresolved_inbound_" + period] += 1
                continue
            group["mature_" + period] += 1
            for metric in outcome:
                if metric + "_" + period in group:
                    group[metric + "_" + period] += 1
            if period == "7d" and "replied" in outcome and "opt_out" not in outcome:
                group["replies_needing_review_7d"] += 1
    size = sum(group["enrolled"] for group in groups.values())
    # Under 50/50 assignment, the standard deviation of the difference is sqrt(n).
    imbalance = size >= 50 and abs(groups["full"]["enrolled"] - groups["medium"]["enrolled"]) > 3 * size**0.5
    return {"schema": "opener-delivery-review-v1", "version": VERSION, "sent": False, "complete": True,
            "observed_at": now.isoformat(), "starts_at": START, "ends_at": END,
            "by_assignment": groups, "excluded": dict(held), "assignment_imbalance_warning": imbalance,
            "qualified_7d": None, "manual_review_required": True}


def review_opener_delivery(scheduler):
    """Authenticated caller only. Do not touch the recovery queue or alter any sheet."""
    now = datetime.now(timezone.utc)
    parse_time = scheduler._parse_sheet_datetime
    if now < parse_time(START):
        return dict(score_openers([], [], [], parse_time=parse_time, now=now), prelaunch=True)
    api = scheduler.sheets_service.spreadsheets()
    book, tab = scheduler.GSHEET_ID, scheduler.GSHEET_TAB
    keys = (tab, "sms_pending_sends", "sms_inbound_queue")

    def bounds():
        raw = api.get(spreadsheetId=book, fields="sheets(properties(title,gridProperties(rowCount)))").execute()
        return {s["properties"]["title"]: s["properties"]["gridProperties"]["rowCount"]
                for s in raw["sheets"] if s["properties"]["title"] in keys}

    def read(ranges):
        data = api.values().batchGet(spreadsheetId=book, ranges=ranges, majorDimension="ROWS",
                                     valueRenderOption="UNFORMATTED_VALUE").execute()["valueRanges"]
        if len(data) != len(ranges):
            raise ValueError("Incomplete opener review capture")
        return [part.get("values", []) for part in data]

    limits = bounds()
    if not all(2 <= limits.get(k, 0) <= cap for k, cap in zip(keys, (20000, 50000, 50000))):
        raise ValueError("Opener review capacity changed")
    ranges = [f"{k}!A1:{end}{limits[k]}" for k, end in zip(keys, ("AB", "S", "P"))]
    crm, outbox, replies = read(ranges)
    contracts = (
        {0: "agent_name", 2: "phone", 4: "listing_address", 7: "initial_text_sent", 11: "last_outbound_text",
         17: "history_json", 27: "created-at"},
        {0: "created_at", 1: "status", 2: "request_id", 3: "message_id", 4: "phone",
         5: "reply_text", 6: "inbound_text", 13: "send_started_at", 14: "sent_at", 17: "crm_row"},
        {0: "created_at", 1: "status", 2: "queue_id", 5: "phone", 6: "message", 15: "disposition_reason"},
    )
    for values, contract in zip((crm, outbox, replies), contracts):
        if not values or any(i >= len(values[0]) or values[0][i] != v for i, v in contract.items()):
            raise ValueError("Opener review header contract changed")
    if [crm, outbox, replies] != read(ranges) or limits != bounds():
        return {"schema": "opener-delivery-review-v1", "version": VERSION, "sent": False,
                "complete": False, "reason": "capture_changed_reread_required"}
    # Losing the oldest records changes denominators. Require coverage from
    # before the enrollment window, otherwise flag a missing archive.
    for values in (outbox, replies):
        if not any(r and (t := parse_time(r[0])) and t < parse_time(START) for r in values[1:]):
            return {"schema": "opener-delivery-review-v1", "version": VERSION, "sent": False,
                    "complete": False, "reason": "prior_history_required"}
    return score_openers(crm[1:], outbox[1:], replies[1:], parse_time=parse_time, now=now)
