"""Prospective initial SMS copy selection, with no contact or network actions.

Assignment is independent of the follow-up trial. Enrollment is anchored to the
original intake timestamp, not the time a worker acquires or retries a job.
"""
import hashlib
import re
from datetime import datetime, timezone

from listing_address import clean_text

VERSION = "agent-opener-v1"
START = "2026-12-28T05:00:00Z"
END = "2027-04-27T05:00:00Z"

# Kept byte-for-byte equal to SMS_TEMPLATE by the offline parity test. Importing
# the live scheduler would initialize providers in the offline reporting tool.
FULL = (
    "Hi {first}, this is Yoni Kutler with Crisp Short Sales reaching out about the listing on {address}. "
    "I specialize in helping agents and homeowners "
    "with the short sale process and can handle the entire process for you like all the paperwork, phone calls, "
    "and coordination that will be required to obtain lender approval. There is no cost to the agent or homeowner "
    "for this service - so its completely free to you and your client and i have almost 20 years of experience "
    "doing nothing but short sales every single day - so im confident i can help you if youre interested. "
    "Do you have some time for a quick call to go over your listing and what we do?"
)
MEDIUM = (
    "Hi {first}, this is Yoni Kutler with Crisp Short Sales about your listing on {address}. "
    "I've specialized in short sales for almost 20 years. I can handle the paperwork, calls and coordination "
    "with the lender at no cost to you or the homeowner. "
    "Do you have some time for a quick call to go over your listing and what we do?"
)


def _timestamp(value):
    stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if not stamp.tzinfo:
        raise ValueError("Enrollment requires an offset")
    return stamp.astimezone(timezone.utc)


def in_window(created_at):
    try:
        return _timestamp(START) <= _timestamp(created_at) < _timestamp(END)
    except (ValueError, OverflowError):
        return False


def assigned_arm(phone):
    digits = re.sub(r"\D", "", str(phone or ""))
    if not re.fullmatch(r"1?[0-9]{10}", digits):
        raise ValueError("Invalid initial SMS phone")
    seed = f"{VERSION}:{digits[-10:]}".encode()
    return "full" if hashlib.sha256(seed).digest()[0] < 128 else "medium"


def render_opener(arm, first, address):
    first = clean_text(first)
    street = clean_text(clean_text(address).split(",")[0])
    if (arm not in ("full", "medium") or not first or not street or len(first) > 64 or len(street) > 160
            or first.casefold() in {"agent", "there", "test"}
            or re.search(r"\bundisclosed\b|https?://|www\.|[<>\[\]{}@]", first + " " + street, re.I)):
        raise ValueError("Invalid opener or personalization")
    return (FULL if arm == "full" else MEDIUM).format(first=first, address=street)


def select_opener(payload, row, phone, message, *, owner_exception=False, test_mode=False):
    """Only ordinary, fresh, unpinned production intents qualify for assignment."""
    created = payload.get("_opener_intake_at")
    if (not in_window(created) or owner_exception or test_mode
            or payload.get("force") or payload.get("force_resend") or payload.get("allow_prior_contact_resend")
            or set(payload) - {"row", "phone", "first", "address", "street", "stable_id", "zpid",
                               "listing_id", "mark_codex_verified", "force", "force_resend",
                               "allow_prior_contact_resend", "_opener_intake_at"}):
        return message, None
    vals = [str(v or "").strip() for v in row] + [""] * 45
    if (not vals[27] or "CODEX_CORRECTED_PHONE_CONTACT_V1" in vals[25]
            or any(vals[k] for k in (7, 8, 9, 11, 12, 13, 14, 21, 22, 23, 43, 44))
            or vals[10].upper() not in {"", "N"} or vals[17] not in {"", "[]"}
            or any(vals[k].upper() not in {"", "FALSE", "NO", "0"} for k in (16, 19))
            or any(str(payload[k]).strip() != vals[27] for k in ("stable_id", "zpid", "listing_id") if payload.get(k))):
        return message, None
    if clean_text(message) != render_opener("full", vals[0], vals[4]):
        raise ValueError("Standard opener does not match the verified listing")
    arm = assigned_arm(phone)
    tag = dict(version=VERSION, assigned_arm=arm,
               enrolled_at=_timestamp(created).isoformat(timespec="milliseconds").replace("+00:00", "Z"))
    return render_opener(arm, vals[0], vals[4]), tag
