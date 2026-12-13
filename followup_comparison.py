"""Prospective, phone-stable assignment and receipt classification. No sending."""
import hashlib
import re
from datetime import datetime, timezone

from listing_address import clean_text

VERSION = "lender-review-v1"
# Initial handset timestamps only. Never advance this cutoff on a subsequent deploy.
COMPARISON_START = "2026-12-14T00:00:00Z"
TEXT = (
    "Hey {first}, one thing I can help with on {street} is reviewing where things stand "
    "with the lender and identifying anything that could hold up the sale. "
    "Would a quick review be helpful?"
)
VIDEO_INTRO = (
    "Hi, just following up again and i wanted you to see i am a real person and i REALLY can help "
    "you with your short sale. Let me know if you got a second to chat."
)


def is_prospective(initial_sent_at):
    try:
        stamp = datetime.fromisoformat(str(initial_sent_at).replace("Z", "+00:00"))
        return bool(stamp.tzinfo and stamp.astimezone(timezone.utc) >= datetime.fromisoformat(
            COMPARISON_START.replace("Z", "+00:00")))
    except (ValueError, OverflowError):
        return False


def assigned_arm(phone):
    """Assign before readiness or provider checks. One arm per phone across row moves."""
    digits = re.sub(r"\D", "", str(phone or ""))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if not re.fullmatch(r"[0-9]{10}", digits):
        raise ValueError("Invalid follow-up phone")
    return "text" if hashlib.sha256(f"{VERSION}:{digits}".encode()).digest()[0] < 128 else "video"


def render_text(first, street):
    first = clean_text(first)
    street = clean_text(clean_text(street).split(",")[0])
    if (not first or not street or len(first) > 64 or len(street) > 160
            or first.casefold() in {"agent", "there", "test"}
            or re.search(r"\bundisclosed\b|https?://|www\.|[<>\[\]{}@]", first + " " + street, re.I)):
        raise ValueError("Verified first name and street required")
    return TEXT.format(first=first, street=street)


def delivery_arm(status, message, first, street):
    """Caller must first verify current-phone episode ownership and Sheet readback."""
    if status != "sent":
        return None
    message = clean_text(message)
    if re.fullmatch(re.escape(VIDEO_INTRO) + r" https://go\.crispshortsales\.com/v/[a-f0-9]{32}", message):
        return "video"
    try:
        if message == render_text(first, street):
            return "text"
    except ValueError:
        pass
    return None
