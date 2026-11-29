"""Normalize narrow, explicitly negated short-sale price disclaimers."""

import re


_NEGATED_APPROVED_PRICE = re.compile(
    r"\bnot\s+(?:(?:an?|the)\s+)?(?:bank[\s-]+)?"
    r"approved(?:[\s-]+short[\s-]+sale)?[\s-]+price\b",
    re.IGNORECASE,
)


def mask_negated_approved_price(text: str) -> str:
    """Hide the disclaimer from classification without moving evidence offsets."""
    return _NEGATED_APPROVED_PRICE.sub(
        lambda match: "." + " " * (len(match.group(0)) - 1),
        text,
    )
