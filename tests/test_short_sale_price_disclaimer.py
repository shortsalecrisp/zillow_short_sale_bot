import pytest

from scripts import free_short_sale_source_pilot as pilot


DISCLAIMERS = (
    "NOT A BANK APPROVED PRICE",
    "Listing price is not an approved short-sale price.",
    "The list price is not a bank-approved price.",
    "The list price is not an approved short sale price.",
)


def qualify_pilot_candidate(remarks):
    return pilot.qualification_for_candidate(pilot.Candidate(
        source="fixture", query="", url="", title="", text="",
        fields={
            "exact_listing_confirmed": "true",
            "listing_description": remarks,
            "listing_description_source": "jsonld_listing_object",
            "listing_identity_group": "fixture",
            "listing_description_group": "fixture",
            "scoped_listing_status_group": "fixture",
            "scoped_listing_status": "current",
        },
    ))


@pytest.mark.parametrize("disclaimer", DISCLAIMERS)
def test_free_source_pilot_qualifies_active_exact_listing(disclaimer):
    remarks = f"Short sale subject to lender approval. {disclaimer}"
    assert pilot.qualification_for_text(f"Status: Active. Remarks: {remarks}").status == "qualified"
    assert qualify_pilot_candidate(remarks).status == "qualified"


@pytest.mark.parametrize("extra", (
    "Short sale approved price $275,000.",
    "The seller has retained a short sale negotiator.",
))
def test_free_source_pilot_preserves_separate_disqualifiers(extra):
    remarks = f"Short sale subject to lender approval. NOT A BANK APPROVED PRICE. {extra}"
    assert pilot.qualification_for_text(f"Status: Active. Remarks: {remarks}").status == "rejected"
    assert qualify_pilot_candidate(remarks).status == "rejected"


def test_negative_price_phrase_is_not_positive_short_sale_evidence():
    text = "Listing price is not an approved short sale price."
    assert pilot.qualification_for_text(f"Status: Active. Remarks: {text}").status == "rejected"
    assert qualify_pilot_candidate(text).status == "rejected"
