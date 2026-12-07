"""Bind fresh operator research to a native row. Never authorizes outreach."""
import copy
import datetime as dt
import re
from zoneinfo import ZoneInfo


def _digits(value):
    value = re.sub(r'\D', '', str(value or ''))
    return value[1:] if len(value) == 11 and value.startswith('1') else value


def validate(review, row, number, observed_at):
    def fail():
        raise ValueError('initial_review_evidence_invalid:' + str(number))

    if not isinstance(review, dict) or review.get('schema') != 'initial-review-v1':
        fail()
    observed = dt.datetime.fromisoformat(observed_at)
    try:
        at = dt.datetime.fromisoformat(review['observed_at'])
        if at.tzinfo is None or not 0 <= (observed - at).total_seconds() <= 900:
            fail()
        if (review['row'] != number or _digits(review['phone']) != _digits(row[2])
                or str(review['stable_id']) != str(row[27])
                or review['first_name'] != row[0] or review['last_name'] != row[1]
                or review['address'] != row[4] or review['city'] != row[5]
                or review['state'] != row[6]):
            fail()
        for field in ('listing', 'contact', 'timezone'):
            evidence = review[field]
            if (not re.match(r'https://[^/\s]+/', evidence['source_url'])
                    or len(evidence['excerpt'].strip()) < 20):
                fail()
        listing, contact, zone = (review[k] for k in ('listing', 'contact', 'timezone'))
        if (listing['address'] != row[4] or listing['status'] != 'active'
                or listing['sales_type'] != 'short_sale' or not listing['mls_id']
                or contact['first_name'] != row[0] or contact['last_name'] != row[1]
                or _digits(contact['phone']) != _digits(row[2])
                or contact['email'].lower() != row[3].lower()
                or zone['city'] != row[5] or zone['state'] != row[6]):
            fail()
        ZoneInfo(zone['time_zone'])
    except (KeyError, TypeError, ValueError, AttributeError):
        fail()
    return review


def apply(snapshot, reviews):
    if not isinstance(reviews, dict):
        raise ValueError('initial_reviews_must_be_exact_row_map')
    result = copy.deepcopy(snapshot)
    result['initial_reviews'] = {}
    for key, review in reviews.items():
        number = int(key)
        main = result['tables']['Sheet1']
        if number not in main.get('detail_rows', []) or str(number) != key:
            raise ValueError('initial_review_requires_captured_row:' + key)
        row = [str(value or '') for value in main['values'][number - 1]]
        row += [''] * max(0, 43 - len(row))
        validate(review, row, number, result['observed_at'])
        result['initial_reviews'][key] = review
        result.setdefault('recipient_time_zones', {})[key] = {
            'phone': review['phone'], 'time_zone': review['timezone']['time_zone'],
            'source_url': review['timezone']['source_url']}
    return result


def validate_high_row_admission(review, row, number, stable_id, stored_identity, now):
    """Only a real, freshly verified row may pass the legacy artifact floor."""
    from verifier_cohort_audit import STATE_ZONES, contact_issues, initial_contact_ready
    cells = [str(value or '').strip() for value in row]
    cells += [''] * max(0, 43-len(cells))
    canonical_id = re.fullmatch(r'\d{5,20}', stable_id)
    if stable_id.startswith('free-'):
        from scripts.free_short_sale_source_pilot import canonical_listing_address_key, stable_synthetic_zpid
        if canonical_listing_address_key(cells[4], cells[6]):
            canonical_id = stable_id == stable_synthetic_zpid('', '', cells[4], cells[5], cells[6])
    if (not stable_id or stable_id != cells[27] or stored_identity != stable_id
            or not canonical_id
            or not all(re.search(r'[A-Za-z]', cells[i]) for i in (0, 1, 4, 5))
            or not re.fullmatch(r'[A-Z]{2}', cells[6])
            or not initial_contact_ready(contact_issues(cells))):
        raise ValueError('row_in_legacy_artifact_block')
    if (cells[7].casefold() == 'x' or cells[22] or cells[9]
            or cells[10].upper() in {'G', 'O', 'R', 'S', 'Y'}
            or any(cells[index].lower() in {'true', 'x', 'yes'} for index in (16, 19))
            or cells[13].lower() in {'handoff', 'done', 'do_not_contact', 'opt_out'}
            or cells[15].lower() in {'closed_no_interest', 'opt_out', 'do_not_contact'}
            or stable_id == '338004481'):
        raise ValueError('high_row_existing_contact_or_suppression')
    if not review:
        raise ValueError('row_in_legacy_artifact_block')
    validate(review, cells, number, now.isoformat())
    phone_quality = cells[24].lower()
    contact = review['contact']
    direct_unknown = (contact.get('line_type') == 'unknown'
                      and contact.get('direct_professional') is True
                      and contact.get('mobile_research_exhausted') is True)
    if (re.search(r'office|brokerage_phone|conflict|unsafe|main_line', phone_quality)
            or contact.get('line_type') in {'landline', 'office', 'shared', 'not_textable'}
            or (phone_quality != 'verified_direct_mobile' and contact.get('line_type') != 'direct_mobile'
                and not direct_unknown)):
        raise ValueError('high_row_direct_phone_proof_required')
    zone = review['timezone']['time_zone']
    if cells[6] in STATE_ZONES and STATE_ZONES[cells[6]] != zone:
        raise ValueError('high_row_recipient_timezone_conflict')
    if not 8 <= now.astimezone(ZoneInfo(zone)).hour < 20:
        raise ValueError('recipient_outside_local_hours')
