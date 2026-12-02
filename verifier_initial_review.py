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
