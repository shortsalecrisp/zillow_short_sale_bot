import copy
import datetime as dt

import pytest
import verifier_closeout as gate
from verifier_initial_review import apply, validate_high_row_admission
from test_verifier_closeout import snapshot, initial


def case():
    s = snapshot(late=True)
    row = s['tables']['Sheet1']['values'][2]
    row[:7] = ['Tarsha', 'Coleman', '901-239-4009', 'tarshac2010@att.net',
               '3403 Lynchburg St', 'Bartlett', 'TN']
    row[24:28] = ['verified_agent_business_phone', 'Named listing https://mls.example/10235166',
                  'published_agent_business_email', '42276601']
    review = dict(schema='initial-review-v1', observed_at=s['observed_at'], row=3,
        first_name=row[0], last_name=row[1], phone=row[2], stable_id=row[27],
        address=row[4], city=row[5], state=row[6],
        listing=dict(source_url='https://mls.example/10235166', excerpt='Current active MLS listing is explicitly a short sale.',
                     address=row[4], status='active', sales_type='short_sale', mls_id='10235166'),
        contact=dict(source_url='https://broker.example/tarsha', excerpt='Named agent, phone and business email are published together.',
                     first_name=row[0], last_name=row[1], phone=row[2], email=row[3]),
        timezone=dict(source_url='https://time.example/bartlett', excerpt='Bartlett Tennessee uses America/Chicago, Central time.',
                      city=row[5], state=row[6], time_zone='America/Chicago'))
    return s, review


def test_fresh_exact_review_resolves_split_zone_without_authorizing_send():
    s, review = case()
    reviewed = apply(s, {'3': review})
    item = next(row for row in gate.evaluate(reviewed)['ledger'] if row['row'] == 3)
    assert item['recipient_window']['time_zone'] == 'America/Chicago'
    assert item['initial_review_complete'] and not item['contact_issues']
    assert not item['send_authorized']
    assert 'recipient_time_zones' not in s


@pytest.mark.parametrize('field,value', [('phone','9012394008'), ('stable_id','other'),
    ('address','Other property'), ('city','Nashville'), ('first_name','Other'), ('row',4)])
def test_stale_or_mismatched_identity_cannot_relabel_review(field, value):
    s, review = case()
    review[field] = value
    with pytest.raises(ValueError):
        apply(s, {'3': review})


@pytest.mark.parametrize('part,field,value', [('listing','status','sold'),
    ('listing','sales_type','auction_only'), ('listing','source_url','not-a-source'),
    ('contact','email','other@example.com'), ('contact','phone','9012394008'),
    ('timezone','time_zone','bad/zone'), ('timezone','city','Nashville'),
    ('timezone','excerpt','reviewed')])
def test_incomplete_or_conflicting_research_fails_closed(part, field, value):
    s, review = case()
    review[part][field] = value
    with pytest.raises(ValueError):
        apply(s, {'3': review})


def test_old_review_and_uncaptured_row_fail_closed():
    s, review = case()
    review['observed_at'] = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=16)).isoformat()
    with pytest.raises(ValueError):
        apply(s, {'3': review})
    s, review = case()
    s['tables']['Sheet1']['detail_rows'].remove(3)
    with pytest.raises(ValueError):
        apply(s, {'3': review})


def test_generic_review_is_not_balanced_concrete_safety_blocker():
    s, _ = case()
    result = gate.terminal(initial(s), s)
    assert not result['audit']['execution_closeout']['balanced']
    assert 'initial_review_or_execution_missing' in str(result)


def test_valid_review_cannot_fake_actual_delivery():
    s, review = case()
    result = gate.terminal(initial(s), s, initial_reviews={'3': review})
    assert not result['complete'] and 3 in result['sms_open_rows']
    item = next(item for item in result['execution_ledger']['items'] if item['row'] == 3)
    assert item['outcome'] in {'blocked', 'deferred_local_hours'}
    assert result['outreach_calls'] == 0


@pytest.mark.parametrize('control', [9, 16, 19])
def test_reply_takeover_and_optout_keep_precedence(control):
    s, review = case()
    s['tables']['Sheet1']['values'][2][control] = 'STOP' if control == 9 else 'TRUE'
    result = gate.terminal(initial(s), s, initial_reviews={'3': review})
    item = next(row for row in result['audit']['ledger'] if row['row'] == 3)
    assert item['sms_disposition'] == 'reply_or_takeover_or_closed'


def test_existing_uncertain_attempt_is_never_reopened_by_review():
    s, review = case()
    table = s['tables']['sms_pending_sends']
    table['values'].append(['uncertain','request','initial-3-abc','9012394009','text','',3])
    table['end_row'] = table['grid_rows'] = len(table['values'])
    result = gate.terminal(initial(s), s, initial_reviews={'3': review})
    item = next(row for row in result['execution_ledger']['items'] if row['row'] == 3)
    assert item['outcome'] == 'pending_request' and item['request_id'] == 'request'
    assert not result['complete']


def high_row_case():
    s, review = case()
    row = s['tables']['Sheet1']['values'][2]
    now = dt.datetime.fromisoformat('2026-12-07T14:00:00+00:00')
    review.update(row=9522, observed_at=now.isoformat())
    review['contact']['line_type'] = 'direct_mobile'
    return row, review, now


def test_high_row_allows_real_current_immutable_row_only_during_local_hours():
    row, review, now = high_row_case()
    validate_high_row_admission(review, row, 9522, row[27], row[27], now)
    review['observed_at'] = (now - dt.timedelta(minutes=1)).isoformat()
    with pytest.raises(ValueError, match='recipient_outside_local_hours'):
        validate_high_row_admission(review, row, 9522, row[27], row[27], now - dt.timedelta(minutes=1))


def test_high_row_keeps_existing_exact_address_and_direct_phone_fallback():
    from scripts.free_short_sale_source_pilot import stable_synthetic_zpid
    row, review, now = high_row_case()
    row[27] = review['stable_id'] = stable_synthetic_zpid('', '', row[4], row[5], row[6])
    row[3] = review['contact']['email'] = ''
    review['contact'].update(line_type='unknown', direct_professional=True, mobile_research_exhausted=True)
    validate_high_row_admission(review, row, 9522, row[27], row[27], now)
    review['contact']['direct_professional'] = False
    with pytest.raises(ValueError, match='high_row_direct_phone_proof_required'):
        validate_high_row_admission(review, row, 9522, row[27], row[27], now)


def test_missing_email_stays_contact_open_without_blocking_sms_initial_review():
    s, review = case()
    s['tables']['Sheet1']['values'][2][3] = review['contact']['email'] = ''
    item = next(row for row in gate.evaluate(apply(s, {'3': review}))['ledger'] if row['row'] == 3)
    assert item['initial_review_complete']
    assert 'missing_or_invalid_email' in item['contact_issues']


@pytest.mark.parametrize('fault', ['formula', 'artifact', 'stop', 'stale', 'unproved_line', 'mismatched_receipt'])
def test_high_row_admission_refuses_unproven_or_already_handled_rows(fault):
    row, review, now = high_row_case()
    stored_identity = row[27]
    if fault == 'formula':
        stored_identity = '=NOW()'
    elif fault == 'artifact':
        row[4] = ''
    elif fault == 'stop':
        row[9] = 'Stop'
    elif fault == 'stale':
        review['observed_at'] = (now - dt.timedelta(minutes=16)).isoformat()
    elif fault == 'unproved_line':
        del review['contact']['line_type']
    elif fault == 'mismatched_receipt':
        review['row'] = 9523
    with pytest.raises(ValueError):
        validate_high_row_admission(review, row, 9522, row[27], stored_identity, now)
