"""Synthetic workbook and HTTP tests only. No contacts or vendor requests."""
import hashlib
import json
import sys
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from followup_comparison import render_text
from opener_comparison import VERSION, START, END, assigned_arm, render_opener
import opener_delivery_review as report
from test_followup_delivery_review import parse, run
from test_internal_sms_endpoint import FakeSendResult, _import_webhook_server

FULL = '2125550100'
MEDIUM = '2125550103'
SENT = '2027-03-02T12:00:00.000Z'
LATER = '2027-03-09T12:00:00Z'


def initial(phone=FULL, n=2, enrolled=SENT):
    row, receipt = ['']*28, ['']*19
    row[0], row[2], row[4], row[7], row[22], row[27] = 'Taylor', phone, '123 Example Lane', 'x', SENT, 'listing-' + str(n)
    arm = assigned_arm(phone)
    receipt[0], receipt[1], receipt[4] = SENT, 'sent', phone
    receipt[5] = row[11] = render_opener(arm, row[0], row[4])
    receipt[3] = f'initial-{n}-' + hashlib.sha256(receipt[5].encode()).hexdigest()[:16]
    receipt[2] = 'render-' + receipt[3]
    receipt[6] = report.INITIAL + json.dumps(dict(crm_row=n, stable_id=row[27],
        opener_comparison=dict(version=VERSION, assigned_arm=arm, enrolled_at=enrolled)))
    receipt[13], receipt[14], receipt[17] = SENT, SENT, n
    return row, receipt


def event(text='Please call me tomorrow at 2', phone=FULL, at='2027-03-02T20:30:00Z', reason='', key='key'):
    return [at, 'processed', key, '', '', phone, text, at] + ['']*7 + [reason]


def score(rows, entries, events=None, now=LATER):
    return report.score_openers(rows, entries, events or [], parse_time=parse, now=parse(now))


def test_arm_counts_privacy_and_nonmutation():
    row, entry = initial()
    other, b = initial(MEDIUM, 3)
    data = ([row, other], [entry, b], [event(), event('Free now', key='second'), event('Stop!', MEDIUM)])
    before = json.dumps(data)
    result = score(*data)
    assert json.dumps(data) == before
    assert result['complete'] and result['sent'] is False and result['qualified_7d'] is None
    full, medium = result['by_assignment'].values()
    assert full['enrolled'] == full['verified_sends'] == full['mature_24h'] == full['mature_7d'] == 1
    assert full['timing_candidates_24h'] == full['timing_before_second_sms_24h'] == 1
    assert full['opt_out_24h'] == 0 and full['replies_needing_review_7d'] == 1
    assert medium['timing_candidates_24h'] == medium['replies_needing_review_7d'] == 0
    assert medium['opt_out_24h'] == medium['replied_24h'] == 1
    for value in (FULL, MEDIUM, row[4], row[0], row[27], row[11], entry[2], 'Please call'):
        assert value not in json.dumps(result)


@pytest.mark.parametrize('text', [
    'Yes', 'No', "I can't speak now", 'My auction is tomorrow, can you help?',
    'The deadline is tomorrow at 2', 'I will call you tomorrow', 'Call me',
    'Please stop calling me today', 'Do not call me now', 'Text only, no calls today',
    'The home is not available now', "I'll call you tomorrow if interested",
])
def test_no_false_timing_signals(text):
    row, entry = initial()
    counts = score([row], [entry], [event(text)])['by_assignment']['full']
    assert counts['timing_candidates_24h'] == 0


@pytest.mark.parametrize('text', ['Can you call tomorrow?', 'Free right now', 'Now works', 'I can talk at 3pm', 'Call in 10 minutes'])
def test_call_time_candidates(text):
    row, entry = initial()
    assert score([row], [entry], [event(text)])['by_assignment']['full']['timing_candidates_24h'] == 1


@pytest.mark.parametrize('reason', ['SMS reaction-only ignored', 'Durably handled inbound replay ignored', 'Automated routing'])
def test_noise_not_a_reply(reason):
    row, entry = initial()
    counts = score([row], [entry], [event(reason=reason)])['by_assignment']['full']
    assert counts['replied_24h'] == 0


@pytest.mark.parametrize('index,value', [(0, 'Someone'), (2, MEDIUM), (4,'Undisclosed'), (7,''), (11,'different'),
                                         (22,'2027-03-01T12:00:00Z'), (27,'other')])
def test_current_listing_and_initial_readback_required(index, value):
    row, entry = initial()
    row[index] = value
    assert score([row], [entry])['by_assignment']['full']['verified_sends'] == 0


@pytest.mark.parametrize('index,value', [(1,'claimed'), (1,'send_started'), (2,'wrong'), (3,'wrong'), (4,MEDIUM),
                                         (5,'altered'), (13,''), (14,''), (17,3)])
def test_exact_receipt_required(index, value):
    row, entry = initial()
    entry[index] = value
    if index == 5:
        row[11] = value
    assert score([row], [entry])['by_assignment']['full']['verified_sends'] == 0


def test_unmarked_legacy_is_not_a_control_and_wrong_assignment_never_counts():
    row, entry = initial()
    entry[6] = report.INITIAL + '{}'
    assert score([row], [entry])['by_assignment']['full']['enrolled'] == 0
    row, entry = initial()
    entry[6] = entry[6].replace('"full"', '"medium"')
    assert score([row], [entry])['excluded'] == {'invalid_enrollment': 1}


def test_enrollment_and_window_bounds():
    row, entry = initial(enrolled=START)
    assert score([row], [entry], now='2027-03-03T11:59:59Z')['by_assignment']['full']['mature_24h'] == 0
    counts = score([row], [entry], [event(at='2027-03-03T12:00:00Z')], '2027-03-03T12:00:00Z')['by_assignment']['full']
    assert counts['mature_24h'] == 1 and counts['replied_24h'] == counts['mature_7d'] == 0
    row, entry = initial(enrolled=END)
    assert score([row], [entry])['excluded'] == {'invalid_enrollment': 1}


def test_duplicates_and_unresolved_inbound_do_not_enter_the_denominator():
    row, entry = initial()
    assert score([row, row], [entry])['excluded'] == {'ambiguous_current_phone': 1}
    assert score([row], [entry, entry])['excluded'] == {'ambiguous_initial': 1}
    events = [event()]
    events[0][1] = 'processing'
    counts = score([row], [entry], events)['by_assignment']['full']
    assert counts['verified_sends'] == 1 and counts['mature_24h'] == 0


def test_second_sms_does_not_erase_readback_or_inflate_pre_second_candidate():
    row, entry = initial()
    proof = run([row],[entry], now=parse(LATER))['items'][0]['current_initial_receipt']
    key = hashlib.sha256(json.dumps([row[27], FULL, SENT], separators=(',',':')).encode()).hexdigest()
    followup = list(entry)
    followup[0] = followup[13] = followup[14] = row[23] = '2027-03-02T19:00:00Z'
    followup[3] = 'followup-video-' + key[:24]
    followup[2] = 'scheduler-' + followup[3]
    followup[5] = row[11] = render_text(row[0], row[4])
    followup[6] = report.FOLLOWUP + json.dumps(dict(stable_id=row[27], initial_receipt=proof,
        initial_sent_at=SENT, followup_key=key, video_variant='text'))
    row[8] = 'x'
    counts = score([row], [entry, followup], [event()])['by_assignment']['full']
    assert counts['timing_candidates_24h'] == 1 and counts['timing_before_second_sms_24h'] == 0
    followup[6] = followup[6].replace(FULL, MEDIUM)
    assert score([row], [entry, followup])['by_assignment']['full']['verified_sends'] == 0


def test_assignment_balance_warning():
    numbers = [str(2125550000+n) for n in range(250) if assigned_arm(str(2125550000+n)) == 'medium'][:60]
    rows, attempts = zip(*(initial(phone, i+2) for i, phone in enumerate(numbers)))
    assert score(rows, attempts)['assignment_imbalance_warning']


def test_endpoint_auth_get_only_and_no_send(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    client = TestClient(module.app)
    reads = []
    monkeypatch.setattr(report, 'review_opener_delivery', lambda scheduler: reads.append(scheduler) or {'sent': False})
    url = '/internal/review-opener-sms'
    headers = {'Authorization': 'Bearer secret-token'}
    assert client.get(url).status_code == 403
    assert client.post(url, headers=headers).status_code == 405
    assert not reads
    assert client.get(url, headers=headers).json() == {'sent':False}
    assert reads == [sys.modules['bot_min']] and not sender.calls and not sheet.batch_updates


def service(*, race=False, lost_history=False, bad_header=False):
    row, entry = initial()
    crm = [''] * 28
    for index, name in {0: 'agent_name', 2: 'phone', 4: 'listing_address', 7: 'initial_text_sent',
                        11: 'last_outbound_text', 17: 'history_json', 27: 'created-at'}.items():
        crm[index] = name
    headers = [
        crm,
        ['created_at','status','request_id','message_id','phone','reply_text','inbound_text'] +
        [''] * 6 + ['send_started_at','sent_at','','','crm_row','worker_id'],
        ['created_at','status','queue_id','','','phone','message'] + [''] * 8 + ['disposition_reason'],
    ]
    if bad_header:
        headers[1][14] = 'wrong_timestamp'
    old = [['2026-10-30T12:00:00Z']]
    class Api:
        reads = 0
        def spreadsheets(self):
            return self
        def values(self):
            return self
        def get(self, **kw):
            return SimpleNamespace(execute=lambda: dict(sheets=[
                dict(properties=dict(title=key, gridProperties=dict(rowCount=10))) for key in
                ('Sheet1','sms_pending_sends','sms_inbound_queue')]))
        def batchGet(self, **kw):
            assert kw['valueRenderOption'] == 'UNFORMATTED_VALUE'
            assert kw['ranges'] == ['Sheet1!A1:AB10','sms_pending_sends!A1:S10','sms_inbound_queue!A1:P10']
            self.reads += 1
            reply = event(text='Stop' if race and self.reads > 1 else 'Call tomorrow')
            data = [[crm, row], [headers[1], *old, entry], [headers[2], *([] if lost_history else old), reply]]
            return SimpleNamespace(execute=lambda: {'valueRanges':[dict(values=rows) for rows in data]})
    return SimpleNamespace(_parse_sheet_datetime=parse, sheets_service=Api(), GSHEET_ID='fixture', GSHEET_TAB='Sheet1')


def test_prelaunch_requires_no_data_access(monkeypatch):
    monkeypatch.setattr(report, 'datetime', SimpleNamespace(now=lambda _:parse('2026-11-19T12:00:00Z')))
    result = report.review_opener_delivery(SimpleNamespace(_parse_sheet_datetime=parse))
    assert result['prelaunch'] is True and result['by_assignment']['full']['verified_sends'] == 0


def test_double_read_detects_changed_or_archived_sources(monkeypatch):
    monkeypatch.setattr(report, 'datetime', SimpleNamespace(now=lambda _:parse(LATER)))
    result = report.review_opener_delivery(service())
    assert result['complete'] and result['by_assignment']['full']['timing_candidates_24h'] == 1
    for kwargs in ({'race':True}, {'lost_history':True}):
        result = report.review_opener_delivery(service(**kwargs))
        assert not result['complete'] and 'by_assignment' not in result
    with pytest.raises(ValueError, match='header contract'):
        report.review_opener_delivery(service(bad_header=True))
