import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from test_internal_sms_endpoint import _import_webhook_server, FakeSendResult


def item(module, queue, retry_at=''):
    queue.rows[2] = ['intent-test', datetime.now(timezone.utc).isoformat(), 'test',
                     json.dumps(dict(row=12, phone='555-111-2212', first='Alex',
                                     address='123 Main', mark_codex_verified=True)),
                     'pending', retry_at, '', '', '']
    return {**dict(zip(module.INITIAL_SMS_QUEUE_HEADERS, queue.rows[2])), '_row_num': 2}


def test_transient_502_keeps_same_durable_intent_with_future_retry(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    rec = item(module, queue)
    def fail(_):
        raise module.HTTPException(status_code=502, detail='tasker_outbox_enqueue_failed:ReadTimeout')
    monkeypatch.setattr(module, '_send_initial_sms_from_payload', fail)
    module._process_initial_sms_queue_item(queue, rec)
    assert queue.rows[2][0] == 'intent-test'
    assert queue.rows[2][4] == 'pending'
    assert datetime.fromisoformat(queue.rows[2][5]) > datetime.now(timezone.utc)
    assert module._claim_next_initial_sms_queue_item(queue) is None


def test_eastern_cutoff_does_not_skip_queue_processing(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    item(module, queue)
    monkeypatch.setattr(module, '_within_initial_hours', lambda _: False)
    assert module._process_initial_sms_queue(max_items=1) == 1


def test_guard_rejection_stays_failed_without_automatic_retry(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    rec = item(module, queue)
    def reject(_):
        raise module.HTTPException(status_code=409, detail='row_phone_mismatch')
    monkeypatch.setattr(module, '_send_initial_sms_from_payload', reject)
    module._process_initial_sms_queue_item(queue, rec)
    assert queue.rows[2][4] == 'failed'


def test_high_row_worker_holds_the_same_intent_when_the_outbox_already_has_it(monkeypatch):
    module, _, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    rec = item(module, queue)
    rec['payload_json'] = json.dumps({'row': 9522, 'initial_review': {'schema': 'initial-review-v1'}})
    def reconcile(_, *, queue_request_id):
        assert queue_request_id == 'intent-test'
        return {'status': 'reconcile_only', 'request_id': 'existing-outbox-proof'}
    monkeypatch.setattr(module, '_send_initial_sms_from_payload', reconcile)
    module._process_initial_sms_queue_item(queue, rec)
    assert queue.rows[2][0] == 'intent-test'
    assert queue.rows[2][4] == 'uncertain'
    assert json.loads(queue.rows[2][7])['request_id'] == 'existing-outbox-proof'
    assert module._claim_next_initial_sms_queue_item(queue) is None
    assert not sender.calls


def _quota_error():
    exc = RuntimeError("Google Sheets read quota exhausted")
    exc.response = SimpleNamespace(status_code=429)
    return exc


@pytest.mark.parametrize("read_site", ["workbook", "row", "duplicate_guard", "later_duplicates"])
def test_preflight_read_quota_defers_same_intent_without_transport(monkeypatch, read_site):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    rec = item(module, queue)
    monkeypatch.setattr(module.time, 'sleep', lambda _: None)
    def fail(*_args):
        raise _quota_error()
    if read_site == "workbook":
        monkeypatch.setattr(module, '_get_leads_ws', fail)
    elif read_site == "row":
        monkeypatch.setattr(sheet, 'row_values', fail)
    else:
        original = sheet.get_all_values
        calls = 0
        def read():
            nonlocal calls
            calls += 1
            if read_site == "duplicate_guard" or calls > 1:
                return fail()
            return original()
        monkeypatch.setattr(sheet, 'get_all_values', read)
    module._process_initial_sms_queue_item(queue, rec)
    stored = queue.rows[2]
    assert stored[0] == 'intent-test'
    assert stored[3] == rec['payload_json']
    assert stored[4] == 'pending'
    assert datetime.fromisoformat(stored[5]) > datetime.now(timezone.utc)
    assert stored[8].startswith('retryable_preflight_read:')
    assert module._claim_next_initial_sms_queue_item(queue) is None
    assert not sender.calls


def test_raw_quota_from_mutation_or_unknown_stage_does_not_become_retryable(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    rec = item(module, queue)
    def fail(_):
        raise _quota_error()
    monkeypatch.setattr(module, '_send_initial_sms_from_payload', fail)
    module._process_initial_sms_queue_item(queue, rec)
    assert queue.rows[2][4] == 'failed'


def test_deferred_intent_runs_guarded_enqueue_once_when_due(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    rec = item(module, queue)
    original = sheet.row_values

    def fail(_):
        raise _quota_error()

    with monkeypatch.context() as failing_read:
        failing_read.setattr(module.time, 'sleep', lambda _: None)
        failing_read.setattr(sheet, 'row_values', fail)
        module._process_initial_sms_queue_item(queue, rec)
    assert queue.rows[2][4] == 'pending'
    assert not sender.calls

    queue.rows[2][5] = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    assert module._process_initial_sms_queue(max_items=1) == 1
    assert module._process_initial_sms_queue(max_items=1) == 0
    assert queue.rows[2][0] == 'intent-test'
    assert queue.rows[2][4] == 'completed'
    assert json.loads(queue.rows[2][7])['status'] == 'queued'
    assert len(sender.calls) == 1
    assert sender.force_resends == [False]
    assert module._row_value(original(12), 7) != 'x'


def test_direct_request_reports_preflight_quota_without_creating_intent(monkeypatch):
    from fastapi.testclient import TestClient
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    queue = module._get_initial_sms_queue_ws()
    before = queue.get_all_values()
    monkeypatch.setattr(module.time, 'sleep', lambda _: None)

    def fail(_):
        raise _quota_error()

    monkeypatch.setattr(sheet, 'row_values', fail)
    response = TestClient(module.app).post('/internal/send-initial-sms',
        headers={'Authorization': 'Bearer secret-token'},
        json=dict(row=12, phone='555-111-2212', first='Alex', address='123 Main'))
    assert response.status_code == 429
    assert response.json()['detail'] == 'initial_preflight_sheets_read_quota:leads_row'
    assert queue.get_all_values() == before
    assert not sender.calls


def test_http_timeout_persists_pinned_intent_before_error_response(monkeypatch):
    from fastapi.testclient import TestClient
    module, sheet, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    def fail(_):
        raise module.HTTPException(status_code=502, detail='tasker_outbox_enqueue_failed:ReadTimeout')
    monkeypatch.setattr(module, '_send_initial_sms_from_payload', fail)
    response = TestClient(module.app).post('/internal/send-initial-sms',
        headers={'Authorization': 'Bearer secret-token'},
        json=dict(row=12, phone='555-111-2212', first='Alex', address='123 Main'))
    assert response.status_code == 502
    queue = module._get_initial_sms_queue_ws()
    saved = queue.get_all_values()[-1]
    assert saved[4] == 'pending'
    assert datetime.fromisoformat(saved[5]) > datetime.now(timezone.utc)
    assert json.loads(saved[3])['stable_id'] == module._row_value(sheet.rows[12], 27)
