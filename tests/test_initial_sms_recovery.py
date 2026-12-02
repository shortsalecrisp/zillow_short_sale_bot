import json
from types import SimpleNamespace
from unittest.mock import patch
import pytest
from initial_sms_recovery import HEADERS, persist, retryable_error


class Queue:
    def __init__(self):
        self.rows = [HEADERS]

    def get_all_values(self):
        return self.rows

    def append_row(self, row, **kwargs):
        self.rows.append(row)


def test_intent_survives_restart_and_deduplicates_exact_payload():
    queue = Queue()
    payload = dict(row=12, phone='6195343527', stable_id='listing',
                   first='Roshanda', address='21100 State St', mark_codex_verified=False)
    request = persist(queue, payload)
    assert persist(queue, dict(payload)) == request
    assert len(queue.rows) == 2
    assert json.loads(queue.rows[1][3]) == payload
    assert queue.rows[1][4] == 'pending'
    assert persist(queue, {**payload, 'phone': '6195343528'}) != request


def test_retry_only_transient_enqueue_failures():
    for status in [429, 500, 502, 503, 504]:
        assert retryable_error(status, 'timeout')
    for status in [400, 401, 403, 404, 409]:
        assert not retryable_error(status, 'safety hold')


def test_producer_saves_request_instead_of_starting_volatile_timer():
    import ast
    import logging
    from pathlib import Path
    from types import SimpleNamespace
    root = Path(__file__).resolve().parents[1]
    function = next(n for n in ast.parse((root / 'bot_min.py').read_text()).body
                    if isinstance(n, ast.FunctionDef) and n.name == 'schedule_initial_sms')
    queue = Queue()
    client = SimpleNamespace(open_by_key=lambda _: SimpleNamespace(worksheet=lambda _: queue))
    ns = dict(SMS_ENABLE=True, SMS_TEST_MODE=False, SMS_TEST_NUMBER='',
              gc=client, GSHEET_ID='test', LOG=logging.getLogger('test'),
              _retry_gspread_call=lambda _, call: call())
    exec(compile(ast.Module(body=[function], type_ignores=[]), '<schedule>', 'exec'), ns)
    ns['schedule_initial_sms']('6195343527', 'Roshanda', '21100 State St', 12, 'listing')
    assert len(queue.rows) == 2
    assert queue.rows[1][4] == 'pending'
    assert json.loads(queue.rows[1][3])['stable_id'] == 'listing'


class ApiFailure(Exception):
    def __init__(self, status):
        self.response = SimpleNamespace(status_code=status)


def test_quota_before_intent_read_backs_off_then_saves_once():
    queue = Queue()
    with patch.object(queue, 'get_all_values', side_effect=[ApiFailure(429), ApiFailure(429),
                                                           queue.rows, queue.rows]), \
            patch('initial_sms_recovery.time.sleep') as sleep:
        persist(queue, {'row': 7274, 'phone': '9012394009', 'stable_id': '42276601'})
    assert len(queue.rows) == 2
    assert [call.args[0] for call in sleep.call_args_list] == [5, 20]


def test_committed_append_with_lost_response_is_reconciled_not_replayed():
    queue = Queue()
    def append(row, **kwargs):
        queue.rows.append(row)
        raise ApiFailure(500)
    with patch.object(queue, 'append_row', side_effect=append) as write:
        request = persist(queue, {'phone': '9012394009'})
    assert request == queue.rows[1][0]
    write.assert_called_once()


def test_unconfirmed_append_without_record_never_repeats_write():
    queue = Queue()
    with patch.object(queue, 'append_row', side_effect=ApiFailure(503)) as write:
        with pytest.raises(RuntimeError, match='append_unconfirmed_no_replay'):
            persist(queue, {'phone': '9012394009'})
    write.assert_called_once()


def test_quota_readback_after_append_retries_only_reads():
    queue = Queue()
    with patch.object(queue, 'get_all_values', side_effect=[queue.rows, ApiFailure(429), queue.rows]), \
            patch.object(queue, 'append_row', wraps=queue.append_row) as write, \
            patch('initial_sms_recovery.time.sleep'):
        persist(queue, {'phone': '9012394009'})
    write.assert_called_once()
    assert len(queue.rows) == 2


def test_exhausted_quota_and_nonretryable_read_do_not_write():
    for status, reads in [(429, 4), (403, 1)]:
        queue = Queue()
        with patch.object(queue, 'get_all_values', side_effect=ApiFailure(status)) as read, \
                patch.object(queue, 'append_row') as write, patch('initial_sms_recovery.time.sleep'):
            with pytest.raises(ApiFailure):
                persist(queue, {'phone': '9012394009'})
        assert read.call_count == reads
        write.assert_not_called()


def test_same_key_conflicting_payload_or_duplicate_intents_fail_closed():
    queue = Queue()
    payload = {'phone': '9012394009'}
    persist(queue, payload)
    original = list(queue.rows[1])
    queue.rows[1][3] = '{}'
    with pytest.raises(ValueError, match='identity_conflict'):
        persist(queue, payload)
    queue.rows[1] = original
    queue.rows.append(original)
    with pytest.raises(ValueError, match='identity_conflict'):
        persist(queue, payload)
