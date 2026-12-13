"""Durable initial enqueue intents. Delivery remains owned by handset receipts."""
import hashlib
import json
import time
from datetime import datetime, timezone

HEADERS = ['request_id', 'submitted_at', 'automation_id', 'payload_json', 'status',
           'claimed_at', 'completed_at', 'result_json', 'error']


def _transient(exc):
    response = getattr(exc, 'response', None)
    status = getattr(response, 'status_code', None) or getattr(exc, 'code', None)
    return status in (429, 500, 502, 503, 504)


def _read(queue):
    for delay in (5, 20, 45, None):
        try:
            rows = queue.get_all_values()
            if not rows or rows[0][:9] != HEADERS:
                raise ValueError('initial_queue_schema_drift')
            return rows
        except Exception as exc:
            if delay is None or not _transient(exc):
                raise
            time.sleep(delay)


def _existing(rows, key, encoded):
    matches = [row for row in rows[1:] if row and row[0] == key]
    if len(matches) > 1 or any(len(row) < 4 or row[3] != encoded for row in matches):
        raise ValueError('initial_intent_identity_conflict')
    return bool(matches)


def persist(queue, payload, automation_id='initial-sms-recovery', retry_after='', *, submitted_at=None):
    # Pin the entire validated request, including corrected-phone flags. Never
    # include transport credentials or turn a different phone into the same job.
    encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'))
    key = 'initial-intent-' + hashlib.sha256(encoded.encode()).hexdigest()[:24]
    if _existing(_read(queue), key, encoded):
        return key
    try:
        # A direct transient response may straddle a trial boundary. Keep
        # admission time outside the deterministic payload/idempotency key.
        queue.append_row([key, submitted_at or datetime.now(timezone.utc).isoformat(), automation_id,
                          encoded, 'pending', retry_after, '', '', ''], value_input_option='RAW')
    except Exception as exc:
        # A failed response can follow a committed append. Reconcile by exact
        # identity, never repeat this write or create a second request alias.
        if _existing(_read(queue), key, encoded):
            return key
        raise RuntimeError('initial_intent_append_unconfirmed_no_replay') from exc
    # Persistence must precede any network enqueue or process-local timer.
    if not _existing(_read(queue), key, encoded):
        raise RuntimeError('initial_intent_readback_failed')
    return key


def retryable_error(status, detail):
    # Same deterministic outbox identity is reconciled by the guarded enqueue.
    # Never reset a handset lease, retry a terminal failed outbox, or weaken a
    # recipient/consent guard. Transient enqueue failures retain their intent.
    return status in (429, 500, 502, 503, 504)
