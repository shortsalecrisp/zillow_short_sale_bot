"""Client for the native verifier run gate. No sends; keeps immutable local receipts."""
import argparse
import datetime as dt
import json
import os
import time
from pathlib import Path
import urllib.request
import urllib.error


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('phase', choices=['begin', 'final', 'status'])
    parser.add_argument('--automation', required=True)
    parser.add_argument('--run-id')
    parser.add_argument('--state', default='work/verifier-run-state.json')
    parser.add_argument('--manual-verification', action='store_true')
    parser.add_argument('--contact-resolutions')
    parser.add_argument('--initial-reviews')
    parser.add_argument('--carried-row', type=int, action='append', default=[])
    args = parser.parse_args()
    state_file = Path(args.state)
    state_file.parent.mkdir(parents=True, exist_ok=True)
    if args.phase == 'begin':
        run_id = args.run_id or args.automation + '-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        if state_file.exists():
            old = json.loads(state_file.read_text())
            if old['automation_id'] != args.automation or (args.run_id and old['run_receipt_id'] != args.run_id):
                raise ValueError('run_state_conflict_use_new_state_path')
            run_id = old['run_receipt_id']
        payload = dict(action='begin', automation_id=args.automation, run_receipt_id=run_id,
                       carried_rows=args.carried_row,
                       run_kind='manual_verification' if args.manual_verification else 'organic_scheduled')
        if not state_file.exists():
            with state_file.open('x') as output:
                json.dump({k: payload[k] for k in ('automation_id', 'run_receipt_id', 'run_kind')}, output)
    else:
        payload = json.loads(state_file.read_text())
        if payload['automation_id'] != args.automation:
            raise ValueError('run_state_automation_mismatch')
        payload['action'] = args.phase
    if args.contact_resolutions:
        payload['contact_resolutions'] = json.loads(Path(args.contact_resolutions).read_text())
    if args.initial_reviews:
        payload['initial_reviews'] = json.loads(Path(args.initial_reviews).read_text())
    token_file = Path(os.environ.get('CODEX_HOME', '/Users/yonikutler/.codex')) / 'automations/lead-verifier-sms-token'
    token = os.environ.get('CODEX_AUTOMATION_TOKEN') or token_file.read_text().strip()
    request = urllib.request.Request('https://zillow-short-sale-bot.onrender.com/internal/verifier-closeout',
        data=json.dumps(payload).encode(), headers={'Authorization': 'Bearer '+token, 'Content-Type': 'application/json'})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=240) as response:
                result = json.load(response)
            break
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode()[:4000]
            retry = exc.code in (502, 503, 504) or (exc.code == 409 and 'identities_changed_retry_final_capture' in detail)
            if retry and attempt < 2:
                print(json.dumps({'ok': False, 'status': exc.code, 'retrying_same_read_only_phase': args.phase}), flush=True)
                time.sleep(25 if exc.code in (502, 503, 504) else 2)
                continue
            print(json.dumps({'ok': False, 'status': exc.code, 'error': detail}))
            raise SystemExit(2)
        except (TimeoutError, urllib.error.URLError) as exc:
            if attempt == 2:
                print(json.dumps({'ok': False, 'run_receipt_id': payload['run_receipt_id'],
                                  'error': type(exc).__name__, 'reconcile_same_run': True}))
                raise SystemExit(2) from exc
            time.sleep(15)
    artifact = state_file.parent / (args.phase+'-'+dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')+'.json')
    with artifact.open('x') as output:
        json.dump(result, output)
    if args.phase == 'begin':
        audit = result['initial']['audit']
        continuation = result['initial'].get('continuation', {})
        print(json.dumps({'ok': True, 'run_receipt_id': payload['run_receipt_id'], 'artifact': str(artifact),
                          'actual_tail': audit['actual_tail'], 'ledger_count': audit['ledger_count'],
                          'sms_review_rows': audit['sms_review_rows'], 'contact_review_rows': audit['contact_review_rows'],
                          'previous_run_id': continuation.get('from_run_id'),
                          'incomplete_slot_ids': continuation.get('incomplete_slot_ids', []),
                          'owner_review_required': continuation.get('needs_owner_review', False)}))
    elif args.phase == 'final':
        terminal = result['terminal']
        print(json.dumps({'ok': True, 'artifact': str(artifact), 'complete': terminal['complete'],
                          'terminal_gate_executed': terminal['terminal_gate_executed'],
                          'late_rows': terminal['late_rows'], 'sms_open_rows': terminal['sms_open_rows'],
                          'execution_closeout': terminal['audit']['execution_closeout']}))
        raise SystemExit(0 if terminal['complete'] else 2)
    else:
        print(json.dumps({'ok': True, 'artifact': str(artifact), 'terminal_present': bool(result.get('terminal'))}))


if __name__ == '__main__':
    main()

