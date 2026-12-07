"""Native, read-only cohort capture and unskippable verifier receipt gate.

Only the private proof journal is written. Never sends or modifies lead controls.
"""
import base64
import datetime as dt
import gzip
import hashlib
import json
import re
import threading
import time
import urllib.parse
import urllib.error
from zoneinfo import ZoneInfo

from scripts import free_short_sale_source_pilot as sheets
from verifier_cohort_audit import evaluate, execution_closeout, digits, ACTIVE

TAB = 'Verifier Closeout Proof'
HEADERS = ['run_id', 'automation_id', 'phase', 'observed_at', 'sha256',
           'chunk_index', 'chunk_count', 'artifact_gzip_base64']
SLOTS = {'lead-verifier-8-am':8, 'lead-verifier-11-am':11, 'lead-verifier-2-pm':14,
         'lead-verifier-5-pm':17, 'lead-verifier-8-pm':20}
AUTOMATIONS = set(SLOTS)
LOCK = threading.RLock()
VERSION = 'native_verifier_closeout_v1'
RECOVERED_WORKBOOK = '1rbffUky_CpaC0O9HxtChBlIet4BYB1Tu1ul1j8R_pSE'
FROZEN_WORKBOOK = '12UzsoQCo4W0WB_lNl3BjKpQ_wXNhEH7xegkFRVu2M70'


def native_get(token, path):
    for attempt, delay in enumerate((5, 20, 45, 0)):
        try:
            return sheets.sheets_request(token, 'GET', path)
        except urllib.error.HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or not delay:
                raise
            time.sleep(delay)  # Read-only retry; never replay a send or lease.


def batch_read(token, sid, specs):
    """Each spec is a bounded range. Empty successful blocks may be padded."""
    result = []
    for start in range(0, len(specs), 12):
        group = specs[start:start + 12]
        query = urllib.parse.urlencode([('valueRenderOption', 'UNFORMATTED_VALUE')] +
                                      [('ranges', spec) for spec in group])
        response = native_get(token, f'{sid}/values:batchGet?{query}')
        blocks = response.get('valueRanges')
        if not isinstance(blocks, list) or len(blocks) != len(group):
            raise ValueError('incomplete_native_capture')
        for block in blocks:
            if not block.get('range') or ('values' in block and not isinstance(block['values'], list)):
                raise ValueError('invalid_native_capture_block')
            result.append(block.get('values', []))
    return result


def grid_read(token, sid, tab, rows, columns):
    values = []
    specs = [f"'{tab}'!A{n}:{columns}{min(n + 499, rows)}" for n in range(1, rows + 1, 500)]
    for number, block in zip(range(1, rows + 1, 500), batch_read(token, sid, specs)):
        count = min(500, rows - number + 1)
        if len(block) > count:
            raise ValueError('capture_range_overflow')
        values.extend(block + [[] for _ in range(count - len(block))])
    return values


def meaningful(values):
    result = {}
    for number, raw in enumerate(values[1:], 2):
        row = [str(v or '') for v in raw] + [''] * max(0, 7 - len(raw))
        if not any(row[i].strip() for i in (0, 1, 4)):
            continue
        if number >= 9000 and not any(row[4:7]) and all(
                not v or re.fullmatch(r'\+?\d+|[^\s@]+@[^\s@]+\.[^\s@]+', v) for v in row[:4]):
            continue
        result[number] = row
    return result


def identity(row):
    return (row[0].strip().lower(), row[1].strip().lower(), digits(row[2]), row[4].strip().lower())


def frozen_owner(live, old, full_rows=None):
    key = tuple(old['identity'])
    exact = [n for n, row in live.items() if identity(row) == key]
    if len(exact) == 1:
        return exact[0]
    # A verified phone correction creates a new phone episode for the same
    # immutable listing/person. Old-phone receipts never prove that new send.
    candidates = [n for n, row in live.items()
                  if (identity(row)[0], identity(row)[1], identity(row)[3]) == (key[0],key[1],key[3])]
    if len(candidates) != 1 or not old.get('stable_id'):
        raise ValueError('frozen_identity_missing_or_ambiguous:' + str(old['row']))
    n = candidates[0]
    if full_rows is not None and str(full_rows[n-1][27] or '') != str(old['stable_id']):
        raise ValueError('corrected_phone_listing_identity_mismatch')
    return n


def capture(token, sid, frozen=(), carried_rows=(), continuation_rows=()):
    meta = native_get(token, f'{sid}?fields=sheets.properties')
    sizes = {s['properties']['title']: s['properties']['gridProperties']['rowCount'] for s in meta['sheets']}
    main = grid_read(token, sid, 'Sheet1', sizes['Sheet1'], 'G')
    meaningful_rows = meaningful(main)
    selected = set(list(meaningful_rows)[-200:])
    for n in carried_rows:
        if n not in meaningful_rows:
            raise ValueError('carried_identity_requires_reresolution:' + str(n))
        selected.add(n)
    continuation_matches, continuation_holds = [], []
    for old in continuation_rows:
        try:
            n = frozen_owner(meaningful_rows, old)
        except ValueError:
            continuation_holds.append(old)
        else:
            selected.add(n)
            continuation_matches.append((old, n))
    resolved = []
    for old in frozen:
        n = frozen_owner(meaningful_rows, old)
        selected.add(n)
        resolved.append({**old, 'row': n})
    header = batch_read(token, sid, ["'Sheet1'!A1:AQ1"])[0]
    if not header:
        raise ValueError('missing_sheet_header')
    main[0] = header[0]
    # Read whole A:AB details plus AQ for every selected identity, including late additions.
    selected = sorted(selected)
    specs = []
    for n in selected:
        specs.extend([f"'Sheet1'!A{n}:AB{n}", f"'Sheet1'!AQ{n}:AQ{n}"])
    # Coalesce neighboring detail rows; 50-row blocks avoid large voice/history responses.
    groups = []
    for n in selected:
        if groups and n == groups[-1][-1] + 1 and len(groups[-1]) < 50:
            groups[-1].append(n)
        else:
            groups.append([n])
    specs = [r for g in groups for r in (f"'Sheet1'!A{g[0]}:AB{g[-1]}", f"'Sheet1'!AQ{g[0]}:AQ{g[-1]}")]
    blocks = batch_read(token, sid, specs)
    for i, group in enumerate(groups):
        details, aq = blocks[2*i:2*i+2]
        for offset, n in enumerate(group):
            row = (details[offset] if offset < len(details) else [])
            if len(row) < 5 or identity([str(v or '') for v in row]) != identity(meaningful_rows[n]):
                raise ValueError('identity_changed_during_capture')
            main[n-1] = row + [''] * (42 - len(row)) + [(aq[offset][0] if offset < len(aq) and aq[offset] else '')]
    # Project all outbox rows to the seven audited columns; preserve every row offset.
    native_header = batch_read(token, sid, ["'sms_pending_sends'!A1:Z1"])[0][0]
    required = ['status', 'request_id', 'message_id', 'phone', 'reply_text', 'sent_at', 'crm_row']
    indices = []
    for key in required:
        if native_header.count(key) != 1:
            raise ValueError('outbox_schema_drift')
        indices.append(native_header.index(key))
    segments = []
    for index in sorted(indices):
        if segments and index == segments[-1][-1] + 1:
            segments[-1].append(index)
        else:
            segments.append([index])
    count = sizes['sms_pending_sends']
    outbox = [[] for _ in range(count)]
    outbox[0] = required
    specs, bindings = [], []
    for begin in range(2, count + 1, 500):
        end = min(begin + 499, count)
        for segment in segments:
            specs.append(f"'sms_pending_sends'!{sheets.column_letter(segment[0]+1)}{begin}:{sheets.column_letter(segment[-1]+1)}{end}")
            bindings.append((begin, end, segment))
    for (begin, end, segment), block in zip(bindings, batch_read(token, sid, specs)):
        for n in range(begin, end + 1):
            if not outbox[n-1]:
                outbox[n-1] = [''] * len(required)
            row = block[n-begin] if n-begin < len(block) else []
            for j, native in enumerate(segment):
                outbox[n-1][indices.index(native)] = row[j] if j < len(row) else ''
    queue = grid_read(token, sid, 'Initial SMS Queue', sizes['Initial SMS Queue'], 'I')
    carried = set()
    historical = []
    for entry in outbox[1:]:
        if entry and entry[0] in ACTIVE and re.fullmatch(r'(?:scheduler-|render-)?initial-\d+-.+', str(entry[2])):
            matches = [n for n, row in meaningful_rows.items() if digits(row[2]) == digits(entry[3])]
            if len(matches) == 1:
                if matches[0] in selected:
                    carried.add(matches[0])
                else:
                    # Inventory old uncertain history separately. It is not
                    # standing authorization to sweep historical outreach.
                    historical.append({'row': matches[0], 'request_id': entry[1],
                                       'phone': entry[3], 'status': entry[0]})
    for entry in queue[1:]:
        if len(entry) > 4 and entry[4] in ACTIVE:
            payload = json.loads(entry[3])
            matches = [n for n, row in meaningful_rows.items() if digits(row[2]) == digits(payload.get('phone'))]
            if len(matches) == 1:
                carried.add(matches[0])
    extra = sorted(carried - set(selected))
    extra_blocks = batch_read(token, sid, [r for n in extra for r in
                             (f"'Sheet1'!A{n}:AB{n}", f"'Sheet1'!AQ{n}:AQ{n}")])
    for i, n in enumerate(extra):
        detail, aq = extra_blocks[2*i:2*i+2]
        row = detail[0] if detail else []
        if len(row) < 5 or identity([str(v or '') for v in row]) != identity(meaningful_rows[n]):
            raise ValueError('carried_identity_changed_during_capture')
        main[n-1] = row + [''] * (42-len(row)) + [aq[0][0] if aq and aq[0] else '']
    selected = sorted(set(selected) | carried)
    for old in frozen:
        frozen_owner(meaningful_rows, old, main)
    for old, number in continuation_matches:
        if not old.get('stable_id') or str(main[number-1][27] or '') != str(old['stable_id']):
            continuation_holds.append(old)
    continuation_held_rows = {old['row'] for old in continuation_holds}
    # Seal against a lead arriving or changing while the capture was in progress.
    final_ids = grid_read(token, sid, 'Sheet1', sizes['Sheet1'], 'G')
    if main[0][:7] != final_ids[0][:7] or any(main[n][:7] != final_ids[n][:7] for n in range(1, len(main))):
        raise ValueError('identities_changed_retry_final_capture')
    snapshot = {'observed_at': dt.datetime.now(dt.timezone.utc).isoformat(),
                'capture_mode': 'cohort_sparse_v1', 'carried_rows': sorted(carried | set(carried_rows) |
                    {n for old, n in continuation_matches if old['row'] not in continuation_held_rows}),
                'continuation_holds': continuation_holds,
                'historical_open_initials': historical, 'tables': {}}
    for tab, values in [('Sheet1', main), ('sms_pending_sends', outbox), ('Initial SMS Queue', queue)]:
        snapshot['tables'][tab] = dict(start_row=1, end_row=sizes[tab], grid_rows=sizes[tab], truncated=False, values=values)
    snapshot['tables']['Sheet1']['detail_rows'] = selected
    return snapshot, resolved


def journal_read(token, sid, run_id, phase):
    # Read the small index first, then only this run's compressed artifact.
    # Never re-download all historical snapshots to validate one receipt.
    rows = batch_read(token, sid, [f"'{TAB}'!A:G"])[0]
    matches = [(number, r) for number, r in enumerate(rows[1:], 2)
               if len(r) >= 7 and r[0] == run_id and r[2] == phase]
    if not matches:
        if sid == RECOVERED_WORKBOOK:
            # Old run artifacts remain literal and immutable in the frozen
            # source, with a complete private archive. Never invent a new run.
            return journal_read(token, FROZEN_WORKBOOK, run_id, phase)
        return None
    digest = matches[-1][1][4]
    parts = [(number, r) for number, r in matches if r[4] == digest]
    if len(parts) != int(parts[0][1][6]) or len({r[5] for _, r in parts}) != len(parts):
        raise ValueError('incomplete_immutable_gate_artifact')
    parts.sort(key=lambda entry: int(entry[1][5]))
    payloads = batch_read(token, sid, [f"'{TAB}'!H{number}:H{number}" for number, _ in parts])
    if any(not block or not block[0] or not isinstance(block[0][0], str) for block in payloads):
        raise ValueError('incomplete_immutable_gate_artifact')
    values = [block[0][0] for block in payloads]
    from verifier_proof_storage import HISTORY_MARKER, history_parts
    if any(value.startswith(HISTORY_MARKER) for value in values):
        if not all(value.startswith(HISTORY_MARKER) for value in values):
            raise ValueError('mixed_historical_proof_locator')
        values = history_parts(values, [row for _, row in parts])
    locator = ''.join(values)
    from verifier_proof_storage import MARKER, read
    if locator.startswith(MARKER):
        if len(parts) != 1:
            raise ValueError('invalid_verifier_proof_locator')
        data = read(locator, run_id, parts[0][1][1], phase, digest)
    else:
        data = gzip.decompress(base64.b64decode(locator))
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('gate_artifact_digest_mismatch')
    return json.loads(data)


def journal_write(token, sid, run_id, automation, phase, artifact):
    encoded = json.dumps(artifact, separators=(',', ':')).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    # A restored original must retain compact proof storage too.
    if sid in {RECOVERED_WORKBOOK, FROZEN_WORKBOOK}:
        from verifier_proof_storage import write
        parts = [write(encoded, run_id, automation, phase)]
    else:
        compressed = base64.b64encode(gzip.compress(encoded)).decode()
        parts = [compressed[n:n+30000] for n in range(0, len(compressed), 30000)]
    values = [[run_id, automation, phase, artifact['observed_at'], digest, str(i), str(len(parts)), part]
              for i, part in enumerate(parts)]
    sheets.append_values(token, sid, f"'{TAB}'!A:H", values)
    if journal_read(token, sid, run_id, phase) != artifact:
        raise ValueError('gate_artifact_readback_failed')
    return digest


def earlier_slot_receipts(token, sid, now, exclude_run):
    """Inspect the preceding named windows without replaying a capture or send."""
    local = now.astimezone(ZoneInfo('America/New_York'))
    expected = sorted((local.replace(hour=hour, minute=0, second=0, microsecond=0) - dt.timedelta(days=days), name)
                      for days in (0, 1) for name, hour in SLOTS.items())
    minute = dt.timedelta(minutes=5)
    hour = dt.timedelta(hours=1)
    previous = [(start, name) for start, name in expected if start + hour <= local][-2:]
    rows = batch_read(token, sid, [f"'{TAB}'!A:D"])[0]
    receipts = []
    for slot, automation in reversed(previous):
        candidates = []
        for run, name, phase, observed, *_ in (r for r in rows[1:] if len(r) >= 4):
            if run == exclude_run or name != automation or phase != 'initial':
                continue
            at = dt.datetime.fromisoformat(observed)
            if slot - minute <= at < slot + hour:
                candidates.append((at, run))
        for _, run in sorted(set(candidates), reverse=True):
            initial = journal_read(token, sid, run, 'initial')
            if initial and initial.get('run_kind') == 'organic_scheduled':
                final = journal_read(token, sid, run, 'terminal')
                receipts.append((initial, final))
                break
        else:
            receipts.append((None, None))
    return receipts


def continuation_for(receipts):
    incomplete = []
    for initial, final in receipts:
        if not initial or (final and final['complete']):
            break
        incomplete.append(initial['run_receipt_id'])
    for initial, final in receipts:
        if not initial:
            continue
        if final and final['complete']:
            break
        snapshot = final or initial
        contact_open = (snapshot['audit'].get('execution_closeout', {}).get('contact_open_rows')
                        if final else None)
        open_rows = set(contact_open if contact_open is not None else snapshot['audit']['contact_review_rows'])
        open_rows.update(snapshot['audit']['sms_review_rows'])
        live = meaningful(snapshot['snapshot']['tables']['Sheet1']['values'])
        carrying = list(snapshot.get('continuation', {}).get('unresolved', []))
        seen = {tuple(item['identity']) for item in carrying}
        for item in snapshot['audit']['ledger']:
            row = item['row']
            if row not in open_rows or row not in live:
                continue
            key = identity(live[row])
            if key in seen:
                continue
            seen.add(key)
            carrying.append({'row': row, 'identity': list(key), 'stable_id': item.get('stable_id'),
                'request_ids': sorted({r['request_id'] for r in item.get('requests', []) if r.get('request_id')}),
                'from_run_id': item.get('from_run_id') or initial['run_receipt_id']})
        root = initial.get('continuation', {}).get('root_run_id') or initial['run_receipt_id']
        return {'from_run_id': initial['run_receipt_id'], 'root_run_id': root,
                'incomplete_slot_ids': incomplete, 'needs_owner_review': len(incomplete) >= 2,
                'rows': carrying}
    return {'incomplete_slot_ids': incomplete, 'needs_owner_review': False, 'rows': []}


def terminal(initial, snapshot, resolutions=None, initial_reviews=None):
    """The server derives every outcome from fresh evidence, never caller green flags."""
    if initial_reviews is not None:
        from verifier_initial_review import apply
        snapshot = apply(snapshot, initial_reviews)
    frozen = initial['frozen']
    live = meaningful(snapshot['tables']['Sheet1']['values'])
    mapped = []
    phone_changes = []
    for entry in frozen:
        n = frozen_owner(live, entry, snapshot['tables']['Sheet1']['values'])
        mapped.append(n)
        if digits(live[n][2]) != entry['identity'][2]:
            phone_changes.append({'row':n,'old_phone':entry['identity'][2],'current_phone':digits(live[n][2])})
    audit = evaluate(snapshot, carried_rows=set(mapped) | set(snapshot.get('carried_rows', [])))
    first = {'ledger': [{**r, 'row': n} for r, n in zip(initial['audit']['ledger'], mapped)]}
    # Freeze order is audit ledger order, not Sheet row order.
    additions = [n for n in live if n in snapshot['tables']['Sheet1']['detail_rows'] and n not in mapped]
    items = []
    for row in audit['ledger']:
        disposition = row['sms_disposition']
        item = {k: row[k] for k in ('row', 'phone', 'stable_id')}
        item.update(reason=disposition, evidence='Native current Sheet/outbox/queue capture',
                    next_action=row['next_action'], retry_after=(dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=15)).isoformat())
        if disposition == 'sent_proven':
            item['outcome'] = 'sent'
        elif disposition in {'reply_or_takeover_or_closed', 'prior_phone_contact', 'excluded_owner_review_no_send'}:
            item['outcome'] = 'no_send'
        else:
            active = next((r for r in row['requests'] if r['status'] in ACTIVE), None)
            if active:
                item.update(outcome='pending_request', request_id=active['request_id'])
            elif disposition in {'never_attempted_initial_review', 'corrected_phone_initial_review'}:
                window = row['recipient_window']
                if row['initial_review_complete'] and window['status'] == 'closed':
                    item.update(outcome='deferred_local_hours', reason='verified_recipient_local_hours_closed',
                                evidence=window['source'], retry_after=window['next_open_at'])
                else:
                    item.update(outcome='blocked', blocker_type='tool',
                        reason='eligible_initial_not_submitted' if row['initial_review_complete'] else 'initial_review_required',
                        next_action='Execute one guarded initial after fresh controls; require actual sent proof' if row['initial_review_complete']
                        else 'Supply fresh exact-row listing, contact and recipient-zone research via --initial-reviews; generic review is not a safety blocker')
            else:
                item.update(outcome='blocked', blocker_type='safety',
                            reason='Native terminal gate requires verifier disposition: '+disposition)
        if (resolutions or {}).get(str(row['row'])):
            item['contact_resolution'] = resolutions[str(row['row'])]
        items.append(item)
    execution = {'observed_at': snapshot['observed_at'], 'items': items}
    closed = execution_closeout(audit, execution, first)
    continuation = initial.get('continuation')
    if continuation and 'continuation_holds' in snapshot:
        continuation = {**continuation, 'unresolved': snapshot['continuation_holds']}
    if continuation and continuation.get('unresolved'):
        closed['complete'] = False
        closed['errors'].append({'row': None, 'error': 'prior_slot_identity_needs_exact_reconciliation'})
    audit['execution_closeout'] = closed
    return {'contract': VERSION, 'observed_at': snapshot['observed_at'], 'audit': audit,
            'execution_ledger': execution, 'late_rows': additions,
            'corrected_phone_episodes': phone_changes,
            'historical_open_initials': snapshot.get('historical_open_initials', []),
            'complete': closed['complete'], 'sms_open_rows': audit['sms_review_rows'],
            **({'continuation': continuation} if continuation else {}),
            'terminal_gate_executed': True, 'outreach_calls': 0}


def handle(token, sid, payload):
    automation, run_id, action = (payload.get(k, '') for k in ('automation_id', 'run_receipt_id', 'action'))
    if automation not in AUTOMATIONS or not re.fullmatch(r'[A-Za-z0-9_-]{12,100}', run_id):
        raise ValueError('invalid_closeout_run_identity')
    if action == 'begin' and payload.get('run_kind', 'organic_scheduled') == 'organic_scheduled':
        local = dt.datetime.now(ZoneInfo('America/New_York'))
        hour = SLOTS[automation]
        slot = local.replace(hour=hour, minute=0, second=0, microsecond=0)
        if not slot-dt.timedelta(minutes=5) <= local < slot+dt.timedelta(hours=1):
            raise ValueError('outside_named_verifier_slot')
    with LOCK:
        if action == 'continuation_status':
            data = continuation_for(earlier_slot_receipts(token, sid, dt.datetime.now(dt.timezone.utc), run_id))
            return {'ok': True, 'continuation': {k: v for k, v in data.items() if k != 'rows'},
                    'carried_count': len(data['rows']), 'writes': 0, 'sends': 0}
        if action != 'status':
            sheets.ensure_headers_tab(token, sid, TAB, HEADERS, hidden=True)
        initial = journal_read(token, sid, run_id, 'initial')
        if initial and initial['automation_id'] != automation:
            raise ValueError('closeout_run_automation_mismatch')
        if action == 'begin':
            if payload.get('run_kind', 'organic_scheduled') not in {'organic_scheduled', 'manual_verification'}:
                raise ValueError('invalid_run_kind')
            if initial:
                return {'ok': True, 'duplicate': True, 'initial': initial}
            continuation = continuation_for(earlier_slot_receipts(token, sid, dt.datetime.now(dt.timezone.utc), run_id)) \
                if payload.get('run_kind', 'organic_scheduled') == 'organic_scheduled' else {'rows': []}
            snap, _ = capture(token, sid, carried_rows=payload.get('carried_rows', []),
                              continuation_rows=continuation['rows'])
            audit = evaluate(snap, carried_rows=snap.get('carried_rows', []))
            live = meaningful(snap['tables']['Sheet1']['values'])
            initial = {'observed_at': snap['observed_at'], 'automation_id': automation,
                       'run_kind': payload.get('run_kind', 'organic_scheduled'),
                       'run_receipt_id': run_id, 'audit': audit,
                       'snapshot': snap,
                       'frozen': [{'row': r['row'], 'stable_id':r['stable_id'],
                                   'identity': list(identity(live[r['row']]))} for r in audit['ledger']]}
            if continuation.get('from_run_id'):
                initial['continuation'] = {**continuation, 'unresolved': snap['continuation_holds']}
            journal_write(token, sid, run_id, automation, 'initial', initial)
            return {'ok': True, 'initial': initial}
        if action not in {'final', 'status'}:
            raise ValueError('invalid_closeout_action')
        if not initial or initial['automation_id'] != automation:
            raise ValueError('missing_initial_run_capture_terminal_forbidden')
        if action == 'status':
            return {'ok': True, 'initial': initial, 'terminal': journal_read(token, sid, run_id, 'terminal')}
        age = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(initial['observed_at'])).total_seconds()
        if not 0 <= age <= 5400:
            raise ValueError('initial_run_capture_stale')
        snap, _ = capture(token, sid, initial['frozen'],
                          continuation_rows=initial.get('continuation', {}).get('rows', []))
        result = terminal(initial, snap, payload.get('contact_resolutions'), payload.get('initial_reviews'))
        if payload.get('initial_reviews') is not None:
            from verifier_initial_review import apply
            snap = apply(snap, payload['initial_reviews'])
        result['snapshot'] = snap
        result['run_receipt_id'] = run_id
        result['automation_id'] = automation
        result['run_kind'] = initial['run_kind']
        journal_write(token, sid, run_id, automation, 'terminal', result)
        return {'ok': True, 'terminal': result}
