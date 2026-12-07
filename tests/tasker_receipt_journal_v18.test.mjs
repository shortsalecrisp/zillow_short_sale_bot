import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
import { execFileSync } from 'node:child_process';

const source = fs.readFileSync(new URL('../tasker/receipt_journal_v18.js', import.meta.url), 'utf8');
function environment() {
  const context = { module: { exports: {} } };
  vm.runInNewContext(source, context);
  let now = Date.parse('2026-11-06T17:00:00Z');
  let initialized = false;
  let busy = false;
  let failSlot;
  let clearCount = 0;
  const disk = {};
  const io = {
    read: k => disk[k] || '',
    write: (k, v) => { if (k === failSlot) return false; disk[k] = v; return true; },
    now: () => now,
    initialized: () => initialized,
    markInitialized: () => { initialized = true; },
    busy: () => busy,
    clearBusyIfMatches: () => { clearCount++; },
  };
  const make = () => new context.module.exports.Journal(io);
  const j = make();
  return { j, make, disk, io, advance: ms => { now += ms; },
    fail: k => { failSlot = k; }, busy: v => { busy = v; }, clears: () => clearCount };
}
const claim = () => ({ request_id: 'scheduler-initial-1-example', message_id: 'initial-1-example',
  phone: '2125550100', reply_text: 'A private greeting',
  lease_token: '12345678-1234-1234-1234-123456789abc', pending_row: 2 });
const response = (data, extras = {}) => ({ status: 200, body: JSON.stringify(data), error: 0, elapsed: 25, ...extras });
function bound(e) { e.j.initialize(); const c = claim(); e.j.bind(c, response({})); return c; }
function authorized(e) {
  const c = bound(e); e.j.authorizationRequested(c);
  assert.equal(e.j.authorizationResult(c, response({ ok: true, status: 'send_started', pending_row: 2 })), true);
  return c;
}
function sent(e) { const c = authorized(e); e.j.beforeSend(c); e.j.sendResult(c, { error: 0 }); return c; }

test('explicit initialization is idempotent fail-closed, not a reset', () => {
  const e = environment(); e.j.initialize();
  const before = e.disk.a;
  assert.throws(() => e.j.initialize(), /already_initialized/);
  assert.equal(e.disk.a, before);
});
test('initialization refuses an active old dispatcher', () => {
  const e = environment(); e.busy(true);
  assert.throws(() => e.j.initialize(), /existing_dispatch_busy/);
  assert.equal(e.disk.a, undefined);
});
test('a missing, corrupt or partially updated journal never becomes ready', () => {
  const e = environment(); assert.throws(() => e.j.ready(), /missing/);
  e.j.initialize(); e.disk.a = 'broken'; assert.throws(() => e.j.ready(), /inconsistent/);
  e.disk.b = 'broken'; assert.throws(() => e.j.ready(), /corrupt/);
});
test('torn writes cannot roll back to a sendable old state', () => {
  const e = environment(), c = authorized(e); e.fail('b');
  assert.throws(() => e.j.beforeSend(c), /write_failed/);
  assert.throws(() => e.make().ready(), /inconsistent/);
});
test('authorization is not a sent record or an acknowledgement', () => {
  const e = environment(); authorized(e);
  assert.equal(e.j.nextReceipt(), null);
  assert.equal(e.j.load().records[0].phase, 'authorized');
});
for (const [name, result] of [
  ['timeout', { status: 0, body: '', error: 1, errorText: 'timeout' }],
  ['non-2xx', response({ ok: true, status: 'send_started', pending_row: 2 }, { status: 503 })],
  ['malformed', { status: 200, body: '<html>an error</html>', error: 0 }],
  ['wrong row', response({ ok: true, status: 'send_started', pending_row: 3 })],
  ['ambiguous duplicate', response({ ok: true, status: 'send_started', pending_row: 2, duplicate: true })],
  ['explicit denial', response({ ok: false, reason: 'new reply', status: 'superseded' })],
]) test(`no SMS or receipt is permitted after ${name}`, () => {
  const e = environment(), c = bound(e); e.j.authorizationRequested(c);
  assert.equal(e.j.authorizationResult(c, result), false);
  assert.throws(() => e.j.beforeSend(c), /replay_blocked/);
  assert.equal(e.j.nextReceipt(), null);
});
test('crash after invoke-intent can never auto-send that request again', () => {
  const e = environment(), c = authorized(e); e.j.beforeSend(c);
  const restarted = e.make();
  assert.throws(() => restarted.bind(c, response({})), /replay_blocked/);
  assert.throws(() => restarted.beforeSend(c), /replay_blocked/);
  assert.equal(restarted.nextReceipt(), null);
});
test('an explicit Send SMS action error is logged but never requeued as an SMS', () => {
  const e = environment(), c = authorized(e); e.j.beforeSend(c);
  assert.equal(e.j.sendResult(c, { error: 3, errorText: 'Permission denied: SECRET message/token' }), false);
  assert.equal(e.j.nextReceipt(), null);
  assert.throws(() => e.j.bind(c, response({})), /replay_blocked/);
  const d = e.j.diagnostics().at(-1);
  assert.equal(d.error_code, 3); assert.equal(d.error_class, 'permission');
  assert.ok(!JSON.stringify(d).includes('SECRET'));
});
test('accepted Send SMS persists the exact receipt across a restart', () => {
  const e = environment(), c = sent(e);
  const receipt = e.make().nextReceipt();
  assert.deepEqual(JSON.parse(JSON.stringify(receipt)), { action: 'reply_sent', request_id: c.request_id,
    message_id: c.message_id, phone: c.phone, reply_text: c.reply_text,
    lease_token: c.lease_token, sent_at: '2026-11-06T17:00:00.000Z' });
  assert.throws(() => e.make().bind(c, response({})), /replay_blocked/);
});
test('network receipt loss retries only the unchanged acknowledgement with backoff', () => {
  const e = environment(); sent(e); const receipt = e.j.nextReceipt();
  e.j.receiptResult(receipt, { status: 0, body: '', error: 1, errorText: 'network' });
  assert.equal(e.j.nextReceipt(), null); assert.equal(e.clears(), 0);
  e.advance(60000);
  assert.equal(JSON.stringify(e.make().nextReceipt()), JSON.stringify(receipt));
  e.j.receiptResult(receipt, response({ ok: true, duplicate: true }));
  assert.equal(e.j.nextReceipt(), null); assert.equal(e.clears(), 1);
  assert.equal(e.j.load().records[0].phase, 'acked');
});
test('HTTP success with ok=false never clears a receipt', () => {
  const e = environment(); sent(e); const receipt = e.j.nextReceipt();
  e.j.receiptResult(receipt, response({ ok: false }));
  assert.equal(e.j.load().records[0].phase, 'accepted'); assert.equal(e.clears(), 0);
});
test('correlation rejection is retained for review with no SMS replay', () => {
  const e = environment(), c = sent(e); const receipt = e.j.nextReceipt();
  e.j.receiptResult(receipt, response({ ok: false, correlation_rejected: true }));
  assert.equal(e.j.load().records[0].phase, 'receipt_blocked');
  assert.equal(e.j.nextReceipt(), null);
  assert.throws(() => e.j.bind(c, response({})), /replay_blocked/);
});
test('receipt attempts are bounded and unacknowledged payload is not discarded', () => {
  const e = environment(); sent(e); const receipt = e.j.nextReceipt();
  for (let i = 0; i < 10; i++) {
    e.j.receiptResult(receipt, response({ ok: false }, { status: 503 })); e.advance(7200000);
  }
  assert.equal(e.j.load().records[0].phase, 'receipt_blocked');
  assert.equal(e.j.load().records[0].claim.reply_text, claim().reply_text);
});
test('wrong lease and changed timestamp cannot acknowledge another receipt', () => {
  const e = environment(); sent(e); const receipt = e.j.nextReceipt();
  assert.throws(() => e.j.receiptResult({ ...receipt, lease_token: 'wrong' }, response({ ok: true })), /state_changed/);
  assert.throws(() => e.j.receiptResult({ ...receipt, sent_at: '2026-11-07T00:00:00Z' }, response({ ok: true })), /state_changed/);
  assert.throws(() => e.j.receiptResult({ ...receipt, phone: '2125550199' }, response({ ok: true })), /state_changed/);
  assert.throws(() => e.j.receiptResult({ ...receipt, reply_text: 'changed' }, response({ ok: true })), /state_changed/);
});
test('a native error description without a numeric error still cannot become a sent receipt', () => {
  const e = environment(), c = authorized(e); e.j.beforeSend(c);
  assert.equal(e.j.sendResult(c, { error: 0, errorText: 'Send SMS failed' }), false);
  assert.equal(e.j.nextReceipt(), null);
});
test('diagnostics contain status and safe error categories, never body or credentials', () => {
  const e = environment(); e.j.initialize();
  e.j.transportResult('claim_http', { status: 503, body: 'SECRET token and message', error: 1,
    errorText: 'network SECRET token', elapsed: 32000 });
  const d = e.j.diagnostics()[0];
  assert.equal(d.http_status, 503); assert.equal(d.elapsed_ms, 32000); assert.equal(d.error_class, 'network');
  assert.ok(!JSON.stringify(d).includes('SECRET'));
  e.j.diagnosticsResult([d.event_id], response({ ok: true }));
  assert.equal(e.j.diagnostics().length, 1);
  e.j.diagnosticsResult([d.event_id], response({ ok: true, action: 'tasker_heartbeat' }));
  assert.equal(e.j.diagnostics().length, 0);
});
test('diagnostics are bounded without dropping any pending receipt', () => {
  const e = environment(); sent(e); const receipt = e.j.nextReceipt();
  for (let i = 0; i < 140; i++) e.j.transportResult('claim_http', { status: 503 });
  assert.equal(e.j.load().diagnostics.length, 128);
  assert.equal(JSON.stringify(e.j.nextReceipt()), JSON.stringify(receipt));
});
test('malformed claims and changed destination are rejected', () => {
  const e = environment(), c = bound(e);
  assert.throws(() => e.j.bind({ ...c, phone: 'wrong' }, response({})), /invalid_claim/);
  assert.throws(() => e.j.bind({ ...c, reply_text: 'changed text' }, response({})), /replay_blocked/);
  assert.throws(() => e.j.bind({ ...c, lease_token: '-'.repeat(36) }, response({})), /invalid_claim/);
});
test('confirmed receipts retain replay tombstones without retaining SMS text or lease', () => {
  const e = environment(), c = sent(e); const receipt = e.j.nextReceipt();
  e.j.receiptResult(receipt, response({ ok: true }));
  const serialized = JSON.stringify(e.j.load().records);
  assert.ok(!serialized.includes(c.reply_text)); assert.ok(!serialized.includes(c.lease_token));
  assert.throws(() => e.make().bind(c, response({})), /replay_blocked/);
});
test('spool capacity stops new claims rather than dropping unacknowledged records', () => {
  const e = environment(); sent(e); const s = e.j.load();
  s.records = Array.from({ length: 32 }, (_, i) => ({ ...s.records[0],
    claim: { ...claim(), request_id: `req-${i}`, message_id: `msg-${i}` } }));
  e.j.save(s); assert.equal(e.j.ready(), false);
  assert.throws(() => e.j.bind(claim(), response({})), /capacity/);
  assert.equal(e.j.load().records.length, 32);
});

const bridges = JSON.parse(execFileSync('python3', ['-c', `
import json,sys
sys.path.insert(0,'scripts')
from build_tasker_receipt_journal_patch import bridge, RESET
names=['initialize','ready','claim','authorization_requested','authorization_result','before_send','send_result','receipt','receipt_result','diagnostics']
print(json.dumps(dict([(n,bridge(n).findtext("Str[@sr='arg0']")) for n in names]+[('reset',RESET)])))
`], { cwd: new URL('..', import.meta.url), encoding: 'utf8' }));
function phoneBridge() {
  const files = new Map(), globals = new Map();
  const sandbox = { token: 'TEST_ONLY_SECRET',
    readFile: path => files.get(path),
    writeFile: (path, raw) => { files.set(path, raw); return true; },
    global: key => globals.get(key), setGlobal: (key, value) => globals.set(key, value),
  };
  const context = vm.createContext(sandbox);
  const run = mode => vm.runInContext(bridges[mode], context);
  const http = (body, status = 200) => {
    run('reset'); sandbox.http_data = JSON.stringify(body); sandbox.http_response_code = status;
  };
  return { sandbox, globals, files, run, http };
}
test('Tasker bridge preserves exact local receipt through auth, send and restart-safe ack', () => {
  const p = phoneBridge(); p.run('initialize'); p.run('ready');
  assert.equal(p.sandbox.journal_ready, 'true');
  p.http({ ...claim(), ok: true, should_send_text: 'true' }); p.run('claim');
  assert.equal(p.sandbox.journal_claim_ok, 'true');
  p.run('authorization_requested');
  p.http({ ok: true, status: 'send_started', pending_row: 2 }); p.run('authorization_result');
  assert.equal(p.sandbox.journal_authorization_ok, 'true');
  p.run('before_send'); assert.equal(p.sandbox.journal_send_ok, 'true');
  p.run('reset'); p.run('send_result'); p.run('receipt');
  assert.equal(p.sandbox.journal_has_receipt, 'true');
  const encoded = new URLSearchParams(p.sandbox.journal_receipt_body);
  assert.equal(encoded.get('request_id'), claim().request_id);
  assert.equal(encoded.get('lease_token'), claim().lease_token);
  assert.equal(encoded.get('reply_text'), claim().reply_text);
  p.http({ ok: true }); p.run('receipt_result');
  assert.equal(p.globals.get('SMSOUT_BUSY'), '0');
  p.run('receipt'); assert.equal(p.sandbox.journal_has_receipt, 'false');
  for (const raw of p.files.values()) assert.ok(!raw.includes('TEST_ONLY_SECRET'));
});
test('Tasker bridge captures native Send SMS failure but cannot produce a sent receipt', () => {
  const p = phoneBridge(); p.run('initialize');
  p.http({ ...claim(), ok: true, should_send_text: 'true' }); p.run('claim');
  p.run('authorization_requested'); p.http({ ok: true, status: 'send_started', pending_row: 2 });
  p.run('authorization_result'); p.run('before_send'); p.run('reset');
  p.sandbox.err = 6; p.sandbox.errmsg = 'permission denied TEST_ONLY_SECRET';
  p.run('send_result'); p.run('receipt');
  assert.equal(p.sandbox.journal_has_receipt, 'false');
  p.run('diagnostics');
  const diagnostic = JSON.parse(new URLSearchParams(p.sandbox.journal_diagnostic_body).get('transport_diagnostics'));
  assert.equal(diagnostic.at(-1).stage, 'send_action_error');
  assert.equal(diagnostic.at(-1).error_class, 'permission');
  assert.ok(!JSON.stringify(diagnostic).includes('TEST_ONLY_SECRET'));
});
