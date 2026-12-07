import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import vm from "node:vm";

const source = fs.readFileSync(path.join(import.meta.dirname, "../apps_script/zz_unified_post.js"), "utf8");
const startedAt = "2026-12-04T16:19:34.112Z";
const receiptBody = {
  request_id: "scheduler-followup-video-synthetic",
  message_id: "followup-video-synthetic",
  phone: "2025550102",
  reply_text: "Synthetic follow-up.",
  lease_token: "exact-original-lease",
  sent_at: "2026-12-04T16:19:37.112Z",
};

function fixture(status = "send_started") {
  const entry = Array(19).fill("");
  const header = Array(19).fill("");
  const {request_id, message_id, phone, reply_text, lease_token} = receiptBody;
  Object.assign(entry, {1: status, 2: request_id, 3: message_id, 4: phone, 5: reply_text,
    6: '__scheduled_followup__:{"crm_row":42}', 10: lease_token,
    12: "2026-12-04T16:19:19.449Z", 13: startedAt, 17: 42});
  const rows = [header, entry];
  const crmWrites = [];
  const sheet = {
    getLastRow: () => rows.length,
    getRange: (row, col, count = 1, width = 1) => ({
      getValues: () => rows.slice(row - 1, row - 1 + count).map(r => r.slice(col - 1, col - 1 + width)),
      setValue: value => { rows[row - 1][col - 1] = value; },
    }),
  };
  const global = vm.createContext({
    Utilities: {getUuid: () => "callback-id"},
    validateToken_: token => { assert.equal(token, "synthetic"); },
    parseIncomingRequest_: body => body,
    jsonOutput_: body => body,
    getPendingSmsHeaders_: () => header,
    getSmsSpreadsheet_: () => ({getSheetByName: () => sheet}),
    normalizePhone_: String,
    normalizeWhitespace_: s => String(s).trim(),
    recordTaskerTransportActivityV12_: () => {},
    applyScheduledFollowupReceiptV13_: body => {
      crmWrites.push(body);
      return {ok: true, scheduled_followup: true};
    },
    appendSmsDebugLog_: () => {},
    sendSystemAlertEmail_: () => {},
  });
  vm.runInContext(source, global);
  const post = (overrides = {}) => global.handleUnifiedSmsPost_({
    action: "reply_sent", token: "synthetic", ...receiptBody, ...overrides,
  });
  return {entry, crmWrites, post, global};
}

test("failed outbox write is not an acknowledgement; an identical callback closes once", () => {
  const h = fixture();
  const commit = h.global.markPendingSmsSendComplete_;
  h.global.markPendingSmsSendComplete_ = () => ({ok: false});
  const first = h.post();
  assert.equal(first.ok, false);
  assert.equal(first.retryable, true);
  assert.equal(first.code, "SMS_RECEIPT_OUTBOX_WRITE_UNCONFIRMED");
  assert.equal(h.entry[1], "send_started");
  assert.equal(h.entry[14], "");

  h.global.markPendingSmsSendComplete_ = commit;
  assert.equal(h.post().ok, true);
  assert.equal(h.entry[1], "sent");
  assert.ok(h.entry[14]);
  assert.deepEqual(h.crmWrites.map(write => write.sent_at), [receiptBody.sent_at, receiptBody.sent_at]);
  assert.equal(h.post().duplicate, true);
  assert.equal(h.crmWrites.length, 2);
});

test("a CRM failure cannot turn the outbox into a sent receipt", () => {
  const h = fixture();
  h.global.applyScheduledFollowupReceiptV13_ = () => ({ok: false});
  assert.equal(h.post().code, "SMS_RECEIPT_CRM_WRITE_UNCONFIRMED");
  assert.equal(h.entry[1], "send_started");
  assert.equal(h.entry[14], "");
});

test("a partial sent marker without its timestamp is repaired, not acknowledged as a duplicate", () => {
  const h = fixture("sent");
  assert.equal(h.entry[14], "");
  assert.equal(h.post().ok, true);
  assert.ok(h.entry[14]);
  assert.equal(h.crmWrites.length, 1);
  assert.equal(h.post().duplicate, true);
});

test("an exact late callback closes the original uncertain attempt; no changed lease can close it", () => {
  const h = fixture("uncertain");
  assert.equal(h.post({lease_token: "another-lease"}).correlation_rejected, true);
  assert.equal(h.entry[1], "uncertain");
  assert.equal(h.crmWrites.length, 0);
  assert.equal(h.post().ok, true);
  assert.equal(h.entry[1], "sent");
  assert.equal(h.crmWrites.length, 1);
});

test("a stale contact remains unchanged; its original physical receipt is still recorded", () => {
  const h = fixture();
  h.global.applyScheduledFollowupReceiptV13_ = () => ({ok: true, stale_receipt: true, crm_write_skipped: true});
  assert.equal(h.post().crm_write_skipped, true);
  assert.equal(h.entry[1], "sent");
  assert.equal(h.crmWrites.length, 0);
});
