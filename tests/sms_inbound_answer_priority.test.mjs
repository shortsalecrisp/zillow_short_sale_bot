import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = fs.readFileSync(process.env.SMS_OUTBOX_SOURCE || new URL("../apps_script/sms_outbox.js", import.meta.url), "utf8");
const NOW = Date.parse("2026-12-07T19:40:00Z");

function row(id, kind = "ordinary", status = "queued") {
  return Object.assign(Array(19).fill(""), {
    0: new Date(NOW - 1800000), 1: status, 2: `request-${id}`, 3: `message-${id}`,
    4: "2125550100", 5: "Existing approved answer", 8: new Date(NOW - 1000), 9: 0,
    6: kind === "answer" ? "How do you collect payment then?" : `__${kind}_outreach__:{}`,
    16: kind === "answer" ? `inbound-${id}` : "", 17: 2,
  });
}

function fixture(...data) {
  const rows = [Array(19).fill(""), ...data];
  const checked = [], writes = [], blocks = new Map(), properties = {};
  let sequence = 0;
  const sheet = {
    getLastRow: () => rows.length,
    getRange(start, col, count = 1, width = 1) {
      return {
        getValues: () => Array.from({ length: count }, (_, i) =>
          Array.from({ length: width }, (_, j) => rows[start - 1 + i]?.[col - 1 + j] ?? "")),
        setValues(values) {
          writes.push({ start, col, count, width });
          values.forEach((r, i) => r.forEach((v, j) => { rows[start - 1 + i][col - 1 + j] = v; }));
        },
        setValue(value) { writes.push({ start, col }); rows[start - 1][col - 1] = value; },
      };
    },
  };
  class Clock extends Date {
    constructor(...args) { super(...(args.length ? args : [NOW])); }
    static now() { return NOW; }
  }
  const context = {
    Date: Clock, console: { warn() {} },
    Utilities: { getUuid: () => `lease-${++sequence}`, sleep() {} },
    LockService: { getScriptLock: () => ({ tryLock: () => true, releaseLock() {} }),
      getUserLock: () => ({ tryLock: () => true, releaseLock() {} }) },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => properties[k] || "",
      setProperty: (k, v) => { properties[k] = v; } }) },
    getSmsSpreadsheet_: () => ({ getSheetByName: () => sheet }),
    normalizePhone_: v => String(v || "").replace(/\D/g, ""),
  };
  vm.runInNewContext(source, context);
  context.ensureSmsSheetHeaders_ = () => {};
  context.prewarmVideoFollowupPronunciationV24_ = () => false;
  context.getPendingSmsStaleReason_ = r => {
    checked.push(r[2]);
    return context.ownerSmsSourceMuteReasonV28_(r[4]) || blocks.get(r[2]) || "";
  };
  return { context, rows, checked, writes, blocks,
    claim: (worker = "pixel") => context.claimPendingSmsSendV10_({ worker_id: worker }) };
}

test("a genuine answer does not wait behind a bulk scheduled outreach batch", () => {
  const bulk = Array.from({ length: 40 }, (_, i) => row(`bulk-${i}`));
  const h = fixture(...bulk, row("answer", "answer"));
  const result = h.claim();
  assert.equal(result.request_id, "request-answer");
  assert.equal(result.pending_row, 42);
  assert.equal(result.attempts, 1);
  assert.equal(h.writes.length, 1);
  assert.ok(h.rows.slice(1, 41).every(r => r[1] === "queued" && r[9] === 0));
});

test("FIFO is preserved within answers and within ordinary outreach", () => {
  const h = fixture(row("first"), row("a", "answer"), row("second"), row("b", "answer"));
  assert.equal(h.claim().request_id, "request-a");
  h.rows[2][1] = "sent";
  assert.equal(h.claim().request_id, "request-b");
  h.rows[4][1] = "sent";
  assert.equal(h.claim().request_id, "request-first");
  h.rows[1][1] = "sent";
  assert.equal(h.claim().request_id, "request-second");
});

test("an existing active lease wins over a newer answer without a second write", () => {
  const active = row("leased", "ordinary", "claimed");
  Object.assign(active, { 9: 1, 10: "existing-token", 11: new Date(NOW + 60000), 18: "pixel" });
  const h = fixture(active, row("answer", "answer"));
  assert.equal(h.claim().request_id, "request-leased");
  assert.equal(h.writes.length, 0);
  assert.equal(h.rows[2][1], "queued");
});

test("a lost claim response returns the same answer lease instead of claiming another", () => {
  const h = fixture(row("bulk"), row("a", "answer"), row("b", "answer"));
  const first = h.claim(), repeated = h.claim();
  assert.equal(first.request_id, repeated.request_id);
  assert.equal(first.lease_token, repeated.lease_token);
  assert.equal(h.writes.length, 1);
  assert.equal(h.rows[3][1], "queued");
});

for (const reason of ["Human takeover is active", "Manual takeover is pending",
  "A newer substantive inbound message exists", "CRM lead is suppressed from outreach",
  "CRM row no longer matches destination"]) {
  test(`priority does not bypass ${reason}`, () => {
    const h = fixture(row("bulk"), row("answer", "answer"));
    h.blocks.set("request-answer", reason);
    assert.equal(h.claim().request_id, "request-bulk");
    assert.equal(h.rows[2][1], "superseded");
    assert.equal(h.rows[2][15], reason);
    assert.equal(h.rows[2][9], 0);
    assert.deepEqual(h.checked, ["request-answer", "request-bulk"]);
  });
}

test("source-muted answers stay blocked", () => {
  const answer = row("muted", "answer"); answer[4] = "4045393880";
  const h = fixture(row("bulk"), answer);
  assert.equal(h.claim().request_id, "request-bulk");
  assert.equal(answer[1], "superseded");
  assert.match(answer[15], /Owner-requested temporary source mute/);
});

for (const status of ["sent", "uncertain", "send_started", "failed", "held", "superseded"]) {
  test(`priority never reopens an answer in ${status}`, () => {
    const answer = row("answer", "answer", status);
    if (status === "send_started") answer[13] = new Date(NOW - 60000);
    const before = JSON.stringify(answer);
    const h = fixture(row("bulk"), answer);
    assert.equal(h.claim().request_id, "request-bulk");
    assert.equal(JSON.stringify(answer), before);
  });
}

test("a future not-before time is preserved rather than forced by priority", () => {
  const answer = row("answer", "answer"); answer[8] = new Date(NOW + 60000);
  const h = fixture(row("bulk"), answer);
  assert.equal(h.claim().request_id, "request-bulk");
  assert.equal(answer[1], "queued");
  assert.equal(answer[9], 0);
});

test("an unexpired lease owned by a different worker is never stolen", () => {
  const answer = row("answer", "answer", "claimed");
  Object.assign(answer, { 9: 1, 10: "other-token", 11: new Date(NOW + 60000), 18: "other" });
  const before = JSON.stringify(answer), h = fixture(row("bulk"), answer);
  assert.equal(h.claim().request_id, "request-bulk");
  assert.equal(JSON.stringify(answer), before);
});

test("an expired unstarted answer lease uses the existing guarded path only", () => {
  const answer = row("answer", "answer", "claimed");
  Object.assign(answer, { 9: 1, 10: "expired", 11: new Date(NOW - 60000), 18: "pixel" });
  const h = fixture(row("bulk"), answer);
  assert.equal(h.claim().request_id, "request-answer");
  assert.equal(answer[9], 2);
  assert.equal(answer[13], "");
});

test("classification needs a durable inbound anchor and excludes all internal metadata", () => {
  const h = fixture();
  for (const kind of ["initial", "scheduled_followup", "crm_followup", "owner_video_probe"]) {
    const candidate = row("synthetic", kind); candidate[16] = "not-an-inbound";
    assert.equal(h.context.isInboundAnswerPendingV39_(candidate), false);
  }
  const unanchored = row("unanchored", "answer"); unanchored[16] = "";
  assert.equal(h.context.isInboundAnswerPendingV39_(unanchored), false);
  const generated = row("generated", "answer"); generated[3] = "followup-video-abc";
  assert.equal(h.context.isInboundAnswerPendingV39_(generated), false);
});

test("building the priority order does not mutate requests, bodies or safety fields", () => {
  const data = [row("bulk"), row("answer", "answer")], h = fixture();
  const before = JSON.stringify(data);
  assert.equal(JSON.stringify(h.context.pendingSmsClaimOrderV39_(data)), "[1,0]");
  assert.equal(JSON.stringify(data), before);
});
