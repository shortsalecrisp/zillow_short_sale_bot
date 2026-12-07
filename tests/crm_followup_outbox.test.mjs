import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import vm from "node:vm";

const source = fs.readFileSync(path.join(import.meta.dirname, "../apps_script/sms_outbox.js"), "utf8");
const NOW = Date.parse("2026-12-07T19:00:00Z");

function harness() {
  const rows = [];
  const leadRows = [];
  const inboundRows = [];
  let pendingTakeover = false;
  class Clock extends Date {
    constructor(...args) { super(...(args.length ? args : [NOW])); }
    static now() { return NOW; }
  }
  const sheet = {
    getLastRow: () => rows.length + 1,
    getRange: (_row, _col, count) => ({ getValues: () => rows.slice(0, count) }),
    appendRow: (row) => rows.push(row),
  };
  const context = {
    Date: Clock,
    JSON,
    Number,
    String,
    normalizePhone_: (value) => String(value).replace(/\D/g, "").replace(/^1(?=\d{10}$)/, ""),
    normalizeWhitespace_: (value) => value.trim().replace(/\s+/g, " "),
    normalizePendingSmsInboundText_: (value) => String(value || "").trim().toLowerCase(),
    getSmsSpreadsheet_: () => ({ getSheetByName: (name) => name === "sms_pending_sends" ? sheet :
      name === "sms_inbound_queue" ? {
        getLastRow: () => inboundRows.length + 1,
        getRange: (_row, _col, count) => ({ getValues: () => inboundRows.slice(0, count) }),
      } : null }),
    LockService: { getScriptLock: () => ({ tryLock: () => true, releaseLock: () => {} }) },
    Utilities: { getUuid: () => "generated-id" },
    getSheet_: () => ({}),
    getSheetData_: () => leadRows,
    hasPendingSmsTakeoverV11_: () => pendingTakeover,
    HEADERS: {
      phone: "phone",
      human_override: "human_override",
      handoff_flag: "handoff_flag",
      ai_state: "ai_state",
      history_json: "history_json",
      conversation_summary: "conversation_summary",
      mailshake_status: "mailshake_status",
      followup_text_sent: "followup_text_sent",
      last_message_id: "last_message_id",
      last_inbound_text: "last_inbound_text",
    },
  };
  vm.createContext(context);
  // Keep the real dependency graph instead of stale slices of selected functions.
  vm.runInContext(source, context, { filename: "sms_outbox.js" });
  context.installSmsOutboxTriggers_ = () => {};
  context.ensureSmsSheetHeaders_ = () => {};
  context.noteSmsStorageWriteV37_ = () => {};
  return { context, rows, leadRows, inboundRows,
    setPendingTakeover: value => { pendingTakeover = value; } };
}

const identity = {
  crm_prospect_id: "e1f3e796-ff41-4c8c-8991-da6ca179d988",
  phone: "14057723242",
  message: "Approved follow-up",
  message_id: "crm-followup-0123456789abcdef01234567",
  request_id: "render-crm-followup-0123456789abcdef01234567",
};

test("CRM-only approved text enters the existing Tasker outbox and dedupes", () => {
  const { context, rows } = harness();
  const first = context.enqueueFollowupSmsV13_(identity, "webhook-id");
  assert.equal(first.status, "queued");
  assert.equal(rows.length, 1);
  assert.equal(rows[0][17], 0);
  assert.match(rows[0][6], /^__crm_followup__:/);
  assert.equal(context.getPendingSmsStaleReason_(rows[0]), "");

  const duplicate = context.enqueueFollowupSmsV13_(identity, "another-webhook-id");
  assert.equal(duplicate.duplicate, true);
  assert.equal(rows.length, 1);

  rows[0][1] = "sent";
  rows[0][14] = new Date(NOW);
  assert.equal(context.getCrmFollowupSmsStatusV18_({ request_id: identity.request_id }).status, "sent");
});

test("CRM-only outbox stops uncertain duplicates and expired sends", () => {
  const { context, rows } = harness();
  context.enqueueFollowupSmsV13_(identity, "webhook-id");
  rows[0][1] = "uncertain";
  const duplicate = context.enqueueFollowupSmsV13_(identity, "another-webhook-id");
  assert.equal(duplicate.ok, false);
  assert.equal(rows.length, 1);

  rows[0][0] = new Date(NOW - 31 * 60 * 1000);
  assert.equal(context.getPendingSmsStaleReason_(rows[0]), "CRM follow-up expired before handset send");
});

test("owner-approved sheet follow-up is not mistaken for the scheduled follow-up", () => {
  const { context, rows, leadRows } = harness();
  const requestId = "render-followup-5890-e8df1acc217bc4f4";
  const queued = context.enqueueFollowupSmsV13_({
    row: 5890,
    phone: "4057723241",
    message: "Owner-approved package follow-up",
    message_id: "followup-5890-e8df1acc217bc4f4",
    request_id: requestId,
  }, "webhook-id");
  assert.equal(queued.status, "queued");
  leadRows.push({ row: 5890, obj: {
    phone: "4057723241",
    mailshake_status: "N",
    followup_text_sent: "x",
  } });
  assert.equal(context.getPendingSmsStaleReason_(rows[0]), "");
  rows[0][1] = "sent";
  rows[0][14] = new Date("2026-09-30T18:39:12Z");
  assert.equal(context.getCrmFollowupSmsStatusV18_({ request_id: requestId }).status, "sent");

  rows[0][2] = "scheduler-followup-5890-e8df1acc217bc4f4";
  assert.equal(context.getPendingSmsStaleReason_(rows[0]), "Scheduled follow-up already recorded");
});

function sheetFollowup() {
  const h = harness();
  h.context.enqueueFollowupSmsV13_({
    row: 5890, phone: "4057723241", message: "Owner-approved package follow-up",
    message_id: "followup-5890-e8df1acc217bc4f4",
    request_id: "render-followup-5890-e8df1acc217bc4f4",
  }, "webhook-id");
  const lead = { phone: "4057723241", mailshake_status: "N" };
  h.leadRows.push({ row: 5890, obj: lead });
  return { ...h, lead };
}

test("the full module supplies the real reaction suffix dependency", () => {
  const { context } = harness();
  assert.equal(context.extractSmsReactionSuffix_(
    "Loved Great memories with my friends! to Great memories with my friends! How do you collect payment?"
  ), "How do you collect payment?");
  assert.equal(context.extractSmsReactionSuffix_("How do you collect payment?"), "");
});

test("opt-out suppression still blocks an owner-approved follow-up", () => {
  const h = sheetFollowup();
  h.lead.mailshake_status = "R";
  assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "CRM lead is suppressed from outreach");
  assert.equal(h.rows[0][1], "queued");
  assert.equal(h.rows[0][9], 0);
});

for (const [field, value] of [["human_override", true], ["handoff_flag", true], ["ai_state", "handoff"]]) {
  test(`${field} still blocks an owner-approved follow-up`, () => {
    const h = sheetFollowup(); h.lead[field] = value;
    assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "Human takeover is active");
    assert.equal(h.rows[0][1], "queued");
    assert.equal(h.rows[0][9], 0);
  });
}

test("a pending takeover control retains precedence before CRM lookup", () => {
  const h = sheetFollowup(); h.setPendingTakeover(true);
  assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "Manual takeover is pending");
});

for (const message of ["STOP", "A newer substantive question"]) {
  test(`a newer inbound ${message} blocks the original CRM-only request`, () => {
    const h = harness();
    h.context.enqueueFollowupSmsV13_(identity, "webhook-id");
    h.inboundRows.push(Object.assign(Array(8).fill(""), {
      5: identity.phone, 6: message, 7: new Date(NOW + 1000),
    }));
    assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "A newer inbound text exists for the CRM prospect");
  });
}

test("a newer inbound reply also blocks the original sheet-backed owner request", () => {
  const h = sheetFollowup();
  h.inboundRows.push(Object.assign(Array(8).fill(""), {
    5: h.lead.phone, 6: "Already handled", 7: new Date(NOW + 1000),
  }));
  assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "A newer inbound text exists for the owner-approved follow-up");
});

test("recorded conversation history still blocks a scheduled follow-up", () => {
  const h = sheetFollowup();
  h.rows[0][2] = "scheduler-followup-5890-e8df1acc217bc4f4";
  h.lead.history_json = JSON.stringify([{ role: "agent", text: "Already answered" }]);
  assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "A recorded conversation already exists");
});

test("a CRM-only phone that now has a Sheet owner requires review", () => {
  const h = harness();
  h.context.enqueueFollowupSmsV13_(identity, "webhook-id");
  h.leadRows.push({ row: 20, obj: { phone: identity.phone } });
  assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "CRM-only phone also has a spreadsheet row; review before sending");
});

for (const status of ["receipt_pending", "uncertain", "failed", "superseded"]) {
  test(`a ${status} CRM attempt is not replaced or reopened`, () => {
    const h = harness(); h.context.enqueueFollowupSmsV13_(identity, "webhook-id");
    h.rows[0][1] = status;
    const before = JSON.stringify(h.rows);
    const duplicate = h.context.enqueueFollowupSmsV13_(identity, "another-webhook-id");
    assert.equal(duplicate.ok, false);
    assert.equal(duplicate.duplicate, true);
    assert.equal(duplicate.status, status);
    assert.equal(JSON.stringify(h.rows), before);
  });
}

test("source-muted contacts never enter the outbox", () => {
  const h = harness();
  const blocked = h.context.enqueueFollowupSmsV13_({ ...identity, phone: "4045393880" }, "webhook-id");
  assert.equal(blocked.suppressed, true);
  assert.equal(blocked.queued, false);
  assert.equal(h.rows.length, 0);
});

test("a changed CRM phone in frozen metadata fails identity verification", () => {
  const h = harness(); h.context.enqueueFollowupSmsV13_(identity, "webhook-id");
  const metadata = JSON.parse(h.rows[0][6].replace("__crm_followup__:", ""));
  metadata.phone = "2125550100";
  h.rows[0][6] = "__crm_followup__:" + JSON.stringify(metadata);
  assert.equal(h.context.getPendingSmsStaleReason_(h.rows[0]), "CRM follow-up identity is invalid");
});
