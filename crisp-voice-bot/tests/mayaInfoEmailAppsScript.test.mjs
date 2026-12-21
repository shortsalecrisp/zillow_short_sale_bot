import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import test from "node:test";
import vm from "node:vm";
import { patchMayaInfoEntrypoints } from "../apps-script/prepare-maya-info-email-approval.mjs";

const sourceOverride = process.env.MAYA_APPROVAL_SOURCE;
const script = readFileSync(sourceOverride ||
  new URL("../apps-script/maya-info-email-approval.js", import.meta.url), "utf8");
const uuid = "9b167539-bb96-4dc0-9ad2-3f26ece65bb5";
const heldStart = 1797840000;
const postFixture = `function doPost(e) {
  var payload = parseUnifiedJsonPost_(e);
  var action = payload && payload.action ? String(payload.action).toLowerCase() : "";
  return handleUnifiedSmsPost_(e);
}`;
const smsFixture = `function doGet(e) {
  const params = e && e.parameter ? e.parameter : {};
  const action = String(params.action || "").toLowerCase();
    if (action === "approve_info_email") {
      return htmlOutput_(approvePendingInfoEmail_(params.id));
    }
  return "unrelated GET";
}`;

function fixture(state = {}) {
  const properties = state.properties ?? new Map([
    ["MAYA_INFO_APPROVAL_START_AT", new Date(heldStart * 1000).toISOString()],
    ["INFO_EMAIL_APPROVAL_TO", "owner@example.invalid"],
  ]);
  const mail = state.mail ?? [];
  const sends = state.sends ?? [];
  const headers = ["phone", "email", "listing_address", "agent_name", "last_name", "city", "state", "zip",
    "human_override", "mailshake_status", "response_status", "last_inbound_text"];
  const row = ["2175550101", "sheet@example.invalid", "2 Fictional Street", "Morgan", "Example", "Example", "IL", "00000", "", "", "", ""];
  const options = { busy: false, notifyThrows: false, sendThrows: false, sheetThrows: false };
  let lockHeld = false;
  const props = {
    getProperty: key => properties.get(key) ?? null,
    setProperty(key, value) { assert(lockHeld); properties.set(key, value); },
    setProperties(values) { assert(lockHeld); for (const [k, v] of Object.entries(values)) properties.set(k, v); },
  };
  const legacy = [];
  const context = vm.createContext({
    PropertiesService: { getScriptProperties: () => props },
    LockService: { getScriptLock: () => ({
      tryLock() { if (options.busy || lockHeld) return false; lockHeld = true; return true; },
      releaseLock() { assert(lockHeld); lockHeld = false; },
    }) },
    SpreadsheetApp: {
      getActiveSpreadsheet: () => null,
      openById() {
        if (options.sheetThrows) throw Error("fictional sheet unavailable");
        return { getSheetByName: name => name === "ShortSaleLeads" ? {
          getLastRow: () => 29, getLastColumn: () => headers.length,
          getRange: (rowNumber, col, height) => {
            assert.equal(col, 1);
            assert.equal(height, 1);
            assert.ok([1, 23].includes(rowNumber));
            return { getValues: () => [rowNumber === 1 ? headers : row] };
          },
        } : null };
      },
    },
    MailApp: { sendEmail(message) {
      assert(lockHeld);
      assert.equal(message.to, "owner@example.invalid");
      mail.push(message);
      if (options.notifyThrows && message.subject.startsWith("APPROVE")) throw Error("fictional notification timeout");
    } },
    Utilities: { DigestAlgorithm: { SHA_256: "sha256" }, computeDigest: (digest, input) => [...createHash(digest).update(input).digest()],
      getUuid: () => uuid },
    ScriptApp: { getService: () => ({ getUrl: () => "https://script.google.com/macros/s/test/exec" }) },
    HtmlService: { createHtmlOutput: html => html },
    HEADERS: Object.fromEntries(headers.map(name => [name, name])),
    normalizePhone_: value => String(value ?? "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, ""),
    normalizeEmailAddress_: value => String(value ?? "").trim().toLowerCase(),
    isValidEmailAddress_: value => /^[^ @]+@[^ @]+\.[^ @]+$/.test(value),
    getCanonicalFirstName_: value => value.agent_name,
    getHandoffDisplayName_: value => value.agent_name,
    getStreetNameForInfoEmail_: value => value,
    buildAgentInfoEmailSubject_: value => "Info for " + value.listing_address,
    buildAgentInfoEmailBody_: value => "Fake approved template for " + value.first_name,
    escapeHtmlForApprovalPage_: value => value.replaceAll("<", "&lt;"),
    validateVoiceBotQueueRefillPayload_: payload => { if (payload.token !== "fictional-voice-token") throw Error("unauthorized"); },
    validateToken_: token => { if (token !== "fictional-sms-token") throw Error("unauthorized"); },
    jsonOutput_: value => JSON.stringify(value),
    htmlOutput_: value => value,
    parseUnifiedJsonPost_: event => event.postData ? JSON.parse(event.postData.contents) : null,
    handleUnifiedSmsPost_: event => { legacy.push(event); return JSON.stringify({ legacy: true }); },
    approvePendingInfoEmail_: id => ({ legacy: id }),
    sendAgentInfoEmailViaBackend_: payload => {
      assert(lockHeld);
      assert.equal(payload.to, "confirmed@example.invalid");
      sends.push(payload);
      if (options.sendThrows) throw Error("fictional acceptance timeout");
      return { ok: true, accepted: [payload.to], rejected: [], messageId: "fictional-receipt" };
    },
    console: { error() {} },
  });
  const { post, sms } = patchMayaInfoEntrypoints(postFixture, smsFixture);
  vm.runInContext([script, post, sms].join("\n"), context);
  function request(overrides = {}) {
    const body = { action: "request_maya_info_email_approval_v1", token: "fictional-voice-token",
      row: 23, phone: "+12175550101", email: "confirmed@example.invalid", conversation_id: "conv_fictional",
      provider_started_at_unix: heldStart + 1, approval_webapp_url: "https://script.google.com/macros/s/test/exec",
      conversation_summary: "Fictional request", ...overrides };
    return JSON.parse(context.doPost({ postData: { contents: JSON.stringify(body) } }));
  }
  function review(id = uuid) { return context.doGet({ parameter: { action: "review_maya_info_email_v1", id } }); }
  function confirm(id = uuid) { return context.doPost({ parameter: { action: "confirm_maya_info_email_v1", id } }); }
  return { request, review, confirm, context, mail, sends, row, options, properties, legacy };
}

test("fictional retry across processes reuses one pending approval, review GET never sends, and confirmed POST sends once", () => {
  const initial = fixture();
  const a = initial.request();
  assert.equal(a.approval_state, "pending");
  assert.equal(a.approval_id, uuid);
  const restart = fixture(initial);
  assert.deepEqual(restart.request({ conversation_summary: "Retry with different transcript" }), a);
  assert.equal(restart.mail.length, 1);
  assert.equal(restart.sends.length, 0);
  assert.match(restart.review(), /confirmed@example\.invalid/);
  assert.match(restart.review(), /method="post"/);
  assert.equal(restart.context.doGet({ parameter: { action: "confirm_maya_info_email_v1", id: uuid } }), "unrelated GET");
  assert.equal(restart.sends.length, 0);
  assert.equal(restart.confirm().ok, true);
  assert.equal(fixture(initial).confirm().ok, true);
  assert.equal(restart.request().approval_state, "sent");
  assert.equal(restart.sends.length, 1);
  assert.equal(restart.mail.length, 1);
});

test("authentication, activation boundary, first failed sheet condition, and legacy routing remain separate", () => {
  const x = fixture();
  assert.equal(x.request({ token: "invalid" }).code, "unauthorized");
  assert.equal(x.request({ provider_started_at_unix: heldStart - 1 }).code, "outside_approval_boundary");
  assert.equal(x.request({ provider_started_at_unix: undefined }).code, "outside_approval_boundary");
  assert.equal(x.request({ action: "incoming_sms" }).legacy, true);
  assert.equal(x.context.doGet({ parameter: { action: "approve_info_email", id: uuid } }).legacy, uuid);
  assert.equal(x.mail.length, 0);
  x.options.busy = true;
  assert.equal(x.request().code, "busy");
  assert.equal(x.mail.length, 0);
  x.options.busy = false;
  assert.equal(x.request({ token: "fictional-sms-token" }).ok, true);
  const y = fixture();
  y.options.sheetThrows = true;
  assert.equal(y.request().code, "prepare_failed");
  assert.equal(fixture(y).request().ok, false);
  assert.equal(y.mail.length, 1);
  assert.match(y.mail[0].subject, /^ACTION REQUIRED/);
  assert.equal(y.sends.length, 0);
});

test("ambiguous owner notification and failed dispatch are never retried; one terminal alert each", () => {
  const ownerFailure = fixture();
  ownerFailure.options.notifyThrows = true;
  assert.equal(ownerFailure.request().ok, false);
  assert.equal(fixture(ownerFailure).request().ok, false);
  assert.equal(ownerFailure.confirm().ok, false);
  assert.equal(ownerFailure.mail.length, 2);
  assert.equal(ownerFailure.mail.filter(mail => mail.subject.startsWith("ACTION REQUIRED")).length, 1);
  assert.equal(ownerFailure.sends.length, 0);
  const dispatchFailure = fixture();
  assert.equal(dispatchFailure.request().ok, true);
  dispatchFailure.options.sendThrows = true;
  assert.equal(dispatchFailure.confirm().ok, false);
  assert.equal(fixture(dispatchFailure).confirm().ok, false);
  assert.equal(dispatchFailure.request().ok, false);
  assert.equal(dispatchFailure.sends.length, 1);
  assert.equal(dispatchFailure.mail.filter(mail => mail.subject.startsWith("ACTION REQUIRED")).length, 1);
});

test("changed recipient or listing blocks a pending approval without a second approval or any dispatch", () => {
  const recipient = fixture();
  assert.equal(recipient.request().ok, true);
  assert.equal(recipient.request({ email: "changed@example.invalid" }).code, "recipient_changed");
  assert.equal(recipient.confirm().ok, false);
  assert.equal(recipient.mail.length, 2);
  assert.equal(recipient.sends.length, 0);
  const listing = fixture();
  assert.equal(listing.request().ok, true);
  listing.row[2] = "Changed address";
  assert.equal(listing.confirm().ok, false);
  assert.equal(listing.confirm().ok, false);
  assert.equal(listing.mail.length, 2);
  assert.equal(listing.sends.length, 0);
  for (const [index, changed] of [[8, "TRUE"], [9, "R"], [11, "Do not email me"]]) {
    const stopped = fixture();
    assert.equal(stopped.request().ok, true);
    stopped.row[index] = changed;
    assert.equal(stopped.confirm().ok, false);
    assert.equal(stopped.sends.length, 0);
  }
});

test("exact active v278 code has the failing web-app workbook lookup and accepts both scoped additions", {
  skip: !process.env.MAYA_V278_SOURCE,
}, () => {
  const dir = process.env.MAYA_V278_SOURCE;
  const post = readFileSync(join(dir, "zz_unified_post.js"), "utf8");
  const sms = readFileSync(join(dir, "sms_chatbot.js"), "utf8");
  const activeWorkbook = sms.match(/function getSmsSpreadsheet_\(\) \{[\s\S]+?\n\}/)?.[0];
  assert.ok(activeWorkbook);
  const context = vm.createContext({ SpreadsheetApp: { getActiveSpreadsheet: () => null } });
  vm.runInContext(activeWorkbook, context);
  assert.throws(() => context.getSmsSpreadsheet_(), /Spreadsheet not available/);
  const candidate = patchMayaInfoEntrypoints(post, sms);
  new vm.Script([candidate.post, candidate.sms, script].join("\n"));
});
