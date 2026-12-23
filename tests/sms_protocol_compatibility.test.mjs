import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import test from "node:test";

const root = path.join(import.meta.dirname, "..");
const frozen = JSON.parse(fs.readFileSync(path.join(import.meta.dirname, "fixtures/sms_tasker_protocol_v370.json"), "utf8"));
// The owner-approved holiday gate may only insert these reviewed no-send checks.
// Hash the remaining original function body so every other protocol byte stays frozen.
const holidayInsertions = {
  isUnifiedSmsAction_: ["    owner_holiday_policy: true,\n    apply_owner_holiday_policy: true,\n",
    "    owner_christmas_sms_policy: true,\n    apply_owner_christmas_sms_policy: true,\n"],
  handleUnifiedSmsPost_: [
    '    if (action === "owner_holiday_policy") return jsonOutput_({ ok: true, read_only: true, policy: getOwnerThanksgivingPolicyV38_() });\n' +
    '    if (action === "apply_owner_holiday_policy") return jsonOutput_(applyOwnerThanksgivingPolicyV38_(body));\n',
    '    if (action === "owner_christmas_sms_policy") return jsonOutput_({ ok: true, read_only: true, policy: getOwnerChristmasSmsPolicyV40_() });\n' +
    '    if (action === "apply_owner_christmas_sms_policy") return jsonOutput_(applyOwnerChristmasSmsPolicyV40_(body));\n'
  ],
  claimPendingSmsSendOnceV36_: [
    '      var activeHoliday = scheduledSmsHolidayPendingDecisionV40_(rows[activeIndex], new Date(now));\n' +
    '      if (activeHoliday) {\n' +
    '        rows[activeIndex] = deferThanksgivingFollowupV38_(sheet, activeIndex + 2, rows[activeIndex], activeHoliday);\n' +
    '        continue;\n      }\n',
    '      var followupHoliday = scheduledSmsHolidayPendingDecisionV40_(rows[i], new Date(now));\n' +
    '      if (followupHoliday) {\n' +
    '        rows[i] = deferThanksgivingFollowupV38_(sheet, sheetRow, rows[i], followupHoliday);\n' +
    '        retryableFeaturePending = true;\n        continue;\n      }\n'
  ],
  markPendingSmsSendStartedV10_: [
    '  var holiday = scheduledSmsHolidayPendingDecisionV40_(match.values, new Date());\n' +
    '  if (holiday) {\n' +
    '    if (String(match.values[1]) === "send_started" || match.values[13]) return {\n' +
    '      ok: false, should_send: false, retryable: false, status: String(match.values[1]),\n' +
    '      reason: "Prior send authorization needs reconciliation; Thanksgiving hold never authorizes a resend"\n' +
    '    };\n' +
    '    deferThanksgivingFollowupV38_(match.sheet, match.row, match.values, holiday);\n' +
    '    return { ok: false, should_send: false, retryable: true, status: "queued", reason: holiday.reason,\n' +
    '      retry_after_seconds: Math.max(60, Math.ceil((holiday.not_before.getTime() - Date.now()) / 1000)) };\n' +
    '  }\n'
  ]
};

// Preserve the historical fixture hashes. Normalize ONLY these exact approved
// deltas, so an unrelated change to any original guard still fails the hash.
const approvedReplacements = {
  // Only the new review text's additional no-send guard and its audit field.
  // The other guards, decisions and the historical hash stay unchanged.
  checkVideoFollowupEligibilityV19_: [{
    current:
      '    var copy = normalizeWhitespace_(String(body.reply_text || body.message || ""));\n' +
      '    var reviewMismatch = isLenderReviewText_(copy) && !matchesCurrentLenderReviewText_(row, metadata, copy);\n' +
      '    if (reviewMismatch) reason = "Review follow-up name, street or message changed";\n',
    historical: '',
  }, {
    current: '        review_text_changed: reviewMismatch,\n',
    historical: '',
  }],
  // Receipt acknowledgement repair, bbe2b431 / Apps 391.
  handleUnifiedSmsPost_: [{
    current:
      '      // The phone must retain the original receipt unless both its applicable\n' +
      '      // CRM write and the matching outbox commit succeeded. In particular, a\n' +
      '      // successful I/X write does not make an unsuccessful outbox commit OK.\n' +
      '      if (!replySentResult || replySentResult.ok !== true) return jsonOutput_({\n' +
      '        ok: false,\n        retryable: true,\n' +
      '        code: "SMS_RECEIPT_CRM_WRITE_UNCONFIRMED",\n' +
      '        reason: "Retry the original receipt only; do not resend the SMS"\n' +
      '      });\n' +
      '      var completedReceipt = markPendingSmsSendComplete_(canonicalReceiptBody);\n' +
      '      if (!completedReceipt || completedReceipt.ok !== true || completedReceipt.status !== "sent") {\n' +
      '        return jsonOutput_({\n' +
      '          ok: false,\n          retryable: true,\n' +
      '          code: "SMS_RECEIPT_OUTBOX_WRITE_UNCONFIRMED",\n' +
      '          reason: "Retry the original receipt only; do not resend the SMS"\n' +
      '        });\n      }\n',
    historical:
      '      if (typeof markPendingSmsSendComplete_ === "function") {\n' +
      '        var completedReceipt = markPendingSmsSendComplete_(canonicalReceiptBody);\n' +
      '        if (receiptCorrelation.send_kind === "crm_followup" && !completedReceipt.ok) {\n' +
      '          throw new Error(completedReceipt.reason || "Could not confirm the handset send receipt");\n' +
      '        }\n      }\n',
  }],
  // New-lease inbound-answer priority only, ec5d44c0 / Apps 392.
  claimPendingSmsSendOnceV36_: [{
    current:
      '    // Existing active leases above retain precedence. New inbound answers do\n' +
      '    // not wait behind a bulk outreach batch; every existing guard still runs.\n' +
      '    var claimOrder = pendingSmsClaimOrderV39_(rows);\n' +
      '    for (var claimPosition = 0; claimPosition < claimOrder.length; claimPosition++) {\n' +
      '      var i = claimOrder[claimPosition];\n',
    historical: '    for (var i = 0; i < rows.length; i++) {\n',
  }],
};

function reviewedBody(name, body) {
  for (const insertion of holidayInsertions[name] || []) {
    assert.equal(body.split(insertion).length, 2, `${name}: exact holiday guard must occur once`);
    body = body.replace(insertion, "");
  }
  for (const replacement of approvedReplacements[name] || []) {
    assert.equal(body.split(replacement.current).length, 2, `${name}: exact approved delta must occur once`);
    body = body.replace(replacement.current, replacement.historical);
  }
  return body;
}

for (const [file, names] of Object.entries(frozen.functions)) {
  const after = fs.readFileSync(path.join(root, file), "utf8");
  for (const [name, expected] of Object.entries(names)) test(`Tasker and safety contract remains byte-identical: ${name}`, () => {
    const pattern = new RegExp(`^function ${name}\\([\\s\\S]*?^}`, "m");
    assert.ok(after.match(pattern));
    const body = reviewedBody(name, after.match(pattern)[0]);
    assert.equal(createHash("sha256").update(body).digest("hex"), expected);
  });
}

for (const [name, replacements] of Object.entries(approvedReplacements)) {
  test(`compatibility normalization rejects an edited approved delta: ${name}`, () => {
    const file = Object.keys(frozen.functions).find(file => name in frozen.functions[file]);
    const source = fs.readFileSync(path.join(root, file), "utf8");
    const body = source.match(new RegExp(`^function ${name}\\([\\s\\S]*?^}`, "m"))[0];
    const current = replacements[0].current;
    assert.ok(body.includes(current));
    const changed = body.replace(current, current.replace(/\S/, "X"));
    assert.throws(() => reviewedBody(name, changed),
      { name: "AssertionError", message: /exact approved delta must occur once/ });
  });
}

test("compatibility normalization still detects an unrelated claim safety change", () => {
  const name = "claimPendingSmsSendOnceV36_";
  const source = fs.readFileSync(path.join(root, "apps_script/sms_outbox.js"), "utf8");
  const body = source.match(new RegExp(`^function ${name}\\([\\s\\S]*?^}`, "m"))[0];
  const changed = body.replace('if (phone.length !== 10 || !String(rows[i][5] || "").trim())',
    'if (phone.length !== 9 || !String(rows[i][5] || "").trim())');
  assert.notEqual(changed, body);
  assert.notEqual(createHash("sha256").update(reviewedBody(name, changed)).digest("hex"),
    frozen.functions["apps_script/sms_outbox.js"][name]);
});
