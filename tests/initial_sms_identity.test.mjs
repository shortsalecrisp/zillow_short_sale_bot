import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import vm from "node:vm";

const root = path.join(import.meta.dirname, "..");
const source = fs.readFileSync(path.join(root, "apps_script/sms_outbox.js"), "utf8");
const { template } = JSON.parse(fs.readFileSync(path.join(root, "tests/fixtures/sms_approved_opener.json"), "utf8"));
const initialMessage = (first = "Sherri", address = "4504 Exposition Ave") => template.replace("{first}", first).replace("{address}", address);
const stableId = "10/15/2026 8:01:04";
const phone = "7022185200";
const request = (changes = {}) => ({
  crm_row: 2, phone, stable_id: stableId, message: initialMessage(),
  listing_address: '4504 Exposition Ave',
  message_id: "initial-2-b8d95a8044052af0", request_id: "render-initial-2-b8d95a8044052af0",
  ...changes,
});

function harness(options = {}) {
  let locked = false;
  const events = [];
  const formulas = new Map([["2:28", options.formula ?? '=IF(D2<>"", NOW(), "")\n']]);
  const formats = new Map();
  const displays = new Map();
  const headers = Array.from({ length: 50 }, (_, index) => `column_${index}`);
  Object.assign(headers, { 0: "agent_name", 2: "phone", 28: "human_override", 29: "last_message_id", 30: "last_inbound_text", 31: "handoff_flag", 32: "history_json" });
  const lead = Array(50).fill("");
  Object.assign(lead, { 0: "Sherri", 1: "Simhayoff-Cohen", 2: phone, 3: "sherrilvhomes@cox.net", 4: "4504 Exposition Ave", 5: "Las Vegas", 6: "NV", 10: "N", 27: "10/15/2026 8:01:14" });
  const leads = makeSheet([headers, lead], true);
  const outbox = makeSheet([Array(19).fill("")]);
  const inbound = makeSheet([Array(8).fill("")]);
  const sheets = { sms_pending_sends: outbox, sms_inbound_queue: inbound };
  function makeSheet(data, crm = false) {
    return {
      data,
      getLastRow: () => data.length,
      getDataRange: () => ({
        getValues: () => data.map((row) => row.slice()),
        getDisplayValues: () => data.map((row) => row.map(String)),
      }),
      appendRow: (row) => { events.push({ type: "append", locked }); data.push(row.slice()); },
      getRange: (row, column, height = 1, width = 1) => {
        const key = `${row}:${column}`;
        const range = {
          getValue: () => data[row - 1]?.[column - 1] ?? "",
          getValues: () => Array.from({ length: height }, (_, r) => Array.from({ length: width }, (_, c) => data[row + r - 1]?.[column + c - 1] ?? "")),
          getDisplayValue: () => options.failedReadback && formats.has(key) ? "10/15/2026" : displays.get(key) ?? String(data[row - 1]?.[column - 1] ?? ""),
          getDisplayValues: () => range.getValues().map((values, r) => values.map((value, c) => displays.get(`${row + r}:${column + c}`) ?? String(value))),
          getFormula: () => {
            if (options.race && events.filter((event) => event.type === "formula_read").length === 1) data[1][2] = "7022185999";
            events.push({ type: "formula_read" });
            return crm ? formulas.get(key) || "" : "";
          },
          setNumberFormat: (value) => { events.push({ type: "format", locked, row, column }); formats.set(key, value); return range; },
          setValue: (value) => {
            events.push({ type: "value", locked, row, column, value });
            data[row - 1][column - 1] = value;
            displays.delete(key);
            if (!options.formulaPersists) formulas.delete(key);
            return range;
          },
        };
        return range;
      },
    };
  }
  const fixtureNow = Date.parse(options.now ?? "2026-10-15T19:00:00Z");
  class FixtureDate extends Date {
    constructor(...args) { super(...(args.length ? args : [fixtureNow])); }
    static now() { return fixtureNow; }
  }
  const context = {
    Date: FixtureDate, JSON, String, Number, Object, Array, Math, isFinite,
    normalizePhone_: (value) => String(value ?? "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, ""),
    normalizeWhitespace_: (value) => String(value ?? "").trim().replace(/\s+/g, " "),
    getSheet_: () => leads,
    getSmsSpreadsheet_: () => ({ getSheetByName: (name) => sheets[name] ?? null, getSpreadsheetTimeZone: () => "America/New_York" }),
    ensureSmsSheetHeaders_: () => {}, installSmsOutboxTriggers_: () => {},
    hasPendingSmsTakeoverV11_: () => Boolean(options.takeover),
    LockService: { getScriptLock: () => ({ tryLock: () => { locked = true; return true; }, releaseLock: () => { locked = false; } }) },
    Utilities: {
      getUuid: () => "fixture-uuid",
      Charset: { UTF_8: "UTF-8" },
      DigestAlgorithm: { SHA_256: "sha256" },
      computeDigest: (algorithm, text) => Array.from(new Int8Array(createHash(algorithm).update(text).digest())),
    },
    extractSmsReactionSuffix_: () => "",
    getSheetData_: sheet => sheet.data.slice(1).map((data, idx) => ({
      row: idx + 2, obj: Object.fromEntries(headers.map((header, col) => [header, data[col]])),
    })),
    HEADERS: { phone: "phone", human_override: "human_override", last_message_id: "last_message_id", last_inbound_text: "last_inbound_text", handoff_flag: "handoff_flag", history_json: "history_json" },
  };
  vm.createContext(context);
  vm.runInContext(source, context);
  context.installSmsOutboxTriggers_ = () => {};
  context.ensureSmsSheetHeaders_ = () => {};
  context.hasPendingSmsTakeoverV11_ = () => Boolean(options.takeover);
  return { context, leads, outbox, inbound, events, formulas, formats, displays, enqueue: (body = request()) => context.enqueueInitialSmsV13_(body) };
}

function deniedWithoutWrites(h, body) {
  const result = h.enqueue(body);
  assert.equal(result.ok, false);
  assert.equal(result.queued, false);
  assert.equal(h.outbox.data.length, 1);
  assert.equal(h.events.some((event) => ["value", "format", "append"].includes(event.type)), false);
  return result;
}

test("freeze only the volatile identity as a literal under lock before initial enqueue", () => {
  const h = harness();
  const result = h.enqueue();
  assert.equal(result.queued, true);
  assert.equal(h.leads.data[1][27], stableId);
  assert.equal(h.formulas.has("2:28"), false);
  assert.equal(h.formats.get("2:28"), "@");
  const writes = h.events.filter((event) => ["format", "value", "append"].includes(event.type));
  assert.deepEqual(writes.map((event) => event.type), ["format", "value", "append"]);
  assert.ok(writes.every((event) => event.locked));
  assert.ok(writes.filter((event) => event.type !== "append").every((event) => event.row === 2 && event.column === 28));
  assert.deepEqual(JSON.parse(h.outbox.data[1][6].split(":").slice(1).join(":")), {
    crm_row: 2,
    stable_id: stableId,
    mark_codex_verified: true,
    listing_address: '4504 Exposition Ave',
    recipient_time_zone: "America/Los_Angeles",
  });
});

test("ordinary immutable IDs retain existing initial-enqueue behavior", () => {
  const h = harness({ formula: "" });
  h.leads.data[1][27] = "7082003";
  assert.equal(h.enqueue(request({ stable_id: "7082003", message: "Owner-approved custom message" })).queued, true);
  assert.equal(h.events.some((event) => event.type === "value" || event.type === "format"), false);
});

test("matching queued or sent replay does not mutate AB or append another initial", () => {
  for (const status of ["queued", "claimed", "send_started", "sent"]) {
    const h = harness();
    const existing = Array(19).fill("");
    Object.assign(existing, { 1: status, 2: request().request_id, 3: request().message_id, 4: phone });
    h.outbox.data.push(existing);
    assert.equal(h.enqueue().duplicate, true);
    assert.equal(h.outbox.data.length, 2);
    assert.equal(h.events.some((event) => event.type === "value" || event.type === "format"), false);
  }
});

test("volatile identity requires exact new opener and internally bound current property", () => {
  for (const message of [initialMessage("Anthony"), initialMessage() + " Extra", "Hey Sherri, 4504 Exposition Ave", initialMessage().replace("completely free", "not free")]) {
    deniedWithoutWrites(harness(), request({ message }));
  }
  for (const listing_address of [undefined, '', '15 Washington Way']) deniedWithoutWrites(harness(), request({ listing_address }));
  deniedWithoutWrites(harness(), request({ phone: "7023261282" }));
});

test('legacy approved opener remains valid without the new internal property field', () => {
  const message = "Hey Sherri, this is Yoni Kutler with Crisp Short Sales. I saw 4504 Exposition Ave listed as a short sale. I can take the lender paperwork, calls, and follow-up off your plate. There's no service fee to you or the seller; my fee is buyer-paid at closing. Are you handling the lender side yourself, or do you already have help?";
  assert.equal(harness().enqueue(request({message, listing_address: undefined})).queued, true);
});

test('earlier approved address-free copy remains valid with its frozen internal property', () => {
  const message = initialMessage().replace(' reaching out about the listing on 4504 Exposition Ave', '');
  assert.equal(harness().enqueue(request({message})).queued, true);
  deniedWithoutWrites(harness(), request({message, listing_address: 'Wrong Property'}));
});

test("unknown, cross-row and blank-identity formulas are not silently frozen", () => {
  for (const formula of ['=IF(D3<>"", NOW(), "")', "=TODAY()", '=IF(D2<>"", NOW()+1, "")', '=IF(D2<>"", RAND(), "")', '=IF(D2<>" ", NOW(), " ")']) deniedWithoutWrites(harness({ formula }));
  for (const id of ["", "=NOW()", "@other", "first\nsecond", "arbitrary-id"]) deniedWithoutWrites(harness(), request({ stable_id: id }));
  deniedWithoutWrites(harness(), request({ message_id: "initial-other", request_id: "unrelated" }));
});

test("the recognized same-row formula permits only harmless case, whitespace and absolute references", () => {
  const h = harness({ formula: ' = if ( $D$2 <> "" , now ( ) , "" )\n' });
  assert.equal(h.enqueue().queued, true);
  assert.equal(h.leads.data[1][27], stableId);
  assert.equal(h.formulas.has("2:28"), false);
});

test("same-phone or same-ID ambiguity elsewhere in the sheet prevents a freeze", () => {
  for (const changes of [{ 2: phone, 27: "other" }, { 2: "7023261282", 27: stableId }]) {
    const h = harness();
    h.leads.data.push(Object.assign(Array(50).fill(""), changes));
    deniedWithoutWrites(h);
  }
});

test("native NOW Date values become literals and display-only ID collisions still hold", () => {
  const h = harness();
  h.leads.data[1][27] = new Date("2026-10-15T12:01:14.000Z");
  h.displays.set("2:28", "10/15/2026 8:01:14");
  assert.equal(h.enqueue().queued, true);
  assert.equal(typeof h.leads.data[1][27], "string");
  assert.equal(h.leads.data[1][27], stableId);
  const collision = harness();
  collision.leads.data.push(Object.assign(Array(50).fill(""), { 2: "7023261282", 27: new Date("2026-10-15T12:01:04.000Z") }));
  collision.displays.set("3:28", stableId);
  deniedWithoutWrites(collision);
});

test("any previous same-phone outbox attempt requires reconciliation rather than re-enqueue", () => {
  for (const status of ["queued", "claimed", "send_started", "sent", "uncertain", "failed", "cancelled"]) {
    const h = harness();
    const previous = Array(19).fill("");
    Object.assign(previous, { 1: status, 2: "previous-request", 3: "previous-message", 4: phone });
    h.outbox.data.push(previous);
    const result = h.enqueue();
    assert.equal(result.ok, false, status);
    assert.equal(h.outbox.data.length, 2);
    assert.equal(h.events.some((event) => event.type === "value" || event.type === "format"), false);
  }
});

test("a stable ID already used by another outbox identity is held", () => {
  const h = harness();
  const previous = Array(19).fill("");
  Object.assign(previous, { 1: "sent", 4: "7023261282", 6: '__initial_outreach__:' + JSON.stringify({ crm_row: 9, stable_id: stableId }) });
  h.outbox.data.push(previous);
  assert.equal(h.enqueue().ok, false);
  assert.equal(h.outbox.data.length, 2);
  assert.equal(h.events.some((event) => event.type === "value" || event.type === "format"), false);
});

test("existing contact, inbound, or human takeover evidence prevents volatile-ID normalization", () => {
  for (const column of [7, 8, 9, 11, 12, 13, 14, 22, 23, 29, 30, 32]) {
    const h = harness();
    h.leads.data[1][column] = "existing evidence";
    deniedWithoutWrites(h);
  }
  for (const column of [28, 31]) {
    const h = harness();
    h.leads.data[1][column] = "TRUE";
    deniedWithoutWrites(h);
  }
  for (const status of ["Y", "R", "H", "O", "G"]) {
    const h = harness();
    h.leads.data[1][10] = status;
    deniedWithoutWrites(h);
  }
  const h = harness();
  h.inbound.data.push(["", "", "", "", "", phone, "Hi", new Date()]);
  deniedWithoutWrites(h);
  deniedWithoutWrites(harness({ takeover: true }));
});

test("failed literal readback or surviving formula never queues an initial", () => {
  for (const options of [{ failedReadback: true }, { formulaPersists: true }]) {
    const h = harness(options);
    const result = h.enqueue();
    assert.equal(result.ok, false);
    assert.equal(result.retryable, true);
    assert.equal(h.outbox.data.length, 1);
  }
});

test("a contact changing during identity verification is held without freezing", () => {
  deniedWithoutWrites(harness({ race: true }));
});

test("a retry after a partial freeze still validates exact identity and eligibility", () => {
  const h = harness({ failedReadback: true });
  assert.equal(h.enqueue().ok, false);
  assert.equal(h.formulas.has("2:28"), false);
  assert.equal(h.enqueue().ok, false);
  assert.equal(h.outbox.data.length, 1);
  const changed = harness({ formula: "" });
  changed.leads.data[1][27] = stableId;
  changed.leads.data[1][2] = "7023261282";
  deniedWithoutWrites(changed);
});

test("an already-frozen timestamp ID can enqueue only its matching first attempt", () => {
  const h = harness({ formula: "" });
  h.leads.data[1][27] = stableId;
  assert.equal(h.enqueue().queued, true);
  assert.equal(h.events.some((event) => event.type === "format" || event.type === "value"), false);
});

test("the two historical sent receipts regain exact identity after literal-only CRM reconciliation", () => {
  const cases = [
    { row: 6237, first: "Sherri", address: "4504 Exposition Ave", phone, id: stableId, hash: "b8d95a8044052af0", sent: "2026-10-15T12:02:44.158Z" },
    { row: 6238, first: "Anthony", address: "15 Washington Way", phone: "7023261282", id: "10/15/2026 8:01:14", hash: "5ea884b45c9e7bf8", sent: "2026-10-15T12:03:32.340Z" },
  ];
  for (const item of cases) {
    const h = harness();
    const current = h.leads.data[1];
    Object.assign(current, { 0: item.first, 2: item.phone, 4: item.address, 7: "x", 10: "", 22: "10/15/2026", 27: "10/15/2026 9:16:03" });
    const original = { crm_row: item.row, stable_id: item.id, mark_codex_verified: true };
    const sent = Array(19).fill("");
    Object.assign(sent, { 1: "sent", 2: `render-initial-${item.row}-${item.hash}`, 3: `initial-${item.row}-${item.hash}`, 4: item.phone, 5: initialMessage(item.first, item.address), 6: "__initial_outreach__:" + JSON.stringify(original), 14: new Date(item.sent), 17: item.row });
    h.outbox.data.push(sent);
    const immutableReceipt = JSON.stringify(sent);
    const context = { stable_id: item.id, followup_key: "a".repeat(64), initial_sent_at: item.sent, video_variant: "text" };
    assert.equal(h.context.resolveInitialSmsReceiptRowV14_(h.leads, item.row, item.phone, original).ok, false);
    assert.equal(h.context.resolveVideoFollowupIdentityV19_(item.phone, context, [sent]).ok, false);

    // Offline representation of the separately approved, guarded Sheet repair.
    h.formulas.delete("2:28");
    Object.assign(current, { 27: item.id, 22: new Date(item.sent), 11: sent[5], 14: new Date(item.sent) });
    assert.equal(h.context.resolveInitialSmsReceiptRowV14_(h.leads, item.row, item.phone, original).ok, true);
    assert.equal(h.context.resolveVideoFollowupIdentityV19_(item.phone, context, [sent]).ok, true);
    assert.equal(JSON.stringify(sent), immutableReceipt);
    assert.equal(h.outbox.data.length, 2);
    for (const changes of [{ stable_id: "different-listing" }, { initial_sent_at: "2026-10-15T04:00:00.000Z" }]) {
      assert.equal(h.context.resolveVideoFollowupIdentityV19_(item.phone, { ...context, ...changes }, [sent]).ok, false);
    }
    assert.equal(h.context.resolveVideoFollowupIdentityV19_("7021111111", context, [sent]).ok, false);
  }
});

const enrollment = "2027-01-04T16:00:00.000Z";
const medium = "Hi Taylor, this is Yoni Kutler with Crisp Short Sales about your listing on 100 Example Lane. " +
  "I've specialized in short sales for almost 20 years. I can handle the paperwork, calls and coordination " +
  "with the lender at no cost to you or the homeowner. Do you have some time for a quick call to go over your listing and what we do?";
const digest = value => createHash("sha256").update(value).digest();

function trial(arm = "medium", immutable = true) {
  const h = harness({ formula: immutable ? "" : undefined, now: enrollment });
  // 0115 yields exactly 128, represented as -128 by Apps Script's signed bytes.
  const number = arm === "full" ? "2025550110" : "2025550115";
  const version = "agent-opener-v1";
  assert.equal(digest(version + ":" + number)[0] < 128 ? "full" : "medium", arm);
  const message = arm === "full" ? initialMessage("Taylor", "100 Example Lane") : medium;
  const message_id = "initial-2-" + digest(message).toString("hex").slice(0, 16);
  const body = request({
    phone: number, stable_id: immutable ? "7082003" : "1/4/2027 11:00:00",
    listing_address: "100 Example Lane", message, message_id, request_id: "render-" + message_id,
    opener_comparison: { version, assigned_arm: arm, enrolled_at: enrollment },
  });
  const lead = h.leads.data[1];
  Object.assign(lead, { 0: "Taylor", 1: "Example", 2: number, 3: "test@example.test", 4: body.listing_address,
    27: immutable ? body.stable_id : "1/4/2027 11:00:04" });
  return { h, body, lead };
}

for (const arm of ["full", "medium"]) {
  for (const immutable of [true, false]) {
    test("opener trial preserves " + arm + " assignment for " + (immutable ? "immutable" : "formula") + " IDs", () => {
      const { h, body, lead } = trial(arm, immutable);
      const result = h.enqueue(body);
      assert.equal(result.queued, true, result.error);
      const entry = h.outbox.data[1];
      assert.equal(lead[27], body.stable_id);
      assert.equal(entry[5], body.message);
      assert.deepEqual(JSON.parse(entry[6].slice("__initial_outreach__:".length)).opener_comparison, body.opener_comparison);
      assert.equal(h.context.initialOpenerHold_(entry), "");
      assert.equal(h.enqueue(body).duplicate, true);
      assert.equal(h.outbox.data.length, 2);
    });
  }
}

test("opener trial rejects altered assignment, timing, message identity or personalization before writes", () => {
  for (const mutate of [
    (body) => { body.opener_comparison.assigned_arm = "full"; },
    (body) => { body.opener_comparison.version = "other"; },
    (body) => { body.opener_comparison.enrolled_at = "2026-12-28T04:59:59.999Z"; },
    (body) => { body.opener_comparison.enrolled_at = "2027-04-27T05:00:00.000Z"; },
    (body) => { body.listing_address = "101 Example Lane"; },
    (body) => { body.message_id = "initial-2-" + "0".repeat(16); body.request_id = "render-" + body.message_id; },
    (body, lead) => { lead[0] = "Alex"; },
    (body, lead) => { lead[2] = "2025550114"; },
    (body, lead) => { lead[4] = "101 Example Lane"; },
  ]) {
    const { h, body, lead } = trial();
    mutate(body, lead);
    deniedWithoutWrites(h, body);
  }
});

test("a valid full opener with its own hash cannot override a medium phone assignment", () => {
  const { h, body } = trial("medium");
  const alternate = trial("full").body;
  deniedWithoutWrites(h, { ...alternate, phone: body.phone });
});

test("opener trial will not create a competing request for a previously attempted phone", () => {
  const { h, body } = trial();
  h.outbox.data.push(Object.assign(Array(19).fill(""), {
    1: "uncertain", 2: "other-request", 3: "other-message", 4: body.phone,
  }));
  assert.equal(h.enqueue(body).ok, false);
  assert.equal(h.outbox.data.length, 2);
});

test("queued trial holds when the stored message or the current contact or listing changes", () => {
  for (const mutate of [
    (entry) => { entry[5] += " Extra"; },
    (entry, lead) => { lead[0] = "Alex"; },
    (entry, lead) => { lead[2] = "2025550114"; },
    (entry, lead) => { lead[4] = "101 Example Lane"; },
    (entry, lead) => { lead[27] = "different-id"; },
  ]) {
    const { h, body, lead } = trial();
    assert.equal(h.enqueue(body).queued, true);
    const entry = h.outbox.data[1];
    mutate(entry, lead);
    assert.ok(h.context.initialOpenerHold_(entry));
  }
});

test("claim and send-start checks hold altered medium copy or missing enrollment metadata", () => {
  const { h, body } = trial("medium");
  assert.equal(h.enqueue(body).queued, true);
  const entry = h.outbox.data[1];
  const check = row => h.context.getPendingSmsStaleReason_(row);
  assert.equal(check(entry), "");
  const changed = entry.slice();
  changed[5] += " Extra";
  assert.ok(check(changed));
  const stripped = entry.slice();
  const metadata = JSON.parse(entry[6].slice("__initial_outreach__:".length));
  delete metadata.opener_comparison;
  stripped[6] = "__initial_outreach__:" + JSON.stringify(metadata);
  assert.ok(check(stripped));
});

test("a previous phone on the same listing cannot be relabeled or generate a trial send", () => {
  for (const sameMessageId of [true, false]) {
    const { h, body } = trial();
    h.outbox.data.push(Object.assign(Array(19).fill(""), {
      1: "sent", 2: "old-request", 3: sameMessageId ? body.message_id : "old-message", 4: "2025550188",
      5: body.message, 6: "__initial_outreach__:" + JSON.stringify({ stable_id: body.stable_id })
    }));
    assert.equal(h.enqueue(body).ok, false);
    assert.equal(h.outbox.data.length, 2);
  }
});
