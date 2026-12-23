var SMS_INBOUND_QUEUE_HEADERS_ = [
  "created_at", "status", "queue_id", "dedupe_key", "message_id", "phone",
  "message", "received_at", "attempts", "lease_token", "lease_until",
  "last_error", "processed_at", "outbox_request_id", "disposition",
  "disposition_reason", "disposition_at", "audit_alerted_at"
];

// Only rows created after this release are required to have the disposition
// columns. Older processed rows predate the invariant and must not generate
// retrospective alerts.
var SMS_INBOUND_COMPLETENESS_V14_START_MS_ = Date.parse("2026-08-25T16:00:00Z");

var SMS_PENDING_SEND_HEADERS_ = [
  "created_at", "status", "request_id", "message_id", "phone", "reply_text",
  "inbound_text", "last_alert_at", "not_before", "attempts", "lease_token",
  "lease_until", "claimed_at", "send_started_at", "sent_at", "last_error",
  "inbound_queue_id", "crm_row", "worker_id"
];

var SMS_HANDOFF_EMAIL_HEADERS_ = [
  "created_at", "status", "email_id", "payload_json", "attempts",
  "last_error", "sent_at", "lease_token", "lease_until"
];

var SMS_INBOUND_CONTENT_REPLAY_WINDOW_MS_ = 90 * 1000;
var SMS_HANDOFF_EVENT_REPLAY_WINDOW_MS_ = 10 * 60 * 1000;
var SMS_HANDOFF_UPDATE_DEBOUNCE_MS_ = 20 * 60 * 1000;
var VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = false;
var INITIAL_SMS_LOCAL_START_HOUR_V27_ = 8;
var INITIAL_SMS_LOCAL_END_HOUR_V27_ = 20;

// Owner-approved temporary source mute, October 25. No group ID is available;
// these two sources (including direct messages) stay muted until owner removal.
function ownerSmsSourceMuteReasonV28_(phone) {
  var raw = String(phone == null ? "" : phone).trim();
  if (!/^[+\d\s().-]+$/.test(raw)) return "";
  var digits = raw.replace(/\D/g, "");
  if (digits.length === 11 && digits.charAt(0) === "1") digits = digits.slice(1);
  return ["4045393880", "7706303482"].indexOf(digits) !== -1
    ? "Owner-requested temporary source mute (2026-10-25)" : "";
}

function ownerMutedSmsResponseV28_(phone) {
  var reason = ownerSmsSourceMuteReasonV28_(phone);
  return reason ? {
    ok: true, queued: false, suppressed: true, should_reply: false,
    should_reply_text: "false", reply_text: "", block_reply: true,
    handoff_needed: false, handoff_needed_text: "false", needs_review: false,
    reason: reason
  } : null;
}

function ownerMutedHandoffPayloadV28_(payload) {
  var message = payload || {};
  if (message.source_phone) return !!ownerSmsSourceMuteReasonV28_(message.source_phone);
  // Historical alert payloads lack source_phone. Match only their structured
  // Phone header, never an arbitrary number mentioned in conversation text.
  var header = String(message.body || "").split(/\r?\nLast message received:/)[0];
  var match = /^Phone:[ \t]*([+\d(). -]+)[ \t]*$/m.exec(header);
  return !!(match && ownerSmsSourceMuteReasonV28_(match[1]));
}

function formatInitialSmsDateV27_(date, timeZone, pattern) {
  if (typeof Utilities !== "undefined" && typeof Utilities.formatDate === "function") {
    return Utilities.formatDate(date, timeZone, pattern);
  }
  var options = pattern === "H"
    ? { timeZone: timeZone, hour: "numeric", hourCycle: "h23" }
    : { timeZone: timeZone, year: "numeric", month: "2-digit", day: "2-digit" };
  var parts = new Intl.DateTimeFormat("en-US", options).formatToParts(date);
  var values = {};
  parts.forEach(function(part) { values[part.type] = part.value; });
  if (pattern === "H") return String(Number(values.hour));
  return [values.year, values.month, values.day].join("-");
}

function initialSmsRecipientTimeZoneForStateV27_(state) {
  var normalized = String(state || "").trim().toUpperCase();
  var zones = {
    AL: "America/Chicago", AK: "America/Anchorage", AZ: "America/Phoenix", AR: "America/Chicago",
    CA: "America/Los_Angeles", CO: "America/Denver", CT: "America/New_York", DC: "America/New_York",
    DE: "America/New_York", FL: "America/New_York", GA: "America/New_York", HI: "Pacific/Honolulu",
    IA: "America/Chicago", ID: "America/Denver", IL: "America/Chicago", IN: "America/Indiana/Indianapolis",
    KS: "America/Chicago", KY: "America/New_York", LA: "America/Chicago", MA: "America/New_York",
    MD: "America/New_York", ME: "America/New_York", MI: "America/Detroit", MN: "America/Chicago",
    MO: "America/Chicago", MS: "America/Chicago", MT: "America/Denver", NC: "America/New_York",
    ND: "America/Chicago", NE: "America/Chicago", NH: "America/New_York", NJ: "America/New_York",
    NM: "America/Denver", NV: "America/Los_Angeles", NY: "America/New_York", OH: "America/New_York",
    OK: "America/Chicago", OR: "America/Los_Angeles", PA: "America/New_York", RI: "America/New_York",
    SC: "America/New_York", SD: "America/Chicago", TN: "America/Chicago", TX: "America/Chicago",
    UT: "America/Denver", VA: "America/New_York", VT: "America/New_York", WA: "America/Los_Angeles",
    WI: "America/Chicago", WV: "America/New_York", WY: "America/Denver"
  };
  return zones[normalized] || "";
}

function nextInitialSmsLocalDateV27_(localDate) {
  var parts = String(localDate || "").split("-").map(Number);
  if (parts.length !== 3 || parts.some(function(value) { return !isFinite(value); })) return "";
  var next = new Date(Date.UTC(parts[0], parts[1] - 1, parts[2] + 1, 12, 0, 0));
  return formatInitialSmsDateV27_(next, "UTC", "yyyy-MM-dd");
}

function initialSmsLocalWindowDecisionV27_(timeZone, at) {
  var now = at instanceof Date ? at : new Date(at || Date.now());
  if (!timeZone || isNaN(now.getTime())) return { eligible: false, retryable: true, reason: "Initial SMS recipient time zone is unavailable" };
  var localHour = Number(formatInitialSmsDateV27_(now, timeZone, "H"));
  if (localHour >= INITIAL_SMS_LOCAL_START_HOUR_V27_ && localHour < INITIAL_SMS_LOCAL_END_HOUR_V27_) {
    return { eligible: true, time_zone: timeZone, local_hour: localHour, not_before: now };
  }
  var localDate = formatInitialSmsDateV27_(now, timeZone, "yyyy-MM-dd");
  if (localHour >= INITIAL_SMS_LOCAL_END_HOUR_V27_) localDate = nextInitialSmsLocalDateV27_(localDate);
  var notBefore = Utilities.parseDate(
    localDate + " " + String(INITIAL_SMS_LOCAL_START_HOUR_V27_).padStart(2, "0") + ":00:00",
    timeZone,
    "yyyy-MM-dd HH:mm:ss"
  );
  return {
    eligible: false,
    retryable: true,
    reason: "Initial SMS deferred until 8:00 AM recipient local time",
    time_zone: timeZone,
    local_hour: localHour,
    not_before: notBefore
  };
}

function parseInitialSmsIdentityV27_(row) {
  var raw = String(row && row[6] || "");
  if (raw.indexOf("__initial_outreach__:") !== 0) return null;
  try { return JSON.parse(raw.slice("__initial_outreach__:".length)); }
  catch (_) { return {}; }
}

function initialSmsTimeZoneForPendingRowV27_(row) {
  var identity = parseInitialSmsIdentityV27_(row);
  if (identity === null) return "";
  var stored = String(identity.recipient_time_zone || "").trim();
  if (stored) return stored;
  var crmRow = Number(identity.crm_row || row[17] || 0);
  if (!Number.isInteger(crmRow) || crmRow < 2) return "";
  try {
    var lead = getSheet_().getRange(crmRow, 1, 1, 7).getValues()[0];
    if (normalizePhone_(lead[2]) !== normalizePhone_(row[4])) return "";
    return initialSmsRecipientTimeZoneForStateV27_(lead[6]);
  } catch (_) {
    return "";
  }
}

function initialSmsPendingWindowDecisionV27_(row, at) {
  if (parseInitialSmsIdentityV27_(row) === null) return null;
  return initialSmsLocalWindowDecisionV27_(initialSmsTimeZoneForPendingRowV27_(row), at);
}

function getOwnerThanksgivingPolicyV38_() {
  if (typeof PropertiesService === "undefined") return { enabled: false, version: "thanksgiving-20261126-v1" };
  var value = PropertiesService.getScriptProperties().getProperty("OWNER_THANKSGIVING_FOLLOWUP_20261126_V1");
  if (!value) return { enabled: false, version: "thanksgiving-20261126-v1" };
  var policy = JSON.parse(value);
  if (Object.keys(policy).length !== 6 || policy.enabled !== true || policy.version !== "thanksgiving-20261126-v1"
      || policy.resume_local !== "2026-11-27 09:00:00" || policy.initial_sms_unchanged !== true
      || policy.inbound_replies_unchanged !== true || policy.calling_blackout_local_date !== "2026-11-26") {
    throw new Error("Owner Thanksgiving policy is malformed; follow-up authorization held");
  }
  return policy;
}

function getOwnerChristmasSmsPolicyV40_() {
  var disabled = { enabled: false, version: "christmas-sms-20261224-v1" };
  if (typeof PropertiesService === "undefined") return disabled;
  var raw = PropertiesService.getScriptProperties().getProperty("OWNER_CHRISTMAS_SMS_20261224_V1");
  if (!raw) return disabled;
  var policy = JSON.parse(raw);
  if (Object.keys(policy).length !== 5 || policy.enabled !== true || policy.version !== disabled.version ||
      policy.hold_start_at !== "2026-12-24T05:00:00Z" || policy.release_at !== "2026-12-26T17:00:00Z" ||
      policy.inbound_replies_unchanged !== true) throw new Error("Owner Christmas SMS policy is malformed; outreach held");
  return policy;
}

function applyOwnerChristmasSmsPolicyV40_(body) {
  if (!body || body.confirmation !== "hold_initial_and_followup_sms_20261224_until_20261226_1200_et") {
    return { ok: false, error: "Exact owner Christmas SMS confirmation required" };
  }
  var policy = { enabled: true, version: "christmas-sms-20261224-v1", hold_start_at: "2026-12-24T05:00:00Z",
    release_at: "2026-12-26T17:00:00Z", inbound_replies_unchanged: true };
  PropertiesService.getScriptProperties().setProperty("OWNER_CHRISTMAS_SMS_20261224_V1", JSON.stringify(policy));
  return { ok: true, policy: getOwnerChristmasSmsPolicyV40_(), messages_sent: 0 };
}

function christmasOutreachPendingDecisionV40_(row, at) {
  var raw = String(row && row[6] || "");
  var proactive = /^__(?:initial_outreach|scheduled_followup|crm_followup)__:/.test(raw) ||
    /^(?:initial-|followup-)/.test(String(row && row[3] || ""));
  if (!proactive) return null;
  var policy = getOwnerChristmasSmsPolicyV40_();
  if (!policy.enabled) return null;
  var now = new Date(at === undefined ? Date.now() : at).getTime();
  if (!isFinite(now)) throw new Error("Christmas SMS hold requires a valid clock");
  if (now < Date.parse(policy.hold_start_at) || now >= Date.parse(policy.release_at)) return null;
  return { eligible: false, retryable: true, not_before: new Date(policy.release_at),
    reason: "Owner Christmas SMS hold until Saturday December 26 at noon Eastern" };
}

function scheduledSmsHolidayPendingDecisionV40_(row, at) {
  return christmasOutreachPendingDecisionV40_(row, at) || thanksgivingFollowupPendingDecisionV38_(row, at);
}

function proactiveSmsQueueAgeMsV40_(row, at) {
  var created = new Date(row[0]).getTime();
  var age = at - created;
  var policy = getOwnerChristmasSmsPolicyV40_();
  if (!policy.enabled) return age;
  // Pause only the queue-expiry clock, never the original reply/control cutoff.
  var start = Math.max(created, Date.parse(policy.hold_start_at));
  var end = Math.min(at, Date.parse(policy.release_at));
  return age - Math.max(0, end - start);
}

function applyOwnerThanksgivingPolicyV38_(body) {
  if (!body || body.confirmation !== "pause_followups_until_20261127_0900_local") {
    return { ok: false, error: "Exact owner Thanksgiving confirmation required" };
  }
  var policy = { enabled: true, version: "thanksgiving-20261126-v1", resume_local: "2026-11-27 09:00:00",
    initial_sms_unchanged: true, inbound_replies_unchanged: true, calling_blackout_local_date: "2026-11-26" };
  PropertiesService.getScriptProperties().setProperty("OWNER_THANKSGIVING_FOLLOWUP_20261126_V1", JSON.stringify(policy));
  return { ok: true, policy: getOwnerThanksgivingPolicyV38_(), messages_sent: 0 };
}

function thanksgivingFollowupZoneDecisionV38_(timeZone, at, policy) {
  if (!policy || policy.enabled !== true) return null;
  var now = at instanceof Date ? at : new Date(at || Date.now());
  // This one-off owner instruction expires; it cannot change later campaigns.
  if (now.getTime() >= Date.parse("2026-11-28T00:00:00Z")) return null;
  if (!timeZone) return { eligible: false, retryable: true,
    reason: "Thanksgiving follow-up hold: verified listing time zone required", not_before: new Date("2026-11-27T19:00:00Z") };
  var release = Utilities.parseDate(policy.resume_local, timeZone, "yyyy-MM-dd HH:mm:ss");
  return now < release ? { eligible: false, retryable: true, time_zone: timeZone, not_before: release,
    reason: "Owner Thanksgiving follow-up hold until Friday November 27 at 9:00 AM listing-local time" } : null;
}

function thanksgivingFollowupPendingDecisionV38_(row, at) {
  var raw = String(row && row[6] || "");
  if (raw.indexOf("__scheduled_followup__:") !== 0 && raw.indexOf("__crm_followup__:") !== 0) return null;
  var policy = getOwnerThanksgivingPolicyV38_();
  if (!policy.enabled || new Date(at || Date.now()).getTime() >= Date.parse("2026-11-28T00:00:00Z")) return null;
  var zone = "";
  try {
    var metadata = JSON.parse(raw.slice(raw.indexOf(":") + 1));
    var crmRow = Number(metadata.crm_row || row[17] || 0);
    if (Number.isInteger(crmRow) && crmRow >= 2) {
      var lead = getSheet_().getRange(crmRow, 1, 1, 7).getValues()[0];
      if (normalizePhone_(lead[2]) === normalizePhone_(row[4]) && typeof resolveListingTimeZone_ === "function") {
        zone = resolveListingTimeZone_({ streetAddress: lead[4], city: lead[5], state: lead[6] }).timeZone || "";
      }
    }
  } catch (_) { /* Unreadable or shifted identity stays held, never guessed from an area code. */ }
  return thanksgivingFollowupZoneDecisionV38_(zone, at, policy);
}

function deferThanksgivingFollowupV38_(sheet, sheetRow, row, decision) {
  if (row[13] || ["send_started", "sent", "uncertain", "receipt_pending"].indexOf(String(row[1])) !== -1) return row;
  var hold = Object.assign({}, decision);
  var existing = new Date(row[8]).getTime();
  if (isFinite(existing) && existing > hold.not_before.getTime()) hold.not_before = new Date(existing);
  return deferInitialSmsPendingRowV27_(sheet, sheetRow, row, hold);
}

function deferInitialSmsPendingRowV27_(sheet, sheetRow, row, decision) {
  var deferred = row.slice();
  deferred[1] = "queued";
  deferred[8] = decision.not_before || new Date(Date.now() + 15 * 60 * 1000);
  deferred[10] = "";
  deferred[11] = "";
  deferred[12] = "";
  deferred[15] = String(decision.reason || "Initial SMS recipient local-hours check is pending");
  deferred[18] = "";
  sheet.getRange(sheetRow, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([deferred]);
  return deferred;
}

function getHandoffEmailEventKeyV16_(row) {
  try {
    return String(JSON.parse(String(row[3] || "{}")).event_key || "");
  } catch (_) {
    return "";
  }
}

function isRecentHandoffEmailEventV16_(row, eventKey, createdAt) {
  var priorAt = new Date(row[0]).getTime();
  return !!eventKey && !!priorAt && Math.abs(createdAt - priorAt) < SMS_HANDOFF_EVENT_REPLAY_WINDOW_MS_ &&
    getHandoffEmailEventKeyV16_(row) === eventKey;
}

function queueHandoffEmailV11_(payload) {
  if (ownerMutedHandoffPayloadV28_(payload)) return { ok: true, queued: false, suppressed: true };
  var message = payload || {};
  var to = String(message.to || "").trim();
  var subject = String(message.subject || "").trim();
  var body = String(message.body || "");
  var eventKey = String(message.event_key || "").trim();
  if (!to || !subject || !body) throw new Error("Handoff email requires to, subject, and body");

  var envelope = {to: to, subject: subject, body: body, event_key: eventKey};
  if (message.priority_now) {
    envelope.priority_now = message.priority_now;
    envelope.source_phone = message.priority_now.source_phone;
    ensureSmsOutboxTriggersBestEffortV14_();
  } else {
    installSmsOutboxTriggers_();
  }
  var digest = Utilities.computeDigest(
    Utilities.DigestAlgorithm.SHA_256,
    [to.toLowerCase(), subject, body].join("\n---\n")
  );
  var emailId = digest.map(function(value) {
    return (value + 256).toString(16).slice(-2);
  }).join("").slice(0, 32);
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_handoff_email_outbox") || ss.insertSheet("sms_handoff_email_outbox");
  ensureSmsSheetHeaders_(sheet, SMS_HANDOFF_EMAIL_HEADERS_);

  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) {
    // appendRow is atomic at the Sheet boundary. A duplicate row is safer
    // than losing a terminal handoff; the drain dedupes by deterministic ID.
    sheet.appendRow([
      new Date(), "queued", emailId, JSON.stringify(envelope),
      0, "Queued without dedupe lock after contention", "", "", ""
    ]);
    return { ok: true, queued: true, email_id: emailId, lock_fallback: true };
  }
  try {
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_HANDOFF_EMAIL_HEADERS_.length).getValues()
      : [];
    for (var i = rows.length - 1; i >= 0; i--) {
      if ((String(rows[i][2] || "") === emailId ||
          isRecentHandoffEmailEventV16_(rows[i], eventKey, Date.now())) &&
          ["queued", "claimed", "reconciling", "sent", "uncertain"].indexOf(String(rows[i][1] || "")) !== -1) {
        return {
          ok: true, queued: false, duplicate: true,
          email_id: String(rows[i][2] || emailId), status: String(rows[i][1] || "")
        };
      }
    }

    sheet.appendRow([
      new Date(), "queued", emailId, JSON.stringify(envelope),
      0, "", "", "", ""
    ]);
  } finally {
    lock.releaseLock();
  }
  try {
    if (message.priority_now) drainAvailableNowEmailV1_(emailId);
    else drainHandoffEmailOutboxV11_();
  } catch (_) {}
  return { ok: true, queued: true, email_id: emailId };
}

// Keep one latest-context owner alert pending while a human-owned thread is
// receiving related updates. Existing terminal handoff alerts remain immediate.
function queueCoalescedHandoffEmailV18_(payload) {
  if (ownerMutedHandoffPayloadV28_(payload)) return { ok: true, queued: false, suppressed: true };
  var message = Object.assign({}, payload || {});
  var coalesceKey = String(message.coalesce_key || "").trim();
  if (!message.to || !message.subject || !message.body || !coalesceKey) {
    throw new Error("Handoff update requires recipient, content, and coalesce key");
  }
  message.seen_event_keys = [String(message.event_key || "")];
  installSmsOutboxTriggers_();
  var now = Date.now();
  function prepareEmailId() {
    if (message.media_placeholder) {
      message.body = "A media placeholder arrived in this conversation. Open Google Messages to view the attachment.\n\n" +
        message.body;
    }
    var digest = Utilities.computeDigest(
      Utilities.DigestAlgorithm.SHA_256,
      [String(message.to).toLowerCase(), message.subject, message.body].join("\n---\n")
    );
    return digest.map(function(value) { return (value + 256).toString(16).slice(-2); }).join("").slice(0, 32);
  }
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_handoff_email_outbox") || ss.insertSheet("sms_handoff_email_outbox");
  ensureSmsSheetHeaders_(sheet, SMS_HANDOFF_EMAIL_HEADERS_);
  var lock = LockService.getScriptLock();
  // A failed lock must retry upstream, never append a second competing update.
  if (!lock.tryLock(5000)) throw new Error("Handoff update outbox is busy");
  try {
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_HANDOFF_EMAIL_HEADERS_.length).getValues()
      : [];
    for (var i = rows.length - 1; i >= 0; i--) {
      var prior;
      try { prior = JSON.parse(String(rows[i][3] || "{}")); } catch (_) { continue; }
      if (String(prior.coalesce_key || "") !== coalesceKey) continue;
      var status = String(rows[i][1] || "");
      var sameEvent = String(prior.event_key || "") === String(message.event_key || "") ||
        (prior.seen_event_keys || []).indexOf(String(message.event_key || "")) !== -1;
      var recent = now - new Date(rows[i][0]).getTime() < SMS_HANDOFF_EVENT_REPLAY_WINDOW_MS_;
      if (sameEvent && recent && ["queued", "claimed", "reconciling", "sent", "uncertain"].indexOf(status) !== -1) {
        return { ok: true, queued: false, duplicate: true, email_id: String(rows[i][2] || prepareEmailId()), status: status };
      }
      if (status === "queued") {
        message.seen_event_keys = (prior.seen_event_keys || [String(prior.event_key || "")])
          .concat(message.seen_event_keys).filter(function(key, index, all) { return !!key && all.indexOf(key) === index; });
        if (prior.media_placeholder) message.media_placeholder = true;
        var coalescedId = prepareEmailId();
        sheet.getRange(i + 2, 1, 1, SMS_HANDOFF_EMAIL_HEADERS_.length).setValues([[
          new Date(now), "queued", coalescedId, JSON.stringify(message), 0, "", "", "",
          new Date(now + SMS_HANDOFF_UPDATE_DEBOUNCE_MS_)
        ]]);
        return { ok: true, queued: true, coalesced: true, email_id: coalescedId };
      }
    }
    var emailId = prepareEmailId();
    sheet.appendRow([
      new Date(now), "queued", emailId, JSON.stringify(message), 0, "", "", "",
      new Date(now + SMS_HANDOFF_UPDATE_DEBOUNCE_MS_)
    ]);
    return { ok: true, queued: true, coalesced: false, email_id: emailId };
  } finally {
    lock.releaseLock();
  }
}

// A queue delay, cancellation or newer inbound must never become a fresh
// callback alert. Verify the current identity and the newest queued turn,
// including a STOP which has been received but has not yet been processed.
function availableNowFreshV1_(event) {
  try {
    if (!event || !event.message_id || !(Date.now() < Date.parse(event.expires_at))) return false;
    var phone = event.source_phone;
    var sheet = getSheet_();
    var headers = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0];
    var matches = [];
    sheet.getRange(2, headers.indexOf(HEADERS.phone) + 1, sheet.getLastRow() - 1, 1)
      .getValues().forEach(function(row, index) {
        if (normalizePhone_(row[0]) === phone) matches.push(index + 2);
      });
    if (matches.length !== 1) return false;
    var values = sheet.getRange(matches[0], 1, 1, headers.length).getValues()[0];
    var current = {};
    headers.forEach(function(h, i) { current[h] = values[i]; });
    if (String(current[HEADERS.listing_address]) !== event.listing_address ||
        String(current[HEADERS.agent_name]) !== event.agent_name ||
        normalizeHandledInboundText_(current[HEADERS.last_inbound_text]) !== normalizeHandledInboundText_(event.last_message) ||
        !availableNowEventV1_(current, {phone: phone, message_id: event.message_id, received_at: event.received_at},
          event.last_message)) return false;
    var inbound = getSmsSpreadsheet_().getSheetByName("sms_inbound_queue");
    var turns = inbound.getRange(2, 5, inbound.getLastRow() - 1, 3).getValues();
    for (var i = turns.length - 1; i >= 0; i--) {
      if (normalizePhone_(turns[i][1]) !== phone) continue;
      return String(turns[i][0]) === event.message_id &&
        normalizeHandledInboundText_(turns[i][2]) === normalizeHandledInboundText_(event.last_message) &&
        Date.now() < Date.parse(event.expires_at);
    }
  } catch (_) {}
  return false;
}

function recordAvailableNowTimingV1_(event, stage) {
  try {
    var now = Date.now();
    var queued = now - Date.parse(event.queue_created_at);
    var handset = now - Date.parse(event.received_at);
    var queueKnown = isFinite(queued) && queued >= 0;
    var handsetKnown = !event.handset_minute_only && isFinite(handset) && handset >= 0;
    console.log(JSON.stringify({type: "SMS_AVAILABLE_NOW", stage: stage, event_key: event.event_key,
      queue_latency_ms: queueKnown ? queued : null, queue_under_60s: queueKnown ? queued < 60000 : null,
      handset_minute_only: !!event.handset_minute_only,
      handset_latency_ms: handsetKnown ? handset : null, handset_under_60s: handsetKnown ? handset < 60000 : null}));
  } catch (_) {}
}

function drainHandoffEmailOutboxV11_() {
  return drainAvailableNowEmailV1_("");
}

function drainAvailableNowEmailV1_(preferredId) {
  if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) return { ok: true, maintenance: true, processed: 0 };
  if (!preferredId) reconcileUncertainHandoffEmailV11_();
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_handoff_email_outbox");
  if (!sheet || sheet.getLastRow() < 2) return { ok: true, processed: 0 };
  ensureSmsSheetHeaders_(sheet, SMS_HANDOFF_EMAIL_HEADERS_);

  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, retryable: true, reason: "Handoff email outbox is busy" };
  var rowNumber = 0;
  var leaseToken = Utilities.getUuid();
  var payload = null;
  try {
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_HANDOFF_EMAIL_HEADERS_.length).getValues();
    var activeIds = {};
    var activeEvents = {};
    var activeWindows = {};
    rows.forEach(function(row) {
      var rowStatus = String(row[1] || "");
      if (["claimed", "reconciling", "sent", "uncertain"].indexOf(rowStatus) !== -1) {
        activeIds[String(row[2] || "")] = true;
        if (String(row[3] || "").indexOf('"priority_now":') !== -1) {
          try {
            var live = JSON.parse(row[3]).priority_now;
            if (live && Date.parse(live.expires_at) > Date.now()) activeWindows[live.source_phone] = true;
          } catch (_) {}
        }
        var eventKey = getHandoffEmailEventKeyV16_(row);
        var createdAt = new Date(row[0]).getTime();
        if (eventKey && createdAt) activeEvents[eventKey] = Math.max(activeEvents[eventKey] || 0, createdAt);
      }
    });
    for (var i = 0; i < rows.length; i++) {
      if (preferredId && String(rows[i][2]) !== preferredId) continue;
      var status = String(rows[i][1] || "");
      var leaseUntil = new Date(rows[i][8]).getTime();
      if (status === "claimed" && (!leaseUntil || leaseUntil < Date.now())) {
        // The execution may have ended after MailApp accepted the email but
        // before Sheets recorded the receipt. Never auto-resend that row.
        var expiredClaimRow = i + 2;
        var uncertainRow = rows[i].slice();
        uncertainRow[1] = "uncertain";
        uncertainRow[5] = "Claim expired; delivery outcome unknown";
        uncertainRow[7] = "";
        uncertainRow[8] = new Date(Date.now() + 5 * 60 * 1000);
        sheet.getRange(expiredClaimRow, 1, 1, SMS_HANDOFF_EMAIL_HEADERS_.length)
          .setValues([uncertainRow]);
        activeIds[String(rows[i][2] || "")] = true;
        continue;
      }
      if (status !== "queued") continue;
      // Queued update rows use lease_until as a not-before time. Ordinary
      // terminal alerts have a blank value and remain immediately eligible.
      if (leaseUntil && leaseUntil > Date.now()) continue;
      rowNumber = i + 2;
      var emailId = String(rows[i][2] || "");
      var queuedEventKey = getHandoffEmailEventKeyV16_(rows[i]);
      var queuedAt = new Date(rows[i][0]).getTime();
      if (activeIds[emailId] || (queuedEventKey && activeEvents[queuedEventKey] &&
          Math.abs(queuedAt - activeEvents[queuedEventKey]) < SMS_HANDOFF_EVENT_REPLAY_WINDOW_MS_)) {
        sheet.getRange(rowNumber, 2).setValue("duplicate");
        rowNumber = 0;
        continue;
      }
      try {
        payload = JSON.parse(String(rows[i][3] || "{}"));
      } catch (err) {
        sheet.getRange(rowNumber, 2).setValue("failed");
        sheet.getRange(rowNumber, 6).setValue("Invalid payload: " + err);
        rowNumber = 0;
        continue;
      }
      var claimedEmailRow = rows[i].slice();
      if (ownerMutedHandoffPayloadV28_(payload)) {
        sheet.getRange(rowNumber, 2).setValue("suppressed");
        sheet.getRange(rowNumber, 6).setValue("Owner-requested temporary source mute (2026-10-25)");
        rowNumber = 0;
        payload = null;
        continue;
      }
      if (payload.priority_now) {
        if (activeWindows[payload.source_phone]) {
          sheet.getRange(rowNumber, 2).setValue("duplicate");
          rowNumber = 0;
          payload = null;
          continue;
        }
        if (!availableNowFreshV1_(payload.priority_now)) {
          // Preserve the normal owner review when availability has expired or
          // cannot be verified. Never expose an obsolete call-now instruction.
          payload.subject = payload.subject.replace(/^AVAILABLE NOW - /, "LEAD UPDATE - ");
          payload.body = "Check the latest conversation and contact preference. Current availability is unconfirmed.\n\n" +
            payload.body.slice(payload.body.indexOf("Handoff Reason:"));
          delete payload.priority_now;
          emailId = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256,
            [String(payload.to).toLowerCase(), payload.subject, payload.body].join("\n---\n"))
            .map(function(v) { return (v + 256).toString(16).slice(-2); }).join("").slice(0, 32);
          claimedEmailRow[2] = emailId;
          claimedEmailRow[3] = JSON.stringify(payload);
        }
      }
      claimedEmailRow[1] = "claimed";
      claimedEmailRow[4] = Number(rows[i][4] || 0) + 1;
      claimedEmailRow[7] = leaseToken;
      claimedEmailRow[8] = new Date(Date.now() + 2 * 60 * 1000);
      // Status and lease ownership are one transition. A failed Sheet write
      // leaves the prior queued row intact and eligible for another worker.
      sheet.getRange(rowNumber, 1, 1, SMS_HANDOFF_EMAIL_HEADERS_.length)
        .setValues([claimedEmailRow]);
      activeIds[emailId] = true;
      if (queuedEventKey && queuedAt) activeEvents[queuedEventKey] = queuedAt;
      break;
    }
  } finally {
    lock.releaseLock();
  }
  if (!rowNumber || !payload) return { ok: true, processed: 0 };

  try {
    if (payload.priority_now) recordAvailableNowTimingV1_(payload.priority_now, "mail_requested");
    MailApp.sendEmail({ to: payload.to, subject: payload.subject, body: payload.body });
  } catch (err) {
    sheet.getRange(rowNumber, 2).setValue("queued");
    sheet.getRange(rowNumber, 6).setValue(String(err));
    sheet.getRange(rowNumber, 8, 1, 2).setValues([["", ""]]);
    throw err;
  }

  if (payload.priority_now) {
    recordAvailableNowTimingV1_(payload.priority_now, "mail_accepted");
    // Never requeue an accepted owner email because a secondary alert failed.
    try {
      if (typeof notifyAvailableNowOwnerV1_ === "function" && availableNowFreshV1_(payload.priority_now)) {
        notifyAvailableNowOwnerV1_(payload.priority_now);
      }
    } catch (_) {
      recordAvailableNowTimingV1_(payload.priority_now, "device_failed");
    }
  }

  // MailApp returning successfully is the delivery boundary. Never retry that
  // email merely because recording the receipt in Sheets has a transient error.
  try {
    sheet.getRange(rowNumber, 2).setValue("sent");
    sheet.getRange(rowNumber, 6, 1, 4).setValues([["", new Date(), "", ""]]);
    return { ok: true, processed: 1 };
  } catch (err) {
    try {
      sheet.getRange(rowNumber, 2).setValue("uncertain");
      sheet.getRange(rowNumber, 6).setValue("Email sent; receipt write failed: " + String(err));
      sheet.getRange(rowNumber, 8, 1, 2).setValues([["", new Date(Date.now() + 5 * 60 * 1000)]]);
    } catch (_) {}
    return { ok: false, processed: 1, uncertain: true, reason: "Email sent but receipt write was uncertain" };
  }
}

function reconcileUncertainHandoffEmailV11_() {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_handoff_email_outbox");
  if (!sheet || sheet.getLastRow() < 2) return { ok: true, processed: 0 };
  ensureSmsSheetHeaders_(sheet, SMS_HANDOFF_EMAIL_HEADERS_);

  var lock = LockService.getScriptLock();
  if (!lock.tryLock(3000)) return { ok: false, retryable: true, reason: "Handoff reconciliation is busy" };
  var rowNumber = 0;
  var emailId = "";
  var payload = null;
  var leaseToken = Utilities.getUuid();
  try {
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_HANDOFF_EMAIL_HEADERS_.length).getValues();
    for (var i = 0; i < rows.length; i++) {
      var status = String(rows[i][1] || "");
      var retryAt = new Date(rows[i][8]).getTime();
      if (status === "reconciling" && (!retryAt || retryAt < Date.now())) {
        var retryReconciliationRow = rows[i].slice();
        retryReconciliationRow[1] = "uncertain";
        retryReconciliationRow[5] = "Reconciliation lease expired; retrying owner-surface check";
        retryReconciliationRow[7] = "";
        retryReconciliationRow[8] = new Date();
        sheet.getRange(i + 2, 1, 1, SMS_HANDOFF_EMAIL_HEADERS_.length)
          .setValues([retryReconciliationRow]);
        rows[i] = retryReconciliationRow;
        status = "uncertain";
        retryAt = Date.now();
      }
      if (status !== "uncertain" || (retryAt && retryAt > Date.now())) continue;
      try {
        payload = JSON.parse(String(rows[i][3] || "{}"));
      } catch (_) {
        sheet.getRange(i + 2, 2).setValue("failed");
        continue;
      }
      rowNumber = i + 2;
      emailId = String(rows[i][2] || "");
      var reconcilingRow = rows[i].slice();
      reconcilingRow[1] = "reconciling";
      reconcilingRow[7] = leaseToken;
      reconcilingRow[8] = new Date(Date.now() + 2 * 60 * 1000);
      sheet.getRange(rowNumber, 1, 1, SMS_HANDOFF_EMAIL_HEADERS_.length)
        .setValues([reconcilingRow]);
      break;
    }
  } finally {
    lock.releaseLock();
  }
  if (!rowNumber || !payload) return { ok: true, processed: 0 };

  var foundInSent = wasHandoffEmailSentV11_(payload, emailId);
  if (!lock.tryLock(3000)) return { ok: false, retryable: true, reason: "Handoff reconciliation receipt is busy" };
  try {
    var currentStatus = String(sheet.getRange(rowNumber, 2).getValue() || "");
    var currentLease = String(sheet.getRange(rowNumber, 8).getValue() || "");
    if (currentStatus !== "reconciling" || currentLease !== leaseToken) {
      return { ok: false, processed: 0, reason: "Reconciliation lease changed" };
    }
    sheet.getRange(rowNumber, 2).setValue(foundInSent ? "sent" : "queued");
    sheet.getRange(rowNumber, 6).setValue(foundInSent
      ? "Recovered sent receipt from Gmail"
      : "No matching Gmail Sent message; safe to retry");
    sheet.getRange(rowNumber, 7).setValue(foundInSent ? new Date() : "");
    sheet.getRange(rowNumber, 8, 1, 2).setValues([["", ""]]);
    return { ok: true, processed: 1, found_in_sent: foundInSent };
  } finally {
    lock.releaseLock();
  }
}

function wasHandoffEmailSentV11_(payload, emailId) {
  if (!payload || !payload.to || !payload.subject || !emailId) return false;
  var safeTo = String(payload.to).replace(/["\\]/g, " ");
  var safeSubject = String(payload.subject).replace(/["\\]/g, " ");
  var threads = GmailApp.search('in:sent to:"' + safeTo + '" subject:"' + safeSubject + '" newer_than:14d', 0, 30);
  for (var i = 0; i < threads.length; i++) {
    var messages = threads[i].getMessages();
    for (var j = 0; j < messages.length; j++) {
      var message = messages[j];
      var digest = Utilities.computeDigest(
        Utilities.DigestAlgorithm.SHA_256,
        [
          String(payload.to).toLowerCase(),
          String(message.getSubject() || "").trim(),
          String(message.getPlainBody() || "").replace(/\r\n/g, "\n")
        ].join("\n---\n")
      );
      var candidateId = digest.map(function(value) {
        return (value + 256).toString(16).slice(-2);
      }).join("").slice(0, 32);
      if (candidateId === emailId) return true;
    }
  }
  return false;
}

function getPendingSmsHeaders_() {
  return SMS_PENDING_SEND_HEADERS_.slice();
}

function initialOpenerCopies_(current) {
  var first = normalizeWhitespace_(String(current[0] || ""));
  var street = normalizeWhitespace_(String(current[4] || "").split(",")[0]);
  var approvedText = "Hi " + first + ", this is Yoni Kutler with Crisp Short Sales. I specialize in helping agents and homeowners " +
    "with the short sale process and can handle the entire process for you like all the paperwork, phone calls, " +
    "and coordination that will be required to obtain lender approval. There is no cost to the agent or homeowner " +
    "for this service - so its completely free to you and your client and i have almost 20 years of experience " +
    "doing nothing but short sales every single day - so im confident i can help you if youre interested. " +
    "Do you have some time for a quick call to go over your listing and what we do?";
  var addressedText = approvedText.replace("Crisp Short Sales.",
    "Crisp Short Sales reaching out about the listing on " + street + ".");
  var medium = "Hi " + first + ", this is Yoni Kutler with Crisp Short Sales about your listing on " + street + ". " +
    "I've specialized in short sales for almost 20 years. I can handle the paperwork, calls and coordination " +
    "with the lender at no cost to you or the homeowner. " +
    "Do you have some time for a quick call to go over your listing and what we do?";
  return { addressFree: approvedText, full: addressedText, medium: medium };
}

function isMediumInitialOpener_(text) {
  return String(text || "").indexOf("I've specialized in short sales for almost 20 years. I can handle the paperwork, calls and coordination") !== -1;
}

// Pin both copies to the same current CRM identity and recheck on claim and
// send-start. A queued message remains assigned even after enrollment closes.
function initialOpenerHold_(outboxRow, enrolling) {
  var identity = parseInitialSmsIdentityV27_(outboxRow);
  var text = String(outboxRow[5] || "");
  var tag = identity && identity.opener_comparison;
  if (!tag) return isMediumInitialOpener_(text) && /^initial-/.test(String(outboxRow[3] || ""))
    ? "Initial opener trial assignment is missing" : "";
  try {
    var row = identity.crm_row;
    var phone = normalizePhone_(outboxRow[4]);
    var stamp = Date.parse(tag.enrolled_at);
    var created = new Date(outboxRow[0]).getTime();
    if (tag.version !== "agent-opener-v1" || !Number.isInteger(row) || row < 2 || Number(outboxRow[17]) !== row ||
        !identity.stable_id || phone.length !== 10 || !isFinite(created) || !isFinite(stamp) ||
        new Date(stamp).toISOString() !== tag.enrolled_at || stamp < Date.parse("2026-12-28T05:00:00Z") ||
        stamp >= Date.parse("2027-04-27T05:00:00Z") || stamp > created + 60000 ||
        created < Date.parse("2026-12-28T05:00:00Z")) return "Initial opener trial needs a verified intake";
    var seed = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, tag.version + ":" + phone);
    var arm = (seed[0] & 255) < 128 ? "full" : "medium";
    var hash = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, text).slice(0, 8)
      .map(function(n) { return (n + 256).toString(16).slice(-2); }).join("");
    var messageId = "initial-" + row + "-" + hash;
    if (arm !== tag.assigned_arm || messageId !== outboxRow[3] || "render-" + messageId !== outboxRow[2])
      return "Initial opener trial assignment or message changed";
    var sheet = getSheet_();
    var current = sheet.getRange(row, 1, 1, 45).getValues()[0];
    var currentStable = String(current[27] || "").trim();
    if ((currentStable !== identity.stable_id && !(enrolling && sheet.getRange(row, 28).getFormula())) ||
        normalizePhone_(current[2]) !== phone || !String(current[0] || "").trim() || !String(current[4] || "").trim() ||
        identity.listing_address !== normalizeWhitespace_(String(current[4])) || text !== initialOpenerCopies_(current)[arm])
      return "Initial opener trial listing or contact changed";
    if ([7,8,9,11,12,13,14,21,22,23,43,44].some(function(k) { return String(current[k] || "").trim(); }) ||
        ["", "N"].indexOf(String(current[10] || "").trim().toUpperCase()) === -1 ||
        ["", "[]"].indexOf(String(current[17] || "").trim()) === -1 ||
        [16,19].some(function(k) { return ["", "FALSE", "NO", "0"].indexOf(String(current[k] || "").trim().toUpperCase()) === -1; }) ||
        String(current[25] || "").indexOf("CODEX_CORRECTED_PHONE_CONTACT_V1") !== -1)
      return "Initial opener trial now has contact or suppression evidence";
    return "";
  } catch (_) { return "Initial opener trial cannot be verified"; }
}

function freezeInitialSmsIdentityV22_(metadata, phone, replyText, messageId, requestId, pendingRows) {
  try {
    var sheet = getSheet_();
    var crmRow = metadata.crm_row;
    var cell = sheet.getRange(crmRow, 28);
    var formula = String(cell.getFormula() || "");
    var stableId = metadata.stable_id;
    var timestampId = /^\d{1,2}\/\d{1,2}\/\d{4} \d{1,2}:\d{2}:\d{2}$/.test(stableId);
    if (!formula && !timestampId) return { ok: true };
    var recognizedFormula = new RegExp('^\\s*=\\s*IF\\s*\\(\\s*\\$?D\\$?' + crmRow +
      '\\s*<>\\s*""\\s*,\\s*NOW\\s*\\(\\s*\\)\\s*,\\s*""\\s*\\)\\s*$', "i").test(formula);
    var fail = function(reason) { return { ok: false, queued: false, error: reason }; };
    if (!timestampId || (formula ? !recognizedFormula :
        String(cell.getValue()) !== stableId || String(cell.getDisplayValue()) !== stableId)) {
      return fail("Initial SMS listing identity formula needs review before outreach");
    }
    var messageMatch = /^initial-([0-9]+)-[0-9a-f]{16}$/.exec(messageId);
    if (!messageMatch || Number(messageMatch[1]) !== crmRow ||
        ["render-" + messageId, "scheduler-" + messageId].indexOf(requestId) === -1) {
      return fail("Initial SMS identity cannot be bound to this request");
    }
    var values = sheet.getDataRange().getValues();
    var current = values[crmRow - 1];
    if (!current || normalizePhone_(current[2]) !== phone || !String(current[0] || "").trim() ||
        !String(current[4] || "").trim() || !String(current[3] || "").trim()) {
      return fail("Initial SMS current contact or property could not be verified");
    }
    var expectedText = "Hey " + current[0] + ", this is Yoni Kutler with Crisp Short Sales. I saw " + current[4] +
      " listed as a short sale. I can take the lender paperwork, calls, and follow-up off your plate. " +
      "There's no service fee to you or the seller; my fee is buyer-paid at closing. " +
      "Are you handling the lender side yourself, or do you already have help?";
    var approved = initialOpenerCopies_(current);
    var approvedText = approved.addressFree;
    var addressedText = approved.full;
    // Preserve frozen address-free copy and the same exact internal property binding.
    var approvedWithProperty = (replyText === normalizeWhitespace_(approvedText) ||
      replyText === normalizeWhitespace_(addressedText) ||
      (metadata.opener_comparison && metadata.opener_comparison.assigned_arm === "medium" && replyText === approved.medium)) &&
      normalizeWhitespace_(String(metadata.listing_address || "")) === normalizeWhitespace_(String(current[4]));
    if (replyText !== normalizeWhitespace_(expectedText) && !approvedWithProperty) {
      return fail("Initial SMS opener does not exactly match the current agent and property");
    }
    var displays = sheet.getRange(2, 28, values.length - 1, 1).getDisplayValues();
    for (var i = 1; i < values.length; i++) {
      if (i === crmRow - 1) continue;
      if (normalizePhone_(values[i][2]) === phone || String(values[i][27] || "").trim() === stableId ||
          String(displays[i - 1][0] || "").trim() === stableId) {
        return fail("Initial SMS listing identity or phone is not unique");
      }
    }
    var hasPriorAttempt = (pendingRows || []).some(function(row) {
      if (normalizePhone_(row[4]) === phone) return true;
      var match = /^__[a-z_]+__:(\{.*\})$/.exec(String(row[6] || ""));
      if (!match) return false;
      try { return String(JSON.parse(match[1]).stable_id || "").trim() === stableId; } catch (_) { return false; }
    });
    if (hasPriorAttempt) return fail("Initial SMS identity has a previous attempt that needs reconciliation");
    var obj = {};
    values[0].forEach(function(header, column) { obj[header] = current[column]; });
    var contactColumns = [7, 8, 9, 11, 12, 13, 14, 22, 23];
    var contacted = contactColumns.some(function(column) { return String(current[column] || "").trim() !== ""; });
    if (contacted || ["", "N"].indexOf(String(current[10] || "").trim().toUpperCase()) === -1 ||
        String(obj[HEADERS.human_override] || "").toUpperCase() === "TRUE" ||
        String(obj[HEADERS.handoff_flag] || "").toUpperCase() === "TRUE" ||
        String(obj[HEADERS.last_message_id] || "").trim() || String(obj[HEADERS.last_inbound_text] || "").trim() ||
        String(obj[HEADERS.history_json] || "").trim() || hasPendingSmsTakeoverV11_(phone)) {
      return fail("Initial SMS identity has existing contact or handoff evidence");
    }
    var inbound = getSmsSpreadsheet_().getSheetByName("sms_inbound_queue");
    if (!inbound) throw new Error("Inbound queue is unavailable");
    if (inbound.getLastRow() > 1 && inbound.getRange(2, 1, inbound.getLastRow() - 1, 8).getValues().some(function(row) {
      return normalizePhone_(row[5]) === phone;
    })) return fail("Initial SMS identity has an inbound message that needs review");
    var sameRow = function(candidate) {
      return current.every(function(value, column) {
        return column === 27 || String(value == null ? "" : value) === String(candidate[column] == null ? "" : candidate[column]);
      });
    };
    if (String(cell.getFormula() || "") !== formula ||
        !sameRow(sheet.getRange(crmRow, 1, 1, current.length).getValues()[0])) {
      return fail("Initial SMS contact changed during identity verification");
    }
    // Keep the caller's ID so receipts and future reminders reference the same
    // episode, but remove NOW() before the first outbox record can be claimed.
    if (formula) {
      cell.setNumberFormat("@");
      cell.setValue(stableId);
    }
    if (cell.getFormula() || String(cell.getValue()) !== stableId || String(cell.getDisplayValue()) !== stableId ||
        !sameRow(sheet.getRange(crmRow, 1, 1, current.length).getValues()[0])) {
      throw new Error("Initial SMS identity literal readback failed");
    }
    return { ok: true };
  } catch (_) {
    return { ok: false, queued: false, retryable: true, error: "Initial SMS listing identity could not be safely frozen" };
  }
}

function enqueueInitialSmsV13_(body, webhookRequestId) {
  var sourceMute = ownerMutedSmsResponseV28_(body && body.phone);
  if (sourceMute) return sourceMute;
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = normalizeWhitespace_(String(body && (body.reply_text || body.message) || ""));
  var crmRow = Number(body && body.crm_row || body && body.row || 0);
  var messageId = String(body && body.message_id || "").trim();
  var requestId = String(body && body.request_id || webhookRequestId || Utilities.getUuid()).trim();
  if (phone.length !== 10 || !replyText || !Number.isInteger(crmRow) || crmRow < 2 || !messageId) {
    return { ok: false, queued: false, error: "Initial SMS requires phone, message, CRM row, and message ID" };
  }

  installSmsOutboxTriggers_();
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends") || ss.insertSheet("sms_pending_sends");
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var identity = {
    crm_row: crmRow,
    stable_id: String(body && (body.stable_id || body.zpid || body.listing_id) || "").trim(),
    mark_codex_verified: body.mark_codex_verified !== false
  };
  if (body.listing_address !== undefined) identity.listing_address = normalizeWhitespace_(String(body.listing_address || ""));
  if (body.opener_comparison) identity.opener_comparison = body.opener_comparison;
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) {
    return { ok: false, queued: false, retryable: true, error: "Initial SMS outbox is temporarily busy" };
  }
  try {
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues()
      : [];
    for (var i = rows.length - 1; i >= 0; i--) {
      if (String(rows[i][3] || "") !== messageId) continue;
      var seenInitial = parseInitialSmsIdentityV27_(rows[i]);
      if ((identity.opener_comparison || (seenInitial && seenInitial.opener_comparison)) &&
          (!seenInitial || seenInitial.stable_id !== identity.stable_id || normalizePhone_(rows[i][4]) !== phone ||
           String(rows[i][5] || "") !== replyText)) {
        return { ok: false, queued: false, error: "Initial opener request identity changed" };
      }
      var existingStatus = String(rows[i][1] || "");
      if (["queued", "claimed", "send_started", "sent"].indexOf(existingStatus) !== -1) {
        return {
          ok: true,
          queued: existingStatus !== "sent",
          duplicate: true,
          status: existingStatus,
          request_id: String(rows[i][2] || ""),
          message_id: messageId,
          pending_row: i + 2
        };
      }
    }
    if (identity.opener_comparison || isMediumInitialOpener_(replyText)) {
      var draft = [new Date(), "queued", requestId, messageId, phone, replyText, "__initial_outreach__:" + JSON.stringify(identity)];
      draft[17] = crmRow;
      var hold = initialOpenerHold_(draft, true);
      if (hold) return { ok: false, queued: false, error: hold };
    }
    // Reconciliation must not swap arms or create a second attempt across a
    // rollout boundary, even if the previous request has an uncertain outcome.
    if (rows.some(function(entry) {
      var samePhone = normalizePhone_(entry[4]) === phone;
      if (samePhone && identity.opener_comparison) return true;
      if (!samePhone && (!identity.opener_comparison || String(entry[6]).indexOf(identity.stable_id) < 0)) return false;
      var prior = parseInitialSmsIdentityV27_(entry);
      return !!(prior && (samePhone ? prior.opener_comparison : prior.stable_id === identity.stable_id));
    })) return { ok: false, queued: false, error: "Initial opener has a prior attempt to reconcile" };
    var frozen = freezeInitialSmsIdentityV22_(identity, phone, replyText, messageId, requestId, rows);
    if (!frozen.ok) return frozen;
    var leadState = "";
    try { leadState = String(getSheet_().getRange(crmRow, 7).getDisplayValue() || ""); }
    catch (_) { return { ok: false, queued: false, retryable: true, error: "Initial SMS recipient state could not be read" }; }
    identity.recipient_time_zone = initialSmsRecipientTimeZoneForStateV27_(leadState);
    if (!identity.recipient_time_zone) {
      return { ok: false, queued: false, retryable: true, error: "Initial SMS recipient time zone is unavailable" };
    }
    var localWindow = initialSmsLocalWindowDecisionV27_(identity.recipient_time_zone, new Date());
    var metadata = "__initial_outreach__:" + JSON.stringify(identity);
    var initialPendingRow = [
      new Date(), "queued", requestId, messageId, phone, replyText, metadata,
      "", localWindow.eligible ? new Date() : localWindow.not_before, 0, "", "", "", "", "",
      localWindow.eligible ? "" : localWindow.reason, "", crmRow, ""
    ];
    var initialHoliday = scheduledSmsHolidayPendingDecisionV40_(initialPendingRow, new Date());
    if (initialHoliday) {
      initialPendingRow[8] = new Date(Math.max(new Date(initialPendingRow[8]).getTime(), initialHoliday.not_before.getTime()));
      initialPendingRow[15] = initialHoliday.reason;
    }
    sheet.appendRow(initialPendingRow);
    return {
      ok: true,
      queued: true,
      status: "queued",
      request_id: requestId,
      message_id: messageId,
      pending_row: sheet.getLastRow()
    };
  } finally {
    lock.releaseLock();
  }
}

function getCrmFollowupSmsStatusV18_(body) {
  var requestId = String(body && body.request_id || "").trim();
  var crmOnly = /^render-crm-followup-[0-9a-f]{24}$/.test(requestId);
  var sheetBacked = /^render-followup-[0-9]+-[0-9a-f]{16}$/.test(requestId);
  if (!crmOnly && !sheetBacked) {
    return { ok: false, error: "Invalid CRM follow-up request ID" };
  }
  var sheet = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: false, error: "SMS outbox record not found" };
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
  for (var i = rows.length - 1; i >= 0; i--) {
    if (String(rows[i][2] || "") !== requestId) continue;
    var metadata = String(rows[i][6] || "");
    if (crmOnly && metadata.indexOf("__crm_followup__:") !== 0) break;
    if (sheetBacked && metadata.indexOf("__scheduled_followup__:") !== 0) break;
    return {
      ok: true,
      status: String(rows[i][1] || "unknown"),
      sent_at: rows[i][14] ? new Date(rows[i][14]).toISOString() : null,
      error: String(rows[i][15] || ""),
    };
  }
  return { ok: false, error: "SMS outbox record not found" };
}

function enqueueFollowupSmsV13_(body, webhookRequestId) {
  var sourceMute = ownerMutedSmsResponseV28_(body && body.phone);
  if (sourceMute) return sourceMute;
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = normalizeWhitespace_(String(body && (body.reply_text || body.message) || ""));
  var crmRow = Number(body && body.crm_row || body && body.row || 0);
  var crmProspectId = String(body && body.crm_prospect_id || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var requestId = String(body && body.request_id || webhookRequestId || Utilities.getUuid()).trim();
  var hasSheetRow = Number.isInteger(crmRow) && crmRow >= 2;
  var hasCrmProspect = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(crmProspectId);
  if (phone.length !== 10 || !replyText || !messageId || hasSheetRow === hasCrmProspect) {
    return { ok: false, queued: false, error: "Follow-up SMS requires phone, message, message ID, and exactly one CRM identity" };
  }
  var videoContext = null;
  if (isLenderReviewText_(replyText) && !hasVideoFollowupContextV19_(body)) {
    return { ok: false, queued: false, error: "Review follow-up requires a scheduled episode" };
  }
  if (hasVideoFollowupContextV19_(body)) {
    videoContext = validateVideoFollowupContextV19_(body, true);
    if (!videoContext.ok) return { ok: false, queued: false, retryable: !!videoContext.retryable, error: videoContext.reason };
  }

  installSmsOutboxTriggers_();
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends") || ss.insertSheet("sms_pending_sends");
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var metadata = videoContext
    ? "__scheduled_followup__:" + JSON.stringify(videoContext.metadata)
    : hasSheetRow
    ? "__scheduled_followup__:" + JSON.stringify({
      crm_row: crmRow,
      stable_id: String(body && (body.stable_id || body.zpid || body.listing_id) || "").trim()
    })
    : "__crm_followup__:" + JSON.stringify({ crm_prospect_id: crmProspectId, phone: phone });
  if (videoContext) {
    // This read is only a data-warming hint; the frozen episode is read again
    // and fully validated under the lock before any enqueue decision.
    try {
      var warmRows = sheet.getLastRow() > 1
        ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues() : [];
      var warmFrozen = findFrozenVideoFollowupV19_(warmRows, videoContext.metadata, phone, messageId);
      if (warmFrozen && warmFrozen.ok && warmFrozen.status !== "sent") {
        prewarmVideoFollowupPronunciationV24_(parseVideoFollowupMetadataV19_(warmRows[warmFrozen.pending_row - 2]));
      }
    } catch (_) { /* The locked fresh read remains authoritative. */ }
  }
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) {
    return { ok: false, queued: false, retryable: true, error: "Follow-up SMS outbox is temporarily busy" };
  }
  var previousCacheOnly = VIDEO_PRONUNCIATION_CACHE_ONLY_V24_;
  VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = true;
  try {
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues()
      : [];
    if (hasSheetRow && /^scheduler-/.test(requestId)) {
      var crossover;
      try {
        crossover = findVideoFollowupCrossoverV19_(rows, body, videoContext && videoContext.metadata, phone);
      } catch (_) {
        return { ok: false, queued: false, retryable: true, error: "Existing follow-up identity could not be verified" };
      }
      if (crossover) return crossover;
    }
    if (videoContext) {
      var frozen = findFrozenVideoFollowupV19_(rows, videoContext.metadata, phone, messageId);
      if (frozen) {
        if (frozen.ok && frozen.status !== "sent") {
          var stored = rows[frozen.pending_row - 2];
          var storedBody = Object.assign({}, parseVideoFollowupMetadataV19_(stored), {
            phone: stored[4], message_id: stored[3], request_id: stored[2], reply_text: stored[5]
          });
          var stillEligible = hasValidVideoFollowupSpeechProofV21_(storedBody, storedBody)
            ? checkVideoFollowupEligibilityV19_(storedBody, { pendingRows: rows, ignoreOwnKey: true })
            : { eligible: false, retryable: true, reason: "Personalized video spoken-name proof is missing or invalid" };
          if (!stillEligible.eligible) {
            frozen.ok = false;
            frozen.queued = false;
            frozen.error = stillEligible.reason;
            frozen.retryable = !!stillEligible.retryable;
          }
        }
        return frozen;
      }
      var eligibility = checkVideoFollowupEligibilityV19_(body, { pendingRows: rows });
      if (!eligibility.eligible) return { ok: false, queued: false, retryable: !!eligibility.retryable, error: eligibility.reason };
      crmRow = eligibility.crm_row;
      videoContext.metadata.crm_row = crmRow;
      if (isLenderReviewText_(replyText)) {
        // The text-only arm has no media job to pin its initial SMS receipt.
        // Use the receipt resolved under this lock, never a scheduled row alone.
        if (!eligibility.initial_receipt) {
          return { ok: false, queued: false, retryable: true, error: "Review follow-up requires a verified initial receipt" };
        }
        videoContext.metadata.initial_receipt = eligibility.initial_receipt;
        videoContext.metadata.audit_contract = "followup-decision-v1";
      }
      metadata = "__scheduled_followup__:" + JSON.stringify(videoContext.metadata);
    }
    for (var i = rows.length - 1; i >= 0; i--) {
      if (String(rows[i][3] || "") !== messageId) continue;
      var existingStatus = String(rows[i][1] || "");
      var terminalOrUncertainCrmSend = hasCrmProspect &&
        ["receipt_pending", "uncertain", "failed", "superseded"].indexOf(existingStatus) !== -1;
      if (["queued", "claimed", "send_started", "sent"].indexOf(existingStatus) !== -1 || terminalOrUncertainCrmSend) {
        return {
          ok: !terminalOrUncertainCrmSend,
          queued: existingStatus !== "sent",
          duplicate: true,
          status: existingStatus,
          error: terminalOrUncertainCrmSend ? "Prior CRM SMS needs review before another send" : "",
          request_id: String(rows[i][2] || ""),
          message_id: messageId,
          pending_row: i + 2
        };
      }
    }
    var followupPendingRow = [
      new Date(), "queued", requestId, messageId, phone, replyText, metadata,
      "", new Date(), 0, "", "", "", "", "", "", "", crmRow, ""
    ];
    var followupHoliday = scheduledSmsHolidayPendingDecisionV40_(followupPendingRow, new Date());
    if (followupHoliday) {
      followupPendingRow[8] = followupHoliday.not_before;
      followupPendingRow[15] = followupHoliday.reason;
    }
    sheet.appendRow(followupPendingRow);
    if (typeof noteSmsStorageWriteV37_ === "function") noteSmsStorageWriteV37_(requestId);
    return {
      ok: true,
      queued: true,
      status: "queued",
      request_id: requestId,
      message_id: messageId,
      pending_row: sheet.getLastRow()
    };
  } finally {
    VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = previousCacheOnly;
    lock.releaseLock();
  }
}

function hasVideoFollowupContextV19_(body) {
  return ["followup_key", "initial_sent_at", "video_variant", "video_job_id", "video_speech_proof", "initial_receipt", "audit_contract", "receipt_selection_version"]
    .some(function(key) { return Object.prototype.hasOwnProperty.call(body || {}, key); }) ||
    /^followup-video-/.test(String(body && body.message_id || ""));
}

function isOwnerVideoProbeRowV20_(row) {
  return String(row && row[6] || "").indexOf("__owner_video_probe__:") === 0 ||
    /^owner-video-probe-/.test(String(row && row[3] || "")) ||
    /^owner-video-probe-request-/.test(String(row && row[2] || ""));
}

function ownerVideoProbeInputV20_(body, statusOnly, allowLegacyMessage) {
  var allowed = statusOnly ? ["action", "token", "phone", "probe_nonce"] :
    ["action", "token", "phone", "probe_nonce", "video_url", "message", "first_name"];
  if (!body || Object.keys(body).some(function(key) { return allowed.indexOf(key) === -1; }) ||
      !/^(?:\+?1)?9542053205$/.test(String(body.phone || "")) ||
      !/^[0-9a-f]{32}$/.test(String(body.probe_nonce || ""))) {
    return { ok: false, reason: "Exact owner phone and 32-character lowercase hex probe nonce are required" };
  }
  var hasName = Object.prototype.hasOwnProperty.call(body, "first_name");
  var firstName = hasName ? body.first_name : "Jim";
  if (!statusOnly && (typeof firstName !== "string" || firstName.length < 2 || firstName.length > 32 ||
      !/^\p{L}+(?:['-]\p{L}+){0,2}$/u.test(firstName) ||
      ["unknown", "agent", "there", "test"].indexOf(firstName.toLowerCase()) !== -1)) {
    return { ok: false, reason: "Owner probe requires a valid single first name" };
  }
  var videoUrl = String(body.video_url || "");
  var message = "Hey " + firstName + ", it's Yoni Kutler with Crisp Short Sales. Here's a quick video to put a face to my text. Happy to help if you have questions.\n" + videoUrl;
  var legacyMessage = !!allowLegacyMessage && body.message === "Owner video test: " + videoUrl;
  if (!statusOnly && (!/^https:\/\/go\.crispshortsales\.com\/v\/[0-9a-f]{32}$/.test(videoUrl) ||
      (Object.prototype.hasOwnProperty.call(body, "message") && body.message !== message && !legacyMessage))) {
    return { ok: false, reason: "Owner probe requires the exact branded video URL and fixed test message" };
  }
  return { ok: true, phone: "9542053205", probe_nonce: body.probe_nonce, video_url: videoUrl, first_name: firstName,
    message: message, legacy_message: legacyMessage, request_id: "owner-video-probe-request-" + body.probe_nonce,
    message_id: "owner-video-probe-" + body.probe_nonce };
}

function ownerVideoProbeStaleReasonV20_(row, allowExpired) {
  if (String(row[6] || "").indexOf("__owner_video_probe__:") !== 0) return "Owner video probe metadata is invalid";
  var metadata;
  try { metadata = JSON.parse(String(row[6] || "").replace(/^__owner_video_probe__:/, "")); }
  catch (_) { return "Owner video probe metadata is invalid"; }
  if (!metadata || typeof metadata !== "object") return "Owner video probe metadata is invalid";
  var inputBody = { phone: row[4], probe_nonce: metadata.probe_nonce,
    video_url: metadata.video_url, message: row[5] };
  if (Object.prototype.hasOwnProperty.call(metadata, "first_name")) inputBody.first_name = metadata.first_name;
  var input = ownerVideoProbeInputV20_(inputBody, false, true);
  var created = new Date(row[0]).getTime();
  var expires = new Date(metadata.expires_at).getTime();
  if (!input.ok || row[2] !== input.request_id || row[3] !== input.message_id || row[16] || row[17] ||
      !created || !expires || expires - created !== 30 * 60 * 1000 || created > Date.now() + 60000) {
    return "Owner video probe identity is invalid";
  }
  return !allowExpired && Date.now() >= expires ? "Owner video probe expired before handset send" : "";
}

function ownerVideoProbeStatusV20_(row, rowNumber) {
  return { ok: true, owner_video_probe: true, found: true, pending_row: rowNumber,
    request_id: row[2], message_id: row[3], phone: row[4], message: row[5], status: row[1],
    created_at: new Date(row[0]).toISOString(), sent_at: row[14] ? new Date(row[14]).toISOString() : "",
    expires_at: new Date(new Date(row[0]).getTime() + 30 * 60 * 1000).toISOString() };
}

function getOwnerVideoProbeStatusV20_(body) {
  var input = ownerVideoProbeInputV20_(body, true);
  if (!input.ok) return input;
  var sheet = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: true, found: false, owner_video_probe: true };
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
  for (var i = rows.length - 1; i >= 0; i--) {
    if (rows[i][2] !== input.request_id && rows[i][3] !== input.message_id) continue;
    var invalid = ownerVideoProbeStaleReasonV20_(rows[i], true);
    return invalid ? { ok: false, reason: invalid } : ownerVideoProbeStatusV20_(rows[i], i + 2);
  }
  return { ok: true, found: false, owner_video_probe: true };
}

function enqueueOwnerVideoProbeV20_(body) {
  var input = ownerVideoProbeInputV20_(body, false, true);
  if (!input.ok) return input;
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, retryable: true, reason: "Owner video probe outbox is busy" };
  try {
    var sheet = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
    if (!sheet) return { ok: false, reason: "Existing SMS outbox is required" };
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues() : [];
    for (var i = rows.length - 1; i >= 0; i--) {
      if (rows[i][2] !== input.request_id && rows[i][3] !== input.message_id) continue;
      var invalid = ownerVideoProbeStaleReasonV20_(rows[i], true);
      if (invalid) return { ok: false, reason: invalid };
      var frozenMetadata = JSON.parse(String(rows[i][6]).replace(/^__owner_video_probe__:/, ""));
      var frozenName = Object.prototype.hasOwnProperty.call(frozenMetadata, "first_name") ? frozenMetadata.first_name : "Jim";
      if (Object.prototype.hasOwnProperty.call(body, "first_name") && input.first_name !== frozenName) {
        return { ok: false, duplicate: true, payload_frozen: true,
          reason: "Owner probe first name does not match the existing nonce" };
      }
      // Every state freezes the first body and original expiry, including an unknown send outcome.
      return Object.assign(ownerVideoProbeStatusV20_(rows[i], i + 2), { duplicate: true, payload_frozen: true });
    }
    // Old request bodies may reconcile an existing nonce, never create a fresh old-copy SMS.
    if (input.legacy_message) return { ok: false, reason: "Legacy owner probe text requires an existing nonce" };
    var now = new Date();
    var row = new Array(SMS_PENDING_SEND_HEADERS_.length).fill("");
    row[0] = now; row[1] = "queued"; row[2] = input.request_id; row[3] = input.message_id;
    row[4] = input.phone; row[5] = input.message; row[8] = now; row[9] = 0;
    row[6] = "__owner_video_probe__:" + JSON.stringify({ probe_nonce: input.probe_nonce,
      video_url: input.video_url, first_name: input.first_name,
      expires_at: new Date(now.getTime() + 30 * 60 * 1000).toISOString() });
    sheet.appendRow(row);
    return Object.assign(ownerVideoProbeStatusV20_(row, sheet.getLastRow()), { queued: true });
  } finally { lock.releaseLock(); }
}

function validateOwnerVideoProbeReceiptV20_(row, body, rowNumber) {
  var invalid = ownerVideoProbeStaleReasonV20_(row, true);
  var startedAt = new Date(row[13]).getTime();
  var createdAt = new Date(row[0]).getTime();
  if (invalid || ["send_started", "sent", "uncertain"].indexOf(String(row[1])) === -1 ||
      !startedAt || startedAt < createdAt || startedAt >= createdAt + 30 * 60 * 1000 || !row[10] ||
      String(body.request_id || body.sms_request_id || "") !== row[2] ||
      String(body.message_id || "") !== row[3] || normalizePhone_(body.phone) !== "9542053205" ||
      String(body.lease_token || "") !== row[10] || String(body.reply_text || "") !== row[5]) {
    return { ok: false, owner_video_probe: true, reason: invalid || "Owner probe receipt requires the exact started send and lease" };
  }
  return { ok: true, send_kind: "owner_video_probe", pending_row: rowNumber,
    already_sent: row[1] === "sent", canonical_phone: row[4], canonical_reply_text: row[5],
    correlation_mode: "exact_owner_probe_lease", crm_row: 0, send_metadata: row[6] };
}

function completeOwnerVideoProbeV20_(body) {
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, retryable: true, owner_video_probe: true, reason: "Owner probe receipt is busy" };
  try {
    var sheet = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
    if (!sheet || sheet.getLastRow() < 2) return { ok: false, reason: "Owner probe outbox is unavailable" };
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
    for (var i = rows.length - 1; i >= 0; i--) {
      if (rows[i][2] !== String(body.request_id || body.sms_request_id || "")) continue;
      var correlation = validateOwnerVideoProbeReceiptV20_(rows[i], body, i + 2);
      if (!correlation.ok) return correlation;
      if (correlation.already_sent) return Object.assign(ownerVideoProbeStatusV20_(rows[i], i + 2), { duplicate: true });
      var sent = rows[i].slice();
      sent[1] = "sent"; sent[7] = ""; sent[14] = new Date(); sent[15] = "";
      sheet.getRange(i + 2, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([sent]);
      return ownerVideoProbeStatusV20_(sent, i + 2);
    }
    return { ok: false, owner_video_probe: true, reason: "Owner probe receipt did not match" };
  } finally { lock.releaseLock(); }
}

function parseVideoFollowupMetadataV19_(row) {
  if (String(row && row[6] || "").indexOf("__scheduled_followup__:") !== 0) return null;
  try {
    var metadata = JSON.parse(String(row[6]).replace(/^__scheduled_followup__:/, ""));
    return hasVideoFollowupContextV19_(metadata) ? metadata : null;
  } catch (_) { return null; }
}

function normalizeVideoFollowupFirstNameV19_(value) {
  // Match the video worker's Unicode/apostrophe normalization without guessing names.
  return String(value || "").normalize("NFKC").replace(/[\u2018\u2019\u02bc]/g, "'").trim();
}

function isReviewedVideoPronunciationPairV24_(foldedName, observed) {
  return [["kathryn", "katherine"], ["nikki", "nicky"],
    ["cydney", "sydney"], ["brook", "brooke"]].some(function(group) {
    return group.indexOf(foldedName) !== -1 && group.indexOf(observed) !== -1;
  });
}

function isDirectedVideoPronunciationVariantV25_(foldedName, observed) {
  var variants = { colin: ["collin"], sheikh: ["shake"] };
  return Object.prototype.hasOwnProperty.call(variants, foldedName) &&
    variants[foldedName].indexOf(observed) !== -1;
}

function prewarmVideoFollowupPronunciationV24_(metadata) {
  var proof = metadata && metadata.video_speech_proof;
  if (VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ || !metadata || metadata.video_variant !== "video" ||
      !proof || ["spoken-greeting-tiny-en-v4", "spoken-greeting-tiny-en-v5"].indexOf(proof.policy_version) === -1) return false;
  if (typeof VIDEO_PRONUNCIATION_LEXICON_V24_CACHE_ !== "undefined" &&
      VIDEO_PRONUNCIATION_LEXICON_V24_CACHE_) return true;
  var name = normalizeVideoFollowupFirstNameV19_(metadata.first_name)
    .toLowerCase().replace(/\u00df/g, "ss").replace(/\u03c2/g, "\u03c3");
  var phrase = proof.normalized_transcript;
  if (phrase === "hey " + name || (typeof phrase === "string" && phrase.indexOf("hey ") === 0 &&
      (isReviewedVideoPronunciationPairV24_(name, phrase.slice(4)) ||
       (proof.policy_version === "spoken-greeting-tiny-en-v5" &&
        isDirectedVideoPronunciationVariantV25_(name, phrase.slice(4)))))) return false;
  // Warm only immutable data, never a proof/eligibility result. One attempt per
  // request is enough; failed data remains unavailable at the locked check.
  try { videoPronunciationLexiconV24_(); } catch (_) { /* Fail closed during validation. */ }
  return true;
}

function matchesVideoGeneralPronunciationV24_(foldedName, phrase) {
  if (typeof phrase !== "string" || phrase.length > 512 || phrase.normalize("NFKC") !== phrase) return false;
  var match = phrase.match(/^hey (\p{L}+(?:[-']\p{L}+){0,2}(?: \p{L}+(?:[-']\p{L}+){0,2}){0,3})$/u);
  if (!match) return false;
  var tokens = match[1].split(" ");
  if (tokens.some(function(token) { return token.length > 32; }) ||
      (tokens.length > 1 && tokens.indexOf("hey") !== -1)) return false;
  try {
    var manifest = videoPronunciationLexiconManifestV24_();
    if (!manifest || manifest.json_sha256 !== "e47b99c5c03266ec49f5b5164853abb007d603e324b72c630c3c49ad8e6844df") {
      return false;
    }
    if (typeof VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ !== "undefined" && VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ &&
        (typeof VIDEO_PRONUNCIATION_LEXICON_V24_CACHE_ === "undefined" || !VIDEO_PRONUNCIATION_LEXICON_V24_CACHE_)) {
      return false;
    }
    var lexicon = videoPronunciationLexiconV24_();
    if (!lexicon || !Object.prototype.hasOwnProperty.call(lexicon, foldedName)) return false;
    var expected = lexicon[foldedName];
    if (typeof expected !== "string" || !expected) return false;
    var observed = [];
    for (var i = 0; i < tokens.length; i++) {
      if (!Object.prototype.hasOwnProperty.call(lexicon, tokens[i])) return false;
      var phones = lexicon[tokens[i]];
      if (typeof phones !== "string" || !phones) return false;
      observed.push(phones);
    }
    var observedSequence = observed.join(" ");
    if (expected.split(" ").length > 64 || observedSequence.split(" ").length > 64) return false;
    return expected === observedSequence;
  } catch (_) {
    // A missing or altered immutable asset makes v4 unavailable, never permissive.
    return false;
  }
}

function matchesVideoFollowupSpeechPolicyV22_(proof, foldedName) {
  var config;
  var exact = proof.normalized_transcript === "hey " + foldedName;
  if (proof.policy_version === "exact-greeting-tiny-en-v1") {
    config = "f1a2b9866f0576c6500f760d0b58b7a29ed8acf9d337aacc0c66c134ad39e9ca";
    if (!exact) return false;
  } else if (proof.policy_version === "spoken-greeting-tiny-en-v2") {
    config = "b3a1b5798d53032e5c23da361c467141c1cfd502a8def78e8d3ddeaabde2322e";
    if (!exact) {
      var phrase = proof.normalized_transcript;
      if (typeof phrase !== "string" || phrase.indexOf("hey ") !== 0) return false;
      var observed = phrase.slice(4);
      var groups = [["kathryn", "katherine"], ["nikki", "nicky"]];
      if (!groups.some(function(group) {
        return group.indexOf(foldedName) !== -1 && group.indexOf(observed) !== -1;
      })) return false;
    }
  } else if (proof.policy_version === "spoken-greeting-tiny-en-v3") {
    config = "bb77463c65987cdf07caef001a49d29cb70a93ee7372e7e9edcacd07fde5fea3";
    if (!exact) {
      var pronunciationPhrase = proof.normalized_transcript;
      if (typeof pronunciationPhrase !== "string" || pronunciationPhrase.indexOf("hey ") !== 0) return false;
      var pronunciationObserved = pronunciationPhrase.slice(4);
      var pronunciationGroups = [["kathryn", "katherine"], ["nikki", "nicky"],
        ["cydney", "sydney"], ["brook", "brooke"]];
      if (!pronunciationGroups.some(function(group) {
        return group.indexOf(foldedName) !== -1 && group.indexOf(pronunciationObserved) !== -1;
      })) return false;
    }
  } else if (proof.policy_version === "spoken-greeting-tiny-en-v4" ||
      proof.policy_version === "spoken-greeting-tiny-en-v5") {
    config = proof.policy_version === "spoken-greeting-tiny-en-v5"
      ? "060ec33e383b742872a129c3652143f658313851fd61594cec243789b5dcb8fd"
      : "e61b237ccaa3f4cccb369f0a88b1f9d0d4e01838242d9b74e90c8ed4891f03a2";
    if (proof.config_sha256 !== config ||
        proof.model_id !== "Systran/faster-whisper-tiny.en" ||
        proof.model_revision !== "0d3d19a32d3338f10357c0889762bd8d64bbdeba" ||
        proof.model_manifest_sha256 !== "9f995ad3147f0799b2babb9e84926a53bca82d888d5fb6558d925f38dd2b78ee") {
      return false;
    }
    if (!exact) {
      var generalPhrase = proof.normalized_transcript;
      if (typeof generalPhrase !== "string" || generalPhrase.indexOf("hey ") !== 0) return false;
      var generalObserved = generalPhrase.slice(4);
      var reviewed = isReviewedVideoPronunciationPairV24_(foldedName, generalObserved);
      if (proof.policy_version === "spoken-greeting-tiny-en-v5" &&
          isDirectedVideoPronunciationVariantV25_(foldedName, generalObserved)) reviewed = true;
      if (!reviewed && !matchesVideoGeneralPronunciationV24_(foldedName, generalPhrase)) return false;
    }
  } else { return false; }
  // Bind each policy to its exact decoder configuration; legacy proofs never
  // inherit the new spelling rule, and no model or threshold fallback is allowed.
  return proof.config_sha256 === config &&
    proof.model_id === "Systran/faster-whisper-tiny.en" &&
    proof.model_revision === "0d3d19a32d3338f10357c0889762bd8d64bbdeba" &&
    proof.model_manifest_sha256 === "9f995ad3147f0799b2babb9e84926a53bca82d888d5fb6558d925f38dd2b78ee";
}

function hasValidVideoPronunciationLineageV23_(proof, name) {
  if (proof.verification_method !== "planned-aac-lineage-v2" ||
      proof.verification_config_sha256 !== "45aa4b4c344179321d82eaf66ab0c36bcaa7cf8f56b48b07f9b63423bc2a6cf5") {
    return false;
  }
  var lineage = proof.audio_lineage;
  if (!lineage || typeof lineage !== "object" || Array.isArray(lineage) || lineage.accepted !== true ||
      lineage.lineage_version !== "planned-aac-same-take-v1" ||
      lineage.first_name !== name || lineage.final_media_sha256 !== proof.media_sha256 ||
      lineage.checked_audio_sha256 !== proof.source_audio_sha256 ||
      lineage.greeting_seconds !== proof.greeting_seconds) return false;
  var hashFields = ["manifest_sha256", "planned_audio_sha256", "final_media_sha256",
    "checked_audio_sha256", "full_pcm_sha256", "greeting_pcm_sha256",
    "aac_track_sha256", "speech_proof_sha256"];
  if (!hashFields.every(function(field) {
    return /^[0-9a-f]{64}$/.test(String(lineage[field] || ""));
  })) return false;
  // The authenticated worker verifies the digest and same-take audio before
  // issuing this proof. Recomputing Python's JSON digest here would reject
  // valid proofs when the runtimes serialize finite numbers differently.
  return true;
}

function hasValidVideoGeneralPronunciationLineageV24_(proof, name) {
  if (proof.verification_method !== "planned-aac-lineage-v3" ||
      proof.verification_config_sha256 !== "3d70d23288207ff942cc5385ee6a926eb529434e950e4f4345e333f944500e25") {
    return false;
  }
  var lineage = proof.audio_lineage;
  if (!lineage || typeof lineage !== "object" || Array.isArray(lineage) || lineage.accepted !== true ||
      lineage.lineage_version !== "planned-aac-same-take-v1" ||
      lineage.first_name !== name || lineage.final_media_sha256 !== proof.media_sha256 ||
      lineage.checked_audio_sha256 !== proof.source_audio_sha256 ||
      lineage.greeting_seconds !== proof.greeting_seconds) return false;
  var hashFields = ["manifest_sha256", "planned_audio_sha256", "final_media_sha256",
    "checked_audio_sha256", "full_pcm_sha256", "greeting_pcm_sha256",
    "aac_track_sha256", "speech_proof_sha256"];
  if (!hashFields.every(function(field) {
    return /^[0-9a-f]{64}$/.test(String(lineage[field] || ""));
  })) return false;
  return true;
}

function hasValidVideoDirectedPronunciationLineageV25_(proof, name) {
  if (proof.verification_method !== "planned-aac-lineage-v4" ||
      proof.verification_config_sha256 !== "528159aa9b387b42fbc0a4987953e5e46fd36e808ee098a677b5f8cab5ba7592") {
    return false;
  }
  var lineage = proof.audio_lineage;
  if (!lineage || typeof lineage !== "object" || Array.isArray(lineage) || lineage.accepted !== true ||
      lineage.lineage_version !== "planned-aac-same-take-v1" ||
      lineage.first_name !== name || lineage.final_media_sha256 !== proof.media_sha256 ||
      lineage.checked_audio_sha256 !== proof.source_audio_sha256 ||
      lineage.greeting_seconds !== proof.greeting_seconds) return false;
  var hashFields = ["manifest_sha256", "planned_audio_sha256", "final_media_sha256",
    "checked_audio_sha256", "full_pcm_sha256", "greeting_pcm_sha256",
    "aac_track_sha256", "speech_proof_sha256"];
  if (!hashFields.every(function(field) {
    return /^[0-9a-f]{64}$/.test(String(lineage[field] || ""));
  })) return false;
  return true;
}

function hasValidVideoFollowupSpeechProofV21_(body, metadata) {
  if (metadata.receipt_selection_version !== undefined &&
      (metadata.receipt_selection_version !== "receipt-owned-selection-v1" || !metadata.video_job_id ||
       !validateVideoInitialReceiptV26_(metadata.initial_receipt, metadata, normalizePhone_(body.phone)))) return false;
  var auditMarked = metadata.initial_receipt !== undefined || metadata.audit_contract !== undefined ||
    metadata.decision_evidence !== undefined;
  if (auditMarked && (metadata.audit_contract !== "followup-decision-v1" ||
      !validateVideoInitialReceiptV26_(metadata.initial_receipt, metadata, normalizePhone_(body.phone)))) return false;
  if (metadata.video_variant !== "video") return true;
  var proof = metadata.video_speech_proof;
  var evidenceMarked = auditMarked ||
    proof && ["evidence_version", "evidence_contract", "evidence_sha256"].some(function(field) { return proof[field] !== undefined; });
  if (evidenceMarked && (metadata.audit_contract !== "followup-decision-v1" ||
      !validateVideoInitialReceiptV26_(metadata.initial_receipt, metadata, normalizePhone_(body.phone)) || !proof ||
      proof.evidence_version !== "same-take-evidence-v1" ||
      proof.evidence_contract !== "same-take-evidence-required-v1" ||
      !/^[0-9a-f]{64}$/.test(String(proof.evidence_sha256 || "")))) return false;
  var name = normalizeVideoFollowupFirstNameV19_(metadata.first_name);
  var foldedName = name.toLowerCase().replace(/\u00df/g, "ss").replace(/\u03c2/g, "\u03c3");
  if (name.length < 2 || name.length > 32 || !/^\p{L}+(?:[-']\p{L}+){0,2}$/u.test(name) ||
      ["agent", "unknown", "there", "test"].indexOf(foldedName) !== -1 ||
      !proof || typeof proof !== "object" || Array.isArray(proof) || proof.accepted !== true ||
      !matchesVideoFollowupSpeechPolicyV22_(proof, foldedName) || proof.expected_name !== name ||
      proof.video_job_id !== metadata.video_job_id || proof.followup_key !== metadata.followup_key ||
      proof.stable_id !== metadata.stable_id || proof.phone !== normalizePhone_(body.phone) ||
      !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(String(proof.initial_sent_at || "")) ||
      Date.parse(proof.initial_sent_at) !== Date.parse(metadata.initial_sent_at) ||
      !/^[0-9a-f]{64}$/.test(String(proof.source_audio_sha256 || "")) ||
      !/^[0-9a-f]{64}$/.test(String(proof.media_sha256 || "")) ||
      typeof proof.greeting_seconds !== "number" || !isFinite(proof.greeting_seconds) ||
      proof.greeting_seconds < 0.5 || proof.greeting_seconds > 2.5 ||
      !Array.isArray(proof.confidence) || proof.confidence.length < 1 || proof.confidence.length > 8) return false;
  // v3 is only issued by the immutable planned-audio v2 pipeline. Requiring
  // its complete lineage tuple prevents a stripped proof from widening the
  // older direct/v1 cohort. Existing v1/v2 payloads retain their prior gate.
  if (proof.policy_version === "spoken-greeting-tiny-en-v3" &&
      !hasValidVideoPronunciationLineageV23_(proof, name)) return false;
  if (proof.policy_version === "spoken-greeting-tiny-en-v4" &&
      !hasValidVideoGeneralPronunciationLineageV24_(proof, name)) return false;
  if (proof.policy_version === "spoken-greeting-tiny-en-v5" &&
      !hasValidVideoDirectedPronunciationLineageV25_(proof, name)) return false;
  if (!proof.confidence.every(function(segment) {
    return segment && typeof segment.avg_logprob === "number" && isFinite(segment.avg_logprob) &&
      segment.avg_logprob >= -1 && segment.avg_logprob <= 0 &&
      typeof segment.no_speech_prob === "number" && isFinite(segment.no_speech_prob) &&
      segment.no_speech_prob >= 0 && segment.no_speech_prob <= 0.6;
  })) return false;
  // The authenticated worker verifies immutable media bytes. Bind that proof to
  // the exact recipient episode and the actual branded link frozen in the SMS.
  var replyText = String(body.reply_text || body.message || "");
  var urls = replyText.match(/https?:\/\/[^\s<>"']+/gi) || [];
  return urls.length === 1 && urls[0] === "https://go.crispshortsales.com/v/" + metadata.video_job_id;
}

function validateVideoFollowupContextV19_(body, requireJob) {
  var key = String(body && body.followup_key || "");
  var initial = String(body && body.initial_sent_at || "");
  var initialMs = Date.parse(initial);
  var row = Number(body && (body.crm_row || body.row) || 0);
  var phone = normalizePhone_(body && body.phone || "");
  var stableId = String(body && (body.stable_id || body.zpid || body.listing_id) || "").trim();
  var variant = String(body && body.video_variant || "");
  var job = String(body && body.video_job_id || "");
  var firstName = normalizeVideoFollowupFirstNameV19_(body && body.first_name);
  var messageId = "followup-video-" + key.slice(0, 24);
  if (!/^[0-9a-f]{64}$/.test(key) || !Number.isInteger(row) || row < 2 ||
      phone.length !== 10 || !stableId || body.crm_prospect_id ||
      !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(initial) ||
      !isFinite(initialMs) || ["text", "video"].indexOf(variant) === -1 ||
      String(body.message_id || "") !== messageId || String(body.request_id || "") !== "scheduler-" + messageId ||
      (job && !/^[A-Za-z0-9_-]{1,200}$/.test(job)) ||
      (variant === "video" && (!firstName || (requireJob && !job)))) {
    return { ok: false, reason: "Invalid personalized follow-up identity" };
  }
  var metadata = {
    crm_row: row, stable_id: stableId, followup_key: key,
    initial_sent_at: new Date(initialMs).toISOString(), video_variant: variant,
    video_job_id: job, first_name: firstName
  };
  if (body.initial_receipt !== undefined || body.audit_contract !== undefined || body.receipt_selection_version !== undefined) {
    var initialReceipt = validateVideoInitialReceiptV26_(body.initial_receipt, metadata, phone);
    if (!initialReceipt || (body.audit_contract !== undefined && body.audit_contract !== "followup-decision-v1")) {
      return { ok: false, reason: "Personalized follow-up initial receipt descriptor is invalid" };
    }
    metadata.initial_receipt = initialReceipt;
    metadata.audit_contract = "followup-decision-v1";
  }
  if (body.receipt_selection_version !== undefined) {
    if (body.receipt_selection_version !== "receipt-owned-selection-v1" || !job) {
      return { ok: false, reason: "Prospective receipt selection identity is invalid" };
    }
    metadata.receipt_selection_version = body.receipt_selection_version;
  }
  if (variant === "video" && body.video_speech_proof !== undefined) metadata.video_speech_proof = body.video_speech_proof;
  if (requireJob && !hasValidVideoFollowupSpeechProofV21_(body, metadata)) {
    return { ok: false, retryable: true, reason: "Personalized video spoken-name proof is missing or invalid" };
  }
  return { ok: true, metadata: metadata };
}

function findFrozenVideoFollowupV19_(rows, metadata, phone, messageId) {
  for (var i = rows.length - 1; i >= 0; i--) {
    var existing = parseVideoFollowupMetadataV19_(rows[i]);
    if (String(rows[i][3] || "") !== messageId && (!existing || existing.followup_key !== metadata.followup_key)) continue;
    if (!existing || existing.followup_key !== metadata.followup_key ||
        existing.stable_id !== metadata.stable_id || normalizePhone_(rows[i][4]) !== phone ||
        Date.parse(existing.initial_sent_at) !== Date.parse(metadata.initial_sent_at)) {
      return { ok: false, queued: false, duplicate: true, error: "Personalized follow-up identity conflicts with an existing send" };
    }
    var status = String(rows[i][1] || "");
    var accepted = ["queued", "claimed", "send_started", "sent"].indexOf(status) !== -1;
    return {
      ok: accepted, queued: accepted && status !== "sent", duplicate: true, payload_frozen: true,
      status: status, request_id: String(rows[i][2] || ""), message_id: String(rows[i][3] || ""),
      pending_row: i + 2, followup_key: existing.followup_key, video_variant: existing.video_variant,
      video_job_id: existing.video_job_id || "",
      error: accepted ? "" : "Prior personalized follow-up needs reconciliation before another send"
    };
  }
  return null;
}

function findVideoFollowupCrossoverV19_(rows, body, incoming, phone) {
  var stableId = String(body.stable_id || body.zpid || body.listing_id || "").trim();
  for (var i = rows.length - 1; i >= 0; i--) {
    var entry = rows[i];
    if (normalizePhone_(entry[4]) !== phone || String(entry[6] || "").indexOf("__scheduled_followup__:") !== 0 ||
        !/^scheduler-/.test(String(entry[2] || ""))) continue;
    var existing = parseVideoFollowupMetadataV19_(entry);
    if (Boolean(existing) === Boolean(incoming)) continue;
    var feature = incoming || existing;
    if (stableId && stableId !== feature.stable_id) continue;
    var resolved = resolveVideoFollowupIdentityV19_(phone, feature, rows);
    if (!resolved.ok) {
      if (!incoming && resolved.newer_initial_confirmed) continue;
      return {
        ok: false, queued: false, duplicate: true, payload_frozen: true,
        retryable: !!resolved.retryable, request_id: String(entry[2] || ""),
        message_id: String(entry[3] || ""), pending_row: i + 2,
        error: resolved.reason || "Existing personalized follow-up identity is unresolved"
      };
    }
    if (incoming) {
      var legacy;
      try { legacy = JSON.parse(String(entry[6]).replace(/^__scheduled_followup__:/, "")); } catch (_) { continue; }
      if (legacy.stable_id ? legacy.stable_id !== feature.stable_id : Number(legacy.crm_row) !== resolved.row) continue;
      var createdMs = parseVideoFollowupTimestampV19_(entry[0], resolved.time_zone);
      if (!isFinite(createdMs) || createdMs < resolved.initial_ms) continue;
    } else if (Number(body.crm_row || body.row) !== resolved.row) {
      continue;
    }
    var status = String(entry[1] || "");
    var accepted = ["queued", "claimed", "send_started", "sent"].indexOf(status) !== -1;
    return {
      ok: accepted, queued: accepted && status !== "sent", duplicate: true, payload_frozen: true,
      status: status, request_id: String(entry[2] || ""), message_id: String(entry[3] || ""),
      pending_row: i + 2, followup_key: feature.followup_key,
      video_variant: existing ? existing.video_variant : "text", video_job_id: existing ? existing.video_job_id || "" : "",
      error: accepted ? "" : "Prior follow-up needs reconciliation before changing feature mode"
    };
  }
  return null;
}

function parseVideoFollowupTimestampV19_(value, timeZone) {
  if (Object.prototype.toString.call(value) === "[object Date]") return value.getTime();
  var text = String(value == null ? "" : value).trim();
  if (!text || /^\d{1,2}\/\d{1,2}\/\d{4}$/.test(text)) return NaN;
  if (/^\d{10,13}$/.test(text)) return Number(text) * (text.length === 10 ? 1000 : 1);
  if (/^\d+(?:\.\d+)?$/.test(text)) {
    var localDate = new Date((Number(text) - 25569) * 86400000);
    return Utilities.parseDate(localDate.toISOString().slice(0, 23), timeZone, "yyyy-MM-dd'T'HH:mm:ss.SSS").getTime();
  }
  if (/^\d{4}-\d{2}-\d{2}T.*(?:Z|[+-]\d{2}:\d{2})$/.test(text)) return Date.parse(text);
  var patterns = ["M/d/yyyy H:mm:ss", "M/d/yyyy H:mm", "M/d/yyyy h:mm:ss a", "M/d/yyyy h:mm a"];
  for (var i = 0; i < patterns.length; i++) {
    try { return Utilities.parseDate(text, timeZone, patterns[i]).getTime(); } catch (_) {}
  }
  return NaN;
}

function hasUniqueVideoFollowupInitialReceiptIdsV19_(row, pendingRows) {
  var requestId = String(row[2] || "").trim();
  var messageId = String(row[3] || "").trim();
  if (!requestId || !messageId) return false;
  // A corrected-phone initial can retain the old deterministic message ID.
  // Ignore only an explicitly superseded row that never acquired a lease or
  // attempted a send; all other collisions still make the receipt ambiguous.
  var matches = (pendingRows || []).filter(function(candidate) {
    if (String(candidate[2] || "").trim() !== requestId &&
        String(candidate[3] || "").trim() !== messageId) return false;
    var neverAttemptedSuperseded = String(candidate[1] || "").trim() === "superseded" &&
      Number(candidate[9] || 0) === 0 &&
      !candidate[10] && !candidate[11] && !candidate[12] && !candidate[13] && !candidate[14] &&
      normalizePhone_(candidate[4]) !== normalizePhone_(row[4]);
    return !neverAttemptedSuperseded;
  });
  return matches.length === 1 && matches[0] === row;
}

function isSameVideoFollowupInitialAttemptV19_(entry, metadata, initialMs, timeZone, pendingRows) {
  var row = entry.row;
  var requestId = String(row[2] || "");
  var messageId = String(row[3] || "");
  var messageMatch = /^initial-([0-9]+)-[0-9a-f]{16}$/.exec(messageId);
  var originalRow = Number(entry.metadata.crm_row);
  if (entry.metadata.stable_id !== metadata.stable_id || !messageMatch ||
      !Number.isInteger(originalRow) || originalRow < 2 || Number(row[17]) !== originalRow ||
      Number(messageMatch[1]) !== originalRow ||
      ["scheduler-" + messageId, "render-" + messageId].indexOf(requestId) === -1 ||
      !String(row[5] || "").trim()) return false;
  var createdMs = parseVideoFollowupTimestampV19_(row[0], timeZone);
  var startedMs = parseVideoFollowupTimestampV19_(row[13], timeZone);
  if (!isFinite(createdMs) || !isFinite(startedMs) ||
      createdMs > startedMs || startedMs > initialMs || initialMs > entry.sent_ms) return false;
  return hasUniqueVideoFollowupInitialReceiptIdsV19_(row, pendingRows);
}

function validateVideoInitialReceiptV26_(receipt, metadata, phone) {
  if (!receipt || typeof receipt !== "object" || Array.isArray(receipt) ||
      receipt.schema !== "initial-sms-receipt-v1" || receipt.status !== "sent" ||
      receipt.phone !== phone || receipt.stable_id !== metadata.stable_id) return null;
  var messageMatch = /^initial-([0-9]+)-[0-9a-f]{16}$/.exec(String(receipt.message_id || ""));
  if (!messageMatch || !Number.isSafeInteger(Number(messageMatch[1])) || Number(messageMatch[1]) < 2) return null;
  if (["scheduler-" + receipt.message_id, "render-" + receipt.message_id].indexOf(receipt.request_id) === -1) return null;
  var times = ["created_at", "send_started_at", "sent_at"].map(function(field) {
    var value = receipt[field];
    var ms = typeof value === "string" ? Date.parse(value) : NaN;
    return isFinite(ms) && new Date(ms).toISOString() === value ? ms : NaN;
  });
  var initialMs = Date.parse(metadata.initial_sent_at);
  if (!times.every(isFinite) || times[0] > times[1] || times[1] > initialMs || initialMs > times[2]) return null;
  return { schema: receipt.schema, request_id: receipt.request_id, message_id: receipt.message_id,
    phone: receipt.phone, stable_id: receipt.stable_id, created_at: receipt.created_at,
    send_started_at: receipt.send_started_at, sent_at: receipt.sent_at, status: "sent" };
}

function buildVideoInitialReceiptV26_(entry, metadata, phone, timeZone, pendingRows) {
  if (!entry || !isSameVideoFollowupInitialAttemptV19_(entry, metadata,
      Date.parse(metadata.initial_sent_at), timeZone, pendingRows)) return null;
  return validateVideoInitialReceiptV26_({
    schema: "initial-sms-receipt-v1", request_id: String(entry.row[2]), message_id: String(entry.row[3]),
    phone: phone, stable_id: metadata.stable_id,
    created_at: new Date(parseVideoFollowupTimestampV19_(entry.row[0], timeZone)).toISOString(),
    send_started_at: new Date(parseVideoFollowupTimestampV19_(entry.row[13], timeZone)).toISOString(),
    sent_at: new Date(entry.sent_ms).toISOString(), status: "sent"
  }, metadata, phone);
}

function readVideoFollowupLeadIdentityV32_(sheet, stableId, phone) {
  var count = sheet.getLastRow();
  if (count < 2) return null;
  function matches() {
    return sheet.getRange(2, 28, count - 1, 1).getValues().reduce(function(found, row, index) {
      if (String(row[0] || "").trim() === stableId) found.push(index + 2);
      return found;
    }, []);
  }
  var before = matches();
  if (before.length !== 1) return null;
  var width = Math.max(45, typeof sheet.getLastColumn === "function" ? sheet.getLastColumn() : 45);
  var headers = sheet.getRange(1, 1, 1, width).getValues()[0];
  var current = sheet.getRange(before[0], 1, 1, width).getValues()[0];
  // Scan the complete identity column, not the entire 10,000-row CRM body.
  // Recheck after the row read so movement/duplicate creation fails closed.
  var after = matches();
  if (sheet.getLastRow() !== count || after.length !== 1 || after[0] !== before[0] ||
      String(current[27] || "").trim() !== stableId || normalizePhone_(current[2]) !== phone) return null;
  return { row: before[0], values: current, headers: headers };
}

function readVideoFollowupPendingRowsV33_(sheet, phone) {
  var count = sheet.getLastRow();
  if (count < 2) return [];
  var index = sheet.getRange(2, 2, count - 1, 4).getValues();
  var ids = {};
  index.forEach(function(entry) {
    if (normalizePhone_(entry[3]) === phone) { ids["r:" + entry[1]] = true; ids["m:" + entry[2]] = true; }
  });
  var rows = index.map(function(entry, position) {
    if (normalizePhone_(entry[3]) === phone || ids["r:" + entry[1]] || ids["m:" + entry[2]]) {
      var full = sheet.getRange(position + 2, 1, 1, SMS_PENDING_SEND_HEADERS_.length).getValues()[0];
      if (JSON.stringify(full.slice(1, 5)) !== JSON.stringify(entry)) throw new Error("Outbox identity raced");
      return full;
    }
    var row = Array(SMS_PENDING_SEND_HEADERS_.length).fill("");
    [1, 2, 3, 4].forEach(function(column) { row[column] = entry[column - 1]; });
    return row;
  });
  // Preserve global request/message collision proof, including attempted
  // corrected-phone rows, without transferring unrelated large media payloads.
  var after = sheet.getRange(2, 2, count - 1, 4).getValues();
  if (sheet.getLastRow() !== count || JSON.stringify(index) !== JSON.stringify(after)) throw new Error("Outbox index raced");
  return rows;
}

function readVideoFollowupInboundRowsV33_(sheet, phone) {
  var count = sheet.getLastRow();
  if (count < 2) return [];
  var index = sheet.getRange(2, 6, count - 1, 1).getValues();
  var rows = index.map(function(entry, position) {
    if (normalizePhone_(entry[0]) !== phone) return [];
    var row = sheet.getRange(position + 2, 1, 1, 8).getValues()[0];
    if (normalizePhone_(row[5]) !== phone) throw new Error("Inbound identity raced");
    return row;
  });
  var after = sheet.getRange(2, 6, count - 1, 1).getValues();
  if (sheet.getLastRow() !== count || JSON.stringify(index) !== JSON.stringify(after)) throw new Error("Inbound index raced");
  return rows;
}

function resolveVideoFollowupIdentityV19_(phone, metadata, pendingRows) {
  if (!metadata || !/^[0-9a-f]{64}$/.test(String(metadata.followup_key || "")) ||
      !String(metadata.stable_id || "").trim() || !isFinite(Date.parse(metadata.initial_sent_at))) {
    return { ok: false, reason: "Personalized follow-up identity metadata is invalid" };
  }
  var sheet = getSheet_();
  var identity = readVideoFollowupLeadIdentityV32_(sheet, metadata.stable_id, phone);
  if (!identity) {
    return { ok: false, reason: "Personalized follow-up listing or phone changed or is ambiguous" };
  }
  var index = identity.row - 1;
  var current = identity.values;
  var timeZone = getSmsSpreadsheet_().getSpreadsheetTimeZone();
  var initialMs = parseVideoFollowupTimestampV19_(current[22], timeZone);
  var dateOnly = /^(\d{1,2})\/(\d{1,2})\/(\d{4})$/.exec(String(current[22] || "").trim());
  var recoveryDate = dateOnly ? dateOnly[3] + "-" + ("0" + dateOnly[1]).slice(-2) + "-" + ("0" + dateOnly[2]).slice(-2) : "";
  var expectedMs = Date.parse(metadata.initial_sent_at);
  var latestReceipt = NaN;
  var recoveryReceipt = NaN;
  var laterReceipts = [];
  var exactEpisodeReceipts = 0;
  var exactReceipt = null;
  var exactReceiptIdsUnique = true;
  var receiptEntries = [];
  (pendingRows || []).forEach(function(row) {
    if (String(row[1]) !== "sent" || normalizePhone_(row[4]) !== phone ||
        String(row[6] || "").indexOf("__initial_outreach__:") !== 0) return;
    var initialMetadata;
    try { initialMetadata = JSON.parse(String(row[6]).replace(/^__initial_outreach__:/, "")); } catch (_) { return; }
    var stableId = String(initialMetadata.stable_id || "").trim();
    if (stableId ? stableId !== metadata.stable_id :
        Number(row[17]) !== index + 1 || Number(initialMetadata.crm_row) !== index + 1) return;
    var sentMs = parseVideoFollowupTimestampV19_(row[14], timeZone);
    if (!isFinite(sentMs)) return;
    receiptEntries.push({ row: row, metadata: initialMetadata, sent_ms: sentMs });
    if (Math.abs(sentMs - expectedMs) < 1000) {
      exactEpisodeReceipts++;
      exactReceipt = { row: row, metadata: initialMetadata, sent_ms: sentMs };
      if (!hasUniqueVideoFollowupInitialReceiptIdsV19_(row, pendingRows)) exactReceiptIdsUnique = false;
    }
    if (sentMs - expectedMs >= 1000) laterReceipts.push({ row: row, metadata: initialMetadata, sent_ms: sentMs });
    if (!isFinite(latestReceipt) || sentMs > latestReceipt) latestReceipt = sentMs;
    if (recoveryDate && Utilities.formatDate(new Date(sentMs), timeZone, "yyyy-MM-dd") === recoveryDate &&
        (!isFinite(recoveryReceipt) || sentMs > recoveryReceipt)) recoveryReceipt = sentMs;
  });
  if (recoveryDate) initialMs = recoveryReceipt;
  if (metadata.receipt_selection_version === "receipt-owned-selection-v1") {
    var pinned = metadata.initial_receipt;
    var owned = receiptEntries.filter(function(entry) {
      return pinned && String(entry.row[2]) === pinned.request_id && String(entry.row[3]) === pinned.message_id;
    });
    var built = owned.length === 1 && buildVideoInitialReceiptV26_(owned[0], metadata, phone, timeZone, pendingRows);
    var startedMs = built ? Date.parse(built.send_started_at) : NaN;
    var sentMs = built ? Date.parse(built.sent_at) : NaN;
    var competingInitial = receiptEntries.some(function(entry) {
      return (!owned.length || entry !== owned[0]) && entry.sent_ms >= startedMs;
    });
    (pendingRows || []).forEach(function(candidate) {
      if (normalizePhone_(candidate[4]) !== phone || String(candidate[6] || "").indexOf("__initial_outreach__:") !== 0 ||
          ["queued", "pending", "alerted", "claimed", "send_started", "receipt_pending", "uncertain", "manual_sent"].indexOf(String(candidate[1])) === -1) return;
      var created = parseVideoFollowupTimestampV19_(candidate[0], timeZone);
      if (!isFinite(created) || created >= startedMs) competingInitial = true;
    });
    if (!built || JSON.stringify(built) !== JSON.stringify(pinned) || !isFinite(initialMs) ||
        initialMs < startedMs || initialMs > sentMs || competingInitial) {
      return { ok: false, reason: "Prospective receipt interval is missing, changed or ambiguous" };
    }
    var intervalObj = {};
    identity.headers.forEach(function(header, column) { intervalObj[header] = current[column]; });
    // Preserve the earliest reply/control cutoff; a later receipt timestamp
    // must never make an intervening reply or existing reminder disappear.
    return { ok: true, sheet: sheet, row: index + 1, values: current, obj: intervalObj,
      initial_ms: Math.min(initialMs, expectedMs), observed_initial_ms: initialMs,
      time_zone: timeZone, initial_receipt: built };
  }
  // W records the handset timestamp; outbox O records later receipt processing.
  // Accept that difference only for one exact attempt enclosing W, never a later send.
  var sameInitialAttempt = laterReceipts.length === 1 &&
    isSameVideoFollowupInitialAttemptV19_(laterReceipts[0], metadata, expectedMs, timeZone, pendingRows);
  if (!isFinite(initialMs) || Math.abs(initialMs - expectedMs) >= 1000 ||
      (laterReceipts.length > 0 && !sameInitialAttempt)) {
    return {
      ok: false, retryable: !isFinite(initialMs),
      newer_initial_confirmed: isFinite(initialMs) && initialMs - expectedMs >= 1000 &&
        (!isFinite(latestReceipt) || latestReceipt - initialMs < 1000),
      reason: "Personalized follow-up initial-send timestamp changed or is unconfirmed"
    };
  }
  // H/W can survive a corrected phone. Only this phone's confirmed current
  // initial episode authorizes a reminder; older or ambiguous receipts do not.
  if (!exactReceiptIdsUnique || (sameInitialAttempt ? 1 : 0) + exactEpisodeReceipts !== 1) {
    return { ok: false, retryable: true,
      reason: "Confirmed initial SMS for the current phone and episode is missing or ambiguous" };
  }
  var obj = {};
  identity.headers.forEach(function(header, column) { obj[header] = current[column]; });
  var initialReceipt = buildVideoInitialReceiptV26_(sameInitialAttempt ? laterReceipts[0] : exactReceipt,
    metadata, phone, timeZone, pendingRows);
  if (metadata.initial_receipt && JSON.stringify(metadata.initial_receipt) !== JSON.stringify(initialReceipt)) {
    return { ok: false, retryable: !initialReceipt,
      reason: "Personalized follow-up pinned initial receipt changed or could not be verified" };
  }
  return { ok: true, sheet: sheet, row: index + 1, values: current, obj: obj, initial_ms: initialMs,
    time_zone: timeZone, initial_receipt: initialReceipt };
}

function hasRecordedFollowupConversationV23_(rowObj) {
  var state = String(rowObj[HEADERS.ai_state] || "").trim().toLowerCase();
  if (["active", "handoff", "done"].indexOf(state) !== -1) return true;
  var history = [];
  try { history = JSON.parse(String(rowObj[HEADERS.history_json] || "[]")); } catch (_) {}
  if (Array.isArray(history) && history.some(function(entry) {
    if (!entry || typeof entry !== "object") return false;
    var text = entry.text || entry.content;
    return ["agent", "user"].indexOf(String(entry.role || "").trim().toLowerCase()) !== -1 &&
      typeof text === "string" && !!text.trim();
  })) return true;
  // Only affirmative conversation notes count; verifier and queue notes do not.
  var summary = normalizeWhitespace_(String(rowObj[HEADERS.conversation_summary] || "")).toLowerCase();
  return /^(?:(?:spoke|talked) (?:with|to) (?:the )?(?:agent|seller)\b|(?:the )?agent (?:requested|asked for) (?:a )?(?:callback|call)\b)/.test(summary);
}

function videoDecisionDigestV26_(value) {
  function canonical(item) {
    if (Array.isArray(item)) return item.map(canonical);
    if (item && typeof item === "object") {
      var result = {};
      Object.keys(item).sort().forEach(function(key) { result[key] = canonical(item[key]); });
      return result;
    }
    return item;
  }
  return Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, JSON.stringify(canonical(value)))
    .map(function(byte) { return ("0" + (byte & 255).toString(16)).slice(-2); }).join("");
}

function videoDecisionEvidenceV26_(metadata, phone, resolved, checks, inboundEvidence, competitorEvidence, reason) {
  var obj = resolved.obj;
  var row = resolved.values;
  var evidence = {
    schema: "followup-decision-v1", observed_at: new Date().toISOString(), eligible: !reason, reason: reason,
    recipient: { phone: phone, stable_id: metadata.stable_id, crm_row: resolved.row,
      first_name: normalizeVideoFollowupFirstNameV19_(row[0]), initial_sent_at: metadata.initial_sent_at },
    initial_receipt: resolved.initial_receipt,
    observed: {
      h_initial_marker: String(row[7] || "").trim().slice(0, 100), k_status: String(row[10] || "").trim().toUpperCase(),
      w_initial_at: new Date(resolved.observed_initial_ms === undefined ? resolved.initial_ms : resolved.observed_initial_ms).toISOString(),
      reply_or_followup_marker_present: !!String(row[8] || "").trim(),
      previous_followup_value_sha256: videoDecisionDigestV26_(String(row[23] || "")),
      manual_note_sha256: videoDecisionDigestV26_(String(row[9] || "")),
      human_override: String(obj[HEADERS.human_override] || "").toUpperCase(),
      handoff_flag: String(obj[HEADERS.handoff_flag] || "").toUpperCase(),
      ai_state: String(obj[HEADERS.ai_state] || "").trim().toLowerCase(),
      history_sha256: videoDecisionDigestV26_(String(obj[HEADERS.history_json] || "")),
      summary_sha256: videoDecisionDigestV26_(String(obj[HEADERS.conversation_summary] || "")),
      last_message_id: String(obj[HEADERS.last_message_id] || "").slice(0, 200),
      last_inbound_text_sha256: videoDecisionDigestV26_(String(obj[HEADERS.last_inbound_text] || ""))
    },
    blocked_checks: checks,
    inbound: { matched_count: inboundEvidence.length, rows_sha256: videoDecisionDigestV26_(inboundEvidence),
      samples: inboundEvidence.slice(-4) },
    competing_attempts: { matched_count: competitorEvidence.length,
      rows_sha256: videoDecisionDigestV26_(competitorEvidence), samples: competitorEvidence.slice(-4) },
    scope: "Observed CRM, inbound queue, pending-takeover guard and SMS outbox only; no claim about unseen or external controls."
  };
  if (metadata.receipt_selection_version === "receipt-owned-selection-v1") {
    evidence.receipt_selection_version = metadata.receipt_selection_version;
    evidence.observed.reply_control_cutoff_at = new Date(resolved.initial_ms).toISOString();
  }
  return evidence;
}

// New receipt-pinned rows carry append-only evidence in the same atomic row
// transition. Existing rows are never upgraded or backfilled by this helper.
function appendVideoDecisionEvidenceV26_(outboxRow, stage, eligibility, leaseToken) {
  var metadata = parseVideoFollowupMetadataV19_(outboxRow);
  if (!metadata || metadata.audit_contract !== "followup-decision-v1") return outboxRow.slice();
  var evidence = metadata.decision_evidence || { schema: "followup-decision-journal-v1", events: [] };
  if (evidence.schema !== "followup-decision-journal-v1" || !Array.isArray(evidence.events) ||
      evidence.events.length > 16) throw new Error("Follow-up decision evidence is invalid");
  var priorHash = "";
  evidence.events.forEach(function(event) {
    var unhashed = Object.assign({}, event);
    delete unhashed.sha256;
    if (event.previous_sha256 !== priorHash || videoDecisionDigestV26_(unhashed) !== event.sha256) {
      throw new Error("Follow-up decision evidence changed");
    }
    priorHash = event.sha256;
  });
  var eventId = videoDecisionDigestV26_([String(outboxRow[2]), String(outboxRow[3]), stage, String(leaseToken || "")]);
  if (evidence.events.some(function(event) { return event.event_id === eventId; })) return outboxRow.slice();
  if (evidence.events.length >= 16 || !eligibility || !eligibility.decision_evidence) {
    throw new Error("Follow-up decision evidence is unavailable or full");
  }
  var event = {
    event_id: eventId, previous_sha256: priorHash, stage: stage, lease_token: String(leaseToken || ""),
    request_id: String(outboxRow[2]), message_id: String(outboxRow[3]), followup_key: metadata.followup_key,
    video_job_id: metadata.video_job_id || "", video_variant: metadata.video_variant,
    speech_evidence_version: metadata.video_speech_proof && metadata.video_speech_proof.evidence_version || "",
    speech_evidence_sha256: metadata.video_speech_proof && metadata.video_speech_proof.evidence_sha256 || "",
    decision: eligibility.decision_evidence
  };
  event.sha256 = videoDecisionDigestV26_(event);
  evidence.events.push(event);
  metadata.decision_evidence = evidence;
  var encoded = "__scheduled_followup__:" + JSON.stringify(metadata);
  if (encoded.length > 45000) throw new Error("Follow-up decision evidence reached cell capacity");
  var updated = outboxRow.slice();
  updated[6] = encoded;
  return updated;
}

function hasVideoDecisionStageV26_(outboxRow, stage, leaseToken) {
  var metadata = parseVideoFollowupMetadataV19_(outboxRow);
  if (!metadata || metadata.audit_contract !== "followup-decision-v1") return true;
  var eventId = videoDecisionDigestV26_([String(outboxRow[2]), String(outboxRow[3]), stage, String(leaseToken || "")]);
  return !!(metadata.decision_evidence && Array.isArray(metadata.decision_evidence.events) &&
    metadata.decision_evidence.events.some(function(event) { return event.event_id === eventId; }));
}

function persistVideoDecisionTransitionV26_(sheet, rowNumber, row) {
  sheet.getRange(rowNumber, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([row]);
  var saved = sheet.getRange(rowNumber, 1, 1, SMS_PENDING_SEND_HEADERS_.length).getValues()[0];
  function comparable(value) {
    return Object.prototype.toString.call(value) === "[object Date]" ? value.toISOString() : String(value || "");
  }
  if ([1, 2, 3, 4, 6, 9, 10, 11, 12, 13, 18].some(function(column) { return comparable(saved[column]) !== comparable(row[column]); })) {
    throw new Error("Follow-up decision transition was not confirmed");
  }
}

function isLenderReviewText_(text) {
  return /one thing I can help with on .* is reviewing where things stand with the lender/i.test(String(text || ""));
}

function matchesCurrentLenderReviewText_(row, metadata, text) {
  var first = normalizeWhitespace_(String(row[0] || ""));
  var street = normalizeWhitespace_(String(row[4] || "").split(",")[0]);
  if (!first || !street || metadata.video_variant !== "text" ||
      normalizeVideoFollowupFirstNameV19_(first) !== normalizeVideoFollowupFirstNameV19_(normalizeWhitespace_(metadata.first_name))) return false;
  return text === "Hey " + first + ", one thing I can help with on " + street +
    " is reviewing where things stand with the lender and identifying anything that could hold up the sale. Would a quick review be helpful?";
}

function checkVideoFollowupEligibilityV19_(body, options) {
  try {
    var validation = validateVideoFollowupContextV19_(body, false);
    if (!validation.ok) return { ok: false, eligible: false, reason: validation.reason };
    var metadata = validation.metadata;
    var phone = normalizePhone_(body.phone);
    var ss = getSmsSpreadsheet_();
    var outbox = ss.getSheetByName("sms_pending_sends");
    if (!outbox) return { ok: false, eligible: false, retryable: true, reason: "SMS outbox is unavailable" };
    var rows = options && options.pendingRows || readVideoFollowupPendingRowsV33_(outbox, phone);
    var resolved = resolveVideoFollowupIdentityV19_(phone, metadata, rows);
    if (!resolved.ok) {
      var denied = { ok: !resolved.retryable, eligible: false, retryable: !!resolved.retryable, reason: resolved.reason };
      if (options && options.captureDecision && metadata.audit_contract === "followup-decision-v1") {
        denied.decision_evidence = { schema: "followup-decision-v1", observed_at: new Date().toISOString(),
          eligible: false, reason: resolved.reason, initial_receipt: metadata.initial_receipt,
          recipient_requested: { phone: phone, stable_id: metadata.stable_id, initial_sent_at: metadata.initial_sent_at },
          identity_resolution_verified: false, remaining_controls_evaluated: false,
          scope: "Initial identity resolution failed; no claim about unread CRM, reply, takeover or external controls." };
      }
      return denied;
    }
    var row = resolved.values;
    var obj = resolved.obj;
    var reason = "";
    var copy = normalizeWhitespace_(String(body.reply_text || body.message || ""));
    var reviewMismatch = isLenderReviewText_(copy) && !matchesCurrentLenderReviewText_(row, metadata, copy);
    if (reviewMismatch) reason = "Review follow-up name, street or message changed";
    if (typeof hasPendingSmsTakeoverV11_ !== "function") throw new Error("Takeover guard is unavailable");
    var pendingTakeover = hasPendingSmsTakeoverV11_(phone);
    if (pendingTakeover || String(obj[HEADERS.human_override] || "").toUpperCase() === "TRUE" ||
        String(obj[HEADERS.handoff_flag] || "").toUpperCase() === "TRUE") reason = "Human takeover is active or pending";
    if (["R", "Y", "G", "O", "H"].indexOf(String(row[10] || "").trim().toUpperCase()) !== -1) reason = "CRM lead no longer qualifies for follow-up";
    if (hasRecordedFollowupConversationV23_(obj)) reason = "A recorded conversation already exists";
    var previousFollowupMs = parseVideoFollowupTimestampV19_(row[23], resolved.time_zone);
    var olderFollowup = isFinite(previousFollowupMs) && previousFollowupMs < resolved.initial_ms;
    if ((String(row[8] || "").trim() || String(row[23] || "").trim()) && !olderFollowup) reason = "Scheduled follow-up already recorded or a reply exists";
    var note = normalizeWhitespace_(String(row[9] || "")).toLowerCase();
    var noResponseNotes = ["left vm", "left voicemail", "voicemail reached - message not confirmed", "no answer on first call", "no response after second call", "call start failed before connecting", "call received but agent hung up on maya", "elevenlabs quota exceeded - call not counted"];
    if (note && noResponseNotes.indexOf(note) === -1 && note.indexOf("no answer on ") !== 0) reason = "A manual conversation note exists";
    var contact = String(row[24] || "").toLowerCase() + " " + String(row[25] || "").toLowerCase();
    if (!/(phone conflict resolved|phone_conflict_resolved|sol_exception_resolved)/.test(contact) &&
        /(phone_conflict|phone conflict|duplicate phone suppressed)/.test(contact)) reason = "A contact identity hold exists";
    if (String(obj[HEADERS.last_message_id] || "").trim() || String(obj[HEADERS.last_inbound_text] || "").trim()) reason = "An inbound reply exists";
    if (metadata.video_variant === "video" && normalizeVideoFollowupFirstNameV19_(row[0]).toLowerCase() !== normalizeVideoFollowupFirstNameV19_(metadata.first_name).toLowerCase()) reason = "Personalized first name changed";
    var inbound = ss.getSheetByName("sms_inbound_queue");
    if (!inbound) throw new Error("Inbound queue is unavailable");
    var inboundRows = readVideoFollowupInboundRowsV33_(inbound, phone);
    var inboundEvidence = [];
    inboundRows.forEach(function(entry) {
      if (normalizePhone_(entry[5]) !== phone) return;
      var reportedReceived = parseVideoFollowupTimestampV19_(entry[7], resolved.time_zone);
      var recordedCreated = parseVideoFollowupTimestampV19_(entry[0], resolved.time_zone);
      var received = isFinite(reportedReceived) ? reportedReceived : recordedCreated;
      inboundEvidence.push({ queue_id: String(entry[2] || "").slice(0, 200), message_id: String(entry[4] || "").slice(0, 200),
        status: String(entry[1] || "").slice(0, 40), received_at: isFinite(received) ? new Date(received).toISOString() : null,
        created_at: isFinite(recordedCreated) ? new Date(recordedCreated).toISOString() : null,
        reported_received_at: isFinite(reportedReceived) ? new Date(reportedReceived).toISOString() : null,
        timestamp_source: isFinite(reportedReceived) ? "received_at" : isFinite(recordedCreated) ? "created_at_fallback" : "unknown",
        blocked: !isFinite(received) || received >= resolved.initial_ms });
      if (!isFinite(received) || received >= resolved.initial_ms) reason = "An inbound reply exists since the initial send";
    });
    var competitorEvidence = [];
    rows.forEach(function(entry) {
      if (normalizePhone_(entry[4]) !== phone || String(entry[6] || "").indexOf("__scheduled_followup__:") !== 0) return;
      var existing = parseVideoFollowupMetadataV19_(entry);
      if (options && options.ignoreOwnKey && existing && existing.followup_key === metadata.followup_key) return;
      var status = String(entry[1] || "");
      var created = parseVideoFollowupTimestampV19_(entry[0], resolved.time_zone);
      var competing = (existing && existing.followup_key === metadata.followup_key) ||
          ["queued", "pending", "alerted", "claimed", "send_started", "receipt_pending", "uncertain"].indexOf(status) !== -1 ||
          ((!isFinite(created) || created >= resolved.initial_ms) && ["sent", "failed"].indexOf(status) !== -1);
      competitorEvidence.push({ request_id: String(entry[2] || "").slice(0, 200), message_id: String(entry[3] || "").slice(0, 200),
        status: status, created_at: isFinite(created) ? new Date(created).toISOString() : null, blocked: !!competing });
      if (competing) {
        reason = "A follow-up attempt already exists and needs reconciliation";
      }
    });
    var result = { ok: true, eligible: !reason, reason: reason, crm_row: resolved.row,
      initial_receipt: resolved.initial_receipt };
    if (options && options.captureDecision && metadata.audit_contract === "followup-decision-v1") {
      result.decision_evidence = videoDecisionEvidenceV26_(metadata, phone, resolved, {
        pending_takeover: !!pendingTakeover,
        human_override: String(obj[HEADERS.human_override] || "").toUpperCase() === "TRUE",
        handoff: String(obj[HEADERS.handoff_flag] || "").toUpperCase() === "TRUE",
        crm_status: ["R", "Y", "G", "O", "H"].indexOf(String(row[10] || "").trim().toUpperCase()) !== -1,
        recorded_conversation: hasRecordedFollowupConversationV23_(obj),
        existing_followup_or_reply: !!(String(row[8] || "").trim() || String(row[23] || "").trim()) && !olderFollowup,
        manual_note: !!note && noResponseNotes.indexOf(note) === -1 && note.indexOf("no answer on ") !== 0,
        contact_hold: !/(phone conflict resolved|phone_conflict_resolved|sol_exception_resolved)/.test(contact) &&
          /(phone_conflict|phone conflict|duplicate phone suppressed)/.test(contact),
        crm_inbound: !!(String(obj[HEADERS.last_message_id] || "").trim() || String(obj[HEADERS.last_inbound_text] || "").trim()),
        first_name_changed: metadata.video_variant === "video" && normalizeVideoFollowupFirstNameV19_(row[0]).toLowerCase() !== normalizeVideoFollowupFirstNameV19_(metadata.first_name).toLowerCase(),
        review_text_changed: reviewMismatch,
        queued_inbound: inboundEvidence.some(function(entry) { return entry.blocked; }),
        competing_attempt: competitorEvidence.some(function(entry) { return entry.blocked; })
      }, inboundEvidence, competitorEvidence, reason);
    }
    return result;
  } catch (_) {
    var diagnostic = String(_ && _.message || _ || "Unknown error")
      .replace(/https?:\/\/\S+/gi, "[url]").replace(/[A-Za-z0-9_-]{32,}/g, "[identifier]");
    if (/token|secret|bearer|authorization/i.test(diagnostic)) diagnostic = "[redacted error]";
    return { ok: false, eligible: false, retryable: true, reason: "Personalized follow-up eligibility could not be verified",
      diagnostic_code: String(_ && _.name || "Error"), diagnostic_detail: diagnostic.slice(0, 200) };
  }
}

function resolveInitialSmsReceiptRowV14_(sheet, crmRow, phone, metadata) {
  var stableId = String(metadata && (metadata.stable_id || metadata.zpid || metadata.listing_id) || "").trim();
  var currentPhone = "";
  if (Number.isInteger(crmRow) && crmRow >= 2) {
    currentPhone = normalizePhone_(sheet.getRange(crmRow, 3).getValue());
    var currentStableId = String(sheet.getRange(crmRow, 28).getValue() || "").trim();
    if (currentPhone === phone && (!stableId || !currentStableId || currentStableId === stableId)) {
      return {
        ok: true,
        row: crmRow,
        current_phone: currentPhone,
        mode: "crm_row",
        stable_id: currentStableId || stableId
      };
    }
  }

  var lastRow = sheet.getLastRow();
  if (lastRow < 2) {
    return {
      ok: false,
      current_phone: currentPhone,
      reason: "No current lead rows are available",
      stable_id: stableId,
      phone_match_count: 0
    };
  }

  var leadRows = sheet.getRange(2, 1, lastRow - 1, 28).getValues();
  if (stableId) {
    var stableMatches = [];
    for (var i = 0; i < leadRows.length; i++) {
      if (String(leadRows[i][27] || "").trim() !== stableId) continue;
      stableMatches.push({
        row: i + 2,
        phone: normalizePhone_(leadRows[i][2])
      });
    }
    if (stableMatches.length === 1 && stableMatches[0].phone === phone) {
      return {
        ok: true,
        row: stableMatches[0].row,
        current_phone: stableMatches[0].phone,
        mode: "stable_id",
        stable_id: stableId
      };
    }
    if (stableMatches.length > 0) {
      return {
        ok: false,
        current_phone: currentPhone,
        reason: "Stable listing ID matched a different or ambiguous phone",
        stable_id: stableId,
        stable_match_count: stableMatches.length,
        phone_match_count: 0
      };
    }
  }

  var phoneMatches = [];
  for (var j = 0; j < leadRows.length; j++) {
    var rowPhone = normalizePhone_(leadRows[j][2]);
    if (rowPhone !== phone) continue;
    phoneMatches.push({
      row: j + 2,
      phone: rowPhone,
      stable_id: String(leadRows[j][27] || "").trim()
    });
  }
  if (phoneMatches.length === 1) {
    if (stableId && phoneMatches[0].stable_id && phoneMatches[0].stable_id !== stableId) {
      return {
        ok: false,
        current_phone: currentPhone,
        reason: "Unique phone match has a different stable listing ID",
        stable_id: stableId,
        phone_match_count: 1
      };
    }
    return {
      ok: true,
      row: phoneMatches[0].row,
      current_phone: phoneMatches[0].phone,
      mode: "unique_phone",
      stable_id: phoneMatches[0].stable_id || stableId
    };
  }
  return {
    ok: false,
    current_phone: currentPhone,
    reason: phoneMatches.length > 1
      ? "Initial SMS receipt matched multiple current lead rows by phone"
      : "Initial SMS receipt did not match a current lead row",
    stable_id: stableId,
    phone_match_count: phoneMatches.length
  };
}

function applyScheduledFollowupReceiptV13_(body, correlation) {
  var crmRow = Number(correlation && correlation.crm_row || 0);
  var originalCrmRow = crmRow;
  var phone = normalizePhone_(correlation && correlation.canonical_phone || body && body.phone || "");
  var message = String(correlation && correlation.canonical_reply_text || body && body.reply_text || "").trim();
  if (!Number.isInteger(crmRow) || crmRow < 2 || phone.length !== 10 || !message) {
    throw new Error("Scheduled follow-up receipt is missing its CRM correlation");
  }
  var metadata = {};
  try {
    metadata = JSON.parse(String(correlation.send_metadata || "").replace(/^__scheduled_followup__:/, ""));
  } catch (_) {}
  var sheet = getSheet_();
  var resolvedRow;
  if (hasVideoFollowupContextV19_(metadata)) {
    var receiptOutbox = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
    var receiptRows = receiptOutbox && receiptOutbox.getLastRow() > 1
      ? receiptOutbox.getRange(2, 1, receiptOutbox.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues() : [];
    resolvedRow = resolveVideoFollowupIdentityV19_(phone, metadata, receiptRows);
    resolvedRow.mode = "video_followup_identity";
  } else {
    resolvedRow = resolveInitialSmsReceiptRowV14_(sheet, crmRow, phone, metadata);
  }
  if (!resolvedRow.ok) {
    return {
      ok: true,
      scheduled_followup: false,
      stale_receipt: true,
      crm_write_skipped: true,
      row: crmRow,
      sent_phone: phone,
      current_phone: resolvedRow.current_phone || "",
      row_resolution: resolvedRow.reason || "Scheduled follow-up receipt matched an obsolete CRM phone",
      stable_id: resolvedRow.stable_id || "",
      phone_match_count: resolvedRow.phone_match_count || 0,
      reason: "Scheduled follow-up receipt matched an obsolete CRM phone"
    };
  }
  crmRow = resolvedRow.row;
  var sentAtRaw = body && body.sent_at;
  var sentAt = /^\d{10,}$/.test(String(sentAtRaw || ""))
    ? new Date(Number(sentAtRaw))
    : new Date(sentAtRaw || new Date());
  if (isNaN(sentAt.getTime())) sentAt = new Date();
  var ownerApproved = /^render-followup-[0-9]+-[0-9a-f]{16}$/.test(String(body && body.request_id || ""));
  var updates = [
    { range: "L" + crmRow, value: message },
    { range: "O" + crmRow, value: sentAt }
  ];
  if (!ownerApproved) {
    updates.push(
      { range: "I" + crmRow, value: "x" },
      { range: "X" + crmRow, value: sentAt }
    );
  }
  var transportAlert = String(sheet.getRange(crmRow, 13).getValue() || "").trim();
  if (/^(SMS OUTBOX NOT CLAIMED|SMS SEND RESULT UNCERTAIN|SMS SEND NOT CONFIRMED)$/i.test(transportAlert)) {
    updates.push(
      { range: "M" + crmRow, value: "" },
      { range: "N" + crmRow, value: "" },
      { range: "Q" + crmRow, value: "FALSE" },
      { range: "T" + crmRow, value: "FALSE" }
    );
  }
  updates.forEach(function(update) { sheet.getRange(update.range).setValue(update.value); });
  return {
    ok: true,
    scheduled_followup: true,
    owner_approved_followup: ownerApproved,
    row: crmRow,
    original_row: originalCrmRow,
    row_resolution: resolvedRow.mode,
    stable_id: resolvedRow.stable_id || "",
    sent_at: sentAt.toISOString()
  };
}

function applyInitialSmsReceiptV13_(body, correlation) {
  var crmRow = Number(correlation && correlation.crm_row || 0);
  var originalCrmRow = crmRow;
  var phone = normalizePhone_(correlation && correlation.canonical_phone || body && body.phone || "");
  var message = String(correlation && correlation.canonical_reply_text || body && body.reply_text || "").trim();
  if (!Number.isInteger(crmRow) || crmRow < 2 || phone.length !== 10 || !message) {
    throw new Error("Initial SMS receipt is missing its CRM correlation");
  }
  var metadata = {};
  try {
    metadata = JSON.parse(String(correlation.send_metadata || "").replace(/^__initial_outreach__:/, ""));
  } catch (_) {}
  var sheet = getSheet_();
  var resolvedRow = resolveInitialSmsReceiptRowV14_(sheet, crmRow, phone, metadata);
  if (!resolvedRow.ok) {
    // Tasker did send the outbox item, but the CRM contact changed before its
    // receipt arrived. Acknowledge the physical send without writing sent
    // fields onto the replacement contact. The recovery scanner will enqueue
    // the current verified phone independently.
    return {
      ok: true,
      initial_sms: false,
      stale_receipt: true,
      crm_write_skipped: true,
      row: crmRow,
      sent_phone: phone,
      current_phone: resolvedRow.current_phone || "",
      row_resolution: resolvedRow.reason || "Initial SMS receipt matched an obsolete CRM phone",
      stable_id: resolvedRow.stable_id || "",
      phone_match_count: resolvedRow.phone_match_count || 0,
      reason: "Initial SMS receipt matched an obsolete CRM phone"
    };
  }
  crmRow = resolvedRow.row;
  var sentAtRaw = body && body.sent_at;
  var sentAt = /^\d{10,}$/.test(String(sentAtRaw || ""))
    ? new Date(Number(sentAtRaw))
    : new Date(sentAtRaw || new Date());
  if (isNaN(sentAt.getTime())) sentAt = new Date();
  var updates = [
    { range: "H" + crmRow, value: "x" },
    { range: "W" + crmRow, value: sentAt },
    { range: "L" + crmRow, value: message },
    { range: "O" + crmRow, value: sentAt }
  ];
  // A late Tasker receipt proves the initial send recovered. Remove only the
  // transport-generated takeover state so a future agent reply is not muted.
  var transportAlert = String(sheet.getRange(crmRow, 13).getValue() || "").trim();
  if (/^(SMS OUTBOX NOT CLAIMED|SMS SEND RESULT UNCERTAIN|SMS SEND NOT CONFIRMED)$/i.test(transportAlert)) {
    updates.push(
      { range: "M" + crmRow, value: "" },
      { range: "N" + crmRow, value: "" },
      { range: "Q" + crmRow, value: "FALSE" },
      { range: "T" + crmRow, value: "FALSE" }
    );
  }
  if (metadata.mark_codex_verified !== false) updates.push({ range: "AQ" + crmRow, value: "x" });
  updates.forEach(function(update) { sheet.getRange(update.range).setValue(update.value); });
  return {
    ok: true,
    initial_sms: true,
    row: crmRow,
    original_row: originalCrmRow,
    row_resolution: resolvedRow.mode,
    stable_id: resolvedRow.stable_id || "",
    sent_at: sentAt.toISOString()
  };
}

function enqueueIncomingSmsV10_(body, webhookRequestId) {
  var sourceMute = ownerMutedSmsResponseV28_(body && body.phone);
  if (sourceMute) return sourceMute;
  var phone = normalizePhone_(body && body.phone || "");
  var message = normalizeWhitespace_(String(body && body.message || ""));
  if (phone.length !== 10 || !message) {
    return { ok: false, queued: false, error: "A valid phone and message are required" };
  }

  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_inbound_queue") || ss.insertSheet("sms_inbound_queue");
  ensureSmsSheetHeaders_(sheet, SMS_INBOUND_QUEUE_HEADERS_);
  var now = new Date();
  var suppliedMessageId = String(body && body.message_id || "").trim();
  var receivedAt = String(body && body.received_at || now.toISOString()).trim();
  var dedupeKey = buildSmsInboundDedupeKey_(phone, message, suppliedMessageId);
  var transportFingerprint = buildSmsInboundTransportFingerprint_(phone, message, receivedAt);
  var contentFingerprint = buildSmsInboundContentFingerprint_(phone, message);
  var cache = CacheService.getScriptCache();
  var cacheKey = "sms_inbound_" + dedupeKey;
  var transportCacheKey = "sms_inbound_transport_" + transportFingerprint;
  var contentCacheKey = "sms_inbound_content_" + contentFingerprint;
  var cachedQueueId = cache.get(cacheKey) || cache.get(transportCacheKey) || cache.get(contentCacheKey);
  if (cachedQueueId) {
    ensureSmsOutboxTriggersBestEffortV14_();
    return {
      ok: true,
      queued: false,
      duplicate: true,
      queue_id: cachedQueueId,
      reason: "Duplicate inbound transport suppressed"
    };
  }

  var lock = LockService.getScriptLock();
  var hasLock = lock.tryLock(3000);
  var queueId;
  var messageId = suppliedMessageId || (phone + "-" + now.getTime());

  // A duplicate queue row is safer than dropping a unique inbound. The
  // downstream CRM dedupe still prevents a duplicate bot response.
  if (!hasLock) {
    queueId = Utilities.getUuid();
    sheet.appendRow([
      now, "queued", queueId, dedupeKey, messageId, phone, message,
      receivedAt, 0, "", "", "", "", "", "", "", "", ""
    ]);
    cache.put(cacheKey, queueId, 600);
    cache.put(transportCacheKey, queueId, 600);
    cache.put(contentCacheKey, queueId, 90);
    try {
      appendSmsDebugLog_("incoming_sms_enqueued_lock_fallback", {
        request_id: webhookRequestId || "",
        phone: phone,
        message: message,
        reason: "Inbound appended without the global lock after brief contention",
        queue_id: queueId,
        message_id: messageId
      });
    } catch (_) {}
    scheduleAvailableNowWakeV1_(queueId, message, receivedAt);
    ensureSmsOutboxTriggersBestEffortV14_();
    return buildQueuedSmsInboundResponse_(queueId, messageId);
  }

  try {
    var lastRow = sheet.getLastRow();
    var firstDataRow = Math.max(2, lastRow - 249);
    var rows = lastRow >= firstDataRow
      ? sheet.getRange(firstDataRow, 1, lastRow - firstDataRow + 1, SMS_INBOUND_QUEUE_HEADERS_.length).getValues()
      : [];
    for (var i = rows.length - 1; i >= 0; i--) {
      var created = new Date(rows[i][0]).getTime();
      var rowMessageId = String(rows[i][4] || "").trim();
      var rowTransportFingerprint = buildSmsInboundTransportFingerprint_(
        rows[i][5], rows[i][6], rows[i][7]
      );
      var stableMessageIdMatch = !!suppliedMessageId && rowMessageId === suppliedMessageId;
      var recentFingerprintMatch = created && now.getTime() - created < 10 * 60 * 1000 &&
        (String(rows[i][3] || "") === dedupeKey || rowTransportFingerprint === transportFingerprint);
      var recentContentMatch = created && now.getTime() - created < SMS_INBOUND_CONTENT_REPLAY_WINDOW_MS_ &&
        buildSmsInboundContentFingerprint_(rows[i][5], rows[i][6]) === contentFingerprint;
      if (stableMessageIdMatch || recentFingerprintMatch || recentContentMatch) {
        cache.put(cacheKey, String(rows[i][2] || ""), 600);
        cache.put(transportCacheKey, String(rows[i][2] || ""), 600);
        cache.put(contentCacheKey, String(rows[i][2] || ""), 90);
        ensureSmsOutboxTriggersBestEffortV14_();
        return {
          ok: true,
          queued: false,
          duplicate: true,
          queue_id: String(rows[i][2] || ""),
          reason: "Duplicate inbound transport suppressed"
        };
      }
    }

    queueId = Utilities.getUuid();
    sheet.appendRow([
      now, "queued", queueId, dedupeKey, messageId, phone, message,
      receivedAt, 0, "", "", "", "", "", "", "", "", ""
    ]);
    cache.put(cacheKey, queueId, 600);
    cache.put(transportCacheKey, queueId, 600);
    cache.put(contentCacheKey, queueId, 90);
  } finally {
    lock.releaseLock();
  }

  try {
    appendSmsDebugLog_("incoming_sms_enqueued", {
      request_id: webhookRequestId || "",
      phone: phone,
      message: message,
      reason: "V10 durable inbound queue",
      queue_id: queueId,
      message_id: messageId
    });
  } catch (_) {}
  // Trigger maintenance is intentionally after the durable append. A trigger
  // quota, authorization issue, or slow ScriptApp call can no longer prevent
  // the inbound message from reaching the queue.
  scheduleAvailableNowWakeV1_(queueId, message, receivedAt);
  ensureSmsOutboxTriggersBestEffortV14_();
  return buildQueuedSmsInboundResponse_(queueId, messageId);
}

// The ordinary minutely queue processor is always the fallback. One transient
// wake may claim exactly one new queue ID, never work ahead of a pending turn
// for the same phone. No change to the 20-second burst or the SMS send path.
function scheduleAvailableNowWakeV1_(queueId, text, receivedAt) {
  if (typeof availableNowSignalV1_ !== "function" || !queueId) return;
  try {
    var signal = availableNowSignalV1_(text);
    var age = Date.now() - availableNowReceivedAtV1_(receivedAt);
    if (!signal || !isFinite(age) || age < 0 || age >= signal.minutes * 60000) return;
    var lock = LockService.getScriptLock();
    if (!lock.tryLock(1000)) return;
    try {
      var props = PropertiesService.getScriptProperties();
      var key = "SMS_AVAILABLE_NOW_WAKE_V1";
      var prior = JSON.parse(props.getProperty(key) || "[]");
      var pending = (Array.isArray(prior) ? prior : [prior]).filter(function(item) {
        return item.uid && item.queue && Date.now() - item.created < 120000;
      });
      if (pending.length >= 3 || pending.some(function(item) { return item.queue === queueId; })) return;
      var active = ScriptApp.getProjectTriggers();
      if (active.length >= 19) return; // Keep capacity for regular maintenance.
      var trigger = ScriptApp.newTrigger("wakeAvailableNowInboundV1_").timeBased().after(21000).create();
      pending.push({uid: String(trigger.getUniqueId()), queue: queueId, created: Date.now()});
      props.setProperty(key, JSON.stringify(pending));
    } finally {
      lock.releaseLock();
    }
  } catch (_) {
    console.log("SMS_PRIORITY_WAKE_FALLBACK");
  }
}

function wakeAvailableNowInboundV1_(event) {
  var uid = String(event && event.triggerUid || "");
  if (!uid) return;
  try {
    var lock = LockService.getScriptLock();
    if (!lock.tryLock(3000)) return;
    try {
      var key = "SMS_AVAILABLE_NOW_WAKE_V1";
      var props = PropertiesService.getScriptProperties();
      var raw = JSON.parse(props.getProperty(key) || "[]");
      var leases = Array.isArray(raw) ? raw : [raw];
      var pending = leases.find(function(item) { return item.uid === uid; });
      if (!pending || !pending.queue) return;
      var remaining = leases.filter(function(item) { return item.uid !== uid && Date.now() - item.created < 120000; });
      if (remaining.length) props.setProperty(key, JSON.stringify(remaining));
      else props.deleteProperty(key);
      if (Date.now() - pending.created > 120000) return;
    } finally {
      lock.releaseLock();
    }
    return runSmsInboundQueueV1_(pending.queue);
  } finally {
    // Never remove a recurring trigger or another event's wake-up.
    try {
      ScriptApp.getProjectTriggers().forEach(function(trigger) {
        if (trigger.getHandlerFunction() === "wakeAvailableNowInboundV1_" &&
            String(trigger.getUniqueId()) === uid) ScriptApp.deleteTrigger(trigger);
      });
    } catch (_) {}
  }
}

function ensureSmsOutboxTriggersBestEffortV14_() {
  var cache = CacheService.getScriptCache();
  var cacheKey = "sms_outbox_triggers_checked_v14";
  if (cache.get(cacheKey)) return;
  try {
    installSmsOutboxTriggers_();
    cache.put(cacheKey, "1", 60 * 60);
  } catch (err) {
    try {
      appendSmsDebugLog_("sms_trigger_maintenance_deferred", {
        reason: String(err)
      });
    } catch (_) {}
  }
}

function buildQueuedSmsInboundResponse_(queueId, messageId) {
  return {
    ok: true,
    queued: true,
    queue_id: queueId,
    message_id: messageId,
    should_reply: false,
    should_reply_text: "false",
    handoff_needed: false,
    handoff_needed_text: "false",
    reason: "Inbound safely queued for processing"
  };
}

function buildSmsInboundDedupeKey_(phone, message, messageId) {
  var digest = Utilities.computeDigest(
    Utilities.DigestAlgorithm.SHA_256,
    normalizePhone_(phone) + "|" + (String(messageId || "").trim()
      ? "id:" + String(messageId).trim()
      : "text:" + normalizeWhitespace_(String(message || "")).toLowerCase())
  );
  return Utilities.base64EncodeWebSafe(digest).replace(/=+$/, "");
}

function buildSmsInboundTransportFingerprint_(phone, message, receivedAt) {
  var normalizedReceivedAt = normalizeWhitespace_(String(receivedAt || "")).toLowerCase();
  var digest = Utilities.computeDigest(
    Utilities.DigestAlgorithm.SHA_256,
    normalizePhone_(phone) + "|" +
      normalizeWhitespace_(String(message || "")).toLowerCase() + "|" +
      normalizedReceivedAt
  );
  return Utilities.base64EncodeWebSafe(digest).replace(/=+$/, "");
}

function buildSmsInboundContentFingerprint_(phone, message) {
  var digest = Utilities.computeDigest(
    Utilities.DigestAlgorithm.SHA_256,
    normalizePhone_(phone) + "|" + normalizeWhitespace_(String(message || "")).toLowerCase()
  );
  return Utilities.base64EncodeWebSafe(digest).replace(/=+$/, "");
}

function processSmsInboundQueue_() {
  return runSmsInboundQueueV1_("");
}

function runSmsInboundQueueV1_(priorityQueueId) {
  if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) return { ok: true, maintenance: true, processed: 0 };
  var started = Date.now();
  var processed = 0;
  while (processed < (priorityQueueId ? 1 : 4) && Date.now() - started < 4.5 * 60 * 1000) {
    var claim = priorityQueueId ? claimSmsInboundForWakeV1_(priorityQueueId) : claimQueuedSmsInbound_();
    if (!claim) break;
    try {
      var sourceMute = ownerMutedSmsResponseV28_(claim.phone);
      if (sourceMute) {
        if (!completeQueuedSmsInbound_(claim, "processed", "", "", "intentional_skip", sourceMute.reason)) break;
        clearSmsInboundDecisionSnapshotV10_(claim.queue_id);
        processed++;
        continue;
      }
      var normalized = loadSmsInboundDecisionSnapshotV10_(claim.queue_id);
      var outboxRequestId = normalized && normalized.request_id || Utilities.getUuid();
      var pendingRegistration = null;
      if (!normalized) {
        var smsResult = handleIncomingSms_({
          action: "incoming_sms",
          phone: claim.phone,
          message: claim.message,
          received_at: claim.received_at,
          message_id: claim.message_id,
          recovery_retry: claim.attempts > 1
        }, claim.created_at_ms);
        normalized = normalizeTaskerPayload_(smsResult);
        normalized.request_id = outboxRequestId;
        normalized.message_id = claim.message_id;
        normalized.reply_to_phone = claim.phone;
        saveSmsInboundDecisionSnapshotV10_(claim.queue_id, normalized);
      }
      normalized = normalizeTaskerPayload_(normalized);
      if (normalized.speaker_perspective_blocked) {
        sendHandoffEmail_({
          handoff_type: "SPEAKER PERSPECTIVE REVIEW",
          phone: claim.phone,
          last_message: claim.message,
          history: []
        });
      }
      if (normalized.should_reply === true) {
        pendingRegistration = registerPendingSmsSendV10_({
          phone: claim.phone,
          message: claim.message,
          message_id: claim.message_id
        }, normalized, outboxRequestId, claim.queue_id);
        if (!pendingRegistration || pendingRegistration.ok === false || !(
          pendingRegistration.queued || pendingRegistration.duplicate || pendingRegistration.suppressed
        )) {
          var registrationError = new Error("Inbound reply did not reach a terminal outbox state");
          registrationError.retryable = true;
          registrationError.code = "SMS_INBOUND_REPLY_NOT_REGISTERED";
          throw registrationError;
        }
      }
      var disposition = classifySmsInboundDispositionV14_(normalized, pendingRegistration);
      if (!completeQueuedSmsInbound_(
        claim,
        "processed",
        "",
        outboxRequestId,
        disposition.type,
        disposition.reason
      )) {
        var completionBusy = new Error("Inbound completion is temporarily busy");
        completionBusy.retryable = true;
        completionBusy.code = "SMS_INBOUND_COMPLETION_BUSY";
        throw completionBusy;
      }
      clearSmsInboundDecisionSnapshotV10_(claim.queue_id);
      appendSmsDebugLog_("incoming_sms_queue_processed", {
        request_id: outboxRequestId,
        phone: claim.phone,
        message: claim.message,
        should_reply: normalized.should_reply_text || "",
        reply_text: normalized.reply_text || "",
        reason: normalized.reason || "",
        lead_status: normalized.lead_status || "",
        disposition: disposition.type,
        queue_id: claim.queue_id
      });
    } catch (err) {
      var retryable = !!(err && err.retryable);
      var exhausted = claim.attempts >= (retryable ? 8 : 3);
      completeQueuedSmsInbound_(
        claim,
        exhausted ? "failed" : "queued",
        String(err),
        "",
        exhausted ? "processing_failed" : "",
        exhausted ? String(err) : ""
      );
      if (exhausted) clearSmsInboundDecisionSnapshotV10_(claim.queue_id);
      appendSmsDebugLog_("incoming_sms_queue_error", {
        request_id: claim.queue_id,
        phone: claim.phone,
        message: claim.message,
        reason: String(err),
        attempts: claim.attempts
      });
      if (retryable) break;
    }
    processed++;
  }
  return { ok: true, processed: processed };
}

function classifySmsInboundDispositionV14_(normalized, pendingRegistration) {
  var decision = normalized || {};
  var handoff = !!(decision.handoff_needed || decision.needs_review || decision.alert_needed);
  if (decision.should_reply === true) {
    if (pendingRegistration && pendingRegistration.suppressed) {
      return {
        type: "manual_takeover",
        reason: String(pendingRegistration.reason || "Reply suppressed because manual takeover is active")
      };
    }
    return {
      type: handoff ? "reply_queued_and_manual_review" : "reply_queued",
      reason: String(decision.reason || "Reply registered in durable SMS outbox")
    };
  }
  if (handoff) {
    return {
      type: "manual_review",
      reason: String(decision.reason || "Manual review requested by conversation decision")
    };
  }
  return {
    type: "intentional_skip",
    reason: String(decision.reason || "No reply was intentionally required")
  };
}

function smsInboundDecisionSnapshotKeyV10_(queueId) {
  return "sms_inbound_decision_v10_" + String(queueId || "").replace(/[^A-Za-z0-9_-]/g, "");
}

function saveSmsInboundDecisionSnapshotV10_(queueId, normalized) {
  if (!queueId || !normalized) return;
  PropertiesService.getScriptProperties().setProperty(
    smsInboundDecisionSnapshotKeyV10_(queueId),
    JSON.stringify({ saved_at: Date.now(), decision: normalized })
  );
}

function loadSmsInboundDecisionSnapshotV10_(queueId) {
  if (!queueId) return null;
  var props = PropertiesService.getScriptProperties();
  var key = smsInboundDecisionSnapshotKeyV10_(queueId);
  var raw = props.getProperty(key);
  if (!raw) return null;
  try {
    var parsed = JSON.parse(raw);
    if (!parsed || !parsed.decision || Date.now() - Number(parsed.saved_at || 0) > 24 * 60 * 60 * 1000) {
      props.deleteProperty(key);
      return null;
    }
    return parsed.decision;
  } catch (_) {
    props.deleteProperty(key);
    return null;
  }
}

function clearSmsInboundDecisionSnapshotV10_(queueId) {
  if (!queueId) return;
  PropertiesService.getScriptProperties().deleteProperty(smsInboundDecisionSnapshotKeyV10_(queueId));
}

function normalizeSmsInboundFragmentTargetV10_(text) {
  return normalizeWhitespace_(
    String(text || "")
      .replace(/[\u2009\u200a\u200b\u200c\u200d\u2060\ufeff]/g, " ")
      .replace(/^[\s"'“”‘’]+|[\s"'“”‘’]+$/g, "")
  ).toLowerCase().replace(/['\u2018\u2019]/g, "");
}

function coalesceSmsInboundFragmentTextsV10_(fragmentTexts) {
  var seenFragmentTexts = {};
  var fragments = (fragmentTexts || []).map(function(fragmentText) {
    return normalizeWhitespace_(String(fragmentText || ""));
  }).filter(function(fragmentText) {
    if (!fragmentText) return false;
    var fragmentKey = fragmentText.toLowerCase();
    if (seenFragmentTexts[fragmentKey]) return false;
    seenFragmentTexts[fragmentKey] = true;
    return true;
  });

  // Some iMessage reaction notifications arrive as two bubbles:
  // `Liked “…”` followed by `to “…”`. Collapse only that exact, quoted,
  // duplicate-target shape so ordinary prose containing "to" is preserved.
  if (fragments.length === 2) {
    var explicitMatch = fragments[0].match(/^(liked|loved|emphasized|disliked|laughed at|questioned)\s+["“](.+?)["”]$/i);
    var continuationMatch = fragments[1].match(/^to\s+["“](.+?)["”]$/i);
    if (explicitMatch && continuationMatch) {
      var explicitTarget = normalizeSmsInboundFragmentTargetV10_(explicitMatch[2]);
      var continuationTarget = normalizeSmsInboundFragmentTargetV10_(continuationMatch[1]);
      if (explicitTarget && explicitTarget === continuationTarget) return fragments[0];
    }

    // Tasker may flatten the same reaction into one prose bubble, for example
    // `Loved Thanks ... thank you to Thanks ...`. Collapse only when both
    // sides are the same after removing the courtesy separator.
    var proseMatch = fragments[0].match(/^(liked|loved|emphasized|disliked|laughed at|questioned)\s+(.+)\s+(?:thank you|thanks?)\s+to\s+(.+)$/i);
    if (proseMatch && normalizeSmsInboundFragmentTargetV10_(proseMatch[2]) === normalizeSmsInboundFragmentTargetV10_(proseMatch[3])) {
      return fragments[0];
    }
  }

  // Preserve the boundary of a final opt-out bubble for the intent guard.
  if (fragments.length > 1 && /^(?:stop|unsubscribe|opt\s+out)[.!?]*$/i.test(fragments[fragments.length - 1])) {
    return fragments.join(". ");
  }
  return fragments.join(" ");
}

function claimQueuedSmsInbound_() {
  return claimSmsInboundForWakeV1_("");
}

function claimSmsInboundForWakeV1_(priorityQueueId) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_inbound_queue");
  if (!sheet || sheet.getLastRow() < 2) return null;
  ensureSmsSheetHeaders_(sheet, SMS_INBOUND_QUEUE_HEADERS_);
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(3000)) return null;
  try {
    var inboundRange = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_INBOUND_QUEUE_HEADERS_.length);
    var rows = inboundRange.getValues();
    // Google Sheets coerces a time-only inbound such as `1:00 PM` into a
    // JavaScript Date when getValues() is used. Keep typed timestamps and
    // leases, but always claim the message column exactly as displayed.
    var displayRows = typeof inboundRange.getDisplayValues === "function"
      ? inboundRange.getDisplayValues()
      : rows.map(function(row) { return row.map(function(value) { return String(value || ""); }); });
    var now = Date.now();
    for (var i = 0; i < rows.length; i++) {
      var status = String(rows[i][1] || "");
      var leaseUntil = new Date(rows[i][10]).getTime();
      if (status !== "queued" && !(status === "processing" && (!leaseUntil || leaseUntil < now))) continue;
      var createdAt = new Date(rows[i][0]).getTime();
      var phone = normalizePhone_(rows[i][5]);
      if (priorityQueueId) {
        if (String(rows[i][2] || "") !== priorityQueueId) continue;
        if (status !== "queued" || Number(rows[i][8] || 0) !== 0 || !createdAt || now - createdAt > 120000 ||
            !availableNowSignalV1_(displayRows[i][6]) || rows.some(function(row, index) {
              if (index === i) return false;
              return String(row[2]) === priorityQueueId || (normalizePhone_(row[5]) === phone &&
                (index > i || row[1] === "processing" || row[1] === "queued"));
            })) return null;
      }
      var fragmentIndexes = [i];
      var newestCreatedAt = createdAt;
      var previousFragmentAt = createdAt;
      for (var j = i + 1; j < rows.length; j++) {
        if (String(rows[j][1] || "") !== "queued" || normalizePhone_(rows[j][5]) !== phone) continue;
        var fragmentCreatedAt = new Date(rows[j][0]).getTime();
        if (!fragmentCreatedAt || !previousFragmentAt || fragmentCreatedAt - previousFragmentAt > 20000) break;
        fragmentIndexes.push(j);
        newestCreatedAt = Math.max(newestCreatedAt || 0, fragmentCreatedAt);
        previousFragmentAt = fragmentCreatedAt;
      }
      // Wait through the entire burst window. Each new bubble refreshes the
      // debounce, so one conversation turn is classified exactly once.
      if (status === "queued" && newestCreatedAt && now - newestCreatedAt < 20000) continue;

      var selectedIndex = fragmentIndexes[fragmentIndexes.length - 1];
      var combinedMessage = coalesceSmsInboundFragmentTextsV10_(fragmentIndexes.map(function(index) {
        return displayRows[index][6];
      }));
      // Commit the combined message and every source disposition in one Sheet
      // write. Retrying after a transient error can never concatenate an
      // already-combined row with a surviving source fragment.
      if (fragmentIndexes.length > 1) {
        var blockStart = fragmentIndexes[0];
        var blockEnd = selectedIndex;
        var blockValues = rows.slice(blockStart, blockEnd + 1).map(function(row) {
          return row.slice();
        });
        blockValues[selectedIndex - blockStart][6] = combinedMessage;
        for (var k = 0; k < fragmentIndexes.length - 1; k++) {
          var fragmentOffset = fragmentIndexes[k] - blockStart;
          blockValues[fragmentOffset][1] = "coalesced";
          blockValues[fragmentOffset][11] = "Combined with queue " + String(rows[selectedIndex][2] || "");
          blockValues[fragmentOffset][12] = new Date();
        }
        sheet.getRange(
          blockStart + 2,
          1,
          blockValues.length,
          SMS_INBOUND_QUEUE_HEADERS_.length
        ).setValues(blockValues);
        for (var b = 0; b < blockValues.length; b++) {
          rows[blockStart + b] = blockValues[b];
        }
        rows[selectedIndex][6] = combinedMessage;
      }

      var attempts = Number(rows[selectedIndex][8] || 0) + 1;
      var leaseToken = Utilities.getUuid();
      var sheetRow = selectedIndex + 2;
      var claimedInboundRow = rows[selectedIndex].slice();
      claimedInboundRow[6] = combinedMessage;
      claimedInboundRow[1] = "processing";
      claimedInboundRow[8] = attempts;
      claimedInboundRow[9] = leaseToken;
      claimedInboundRow[10] = new Date(now + 5 * 60 * 1000);
      // Status and lease metadata are one transition. A partial Sheets write
      // can no longer leave a processing row without a reclaimable lease.
      sheet.getRange(sheetRow, 1, 1, SMS_INBOUND_QUEUE_HEADERS_.length)
        .setValues([claimedInboundRow]);
      return {
        row: sheetRow,
        queue_id: String(rows[selectedIndex][2] || ""),
        created_at_ms: new Date(rows[selectedIndex][0]).getTime(),
        message_id: String(rows[selectedIndex][4] || ""),
        phone: normalizePhone_(rows[selectedIndex][5]),
        message: combinedMessage,
        received_at: String(rows[selectedIndex][7] || ""),
        attempts: attempts,
        lease_token: leaseToken
      };
    }
    return null;
  } finally {
    lock.releaseLock();
  }
}

function completeQueuedSmsInbound_(claim, status, error, outboxRequestId, disposition, dispositionReason) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_inbound_queue");
  if (!sheet || !claim || !claim.row) return false;
  ensureSmsSheetHeaders_(sheet, SMS_INBOUND_QUEUE_HEADERS_);
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return false;
  try {
    var currentRow = sheet.getRange(claim.row, 1, 1, SMS_INBOUND_QUEUE_HEADERS_.length).getValues()[0];
    var currentQueueId = String(currentRow[2] || "");
    var currentLease = String(currentRow[9] || "");
    if (currentQueueId !== claim.queue_id || currentLease !== claim.lease_token) return false;
    currentRow[1] = status;
    currentRow[9] = "";
    currentRow[10] = "";
    currentRow[11] = error || "";
    if (status === "processed") currentRow[12] = new Date();
    if (outboxRequestId) currentRow[13] = outboxRequestId;
    currentRow[14] = disposition || "";
    currentRow[15] = dispositionReason || "";
    currentRow[16] = disposition ? new Date() : "";
    sheet.getRange(claim.row, 1, 1, SMS_INBOUND_QUEUE_HEADERS_.length).setValues([currentRow]);
    return true;
  } finally {
    lock.releaseLock();
  }
}

function auditSmsInboundCompletenessV14_() {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_inbound_queue");
  if (!sheet || sheet.getLastRow() < 2) return { ok: true, audited: 0, alerted: 0 };
  ensureSmsSheetHeaders_(sheet, SMS_INBOUND_QUEUE_HEADERS_);

  var rowCount = sheet.getLastRow() - 1;
  var firstDataRow = Math.max(2, sheet.getLastRow() - 499);
  var rows = sheet.getRange(
    firstDataRow,
    1,
    sheet.getLastRow() - firstDataRow + 1,
    SMS_INBOUND_QUEUE_HEADERS_.length
  ).getValues();
  var now = Date.now();
  var needsProcessor = false;
  var alerted = 0;

  rows.forEach(function(row, index) {
    var createdAt = new Date(row[0]).getTime();
    if (!createdAt || createdAt < SMS_INBOUND_COMPLETENESS_V14_START_MS_) return;
    var status = String(row[1] || "");
    var leaseUntil = new Date(row[10]).getTime();
    var disposition = String(row[14] || "");
    var auditAlertedAt = row[17];
    var ageMs = now - createdAt;
    if (status === "queued" && ageMs >= 2 * 60 * 1000) needsProcessor = true;
    if (status === "processing" && (!leaseUntil || leaseUntil < now)) needsProcessor = true;
    if (auditAlertedAt) return;

    var auditReason = "";
    if (status === "failed") {
      auditReason = "INBOUND PROCESSING FAILED";
    } else if (status === "processed" && !disposition && ageMs >= 2 * 60 * 1000) {
      auditReason = "INBOUND OUTCOME MISSING";
    } else if (status === "processed" && disposition.indexOf("reply_queued") === 0 &&
               ageMs >= 2 * 60 * 1000 && !hasSmsOutboxRecordForInboundV14_(row)) {
      auditReason = "INBOUND REPLY OUTBOX MISSING";
    }
    if (!auditReason) return;

    sendSmsInboundCompletenessHandoffV14_(row, auditReason);
    sheet.getRange(firstDataRow + index, 18).setValue(new Date());
    alerted++;
  });

  // This is a second scheduler lane for stale queue work. It invokes the same
  // idempotent processor and does not alter classification or reply content.
  if (needsProcessor) processSmsInboundQueue_();
  return { ok: true, audited: rowCount, alerted: alerted, processor_invoked: needsProcessor };
}

function hasSmsOutboxRecordForInboundV14_(inboundRow) {
  var requestId = String(inboundRow && inboundRow[13] || "");
  var queueId = String(inboundRow && inboundRow[2] || "");
  if (!requestId && !queueId) return false;
  var sheet = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return false;
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
  for (var i = rows.length - 1; i >= 0; i--) {
    if (requestId && String(rows[i][2] || "") === requestId) return true;
    if (queueId && String(rows[i][16] || "") === queueId) return true;
  }
  return false;
}

function sendSmsInboundCompletenessHandoffV14_(inboundRow, reason) {
  var phone = normalizePhone_(inboundRow && inboundRow[5] || "");
  var context = getSmsLeadContextByPhone_(phone);
  lockSmsConversationAfterTransportAlertV10_(phone, reason);
  sendHandoffEmail_({
    handoff_type: reason,
    agent_name: context.agent_name,
    last_name: context.last_name,
    phone: phone,
    email: context.email,
    listing_address: context.listing_address,
    city: context.city,
    state: context.state,
    last_message: String(inboundRow && inboundRow[6] || ""),
    history: context.history
  });
  try {
    appendSmsDebugLog_("incoming_sms_completeness_alert", {
      request_id: String(inboundRow && inboundRow[2] || ""),
      phone: phone,
      message: String(inboundRow && inboundRow[6] || ""),
      reason: reason,
      disposition: String(inboundRow && inboundRow[14] || "")
    });
  } catch (_) {}
}

function extractSmsReactionSuffix_(text) {
  const match = /^(?:liked|loved|emphasized|disliked|laughed at|questioned)\s+(.+)$/i.exec(text);
  if (!match) return "";
  const payload = match[1];
  for (const separator of payload.matchAll(/\s+to\s+/gi)) {
    const first = payload.slice(0, separator.index);
    const rest = payload.slice(separator.index + separator[0].length);
    if (first.length < 20 || first.trim().split(/\s+/).length < 4 ||
        !rest.toLowerCase().startsWith(first.toLowerCase())) continue;
    const tail = rest.slice(first.length);
    // Sentence punctuation on the duplicated block establishes the boundary
    // between the quoted reaction and independent user-authored text.
    if (/[.!?]["”]?$/.test(first) && /^\s+\S/.test(tail)) return tail.trim();
  }
  return "";
}

function isUnsettledExactSmsReply_(entry, phone, crmRow, inboundText) {
  return ["send_started", "uncertain"].indexOf(String(entry[1] || "")) !== -1 &&
    normalizePhone_(entry[4]) === phone && Number(entry[17]) === crmRow &&
    Boolean(entry[16]) && normalizeWhitespace_(String(entry[6] || "")) === inboundText;
}

function hasUnsettledExactSmsReply_(rawPhone, crmRow, inboundText) {
  const phone = normalizePhone_(rawPhone);
  if (!phone || !crmRow) return false;
  const sheet = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
  const lastRow = sheet ? sheet.getLastRow() : 0;
  if (lastRow < 2) return false;
  return sheet.getRange(2, 5, lastRow - 1, 1)
    .createTextFinder(phone).matchEntireCell(true).findAll()
    .some(cell => isUnsettledExactSmsReply_(
      sheet.getRange(cell.getRow(), 1, 1, SMS_PENDING_SEND_HEADERS_.length).getValues()[0],
      phone, crmRow, normalizeWhitespace_(inboundText)
    ));
}

function registerPendingSmsSendV10_(body, normalized, requestId, inboundQueueId) {
  var sourceMute = ownerMutedSmsResponseV28_(body && body.phone);
  if (sourceMute) return sourceMute;
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends") || ss.insertSheet("sms_pending_sends");
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = String(normalized && normalized.reply_text || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var delaySeconds = Math.max(0, Number(normalized && normalized.delay_seconds || 15));
  var now = new Date();
  var pendingRow = [
    now, "queued", requestId, messageId, phone, replyText,
    String(body && body.message || ""), "", new Date(now.getTime() + delaySeconds * 1000),
    0, "", "", "", "", "", "", inboundQueueId || "", findSmsCrmRowByPhone_(phone), ""
  ];
  if (typeof hasPendingSmsTakeoverV11_ === "function" && hasPendingSmsTakeoverV11_(phone)) {
    return { ok: true, queued: false, suppressed: true, reason: "Manual takeover is pending" };
  }
  var lock = LockService.getScriptLock();
  var hasLock = lock.tryLock(3000);
  if (!hasLock) {
    // The durable inbound decision snapshot lets the queue retry this exact
    // registration. Never append without the lock because two workers could
    // otherwise create two sendable rows for the same inbound message.
    var busyError = new Error("Pending SMS registration is temporarily busy");
    busyError.retryable = true;
    busyError.code = "SMS_PENDING_REGISTRATION_BUSY";
    throw busyError;
  }
  try {
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues()
      : [];
    for (var i = rows.length - 1; i >= 0; i--) {
      var status = String(rows[i][1] || "");
      if (messageId && String(rows[i][3] || "") === messageId &&
          ["queued", "claimed", "send_started", "sent"].indexOf(status) !== -1) {
        return { ok: true, duplicate: true, pending_row: i + 2 };
      }
    }
    sheet.appendRow(pendingRow);
    return { ok: true, queued: true, pending_row: sheet.getLastRow() };
  } finally {
    lock.releaseLock();
  }
}

function claimPendingSmsSendV10_(body) {
  var storageRead = { complete: false };
  try {
    var result = claimPendingSmsSendOnceV36_(body, storageRead);
    if (storageRead.complete) recordSmsClaimStorageOutcomeV36_(true);
    return result;
  } catch (err) {
    if (!isSmsClaimStorageUnavailableV36_(err)) throw err;
    recordSmsClaimStorageOutcomeV36_(false);
    // A claim write may have committed before an exception. Do not replay it
    // here: the next ordinary poll reconciles this worker's existing lease.
    return { ok: true, should_send: false, should_send_text: "false", retryable: true,
      retry_after_seconds: 30, code: "SMS_CLAIM_STORAGE_UNAVAILABLE",
      reason: "SMS outbox storage temporarily unavailable; no SMS authorized" };
  }
}

function isSmsClaimStorageUnavailableV36_(err) {
  return /^(?:Exception:\s*)?(?:Service Spreadsheets failed while accessing document with id\s+[^\s.]+\.?|Service Spreadsheets timed out while accessing document with id\s+[^\s.]+\.?)$/i
    .test(String(err && err.message || err || "").trim());
}

function readSmsClaimSheetV36_() {
  // Only these non-mutating reads may be retried inside a request.
  for (var attempt = 0; attempt < 2; attempt++) {
    try {
      var ss = getSmsSpreadsheet_();
      var sheet = ss.getSheetByName("sms_pending_sends");
      return { sheet: sheet, lastRow: sheet ? sheet.getLastRow() : 0 };
    } catch (err) {
      if (attempt || !isSmsClaimStorageUnavailableV36_(err)) throw err;
      Utilities.sleep(250);
    }
  }
}

function recordSmsClaimStorageOutcomeV36_(healthy) {
  // Keep bounded diagnostics outside Sheets so the failing service is not
  // required to record its own outage. No phone, body, credential or lease.
  try {
    var props = PropertiesService.getScriptProperties();
    var key = "SMS_CLAIM_STORAGE_HEALTH_V36";
    var prior = JSON.parse(props.getProperty(key) || "null");
    if (healthy && prior && prior.recovered_at_ms) return;
    var lock = LockService.getUserLock();
    if (!lock.tryLock(100)) return;
    try {
      prior = JSON.parse(props.getProperty(key) || "null");
      if (healthy && prior && prior.recovered_at_ms) return;
      var now = Date.now();
      var state = healthy ? (prior || { failures: 0 }) : (prior && !prior.recovered_at_ms ? prior : {
        first_failure_at_ms: now, failures: 0, last_alert_at_ms: prior && prior.last_alert_at_ms || 0
      });
      if (healthy) state.recovered_at_ms = now;
      else { state.last_failure_at_ms = now; state.failures = Math.min(1000000, state.failures + 1); }
      state.event_at_ms = now;
      props.setProperty(key, JSON.stringify(state));
      if (typeof console !== "undefined") console.warn(JSON.stringify({
        event: healthy ? "sms_claim_storage_recovered" : "sms_claim_storage_unavailable",
        failures: state.failures, first_failure_at_ms: state.first_failure_at_ms
      }));
    } finally { lock.releaseLock(); }
  } catch (_) { /* Diagnostics must never authorize, replay or fail a claim. */ }
}

function monitorSmsClaimStorageV36_() {
  var props = PropertiesService.getScriptProperties();
  var state = JSON.parse(props.getProperty("SMS_CLAIM_STORAGE_HEALTH_V36") || "null");
  if (!state) return;
  var lock = LockService.getUserLock();
  if (!lock.tryLock(100)) return;
  try {
    state = JSON.parse(props.getProperty("SMS_CLAIM_STORAGE_HEALTH_V36") || "null");
    if (!state) return;
    if (state.event_at_ms && state.logged_event_at_ms !== state.event_at_ms) {
      try {
        appendSmsDebugLog_("sms_claim_storage_status", {
          status: state.recovered_at_ms ? "ready" : "unavailable", failures: state.failures,
          observed_at: new Date(state.event_at_ms).toISOString(), contract: "claim-storage-v36",
          first_failure_at_ms: state.first_failure_at_ms || 0
        });
        state.logged_event_at_ms = state.event_at_ms;
        props.setProperty("SMS_CLAIM_STORAGE_HEALTH_V36", JSON.stringify(state));
      } catch (_) { /* Retain the event and still escalate a sustained outage. */ }
    }
    if (!state || state.recovered_at_ms || state.failures < 3 ||
        Date.now() - state.first_failure_at_ms < 10 * 60 * 1000 ||
        (state.last_alert_at_ms && Date.now() - state.last_alert_at_ms < 30 * 60 * 1000)) return;
    sendSystemAlertEmail_("SMS OUTBOX STORAGE DELAY", [
      "Google Sheets has repeatedly failed during SMS queue claims for at least ten minutes.",
      "No SMS is authorized by the failed requests. Existing messages and leases are preserved for fresh normal polling.",
      "This is an operational storage warning, not agent interest or a human-takeover instruction.",
      "Failures: " + state.failures,
      "First failure: " + new Date(state.first_failure_at_ms).toISOString(),
      "Inspect SMS_CLAIM_STORAGE_HEALTH_V36 and the current outbox before any manual recovery. Never blindly resend."
    ].join("\n"));
    state.last_alert_at_ms = Date.now();
    props.setProperty("SMS_CLAIM_STORAGE_HEALTH_V36", JSON.stringify(state));
  } finally { lock.releaseLock(); }
}

function isInboundAnswerPendingV39_(row) {
  var inbound = String(row && row[6] || "").trim();
  return !!(String(row && row[16] || "").trim() && inbound &&
    inbound.indexOf("__") !== 0 && !/^followup-video-/.test(String(row && row[3] || "")));
}

function pendingSmsClaimOrderV39_(rows) {
  var answers = [], ordinary = [];
  rows.forEach(function(row, index) {
    (isInboundAnswerPendingV39_(row) ? answers : ordinary).push(index);
  });
  return answers.concat(ordinary);
}

function claimPendingSmsSendOnceV36_(body, storageRead) {
  var snapshot = readSmsClaimSheetV36_();
  var sheet = snapshot.sheet;
  if (!sheet || snapshot.lastRow < 2) {
    storageRead.complete = !!sheet;
    return noPendingSmsClaim_();
  }
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var workerId = String(body && body.worker_id || "pixel-v10").trim();
  try {
    var warmRows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
    var warmNow = Date.now();
    for (var warmIndex = 0; warmIndex < warmRows.length; warmIndex++) {
      var warmRow = warmRows[warmIndex];
      var warmStatus = String(warmRow[1] || "");
      var warmNotBefore = new Date(warmRow[8]).getTime();
      var warmLeaseUntil = new Date(warmRow[11]).getTime();
      var warmDue = warmStatus === "queued" && (!warmNotBefore || warmNotBefore <= warmNow);
      var warmExpired = warmStatus === "claimed" && (!warmLeaseUntil || warmLeaseUntil < warmNow) && !warmRow[13];
      var warmActive = warmStatus === "claimed" && String(warmRow[18] || "") === workerId &&
        warmLeaseUntil && warmLeaseUntil >= warmNow;
      if ((warmDue || warmExpired || warmActive) &&
          prewarmVideoFollowupPronunciationV24_(parseVideoFollowupMetadataV19_(warmRow))) break;
    }
  } catch (_) { /* A raced or unavailable snapshot cannot authorize a claim. */ }
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(3000)) return busyPendingSmsClaim_();
  var previousCacheOnly = VIDEO_PRONUNCIATION_CACHE_ONLY_V24_;
  VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = true;
  try {
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
    storageRead.complete = true;
    var now = Date.now();
    var retryableFeaturePending = false;

    // A lost HTTP response must return the same active lease to this worker,
    // never claim a second conversation.
    for (var activeIndex = 0; activeIndex < rows.length; activeIndex++) {
      var activeStatus = String(rows[activeIndex][1] || "");
      var activeLeaseUntil = new Date(rows[activeIndex][11]).getTime();
      if (activeStatus !== "claimed" || String(rows[activeIndex][18] || "") !== workerId ||
          !activeLeaseUntil || activeLeaseUntil < now) continue;
      if (ownerSmsSourceMuteReasonV28_(rows[activeIndex][4])) {
        sheet.getRange(activeIndex + 2, 2).setValue("superseded");
        sheet.getRange(activeIndex + 2, 16).setValue(ownerSmsSourceMuteReasonV28_(rows[activeIndex][4]));
        continue;
      }
      var activeInitialWindow = initialSmsPendingWindowDecisionV27_(rows[activeIndex], new Date(now));
      if (activeInitialWindow && !activeInitialWindow.eligible) {
        rows[activeIndex] = deferInitialSmsPendingRowV27_(sheet, activeIndex + 2, rows[activeIndex], activeInitialWindow);
        continue;
      }
      var activeHoliday = scheduledSmsHolidayPendingDecisionV40_(rows[activeIndex], new Date(now));
      if (activeHoliday) {
        rows[activeIndex] = deferThanksgivingFollowupV38_(sheet, activeIndex + 2, rows[activeIndex], activeHoliday);
        continue;
      }
      if (isOwnerVideoProbeRowV20_(rows[activeIndex]) || parseVideoFollowupMetadataV19_(rows[activeIndex]) || /^followup-video-/.test(String(rows[activeIndex][3] || ""))) {
        var activeDecision = {};
        var activeStaleReason = getPendingSmsStaleReason_(rows[activeIndex], activeDecision);
        if (activeStaleReason === "Personalized follow-up eligibility temporarily unavailable") return busyPendingSmsClaim_();
        if (activeStaleReason) {
          if (activeDecision.audited) {
            try {
              var blockedActive = appendVideoDecisionEvidenceV26_(rows[activeIndex], "claim_blocked", activeDecision.eligibility, rows[activeIndex][10]);
              blockedActive[1] = "superseded";
              blockedActive[15] = activeStaleReason;
              persistVideoDecisionTransitionV26_(sheet, activeIndex + 2, blockedActive);
              rows[activeIndex] = blockedActive;
            } catch (_) { return busyPendingSmsClaim_(); }
            continue;
          }
          sheet.getRange(activeIndex + 2, 2).setValue("superseded");
          sheet.getRange(activeIndex + 2, 16).setValue(activeStaleReason);
          rows[activeIndex][1] = "superseded";
          continue;
        }
        if (activeDecision.audited) {
          try {
            if (!hasVideoDecisionStageV26_(rows[activeIndex], "claim", rows[activeIndex][10])) return busyPendingSmsClaim_();
            appendVideoDecisionEvidenceV26_(rows[activeIndex], "claim", activeDecision.eligibility, rows[activeIndex][10]);
          } catch (_) { return busyPendingSmsClaim_(); }
        }
      }
      return buildPendingSmsClaimResponse_(rows[activeIndex], activeIndex + 2);
    }

    // Existing active leases above retain precedence. New inbound answers do
    // not wait behind a bulk outreach batch; every existing guard still runs.
    var claimOrder = pendingSmsClaimOrderV39_(rows);
    for (var claimPosition = 0; claimPosition < claimOrder.length; claimPosition++) {
      var i = claimOrder[claimPosition];
      var status = String(rows[i][1] || "");
      var notBefore = new Date(rows[i][8]).getTime();
      var leaseUntil = new Date(rows[i][11]).getTime();
      var eligible = status === "queued" && (!notBefore || notBefore <= now);
      if (status === "claimed" && (!leaseUntil || leaseUntil < now) && !rows[i][13]) eligible = true;
      if (!eligible) continue;

      var sheetRow = i + 2;
      var recovery = parseVideoFollowupMetadataV19_(rows[i]);
      var recoveryV2 = recovery && recovery.owner_delivery_recovery;
      var recoveryV2Exhausted = recoveryV2 && (now >= Date.parse(recoveryV2.expires_at) ||
        Number(rows[i][9]) >= recoveryV2.maximum_claim_attempts ||
        recoverySendAuthorizationExistsV33_(recovery));
      if (recoveryV2Exhausted || (recovery && recovery.owner_text_recovery && !recoveryV2 && Number(rows[i][9]) >= 2)) {
        sheet.getRange(sheetRow, 2).setValue("failed");
        sheet.getRange(sheetRow, 16).setValue("Owner-authorized recovery claim exhausted without a send receipt; manual reconciliation required");
        continue;
      }
      var initialWindow = initialSmsPendingWindowDecisionV27_(rows[i], new Date(now));
      if (initialWindow && !initialWindow.eligible) {
        rows[i] = deferInitialSmsPendingRowV27_(sheet, sheetRow, rows[i], initialWindow);
        retryableFeaturePending = true;
        continue;
      }
      var followupHoliday = scheduledSmsHolidayPendingDecisionV40_(rows[i], new Date(now));
      if (followupHoliday) {
        rows[i] = deferThanksgivingFollowupV38_(sheet, sheetRow, rows[i], followupHoliday);
        retryableFeaturePending = true;
        continue;
      }
      var claimDecision = {};
      var staleReason = getPendingSmsStaleReason_(rows[i], claimDecision);
      if (staleReason === "Personalized follow-up eligibility temporarily unavailable") {
        retryableFeaturePending = true;
        continue;
      }
      if (staleReason) {
        if (claimDecision.audited) {
          var blockedClaim;
          try {
            blockedClaim = appendVideoDecisionEvidenceV26_(rows[i], "claim_blocked", claimDecision.eligibility, rows[i][10]);
          } catch (_) { retryableFeaturePending = true; continue; }
          blockedClaim[1] = "superseded";
          blockedClaim[15] = staleReason;
          try { persistVideoDecisionTransitionV26_(sheet, sheetRow, blockedClaim); }
          catch (_) { return busyPendingSmsClaim_(); }
          continue;
        }
        sheet.getRange(sheetRow, 2).setValue("superseded");
        sheet.getRange(sheetRow, 16).setValue(staleReason);
        continue;
      }

      var phone = normalizePhone_(rows[i][4]);
      if (phone.length !== 10 || !String(rows[i][5] || "").trim()) {
        sheet.getRange(sheetRow, 2).setValue("failed");
        sheet.getRange(sheetRow, 16).setValue("Invalid destination or empty reply");
        continue;
      }

      var leaseToken = Utilities.getUuid();
      var attempts = Number(rows[i][9] || 0) + 1;
      var claimedPendingRow = rows[i].slice();
      claimedPendingRow[1] = "claimed";
      claimedPendingRow[9] = attempts;
      claimedPendingRow[10] = leaseToken;
      claimedPendingRow[11] = new Date(now + 5 * 60 * 1000);
      claimedPendingRow[12] = new Date();
      claimedPendingRow[18] = workerId;
      // Commit ownership, token, lease, and worker together. If this write
      // fails, the prior queued/expired state remains eligible for retry.
      if (claimDecision.audited) {
        try {
          claimedPendingRow = appendVideoDecisionEvidenceV26_(claimedPendingRow, "claim", claimDecision.eligibility, leaseToken);
        } catch (_) { retryableFeaturePending = true; continue; }
        // A failed write/readback may already own this lease. Do not claim a
        // second conversation until the next fresh poll reconciles ownership.
        try { persistVideoDecisionTransitionV26_(sheet, sheetRow, claimedPendingRow); }
        catch (_) { return busyPendingSmsClaim_(); }
      } else {
        sheet.getRange(sheetRow, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([claimedPendingRow]);
      }
      rows[i] = claimedPendingRow;
      return buildPendingSmsClaimResponse_(claimedPendingRow, sheetRow);
    }
    return retryableFeaturePending ? busyPendingSmsClaim_() : noPendingSmsClaim_();
  } finally {
    VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = previousCacheOnly;
    lock.releaseLock();
  }
}

function buildPendingSmsClaimResponse_(row, sheetRow) {
  try {
    var metadata = parseVideoFollowupMetadataV19_(row);
    if (metadata && metadata.audit_contract === "followup-decision-v1" && typeof CacheService !== "undefined") {
      CacheService.getScriptCache().put("SMS_LEASE_WARM_V33_" + String(row[10]), JSON.stringify({
        request_id: String(row[2]), message_id: String(row[3]), phone: normalizePhone_(row[4]), lease_token: String(row[10]),
        metadata: { audit_contract: metadata.audit_contract, video_variant: metadata.video_variant,
          first_name: metadata.first_name, video_speech_proof: metadata.video_speech_proof }
      }), 300);
    }
  } catch (_) { /* A missing cache falls back to full fresh lookup. */ }
  return {
    ok: true,
    should_send: true,
    should_send_text: "true",
    pending_row: sheetRow,
    request_id: String(row[2] || ""),
    message_id: String(row[3] || ""),
    phone: normalizePhone_(row[4]),
    reply_text: String(row[5] || ""),
    inbound_text: String(row[6] || ""),
    lease_token: String(row[10] || ""),
    attempts: Number(row[9] || 0)
  };
}

function noPendingSmsClaim_() {
  return { ok: true, should_send: false, should_send_text: "false", reason: "No due SMS reply" };
}

function busyPendingSmsClaim_() {
  return {
    ok: true,
    should_send: false,
    should_send_text: "false",
    retryable: true,
    retry_after_seconds: 5,
    reason: "SMS outbox temporarily busy; retry"
  };
}

function markPendingSmsSendStartedV10_(body, decisionLocked, requestStartedAt) {
  var requestStart = requestStartedAt === undefined ? Date.now() : requestStartedAt;
  if (!decisionLocked && typeof CacheService !== "undefined") {
    var warm = null;
    try { warm = JSON.parse(CacheService.getScriptCache().get("SMS_LEASE_WARM_V33_" + String(body.lease_token || "")) || "null"); } catch (_) {}
    if (warm && warm.request_id === String(body.request_id || body.sms_request_id || "") &&
        warm.message_id === String(body.message_id || "") && warm.phone === normalizePhone_(body.phone) &&
        warm.lease_token === String(body.lease_token || "") && warm.metadata && warm.metadata.audit_contract === "followup-decision-v1") {
      // Cached data only selects immutable lexical warm-up. The locked call
      // still rereads the actual lease, receipt, media, CRM and all controls.
      prewarmVideoFollowupPronunciationV24_(warm.metadata);
      var warmLock = LockService.getScriptLock();
      if (!warmLock.tryLock(3000)) return { ok: false, should_send: false, retryable: true, reason: "Follow-up decision evidence is busy" };
      var savedMode = VIDEO_PRONUNCIATION_CACHE_ONLY_V24_;
      VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = true;
      try {
        var warmedResult = markPendingSmsSendStartedV10_(body, true, requestStart);
        warmedResult.cached_warmup_used = true;
        return warmedResult;
      }
      finally { VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = savedMode; warmLock.releaseLock(); }
    }
  }
  var match;
  var correlationMode = "exact_text";
  try {
    match = findPendingSmsRowByExactLeaseIdentityV10_(body, ["claimed", "send_started"]);
    correlationMode = "exact_lease_identity";
    if (!match.ok) {
      match = findLeasedPendingSmsRow_(body, ["claimed", "send_started"]);
      correlationMode = "exact_text";
    }
  } catch (err) {
    if (/^followup-video-/.test(String(body && body.message_id || ""))) {
      return { ok: false, should_send: false, retryable: true, reason: "Personalized follow-up lease could not be verified" };
    }
    throw err;
  }
  if (!match.ok) return match;
  var holiday = scheduledSmsHolidayPendingDecisionV40_(match.values, new Date());
  if (holiday) {
    if (String(match.values[1]) === "send_started" || match.values[13]) return {
      ok: false, should_send: false, retryable: false, status: String(match.values[1]),
      reason: "Prior send authorization needs reconciliation; Thanksgiving hold never authorizes a resend"
    };
    deferThanksgivingFollowupV38_(match.sheet, match.row, match.values, holiday);
    return { ok: false, should_send: false, retryable: true, status: "queued", reason: holiday.reason,
      retry_after_seconds: Math.max(60, Math.ceil((holiday.not_before.getTime() - Date.now()) / 1000)) };
  }
  var remainingLease = new Date(match.values[11]).getTime() - Date.now();
  if (String(match.values[1]) === "claimed" && (!isFinite(remainingLease) || remainingLease < 30000)) {
    return { ok: false, should_send: false, retryable: true, reason: "Claim lease is too close to expiry; no SMS authorized" };
  }
  var initialWindow = initialSmsPendingWindowDecisionV27_(match.values, new Date());
  if (initialWindow && !initialWindow.eligible) {
    deferInitialSmsPendingRowV27_(match.sheet, match.row, match.values, initialWindow);
    return {
      ok: false,
      should_send: false,
      retryable: true,
      status: "queued",
      reason: initialWindow.reason,
      retry_after_seconds: Math.max(60, Math.ceil(((initialWindow.not_before || new Date(Date.now() + 15 * 60 * 1000)).getTime() - Date.now()) / 1000))
    };
  }
  var auditedMetadata = parseVideoFollowupMetadataV19_(match.values);
  var audited = auditedMetadata && auditedMetadata.audit_contract === "followup-decision-v1";
  if (audited && !decisionLocked) {
    prewarmVideoFollowupPronunciationV24_(auditedMetadata);
    var decisionLock = LockService.getScriptLock();
    if (!decisionLock.tryLock(3000)) return { ok: false, should_send: false, retryable: true, reason: "Follow-up decision evidence is busy" };
    var previousCacheOnly = VIDEO_PRONUNCIATION_CACHE_ONLY_V24_;
    VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = true;
    try { return markPendingSmsSendStartedV10_(body, true, requestStart); }
    finally { VIDEO_PRONUNCIATION_CACHE_ONLY_V24_ = previousCacheOnly; decisionLock.releaseLock(); }
  }
  var startDecision = {};
  var staleReason = getPendingSmsStaleReason_(match.values, startDecision, decisionLocked ? match.pendingRows : undefined);
  if (staleReason === "Personalized follow-up eligibility temporarily unavailable") {
    return { ok: false, should_send: false, retryable: true, status: String(match.values[1] || ""), reason: staleReason };
  }
  if (staleReason) {
    if (audited) {
      try {
        var blockedStart = appendVideoDecisionEvidenceV26_(match.values, "send_start_blocked", startDecision.eligibility, match.values[10]);
        blockedStart[1] = "superseded";
        blockedStart[15] = staleReason;
        blockedStart[10] = "";
        blockedStart[11] = "";
        blockedStart[18] = "";
        persistVideoDecisionTransitionV26_(match.sheet, match.row, blockedStart);
      } catch (_) { return { ok: false, should_send: false, retryable: true, reason: "Follow-up decision evidence could not be confirmed" }; }
      return { ok: false, should_send: false, status: "superseded", reason: staleReason };
    }
    match.sheet.getRange(match.row, 2).setValue("superseded");
    match.sheet.getRange(match.row, 16).setValue(staleReason);
    match.sheet.getRange(match.row, 11, 1, 2).setValues([["", ""]]);
    match.sheet.getRange(match.row, 19).setValue("");
    return { ok: false, should_send: false, status: "superseded", reason: staleReason };
  }
  if (String(match.values[1] || "") === "send_started") {
    if (audited) {
      try {
        if (!hasVideoDecisionStageV26_(match.values, "send_start", match.values[10])) throw new Error("Missing original send-start evidence");
        appendVideoDecisionEvidenceV26_(match.values, "send_start", startDecision.eligibility, match.values[10]);
      } catch (_) { return { ok: false, should_send: false, retryable: true, reason: "Follow-up decision evidence could not be confirmed" }; }
    }
    return {
      ok: true,
      duplicate: true,
      status: "send_started",
      pending_row: match.row,
      correlation_mode: correlationMode
    };
  }
  if (Date.now() - requestStart >= 23000) {
    return { ok: false, should_send: false, retryable: true, status: "claimed",
      reason: "Send-start deadline reached before authorization; no SMS authorized",
      server_elapsed_ms: Date.now() - requestStart };
  }
  if (audited) {
    try {
      if (!hasVideoDecisionStageV26_(match.values, "claim", match.values[10])) throw new Error("Missing original claim evidence");
      var started = appendVideoDecisionEvidenceV26_(match.values, "send_start", startDecision.eligibility, match.values[10]);
      started[1] = "send_started";
      started[13] = new Date();
      persistVideoDecisionTransitionV26_(match.sheet, match.row, started);
    } catch (_) { return { ok: false, should_send: false, retryable: true, reason: "Follow-up decision evidence could not be confirmed" }; }
  } else {
    match.sheet.getRange(match.row, 2).setValue("send_started");
    match.sheet.getRange(match.row, 14).setValue(new Date());
  }
  return {
    ok: true,
    status: "send_started",
    pending_row: match.row,
    server_elapsed_ms: Date.now() - requestStart,
    correlation_mode: correlationMode
  };
}

function requeuePendingSmsSendAfterFailureV10_(body) {
  var match = findLeasedPendingSmsRow_(body, ["claimed", "send_started"]);
  if (!match.ok) return match;
  var attempts = Number(match.values[9] || 0);
  var ownerProbe = isOwnerVideoProbeRowV20_(match.values);
  var recoveryMetadata = parseVideoFollowupMetadataV19_(match.values);
  var ownerRecoveryExhausted = recoveryMetadata && (recoveryMetadata.owner_delivery_recovery ||
    (recoveryMetadata.owner_text_recovery && attempts >= 2));
  var nextStatus = ownerProbe || ownerRecoveryExhausted || attempts >= 3 ? "failed" : "queued";
  match.sheet.getRange(match.row, 2).setValue(nextStatus);
  match.sheet.getRange(match.row, 9).setValue(new Date(Date.now() + 2 * 60 * 1000));
  match.sheet.getRange(match.row, 11, 1, 4).setValues([["", "", "", ""]]);
  match.sheet.getRange(match.row, 19).setValue("");
  match.sheet.getRange(match.row, 16).setValue(String(body && (body.error || body.reason) || "SMS Failure event"));
  var result = { ok: true, status: nextStatus, pending_row: match.row, attempts: attempts };
  if (ownerProbe) result.owner_video_probe = true;
  return result;
}

function findLeasedPendingSmsRow_(body, allowedStatuses) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: false, reason: "No pending-send ledger is available" };
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var requestId = String(body && (body.request_id || body.sms_request_id) || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var leaseToken = String(body && body.lease_token || "").trim();
  if (!leaseToken) return { ok: false, reason: "Exact lease token is required" };
  var count = sheet.getLastRow();
  var tokens = sheet.getRange(2, 11, count - 1, 1).getValues();
  var positions = [];
  tokens.forEach(function(entry, index) { if (String(entry[0] || "") === leaseToken) positions.push(index + 2); });
  if (positions.length !== 1) return { ok: false, reason: "Lease is missing or ambiguous" };
  var rows = [sheet.getRange(positions[0], 1, 1, SMS_PENDING_SEND_HEADERS_.length).getValues()[0]];
  if (sheet.getLastRow() !== count || String(rows[0][10] || "") !== leaseToken) {
    return { ok: false, reason: "Lease changed during lookup" };
  }
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = normalizePendingSmsReply_(body && body.reply_text || "");
  for (var i = rows.length - 1; i >= 0; i--) {
    if (allowedStatuses.indexOf(String(rows[i][1] || "")) === -1) continue;
    if (requestId && String(rows[i][2] || "") !== requestId) continue;
    if (messageId && String(rows[i][3] || "") !== messageId) continue;
    if (!leaseToken || String(rows[i][10] || "") !== leaseToken) continue;
    if (phone && normalizePhone_(rows[i][4]) !== phone) continue;
    if (replyText && normalizePendingSmsReply_(rows[i][5]) !== replyText) continue;
    return { ok: true, sheet: sheet, row: positions[0], values: rows[i] };
  }
  return { ok: false, reason: "No exact leased send matched the callback" };
}

// Tasker can alter an echoed form value without altering the SMS Android was
// asked to send. The request, message, phone, and one-time lease together bind
// the callback to one exact pending row, so this fallback never matches on
// phone or text alone.
function findPendingSmsRowByExactLeaseIdentityV10_(body, allowedStatuses) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) {
    return { ok: false, reason: "No pending-send ledger is available" };
  }
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var rows = sheet.getRange(
    2,
    1,
    sheet.getLastRow() - 1,
    SMS_PENDING_SEND_HEADERS_.length
  ).getValues();
  var rowIndex = findPendingSmsRowIndexByExactLeaseIdentityV10_(rows, body, allowedStatuses);
  if (rowIndex < 0) {
    return {
      ok: false,
      reason: rowIndex === -2
        ? "Exact lease correlation requires request, message, phone, and lease"
        : "No pending send matched the exact lease identity"
    };
  }
  return {
    ok: true,
    sheet: sheet,
    row: rowIndex + 2,
    values: rows[rowIndex],
    pendingRows: rows,
    correlation_mode: "exact_lease_identity"
  };
}

function findPendingSmsRowIndexByExactLeaseIdentityV10_(rows, body, allowedStatuses) {
  var requestId = String(body && (body.request_id || body.sms_request_id) || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var phone = normalizePhone_(body && body.phone || "");
  var leaseToken = String(body && body.lease_token || "").trim();
  if (!requestId || !messageId || !phone || !leaseToken) return -2;

  for (var i = rows.length - 1; i >= 0; i--) {
    if (allowedStatuses.indexOf(String(rows[i][1] || "")) === -1) continue;
    if (String(rows[i][2] || "") !== requestId) continue;
    if (String(rows[i][3] || "") !== messageId) continue;
    if (normalizePhone_(rows[i][4]) !== phone) continue;
    if (String(rows[i][10] || "") !== leaseToken) continue;
    return i;
  }
  return -1;
}

function testSmsReceiptLeaseIdentity_() {
  var row = [
    new Date(), "send_started", "request-1", "message-1", "4075528213",
    "I’ve handled short sales for 15+ years.", "", "", "", 1,
    "lease-1", new Date(), new Date(), new Date(), "", "", "", 4900, "pixel-v16"
  ];
  var alteredEcho = {
    request_id: "request-1",
    message_id: "message-1",
    phone: "407-552-8213",
    reply_text: "I’ve handled short sales for 15  years.",
    lease_token: "lease-1"
  };
  var matched = findPendingSmsRowIndexByExactLeaseIdentityV10_(
    [row], alteredEcho, ["claimed", "send_started", "sent"]
  );
  if (matched !== 0) throw new Error("Exact lease identity did not recover altered receipt text");

  alteredEcho.lease_token = "wrong-lease";
  if (findPendingSmsRowIndexByExactLeaseIdentityV10_(
    [row], alteredEcho, ["claimed", "send_started", "sent"]
  ) !== -1) {
    throw new Error("Exact lease identity accepted a mismatched lease");
  }
  delete alteredEcho.message_id;
  if (findPendingSmsRowIndexByExactLeaseIdentityV10_(
    [row], alteredEcho, ["claimed", "send_started", "sent"]
  ) !== -2) {
    throw new Error("Exact lease identity accepted incomplete identifiers");
  }
  return { ok: true };
}

function testInitialSmsReceiptRowShiftRecoveryV14_() {
  function makeLeadRow(phone, stableId) {
    var row = [];
    for (var i = 0; i < 28; i++) row.push("");
    row[2] = phone;
    row[27] = stableId;
    return row;
  }

  var rows = {
    4: makeLeadRow("555-444-0000", "other-stable"),
    5: makeLeadRow("555-222-0000", "bad-phone"),
    6: makeLeadRow("555-333-0000", ""),
    8: makeLeadRow("864-420-8441", "11056829")
  };
  var fakeSheet = {
    getLastRow: function() {
      return 8;
    },
    getRange: function(row, col, numRows, numCols) {
      return {
        getValue: function() {
          var values = rows[row] || [];
          return values[col - 1] || "";
        },
        getValues: function() {
          var output = [];
          for (var r = row; r < row + numRows; r++) {
            var source = rows[r] || [];
            var copy = source.slice(0, numCols);
            while (copy.length < numCols) copy.push("");
            output.push(copy);
          }
          return output;
        }
      };
    }
  };

  var stableResolved = resolveInitialSmsReceiptRowV14_(
    fakeSheet,
    10,
    "8644208441",
    { stable_id: "11056829" }
  );
  if (!stableResolved.ok || stableResolved.row !== 8 || stableResolved.mode !== "stable_id") {
    throw new Error("Initial SMS receipt did not recover the shifted row by stable ID");
  }

  var uniquePhoneResolved = resolveInitialSmsReceiptRowV14_(
    fakeSheet,
    10,
    "5553330000",
    {}
  );
  if (!uniquePhoneResolved.ok || uniquePhoneResolved.row !== 6 || uniquePhoneResolved.mode !== "unique_phone") {
    throw new Error("Initial SMS receipt did not recover the shifted row by unique phone");
  }

  var mismatch = resolveInitialSmsReceiptRowV14_(
    fakeSheet,
    10,
    "5551110000",
    { stable_id: "bad-phone" }
  );
  if (mismatch.ok) {
    throw new Error("Initial SMS receipt accepted a stable ID with the wrong phone");
  }

  var wrongStableSamePhone = resolveInitialSmsReceiptRowV14_(
    fakeSheet,
    4,
    "5554440000",
    { stable_id: "missing-stable" }
  );
  if (wrongStableSamePhone.ok) {
    throw new Error("Initial SMS receipt accepted a same-phone row with the wrong stable ID");
  }

  return {
    ok: true,
    stable_row: stableResolved.row,
    unique_phone_row: uniquePhoneResolved.row
  };
}

function normalizePendingSmsInboundText_(value) {
  return normalizeWhitespace_(String(value || "")).toLowerCase();
}

function testPendingSmsStaleTextNormalization_() {
  var original = normalizePendingSmsInboundText_("Handling it Myself.  I'm a pro with it.");
  var stored = normalizePendingSmsInboundText_("handling it myself. i'm a pro with it.");
  if (original !== stored) throw new Error("Equivalent inbound text did not normalize identically");

  var newer = normalizePendingSmsInboundText_("Handling it myself, but I have another question.");
  if (original === newer) throw new Error("Genuinely newer inbound text was treated as equivalent");
  return { ok: true };
}

function shouldCarryOutstandingSpecificFeeReplyV15_(replyText, originalInboundText, currentInboundText, rowObj) {
  if (typeof isSpecificFeeReplyText_ !== "function" || !isSpecificFeeReplyText_(replyText)) return false;
  if (typeof isPaymentOrFeeQuestionSignal_ !== "function" || !isPaymentOrFeeQuestionSignal_(originalInboundText)) {
    return false;
  }
  var deliveredTexts = [];
  if (typeof getHistoryArray_ === "function") {
    deliveredTexts = getHistoryArray_(rowObj && rowObj[HEADERS.history_json])
      .filter(function(entry) { return entry && String(entry.role || "").toLowerCase() === "assistant"; })
      .map(function(entry) { return String(entry.text || ""); });
  }
  deliveredTexts.push(String(rowObj && rowObj[HEADERS.last_outbound_text] || ""));
  if (deliveredTexts.some(isSpecificFeeReplyText_)) return false;

  return isPaymentOrFeeQuestionSignal_(currentInboundText) ||
    (typeof isPresentServiceInterestSignal_ === "function" && isPresentServiceInterestSignal_(currentInboundText)) ||
    (typeof isPhoneCallInterestSignal_ === "function" && isPhoneCallInterestSignal_(currentInboundText)) ||
    (typeof isFinalCourtesyReply_ === "function" && isFinalCourtesyReply_(currentInboundText)) ||
    (typeof isPunctuationCorrectionFragment_ === "function" && isPunctuationCorrectionFragment_(currentInboundText));
}

function getPendingSmsStaleReason_(outboxRow, decisionCapture, lockedPendingRows) {
  var sourceMuteReason = ownerSmsSourceMuteReasonV28_(outboxRow && outboxRow[4]);
  if (sourceMuteReason) return sourceMuteReason;
  var initialHold = initialOpenerHold_(outboxRow);
  if (initialHold) return initialHold;
  if (isOwnerVideoProbeRowV20_(outboxRow)) return ownerVideoProbeStaleReasonV20_(outboxRow, false);
  var phone = normalizePhone_(outboxRow[4]);
  var transportText = normalizeWhitespace_(String(outboxRow[6] || ""));
  var inboundText = normalizePendingSmsInboundText_(extractSmsReactionSuffix_(transportText) || transportText);
  var replyText = normalizePendingSmsInboundText_(outboxRow[5]);
  var messageId = String(outboxRow[3] || "");
  var videoMetadata = parseVideoFollowupMetadataV19_(outboxRow);
  if (videoMetadata || /^followup-video-/.test(messageId)) {
    if (!videoMetadata) return "Personalized follow-up metadata is missing";
    if (videoMetadata.owner_delivery_recovery && !validOwnerDeliveryRecoveryV33_(videoMetadata)) {
      return "Owner-authorized recovery metadata is invalid";
    }
    if (videoMetadata.owner_delivery_recovery && Date.now() >= Date.parse(videoMetadata.owner_delivery_recovery.expires_at)) {
      return "Owner-authorized recovery window expired";
    }
    var videoBody = Object.assign({}, videoMetadata, {
      phone: phone, message_id: messageId, request_id: String(outboxRow[2] || ""), reply_text: String(outboxRow[5] || "")
    });
    if (!hasValidVideoFollowupSpeechProofV21_(videoBody, videoMetadata)) {
      if (decisionCapture) decisionCapture.failure_stage = "stored_media_proof";
      return "Personalized follow-up eligibility temporarily unavailable";
    }
    if (decisionCapture) decisionCapture.audited = videoMetadata.audit_contract === "followup-decision-v1";
    var videoEligibility = checkVideoFollowupEligibilityV19_(videoBody, {
      ignoreOwnKey: true, captureDecision: !!(decisionCapture && decisionCapture.audited), pendingRows: lockedPendingRows
    });
    if (decisionCapture) decisionCapture.eligibility = videoEligibility;
    if (videoEligibility.retryable) return "Personalized follow-up eligibility temporarily unavailable";
    return videoEligibility.eligible ? "" : videoEligibility.reason;
  }
  var approvedOfferScopeReply =
    replyText === normalizePendingSmsInboundText_("I don't represent a buyer or submit offers. I handle the lender-side short-sale work for the listing agent.") &&
    typeof isOfferSubmissionConfusionSignal_ === "function" &&
    isOfferSubmissionConfusionSignal_(inboundText);
  if (!approvedOfferScopeReply && typeof hasPendingSmsTakeoverV11_ === "function" && hasPendingSmsTakeoverV11_(phone)) {
    return "Manual takeover is pending";
  }
  var isInitialOutreach = String(outboxRow[6] || "").indexOf("__initial_outreach__:") === 0;
  var isScheduledFollowup = String(outboxRow[6] || "").indexOf("__scheduled_followup__:") === 0;
  var isOwnerApprovedFollowup = isScheduledFollowup &&
    /^render-followup-[0-9]+-[0-9a-f]{16}$/.test(String(outboxRow[2] || ""));
  var isCrmFollowup = String(outboxRow[6] || "").indexOf("__crm_followup__:") === 0;
  var scheduledCrmRow = 0;
  if (isScheduledFollowup) {
    try {
      scheduledCrmRow = Number(JSON.parse(String(outboxRow[6]).replace(/^__scheduled_followup__:/, "")).crm_row);
    } catch (_) {}
    if (!Number.isInteger(scheduledCrmRow) || scheduledCrmRow < 2) return "Scheduled follow-up is missing its CRM row";
  }
  if (isCrmFollowup) {
    var crmMetadata = {};
    try {
      crmMetadata = JSON.parse(String(outboxRow[6]).replace(/^__crm_followup__:/, ""));
    } catch (_) {}
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(crmMetadata.crm_prospect_id || "")) ||
        normalizePhone_(crmMetadata.phone) !== phone) return "CRM follow-up identity is invalid";
    var queuedAt = new Date(outboxRow[0]).getTime();
    if (!queuedAt || proactiveSmsQueueAgeMsV40_(outboxRow, Date.now()) > 30 * 60 * 1000) return "CRM follow-up expired before handset send";
  }
  var sheet = getSheet_();
  var data = getSheetData_(sheet);
  for (var i = 0; i < data.length; i++) {
    var rowObj = data[i].obj;
    if (normalizePhone_(rowObj[HEADERS.phone]) !== phone) continue;
    if (isCrmFollowup) return "CRM-only phone also has a spreadsheet row; review before sending";
    if (isScheduledFollowup && data[i].row !== scheduledCrmRow) continue;
    var newHandoffReply = typeof isAuthorizedNewHandoffReply_ === "function" &&
      isAuthorizedNewHandoffReply_(phone, messageId, outboxRow[5], rowObj);
    if (!newHandoffReply && typeof AVAILABLE_NOW_REPLY_V1_ === "string" &&
        replyText === normalizePendingSmsInboundText_(AVAILABLE_NOW_REPLY_V1_)) {
      return "Immediate callback authorization expired or changed";
    }
    if (!approvedOfferScopeReply && !newHandoffReply &&
        (String(rowObj[HEADERS.human_override] || "").toUpperCase() === "TRUE" ||
         String(rowObj[HEADERS.handoff_flag] || "").toUpperCase() === "TRUE" ||
         String(rowObj[HEADERS.ai_state] || "").toLowerCase() === "handoff")) return "Human takeover is active";
    if (isInitialOutreach) return "";
    if (isScheduledFollowup) {
      if (isOwnerApprovedFollowup) {
        if (String(rowObj[HEADERS.mailshake_status] || "").trim().toUpperCase() === "R") {
          return "CRM lead is suppressed from outreach";
        }
        var queuedAt = new Date(outboxRow[0]).getTime();
        if (!queuedAt || proactiveSmsQueueAgeMsV40_(outboxRow, Date.now()) > 30 * 60 * 1000) return "Owner-approved follow-up expired before handset send";
        var inboundQueue = getSmsSpreadsheet_().getSheetByName("sms_inbound_queue");
        if (inboundQueue && inboundQueue.getLastRow() > 1) {
          var inboundRows = inboundQueue.getRange(2, 1, inboundQueue.getLastRow() - 1, 8).getValues();
          for (var inboundIndex = inboundRows.length - 1; inboundIndex >= 0; inboundIndex--) {
            if (normalizePhone_(inboundRows[inboundIndex][5]) === phone &&
                new Date(inboundRows[inboundIndex][7] || inboundRows[inboundIndex][0]).getTime() > queuedAt) {
              return "A newer inbound text exists for the owner-approved follow-up";
            }
          }
        }
        return "";
      }
      var leadStatus = String(rowObj[HEADERS.mailshake_status] || "").trim().toUpperCase();
      if (["R", "Y", "G", "O", "H"].indexOf(leadStatus) !== -1) return "CRM lead no longer qualifies for follow-up";
      if (hasRecordedFollowupConversationV23_(rowObj)) return "A recorded conversation already exists";
      if (String(rowObj.followup_text_sent || rowObj[HEADERS.followup_text_sent] || "").trim().toLowerCase() === "x") {
        return "Scheduled follow-up already recorded";
      }
      // A generated follow-up ID is not an inbound message ID. Only a real
      // inbound recorded after scheduling should supersede this send.
      if (String(rowObj[HEADERS.last_message_id] || "").trim() ||
          String(rowObj[HEADERS.last_inbound_text] || "").trim()) {
        return "A newer substantive inbound message exists";
      }
      return "";
    }
    // Older ShortSaleLeads layouts do not have last_inbound_text. In that
    // layout, last_message_id remains the authoritative stale-reply guard.
    var hasInboundColumn = Object.prototype.hasOwnProperty.call(rowObj, HEADERS.last_inbound_text);
    var currentInboundText = hasInboundColumn
      ? normalizePendingSmsInboundText_(rowObj[HEADERS.last_inbound_text])
      : "";
    var newerInboundIsCourtesy = currentInboundText &&
      (isFinalCourtesyReply_(currentInboundText) || isPunctuationCorrectionFragment_(currentInboundText));
    var carryOutstandingSpecificFee = shouldCarryOutstandingSpecificFeeReplyV15_(
      replyText,
      inboundText,
      currentInboundText,
      rowObj
    );
    if (messageId && String(rowObj[HEADERS.last_message_id] || "") !== messageId &&
        !newerInboundIsCourtesy && !carryOutstandingSpecificFee) {
      return "A newer substantive inbound message exists";
    }
    if (inboundText && currentInboundText && currentInboundText !== inboundText &&
        !newerInboundIsCourtesy && !carryOutstandingSpecificFee) {
      return "Latest inbound text changed";
    }
    return "";
  }
  if (isCrmFollowup) {
    var inboundQueue = getSmsSpreadsheet_().getSheetByName("sms_inbound_queue");
    if (inboundQueue && inboundQueue.getLastRow() > 1) {
      var inboundRows = inboundQueue.getRange(2, 1, inboundQueue.getLastRow() - 1, 8).getValues();
      for (var inboundIndex = inboundRows.length - 1; inboundIndex >= 0; inboundIndex--) {
        if (normalizePhone_(inboundRows[inboundIndex][5]) === phone &&
            new Date(inboundRows[inboundIndex][7] || inboundRows[inboundIndex][0]).getTime() > queuedAt) {
          return "A newer inbound text exists for the CRM prospect";
        }
      }
    }
    return "";
  }
  return "CRM row no longer matches destination";
}

function findSmsCrmRowByPhone_(phone) {
  try {
    var data = getSheetData_(getSheet_());
    for (var i = 0; i < data.length; i++) {
      if (normalizePhone_(data[i].obj[HEADERS.phone]) === normalizePhone_(phone)) return data[i].row;
    }
  } catch (_) {}
  return "";
}

function getSmsOutboxStatus_() {
  var ss = getSmsSpreadsheet_();
  var result = { ok: true, inbound: {}, outbound: {}, transport: getTaskerTransportHealthV12_() };
  var inbound = ss.getSheetByName("sms_inbound_queue");
  var outbound = ss.getSheetByName("sms_pending_sends");
  if (inbound && inbound.getLastRow() > 1) {
    inbound.getRange(2, 2, inbound.getLastRow() - 1, 1).getValues().forEach(function(row) {
      var key = String(row[0] || "unknown");
      result.inbound[key] = (result.inbound[key] || 0) + 1;
    });
  }
  if (outbound && outbound.getLastRow() > 1) {
    outbound.getRange(2, 2, outbound.getLastRow() - 1, 1).getValues().forEach(function(row) {
      var key = String(row[0] || "unknown");
      result.outbound[key] = (result.outbound[key] || 0) + 1;
    });
  }
  return result;
}

function recordTaskerTransportActivityV12_(kind, body) {
  var now = Date.now();
  var normalizedKind = String(kind || "activity").toLowerCase();
  var props = PropertiesService.getScriptProperties();
  var values = {
    SMS_TASKER_LAST_ACTIVITY_MS: String(now),
    SMS_TASKER_LAST_ACTIVITY_KIND: normalizedKind
  };
  if (normalizedKind === "heartbeat") values.SMS_TASKER_LAST_HEARTBEAT_MS = String(now);
  if (normalizedKind === "claim") values.SMS_TASKER_LAST_CLAIM_MS = String(now);
  if (body && body.transport_version) values.SMS_TASKER_TRANSPORT_VERSION = String(body.transport_version);
  if (body && body.worker_id) values.SMS_TASKER_WORKER_ID = String(body.worker_id);
  props.setProperties(values, false);
  return getTaskerTransportHealthV12_(now);
}

function getTaskerTransportHealthV12_(nowOverride) {
  var now = Number(nowOverride || Date.now());
  var props = PropertiesService.getScriptProperties();
  var lastActivityMs = Number(props.getProperty("SMS_TASKER_LAST_ACTIVITY_MS") || 0);
  var lastHeartbeatMs = Number(props.getProperty("SMS_TASKER_LAST_HEARTBEAT_MS") || 0);
  var lastClaimMs = Number(props.getProperty("SMS_TASKER_LAST_CLAIM_MS") || 0);
  var maxAgeSeconds = Number(props.getProperty("SMS_TASKER_HEALTH_MAX_AGE_SECONDS") || 600);
  if (!isFinite(maxAgeSeconds) || maxAgeSeconds < 60) maxAgeSeconds = 600;
  var ageSeconds = lastActivityMs ? Math.max(0, Math.floor((now - lastActivityMs) / 1000)) : null;
  var healthy = ageSeconds !== null && ageSeconds <= maxAgeSeconds;
  var reason = healthy
    ? "Tasker transport is active"
    : (lastActivityMs ? "Tasker transport activity is stale" : "No Tasker transport activity has been recorded");
  return {
    ok: true,
    healthy: healthy,
    reason: reason,
    max_age_seconds: maxAgeSeconds,
    age_seconds: ageSeconds,
    last_activity_at: lastActivityMs ? new Date(lastActivityMs).toISOString() : "",
    last_activity_kind: props.getProperty("SMS_TASKER_LAST_ACTIVITY_KIND") || "",
    last_heartbeat_at: lastHeartbeatMs ? new Date(lastHeartbeatMs).toISOString() : "",
    last_claim_at: lastClaimMs ? new Date(lastClaimMs).toISOString() : "",
    transport_version: props.getProperty("SMS_TASKER_TRANSPORT_VERSION") || "",
    worker_id: props.getProperty("SMS_TASKER_WORKER_ID") || "",
    server_time: new Date(now).toISOString()
  };
}

function monitorTaskerTransportHealthV12_() {
  if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) return { ok: true, maintenance: true };
  try { if (typeof flushSendStartDiagnosticsV35_ === "function") flushSendStartDiagnosticsV35_(); } catch (_) {}
  try { flushSmsStorageRecoveryV37_(); } catch (_) {}
  try { monitorSmsClaimStorageV36_(); } catch (_) {}
  var health = getTaskerTransportHealthV12_();
  var props = PropertiesService.getScriptProperties();
  var priorState = props.getProperty("SMS_TASKER_TRANSPORT_ALERT_STATE") || "unknown";
  if (health.healthy) {
    if (priorState !== "healthy") {
      props.setProperty("SMS_TASKER_TRANSPORT_RECOVERED_AT", new Date().toISOString());
    }
    props.setProperty("SMS_TASKER_TRANSPORT_ALERT_STATE", "healthy");
    return health;
  }
  if (priorState === "stale") return health;
  var body = [
    "The Android Tasker transport is not contacting Apps Script, so outbound SMS is being held instead of marked sent.",
    "",
    "Reason: " + health.reason,
    "Last activity: " + (health.last_activity_at || "none recorded"),
    "Last heartbeat: " + (health.last_heartbeat_at || "none recorded"),
    "Last claim: " + (health.last_claim_at || "none recorded"),
    "Transport version: " + (health.transport_version || "unknown"),
    "",
    "No Tasker settings were changed. Open Tasker and AutoRemote or restart the phone to restore the existing transport."
  ].join("\n");
  sendSystemAlertEmail_("SMS TASKER TRANSPORT OFFLINE", body);
  props.setProperties({
    SMS_TASKER_TRANSPORT_ALERT_STATE: "stale",
    SMS_TASKER_TRANSPORT_ALERTED_AT: new Date().toISOString()
  }, false);
  return health;
}

function smsOutboxWatchdog_() {
  if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) return { ok: true, maintenance: true };
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return;
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
  var now = Date.now();
  rows.forEach(function(row, index) {
    var sheetRow = index + 2;
    var status = String(row[1] || "");
    var created = new Date(row[0]).getTime();
    var notBefore = new Date(row[8]).getTime();
    var claimEligibleAt = notBefore > created ? notBefore : created;
    var leaseUntil = new Date(row[11]).getTime();
    var sendStarted = new Date(row[13]).getTime();
    var sourceMuteReason = ownerSmsSourceMuteReasonV28_(row[4]);
    if (sourceMuteReason) {
      if (["queued", "claimed"].indexOf(status) !== -1 && !row[13]) {
        sheet.getRange(sheetRow, 2).setValue("superseded");
        sheet.getRange(sheetRow, 16).setValue(sourceMuteReason);
      }
      return;
    }
    if (isOwnerVideoProbeRowV20_(row)) {
      if (["queued", "claimed"].indexOf(status) !== -1 && ownerVideoProbeStaleReasonV20_(row, false)) {
        sheet.getRange(sheetRow, 2).setValue("expired");
        sheet.getRange(sheetRow, 16).setValue("Owner video probe expired or invalid; never automatically resend");
      } else if (status === "send_started" && sendStarted && now - sendStarted >= 10 * 60 * 1000) {
        sheet.getRange(sheetRow, 2).setValue("uncertain");
        sheet.getRange(sheetRow, 16).setValue("Owner video probe receipt missing; never automatically resend");
      }
      return;
    }
    if (status === "claimed" && leaseUntil && leaseUntil < now && !sendStarted) {
      sheet.getRange(sheetRow, 2).setValue("queued");
      sheet.getRange(sheetRow, 11, 1, 3).setValues([["", "", ""]]);
      sheet.getRange(sheetRow, 19).setValue("");
      return;
    }
    if (status === "send_started" && sendStarted && now - sendStarted >= 10 * 60 * 1000 && !row[7]) {
      var automaticRecovery = recoverMissingSmsReceiptOnce_(sheet, sheetRow, row, now);
      if (automaticRecovery.handled) return;
      if (alertSmsOutboxProblem_(sheet, sheetRow, row, "SMS SEND RESULT UNCERTAIN")) {
        sheet.getRange(sheetRow, 2).setValue("uncertain");
      }
      return;
    }
    if (status === "queued" && created && now - claimEligibleAt >= 15 * 60 * 1000 && !row[7]) {
      // A phone outage is an operational delay, not a lead takeover.
      if (now - claimEligibleAt < 45 * 60 * 1000) {
        if (String(row[15] || "").indexOf("Automatic claim grace") === -1) {
          sheet.getRange(sheetRow, 16).setValue("Automatic claim grace; still eligible for Tasker polling");
        }
        return;
      }
      var receipt = findConfirmedSmsReplyReceiptForPendingRow_(row);
      if (receipt.confirmed) recordRecoveredSmsReplyReceipt_(sheet, sheetRow, receipt);
    }
  });
  notifyUnclaimedSmsBacklogV31_(sheet, now);
}

function isUnclaimedSmsBacklogRowV31_(row, now) {
  if (String(row[1] || "") !== "queued" || row[10] || row[11] || row[12] || row[13] || row[14] || row[18] ||
      ownerSmsSourceMuteReasonV28_(row[4]) || isOwnerVideoProbeRowV20_(row)) return false;
  var created = new Date(row[0]).getTime();
  var notBefore = row[8] ? new Date(row[8]).getTime() : created;
  return isFinite(created) && isFinite(notBefore) && now - Math.max(created, notBefore) >= 45 * 60 * 1000;
}

function notifyUnclaimedSmsBacklogV31_(sheet, nowOverride) {
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return false;
  try {
    // Reread under the same lock as claims. Never write a stale row snapshot
    // or turn a transient transport delay into a human-owned conversation.
    var now = Number(nowOverride || Date.now());
    var rows = sheet.getLastRow() > 1
      ? sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues() : [];
    var delayed = rows.filter(function(row) { return isUnclaimedSmsBacklogRowV31_(row, now); });
    var props = PropertiesService.getScriptProperties();
    var key = "SMS_UNCLAIMED_BACKLOG_NOTICE_V31";
    if (!delayed.length) {
      props.deleteProperty(key);
      return false;
    }
    if (props.getProperty(key)) return false;
    var health = getTaskerTransportHealthV12_(now);
    sendSystemAlertEmail_("SMS OUTBOX DELAYED - PHONE CLAIM PENDING", [
      delayed.length + " queued SMS message(s) have waited at least 45 minutes past their scheduled claim time.",
      "Tasker transport: " + health.reason,
      "Last activity: " + (health.last_activity_at || "none recorded"),
      "",
      "This is an operational backlog notice, not a lead handoff. No human-takeover flags were set.",
      "The original messages remain queued for normal Tasker polling. Reply, opt-out, manual-takeover, duplicate, identity and sending-window checks still run before sending.",
      "Do not manually resend. Check the phone, Tasker and AutoRemote if the backlog does not drain."
    ].join("\n"));
    // One notice per continuous overdue backlog, shared across all messages.
    props.setProperty(key, new Date(now).toISOString());
    return true;
  } finally {
    lock.releaseLock();
  }
}

function buildAutomaticSmsRetryRowV15_(row, now) {
  if (ownerSmsSourceMuteReasonV28_(row && row[4])) return null;
  var source = Array.isArray(row) ? row.slice() : [];
  if (isOwnerVideoProbeRowV20_(source)) return null;
  // The handset may have sent after send-start authorization. Missing receipt
  // alone must never cause a second scheduled follow-up (text or video).
  if (/^followup-/.test(String(source[3] || "")) ||
      /^__scheduled_followup__:/.test(String(source[6] || ""))) return null;
  if (source.length < SMS_PENDING_SEND_HEADERS_.length || Number(source[9] || 0) >= 2) return null;
  var retryRow = source.slice();
  retryRow[1] = "queued";
  retryRow[7] = "";
  retryRow[8] = new Date(Number(now || Date.now()) + 60 * 1000);
  retryRow[10] = "";
  retryRow[11] = "";
  retryRow[12] = "";
  retryRow[13] = "";
  retryRow[14] = "";
  retryRow[15] = "Automatic one-time retry queued after missing Tasker send receipt";
  retryRow[18] = "";
  return retryRow;
}

function recoverMissingSmsReceiptOnce_(sheet, sheetRow, row, now) {
  var receipt = findConfirmedSmsReplyReceiptForPendingRow_(row);
  if (receipt.confirmed) {
    recordRecoveredSmsReplyReceipt_(sheet, sheetRow, receipt);
    return { handled: true, recovered_receipt: true };
  }
  var retryRow = buildAutomaticSmsRetryRowV15_(row, now);
  if (!retryRow) return { handled: false, exhausted: true };
  var staleReason = getPendingSmsStaleReason_(row);
  if (staleReason) return { handled: false, stale_reason: staleReason };
  sheet.getRange(sheetRow, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([retryRow]);
  try {
    appendSmsDebugLog_("sms_send_auto_retry", {
      request_id: row[2] || "",
      phone: row[4] || "",
      message: row[5] || "",
      reason: retryRow[15]
    });
  } catch (_) {}
  return { handled: true, requeued: true, attempts: Number(row[9] || 0) };
}

function clearTransportGeneratedSmsHandoffV15_(phone, expectedReason) {
  var normalizedPhone = normalizePhone_(phone);
  var reason = String(expectedReason || "SMS SEND RESULT UNCERTAIN");
  var sheet = getSheet_();
  var data = getSheetData_(sheet);
  for (var i = 0; i < data.length; i++) {
    var rowObj = data[i].obj;
    if (normalizePhone_(rowObj[HEADERS.phone]) !== normalizedPhone) continue;
    if (String(rowObj[HEADERS.conversation_summary] || "") !== reason ||
        String(rowObj[HEADERS.human_override] || "").toUpperCase() !== "TRUE") {
      return { ok: false, reason: "CRM row is not locked by the expected transport alert" };
    }
    updateRowFields_(sheet, data[i].row, {
      [HEADERS.conversation_summary]: "",
      [HEADERS.ai_state]: "",
      [HEADERS.handoff_flag]: "FALSE",
      [HEADERS.human_override]: "FALSE"
    });
    return { ok: true, row: data[i].row };
  }
  return { ok: false, reason: "CRM phone was not found" };
}

function validOwnerDeliveryRecoveryV33_(metadata) {
  var r = metadata && metadata.owner_delivery_recovery;
  var events = metadata && metadata.decision_evidence && metadata.decision_evidence.events;
  var start = r && Date.parse(r.authorized_at), end = r && Date.parse(r.expires_at);
  return !!(r && r.schema === "owner-confirmed-message-v2" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(String(r.authority_id || "")) &&
    isFinite(start) && isFinite(end) && end > start && end - start <= 30 * 60 * 1000 &&
    Number.isInteger(r.original_attempts) && r.original_attempts >= 1 &&
    r.maximum_claim_attempts === r.original_attempts + 3 && r.maximum_replacement_send_authorizations === 1 &&
    /^[0-9a-f]{64}$/.test(String(r.original_metadata_sha256 || "")) &&
    Array.isArray(events) && Number.isInteger(r.original_event_count) && r.original_event_count >= 2 &&
    r.original_event_count <= events.length);
}

function recoverySendAuthorizationExistsV33_(metadata) {
  var recovery = metadata && metadata.owner_delivery_recovery;
  if (!recovery) return false;
  var events = metadata.decision_evidence && metadata.decision_evidence.events;
  if (!Array.isArray(events) || !Number.isInteger(recovery.original_event_count) ||
      recovery.original_event_count < 0 || recovery.original_event_count > events.length) return true;
  return events.slice(recovery.original_event_count).some(function(event) { return event.stage === "send_start"; });
}

function renewUnstartedOwnerRecoveryV35_(sheet, sheetRow, row, rows, body, now) {
  var confirmation = body && body.owner_confirmation;
  var metadata = parseVideoFollowupMetadataV19_(row);
  var recovery = metadata && metadata.owner_delivery_recovery;
  function deny(reason) { return { ok: false, reason: reason, pending_row: sheetRow }; }
  if (!recovery || !validOwnerDeliveryRecoveryV33_(metadata) || recovery.renewal_count ||
      !confirmation || confirmation.authority_id !== recovery.authority_id ||
      confirmation.confirmed_absent_on_handset !== true ||
      String(row[1]) !== confirmation.expected_status || Number(row[9]) !== confirmation.expected_attempts ||
      String(row[2]) !== confirmation.request_id || String(row[3]) !== confirmation.message_id ||
      String(row[5]) !== confirmation.expected_reply_text ||
      metadata.stable_id !== confirmation.stable_id ||
      String(row[10] || "") !== confirmation.expected_lease_token || row[13] || row[14] ||
      videoDecisionDigestV26_(String(row[6])) !== confirmation.expected_metadata_sha256 ||
      recoverySendAuthorizationExistsV33_(metadata)) return deny("Recovery cannot renew an authorized, changed or already-renewed attempt");
  var issued = Date.parse(confirmation.issued_at), expires = Date.parse(confirmation.expires_at);
  if (!isFinite(issued) || !isFinite(expires) || issued > now + 30000 || expires <= now ||
      expires - issued > 30 * 60 * 1000 || expires <= issued ||
      now - Date.parse(recovery.authorized_at) > 60 * 60 * 1000 ||
      ["queued", "claimed", "failed"].indexOf(String(row[1])) === -1 ||
      Number(row[9]) >= recovery.maximum_claim_attempts) return deny("Recovery renewal window or claim limit exhausted");
  var localDay = Number(Utilities.formatDate(new Date(now), "America/New_York", "u"));
  var resolved = resolveVideoFollowupIdentityV19_(normalizePhone_(row[4]), metadata, rows);
  if (!resolved.ok) return deny(resolved.reason);
  if (localDay < 1 || localDay > 5 || !initialSmsLocalWindowDecisionV27_("America/New_York", new Date(now)).eligible ||
      !initialSmsLocalWindowDecisionV27_(initialSmsRecipientTimeZoneForStateV27_(resolved.values[6]), new Date(now)).eligible) return deny("Outside permitted recovery hours");
  recovery.previous_authority_sha256 = videoDecisionDigestV26_(Object.assign({}, recovery));
  recovery.first_authorized_at = recovery.authorized_at;
  recovery.previous_expires_at = recovery.expires_at;
  recovery.authorized_at = new Date(now).toISOString();
  recovery.expires_at = confirmation.expires_at;
  recovery.renewal_count = 1;
  recovery.renewal_reason = "Backend repair consumed window; no replacement send authorization exists";
  var updated = row.slice();
  updated[6] = "__scheduled_followup__:" + JSON.stringify(metadata);
  var stale = getPendingSmsStaleReason_(updated);
  if (stale) return deny(stale);
  if (String(row[1]) !== "claimed" || new Date(row[11]).getTime() <= now) {
    updated[1] = "queued";
    updated[8] = new Date(now);
    [10, 11, 12, 13, 18].forEach(function(column) { updated[column] = ""; });
  }
  updated[15] = "Same approved recovery window extended once before any send authorization; claims and history preserved";
  persistVideoDecisionTransitionV26_(sheet, sheetRow, updated);
  return { ok: true, renewed: true, status: updated[1], pending_row: sheetRow,
    request_id: String(row[2]), expires_at: recovery.expires_at, additional_send_authorizations: 0 };
}

function recoverOwnerConfirmedFollowupV33_(sheet, sheetRow, row, rows, body, now) {
  var confirmation = body && body.owner_confirmation;
  var metadata = parseVideoFollowupMetadataV19_(row);
  function deny(reason) { return { ok: false, reason: reason, pending_row: sheetRow }; }
  if (!confirmation || confirmation.schema !== "owner-confirmed-message-v2" ||
      confirmation.confirmed_absent_on_handset !== true ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(String(confirmation.authority_id || ""))) return deny("Exact owner confirmation required");
  if (metadata && metadata.owner_delivery_recovery) {
    if (confirmation.diagnostics_only === true && metadata.owner_delivery_recovery.authority_id === confirmation.authority_id) {
      var diagnosticDecision = {};
      var diagnosticReason = getPendingSmsStaleReason_(row, diagnosticDecision);
      return { ok: true, read_only: true, status: String(row[1]), pending_row: sheetRow,
        eligible: !diagnosticReason, reason: diagnosticReason, details: diagnosticDecision };
    }
    if (confirmation.renew_unstarted_recovery === true) {
      return renewUnstartedOwnerRecoveryV35_(sheet, sheetRow, row, rows, body, now);
    }
    return metadata.owner_delivery_recovery.authority_id === confirmation.authority_id
      ? { ok: String(row[1]) !== "owner_recovery_prepared", duplicate: true,
          needs_reconciliation: String(row[1]) === "owner_recovery_prepared", status: String(row[1]), pending_row: sheetRow }
      : deny("This message already used its approved delivery recovery");
  }
  var issued = Date.parse(confirmation.issued_at), expires = Date.parse(confirmation.expires_at);
  if (!isFinite(issued) || !isFinite(expires) || issued > now + 30000 || expires <= now ||
      expires <= issued || expires - issued > 30 * 60 * 1000) return deny("Owner confirmation expired or invalid");
  if (!metadata || ["text", "video"].indexOf(metadata.video_variant) === -1 ||
      metadata.audit_contract !== "followup-decision-v1" || ["uncertain", "failed"].indexOf(String(row[1])) === -1 || row[14] ||
      Number(row[9]) !== confirmation.expected_attempts || Number(row[9]) < 1 ||
      String(row[1]) !== confirmation.expected_status ||
      String(row[2]) !== confirmation.request_id || String(row[3]) !== confirmation.message_id ||
      metadata.stable_id !== confirmation.stable_id || String(row[10] || "") !== confirmation.expected_lease_token ||
      (row[13] ? new Date(row[13]).toISOString() : "") !== confirmation.expected_send_started_at ||
      String(row[5]) !== confirmation.expected_reply_text ||
      videoDecisionDigestV26_(String(row[6])) !== confirmation.expected_metadata_sha256 ||
      JSON.stringify(metadata.initial_receipt) !== JSON.stringify(confirmation.initial_receipt)) return deny("Original message or receipt changed");
  var events = metadata.decision_evidence && metadata.decision_evidence.events;
  if (!Array.isArray(events) || events.length < 2) return deny("Original decision history is unavailable");
  var priorHash = "";
  for (var eventIndex = 0; eventIndex < events.length; eventIndex++) {
    var event = Object.assign({}, events[eventIndex]);
    delete event.sha256;
    if (event.previous_sha256 !== priorHash || videoDecisionDigestV26_(event) !== events[eventIndex].sha256) return deny("Original decision history changed");
    priorHash = events[eventIndex].sha256;
  }
  if (metadata.video_variant === "text" && /https?:\/\//i.test(String(row[5]))) return deny("Text recovery cannot introduce video or links");
  if (metadata.video_variant === "video" && (confirmation.reuse_existing_media !== true ||
      confirmation.expected_video_job_id !== metadata.video_job_id ||
      !metadata.video_speech_proof || confirmation.expected_media_sha256 !== metadata.video_speech_proof.media_sha256 ||
      String(row[5]).indexOf("https://go.crispshortsales.com/v/" + metadata.video_job_id) === -1)) return deny("Exact existing video binding required");
  if (!hasValidVideoFollowupSpeechProofV21_(Object.assign({}, metadata, {
      phone: normalizePhone_(row[4]), message_id: String(row[3]), request_id: String(row[2]), reply_text: String(row[5])
    }), metadata)) return deny("Existing message media proof is not valid");
  var phone = normalizePhone_(row[4]);
  if (ownerSmsSourceMuteReasonV28_(phone) || hasPendingSmsTakeoverV11_(phone)) return deny("Source mute or real pending takeover");
  var resolved = resolveVideoFollowupIdentityV19_(phone, metadata, rows);
  if (!resolved.ok) return deny(resolved.reason);
  var obj = resolved.obj, current = resolved.values;
  var transportHold = String(obj[HEADERS.conversation_summary] || "").trim() === "SMS SEND RESULT UNCERTAIN" &&
    String(obj[HEADERS.ai_state] || "").toLowerCase() === "handoff" &&
    String(obj[HEADERS.human_override] || "").toUpperCase() === "TRUE" &&
    String(obj[HEADERS.handoff_flag] || "").toUpperCase() === "TRUE";
  if ((!transportHold && (String(obj[HEADERS.human_override] || "").toUpperCase() === "TRUE" ||
      String(obj[HEADERS.handoff_flag] || "").toUpperCase() === "TRUE" ||
      String(obj[HEADERS.ai_state] || "").trim() || String(obj[HEADERS.conversation_summary] || "").trim())) ||
      String(current[8] || "").trim() || String(current[23] || "").trim() || String(current[9] || "").trim() ||
      ["", "N"].indexOf(String(current[10] || "").trim().toUpperCase()) === -1 ||
      String(obj[HEADERS.last_message_id] || "").trim() || String(obj[HEADERS.last_inbound_text] || "").trim() ||
      String(obj[HEADERS.history_json] || "").trim().replace(/^\[\]$/, "")) return deny("Real reply or control prevents recovery");
  var easternDay = Number(Utilities.formatDate(new Date(now), "America/New_York", "u"));
  if (!(easternDay >= 1 && easternDay <= 5) ||
      !initialSmsLocalWindowDecisionV27_("America/New_York", new Date(now)).eligible ||
      !initialSmsLocalWindowDecisionV27_(initialSmsRecipientTimeZoneForStateV27_(current[6]), new Date(now)).eligible) return deny("Outside permitted recovery hours");
  if (rows.some(function(other, index) { return index + 2 !== sheetRow && normalizePhone_(other[4]) === phone &&
      String(other[2]) !== metadata.initial_receipt.request_id && String(other[1]) !== "superseded"; })) return deny("Another same-phone attempt needs reconciliation");
  var ss = getSmsSpreadsheet_(), inbound = ss.getSheetByName("sms_inbound_queue"), replies = ss.getSheetByName("Replies");
  if (!inbound || !replies) return deny("Recorded reply evidence unavailable");
  if (readVideoFollowupInboundRowsV33_(inbound, phone).some(function(entry) { return normalizePhone_(entry[5]) === phone; })) return deny("A recorded inbound message exists");
  if (replies.getLastRow() > 1 && replies.getRange(2, 1, replies.getLastRow() - 1, 3).getValues()
      .some(function(entry) { return normalizePhone_(entry[0]) === phone; })) return deny("A recorded reply exists");
  metadata.owner_delivery_recovery = {
    schema: confirmation.schema, authority_id: confirmation.authority_id,
    owner_confirmed_absent_on_handset: true, authorized_at: new Date(now).toISOString(), expires_at: confirmation.expires_at,
    original_outcome: String(row[1]), original_attempts: Number(row[9]), original_lease_token: String(row[10] || ""),
    original_send_started_at: row[13] ? new Date(row[13]).toISOString() : "",
    original_metadata_sha256: confirmation.expected_metadata_sha256, original_event_count: events.length,
    maximum_claim_attempts: Number(row[9]) + 3, maximum_replacement_send_authorizations: 1,
    preauthorization_claim_retries_only: true, existing_message_and_media_only: true
  };
  var staged = row.slice();
  staged[1] = "owner_recovery_prepared";
  staged[6] = "__scheduled_followup__:" + JSON.stringify(metadata);
  staged[15] = "Owner-confirmed absent: exact existing message recovery prepared; original history preserved";
  persistVideoDecisionTransitionV26_(sheet, sheetRow, staged);
  if (transportHold) {
    var unlocked = clearTransportGeneratedSmsHandoffV15_(phone, "SMS SEND RESULT UNCERTAIN");
    if (!unlocked.ok) return deny(unlocked.reason);
  }
  var stale = getPendingSmsStaleReason_(staged);
  if (stale) return deny(stale);
  var retry = staged.slice();
  retry[1] = "queued"; retry[7] = ""; retry[8] = new Date(now);
  [10, 11, 12, 13, 18].forEach(function(column) { retry[column] = ""; });
  retry[15] = "Owner-authorized existing message recovery; only preauthorization claims may repeat";
  persistVideoDecisionTransitionV26_(sheet, sheetRow, retry);
  return { ok: true, requeued: true, pending_row: sheetRow, crm_row: resolved.row,
    request_id: String(row[2]), status: "queued", existing_media_only: true };
}

function recoverOwnerConfirmedTextFollowupV32_(sheet, sheetRow, row, rows, body, now) {
  var confirmation = body && body.owner_confirmation;
  var metadata = parseVideoFollowupMetadataV19_(row);
  function deny(reason) { return { ok: false, reason: reason, pending_row: sheetRow }; }
  if (!confirmation || confirmation.schema !== "owner-confirmed-absent-text-v1" ||
      confirmation.confirmed_absent_on_handset !== true ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(String(confirmation.authority_id || ""))) return deny("Exact owner confirmation required");
  if (metadata && metadata.owner_text_recovery) {
    return metadata.owner_text_recovery.authority_id === confirmation.authority_id
      ? { ok: String(row[1]) !== "owner_recovery_prepared", duplicate: true,
          needs_reconciliation: String(row[1]) === "owner_recovery_prepared",
          status: String(row[1]), pending_row: sheetRow, request_id: String(row[2]) }
      : deny("This follow-up already used its one owner-authorized recovery");
  }
  var issued = Date.parse(confirmation.issued_at), expires = Date.parse(confirmation.expires_at);
  if (!isFinite(issued) || !isFinite(expires) || issued > now + 30000 || expires <= now ||
      expires - issued > 60 * 60 * 1000 || expires <= issued) return deny("Owner confirmation expired or invalid");
  if (!metadata || metadata.video_variant !== "text" || /https?:\/\//i.test(String(row[5])) ||
      metadata.audit_contract !== "followup-decision-v1" || String(row[1]) !== "uncertain" || row[14] ||
      Number(row[9]) !== 1 || confirmation.expected_attempts !== 1 ||
      String(row[3]) !== String(confirmation.message_id) ||
      metadata.stable_id !== confirmation.stable_id ||
      String(row[10]) !== String(confirmation.expected_lease_token) ||
      new Date(row[13]).toISOString() !== confirmation.expected_send_started_at ||
      videoDecisionDigestV26_(String(row[6])) !== confirmation.expected_metadata_sha256 ||
      String(row[5]) !== confirmation.expected_reply_text ||
      JSON.stringify(metadata.initial_receipt) !== JSON.stringify(confirmation.initial_receipt)) {
    return deny("Original text attempt changed, was sent, or is not safely recoverable");
  }
  var phone = normalizePhone_(row[4]);
  if (ownerSmsSourceMuteReasonV28_(phone) || hasPendingSmsTakeoverV11_(phone)) return deny("Source mute or real pending takeover");
  var resolved = resolveVideoFollowupIdentityV19_(phone, metadata, rows);
  if (!resolved.ok) return deny(resolved.reason);
  var obj = resolved.obj, current = resolved.values;
  if (String(obj[HEADERS.conversation_summary] || "").trim() !== "SMS SEND RESULT UNCERTAIN" ||
      String(obj[HEADERS.ai_state] || "").toLowerCase() !== "handoff" ||
      String(obj[HEADERS.human_override] || "").toUpperCase() !== "TRUE" ||
      String(obj[HEADERS.handoff_flag] || "").toUpperCase() !== "TRUE" ||
      String(current[8] || "").trim() || String(current[23] || "").trim() ||
      String(current[9] || "").trim() || ["", "N"].indexOf(String(current[10] || "").trim().toUpperCase()) === -1 ||
      String(obj[HEADERS.last_message_id] || "").trim() || String(obj[HEADERS.last_inbound_text] || "").trim() ||
      String(obj[HEADERS.history_json] || "").trim().replace(/^\[\]$/, "")) return deny("CRM no longer has only the original transport hold");
  var easternDay = Number(Utilities.formatDate(new Date(now), "America/New_York", "u"));
  var zone = initialSmsRecipientTimeZoneForStateV27_(current[6]);
  if (!(easternDay >= 1 && easternDay <= 5) ||
      !initialSmsLocalWindowDecisionV27_("America/New_York", new Date(now)).eligible ||
      !initialSmsLocalWindowDecisionV27_(zone, new Date(now)).eligible) return deny("Outside permitted recovery hours");
  var competing = rows.some(function(other, index) {
    return index + 2 !== sheetRow && normalizePhone_(other[4]) === phone &&
      String(other[2]) !== metadata.initial_receipt.request_id &&
      String(other[1]) !== "superseded";
  });
  if (competing) return deny("Another same-phone attempt needs reconciliation");
  var inbound = getSmsSpreadsheet_().getSheetByName("sms_inbound_queue");
  if (!inbound) return deny("Inbound queue unavailable");
  var received = inbound.getLastRow() > 1 ? inbound.getRange(2, 1, inbound.getLastRow() - 1, 8).getValues() : [];
  if (received.some(function(entry) { return normalizePhone_(entry[5]) === phone; })) return deny("A recorded inbound message exists");
  metadata.owner_text_recovery = {
    schema: confirmation.schema, authority_id: confirmation.authority_id,
    owner_confirmed_absent_on_handset: true, authorized_at: new Date(now).toISOString(),
    original_outcome: "uncertain", original_attempts: Number(row[9]),
    original_lease_token: String(row[10]), original_claimed_at: new Date(row[12]).toISOString(),
    original_send_started_at: new Date(row[13]).toISOString(), original_alert_at: new Date(row[7]).toISOString(),
    original_metadata_sha256: confirmation.expected_metadata_sha256,
    maximum_total_attempts: 2, no_video_generation_or_job_retry: true
  };
  var staged = row.slice();
  staged[1] = "owner_recovery_prepared";
  staged[6] = "__scheduled_followup__:" + JSON.stringify(metadata);
  staged[15] = "Owner-confirmed absent: explicit one-time text recovery prepared; original outcome remains uncertain";
  // Non-deliverable staging preserves the prior attempt before touching only
  // its transport-created hold. Any partial/error outcome stays fail-closed.
  persistVideoDecisionTransitionV26_(sheet, sheetRow, staged);
  var unlocked = clearTransportGeneratedSmsHandoffV15_(phone, "SMS SEND RESULT UNCERTAIN");
  if (!unlocked.ok) return deny(unlocked.reason);
  var stale = getPendingSmsStaleReason_(staged);
  if (stale) return deny(stale);
  var retry = staged.slice();
  retry[1] = "queued"; retry[7] = ""; retry[8] = new Date(now);
  [10, 11, 12, 13, 18].forEach(function(column) { retry[column] = ""; });
  retry[15] = "One owner-authorized text recovery; no automatic further retry";
  persistVideoDecisionTransitionV26_(sheet, sheetRow, retry);
  return { ok: true, requeued: true, owner_authorized_text_recovery: true,
    pending_row: sheetRow, crm_row: resolved.row, request_id: String(row[2]), status: "queued" };
}

function recoverUncertainSmsSendV15_(body) {
  var phone = normalizePhone_(body && body.phone || "");
  var requestId = String(body && body.request_id || "").trim();
  if (phone.length !== 10 || !requestId) return { ok: false, error: "Phone and request ID are required" };
  var health = getTaskerTransportHealthV12_();
  if (!health.healthy) return { ok: false, retryable: true, error: "Tasker transport is not healthy", transport: health };

  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: false, error: "SMS outbox is empty" };
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, retryable: true, error: "SMS outbox is busy" };
  try {
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
    for (var i = 0; i < rows.length; i++) {
      var row = rows[i];
      if (String(row[2] || "") !== requestId || normalizePhone_(row[4]) !== phone) continue;
      if (isOwnerVideoProbeRowV20_(row)) return { ok: false, owner_video_probe: true, error: "Owner video probes are never retried" };
      if (/^followup-video-/.test(String(row[3] || ""))) {
        if (body.owner_confirmation && body.owner_confirmation.schema === "owner-confirmed-message-v2") {
          return recoverOwnerConfirmedFollowupV33_(sheet, i + 2, row, rows, body, Date.now());
        }
        return recoverOwnerConfirmedTextFollowupV32_(sheet, i + 2, row, rows, body, Date.now());
      }
      if (String(row[1] || "") !== "uncertain") return { ok: false, error: "Matching send is not uncertain" };
      if (Number(row[9] || 0) >= 2) return { ok: false, exhausted: true, error: "Automatic retry limit reached" };
      var isInitial = String(row[6] || "").indexOf("__initial_outreach__:") === 0;
      if (isInitial) {
        var crmRow = Number(row[17] || 0);
        if (!Number.isInteger(crmRow) || crmRow < 2) return { ok: false, error: "Initial SMS CRM row is missing" };
        var crmPhone = normalizePhone_(getSheet_().getRange(crmRow, 3).getValue());
        var initialMarked = String(getSheet_().getRange(crmRow, 8).getValue() || "").toLowerCase() === "x";
        var initialSentAt = String(getSheet_().getRange(crmRow, 23).getValue() || "").trim();
        if (crmPhone !== phone || initialMarked || initialSentAt) {
          return { ok: false, error: "CRM state no longer supports an initial SMS retry" };
        }
      }
      var retryRow = buildAutomaticSmsRetryRowV15_(row, Date.now());
      if (!retryRow) return { ok: false, exhausted: true, error: "Automatic retry limit reached" };
      var unlocked = clearTransportGeneratedSmsHandoffV15_(phone, "SMS SEND RESULT UNCERTAIN");
      if (!unlocked.ok) return unlocked;
      sheet.getRange(i + 2, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([retryRow]);
      return { ok: true, requeued: true, pending_row: i + 2, crm_row: unlocked.row, request_id: requestId };
    }
  } finally {
    lock.releaseLock();
  }
  return { ok: false, error: "Matching uncertain send was not found" };
}

function testAutomaticSmsRetryPolicyV15_() {
  var row = new Array(SMS_PENDING_SEND_HEADERS_.length).fill("");
  row[1] = "send_started";
  row[2] = "request-1";
  row[4] = "5551112222";
  row[5] = "Test message";
  row[9] = 1;
  row[10] = "lease";
  row[11] = new Date();
  row[12] = new Date();
  row[13] = new Date();
  row[18] = "pixel-v12";
  var retried = buildAutomaticSmsRetryRowV15_(row, Date.parse("2026-08-30T12:00:00Z"));
  if (!retried || retried[1] !== "queued" || retried[10] || retried[11] || retried[12] ||
      retried[13] || retried[18] || Number(retried[9]) !== 1) {
    throw new Error("First missing receipt was not requeued safely");
  }
  row[9] = 2;
  if (buildAutomaticSmsRetryRowV15_(row, Date.now())) {
    throw new Error("Retry policy allowed more than one automatic resend");
  }
  return { ok: true };
}

function findConfirmedSmsReplyReceiptInHistory_(history, inboundText, replyText) {
  var inbound = normalizePendingSmsInboundText_(inboundText);
  var reply = normalizePendingSmsInboundText_(replyText);
  if (!inbound || !reply) return { confirmed: false, sent_at: "" };
  var entries = Array.isArray(history) ? history : [];
  for (var i = entries.length - 1; i >= 0; i--) {
    var entry = entries[i] || {};
    if (String(entry.role || "").toLowerCase() !== "agent" ||
        normalizePendingSmsInboundText_(entry.text) !== inbound) continue;
    for (var j = i + 1; j < entries.length; j++) {
      var later = entries[j] || {};
      if (String(later.role || "").toLowerCase() === "assistant" &&
          normalizePendingSmsInboundText_(later.text) === reply &&
          String(later.receipt_id || "").trim()) {
        return { confirmed: true, sent_at: String(later.ts || "") };
      }
    }
    return { confirmed: false, sent_at: "" };
  }
  return { confirmed: false, sent_at: "" };
}

function testConfirmedSmsReplyReceiptRecovery_() {
  var inbound = "How does your service work?";
  var reply = "I handle the lender paperwork, calls, follow-up, and negotiations through approval.";
  var history = [
    { role: "agent", text: inbound, ts: "2026-08-21T16:07:00-04:00" },
    { role: "assistant", text: reply, ts: "2026-08-21T16:09:00-04:00", receipt_id: "receipt-1" }
  ];
  var confirmed = findConfirmedSmsReplyReceiptInHistory_(history, inbound, reply);
  if (!confirmed.confirmed || confirmed.sent_at !== "2026-08-21T16:09:00-04:00") {
    throw new Error("Confirmed CRM reply receipt did not recover uncertain send");
  }
  if (findConfirmedSmsReplyReceiptInHistory_(history, "What is your fee?", reply).confirmed ||
      findConfirmedSmsReplyReceiptInHistory_(history, inbound, "Different reply").confirmed ||
      findConfirmedSmsReplyReceiptInHistory_([
        { role: "agent", text: inbound },
        { role: "assistant", text: reply }
      ], inbound, reply).confirmed) {
    throw new Error("Receipt recovery accepted an uncorrelated or unconfirmed history entry");
  }
  return { ok: true };
}

function findConfirmedSmsReplyReceiptForPendingRow_(row) {
  if (isOwnerVideoProbeRowV20_(row)) return { confirmed: false, sent_at: "" };
  var inboundText = String(row && row[6] || "");
  if (!inboundText || inboundText.indexOf("__initial_outreach__:") === 0) {
    return { confirmed: false, sent_at: "" };
  }
  try {
    var data = getSheetData_(getSheet_());
    for (var i = 0; i < data.length; i++) {
      var obj = data[i].obj;
      if (normalizePhone_(obj[HEADERS.phone]) !== normalizePhone_(row[4])) continue;
      return findConfirmedSmsReplyReceiptInHistory_(
        getHistoryArray_(obj[HEADERS.history_json]),
        inboundText,
        row[5]
      );
    }
  } catch (_) {}
  return { confirmed: false, sent_at: "" };
}

function recordRecoveredSmsReplyReceipt_(sheet, sheetRow, receipt) {
  var sentAt = new Date(receipt && receipt.sent_at || new Date());
  if (isNaN(sentAt.getTime())) sentAt = new Date();
  sheet.getRange(sheetRow, 2).setValue("sent");
  sheet.getRange(sheetRow, 8).setValue("");
  sheet.getRange(sheetRow, 15).setValue(sentAt);
  sheet.getRange(sheetRow, 16).setValue("Recovered from confirmed CRM reply receipt");
}

function isSmsTransportOperationalReasonV32_(reason) {
  return /^(SMS OUTBOX NOT CLAIMED|SMS SEND RESULT UNCERTAIN|SMS SEND NOT CONFIRMED)$/.test(
    String(reason || "").trim().toUpperCase());
}

function alertSmsOutboxProblem_(sheet, sheetRow, row, reason) {
  if (isOwnerVideoProbeRowV20_(row)) return false;
  // The Tasker receipt can reach the CRM while the outbox status write is
  // still uncertain. A same-phone, same-inbound, same-reply history receipt
  // is terminal proof; recover the ledger instead of locking the conversation.
  var receipt = findConfirmedSmsReplyReceiptForPendingRow_(row);
  if (receipt.confirmed) {
    recordRecoveredSmsReplyReceipt_(sheet, sheetRow, receipt);
    return false;
  }
  if (String(reason || "").trim().toUpperCase() === "SMS OUTBOX NOT CLAIMED") {
    return notifyUnclaimedSmsBacklogV31_(sheet);
  }
  var context = getSmsLeadContextByPhone_(row[4]);
  if (!isSmsTransportOperationalReasonV32_(reason)) lockSmsConversationAfterTransportAlertV10_(row[4], reason);
  sendHandoffEmail_({
    handoff_type: reason,
    agent_name: context.agent_name,
    last_name: context.last_name,
    phone: row[4],
    email: context.email,
    listing_address: context.listing_address,
    city: context.city,
    state: context.state,
    outbox_request_id: String(row[2] || ""),
    outbox_message_id: String(row[3] || ""),
    outbox_status: String(row[1] || ""),
    last_message: row[5] || "",
    history: context.history
  });
  sheet.getRange(sheetRow, 8).setValue(new Date());
  return true;
}

function lockSmsConversationAfterTransportAlertV10_(phone, reason) {
  if (String(reason || "").trim().toUpperCase() === "SMS OUTBOX NOT CLAIMED") return;
  try {
    var sheet = getSheet_();
    var data = getSheetData_(sheet);
    for (var i = 0; i < data.length; i++) {
      if (normalizePhone_(data[i].obj[HEADERS.phone]) !== normalizePhone_(phone)) continue;
      updateRowFields_(sheet, data[i].row, {
        [HEADERS.conversation_summary]: reason || "SMS transport needs manual follow-up",
        [HEADERS.ai_state]: "handoff",
        [HEADERS.handoff_flag]: "TRUE",
        [HEADERS.human_override]: "TRUE"
      });
      break;
    }
  } catch (_) {}
}

function cancelPendingSmsForPhoneV10_(phone, status) {
  var normalizedPhone = normalizePhone_(phone);
  if (!normalizedPhone) return { ok: false, reason: "A phone number is required" };
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: true, cancelled: 0 };
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, retryable: true, reason: "SMS outbox is busy" };
  try {
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
    var cancelled = 0;
    for (var i = 0; i < rows.length; i++) {
      if (normalizePhone_(rows[i][4]) !== normalizedPhone) continue;
      if (["pending", "alerted", "queued", "claimed", "send_started"].indexOf(String(rows[i][1] || "")) === -1) continue;
      var rowNumber = i + 2;
      sheet.getRange(rowNumber, 2).setValue(status || "manual_sent");
      sheet.getRange(rowNumber, 11, 1, 2).setValues([["", ""]]);
      sheet.getRange(rowNumber, 16).setValue("Cancelled because human takeover is active");
      sheet.getRange(rowNumber, 19).setValue("");
      cancelled++;
    }
    return { ok: true, cancelled: cancelled };
  } finally {
    lock.releaseLock();
  }
}

function recordVerifiedManualSmsReplyReceiptV28_(body) {
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = normalizePendingSmsInboundText_(body && (body.reply_text || body.message) || "");
  var sentAt = new Date(body && body.sent_at || new Date());
  if (!phone || !replyText || isNaN(sentAt.getTime())) {
    return { ok: false, reason: "A verified manual reply requires phone, text, and sent time" };
  }
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: false, reason: "No pending-send ledger is available" };
  ensureSmsSheetHeaders_(sheet, SMS_PENDING_SEND_HEADERS_);
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, retryable: true, reason: "SMS outbox is busy" };
  try {
    var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
    var requestedMessageId = String(body && body.message_id || "").trim();
    for (var i = rows.length - 1; i >= 0; i--) {
      var row = rows[i];
      var status = String(row[1] || "");
      if (["pending", "alerted", "queued", "claimed", "send_started", "manual_sent"].indexOf(status) === -1 ||
          normalizePhone_(row[4]) !== phone || normalizePendingSmsInboundText_(row[5]) !== replyText ||
          (requestedMessageId && String(row[3] || "") !== requestedMessageId)) continue;
      var verifiedAlready = status === "manual_sent" && !!row[14] &&
        String(row[15] || "").indexOf("Verified manual reply receipt") === 0;
      if (!verifiedAlready) {
        row[1] = "manual_sent";
        row[10] = "";
        row[11] = "";
        row[12] = "";
        row[13] = "";
        row[14] = sentAt;
        row[15] = "Verified manual reply receipt";
        row[18] = "";
        sheet.getRange(i + 2, 1, 1, SMS_PENDING_SEND_HEADERS_.length).setValues([row]);
      }
      return {
        ok: true, pending_row: i + 2, status: "manual_sent", duplicate: verifiedAlready,
        request_id: String(row[2] || ""), message_id: String(row[3] || ""), sent_at: sentAt.toISOString()
      };
    }
    return { ok: false, reason: "No exact pending send matched the verified manual reply" };
  } finally {
    lock.releaseLock();
  }
}

function manualSmsReceiptIdV28_(row) {
  var digest = Utilities.computeDigest(
    Utilities.DigestAlgorithm.SHA_256,
    [String(row[2] || ""), String(row[3] || ""), normalizePhone_(row[4]),
      normalizePendingSmsInboundText_(row[5]), new Date(row[14]).toISOString()].join("|")
  );
  return "manual-" + digest.map(function(value) { return (value + 256).toString(16).slice(-2); }).join("").slice(0, 24);
}

function mergeVerifiedManualSmsReceiptIntoHistoryV28_(history, receipt) {
  var entries = Array.isArray(history) ? history.slice() : [];
  var receiptId = String(receipt && receipt.receipt_id || "");
  if (!receiptId || !receipt || !receipt.reply_text || !receipt.inbound_text) {
    return { added: false, history: entries, reason: "Verified manual receipt is incomplete" };
  }
  if (entries.some(function(entry) { return String(entry && entry.receipt_id || "") === receiptId; })) {
    return { added: false, duplicate: true, history: entries };
  }
  var inbound = normalizePendingSmsInboundText_(receipt.inbound_text);
  var inboundIndex = -1;
  for (var i = entries.length - 1; i >= 0; i--) {
    if (String(entries[i] && entries[i].role || "").toLowerCase() === "agent" &&
        normalizePendingSmsInboundText_(entries[i].text) === inbound) {
      inboundIndex = i;
      break;
    }
  }
  if (inboundIndex < 0) return { added: false, history: entries, reason: "Matching inbound is not in conversation history" };
  var normalizedReply = normalizePendingSmsInboundText_(receipt.reply_text);
  var nextAgentIndex = entries.length;
  for (var j = inboundIndex + 1; j < entries.length; j++) {
    if (String(entries[j] && entries[j].role || "").toLowerCase() === "agent") {
      nextAgentIndex = j;
      break;
    }
    if (String(entries[j] && entries[j].role || "").toLowerCase() === "assistant" &&
        normalizePendingSmsInboundText_(entries[j].text) === normalizedReply) {
      entries[j].receipt_id = entries[j].receipt_id || receiptId;
      entries[j].manual = true;
      return { added: false, enriched: true, history: entries };
    }
  }
  entries.splice(nextAgentIndex, 0, {
    role: "assistant", text: receipt.reply_text, ts: receipt.sent_at,
    receipt_id: receiptId, manual: true
  });
  return { added: true, history: entries.slice(-20) };
}

function mergeVerifiedManualSendReceiptsIntoConversationContextV28_(phone) {
  var normalizedPhone = normalizePhone_(phone);
  if (!normalizedPhone) return { ok: false, history: [] };
  var leadSheet = getSheet_();
  var leadData = getSheetData_(leadSheet);
  var lead = null;
  for (var i = 0; i < leadData.length; i++) {
    if (normalizePhone_(leadData[i].obj[HEADERS.phone]) === normalizedPhone) {
      lead = leadData[i];
      break;
    }
  }
  if (!lead) return { ok: false, history: [] };
  var history = getHistoryArray_(lead.obj[HEADERS.history_json]);
  var pending = getSmsSpreadsheet_().getSheetByName("sms_pending_sends");
  if (!pending || pending.getLastRow() < 2) return { ok: true, history: history, merged: 0 };
  ensureSmsSheetHeaders_(pending, SMS_PENDING_SEND_HEADERS_);
  var rows = pending.getRange(2, 1, pending.getLastRow() - 1, SMS_PENDING_SEND_HEADERS_.length).getValues();
  var receipts = rows.filter(function(row) {
    return String(row[1] || "") === "manual_sent" && normalizePhone_(row[4]) === normalizedPhone &&
      Number(row[17] || 0) === Number(lead.row) && !!row[14] &&
      String(row[15] || "").indexOf("Verified manual reply receipt") === 0;
  }).map(function(row) {
    return { row: row, receipt_id: manualSmsReceiptIdV28_(row), reply_text: String(row[5] || ""),
      inbound_text: String(row[6] || ""), sent_at: new Date(row[14]).toISOString() };
  }).sort(function(a, b) { return Date.parse(a.sent_at) - Date.parse(b.sent_at); });
  var merged = 0;
  receipts.forEach(function(receipt) {
    var result = mergeVerifiedManualSmsReceiptIntoHistoryV28_(history, receipt);
    history = result.history;
    if (result.added || result.enriched) merged++;
  });
  if (merged) {
    var lastAssistant = null;
    history.forEach(function(entry) {
      if (String(entry && entry.role || "").toLowerCase() === "assistant") lastAssistant = entry;
    });
    var updates = {};
    updates[HEADERS.history_json] = JSON.stringify(history.slice(-20));
    if (lastAssistant && lastAssistant.text) updates[HEADERS.last_outbound_text] = lastAssistant.text;
    updateRowFields_(leadSheet, lead.row, updates);
  }
  return { ok: true, history: history, merged: merged };
}

function getSmsLeadContextByPhone_(phone) {
  var empty = { agent_name: "", last_name: "", email: "", listing_address: "", city: "", state: "", history: [] };
  try {
    var data = getSheetData_(getSheet_());
    for (var i = 0; i < data.length; i++) {
      var obj = data[i].obj;
      if (normalizePhone_(obj[HEADERS.phone]) !== normalizePhone_(phone)) continue;
      return {
        agent_name: obj[HEADERS.agent_name] || "",
        last_name: obj[HEADERS.last_name] || "",
        email: obj[HEADERS.email] || "",
        listing_address: obj[HEADERS.listing_address] || "",
        city: obj[HEADERS.city] || "",
        state: obj[HEADERS.state] || "",
        history: getHistoryArray_(obj[HEADERS.history_json])
      };
    }
  } catch (_) {}
  return empty;
}

function installSmsOutboxTriggers_() {
  var required = {
    processSmsInboundQueue_: 1,
    auditSmsInboundCompletenessV14_: 5,
    smsOutboxWatchdog_: 5,
    monitorTaskerTransportHealthV12_: 5,
    drainHandoffEmailOutboxV11_: 1,
    drainPendingSmsControlEventsV11_: 1
  };
  var triggers = ScriptApp.getProjectTriggers();
  Object.keys(required).forEach(function(handler) {
    var exists = triggers.some(function(trigger) { return trigger.getHandlerFunction() === handler; });
    if (!exists) ScriptApp.newTrigger(handler).timeBased().everyMinutes(required[handler]).create();
  });
  return { ok: true, installed: true };
}

function ensureSmsSheetHeaders_(sheet, headers) {
  if (sheet.getLastRow() === 0) {
    sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
    return;
  }
  var existing = sheet.getRange(1, 1, 1, headers.length).getValues()[0];
  if (existing.join("|") !== headers.join("|")) {
    sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
  }
}

// Optional owner-only push. Configure a verified single-owner Pushover user,
// a dedicated application token and explicit device names in Script Properties.
// The mail claim owns deduplication. Do not repeat a request on an ambiguous result.
function notifyAvailableNowOwnerV1_(event) {
  var props = PropertiesService.getScriptProperties();
  var read = function(name) { return String(props.getProperty("CRISP_NOW_" + name) || "").trim(); };
  var report = function(stage) { recordAvailableNowTimingV1_(event, stage); return stage; };
  if (read("PUSH_ENABLED") !== "true") return report("device_disabled");
  var token = read("PUSH_TOKEN"), user = read("PUSH_USER"), devices = read("PUSH_DEVICES");
  if (!/^[a-zA-Z0-9]{30}$/.test(token) || !/^[a-zA-Z0-9]{30}$/.test(user) ||
      !/^[a-zA-Z0-9_-]{1,25}(,[a-zA-Z0-9_-]{1,25})?$/.test(devices)) {
    return report("device_unconfigured");
  }
  var start = Date.parse(event.received_at), end = Date.parse(event.expires_at);
  var now = Date.now(), ttl = Math.floor((end - now) / 1000);
  if (!/^[a-f0-9]{32}$/.test(event.event_key) || !isFinite(start) || !isFinite(ttl) ||
      start > now || ttl < 2 || end - start > 99 * 60000) return report("device_stale");
  // No listing, name, phone, message, identifiers or seller data leave the owner systems.
  // Priority 1 supports iOS Critical Alerts when locally enabled and respects expiry.
  var params = {
    token: token, user: user, device: devices, title: "Crisp • Available now",
    message: "An agent is ready to talk. Check the newest reply and contact preference in your priority email.",
    url: "https://mail.google.com/mail/u/0/#search/newer_than%3A1d+subject%3A%22AVAILABLE+NOW%22",
    url_title: "Find priority email", priority: 1, ttl: ttl, sound: "persistent"
  };
  try {
    report("device_requested");
    var response = UrlFetchApp.fetch("https://api.pushover.net/1/messages.json", {
      method: "post", payload: params, followRedirects: false, muteHttpExceptions: true
    });
    if (response.getResponseCode() !== 200) return report("device_rejected");
    var result = JSON.parse(response.getContentText());
    return report(result.status === 1 && result.request ? "device_provider_accepted" : "device_unknown");
  } catch (_) {
    return report("device_unknown");
  }
}
