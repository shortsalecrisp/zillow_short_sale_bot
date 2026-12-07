/* Phone-local state only. Never infer a send from an HTTP authorization. */
var CrispReceiptJournalV18 = (function () {
  "use strict";
  var MAX_RECORDS = 4096;
  var MAX_PENDING = 32;
  var MAX_DIAGNOSTICS = 128;
  var MAX_BYTES = 2000000;

  function fail(code) { throw new Error(code); }
  function copy(value) { return JSON.parse(JSON.stringify(value)); }
  function key(c) { return JSON.stringify([c.request_id, c.message_id]); }
  function validKey(c) {
    return c && /^[A-Za-z0-9_.:-]{1,200}$/.test(c.request_id) &&
      /^[A-Za-z0-9_.:-]{1,200}$/.test(c.message_id);
  }
  function valid(c) {
    return validKey(c) &&
      /^\d{10}$/.test(c.phone) && typeof c.reply_text === "string" &&
      c.reply_text.trim() && c.reply_text.length <= 10000 &&
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(c.lease_token) &&
      Number.isInteger(c.pending_row) && c.pending_row > 1;
  }
  function errorClass(error) {
    var value = String(error || "").toLowerCase();
    if (/permission|denied|security/.test(value)) return "permission";
    if (/timeout|timed out/.test(value)) return "timeout";
    if (/network|connect|socket|dns/.test(value)) return "network";
    if (/json|parse|malformed/.test(value)) return "malformed_response";
    return value && !/^%|^0$/.test(value) ? "action_error" : "";
  }
  function parseResponse(result) {
    try { return JSON.parse(String(result.body || "")); } catch (_) { return null; }
  }
  function success(result) {
    return result && result.status >= 200 && result.status < 300 && !result.error && !errorClass(result.errorText);
  }
  function Journal(io) { this.io = io; }
  Journal.prototype.load = function () {
    var a = this.io.read("a"), b = this.io.read("b");
    if (!a || !b || a !== b || a.length > MAX_BYTES) fail("journal_missing_or_inconsistent");
    var s;
    try { s = JSON.parse(a); } catch (_) { fail("journal_corrupt"); }
    if (s.schema !== "crisp-sms-receipts-v18" || !Array.isArray(s.records) ||
        !Array.isArray(s.diagnostics) || !Number.isInteger(s.revision) ||
        s.records.length > MAX_RECORDS || s.diagnostics.length > MAX_DIAGNOSTICS ||
        !Number.isInteger(s.sequence) || !/^[0-9a-f-]{16,80}$/.test(s.install_id)) fail("journal_invalid");
    var seen = {};
    s.records.forEach(function (r) {
      if (!(r.phase === "acked" ? validKey(r.claim) : valid(r.claim)) || seen[key(r.claim)] ||
          ["claimed", "authorization_requested", "authorization_denied", "authorization_unknown",
            "authorized", "invoking", "send_error", "accepted", "receipt_blocked", "acked"].indexOf(r.phase) < 0 ||
          !Number.isInteger(r.receipt_attempts) || r.receipt_attempts < 0 ||
          ((r.phase === "accepted" || r.phase === "acked" || r.phase === "receipt_blocked") &&
            (!r.sent_at || !isFinite(Date.parse(r.sent_at))))) fail("journal_record_invalid");
      seen[key(r.claim)] = true;
    });
    return s;
  };
  Journal.prototype.save = function (s) {
    s.revision += 1;
    var raw = JSON.stringify(s);
    if (raw.length > MAX_BYTES) fail("journal_capacity");
    // A torn write stops dispatch instead of rolling back to an unsafe older state.
    for (var i = 0; i < 2; i++) {
      var slot = i ? "b" : "a";
      if (this.io.write(slot, raw) !== true || this.io.read(slot) !== raw) fail("journal_write_failed");
    }
    return s;
  };
  Journal.prototype.initialize = function () {
    if (this.io.read("a") || this.io.read("b") || this.io.initialized()) fail("journal_already_initialized");
    if (this.io.busy()) fail("existing_dispatch_busy");
    this.save({ schema: "crisp-sms-receipts-v18", revision: 0,
      install_id: this.io.now().toString(16) + "-" + Math.random().toString(16).slice(2),
      sequence: 0, records: [], diagnostics: [] });
    this.io.markInitialized();
  };
  Journal.prototype.event = function (s, stage, request, result) {
    result = result || {};
    s.sequence += 1;
    var error = Number(result.error || 0);
    s.diagnostics.push({ event_id: s.install_id + "-" + s.sequence, stage: stage,
      request_id: request || "", at: new Date(this.io.now()).toISOString(),
      http_status: Number(result.status) || 0, elapsed_ms: Math.max(0, Number(result.elapsed) || 0),
      error_code: isFinite(error) ? error : 0,
      error_class: errorClass(result.errorText || result.error) });
    s.diagnostics = s.diagnostics.slice(-MAX_DIAGNOSTICS);
  };
  Journal.prototype.ready = function () {
    var s = this.load();
    return s.records.length < MAX_RECORDS && s.records.filter(function (r) {
      return r.phase === "accepted" || r.phase === "receipt_blocked";
    }).length < MAX_PENDING;
  };
  Journal.prototype.record = function (s, claim) {
    var r = s.records.filter(function (item) { return key(item.claim) === key(claim); })[0];
    if (!r) fail("unknown_claim");
    return r;
  };
  Journal.prototype.transportResult = function (stage, result) {
    if (["claim_http"].indexOf(stage) < 0) fail("invalid_diagnostic_stage");
    var s = this.load();
    this.event(s, stage, "", result);
    this.save(s);
  };
  Journal.prototype.bind = function (claim, response) {
    if (!valid(claim) || !success(response)) fail("invalid_claim");
    var s = this.load(), prior = s.records.filter(function (r) { return key(r.claim) === key(claim); })[0];
    if (prior) {
      if (["claimed", "authorization_denied"].indexOf(prior.phase) < 0 ||
          prior.claim.phone !== claim.phone || prior.claim.reply_text !== claim.reply_text ||
          prior.claim.pending_row !== claim.pending_row) fail("sms_replay_blocked");
      prior.claim = copy(claim);
      prior.phase = "claimed";
    } else {
      if (!this.ready()) fail("journal_capacity");
      s.records.push({ claim: copy(claim), phase: "claimed", receipt_attempts: 0, next_receipt_at: 0 });
    }
    this.event(s, "claim_received", claim.request_id, response);
    this.save(s);
  };
  Journal.prototype.authorizationRequested = function (claim) {
    var s = this.load(), r = this.record(s, claim);
    if (r.phase !== "claimed" || r.claim.lease_token !== claim.lease_token) fail("authorization_replay_blocked");
    r.phase = "authorization_requested";
    this.save(s);
  };
  Journal.prototype.authorizationResult = function (claim, result) {
    var s = this.load(), r = this.record(s, claim), body = parseResponse(result);
    if (r.phase !== "authorization_requested" || r.claim.lease_token !== claim.lease_token) fail("authorization_state_changed");
    var allowed = !!(success(result) && body && body.ok === true && body.status === "send_started" &&
      body.pending_row === claim.pending_row && !body.duplicate);
    r.phase = allowed ? "authorized" :
      (success(result) && body && body.ok === false ? "authorization_denied" : "authorization_unknown");
    var diagnostic = copy(result);
    if (!body) diagnostic.errorText = "malformed JSON response";
    this.event(s, "authorization_http", claim.request_id, diagnostic);
    this.save(s);
    return allowed;
  };
  Journal.prototype.beforeSend = function (claim) {
    var s = this.load(), r = this.record(s, claim);
    if (r.phase !== "authorized" || r.claim.lease_token !== claim.lease_token) fail("sms_replay_blocked");
    r.phase = "invoking";
    this.event(s, "send_invoking", claim.request_id);
    this.save(s);
  };
  Journal.prototype.sendResult = function (claim, result) {
    var s = this.load(), r = this.record(s, claim);
    if (r.phase !== "invoking" || r.claim.lease_token !== claim.lease_token) fail("send_result_state_changed");
    var accepted = !result.error && !errorClass(result.errorText);
    r.phase = accepted ? "accepted" : "send_error";
    if (accepted) r.sent_at = new Date(this.io.now()).toISOString();
    this.event(s, accepted ? "send_action_accepted" : "send_action_error", claim.request_id, result);
    this.save(s);
    return accepted;
  };
  Journal.prototype.nextReceipt = function () {
    var now = this.io.now();
    var r = this.load().records.filter(function (item) {
      return item.phase === "accepted" && item.next_receipt_at <= now;
    })[0];
    if (!r) return null;
    return { action: "reply_sent", request_id: r.claim.request_id, message_id: r.claim.message_id,
      phone: r.claim.phone, reply_text: r.claim.reply_text, lease_token: r.claim.lease_token, sent_at: r.sent_at };
  };
  Journal.prototype.receiptResult = function (receipt, result) {
    var s = this.load(), r = this.record(s, receipt), body = parseResponse(result);
    if (r.phase !== "accepted" || receipt.lease_token !== r.claim.lease_token || receipt.sent_at !== r.sent_at ||
        receipt.phone !== r.claim.phone || receipt.reply_text !== r.claim.reply_text) fail("receipt_state_changed");
    r.receipt_attempts += 1;
    var originalClaim = copy(r.claim);
    var accepted = !!(success(result) && body && body.ok === true && !body.correlation_rejected);
    if (accepted) {
      r.phase = "acked";
      // Keep the replay tombstone, not the acknowledged private SMS payload.
      r.claim = { request_id: r.claim.request_id, message_id: r.claim.message_id };
    }
    else if ((body && body.correlation_rejected) || r.receipt_attempts >= 10) r.phase = "receipt_blocked";
    else r.next_receipt_at = this.io.now() + Math.min(7200000, 60000 * Math.pow(2, r.receipt_attempts - 1));
    var diagnostic = copy(result);
    if (!body) diagnostic.errorText = "malformed JSON response";
    this.event(s, accepted ? "receipt_confirmed" : "receipt_pending", receipt.request_id, diagnostic);
    this.save(s);
    if (accepted) this.io.clearBusyIfMatches(originalClaim);
    return accepted;
  };
  Journal.prototype.diagnostics = function () { return this.load().diagnostics.slice(0, 16); };
  Journal.prototype.diagnosticsResult = function (ids, result) {
    var body = parseResponse(result);
    if (!success(result) || !body || body.ok !== true || body.action !== "tasker_heartbeat") return;
    var s = this.load();
    s.diagnostics = s.diagnostics.filter(function (d) { return ids.indexOf(d.event_id) < 0; });
    this.save(s);
  };
  return { Journal: Journal, valid: valid, errorClass: errorClass };
}());

if (typeof module !== "undefined") module.exports = CrispReceiptJournalV18;
