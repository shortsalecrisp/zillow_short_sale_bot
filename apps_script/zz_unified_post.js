function doPost(e) {
  var payload = parseUnifiedJsonPost_(e);
  var action = payload && payload.action ? String(payload.action).toLowerCase() : "";

  if (payload && payload.token && !isUnifiedSmsAction_(action)) {
    return handleUnifiedVoicePost_(payload);
  }

  return handleUnifiedSmsPost_(e);
}

function isUnifiedSmsAction_(action) {
  var smsActions = {
    incoming_sms: true,
    enqueue_incoming_sms: true,
    enqueue_initial_sms: true,
    enqueue_followup_sms: true,
    enqueue_owner_video_probe: true,
    get_owner_video_probe_status: true,
    check_video_followup_eligibility: true,
    get_crm_followup_sms_status: true,
    claim_pending_send: true,
    send_started: true,
    install_outbox_triggers: true,
    outbox_status: true,
    transport_health: true,
    reply_sent: true,
    manual_reply_sent: true,
    sms_send_failed: true,
    recover_uncertain_send: true,
    tasker_heartbeat: true,
    codex_probe: true,
    owner_holiday_policy: true,
    apply_owner_holiday_policy: true,
    owner_christmas_sms_policy: true,
    apply_owner_christmas_sms_policy: true,
    request_info_email_approval: true,
    mark_override: true,
    takeover: true
  };
  return !!smsActions[String(action || "").toLowerCase()];
}

function parseUnifiedJsonPost_(e) {
  var raw = e && e.postData && typeof e.postData.contents === "string"
    ? e.postData.contents
    : "";
  if (!raw) return null;

  try {
    return JSON.parse(raw);
  } catch (_) {
    return null;
  }
}

function isUnauthorizedError_(err) {
  var message = err && err.message ? String(err.message) : String(err || "");
  return /^\s*(?:Error:\s*)?Unauthorized\s*$/i.test(message);
}

function handleUnifiedVoicePost_(payload) {
  try {
    if (typeof smsMigrationVoiceGateV1_ === "function") {
      var migrationResult = smsMigrationVoiceGateV1_(payload);
      if (migrationResult) return jsonOutput_(migrationResult);
    }
    if (typeof isVoiceBotQueueDryRunPayload_ === "function" && isVoiceBotQueueDryRunPayload_(payload)) {
      validateVoiceBotQueueRefillPayload_(payload);
      return jsonOutput_(processVoiceBotCallQueueDryRun());
    }

    if (typeof isVoiceBotQueueRefillPayload_ === "function" && isVoiceBotQueueRefillPayload_(payload)) {
      validateVoiceBotQueueRefillPayload_(payload);
      return jsonOutput_(processVoiceBotCallQueue());
    }

    return jsonOutput_(handleVoiceBotCallback_(payload));
  } catch (err) {
    var code = err && err.code ? err.code : "voice_callback_error";
    var message = err && err.message ? err.message : String(err);

    try {
      if (typeof voiceBotLog_ === "function") {
        voiceBotLog_({
          event: "voice_callback_rejected",
          code: code,
          message: message
        });
      }
    } catch (_) {}

    return jsonOutput_({
      ok: false,
      code: code,
      error: message
    });
  }
}

function handleUnifiedSmsPost_(e) {
  var smsRequestStartedAt = Date.now();
  var requestId = Utilities.getUuid();

  try {
    var body = parseIncomingRequest_(e);
    validateToken_(body.token);

    var action = String(body.action || "incoming_sms").toLowerCase();
    if (action === "owner_holiday_policy") return jsonOutput_({ ok: true, read_only: true, policy: getOwnerThanksgivingPolicyV38_() });
    if (action === "apply_owner_holiday_policy") return jsonOutput_(applyOwnerThanksgivingPolicyV38_(body));
    if (action === "owner_christmas_sms_policy") return jsonOutput_({ ok: true, read_only: true, policy: getOwnerChristmasSmsPolicyV40_() });
    if (action === "apply_owner_christmas_sms_policy") return jsonOutput_(applyOwnerChristmasSmsPolicyV40_(body));
    if (action === "enqueue_owner_video_probe") return jsonOutput_(enqueueOwnerVideoProbeV20_(body));
    if (action === "get_owner_video_probe_status") return jsonOutput_(getOwnerVideoProbeStatusV20_(body));
    if (action === "check_video_followup_eligibility") {
      return jsonOutput_(checkVideoFollowupEligibilityV19_(body));
    }
    // Inbound messages write their own debug row only after the durable queue
    // append. Avoid all Spreadsheet and ScriptApp work before that boundary.
    if (action !== "incoming_sms" && action !== "enqueue_incoming_sms" && action !== "send_started" && action !== "reply_sent") {
      try {
        if (typeof appendSmsDebugLog_ === "function") {
          appendSmsDebugLog_("doPost_start", {
            request_id: requestId,
            action: action,
            transport_format: detectIncomingTransport_(e),
            raw_body: maskSensitiveDebugText_(getRawPostBody_(e)),
            parameters: e && e.parameter ? maskSensitiveDebugText_(safeJsonStringify_(e.parameter)) : ""
          });
        }
      } catch (_) {}
    }
    if (action === "tasker_heartbeat") {
      var transportVersion = String(body.transport_version || "");
      recordTaskerTransportActivityV12_("heartbeat", body);
      var heartbeatInboundSnapshot = enqueueTaskerInboundSnapshotBestEffortV17_(
        body,
        requestId,
        "tasker_heartbeat"
      );
      try {
        appendSmsDebugLog_("tasker_heartbeat", {
          request_id: requestId,
          message: transportVersion,
          reason: "Tasker transport heartbeat"
        });
      } catch (_) {}
      return jsonOutput_({
        ok: true,
        action: action,
        transport_version: transportVersion,
        inbound_snapshot: heartbeatInboundSnapshot,
        server_time: new Date().toISOString()
      });
    }

    if (action === "transport_health") {
      return jsonOutput_(getTaskerTransportHealthV12_());
    }

    if (action === "codex_probe") {
      var probe = { ok: true, action: action, has_append: typeof appendSmsDebugLog_ === "function", has_sheet_helper: typeof getSmsSpreadsheet_ === "function" };
      probe.receipt_lease_identity = typeof testSmsReceiptLeaseIdentity_ === "function"
        ? testSmsReceiptLeaseIdentity_()
        : { ok: false, reason: "Receipt lease-identity test is unavailable" };
      probe.stale_text_normalization = typeof testPendingSmsStaleTextNormalization_ === "function"
        ? testPendingSmsStaleTextNormalization_()
        : { ok: false, reason: "Stale-text normalization test is unavailable" };
      probe.receipt_aware_watchdog = typeof testConfirmedSmsReplyReceiptRecovery_ === "function"
        ? testConfirmedSmsReplyReceiptRecovery_()
        : { ok: false, reason: "Receipt-aware watchdog test is unavailable" };
      probe.automatic_sms_retry = typeof testAutomaticSmsRetryPolicyV15_ === "function"
        ? testAutomaticSmsRetryPolicyV15_()
        : { ok: false, reason: "Automatic SMS retry test is unavailable" };
      probe.initial_receipt_row_shift_recovery = typeof testInitialSmsReceiptRowShiftRecoveryV14_ === "function"
        ? testInitialSmsReceiptRowShiftRecoveryV14_()
        : { ok: false, reason: "Initial receipt row-shift recovery test is unavailable" };
      probe.intent_contract_v3 = typeof testSmsIntentContractV3_ === "function"
        ? testSmsIntentContractV3_()
        : { ok: false, reason: "SMS intent contract V3 test is unavailable" };
      try {
        var ss = getSmsSpreadsheet_();
        probe.spreadsheet_name = ss.getName();
        var debugSheet = ss.getSheetByName("sms_debug_log");
        probe.debug_rows_before = debugSheet ? debugSheet.getLastRow() : -1;
        appendSmsDebugLog_("codex_probe", { request_id: requestId, phone: body.phone || "", message: body.message || "", reason: "Codex deployment probe" });
        debugSheet = ss.getSheetByName("sms_debug_log");
        probe.debug_rows_after = debugSheet ? debugSheet.getLastRow() : -1;
        probe.append_ok = true;
      } catch (probeErr) {
        probe.append_ok = false;
        probe.error = String(probeErr);
        probe.stack = probeErr && probeErr.stack ? probeErr.stack : "";
      }
      return jsonOutput_(probe);
    }

    if (action === "request_info_email_approval") {
      return jsonOutput_(requestInfoEmailApprovalForRow_(body));
    }


    if (action === "enqueue_incoming_sms") {
      var queueIgnored = getUnifiedIgnoredInboundReason_(body);
      if (queueIgnored) {
        try {
          appendSmsDebugLog_("incoming_sms_ignored", {
            request_id: requestId,
            phone: body.phone || "",
            message: body.message || "",
            reason: queueIgnored
          });
        } catch (_) {}
        try {
          if (body.transport_version) recordTaskerTransportActivityV12_("inbound_ignored", body);
        } catch (_) {}
        return jsonOutput_({
          ok: true,
          queued: false,
          should_reply: false,
          should_reply_text: "false",
          reason: queueIgnored
        });
      }
      var queuedInbound = enqueueIncomingSmsV10_(body, requestId);
      try {
        if (body.transport_version) recordTaskerTransportActivityV12_("inbound", body);
      } catch (_) {}
      return jsonOutput_(queuedInbound);
    }

    if (action === "enqueue_initial_sms") {
      return jsonOutput_(enqueueInitialSmsV13_(body, requestId));
    }

    if (action === "enqueue_followup_sms") {
      return jsonOutput_(enqueueFollowupSmsV13_(body, requestId));
    }

    if (action === "get_crm_followup_sms_status") {
      return jsonOutput_(getCrmFollowupSmsStatusV18_(body));
    }

    if (action === "claim_pending_send") {
      recordTaskerTransportActivityV12_("claim", body);
      var claimInboundSnapshot = enqueueTaskerInboundSnapshotBestEffortV17_(
        body,
        requestId,
        "claim_pending_send"
      );
      var claimResult = claimPendingSmsSendV10_(body);
      claimResult.inbound_snapshot = claimInboundSnapshot;
      return jsonOutput_(claimResult);
    }

    if (action === "send_started") {
      recordTaskerTransportActivityV12_("send_started", body);
      var sendStartResult = markPendingSmsSendStartedV10_(body, false, smsRequestStartedAt);
      try {
        queueSendStartDiagnosticV35_({
          request_id: String(body.request_id || body.sms_request_id || ""), phone: normalizePhone_(body.phone),
          message_id: String(body.message_id || ""), ok: sendStartResult.ok === true,
          status: sendStartResult.status || "", retryable: sendStartResult.retryable === true,
          reason: sendStartResult.reason || "", server_elapsed_ms: Date.now() - smsRequestStartedAt,
          cached_warmup_used: sendStartResult.cached_warmup_used === true,
          correlation_mode: sendStartResult.correlation_mode || ""
        });
      } catch (_) {}
      return jsonOutput_(sendStartResult);
    }

    if (action === "install_outbox_triggers") {
      return jsonOutput_(installSmsOutboxTriggers_());
    }

    if (action === "outbox_status") {
      return jsonOutput_(getSmsOutboxStatus_());
    }

    if (action === "recover_uncertain_send") {
      return jsonOutput_(recoverUncertainSmsSendV15_(body));
    }

    if (action === "incoming_sms") {
      var ignoredInbound = getUnifiedIgnoredInboundReason_(body);
      if (ignoredInbound) {
        try {
          if (typeof appendSmsDebugLog_ === "function") {
            appendSmsDebugLog_("incoming_sms_ignored", {
              request_id: requestId,
              phone: body.phone || "",
              message: body.message || "",
              reason: ignoredInbound
            });
          }
        } catch (_) {}
        return jsonOutput_(normalizeTaskerPayload_({
          ok: true,
          should_reply: false,
          handoff_needed: false,
          needs_review: false,
          reason: ignoredInbound
        }));
      }

      // Every inbound uses the same durable queue. Direct classification can
      // lose a reply when the HTTP response or pending-send write fails after
      // CRM state has already advanced.
      return jsonOutput_(enqueueIncomingSmsV10_(body, requestId));
    }

    if (action === "reply_sent") {
      recordTaskerTransportActivityV12_("reply_sent", body);
      var receiptCorrelation = validatePendingSmsSendReceipt_(body);
      if (!receiptCorrelation.ok) {
        try {
          appendSmsDebugLog_("reply_sent_correlation_rejected", {
            callback_request_id: requestId,
            original_request_id: body.request_id || body.sms_request_id || "",
            message_id: body.message_id || "",
            phone: body.phone || "",
            reply_text: body.reply_text || "",
            reason: receiptCorrelation.reason || "No exact pending-send match"
          });
          if (!receiptCorrelation.owner_video_probe) sendSystemAlertEmail_("SMS BOT RECEIPT REJECTED", safeJsonStringify_(receiptCorrelation));
        } catch (_) {}
        return jsonOutput_({
          ok: false,
          correlation_rejected: true,
          reason: receiptCorrelation.reason || "No exact pending-send match"
        });
      }
      if (receiptCorrelation.already_sent) {
        return jsonOutput_({
          ok: true,
          duplicate: true,
          reason: "Send receipt was already confirmed"
        });
      }
      var canonicalReceiptBody = Object.assign({}, body, {
        phone: receiptCorrelation.canonical_phone || body.phone || "",
        reply_text: receiptCorrelation.canonical_reply_text || body.reply_text || ""
      });
      if (receiptCorrelation.send_kind === "owner_video_probe") {
        return jsonOutput_(completeOwnerVideoProbeV20_(canonicalReceiptBody));
      }
      var replySentResult;
      if (receiptCorrelation.send_kind === "initial_outreach") {
        replySentResult = applyInitialSmsReceiptV13_(canonicalReceiptBody, receiptCorrelation);
      } else if (receiptCorrelation.send_kind === "scheduled_followup") {
        replySentResult = applyScheduledFollowupReceiptV13_(canonicalReceiptBody, receiptCorrelation);
      } else if (receiptCorrelation.send_kind === "crm_followup") {
        replySentResult = { ok: true, crm_followup: true, request_id: canonicalReceiptBody.request_id };
      } else {
        replySentResult = handleReplySent_(canonicalReceiptBody);
      }
      // The phone must retain the original receipt unless both its applicable
      // CRM write and the matching outbox commit succeeded. In particular, a
      // successful I/X write does not make an unsuccessful outbox commit OK.
      if (!replySentResult || replySentResult.ok !== true) return jsonOutput_({
        ok: false,
        retryable: true,
        code: "SMS_RECEIPT_CRM_WRITE_UNCONFIRMED",
        reason: "Retry the original receipt only; do not resend the SMS"
      });
      var completedReceipt = markPendingSmsSendComplete_(canonicalReceiptBody);
      if (!completedReceipt || completedReceipt.ok !== true || completedReceipt.status !== "sent") {
        return jsonOutput_({
          ok: false,
          retryable: true,
          code: "SMS_RECEIPT_OUTBOX_WRITE_UNCONFIRMED",
          reason: "Retry the original receipt only; do not resend the SMS"
        });
      }
      try {
        if (typeof appendSmsDebugLog_ === "function") {
          appendSmsDebugLog_(replySentResult && replySentResult.stale_receipt
            ? "initial_sms_stale_receipt"
            : "reply_sent_result", {
            request_id: requestId,
            phone: canonicalReceiptBody.phone,
            reply_text: canonicalReceiptBody.reply_text,
            reason: receiptCorrelation.correlation_mode || "exact_text",
            result: safeJsonStringify_(replySentResult)
          });
        }
      } catch (_) {}
      return jsonOutput_(replySentResult);
    }

    if (action === "sms_send_failed") {
      var failedResult = body.lease_token
        ? requeuePendingSmsSendAfterFailureV10_(body)
        : markPendingSmsSendFailed_(body);
      if (!failedResult.owner_video_probe && (!failedResult.ok || failedResult.status === "failed")) {
        try {
          sendSystemAlertEmail_("SMS BOT SEND FAILED", safeJsonStringify_(failedResult));
        } catch (_) {}
      }
      return jsonOutput_({ ok: true, action: action, result: failedResult });
    }

    if (action === "manual_reply_sent" && typeof handleManualReplySent_ === "function") {
      var manualResult = handleManualReplySent_(body);
      if (typeof recordVerifiedManualSmsReplyReceiptV28_ === "function") {
        manualResult.pending_send = recordVerifiedManualSmsReplyReceiptV28_(body);
      } else if (typeof markPendingSmsSendManuallyResolved_ === "function") {
        manualResult.pending_send = markPendingSmsSendManuallyResolved_(body);
      }
      try {
        if (typeof appendSmsDebugLog_ === "function") {
          appendSmsDebugLog_("manual_reply_sent_result", {
            request_id: requestId,
            phone: body.phone || "",
            reply_text: body.reply_text || body.message || "",
            result: safeJsonStringify_(manualResult)
          });
        }
      } catch (_) {}
      return jsonOutput_(manualResult);
    }

    if (action === "mark_override" || action === "takeover") {
      var overrideResult = markOverride_(body);
      if (String(body.value || "TRUE").toUpperCase() !== "FALSE" && typeof cancelPendingSmsForPhoneV10_ === "function") {
        overrideResult.pending_send = cancelPendingSmsForPhoneV10_(body.phone, "cancelled_takeover");
      }
      try {
        if (typeof appendSmsDebugLog_ === "function") {
          appendSmsDebugLog_(action + "_result", {
            request_id: requestId,
            phone: body.phone || "",
            result: safeJsonStringify_(overrideResult)
          });
        }
      } catch (_) {}
      return jsonOutput_(overrideResult);
    }

    try {
      if (typeof appendSmsDebugLog_ === "function") {
        appendSmsDebugLog_("unknown_action", {
          request_id: requestId,
          action: action,
          body: maskSensitiveDebugText_(safeJsonStringify_(body))
        });
      }
    } catch (_) {}
    return jsonOutput_({ ok: false, error: "Unknown action" });
  } catch (err) {
    try {
      if (typeof appendSmsDebugLog_ === "function") {
        appendSmsDebugLog_("doPost_error", {
          request_id: requestId,
          error: String(err),
          stack: err && err.stack ? err.stack : ""
        });
      }
    } catch (_) {}

    if (typeof isUnauthorizedError_ === "function" && isUnauthorizedError_(err)) {
      return jsonOutput_({
        ok: false,
        error: "Unauthorized"
      });
    }

    try {
      sendSystemAlertEmail_("SMS BOT ERROR", String(err) + "\n\n" + (err && err.stack ? err.stack : ""));
    } catch (_) {}

    return jsonOutput_({
      ok: false,
      error: String(err),
      stack: err && err.stack ? err.stack : ""
    });
  }
}

function getUnifiedIgnoredInboundReason_(body) {
  var phone = String(body && body.phone || "").trim();
  var message = String(body && body.message || "").trim();
  var phoneLower = phone.toLowerCase();
  var messageLower = message.toLowerCase();
  var phoneDigits = phone.replace(/\D/g, "");

  if (!phone || !message) {
    return "Missing phone or message ignored";
  }

  if (
    phoneLower === "device pairing" ||
    phoneLower === "messages is doing work in the background" ||
    messageLower === "messages is doing work in the background" ||
    messageLower === "your messages are available on the device you've paired"
  ) {
    return "Google Messages system notification ignored";
  }

  if (/^\s*\d{10,11}\s+error\s+invalid\s+number\b/i.test(message) ||
      /please re-send using a valid 10 digit mobile number or valid short code/i.test(message)) {
    return "Carrier invalid-number notice ignored";
  }

  if (phoneDigits.length < 10) {
    return "Non-phone notification ignored";
  }

  return "";
}

function enqueueTaskerInboundSnapshotBestEffortV17_(body, webhookRequestId, sourceAction) {
  var snapshot = {
    phone: String(body && body.snapshot_phone || ""),
    message: String(body && body.snapshot_message || ""),
    received_at: String(body && body.snapshot_received_at || ""),
    message_id: String(body && body.snapshot_message_id || ""),
    transport_version: String(body && body.transport_version || "")
  };
  var ignoredReason = getUnifiedIgnoredInboundReason_(snapshot);
  if (ignoredReason) {
    return { ok: true, observed: false, reason: ignoredReason };
  }

  try {
    var result = enqueueIncomingSmsV10_(snapshot, webhookRequestId);
    if (result && result.queued) {
      try {
        appendSmsDebugLog_("tasker_inbound_snapshot_recovered", {
          request_id: webhookRequestId || "",
          phone: snapshot.phone,
          message: snapshot.message,
          message_id: snapshot.message_id,
          queue_id: result.queue_id || "",
          reason: "Recovered latest inbound SMS through " + String(sourceAction || "Tasker activity")
        });
      } catch (_) {}
    }
    return {
      ok: result && result.ok !== false,
      observed: true,
      queued: !!(result && result.queued),
      duplicate: !!(result && result.duplicate),
      queue_id: result && result.queue_id || ""
    };
  } catch (err) {
    try {
      appendSmsDebugLog_("tasker_inbound_snapshot_retryable_error", {
        request_id: webhookRequestId || "",
        phone: snapshot.phone,
        message: snapshot.message,
        message_id: snapshot.message_id,
        reason: String(err),
        source_action: sourceAction || ""
      });
    } catch (_) {}
    // Heartbeat and outbound claiming must remain healthy. The same stable
    // snapshot is retried by both activity lanes until it reaches the queue.
    return { ok: false, observed: true, retryable: true, error: String(err) };
  }
}

function shouldSuppressUnifiedDuplicateInbound_(body) {
  var action = String(body && body.action || "incoming_sms").toLowerCase();
  if (action !== "incoming_sms") return false;

  var phone = String(body && body.phone || "");
  var message = normalizeWhitespace_(String(body && body.message || ""));
  var phoneDigits = phone.replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "");
  if (!phoneDigits || !message) return false;

  var messageId = String(body && body.message_id || "").trim();
  var keySource = phoneDigits + "|" + (messageId ? "id:" + messageId : "text:" + message.toLowerCase());
  var digest = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, keySource);
  var key = "sms_inbound_" + Utilities.base64EncodeWebSafe(digest).slice(0, 64);
  var cache = CacheService.getScriptCache();

  if (cache.get(key)) {
    return true;
  }

  return false;
}

function markUnifiedInboundProcessed_(body, result) {
  if (!body || !result || result.ok === false) return;
  var action = String(body.action || "incoming_sms").toLowerCase();
  if (action !== "incoming_sms") return;

  var phone = String(body.phone || "");
  var message = normalizeWhitespace_(String(body.message || ""));
  var phoneDigits = phone.replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "");
  if (!phoneDigits || !message) return;

  var keySource = phoneDigits + "|" + message.toLowerCase();
  var digest = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, keySource);
  var key = "sms_inbound_" + Utilities.base64EncodeWebSafe(digest).slice(0, 64);
  CacheService.getScriptCache().put(key, "1", 600);
}


function getRawPostBody_(e) {
  return e && e.postData && typeof e.postData.contents === "string" ? e.postData.contents : "";
}

function detectIncomingTransport_(e) {
  var contentType = String(e && e.postData && e.postData.type || "").toLowerCase();
  var raw = getRawPostBody_(e);
  if (contentType.indexOf("application/json") !== -1 || /^\s*[\[{]/.test(raw)) return "json";
  if (contentType.indexOf("application/x-www-form-urlencoded") !== -1 || raw.indexOf("=") !== -1) {
    return "form_urlencoded";
  }
  return contentType || (raw ? "unknown_body" : "no_body");
}

function safeJsonStringify_(value) {
  try {
    return JSON.stringify(value);
  } catch (err) {
    return String(value);
  }
}

function maskSensitiveDebugText_(value) {
  return String(value || "")
    .replace(/((?:token|api[_-]?key|secret|password|signature|x-goog-signature)=)[^&\s]+/gi, "$1[redacted]")
    .replace(/(\"(?:token|api[_-]?key|secret|password|authorization|signature)\"\s*:\s*\")[^\"]*(\")/gi, "$1[redacted]$2")
    .replace(/Bearer\s+[A-Za-z0-9._-]+/g, "Bearer [redacted]");
}

function appendSmsDebugLog_(stage, data) {
  return writeSmsDiagnosticV37_(stage, data);
}

// Diagnostic Sheet appends can exceed the handset's 30-second HTTP deadline
// after authorization has already committed. Keep the actual locked checks and
// immutable send-start journal unchanged; persist only this non-authorizing
// diagnostic in ScriptProperties and drain it on the existing health monitor.
function queueSendStartDiagnosticV35_(data) {
  var safe = {};
  ["request_id", "phone", "message_id", "ok", "status", "retryable", "reason",
    "server_elapsed_ms", "cached_warmup_used", "correlation_mode"].forEach(function(key) {
      if (Object.prototype.hasOwnProperty.call(data, key)) safe[key] = data[key];
    });
  var entry = { logged_at: new Date().toISOString(), data: safe };
  var encoded = JSON.stringify(entry);
  if (encoded.length > 3000) throw new Error("Send-start diagnostic exceeds bounded size");
  PropertiesService.getScriptProperties().setProperty(
    "SMS_SENDSTART_DIAGNOSTIC_V35_" + Utilities.getUuid(), encoded);
}

function flushSendStartDiagnosticsV35_() {
  // Separate diagnostic serialization must not hold the send-authorization lock.
  var lock = LockService.getUserLock();
  if (!lock.tryLock(100)) return 0;
  try {
    var props = PropertiesService.getScriptProperties();
    var values = props.getProperties();
    var keys = Object.keys(values).filter(function(key) {
      return key.indexOf("SMS_SENDSTART_DIAGNOSTIC_V35_") === 0;
    }).sort().slice(0, 10);
    if (!keys.length) return 0;
    var rows = keys.map(function(key) {
      var entry = JSON.parse(values[key]);
      var data = entry.data;
      if (!entry.logged_at || !data || !data.request_id) throw new Error("Invalid queued send-start diagnostic");
      return [entry.logged_at, "send_started_result", data.request_id, data.phone || "",
        "", "", "", data.reason || "", "", maskSensitiveDebugText_(JSON.stringify(data))];
    });
    // Delete a queued diagnostic only after native logging accepts it.
    rows.forEach(function(row, index) {
      writeSmsDiagnosticV37_(row[1], JSON.parse(row[9]));
      props.deleteProperty(keys[index]);
    });
    return keys.length;
  } finally { lock.releaseLock(); }
}

// Records a reply before Tasker attempts to send it. This makes a missing
// reply_sent callback visible instead of silently dropping the send.
function registerPendingSmsSend_(body, normalized, requestId) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends") || ss.insertSheet("sms_pending_sends");
  var headers = typeof getPendingSmsHeaders_ === "function"
    ? getPendingSmsHeaders_()
    : ["created_at", "status", "request_id", "message_id", "phone", "reply_text", "inbound_text", "last_alert_at"];
  ensurePendingSmsHeaders_(sheet, headers);

  var phone = String(body && body.phone || "").trim();
  var replyText = String(normalized && normalized.reply_text || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var rows = sheet.getLastRow() > 1 ? sheet.getRange(2, 1, sheet.getLastRow() - 1, headers.length).getValues() : [];

  // Retries of the same webhook must not create multiple pending records.
  for (var i = rows.length - 1; i >= 0; i--) {
    if (String(rows[i][2] || "") === requestId ||
        (messageId && String(rows[i][3] || "") === messageId && String(rows[i][1] || "") === "pending")) {
      return;
    }
  }

  var output = new Array(headers.length).fill("");
  output[0] = new Date();
  output[1] = "pending";
  output[2] = requestId;
  output[3] = messageId;
  output[4] = phone;
  output[5] = replyText;
  output[6] = String(body && body.message || "");
  sheet.appendRow(output);
}

function markPendingSmsSendComplete_(body) {
  return updatePendingSmsSendStatus_(body, "sent", "");
}

function markPendingSmsSendFailed_(body) {
  return updatePendingSmsSendStatus_(body, "failed", String(body && body.error || body && body.reason || ""));
}

function markPendingSmsSendManuallyResolved_(body) {
  if (typeof cancelPendingSmsForPhoneV10_ === "function") {
    return cancelPendingSmsForPhoneV10_(body && body.phone || "", "manual_sent");
  }
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: false, reason: "No pending-send ledger is available" };

  var headers = typeof getPendingSmsHeaders_ === "function" ? getPendingSmsHeaders_() : ["created_at", "status", "request_id", "message_id", "phone", "reply_text", "inbound_text", "last_alert_at"];
  ensurePendingSmsHeaders_(sheet, headers);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, headers.length).getValues();
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = normalizePendingSmsReply_(body && (body.pending_reply_text || body.reply_text || body.message) || "");

  for (var i = rows.length - 1; i >= 0; i--) {
    var status = String(rows[i][1] || "");
    if (["pending", "alerted", "queued", "claimed", "send_started"].indexOf(status) === -1) continue;
    if (normalizePhone_(rows[i][4]) !== phone || normalizePendingSmsReply_(rows[i][5]) !== replyText) continue;
    sheet.getRange(i + 2, 2).setValue("manual_sent");
    sheet.getRange(i + 2, 8).setValue(new Date());
    return { ok: true, pending_row: i + 2, status: "manual_sent" };
  }
  return { ok: false, reason: "No pending or alerted send matched the manual reply" };
}

function normalizePendingSmsReply_(value) {
  return normalizeWhitespace_(String(value || ""))
    .replace(/[\\u200B-\\u200D\\uFEFF]/g, "")
    .toLowerCase();
}

function pendingSmsReplyMatchesFormDecoded_(pendingValue, receiptValue) {
  var pendingReply = normalizePendingSmsReply_(pendingValue);
  var receiptReply = normalizePendingSmsReply_(receiptValue);
  if (pendingReply === receiptReply) return true;
  if (String(pendingValue || "").indexOf("+") === -1) return false;
  return normalizePendingSmsReply_(String(pendingValue || "").replace(/\+/g, " ")) === receiptReply;
}

function findPendingSmsRow_(rows, body) {
  var requestId = String(body && (body.request_id || body.sms_request_id) || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var phone = normalizePhone_(body && body.phone || "");
  var replyText = normalizePendingSmsReply_(body && body.reply_text || "");
  var leaseToken = String(body && body.lease_token || "").trim();

  function isReceiptableStatus_(row) {
    return ["pending", "alerted", "claimed", "send_started", "sent"].indexOf(String(row[1] || "")) !== -1;
  }

  function identifiersMatch_(row) {
    if (requestId && String(row[2] || "") !== requestId) return false;
    if (messageId && String(row[3] || "") !== messageId) return false;
    if (phone && normalizePhone_(row[4]) !== phone) return false;
    if (replyText && normalizePendingSmsReply_(row[5]) !== replyText) return false;
    if (leaseToken && String(row[10] || "") !== leaseToken) return false;
    return true;
  }

  if (requestId || messageId) {
    for (var i = rows.length - 1; i >= 0; i--) {
      if (!isReceiptableStatus_(rows[i])) continue;
      var hasRequestedId = (requestId && String(rows[i][2] || "") === requestId) ||
        (messageId && String(rows[i][3] || "") === messageId);
      if (!hasRequestedId) continue;
      if (identifiersMatch_(rows[i])) return i;

      // Form decoding can turn a literal plus in Tasker reply text into spaces.
      // Accept only that transform when all immutable identifiers match this row.
      if (requestId &&
          messageId &&
          phone &&
          replyText &&
          String(rows[i][2] || "") === requestId &&
          String(rows[i][3] || "") === messageId &&
          normalizePhone_(rows[i][4]) === phone &&
          (!leaseToken || String(rows[i][10] || "") === leaseToken) &&
          pendingSmsReplyMatchesFormDecoded_(rows[i][5], replyText)) {
        return i;
      }
      return -2;
    }
    return -1;
  }

  // Backward-compatible transition path for the currently installed Tasker
  // restore. It is exact on both destination and reply, never phone alone.
  if (phone && replyText) {
    for (var j = rows.length - 1; j >= 0; j--) {
      if (!isReceiptableStatus_(rows[j])) continue;
      if (normalizePhone_(rows[j][4]) === phone &&
          normalizePendingSmsReply_(rows[j][5]) === replyText) {
        return j;
      }
    }
  }

  return -1;
}

// A watchdog can mark a started send uncertain before its handset receipt
// arrives. Only the current, fully identified lease can resolve that state.
function findUncertainPendingSmsReceiptRow_(rows, body) {
  var requestId = String(body && (body.request_id || body.sms_request_id) || "").trim();
  var messageId = String(body && body.message_id || "").trim();
  var phone = normalizePhone_(body && body.phone || "");
  var leaseToken = String(body && body.lease_token || "").trim();
  if (!requestId || !messageId || phone.length !== 10 || !leaseToken) return -1;

  for (var i = rows.length - 1; i >= 0; i--) {
    var row = rows[i];
    if (String(row[1] || "") !== "uncertain" ||
        String(row[2] || "") !== requestId ||
        String(row[3] || "") !== messageId ||
        normalizePhone_(row[4]) !== phone ||
        String(row[10] || "") !== leaseToken ||
        !row[12] || !row[13] || row[14]) continue;
    var claimedAt = new Date(row[12]).getTime();
    var startedAt = new Date(row[13]).getTime();
    if (!isFinite(claimedAt) || !isFinite(startedAt) || startedAt < claimedAt) continue;
    var newerAttempt = rows.some(function(later, index) {
      return index > i &&
        (String(later[2] || "") === requestId || String(later[3] || "") === messageId);
    });
    if (!newerAttempt) return i;
  }
  return -1;
}

function validatePendingSmsSendReceipt_(body) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) {
    return { ok: false, reason: "No pending-send ledger is available" };
  }

  var headers = typeof getPendingSmsHeaders_ === "function" ? getPendingSmsHeaders_() : ["created_at", "status", "request_id", "message_id", "phone", "reply_text", "inbound_text", "last_alert_at"];
  ensurePendingSmsHeaders_(sheet, headers);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, headers.length).getValues();
  // Probes require a real started lease, including a late receipt after an uncertain outcome.
  for (var probeIndex = rows.length - 1; probeIndex >= 0; probeIndex--) {
    if (typeof isOwnerVideoProbeRowV20_ !== "function" || !isOwnerVideoProbeRowV20_(rows[probeIndex])) continue;
    if (String(body.request_id || body.sms_request_id || "") !== String(rows[probeIndex][2]) &&
        String(body.message_id || "") !== String(rows[probeIndex][3])) continue;
    return validateOwnerVideoProbeReceiptV20_(rows[probeIndex], body, probeIndex + 2);
  }
  var matchIndex = findPendingSmsRow_(rows, body);
  var correlationMode = "exact_text";
  if (matchIndex < 0) {
    var uncertainIndex = findUncertainPendingSmsReceiptRow_(rows, body);
    if (uncertainIndex >= 0) {
      matchIndex = uncertainIndex;
      correlationMode = "exact_uncertain_lease";
    }
  }
  if (matchIndex === -2 && typeof findPendingSmsRowByExactLeaseIdentityV10_ === "function") {
    var leaseMatch = findPendingSmsRowByExactLeaseIdentityV10_(
      body,
      ["claimed", "send_started", "sent"]
    );
    if (leaseMatch.ok) {
      matchIndex = leaseMatch.row - 2;
      correlationMode = "exact_lease_identity";
    }
  }
  if (matchIndex === -2) {
    return { ok: false, reason: "Receipt identifiers matched a pending send but phone or reply text did not" };
  }
  if (matchIndex < 0) {
    return { ok: false, reason: "Receipt did not match an exact pending phone/reply or correlated request/message ID" };
  }
  var sendMetadata = String(rows[matchIndex][6] || "");
  if (typeof isOwnerVideoProbeRowV20_ === "function" && isOwnerVideoProbeRowV20_(rows[matchIndex])) {
    return validateOwnerVideoProbeReceiptV20_(rows[matchIndex], body, matchIndex + 2);
  }
  var recordedSentAt = rows[matchIndex][14];
  return {
    ok: true,
    pending_row: matchIndex + 2,
    // A prior attempt can have written the status before its timestamp write
    // failed. Only acknowledge a replay as a duplicate after both are present.
    already_sent: String(rows[matchIndex][1] || "") === "sent" &&
      (headers.length < 15 || (!!recordedSentAt && isFinite(new Date(recordedSentAt).getTime()))),
    canonical_phone: normalizePhone_(rows[matchIndex][4]),
    canonical_reply_text: String(rows[matchIndex][5] || ""),
    send_kind: sendMetadata.indexOf("__initial_outreach__:") === 0
      ? "initial_outreach"
      : sendMetadata.indexOf("__scheduled_followup__:") === 0
      ? "scheduled_followup"
      : sendMetadata.indexOf("__crm_followup__:") === 0
      ? "crm_followup"
      : "bot_reply",
    crm_row: Number(rows[matchIndex][17] || 0),
    send_metadata: sendMetadata,
    correlation_mode: correlationMode
  };
}

function updatePendingSmsSendStatus_(body, status, note) {
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return { ok: false, reason: "No pending-send ledger is available" };

  var headers = typeof getPendingSmsHeaders_ === "function" ? getPendingSmsHeaders_() : ["created_at", "status", "request_id", "message_id", "phone", "reply_text", "inbound_text", "last_alert_at"];
  ensurePendingSmsHeaders_(sheet, headers);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, headers.length).getValues();
  var matchIndex = findPendingSmsRow_(rows, body);
  if (matchIndex < 0 && status === "sent") {
    matchIndex = findUncertainPendingSmsReceiptRow_(rows, body);
  }

  if (matchIndex >= 0) {
    var matchRow = matchIndex + 2;
    sheet.getRange(matchRow, 2).setValue(status);
    if (status === "sent" && headers.length >= 15) {
      // A successful handset receipt is terminal proof. Do not leave a stale
      // retry or claim warning attached to an outbox row that is now sent.
      if (headers.length >= 16) sheet.getRange(matchRow, 16).setValue("");
      sheet.getRange(matchRow, 8).setValue(note || new Date());
      sheet.getRange(matchRow, 15).setValue(new Date());
    } else {
      sheet.getRange(matchRow, 8).setValue(note || new Date());
    }
    return { ok: true, pending_row: matchRow, status: status };
  }
  return { ok: false, reason: matchIndex === -2 ? "Pending-send identifiers conflict with phone or reply text" : "No exact pending-send match" };
}
function ensurePendingSmsHeaders_(sheet, headers) {
  if (sheet.getLastRow() === 0) {
    sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
    return;
  }

  var existing = sheet.getRange(1, 1, 1, headers.length).getValues()[0];
  if (existing.join("|") !== headers.join("|")) {
    sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
  }
}

// Install this as a time-driven trigger once. It alerts only once per missed
// callback, so a transient Tasker delay cannot create an email storm.
function smsPendingSendWatchdog_() {
  if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) return { ok: true, maintenance: true };
  var ss = getSmsSpreadsheet_();
  var sheet = ss.getSheetByName("sms_pending_sends");
  if (!sheet || sheet.getLastRow() < 2) return;

  var headers = typeof getPendingSmsHeaders_ === "function" ? getPendingSmsHeaders_() : ["created_at", "status", "request_id", "message_id", "phone", "reply_text", "inbound_text", "last_alert_at"];
  ensurePendingSmsHeaders_(sheet, headers);
  var rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, headers.length).getValues();
  var now = Date.now();

  rows.forEach(function(row, index) {
    if (typeof isOwnerVideoProbeRowV20_ === "function" && isOwnerVideoProbeRowV20_(row)) return;
    if (String(row[1] || "") !== "pending") return;
    var created = new Date(row[0]).getTime();
    if (!created || now - created < 10 * 60 * 1000) return;

    var phone = String(row[4] || "");
    var history = [];
    try {
      var data = getSheetData_(getSheet_());
      var match = data.find(function(item) { return normalizePhone_(item.obj[HEADERS.phone]) === normalizePhone_(phone); });
      if (match) history = getHistoryArray_(match.obj[HEADERS.history_json]);
    } catch (_) {}

    try {
      sendHandoffEmail_({
        handoff_type: "SMS SEND NOT CONFIRMED",
        phone: phone,
        last_message: row[5] || "",
        history: history
      });
      sheet.getRange(index + 2, 2).setValue("alerted");
      sheet.getRange(index + 2, 8).setValue(new Date());
    } catch (err) {
      sheet.getRange(index + 2, 8).setValue(String(err));
    }
  });
}

function installSmsPendingSendWatchdogTrigger_() {
  var triggers = ScriptApp.getProjectTriggers();
  var exists = triggers.some(function(trigger) {
    return trigger.getHandlerFunction() === "smsPendingSendWatchdog_";
  });
  if (!exists) {
    ScriptApp.newTrigger("smsPendingSendWatchdog_").timeBased().everyMinutes(5).create();
  }
  return { ok: true, installed: true };
}
