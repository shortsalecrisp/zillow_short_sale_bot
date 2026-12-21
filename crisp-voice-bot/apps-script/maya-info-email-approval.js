// Loaded by the deployed Apps Script project, not by the Render runtime.
const MAYA_INFO_ACTION_ = "request_maya_info_email_approval_v1";
const MAYA_INFO_REVIEW_ = "review_maya_info_email_v1";
const MAYA_INFO_CONFIRM_ = "confirm_maya_info_email_v1";
const MAYA_INFO_ID_ = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
const MAYA_INFO_WORKBOOK_ = "12UzsoQCo4W0WB_lNl3BjKpQ_wXNhEH7xegkFRVu2M70";
const MAYA_INFO_RELEASE_START_AT_ = "";

function routeMayaInfoPost_(event, payload, action) {
  const params = event && event.parameter ? event.parameter : {};
  if (params.action === MAYA_INFO_CONFIRM_) {
    try {
      return confirmMayaInfoApproval_(String(params.id || ""));
    } catch (_) {
      return htmlOutput_({ ok: false, message: "Approval could not be confirmed. Do not resend without reconciling." });
    }
  }
  if (action !== MAYA_INFO_ACTION_) return null;
  try {
    validateVoiceBotQueueRefillPayload_(payload);
  } catch (_) {
    try {
      validateToken_(payload.token);
    } catch (_) {
      return jsonOutput_({ ok: false, code: "unauthorized" });
    }
  }
  try {
    if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) {
      return jsonOutput_({ ok: false, code: "approval_service_error" });
    }
    return jsonOutput_(requestMayaInfoApproval_(payload));
  } catch (_) {
    return jsonOutput_({ ok: false, code: "approval_service_error" });
  }
}

function withMayaInfoLock_(fn) {
  const lock = LockService.getScriptLock();
  if (!lock.tryLock(5000)) return { ok: false, code: "busy" };
  try {
    return fn(PropertiesService.getScriptProperties());
  } finally {
    lock.releaseLock();
  }
}

function mayaInfoRequestKey_(conversationId) {
  return "MAYA_INFO_REQUEST_V1_" + Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, conversationId)
    .map(byte => ((byte + 256) % 256).toString(16).padStart(2, "0")).join("");
}

function mayaInfoOwner_(props) {
  return props.getProperty("INFO_EMAIL_APPROVAL_TO") || props.getProperty("HANDOFF_EMAIL") || "yoni.kutler@ygkutler.com";
}

function mayaInfoWebAppUrl_(value) {
  const url = String(value || "");
  if (!/^https:\/\/script\.google\.com\/macros\/s\/[A-Za-z0-9_-]+\/exec$/.test(url)) {
    throw new Error("Maya approval web app URL unavailable");
  }
  return url;
}

function readMayaInfoListing_(row, phone, email) {
  const sheet = SpreadsheetApp.openById(MAYA_INFO_WORKBOOK_).getSheetByName("ShortSaleLeads");
  if (!sheet || row > sheet.getLastRow()) return null;
  const width = sheet.getLastColumn();
  const [headers] = sheet.getRange(1, 1, 1, width).getValues();
  const [values] = sheet.getRange(row, 1, 1, width).getValues();
  const obj = Object.fromEntries(headers.map((header, i) => [header, values[i]]));
  const override = String(obj[HEADERS.human_override] || "").trim().toLowerCase();
  const prefs = [obj[HEADERS.response_status], obj[HEADERS.last_inbound_text]].join(" ");
  if (normalizePhone_(obj[HEADERS.phone]) !== phone || ["1", "yes", "true"].includes(override) ||
      String(obj[HEADERS.mailshake_status] || "").trim().toUpperCase() === "R" ||
      /\b(?:opt[ -]?out|do not contact|do not email|don't email|unsubscribe|no email)\b/i.test(prefs)) return null;
  return {
    to: normalizeEmailAddress_(email || obj[HEADERS.email]),
    phone,
    first_name: getCanonicalFirstName_(obj),
    agent_name: obj[HEADERS.agent_name] || "",
    last_name: obj[HEADERS.last_name] || "",
    listing_address: obj[HEADERS.listing_address] || "",
    city: obj[HEADERS.city] || "",
    state: obj[HEADERS.state] || "",
    zip: obj[HEADERS.zip] || "",
  };
}

function mayaInfoResult_(saved) {
  if (saved.failureAlertClaimed && saved.state !== "sent") return { ok: false, code: "terminal" };
  if (!["pending", "sending", "sent", "send_uncertain"].includes(saved.state)) {
    return { ok: false, code: saved.state === "terminal" ? "terminal" : "notification_uncertain" };
  }
  if (saved.state !== "pending" && saved.state !== "sent") return { ok: false, code: "send_uncertain" };
  return { ok: true, approval_id: saved.id, approval_state: saved.state, conversation_id: saved.conversationId,
    row: saved.row, agent_email: saved.to };
}

function mayaInfoTerminal_(props, key, saved, conversationId, row, code) {
  if (saved && saved.failureAlertClaimed) return { ok: false, code };
  const terminal = Object.assign({}, saved, { conversationId, row, state: saved ? saved.state : "terminal", failureAlertClaimed: true });
  delete terminal.prepared;
  // Claim before mail; an interrupted or ambiguous notification is not resent.
  props.setProperty(key, JSON.stringify(terminal));
  try {
    MailApp.sendEmail({
      to: mayaInfoOwner_(props),
      subject: "ACTION REQUIRED - INFORMATION EMAIL APPROVAL FAILED - Row " + row,
      body: "Review Maya's information request in ShortSaleLeads row " + row + ".\n"
        + "Conversation: " + conversationId + "\nStatus: " + code
        + "\nCheck whether an approval or message already exists before taking any action.",
    });
  } catch (_) {
    console.error("Maya info terminal alert acceptance unconfirmed");
  }
  return { ok: false, code };
}

function requestMayaInfoApproval_(payload) {
  const conversationId = String(payload.conversation_id || "").trim();
  const row = Number(payload.row);
  const phone = normalizePhone_(payload.phone);
  const props = PropertiesService.getScriptProperties();
  const cutover = Date.parse(props.getProperty("MAYA_INFO_APPROVAL_START_AT") ?? MAYA_INFO_RELEASE_START_AT_);
  const started = payload.provider_started_at_unix;
  if (!Number.isFinite(cutover) || !Number.isSafeInteger(started) ||
      started < Math.ceil(cutover / 1000) || started > Math.floor(Date.now() / 1000)) {
    return { ok: false, code: "outside_approval_boundary" };
  }
  if (!/^conv_[a-z0-9]{1,80}$/i.test(conversationId) || !Number.isSafeInteger(row) || row < 2 || !/^\d{10}$/.test(phone) ||
      !isValidEmailAddress_(normalizeEmailAddress_(payload.email))) {
    return { ok: false, code: "invalid_identity" };
  }
  const key = mayaInfoRequestKey_(conversationId);
  return withMayaInfoLock_(props => {
    const raw = props.getProperty(key);
    const saved = raw ? JSON.parse(raw) : null;
    if (saved) {
      if (saved.conversationId !== conversationId || saved.row !== row || (saved.phone && saved.phone !== phone)) {
        return { ok: false, code: "identity_conflict" };
      }
      if (payload.email && saved.to && normalizeEmailAddress_(payload.email) !== saved.to) {
        return mayaInfoTerminal_(props, key, saved, conversationId, row, "recipient_changed");
      }
      const receipt = mayaInfoResult_(saved);
      return receipt.ok ? receipt : mayaInfoTerminal_(props, key, saved, conversationId, row, receipt.code);
    }
    let claim;
    try {
      const data = readMayaInfoListing_(row, phone, payload.email);
      if (!data || !isValidEmailAddress_(data.to) || !data.listing_address) {
        return mayaInfoTerminal_(props, key, null, conversationId, row, "listing_or_recipient_unverified");
      }
      const id = Utilities.getUuid();
      const address = getStreetNameForInfoEmail_(data.listing_address);
      const prepared = {
        to: data.to,
        subject: buildAgentInfoEmailSubject_(data),
        body: buildAgentInfoEmailBody_(data),
      };
      const webAppUrl = mayaInfoWebAppUrl_(payload.approval_webapp_url);
      const link = webAppUrl + "?action=" + MAYA_INFO_REVIEW_ + "&id=" + encodeURIComponent(id);
      const ownerMail = {
        to: mayaInfoOwner_(props),
        subject: "APPROVE INFO EMAIL - " + getHandoffDisplayName_(data) + " - " + address,
        body: "Review and approve this requested information email:\n" + link
          + "\n\nRow: " + row + "\nTo: " + prepared.to + "\nSubject: " + prepared.subject
          + "\n\n" + prepared.body + "\n\nConversation: " + conversationId
          + "\nPlayback: " + String(payload.playback_url || "").slice(0, 400)
          + "\nSummary: " + String(payload.conversation_summary || "").slice(0, 2000)
          + "\n\nFinal transcript:\n" + String(payload.conversation_transcript || "").slice(0, 12000),
      };
      claim = { id, conversationId, row, phone, to: prepared.to, prepared, webAppUrl, state: "notifying",
        expiresAt: Date.now() + 7 * 86400000 };
      props.setProperties({ [key]: JSON.stringify(claim), ["MAYA_INFO_APPROVAL_V1_" + id]: key }, false);
      MailApp.sendEmail(ownerMail);
      claim.state = "pending";
      props.setProperty(key, JSON.stringify(claim));
      return mayaInfoResult_(claim);
    } catch (err) {
      console.error("Maya info approval failed at " + (claim ? "owner_notification" : "prepare"));
      // Re-read in case the claim write succeeded but its acknowledgment failed.
      const committed = props.getProperty(key);
      return mayaInfoTerminal_(props, key, committed ? JSON.parse(committed) : null,
        conversationId, row, claim ? "notification_uncertain" : "prepare_failed");
    }
  });
}

function lookupMayaInfoApproval_(props, id) {
  if (!MAYA_INFO_ID_.test(id)) return null;
  const key = props.getProperty("MAYA_INFO_APPROVAL_V1_" + id);
  const raw = key && props.getProperty(key);
  const saved = raw && JSON.parse(raw);
  return saved && saved.id === id ? { key, saved } : null;
}

function reviewMayaInfoApproval_(id) {
  const record = lookupMayaInfoApproval_(PropertiesService.getScriptProperties(), id);
  if (!record || record.saved.state !== "pending" || record.saved.failureAlertClaimed || Date.now() >= record.saved.expiresAt) {
    return htmlOutput_({ ok: false, message: "This approval is no longer pending." });
  }
  const draft = record.saved.prepared;
  return HtmlService.createHtmlOutput(
    "<!doctype html><meta name=\"viewport\" content=\"width=device-width\"><meta name=\"referrer\" content=\"no-referrer\"><h2>Approve information email</h2><p>"
    + escapeHtmlForApprovalPage_(draft.to) + "</p><p>" + escapeHtmlForApprovalPage_(draft.subject) + "</p><pre>"
    + escapeHtmlForApprovalPage_(draft.body) + "</pre><form method=\"post\" target=\"_top\" action=\""
    + escapeHtmlForApprovalPage_(mayaInfoWebAppUrl_(record.saved.webAppUrl)) + "\"><input type=\"hidden\" name=\"action\" value=\""
    + MAYA_INFO_CONFIRM_ + "\"><input type=\"hidden\" name=\"id\" value=\""
    + escapeHtmlForApprovalPage_(id) + "\"><button type=\"submit\">Approve and send</button></form>"
  );
}

function confirmMayaInfoApproval_(id) {
  if (typeof smsMigrationActiveV1_ === "function" && smsMigrationActiveV1_()) {
    return htmlOutput_({ ok: false, message: "Approval is unavailable during workbook maintenance." });
  }
  const result = withMayaInfoLock_(props => {
    const record = lookupMayaInfoApproval_(props, id);
    if (!record) return { ok: false, message: "Invalid approval link." };
    const { key, saved } = record;
    if (saved.state === "sent") return { ok: true, message: "This approval was already completed." };
    if (saved.state !== "pending" || saved.failureAlertClaimed) {
      return { ok: false, message: "This approval is not available. Reconcile before retrying." };
    }
    if (Date.now() >= saved.expiresAt) {
      delete saved.prepared;
      saved.state = "terminal";
      props.setProperty(key, JSON.stringify(saved));
      return { ok: false, message: "This approval expired without sending." };
    }
    let listing;
    try {
      listing = readMayaInfoListing_(saved.row, saved.phone, saved.to);
    } catch (_) {
      mayaInfoTerminal_(props, key, saved, saved.conversationId, saved.row, "listing_unavailable");
      return { ok: false, message: "The listing could not be verified; the email was not sent." };
    }
    if (!listing || buildAgentInfoEmailSubject_(listing) !== saved.prepared.subject ||
        buildAgentInfoEmailBody_(listing) !== saved.prepared.body) {
      mayaInfoTerminal_(props, key, saved, saved.conversationId, saved.row, "listing_changed");
      return { ok: false, message: "The listing changed; the email was not sent." };
    }
    saved.state = "sending";
    props.setProperty(key, JSON.stringify(saved));
    try {
      const result = sendAgentInfoEmailViaBackend_(saved.prepared);
      if (result.ok !== true || !Array.isArray(result.accepted) ||
          !result.accepted.map(normalizeEmailAddress_).includes(saved.to) || (result.rejected || []).length) {
        throw new Error("Recipient acceptance not confirmed");
      }
      const sent = Object.assign({}, saved, { state: "sent", messageId: result.messageId || "" });
      delete sent.prepared;
      props.setProperty(key, JSON.stringify(sent));
      return { ok: true, message: "Info email sent." };
    } catch (_) {
      saved.state = "send_uncertain";
      mayaInfoTerminal_(props, key, saved, saved.conversationId, saved.row, "send_uncertain");
      return { ok: false, message: "Delivery could not be confirmed. Do not resend without reconciling." };
    }
  });
  return htmlOutput_(result.code === "busy" ? { ok: false, message: "Approval in progress. Check again shortly." } : result);
}
