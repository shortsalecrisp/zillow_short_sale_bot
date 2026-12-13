import { getAutomaticVoiceRetryTrial, getVoiceRetryTrial } from "./voiceRetryTrial";
import { readWithSheetsQuota } from "./sheetsReadQuota";
import type { sheets_v4 } from "googleapis";
import { config } from "./config";
import { getGoogleSheetsClient } from "./googleSheets";
import { logger } from "./logger";
import { VOICE_OVERDUE_FALLBACK_MARKER } from "./voiceOverdueFallback";
import { finalUnansweredPreservationReason, isFinalUnansweredVoiceResult } from "./voiceFinalUnanswered";
import { voiceOutcomeRecoveryBlockReason, voiceReconciliationStateHash, type VoiceOutcomeRecoveryProof } from "./voiceOutcomeRecovery";
import { getInboundQuietGate } from "./voiceSafety";
import { ACCEPTED_ZERO_DURATION_REVIEW, fetchVoiceTerminalReceipt, verifyVoiceTerminalReceipt, verifyUnresolvedIvrFirstAttemptReceipt, type VoiceTerminalReceiptProof } from "./voiceTerminalReceipt";
import { reviewedDispositionState, verifyReviewedDisposition, type ReviewedVoiceDisposition } from "./voiceReviewedDisposition";
import {
  appendVoiceNotesValue,
  cellRange,
  columnToLetter,
  getNextVoiceBotFollowupAttemptWindowStart,
  getVoiceBotAgentTimeZone,
  isRetryableVoiceBotResult,
  parseVoiceBotDate,
  VOICE_BOT_COL_CALL_1_RESULT,
  VOICE_BOT_COL_CALL_1_SENT,
  VOICE_BOT_COL_CALL_2_RESULT,
  VOICE_BOT_COL_CALL_2_SENT,
  VOICE_BOT_COL_CALL_ELIGIBLE,
  VOICE_BOT_COL_CALL_SCHEDULED_FOR,
  VOICE_BOT_COL_CALL_TIME_BUCKET,
  VOICE_BOT_COL_CALLBACK_REQUESTED,
  VOICE_BOT_COL_CALLBACK_TIME,
  VOICE_BOT_COL_LEAD_STATUS_CODE,
  VOICE_BOT_COL_LIVE_TRANSFER_COMPLETED,
  VOICE_BOT_COL_LIVE_TRANSFER_REQUESTED,
  VOICE_BOT_COL_RESPONSE_STATUS,
  VOICE_BOT_COL_PHONE,
  VOICE_BOT_COL_VM_LEFT,
  VOICE_BOT_COL_VOICE_NOTES,
  VOICE_BOT_PROVIDER_QUOTA_RETRY_DELAY_MINUTES,
} from "./voiceSheet";

export type VoiceLeadRowUpdates = {
  voiceReviewedDisposition?: ReviewedVoiceDisposition;
  voiceReviewedFirstReceipt?: string;
  voiceReviewedSecondReceipt?: string;
  voiceReceiptOnly?: boolean;
  voiceTerminalReceipt?: VoiceTerminalReceiptProof;
  voiceExpectedStateHash?: string;
  voiceOutcomeRecoveryProof?: VoiceOutcomeRecoveryProof;
  responseStatus?: string;
  leadStatusCode?: string;
  voiceCall1Sent?: string;
  voiceCall1Result?: string;
  callResult?: string;
  callAttemptNumber?: number;
  callScheduledFor?: string;
  callbackRequested?: string | boolean;
  callbackTime?: string;
  liveTransferRequested?: string;
  liveTransferCompleted?: string;
  vmLeft?: string;
  voiceNotes?: string;
  providerQuotaExceeded?: boolean;
  providerD17Failure?: boolean;
  providerLlmFailure?: boolean;
};

type SheetCellWrite = {
  columnNumber: number;
  field: string;
  value: string;
};

const pendingRowUpdates = new Map<number, Promise<void>>();

function normalizeCallbackRequested(value: string | boolean | undefined): string | undefined {
  if (value === undefined) {
    return undefined;
  }

  if (typeof value === "boolean") {
    return value ? "yes" : "";
  }

  const normalized = value.trim().toLowerCase();
  return ["1", "true", "y", "yes"].includes(normalized) ? "yes" : "";
}

function normalizeCallAttemptNumber(value: unknown): 1 | 2 {
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed > 1 ? 2 : 1;
}

function addWrite(
  writes: SheetCellWrite[],
  columnNumber: number,
  field: string,
  value: string | undefined | null,
): void {
  if (value === undefined || value === null) {
    return;
  }

  writes.push({ columnNumber, field, value });
}

function clearWrite(writes: SheetCellWrite[], columnNumber: number, field: string): void {
  writes.push({ columnNumber, field, value: "" });
}

async function readVoiceLeadRow(sheets: sheets_v4.Sheets, rowNumber: number): Promise<unknown[]> {
  const response = await readWithSheetsQuota(() => sheets.spreadsheets.values.get({
    spreadsheetId: config.googleSheets.sheetId,
    range: `'${config.googleSheets.tabName.replace(/'/g, "''")}'!A${rowNumber}:AS${rowNumber}`,
    valueRenderOption: "UNFORMATTED_VALUE",
  }));

  return response.data.values?.[0] ?? [];
}

function appendVoiceNotesWrite(writes: SheetCellWrite[], rowValues: unknown[], voiceNotes: string | undefined): void {
  if (voiceNotes === undefined || voiceNotes === null) {
    return;
  }

  writes.push({
    columnNumber: VOICE_BOT_COL_VOICE_NOTES,
    field: "voiceNotes_appended",
    value: appendVoiceNotesValue(rowValues[VOICE_BOT_COL_VOICE_NOTES - 1], voiceNotes),
  });
}

function addSchedulingWrites(
  writes: SheetCellWrite[],
  rowValues: unknown[],
  updates: VoiceLeadRowUpdates,
  callAttemptNumber: 1 | 2,
  now: Date,
): void {
  const callResult = updates.callResult?.trim() ?? "";
  const leadStatusCode = updates.leadStatusCode?.trim() ?? "";

  if (!callResult && !leadStatusCode) {
    return;
  }

  const retryableFirstAttempt = callAttemptNumber === 1 && isRetryableVoiceBotResult(callResult);

  if (retryableFirstAttempt) {
    const firstAttemptSentAt = parseVoiceBotDate(rowValues[VOICE_BOT_COL_CALL_1_SENT - 1]) ?? now;
    const timeZone = getVoiceBotAgentTimeZone(rowValues);
    if (!timeZone) {
      clearWrite(writes, VOICE_BOT_COL_CALL_ELIGIBLE, "call_eligible");
      clearWrite(writes, VOICE_BOT_COL_CALL_SCHEDULED_FOR, "call_scheduled_for");
      addWrite(writes, VOICE_BOT_COL_CALL_TIME_BUCKET, "call_time_bucket", "listing_timezone_review_required");
      return;
    }
    const trial = getVoiceRetryTrial(firstAttemptSentAt, timeZone, rowValues[VOICE_BOT_COL_PHONE - 1], callResult);
    const nextAttemptAt = trial?.dueAt ?? getNextVoiceBotFollowupAttemptWindowStart(
      firstAttemptSentAt, timeZone, callResult === "call_start_failed" ? 1 : 0,
    ).toISOString();

    // Protected dispositions are checked above; only the blank retry lane is released.
    clearWrite(writes, VOICE_BOT_COL_LEAD_STATUS_CODE, "leadStatusCode_retry_cleared");
    addWrite(writes, VOICE_BOT_COL_CALL_SCHEDULED_FOR, "call_scheduled_for", nextAttemptAt);
    addWrite(writes, VOICE_BOT_COL_CALL_ELIGIBLE, "call_eligible", "yes");
    addWrite(writes, VOICE_BOT_COL_CALL_TIME_BUCKET, "call_time_bucket", "voice_call_2_due");
    return;
  }

  if (callResult || leadStatusCode) {
    clearWrite(writes, VOICE_BOT_COL_CALL_ELIGIBLE, "call_eligible");
    clearWrite(writes, VOICE_BOT_COL_CALL_TIME_BUCKET, "call_time_bucket");
    clearWrite(writes, VOICE_BOT_COL_CALL_SCHEDULED_FOR, "call_scheduled_for");
  }
}

export function buildVoiceLeadRowWrites(
  rowValues: unknown[],
  updates: VoiceLeadRowUpdates,
  now: Date,
  terminalReceiptVerified = false,
  verifiedDisposition?: ReviewedVoiceDisposition,
): SheetCellWrite[] {
  const writes: SheetCellWrite[] = [];
  if (updates.voiceReviewedDisposition || verifiedDisposition) {
    if (!verifiedDisposition || !terminalReceiptVerified || !updates.voiceTerminalReceipt ||
        updates.voiceReceiptOnly || (updates.voiceReviewedDisposition && !updates.voiceExpectedStateHash)) {
      throw new Error("Reviewed disposition requires independently verified terminal proof and fresh state");
    }
    if (updates.voiceExpectedStateHash && voiceReconciliationStateHash(rowValues) !== updates.voiceExpectedStateHash) {
      throw new Error("Voice reconciliation held: owning state changed");
    }
    const target = reviewedDispositionState(rowValues, Number(updates.callAttemptNumber), verifiedDisposition);
    if (updates.callResult !== target.callResult || updates.leadStatusCode !== target.leadStatusCode) {
      throw new Error("Reviewed disposition payload does not match independently verified target");
    }
    if (verifiedDisposition === "verified_historical_gatekeeper") {
      if (!updates.voiceReviewedSecondReceipt) throw new Error("Historical gatekeeper reconciliation requires both exact receipts");
      addWrite(writes, VOICE_BOT_COL_CALL_1_RESULT, "callResult", target.callResult);
      const existingNotes = String(rowValues[VOICE_BOT_COL_VOICE_NOTES - 1] ?? "");
      const notes = appendVoiceNotesValue(existingNotes, `${updates.voiceNotes ?? ""}\nCODEX_VOICE_CLASSIFICATION_RECONCILED_V1 ${JSON.stringify({
        conversationId: updates.voiceTerminalReceipt.conversationId, secondConversationId: updates.voiceReviewedSecondReceipt,
        callAttemptNumber: 1, reason: verifiedDisposition, previousResult: rowValues[33], callResult: target.callResult,
        preservedK: rowValues[10], preservedSecondResult: rowValues[40], recordedAt: now.toISOString(),
      })}`);
      if (!notes.startsWith(existingNotes)) {
        throw new Error("Historical gatekeeper reconciliation held: compact audit required to preserve existing notes");
      }
      addWrite(writes, VOICE_BOT_COL_VOICE_NOTES, "voiceNotes_appended", notes);
      return writes;
    }
    addWrite(writes, updates.callAttemptNumber === 2 ? VOICE_BOT_COL_CALL_2_RESULT : VOICE_BOT_COL_CALL_1_RESULT, "callResult", target.callResult);
    addWrite(writes, VOICE_BOT_COL_RESPONSE_STATUS, "responseStatus", updates.responseStatus);
    addWrite(writes, VOICE_BOT_COL_LEAD_STATUS_CODE, "leadStatusCode", target.leadStatusCode);
    if (verifiedDisposition === "verified_completed_transfer") {
      addWrite(writes, VOICE_BOT_COL_LIVE_TRANSFER_REQUESTED, "liveTransferRequested", "yes");
      addWrite(writes, VOICE_BOT_COL_LIVE_TRANSFER_COMPLETED, "liveTransferCompleted", "yes");
    }
    for (const column of [VOICE_BOT_COL_CALL_ELIGIBLE, VOICE_BOT_COL_CALL_TIME_BUCKET, VOICE_BOT_COL_CALL_SCHEDULED_FOR]) clearWrite(writes, column, "reviewed_cold_cadence_closed");
    appendVoiceNotesWrite(writes, rowValues, `${updates.voiceNotes ?? ""}\nCODEX_VOICE_CLASSIFICATION_RECONCILED_V1 ${JSON.stringify({
      conversationId: updates.voiceTerminalReceipt.conversationId, callAttemptNumber: updates.callAttemptNumber,
      reason: verifiedDisposition, previousResult: rowValues[updates.callAttemptNumber === 2 ? 40 : 33], previousK: rowValues[10] ?? "",
      callResult: target.callResult, K: target.leadStatusCode, recordedAt: now.toISOString(),
    })}`);
    return writes;
  }
  const ivrReconciliation = updates.voiceOutcomeRecoveryProof?.reconciliationReason === "verified_unresolved_ivr_first_attempt";
  if (ivrReconciliation && (!terminalReceiptVerified || !updates.voiceTerminalReceipt || !updates.voiceExpectedStateHash ||
      updates.voiceReceiptOnly || updates.voiceOutcomeRecoveryProof?.expectedLeadStatusCode !== "N" ||
      updates.callAttemptNumber !== 1 || updates.callResult !== "agent_not_available" || updates.leadStatusCode !== "")) {
    throw new Error("IVR reconciliation requires exact verified first-attempt proof and fresh owning state");
  }
  if (updates.voiceExpectedStateHash && voiceReconciliationStateHash(rowValues) !== updates.voiceExpectedStateHash) {
    throw new Error("Voice reconciliation held: owning state changed");
  }
  const protectedReason = finalUnansweredPreservationReason(rowValues);
  const acceptedDisconnect = updates.callResult === ACCEPTED_ZERO_DURATION_REVIEW;
  if (acceptedDisconnect && (!updates.voiceReceiptOnly || !terminalReceiptVerified)) {
    throw new Error("Accepted zero-duration review requires receipt-only verified proof");
  }
  if (updates.voiceReceiptOnly && !updates.voiceTerminalReceipt) throw new Error("Receipt-only recovery requires terminal proof");
  if (!ivrReconciliation && updates.voiceTerminalReceipt && (updates.voiceReceiptOnly || (protectedReason && protectedReason !== "missing_first_attempt_history"))) {
    const id = updates.voiceTerminalReceipt.conversationId;
    if (!terminalReceiptVerified || !updates.callResult || !updates.voiceNotes?.includes(id)) {
      throw new Error("Protected terminal receipt has not been verified");
    }
    const resultColumn = updates.callAttemptNumber === 2 ? VOICE_BOT_COL_CALL_2_RESULT : VOICE_BOT_COL_CALL_1_RESULT;
    const oldResult = String(rowValues[resultColumn - 1] ?? "").trim();
    if (!oldResult || oldResult === "call_start_reconciled" ||
        (acceptedDisconnect && oldResult === "call_start_receipt_missing")) {
      addWrite(writes, resultColumn, "callResult", updates.callResult);
      if (acceptedDisconnect && !protectedReason && !String(rowValues[9] ?? "").trim()) {
        addWrite(writes, VOICE_BOT_COL_RESPONSE_STATUS, "responseStatus",
          "Provider accepted call but disconnected at zero seconds; no automatic retry");
      }
    }
    // Retire only this completed cold lane, never an agreed callback schedule.
    if (String(rowValues[30] ?? "") === `voice_call_${updates.callAttemptNumber}_due` &&
        !String(rowValues[38] ?? "").trim() && ["", "no", "false", "0"].includes(String(rowValues[37] ?? "").trim().toLowerCase())) {
      clearWrite(writes, VOICE_BOT_COL_CALL_ELIGIBLE, "call_eligible");
      clearWrite(writes, VOICE_BOT_COL_CALL_TIME_BUCKET, "call_time_bucket");
      clearWrite(writes, VOICE_BOT_COL_CALL_SCHEDULED_FOR, "call_scheduled_for");
    }
    const marker = `CODEX_VOICE_TERMINAL_RECEIPT_V1 ${JSON.stringify({ conversationId: id,
      callAttemptNumber: updates.callAttemptNumber, observedResult: updates.callResult,
      protectedReason, preservedLeadStatus: rowValues[10] ?? "", recordedAt: now.toISOString() })}`;
    const existing = String(rowValues[41] ?? "");
    const notes = existing.includes(`CODEX_VOICE_TERMINAL_RECEIPT_V1 {"conversationId":"${id}"`)
      ? existing : appendVoiceNotesValue(existing, `${updates.voiceNotes}\n${marker}`);
    addWrite(writes, VOICE_BOT_COL_VOICE_NOTES, "voiceTerminalReceipt_verified", notes);
    return writes;
  }
  if (updates.voiceOutcomeRecoveryProof) {
    if (updates.voiceOutcomeRecoveryProof.expectedLeadStatusCode && updates.callResult !== "answered_not_interested" && !ivrReconciliation) {
      throw new Error("A prior generic N may only be reconciled to a verified decline");
    }
    const reason = voiceOutcomeRecoveryBlockReason(rowValues, updates.voiceOutcomeRecoveryProof);
    if (reason) throw new Error(`Voice outcome recovery held: ${reason}`);
  }
  const callAttemptNumber = normalizeCallAttemptNumber(updates.callAttemptNumber);
  const callSentColumn = callAttemptNumber === 2 ? VOICE_BOT_COL_CALL_2_SENT : VOICE_BOT_COL_CALL_1_SENT;
  const callResultColumn = callAttemptNumber === 2 ? VOICE_BOT_COL_CALL_2_RESULT : VOICE_BOT_COL_CALL_1_RESULT;
  const providerQuotaExceeded = updates.providerQuotaExceeded || updates.callResult === "provider_quota_exceeded";
  const providerD17Failure = updates.providerD17Failure || updates.callResult === "provider_d17_failure";
  const providerLlmFailure = updates.providerLlmFailure || updates.callResult === "provider_llm_failure";

  if (isFinalUnansweredVoiceResult(updates.callResult, updates.callAttemptNumber)) {
    const reason = finalUnansweredPreservationReason(rowValues);
    if (reason) {
      appendVoiceNotesWrite(writes, rowValues,
        "Final unanswered Mailshake closeout preserved existing state: " + reason + "." + (updates.voiceNotes ? " " + updates.voiceNotes : ""));
      return writes;
    }
    updates = { ...updates, leadStatusCode: "N" };
  }

  const existingResults = [VOICE_BOT_COL_CALL_1_RESULT, VOICE_BOT_COL_CALL_2_RESULT]
    .map((column) => String(rowValues[column - 1] ?? "").trim().toLowerCase());
  const protectedContactOutcome = String(rowValues[VOICE_BOT_COL_VOICE_NOTES - 1] ?? "").includes(VOICE_OVERDUE_FALLBACK_MARKER) || existingResults.some((result) =>
    ["do_not_call", "call_end_requested", "call_ended_by_request", "contact_request_review", "interested_followup_review"].includes(result));
  const wouldReplaceDoNotCall = existingResults.includes("do_not_call") && updates.callResult !== "do_not_call";
  if (wouldReplaceDoNotCall || (protectedContactOutcome && (isRetryableVoiceBotResult(updates.callResult) ||
    providerQuotaExceeded || providerD17Failure || providerLlmFailure))) {
    // A delayed generic classifier cannot reopen contact after a terminal
    // caller request. Keep any earlier callback/DNC fields, and close stale cadence.
    clearWrite(writes, VOICE_BOT_COL_CALL_ELIGIBLE, "call_eligible");
    clearWrite(writes, VOICE_BOT_COL_CALL_TIME_BUCKET, "call_time_bucket");
    clearWrite(writes, VOICE_BOT_COL_CALL_SCHEDULED_FOR, "call_scheduled_for");
    appendVoiceNotesWrite(writes, rowValues,
      `Ignored stale outcome ${updates.callResult ?? "update"}; existing terminal contact outcome retained.${updates.voiceNotes ? ` ${updates.voiceNotes}` : ""}`);
    return writes;
  }
  if (isRetryableVoiceBotResult(updates.callResult) ||
      ["answered_not_interested", "provider_destination_blocked"].includes(updates.callResult ?? "")) {
    const preservationValues = updates.voiceOutcomeRecoveryProof?.expectedLeadStatusCode === "N" &&
      (updates.callResult === "answered_not_interested" || ivrReconciliation) ? rowValues.map((v, i) => i === 10 ? "" : v) : rowValues;
    const reason = finalUnansweredPreservationReason(preservationValues);
    if (reason && reason !== "missing_first_attempt_history") {
      appendVoiceNotesWrite(writes, rowValues, `Ignored delayed retry outcome; existing contact state retained: ${reason}.`);
      return writes;
    }
  }

  if (providerQuotaExceeded || providerD17Failure || providerLlmFailure) {
    const retryAt = new Date(now.getTime() + VOICE_BOT_PROVIDER_QUOTA_RETRY_DELAY_MINUTES * 60_000);
    const reason = providerD17Failure ? "provider_d17" : providerQuotaExceeded ? "provider_quota" : "provider_llm";
    clearWrite(writes, callSentColumn, `voice_call_${callAttemptNumber}_sent_${reason}_cleared`);
    clearWrite(writes, callResultColumn, `voice_call_${callAttemptNumber}_result_${reason}_cleared`);
    addWrite(writes, VOICE_BOT_COL_CALL_ELIGIBLE, "call_eligible", `${reason}_pause`);
    addWrite(writes, VOICE_BOT_COL_CALL_TIME_BUCKET, "call_time_bucket", `${reason}_retry`);
    addWrite(
      writes,
      VOICE_BOT_COL_CALL_SCHEDULED_FOR,
      "call_scheduled_for",
      providerD17Failure ? "" : retryAt.toISOString(),
    );
  } else {
    addWrite(writes, callResultColumn, "callResult", updates.callResult);
    if (updates.callResult && !rowValues[callSentColumn - 1]) {
      addWrite(writes, callSentColumn, `voice_call_${callAttemptNumber}_sent`, now.toISOString());
    }
  }

  addWrite(writes, VOICE_BOT_COL_RESPONSE_STATUS, "responseStatus", updates.responseStatus);
  addWrite(writes, VOICE_BOT_COL_LEAD_STATUS_CODE, "leadStatusCode", updates.leadStatusCode);
  appendVoiceNotesWrite(writes, rowValues, updates.voiceNotes);
  addWrite(writes, VOICE_BOT_COL_VM_LEFT, "vmLeft", updates.vmLeft);
  addWrite(writes, VOICE_BOT_COL_LIVE_TRANSFER_REQUESTED, "liveTransferRequested", updates.liveTransferRequested);
  addWrite(writes, VOICE_BOT_COL_LIVE_TRANSFER_COMPLETED, "liveTransferCompleted", updates.liveTransferCompleted);
  addWrite(
    writes,
    VOICE_BOT_COL_CALLBACK_REQUESTED,
    "callbackRequested",
    normalizeCallbackRequested(updates.callbackRequested),
  );
  addWrite(writes, VOICE_BOT_COL_CALLBACK_TIME, "callbackTime", updates.callbackTime);

  if (!providerQuotaExceeded && !providerD17Failure && !providerLlmFailure) {
    addWrite(writes, VOICE_BOT_COL_CALL_SCHEDULED_FOR, "callScheduledFor", updates.callScheduledFor);
    addSchedulingWrites(writes, rowValues, updates, callAttemptNumber, now);
  }

  return writes;
}

function fieldsWritten(writes: SheetCellWrite[]): string[] {
  return writes.map((write) => `${columnToLetter(write.columnNumber)}:${write.field}`);
}

async function writeVoiceLeadRow(
  rowNumber: number,
  updates: VoiceLeadRowUpdates,
  getClient: () => Promise<sheets_v4.Sheets>,
  getTerminalReceipt: typeof fetchVoiceTerminalReceipt,
): Promise<string[]> {
  if (!Number.isInteger(rowNumber) || rowNumber < 2) {
    throw new Error(`rowNumber must be a sheet row number greater than 1. Received: ${rowNumber}`);
  }

  const now = new Date();
  const sheets = await getClient();
  let rowValues = await readVoiceLeadRow(sheets, rowNumber);
  if (updates.voiceExpectedStateHash) {
    const phone = String(rowValues[2] ?? "").replace(/\D/g, "");
    if ((await getInboundQuietGate(sheets, phone, now)).blocked) throw new Error("Voice reconciliation held: inbound preference pending");
  }
  let terminalReceiptVerified = false;
  let verifiedDisposition: ReviewedVoiceDisposition | undefined;
  const protectedReason = finalUnansweredPreservationReason(rowValues);
  const ivrReconciliation = updates.voiceOutcomeRecoveryProof?.reconciliationReason === "verified_unresolved_ivr_first_attempt";
  const receiptOnlyPersistence = !ivrReconciliation && (updates.voiceReceiptOnly || (protectedReason && protectedReason !== "missing_first_attempt_history"));
  if (updates.voiceTerminalReceipt) {
    const before = voiceReconciliationStateHash(rowValues);
    const receipt = await getTerminalReceipt(updates.voiceTerminalReceipt.conversationId);
    const fresh = await readVoiceLeadRow(sheets, rowNumber);
    if (voiceReconciliationStateHash(fresh) !== before) throw new Error("Terminal receipt owning state changed during verification");
    const unplacedTechnicalFailure = ["provider_quota_exceeded", "provider_d17_failure",
      "provider_llm_failure", "call_failed_before_completion", "call_failed_before_completion_retryable",
      "call_failed_invalid_number", "provider_destination_blocked"]
      .includes(updates.callResult ?? "");
    verifyVoiceTerminalReceipt(rowNumber, fresh, updates.callAttemptNumber, updates.voiceTerminalReceipt, receipt,
      unplacedTechnicalFailure, updates.callResult === ACCEPTED_ZERO_DURATION_REVIEW);
    if (ivrReconciliation) verifyUnresolvedIvrFirstAttemptReceipt(receipt);
    rowValues = fresh;
    terminalReceiptVerified = true;
    const priorResult = String(fresh[updates.callAttemptNumber === 2 ? 40 : 33] ?? "");
    const leadStatus = String(fresh[10] ?? "").trim();
    const automaticDisposition =
      updates.callResult === "warm_transfer_completed" &&
        ["interested_followup_review", "live_transfer_requested"].includes(priorResult) && ["", "Y", "G"].includes(leadStatus)
        ? "verified_completed_transfer"
      : priorResult === "contact_request_review" && !leadStatus
        ? updates.callResult === "do_not_call" ? "verified_final_opt_out"
          : updates.callResult === "answered_not_interested" ? "verified_final_decline"
          : updates.callResult === "gatekeeper_admin_early_exit" ? "verified_completed_gatekeeper_message"
          : undefined
        : priorResult === "interested_followup_review" && leadStatus === "Y"
          ? updates.callResult === "do_not_call" ? "verified_final_opt_out"
            : undefined
          : undefined;
    const reason = updates.voiceReviewedDisposition ?? automaticDisposition;
    if (reason && !updates.voiceReceiptOnly) {
      if (updates.voiceReviewedDisposition && !updates.voiceExpectedStateHash) throw new Error("Reviewed disposition requires fresh owning state");
      if ((await getInboundQuietGate(sheets, String(fresh[2] ?? ""), now)).blocked) throw new Error("Reviewed disposition held: inbound preference pending");
      try {
        const target = await verifyReviewedDisposition(fresh, Number(updates.callAttemptNumber), reason, receipt);
        if (reason === "verified_caller_goodbye" || reason === "verified_terminal_voicemail_menu") {
          if (!updates.voiceReviewedFirstReceipt) throw new Error("Caller-goodbye reconciliation requires both exact current-phone receipts");
          const first = await getTerminalReceipt(updates.voiceReviewedFirstReceipt);
          verifyVoiceTerminalReceipt(rowNumber, fresh, 1, { ...updates.voiceTerminalReceipt, conversationId: updates.voiceReviewedFirstReceipt }, first);
          if (reason === "verified_terminal_voicemail_menu") {
            const classifier = await import("./elevenLabsPostCall");
            const conversation = first as Parameters<typeof classifier.getVoiceContactRequestResult>[0];
            if (classifier.getVoiceContactRequestResult(conversation) || classifier.getExplicitCallbackConsent(conversation)) {
              throw new Error("Reviewed voicemail held: earlier protected live contact");
            }
          }
        }
        if (reason === "verified_historical_gatekeeper") {
          if (!updates.voiceReviewedSecondReceipt) throw new Error("Historical gatekeeper reconciliation requires both exact receipts");
          const second = await getTerminalReceipt(updates.voiceReviewedSecondReceipt);
          verifyVoiceTerminalReceipt(rowNumber, fresh, 2, { ...updates.voiceTerminalReceipt, conversationId: updates.voiceReviewedSecondReceipt }, second);
          const classifier = await import("./elevenLabsPostCall");
          const conversation = second as Parameters<typeof classifier.getVoiceContactRequestResult>[0];
          if (classifier.getVoiceContactRequestResult(conversation) || classifier.shouldTreatAsDoNotCall(conversation) ||
              classifier.shouldTreatAsNotInterested(conversation) || classifier.getExplicitCallbackConsent(conversation)) {
            throw new Error("Historical gatekeeper reconciliation held: later protected caller preference");
          }
        }
        updates = { ...updates, ...target };
        verifiedDisposition = reason;
      } catch (error) {
        if (updates.voiceReviewedDisposition) throw error;
        // A protected preference keeps the existing receipt-only path authoritative.
      }
    }
  }
  if (updates.voiceReviewedDisposition && !terminalReceiptVerified) throw new Error("Reviewed disposition requires a final receipt");
  if (verifiedDisposition) {
    const latest = await readVoiceLeadRow(sheets, rowNumber);
    if (voiceReconciliationStateHash(latest) !== voiceReconciliationStateHash(rowValues) ||
        (await getInboundQuietGate(sheets, String(latest[2] ?? ""), new Date())).blocked) throw new Error("Reviewed disposition owning or inbound state changed");
    rowValues = latest;
  }
  const writes = buildVoiceLeadRowWrites(rowValues, updates, now, terminalReceiptVerified, verifiedDisposition);
  if (updates.callResult && !writes.some(w => /callResult|voiceTerminalReceipt_verified/.test(w.field))) {
    throw new Error("Terminal outcome held: no result or verified receipt can be persisted");
  }
  const written = fieldsWritten(writes);

  if (writes.length === 0) {
    logger.info("Google Sheets row update skipped: no writable fields present", {
      spreadsheetId: config.googleSheets.sheetId,
      tabName: config.googleSheets.tabName,
      rowNumber,
    });
    return [];
  }

  logger.info("Writing Google Sheets voice lead row", {
    spreadsheetId: config.googleSheets.sheetId,
    tabName: config.googleSheets.tabName,
    rowNumber,
    fields: written,
  });

  await sheets.spreadsheets.values.batchUpdate({
    spreadsheetId: config.googleSheets.sheetId,
    requestBody: {
      valueInputOption: "USER_ENTERED",
      data: writes.map((write) => ({
        range: cellRange(config.googleSheets.tabName, columnToLetter(write.columnNumber), rowNumber),
        values: [[write.value]],
      })),
    },
  });

  const finalUnanswered = isFinalUnansweredVoiceResult(updates.callResult, updates.callAttemptNumber);
  if (terminalReceiptVerified || updates.voiceExpectedStateHash || updates.voiceOutcomeRecoveryProof || finalUnanswered ||
      ["answered_not_interested", "provider_destination_blocked", "contact_request_review"].includes(updates.callResult ?? "") ||
      (normalizeCallAttemptNumber(updates.callAttemptNumber) === 1 && isRetryableVoiceBotResult(updates.callResult))) {
    const verifiedRow = await readVoiceLeadRow(sheets, rowNumber);
    if (verifiedDisposition && Array.from({ length: 45 }, (_, i) => i).some(i =>
      !writes.some(w => w.columnNumber === i + 1) && String(verifiedRow[i] ?? "") !== String(rowValues[i] ?? ""))) {
      throw new Error("Reviewed disposition readback changed unrelated history or preferences");
    }
    const proofColumns = new Set([
      VOICE_BOT_COL_CALL_1_RESULT,
      ...(finalUnanswered || normalizeCallAttemptNumber(updates.callAttemptNumber) === 2 ? [VOICE_BOT_COL_CALL_2_RESULT] : []),
      VOICE_BOT_COL_LEAD_STATUS_CODE,
      VOICE_BOT_COL_CALL_ELIGIBLE,
      VOICE_BOT_COL_CALL_TIME_BUCKET,
      VOICE_BOT_COL_CALL_SCHEDULED_FOR,
    ]);
    const expectedProof = writes.filter((write) => terminalReceiptVerified || updates.voiceExpectedStateHash || updates.voiceOutcomeRecoveryProof || proofColumns.has(write.columnNumber));
    if (!expectedProof.length) throw new Error("Terminal outcome readback has no owning proof fields");
    const acceptedDisconnectResponseWritten = updates.callResult === ACCEPTED_ZERO_DURATION_REVIEW &&
      writes.some(w => w.columnNumber === VOICE_BOT_COL_RESPONSE_STATUS);
    if (terminalReceiptVerified && receiptOnlyPersistence && !verifiedDisposition && [0, 1, 2, 4, 5, 6, 9, 10, 13, 15, 16, 19, 32, 35, 36, 37, 38, 39]
      .some(i => !(i === VOICE_BOT_COL_RESPONSE_STATUS - 1 && acceptedDisconnectResponseWritten) &&
        String(verifiedRow[i] ?? "") !== String(rowValues[i] ?? ""))) {
      throw new Error("Protected terminal receipt readback changed owning history or preferences");
    }
    if (updates.voiceOutcomeRecoveryProof &&
        parseVoiceBotDate(verifiedRow[updates.voiceOutcomeRecoveryProof.callAttemptNumber === 1 ? 32 : 39])?.toISOString() !== updates.voiceOutcomeRecoveryProof.sentAt) {
      throw new Error(`Recovery attempt timestamp changed for row ${rowNumber}`);
    }
    const mismatches = expectedProof.filter((write) =>
      String(verifiedRow[write.columnNumber - 1] ?? "").trim() !== write.value.trim());
    if (mismatches.length > 0) {
      throw new Error(`${updates.voiceOutcomeRecoveryProof ? "Recovered outcome" : finalUnanswered ? "Final unanswered disposition" : "Voice disposition"} readback mismatch for row ${rowNumber}: ${fieldsWritten(mismatches).join(", ")}`);
    }
    if (writes.some(w => w.columnNumber === VOICE_BOT_COL_CALL_TIME_BUCKET && w.value === "voice_call_2_due")) {
      const trial = getAutomaticVoiceRetryTrial(verifiedRow, getVoiceBotAgentTimeZone(verifiedRow));
      if (trial && parseVoiceBotDate(verifiedRow[VOICE_BOT_COL_CALL_SCHEDULED_FOR - 1])?.toISOString() === trial.dueAt) {
        logger.info("Voice retry trial schedule verified", { rowNumber, ...trial });
      }
    }
    logger.info(verifiedDisposition ? "Google Sheets reviewed classification verified by readback" : terminalReceiptVerified && receiptOnlyPersistence ? "Google Sheets protected terminal receipt verified by readback" : finalUnanswered ? "Google Sheets final unanswered disposition verified by readback" : "Google Sheets retry scheduling verified by readback", {
      spreadsheetId: config.googleSheets.sheetId,
      tabName: config.googleSheets.tabName,
      rowNumber,
      fields: fieldsWritten(expectedProof),
    });
  }

  logger.info("Google Sheets voice lead row updated", {
    spreadsheetId: config.googleSheets.sheetId,
    tabName: config.googleSheets.tabName,
    rowNumber,
    fields: written,
  });

  return written;
}

export async function updateVoiceLeadRow(
  rowNumber: number,
  updates: VoiceLeadRowUpdates,
  getClient: () => Promise<sheets_v4.Sheets> = getGoogleSheetsClient,
  getTerminalReceipt: typeof fetchVoiceTerminalReceipt = fetchVoiceTerminalReceipt,
): Promise<string[]> {
  // Serialize this service's read/build/write operations for the same row so
  // a concurrent fallback sees a terminal outcome written by the live tool.
  const prior = pendingRowUpdates.get(rowNumber) ?? Promise.resolve();
  const operation = prior.then(() => writeVoiceLeadRow(rowNumber, updates, getClient, getTerminalReceipt));
  const settled = operation.then(() => undefined, () => undefined);
  pendingRowUpdates.set(rowNumber, settled);
  void settled.then(() => {
    if (pendingRowUpdates.get(rowNumber) === settled) pendingRowUpdates.delete(rowNumber);
  });
  return operation;
}
