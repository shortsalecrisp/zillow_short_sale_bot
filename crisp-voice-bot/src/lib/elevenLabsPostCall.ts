import { commitmentReview } from "./mayaCommitmentReview";
import { MAYA_LISTING_CHECK, MAYA_SERVICE_CHECK, MAYA_JOIN_CHECK } from "./elevenLabsMayaTurns";
import axios, { AxiosError } from "axios";
import { isOfficeCallRoutingGreeting, isOrganizationServiceGreeting, matchesReviewedFirstName } from "./elevenLabsContactIdentity";
import { config } from "./config";
import { logger } from "./logger";
import { ensureProviderCircuitAlert } from "./providerCircuitAlert";
import { ensureProviderStartFailureAlert, recordProviderStartFailure } from "./providerStartFailureAlert";
import {
  recordElevenLabsLlmFailure,
  recordProviderQuotaFailure,
  recordTelnyxD17Failure,
  resetProviderCircuit,
} from "./providerCircuitBreaker";
import { voiceCallbackAlerts } from "./voiceCallbackAlerts";
import { sendCallTranscriptEmail } from "./sendCallTranscriptEmail";
import { notifyMissingHandoffReview, type MissingHandoffReview } from "./voiceHandoffReviewAlert";
import { getElevenLabsCallContextByConversationId } from "./elevenLabsCallContext";
import { buildVoicePerformanceLog } from "./elevenLabsPerformanceLog";
import { isExplicitServiceRefusalText } from "./elevenLabsServiceRefusal";
import { getAcceptedLiveTransferOffer, hasClearLiveTransferConsent, isMisfiredLiveTransferRequest } from "./elevenLabsTransferConsent";
import { looksLikeCallEndingRequest, looksLikeDoNotCall } from "./elevenLabsDoNotCall";
import { completedMailboxGreetings, hasReciprocalListingConversation, hasScreeningMailboxHandoff, hasTerminalCarrierUnavailable, hasTerminalGoogleCallAssistUnavailable, hasTerminalMailboxDeliveryFailure, hasTerminalRecordedMailbox, isAutomatedMessageTakerConversation, isClippedScreeningInstruction, isCompletedRecordedMailboxGreeting, isRecordingOrScreeningArtifact, isRecordingTimerEvent, isScreeningNameEcho } from "./elevenLabsRecordingState";
import { requestInfoEmailApproval } from "./requestInfoEmailApproval";
import { normalizePhoneToE164 } from "./voiceSheet";
import { postSheetUpdate, requestVoiceQueueRefill } from "./sheetUpdateClient";
import { updateVoiceLeadRow } from "./updateVoiceLeadRow";
import { isFinalUnansweredVoiceResult } from "./voiceFinalUnanswered";
import { shouldContinuePostCallFallback } from "./voiceOutcomeRecovery";
import { ACCEPTED_ZERO_DURATION_REVIEW, isAcceptedZeroDurationDisconnect } from "./voiceTerminalReceipt";
import { transportFailureKind } from "./voiceTransportRecovery";
import { MAYA_BUYER_REVIEW_TOOL, settleMayaBuyerReview } from "./mayaBuyerReview";
import type { CallMetadata, SheetUpdateRequest } from "../types";

const FIRST_CHECK_DELAY_MS = 90_000;
const RETRY_DELAY_MS = 30_000;

type PostCallOptions = {
  postSheetUpdate?: (payload: SheetUpdateRequest) => Promise<void>;
  notifyHandoffReview?: typeof notifyMissingHandoffReview;
  callbackAlerts?: Pick<typeof voiceCallbackAlerts, "enqueue" | "settle">;
};

type ElevenLabsTranscriptItem = {
  role?: string;
  message?: string;
  agent_metadata?: { workflow_node_id?: string };
  time_in_call_secs?: number | null;
  start_time_in_call_secs?: number | null;
  start_time_secs?: number | null;
  start_time?: number | null;
  interrupted?: boolean;
  tool_calls?: Array<{ tool_name?: string; name?: string; [key: string]: unknown }>;
  tool_results?: Array<{
    tool_name?: string;
    result_value?: string;
    result?: {
      status?: string;
      result_type?: string;
      [key: string]: unknown;
    };
    [key: string]: unknown;
  }>;
};

type ElevenLabsConversation = {
  conversation_id?: unknown;
  agent_id?: unknown;
  version_id?: unknown;
  branch_id?: unknown;
  status?: string;
  has_audio?: boolean;
  has_user_audio?: boolean;
  has_response_audio?: boolean;
  phone_call?: {
    external_number?: string | null;
    sip_call_id?: string | null;
    [key: string]: unknown;
  };
  conversation_initiation_client_data?: {
    dynamic_variables?: Record<string, unknown>;
    [key: string]: unknown;
  };
  metadata?: {
    termination_reason?: string | null;
    accepted_time_unix_secs?: number | null;
    call_duration_secs?: number | null;
    error?: {
      code?: number;
      reason?: string;
      [key: string]: unknown;
    } | null;
    features_usage?: {
      voicemail_detection?: {
        enabled?: boolean;
        used?: boolean;
      };
      [key: string]: unknown;
    };
    [key: string]: unknown;
  };
  analysis?: {
    transcript_summary?: string;
    call_summary_title?: string;
  };
  transcript?: ElevenLabsTranscriptItem[];
};

const processedConversationIds = new Set<string>();
const processingConversations = new Map<string, Promise<boolean>>();
const conversationsWithoutQueueRefill = new Set<string>();

const elevenLabsApi = axios.create({
  baseURL: config.elevenLabs.baseUrl,
  timeout: 15_000,
  headers: {
    ...(config.elevenLabs.apiKey ? { "xi-api-key": config.elevenLabs.apiKey } : {}),
  },
});

function shouldRequestQueueRefillAfterPostCall(conversationId: string): boolean {
  return !conversationsWithoutQueueRefill.has(conversationId);
}

function getErrorDetails(error: unknown): Record<string, unknown> {
  if (error instanceof AxiosError) {
    return {
      status: error.response?.status,
      data: error.response?.data,
      message: error.message,
    };
  }

  return {
    message: error instanceof Error ? error.message : String(error),
  };
}

function normalizeText(value: string): string {
  return value.toLowerCase().replace(/[\u2018\u2019]/g, "'").replace(/\s+/g, " ").trim();
}

function hasMeaningfulSpokenContent(value: string): boolean {
  return /[\p{L}\p{N}]/u.test(value);
}

function transcriptText(conversation: ElevenLabsConversation): string {
  return (conversation.transcript ?? [])
    .map((item) => `${item.role ?? "unknown"}: ${item.message ?? ""}`.trim())
    .filter(Boolean)
    .join(" | ");
}

export function transcriptForEmail(conversation: ElevenLabsConversation, assistantName = "Emmy"): string {
  return (conversation.transcript ?? [])
    .filter((item) => typeof item.message === "string" && item.message.trim() !== "")
    .map((item) => {
      const role = (item.role ?? "unknown").toLowerCase();
      const speaker = role === "user" ? "Agent" : role === "assistant" ? assistantName : role;
      return `${speaker}: ${item.message?.trim() ?? ""}`;
    })
    .join("\n");
}

function assistantMessages(conversation: ElevenLabsConversation): string[] {
  return (conversation.transcript ?? [])
    .filter((item) => (item.role === "assistant" || item.role === "agent") && typeof item.message === "string" && item.message.trim() !== "")
    .map((item) => item.message!.trim());
}

function hasToolCall(conversation: ElevenLabsConversation, toolName: string): boolean {
  return (conversation.transcript ?? []).some((item) =>
    (item.tool_calls ?? []).some((toolCall) => toolCall.tool_name === toolName || toolCall.name === toolName),
  );
}

function readToolCallParameters(toolCall: Record<string, unknown>): Record<string, unknown> {
  for (const key of ["params_as_json", "parameters", "arguments", "params"]) {
    const value = toolCall[key];
    if (value && typeof value === "object" && !Array.isArray(value)) {
      return value as Record<string, unknown>;
    }
    if (typeof value === "string" && value.trim()) {
      try {
        const parsed = JSON.parse(value);
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          return parsed as Record<string, unknown>;
        }
      } catch {
        // Ignore malformed provider metadata and fall back to the sheet email.
      }
    }
  }
  return {};
}

export function extractInformationRequestEmail(conversation: ElevenLabsConversation): string {
  for (const item of conversation.transcript ?? []) {
    for (const toolCall of item.tool_calls ?? []) {
      if (toolCall.tool_name !== "information_requested" && toolCall.name !== "information_requested") {
        continue;
      }
      const email = String(readToolCallParameters(toolCall).email ?? "").trim().toLowerCase();
      if (/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
        return email;
      }
    }
  }
  return "";
}

function confirmedFinalInformationEmail(conversation: ElevenLabsConversation): string {
  const turns = conversation.transcript ?? [];
  for (let i = turns.length - 1; i >= 0; i -= 1) {
    const call = turns[i].tool_calls?.find(tool => (tool.tool_name ?? tool.name) === "information_requested");
    if (!call) continue;
    const email = extractInformationRequestEmail({ transcript: [turns[i]] });
    if (!email || typeof call.request_id !== "string" || !call.request_id) return "";
    const finalTurns = turns.slice(i);
    if (finalTurns.some(turn => turn.role === "user" && turn.message &&
      /\b(?:cancel|never mind|no longer|wrong email|different email|(?:don't|do not) (?:email|send|contact))\b/i.test(normalizeText(turn.message)))) return "";
    return finalTurns.some(turn => turn.tool_results?.some(result => {
      if (result.tool_name !== "information_requested" || result.request_id !== call.request_id ||
          result.is_error === true || result.is_blocked === true) return false;
      try {
        const value = result.result ?? JSON.parse(result.result_value ?? "null");
        return value?.ok === true && value.requestCaptured === true && value.email?.toLowerCase() === email;
      } catch { return false; }
    })) ? email : "";
  }
  return "";
}

export function hasSuccessfulTransfer(conversation: ElevenLabsConversation): boolean {
  if (!hasClearLiveTransferConsent(conversation.transcript ?? [], conversation.analysis?.transcript_summary ?? "")) {
    return false;
  }

  return (conversation.transcript ?? []).some((item) =>
    (item.tool_results ?? []).some((toolResult) => {
      if (toolResult.tool_name !== "transfer_to_number" || toolResult.is_error) {
        return false;
      }

      if (toolResult.result?.status === "success") {
        return true;
      }

      if (typeof toolResult.result_value !== "string") return false;
      try {
        return JSON.parse(toolResult.result_value)?.status === "success";
      } catch {
        return false;
      }
    }),
  );
}

function hasLiveTransferRequest(conversation: ElevenLabsConversation): boolean {
  return hasToolCall(conversation, "live_transfer_requested");
}

function getToolCallIndex(conversation: ElevenLabsConversation, toolName: string): number {
  return (conversation.transcript ?? []).findIndex((item) =>
    (item.tool_calls ?? []).some((toolCall) => toolCall.tool_name === toolName || toolCall.name === toolName),
  );
}

function latestMessageBeforeTool(
  conversation: ElevenLabsConversation,
  toolName: string,
  role: "agent" | "assistant" | "user",
): string {
  const toolIndex = getToolCallIndex(conversation, toolName);
  if (toolIndex === -1) {
    return "";
  }

  for (let index = toolIndex - 1; index >= 0; index -= 1) {
    const item = conversation.transcript?.[index];
    if (item?.role === role && typeof item.message === "string" && item.message.trim() !== "") {
      return item.message.trim();
    }

    if (
      role === "assistant" &&
      item?.role === "agent" &&
      typeof item.message === "string" &&
      item.message.trim() !== ""
    ) {
      return item.message.trim();
    }
  }

  return "";
}

export function buildVoiceResponseStatus(callResult: string, callbackTime?: string, assistantName = "Emmy"): string {
  if (callResult === "do_not_call") {
    return "Do not call";
  }

  if (callResult === "call_end_requested" || callResult === "call_ended_by_request") {
    return "Call ended by request";
  }

  if (callResult === "contact_request_review") {
    return "Contact request needs review - no automatic voice retry";
  }

  if (callResult === "interested_followup_review") {
    return "Interested - follow-up needs review; no callback consent";
  }

  if (callResult === "warm_transfer_completed") {
    return "Call transferred to Yoni - owner conversation unverified";
  }

  if (callResult === "callback_requested") {
    const normalizedCallbackTime = callbackTime?.trim();
    if (!normalizedCallbackTime || normalizedCallbackTime.toLowerCase() === "asap") {
      return "Requested callback ASAP";
    }

    return `Requested callback at ${normalizedCallbackTime}`;
  }

  if (callResult === "information_requested") {
    return "Information requested - handoff ready";
  }

  if (callResult === "answered_not_interested") {
    return "Not interested";
  }

  if (callResult === "deferred_contact") {
    return "Will follow up when ready";
  }

  if (callResult === "already_working_with_negotiator") {
    return "Already working with negotiator";
  }

  if (callResult === "not_short_sale") {
    return "Not a short sale";
  }

  if (callResult === "wrong_contact") {
    return "Wrong contact for listing";
  }

  if (callResult === "voicemail_left") {
    return "Left Vm";
  }

  if (callResult === "voicemail_reached") {
    return "Voicemail reached - message not confirmed";
  }

  if (callResult === "voicemail_reached_final_attempt") {
    return "Voicemail reached on final attempt - message not confirmed";
  }

  if (callResult === "no_answer_first_attempt") {
    return "No answer on first call";
  }

  if (callResult === "human_answered_no_response_first_attempt" ||
      callResult === "human_answered_no_response_final_attempt") {
    return "Human answered; no reply after Maya's opening";
  }

  if (callResult === "human_answered_no_bot_response") {
    return "Human answered; bot did not respond";
  }

  if (callResult === "human_answered_no_bot_response_final_attempt") {
    return "Human answered; bot did not respond on final attempt";
  }

  if (callResult === "no_response_second_attempt") {
    return "No response after second call";
  }

  if (callResult === "repeated_ivr_review") {
    return "Repeated automated phone menu - voice retry held";
  }

  if (callResult === "agent_not_available") {
    return "Agent was not available";
  }

  if (callResult === "gatekeeper_admin_early_exit") {
    return "Gatekeeper or office admin answered; target agent was not reached";
  }

  if (callResult === "apparent_human_early_exit") {
    return "Live person reached after screening; target identity not confirmed";
  }

  if (callResult === "agent_reached_self_handling_disconnected") {
    return "Agent reached; handling bank side; call disconnected";
  }

  if (callResult === "identity_mismatch_voicemail") {
    return "Identity mismatch voicemail - target not reached";
  }

  if (callResult === "call_received_agent_hung_up") {
    return `Call received but agent hung up on ${assistantName}`;
  }

  if (callResult === "call_failed_invalid_number") {
    return "Call failed - invalid phone number";
  }

  if (callResult === "call_failed_before_completion") {
    return "Call failed before completion";
  }

  if (callResult === "call_failed_before_completion_retryable") {
    return "Call failed before completion - one retry scheduled";
  }

  if (callResult === "provider_quota_exceeded") {
    return "ElevenLabs quota exceeded - call not counted";
  }

  if (callResult === "provider_llm_failure") {
    return "ElevenLabs LLM cascade failure - call not counted";
  }

  if (callResult === "provider_d17_failure") {
    return "Telnyx account disabled (D17) - call not counted";
  }

  return callResult;
}

function buildCallbackResponseStatus(callbackTime: string, handoffReady: boolean): string {
  const baseStatus = buildVoiceResponseStatus("callback_requested", callbackTime);
  return handoffReady ? `${baseStatus} - handoff ready` : baseStatus;
}

function getFailedConversationReason(conversation: ElevenLabsConversation): string {
  const reason = conversation.metadata?.error?.reason;
  if (typeof reason === "string" && reason.trim()) {
    return reason.trim();
  }

  const terminationReason = conversation.metadata?.termination_reason;
  if (typeof terminationReason === "string" && terminationReason.trim()) {
    return terminationReason.trim();
  }

  return "Call failed before completion";
}

function isInvalidDestinationNumberFailure(conversation: ElevenLabsConversation): boolean {
  const errorCode = conversation.metadata?.error?.code;
  const reason = normalizeText(getFailedConversationReason(conversation));

  return (
    errorCode === 404 &&
    (reason.includes("invalid destination number") ||
      reason.includes("invalid number") ||
      reason.includes("sip status: 404"))
  );
}

export function getTerminalFailedConversationCallResult(conversation: ElevenLabsConversation): string {
  if (isInvalidDestinationNumberFailure(conversation)) return "call_failed_invalid_number";
  return shouldRetryFailedConversationBeforeConnection(conversation)
    ? "call_failed_before_completion_retryable"
    : "call_failed_before_completion";
}

export function shouldRetryFailedConversationBeforeConnection(conversation: ElevenLabsConversation): boolean {
  if (conversation.status !== "failed") return false;
  const reason = normalizeText(getFailedConversationReason(conversation));
  const errorCode = conversation.metadata?.error?.code;
  const duration = Number(conversation.metadata?.call_duration_secs ?? 0);
  const sipCallId = typeof conversation.phone_call?.sip_call_id === "string"
    ? conversation.phone_call.sip_call_id.trim()
    : "";
  const hasTranscript = (conversation.transcript ?? []).some((item) =>
    typeof item.message === "string" && hasMeaningfulSpokenContent(item.message));
  const connectionFailure = errorCode === 1011 &&
    /\b(?:timed? out|timeout|could not connect|no response from servers?)\b/.test(reason);
  return connectionFailure && duration === 0 && !sipCallId && !hasTranscript &&
    conversation.has_audio !== true && conversation.has_user_audio !== true && conversation.has_response_audio !== true;
}

export function shouldTreatAsProviderQuotaExceeded(conversation: ElevenLabsConversation): boolean {
  const reason = normalizeText(getFailedConversationReason(conversation));

  return (
    conversation.status === "failed" &&
    (reason.includes("quota limit") ||
      reason.includes("exceeds your quota") ||
      reason.includes("quota exceeded") ||
      (reason.includes("quota") && reason.includes("exceed")))
  );
}

export function shouldTreatAsElevenLabsLlmFailure(conversation: ElevenLabsConversation): boolean {
  if (conversation.status !== "failed" || shouldTreatAsProviderQuotaExceeded(conversation)) {
    return false;
  }

  const errorCode = conversation.metadata?.error?.code;
  const errorType = normalizeText(
    typeof conversation.metadata?.error?.error_type === "string" ? conversation.metadata.error.error_type : "",
  );
  const reason = normalizeText(getFailedConversationReason(conversation));
  const terminationReason = normalizeText(conversation.metadata?.termination_reason ?? "");

  return (
    errorCode === 1002 ||
    errorType.includes("llm_error") ||
    reason.includes("llm cascade") ||
    reason.includes("all llms have failed") ||
    reason.includes("all llm have failed") ||
    terminationReason.includes("all llms have failed") ||
    terminationReason.includes("all llm have failed")
  );
}

export function shouldTreatAsTelnyxD17Failure(conversation: ElevenLabsConversation): boolean {
  const reason = normalizeText(getFailedConversationReason(conversation));
  return (
    conversation.status === "failed" &&
    reason.includes("sip status: 403") &&
    reason.includes("account is disabled") &&
    reason.includes("d17")
  );
}

function extractCallbackTime(conversation: ElevenLabsConversation): string | undefined {
  const userMessages = (conversation.transcript ?? [])
    .filter((item) => item.role === "user" && item.message)
    .map((item) => item.message as string);
  const summary = conversation.analysis?.transcript_summary ?? "";
  const candidates = [...userMessages.reverse(), summary];

  for (const candidate of candidates) {
    const match = candidate.match(
      /\b(?:at\s+)?((?:today|tomorrow|later today|this afternoon|this evening)\s+)?(\d{1,2}(?::\d{2})?\s*(?:a\.?m\.?|p\.?m\.?|am|pm))\b/i,
    );

    if (match) {
      return `${match[1] ?? ""}${match[2]}`.replace(/\s+/g, " ").trim();
    }
  }

  return undefined;
}

export function shouldTreatAsCallback(conversation: ElevenLabsConversation): boolean {
  return !shouldTreatAsCallEndedByRequest(conversation) && Boolean(getExplicitCallbackConsent(conversation));
}

export function shouldTreatAsDeferredContact(conversation: ElevenLabsConversation): boolean {
  if (
    shouldTreatAsRecordingArtifact(conversation) ||
    shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) ||
    shouldTreatAsVoicemail(conversation) ||
    hasDeliveredVoicemailMessage(conversation)
  ) {
    return false;
  }

  const text = normalizeText(liveContactMessages(conversation).join(" "));
  if (
    !text ||
    /\b(?:not interested|no thanks|do not need help|don't need help|dont need help|all set|stop calling|do not call|don't call)\b/.test(
      text,
    )
  ) {
    return false;
  }

  return (
    /\b(?:can|could|may)\s+i\s+(?:call|contact|reach(?: back)? out to|follow up with)\s+(?:you|yoni|him|crisp)(?:\s+back)?\b/.test(
      text,
    ) ||
    /\b(?:i(?:'ll| will|'m going to| am going to|'m gonna| am gonna)|let me)\s+(?:get back to|call|contact|reach(?: back)? out to|follow up with)\s+(?:you|yoni|him|crisp)\b/.test(
      text,
    ) ||
    /\b(?:i(?:'ll| will|'m going to| am going to|'m gonna| am gonna)|let me)\s+give\s+(?:you|yoni|him|crisp)\s+a\s+call\b/.test(
      text,
    ) ||
    /\b(?:i(?:'ll| will|'m going to| am going to|'m gonna| am gonna)|let me)\s+(?:reach out|get back in touch|follow up)\b/.test(
      text,
    ) ||
    /\b(?:i(?:'ll| will|'m going to| am going to|'m gonna| am gonna)|let me)\s+let\s+(?:you|yoni|him|crisp)\s+know\b/.test(
      text,
    )
  );
}

function shouldTreatAsHandoffReadyCallback(conversation: ElevenLabsConversation): boolean {
  if (!shouldTreatAsCallback(conversation)) {
    return false;
  }

  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);

  return (
    text.includes("handoff-ready") ||
    text.includes("handoff ready") ||
    text.includes("interested callback") ||
    text.includes("expressed interest") ||
    text.includes("showed interest") ||
    text.includes("is interested") ||
    text.includes("was interested") ||
    text.includes("sounds interested") ||
    text.includes("wants to talk to yoni") ||
    text.includes("asked to talk to yoni") ||
    text.includes("wants yoni to call") ||
    text.includes("asked for yoni to call") ||
    text.includes("wanted yoni to call") ||
    text.includes("needs help") ||
    text.includes("could use help") ||
    text.includes("asked useful questions") ||
    text.includes("asked about compensation") ||
    text.includes("asked about commission")
  );
}

function isLiveTransferFallback(conversation: ElevenLabsConversation): boolean {
  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);
  return (
    text.includes("live transfer") ||
    text.includes("transfer was attempted") ||
    text.includes("transfer failed") ||
    text.includes("facilitating the transfer") ||
    text.includes("patch him in") ||
    text.includes("waiting for yoni") ||
    text.includes("come on the line") ||
    text.includes("was not available") ||
    text.includes("did not answer")
  );
}

export function shouldTreatAsAcceptedTransferCallback(conversation: ElevenLabsConversation): boolean {
  if (
    !hasLiveTransferRequest(conversation) ||
    !hasClearLiveTransferConsent(conversation.transcript ?? [], "") ||
    !getExplicitCallbackConsent(conversation) ||
    hasSuccessfulTransfer(conversation) ||
    shouldTreatAsRecordingArtifact(conversation) ||
    shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) ||
    shouldTreatAsVoicemail(conversation) ||
    shouldTreatAsNoAnswer(conversation) ||
    shouldTreatAsNotShortSale(conversation) ||
    shouldTreatAsAlreadyHasShortSaleHelp(conversation) ||
    shouldTreatAsNotInterested(conversation)
  ) {
    return false;
  }

  return conversation.status === "done" || conversation.status === "failed";
}

function isSimplePositiveResponse(value: string): boolean {
  const text = normalizeText(value)
    .replace(/[.!?]/g, "")
    .replace(/,+/g, " ")
    .trim();

  return (
    /^(?:yes|yeah|yep|sure|ok|okay|sounds good|that works|that's fine|fine|alright|all right)$/.test(text) ||
    /^(?:yes|yeah|yep|sure|ok|okay),?\s+(?:sure|that works|that's fine|sounds good|go ahead)$/.test(text)
  );
}

function assistantOfferedAmbiguousYoniCall(value: string): boolean {
  const text = normalizeText(value);
  if (!/\b(?:yoni|him)\b/.test(text)) {
    return false;
  }

  const isClearlyImmediate =
    /\b(?:right now|on the phone now|hop on|hop on with us|bring (?:him|yoni) in|connect|transfer|patch)\b/.test(
      text,
    ) || /\b(?:available|free)\s+(?:right\s+)?now\b/.test(text);

  if (isClearlyImmediate) {
    return false;
  }

  return (
    text.includes("worth a quick call") ||
    text.includes("quick call with yoni") ||
    text.includes("call with yoni") ||
    text.includes("talk with yoni") ||
    text.includes("talk to yoni")
  );
}

export function shouldTreatAsMisfiredTransferInterestedCallback(conversation: ElevenLabsConversation): boolean {
  if (
    !isMisfiredLiveTransferRequest(conversation.transcript ?? [], "") ||
    !getExplicitCallbackConsent(conversation) ||
    shouldTreatAsRecordingArtifact(conversation) ||
    shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) ||
    shouldTreatAsVoicemail(conversation) ||
    shouldTreatAsNoAnswer(conversation) ||
    shouldTreatAsNotShortSale(conversation) ||
    shouldTreatAsAlreadyHasShortSaleHelp(conversation) ||
    shouldTreatAsNotInterested(conversation)
  ) {
    return false;
  }

  return conversation.status === "done" || conversation.status === "failed";
}

export type ExplicitCallbackConsent = {
  callerText: string;
  offerText?: string;
  callbackTime: string;
  timingText?: string;
  timingSource?: "caller" | "accepted_offer";
};

function callbackTimingWords(value: string, allowBareTime = false): string | undefined {
  const normalized = normalizeText(value);
  const marker = /\b(?:today|tomorrow|tonight|monday|tuesday|wednesday|thursday|friday|saturday|sunday|this (?:morning|afternoon|evening)|next (?:week|month)|later today|asap|as soon as possible|in(?:\s*,?\s*(?:like|about),?)?\s+\d+ (?:minutes?|hours?|days?)|(?:at|around|after|before) (?:\d{1,2}(?::\d{2})?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)|(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)\s+(?:central|pacific|eastern|mountain)|\d{1,2}(?::\d{2})?\s*(?:a\.?m\.?|p\.?m\.?|central|pacific|eastern|mountain))\b/i.exec(value);
  if (!marker) {
    return allowBareTime && /^\s*(?:\d{1,2}(?::\d{2})?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)(?:\s+(?:central|pacific|eastern|mountain))?[.!?]*\s*$/i.test(value)
      ? value.trim().replace(/[.!?]+$/, "") : undefined;
  }
  if (/^(?:asap|as soon as possible)$/i.test(marker[0]) &&
    !/\b(?:not|no|or|today|tomorrow|tonight|monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b/.test(normalized)) {
    return "asap";
  }
  // Keep spoken corrections and zones verbatim; this is timing evidence, not
  // calendar parsing. Never drop a negation preceding the first time phrase.
  const prefix = value.slice(0, marker.index);
  return (/\b(?:not|no|don't|dont|cannot|can't)\b/i.test(prefix) ? value : value.slice(marker.index))
    .trim().replace(/[.!?]+$/, "");
}

function retainPreviouslySuppliedCallbackDay(previous: string, correction: string): string {
  const dayPattern = /\b(?:today|tomorrow|tonight|(?:next )?(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)|this (?:morning|afternoon|evening)|next (?:week|month))\b/gi;
  if ([...correction.matchAll(dayPattern)].length > 0) return correction;
  let day: string | undefined;
  for (const match of previous.matchAll(dayPattern)) {
    if (!/\b(?:not|no)\s*$/i.test(previous.slice(0, match.index))) day = match[0];
  }
  return day ? `${day}, ${correction}` : correction;
}

function isCallbackTimingClarification(value: string): boolean {
  const words = normalizeText(value)
    .replace(/^(?:(?:mm+|hmm+|um+|uh+)[.!?,;: ]+)*/, "")
    .replace(/^(?:(?:actually|sorry|no|yes|ok|okay|i mean|i meant|make that|correction)[,;: ]+)*/, "")
    .replace(/(?:[.! ]+)(?:thanks|thank you|goodbye|bye)[.! ]*$/, "")
    .replace(/[,;.! ]*(?:and )?use (?:this|the same) number[.! ]*$/, "")
    .split(/[^a-z0-9']+/).filter(Boolean);
  // A standalone time correction may refine an existing request. Incidental
  // meetings, showings or closing times are not callback instructions.
  const timeWords = new Set(("today tomorrow tonight monday tuesday wednesday thursday friday saturday sunday " +
    "this next morning afternoon evening noon midnight week weeks month months minute minutes hour hours day days " +
    "at on in after before around about from to until and or not now instead rather than the a an same time zone " +
    "am pm a m p eastern central mountain pacific standard daylight saving savings est edt cst cdt mst mdt pst pdt " +
    "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen " +
    "eighteen nineteen twenty thirty forty fifty sixty half quarter past o'clock").split(" "));
  return words.length > 0 && words.every(word => /^\d+$/.test(word) || timeWords.has(word));
}

function directCallbackRequestClause(value: string): string | undefined {
  let request: string | undefined;
  for (const match of value.matchAll(/(?:^|[.!?;])\s*([^.!?;]+)/g)) {
    let clause = match[1].trim()
      .replace(/^(?:(?:mm+|hmm+|um+|uh+|well|sorry)[, ]+)*/i, "");
    let normalizedClause = normalizeText(clause);
    const embeddedRequest = /\b(?:(?:yes|sure|ok(?:ay)?)[, ]+)?(?:(?:please|can you|could you|would you|you can)[, ]+)?(?:actually[, ]+)?(?:call (?:me|us)\b|(?:have|ask) (?:yoni|him)\b|give (?:me|us) a call\b|(?:i(?:'d| would) like|i want|i need|can i (?:get|have)) (?:a )?call ?back\b)/.exec(normalizedClause);
    if (embeddedRequest?.index && normalizedClause.slice(0, embeddedRequest.index).includes(",")) {
      clause = clause.slice(embeddedRequest.index);
      normalizedClause = normalizeText(clause);
    }
    if (!/^(?:(?:yes|sure|ok(?:ay)?)[, ]+)?(?:(?:please|can you|could you|would you|you can)[, ]+)?(?:actually[, ]+)?(?:call (?:me|us)(?=$|\s+(?:back|later|tomorrow|today|tonight|at|after|around|on|next|this|in|when|monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b)|(?:have|ask) (?:yoni|him) (?:to )?call (?:(?:me|us)(?: back)?|back|later|tomorrow|today|asap|at|after|around)|give (?:me|us) a call|(?:i(?:'d| would) like|i want|i need|can i (?:get|have)) (?:a )?call ?back)\b/.test(normalizedClause)) continue;
    const start = match.index! + match[0].indexOf(match[1]);
    const prefix = normalizeText(value.slice(0, start));
    if (/\b(?:don't|dont|do not|never|not)[,; ]*$/.test(prefix) || /\b(?:if|unless)\b/i.test(value)) continue;
    request = clause;
  }
  return request;
}

export function getExplicitCallbackConsent(conversation: ElevenLabsConversation): ExplicitCallbackConsent | undefined {
  if (shouldTreatAsDoNotCall(conversation)) return undefined;
  const liveMessages = new Set(liveContactMessages(conversation));
  let assistant = "";
  let consent: ExplicitCallbackConsent | undefined;
  for (const item of conversation.transcript ?? []) {
    if ((item.role === "assistant" || item.role === "agent") && item.message?.trim()) {
      assistant = item.message;
      continue;
    }
    if (item.role !== "user" || !item.message || !liveMessages.has(item.message)) continue;
    const precedingAssistant = assistant;
    assistant = "";
    const text = normalizeText(item.message);
    const directRequest = directCallbackRequestClause(item.message);
    const scopedText = directRequest ? normalizeText(directRequest) : text;
    const emailOnly = /\b(?:email|text)[- ]only\b|\b(?:only|just) (?:email|text) (?:me|us)\b|\b(?:only|just) send (?:me|us) (?:an? )?(?:email|text)\b|\b(?:email|text)(?: me| us)?(?: the (?:information|info|details))? instead\b/.test(text);
    const timingAnswer = callbackTimingWords(directRequest ?? item.message, /\b(?:what|which) (?:day|time)\b|\bwhen\b.{0,50}\bcall\b/i.test(precedingAssistant));
    const callbackRevoked = /\bcancel(?: that| the| my)? (?:callback|call back|call)\b|\b(?:never mind|nevermind|no thanks|not interested|do not|don't|dont|i(?:'ll| will) call you|(?:can|could|may) i call you(?: back)?)\b/.test(text);
    if (emailOnly || callbackRevoked ||
      (/\bnot now\b/.test(scopedText) && !timingAnswer) ||
      /^(?:no|nope|not today)[.! ]*$/.test(scopedText)) {
      consent = undefined;
      continue;
    }
    const offer = normalizeText(precedingAssistant);
    const questionCues = offer.match(/\b(?:would you like|do you want|want me to|should i|can i|may i|is that (?:ok|okay)|would that (?:work|be okay)|is it okay|does that work|are you|do you(?! want)|can you|could you|would you(?! like)|will you|what|who|how|when|why|which)\b/g) ?? [];
    const explicitOffer = /\b(?:call you back|call back|callback|call you (?:later|tomorrow)|have (?:yoni|him) call you|ask (?:yoni|him) to call you)\b/.test(offer) &&
      /\b(?:would you like|do you want|want me to|should i|can i|may i|is that (?:ok|okay)|would that (?:work|be okay)|is it okay|does that work)\b/.test(offer) &&
      !/\bor\b/.test(offer) && questionCues.length === 1 && (offer.match(/\?/g) ?? []).length <= 1;
    if (directRequest || (isSimplePositiveResponse(item.message) && explicitOffer)) {
      const agreedWords = directRequest ?? precedingAssistant;
      const timing = callbackTimingWords(agreedWords);
      consent = {
        callerText: item.message,
        ...(directRequest ? {} : { offerText: precedingAssistant }),
        callbackTime: timing ?? "unspecified",
        ...(timing ? { timingText: agreedWords, timingSource: directRequest ? "caller" as const : "accepted_offer" as const } : {}),
      };
    } else if (consent && timingAnswer && !item.message.includes("?") && isCallbackTimingClarification(item.message)) {
      consent = { ...consent, callbackTime: retainPreviouslySuppliedCallbackDay(consent.callbackTime, timingAnswer),
        timingText: item.message, timingSource: "caller" };
    }
  }
  return consent ?? getConfirmedCallbackAppointmentConsent(conversation);
}

function getConfirmedCallbackAppointmentConsent(conversation: ElevenLabsConversation): ExplicitCallbackConsent | undefined {
  if (shouldTreatAsDoNotCall(conversation) || shouldTreatAsRecordingArtifact(conversation)) return undefined;
  const turns = (conversation.transcript ?? []).filter(item =>
    item.message && hasMeaningfulSpokenContent(item.message));
  const liveMessages = new Set(liveContactMessages(conversation));
  for (let index = turns.length - 3; index >= 0; index--) {
    const [request, recap, confirmation] = turns.slice(index, index + 3);
    if (request.role !== "user" || !liveMessages.has(request.message!) ||
        !/\b(?:can i (?:set|schedule)|i can (?:set|schedule)|i(?:'d| would) like to (?:set|schedule)) an appointment\b/.test(normalizeText(request.message!))) continue;
    if (!["assistant", "agent"].includes(recap.role ?? "") ||
        !/\brequest a callback from yoni\b.{0,100}\b(?:is this|is that) the best number\b/.test(normalizeText(recap.message!)) ||
        confirmation.role !== "user" || !isSimplePositiveResponse(confirmation.message!)) continue;
    const laterUserTurns = turns.slice(index + 3).filter(item => item.role === "user");
    if (laterUserTurns.some(item => !/^(?:(?:thanks|thank you|goodbye|bye)[.!?, ]*)+$/.test(normalizeText(item.message!)))) return undefined;
    const timing=callbackTimingWords(request.message!);
    if (!timing || /\b(?:if|unless|hypothetically|for example|my (?:voicemail|recording|script) says)\b/.test(normalizeText(request.message!))) continue;
    return {callerText:request.message!,offerText:recap.message!,callbackTime:timing,timingText:request.message!,timingSource:"caller"};
  }
  return undefined;
}

export function getCallbackAppointmentTimeForPerformance(conversation: ElevenLabsConversation): string | undefined {
  return getConfirmedCallbackAppointmentConsent(conversation)?.callbackTime;
}

export function getUnconsentedTransferReviewResult(
  conversation: ElevenLabsConversation,
): "interested_followup_review" | "contact_request_review" | undefined {
  if (!hasLiveTransferRequest(conversation) || hasSuccessfulTransfer(conversation) ||
    getExplicitCallbackConsent(conversation) || shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) || liveContactMessages(conversation).length === 0) {
    return undefined;
  }
  const liveMessages = new Set(liveContactMessages(conversation));
  let genuineInterest = hasClearLiveTransferConsent(conversation.transcript ?? [], "");
  let assistant = "";
  for (const item of conversation.transcript ?? []) {
    if ((item.role === "assistant" || item.role === "agent") && item.message?.trim()) {
      assistant = item.message;
    } else if (item.role === "user" && item.message && liveMessages.has(item.message)) {
      if (/\b(?:not interested|no thanks|cancel|never mind|nevermind)\b/i.test(item.message)) genuineInterest = false;
      else if (/\b(?:i (?:want|would like)|i'd like) to (?:talk|speak) (?:to|with) yoni\b/i.test(item.message) ||
        (isSimplePositiveResponse(item.message) && assistantOfferedAmbiguousYoniCall(assistant) && !/\bor\b/i.test(assistant))) {
        genuineInterest = true;
      }
    }
  }
  return genuineInterest ? "interested_followup_review" : "contact_request_review";
}

export function shouldTreatAsNotShortSale(conversation: ElevenLabsConversation): boolean {
  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);

  return (
    /\b(?:not|isn't|isnt|wasn't|wasnt)\s+(?:actually\s+)?(?:a\s+)?short sale\b/.test(text) ||
    /\b(?:not|isn't|isnt|wasn't|wasnt)\s+(?:actually\s+)?(?:a\s+)?short-sale\b/.test(text) ||
    /\b(?:do not|don't|dont|does not|doesn't|doesnt)\s+have\s+(?:a\s+)?short sale\b/.test(text) ||
    /\bno\s+short sale\b/.test(text) ||
    /\bnot\s+involved\s+in\s+(?:a\s+)?short sale\b/.test(text) ||
    /\b(?:bought|purchased)\s+(?:it|the property|this property|that property)?\s*(?:from|through)\s+the bank\b/.test(text)
  );
}

export function shouldTreatAsAlreadyHasShortSaleHelp(conversation: ElevenLabsConversation): boolean {
  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);

  return (
    /\b(?:already\s+)?(?:have|has|got)\s+(?:a\s+|an\s+|the\s+|my\s+|our\s+)?(?:short sale\s+)?(?:negotiator|attorney|lawyer|specialist)\b/.test(
      text,
    ) ||
    /\b(?:already\s+)?(?:working|work)\s+with\s+(?:a\s+|an\s+|the\s+|my\s+|our\s+)?(?:short sale\s+)?(?:negotiator|attorney|lawyer|specialist)\b/.test(
      text,
    ) ||
    /\b(?:negotiator|attorney|lawyer|specialist)\s+(?:is\s+)?(?:already\s+)?handling\b/.test(text) ||
    /\b(?:already\s+)?(?:have|has|got)\s+(?:someone|somebody)\s+handling\b/.test(text) ||
    /\b(?:someone|somebody)\s+(?:is\s+)?(?:already\s+)?handling\b/.test(text) ||
    /\b(?:i|we)\s+(?:already\s+)?have\s+(?:that|the)\s+(?:short sale\s+)?service\s+(?:taken care of|covered|handled)\b/.test(text) ||
    /\b(?:i|we)\s+(?:already\s+)?(?:have|got)\s+(?:a|my|our|the)\s+(?:short sale\s+)?team\b/.test(text)
  );
}

export function hasTerminalNonleadPlayback(conversation: ElevenLabsConversation): boolean {
  const turns = conversation.transcript ?? [];
  const echoKey = (value: string) => normalizeText(value).replace(/[^a-z0-9]+/g, " ").trim();
  const users = turns.filter(t => t.role === "user" && t.message && hasMeaningfulSpokenContent(t.message));
  const menu = users.some(t => /\b(?:press|dial) (?:zero|one|two|three|four|five|six|seven|eight|nine|[0-9])\b/i.test(t.message!));
  const echoed = users.filter(t => normalizeText(t.message!).split(/\s+/).length >= 8 &&
    turns.slice(0, turns.indexOf(t)).some(prior => ["agent", "assistant"].includes(prior.role ?? "") &&
      echoKey(prior.message ?? "") === echoKey(t.message!)));
  if (menu && echoed.length >= 2 && users.every(t => echoed.includes(t) ||
      /\b(?:press|dial|recording|extension)\b/i.test(t.message!))) return true;
  // Only an uninterrupted market-news monologue with no subsequent caller
  // answer qualifies. A lead discussing financing must remain a live contact.
  return users.length === 1 && users[0].message!.split(/\s+/).length >= 60 &&
    /\bbasis points\b/i.test(users[0].message!) && /\b(?:crude|brent)\b/i.test(users[0].message!) &&
    /\bnvidia\b/i.test(users[0].message!) && !/\b(?:my|our) (?:listing|short sale|property)\b/i.test(users[0].message!);
}

export function shouldTreatAsRecordingArtifact(conversation: ElevenLabsConversation): boolean {
  if (hasTerminalNonleadPlayback(conversation)) return true;
  if (shouldTreatAsVoicemail(conversation) || hasDeliveredVoicemailMessage(conversation)) {
    return false;
  }

  // A final live pickup outranks an earlier automated screening prompt. Without
  // this guard, the whole call remains a recording artifact even after the
  // target or a human gatekeeper joins and the assistant answers them.
  if (hasLiveHumanAfterAutomatedScreening(conversation)) {
    return false;
  }

  return isRecordingOrScreeningArtifact(
    conversation.transcript ?? [],
    conversation.analysis?.transcript_summary ?? "",
  );
}

export function shouldTreatAsRecordedScreenerTerminal(conversation: ElevenLabsConversation): boolean {
  if (isAutomatedMessageTakerConversation(conversation.transcript ?? [])) return true;
  if (hasLiveHumanAfterAutomatedScreening(conversation)) return false;
  const messages = userMessages(conversation).map(normalizeText);
  const hasScreeningPrompt = messages.some((text) =>
    /\b(?:record|state) (?:your )?name(?: and (?:the )?reason)?\b/.test(text) ||
    isClippedScreeningInstruction(text) ||
    /\b(?:call assist by google|call screening|screening (?:service|assistant)|please stay on the(?: line)?|checking with the person you called|see if (?:this person|they|he|she) is available)\b/.test(text),
  );
  return hasScreeningPrompt;
}

export function shouldTreatAsDoNotCall(conversation: ElevenLabsConversation): boolean {
  return liveContactMessages(conversation).some(looksLikeDoNotCall);
}

export function shouldTreatAsScreeningAssistedDoNotCall(conversation: ElevenLabsConversation): boolean {
  const messages = userMessages(conversation);
  const hasGoogleCallAssist = messages.some((message) => /\bcall assist by google\b/i.test(message));
  if (!hasGoogleCallAssist) return false;
  return messages.some((message) =>
    (looksLikeDoNotCall(message) ||
      /\b(?:remove|take) (?:this|the|my|our) (?:number|phone)(?: number)? (?:off|from) (?:your |the )?(?:mailing|contact|calling|call) list\b/i.test(message)) &&
    /\b(?:mailing|contact|calling|call) list\b/i.test(message));
}

export function shouldTreatAsPositiveNeedsAnswer(conversation: ElevenLabsConversation): boolean {
  if (shouldTreatAsDoNotCall(conversation) || shouldTreatAsScreeningAssistedDoNotCall(conversation) ||
    shouldTreatAsDeferredContact(conversation)) return false;
  const messages = conversation.transcript ?? [];
  let positive = false;
  for (let index = 0; index < messages.length; index += 1) {
    const item = messages[index];
    if ((item.role !== "assistant" && item.role !== "agent") || typeof item.message !== "string") continue;
    const question = normalizeText(item.message);
    const listingFirst = MAYA_SERVICE_CHECK.test(question);
    if (!listingFirst && !/\bwould help with lender paperwork or calls be useful for this listing\b/.test(question) &&
      !/^would help with lender paperwork(?: or calls)?\b/.test(question) &&
      !/\bte ser[ií]a [uú]til (?:apoyo|ayuda) con (?:esos|los) tr[aá]mites para (?:tu|esta) propiedad\b/.test(question)) continue;
    const answer = messages.slice(index + 1).find((next) =>
      (listingFirst || next.role === "user") && typeof next.message === "string" && hasMeaningfulSpokenContent(next.message));
    if (listingFirst && (answer?.role !== "user" || !answer.message || !liveContactMessages(conversation).includes(answer.message))) continue;
    positive = Boolean(answer?.message &&
      /^(?:yes|yeah|yep|sure|it would|yes[, ]+it would|yes[, ]+(?:thanks|thank you)|that would|absolutely|definitely|s[ií]|claro|por supuesto)[.!? ]*$/i.test(answer.message.trim()));
  }
  if (!positive) return false;
  return !liveContactMessages(conversation).some((message) =>
    /\b(?:not interested|do not need|don't need|dont need|no longer need|already (?:have|got) (?:it|that) (?:handled|covered)|no thanks|no necesito|no quiero|no estoy interesad[oa])\b/i.test(message));
}

export function getMissingHandoffReview(conversation: ElevenLabsConversation): MissingHandoffReview | undefined {
  if (!["done", "failed"].includes(conversation.status ?? "") ||
      !(Number(conversation.metadata?.call_duration_secs) > 0) ||
      hasLiveTransferRequest(conversation) || hasSuccessfulTransfer(conversation) ||
      getExplicitCallbackConsent(conversation) || shouldTreatAsDoNotCall(conversation) ||
      shouldTreatAsDeferredContact(conversation) || shouldTreatAsCallEndedByRequest(conversation) ||
      shouldTreatAsNotInterested(conversation) || !shouldTreatAsPositiveNeedsAnswer(conversation)) return undefined;
  const live = new Set(liveContactMessages(conversation));
  let offer = "", review: MissingHandoffReview | undefined;
  for (const item of conversation.transcript ?? []) {
    if (["agent", "assistant"].includes(item.role ?? "") && item.message?.trim()) {
      if (MAYA_JOIN_CHECK.test(item.message) || /would you like me to see if yoni,? our short[- ]sale specialist/i.test(item.message)) offer = item.message;
      else if (MAYA_JOIN_CHECK.test(offer)) offer = "";
      continue;
    }
    if (item.role !== "user" || !item.message || !live.has(item.message) || !offer) continue;
    const reply = normalizeText(item.message).replace(/[.!?]+$/g, "");
    const complete = MAYA_JOIN_CHECK.test(offer) || /\bcan join this call now\?\s*$/i.test(offer);
    const interrupted = /specialist[, ]*\.{3}\s*$/i.test(offer);
    if ((complete || interrupted) && /^(?:yes|yeah|sure|please do|i'd like that|i would like that|yes please)$/.test(reply)) {
      review = { offer, reply: item.message, evidence: complete ? "explicit_live_now" : "interrupted_offer" };
    }
    offer = "";
  }
  return review;
}

export function getAcceptedLiveTransferNotification(conversation: ElevenLabsConversation) {
  if (conversation.status !== "done" || !(Number(conversation.metadata?.call_duration_secs) > 0) ||
      shouldTreatAsDoNotCall(conversation) || shouldTreatAsCallEndedByRequest(conversation)) return undefined;
  const live = new Set(liveContactMessages(conversation));
  const acceptance = getAcceptedLiveTransferOffer(conversation.transcript ?? [], message => live.has(message));
  return acceptance ? { ...acceptance, connected: hasSuccessfulTransfer(conversation) } : undefined;
}

function liveContactMessages(conversation: ElevenLabsConversation): string[] {
  if (
    conversation.has_user_audio === false ||
    isRecordingOrScreeningArtifact(conversation.transcript ?? [], conversation.analysis?.transcript_summary ?? "")
  ) {
    return [];
  }

  const transcript = conversation.transcript ?? [];
  const mailboxIndexes = new Set([...completedMailboxGreetings(transcript).values()].flatMap(greeting => greeting.indexes));
  return transcript.flatMap(({ role, message }, index) =>
    role === "user" && typeof message === "string" && !mailboxIndexes.has(index) ? [message] : [],
  ).filter((message) =>
    hasMeaningfulSpokenContent(message) &&
    !isRecordingTimerEvent(message) &&
    !isCompletedRecordedMailboxGreeting(message) &&
    !/^\s*\[?(?:inaudible|unintelligible|silence|noise)\]?\s*$/i.test(message) &&
    !/\b(?:please leave (?:me |us )?(?:a |your )?message|after the (?:tone|beep)|at the beep|your call has been forwarded|mailbox is full)\b/i.test(message),
  );
}

function hasSubstantiveCallerRequest(conversation: ElevenLabsConversation): boolean {
  return liveContactMessages(conversation).some(message => {
    const text = normalizeText(message);
    if (/\b(?:if you record|my (?:greeting|recording|voicemail) (?:says|said))\b/.test(text)) return false;
    return /\b(?:can|could|would|will) (?:you|yoni) (?:call|text|email|send|transfer|connect|help|explain)\b.{1,140}[?!.]?$/.test(text) ||
      /\b(?:can|could|may) i (?:talk|speak) (?:to|with) yoni\b/.test(text) ||
      /\b(?:please\s+(?:call|text|email|send|transfer|connect|help)|i (?:want|need|would like) (?:your help|help with|to (?:talk|speak) (?:to|with) yoni))\b.{1,140}[?!.]?$/.test(text);
  });
}

export function shouldTreatAsCallEndedByRequest(conversation: ElevenLabsConversation): boolean {
  if (shouldTreatAsDoNotCall(conversation)) return false;
  if (!shouldTreatAsRecordingArtifact(conversation) && !shouldTreatAsVoicemail(conversation)) {
    const live = liveContactMessages(conversation);
    // A bare first response ends this call; a sign-off after a prior request
    // must not replace that callback, information or other protected intent.
    if (live.length === 1 && /^\s*(?:goodbye|bye(?:[ ,]+bye)?)[.!? ]*$/i.test(live[0])) return true;
  }
  if (liveContactMessages(conversation).some(looksLikeCallEndingRequest)) return true;
  if (shouldTreatAsRecordingArtifact(conversation) || shouldTreatAsVoicemail(conversation)) return false;

  const transcript = conversation.transcript ?? [];
  let latestUserIndex = -1;
  for (let index = transcript.length - 1; index >= 0; index -= 1) {
    const item = transcript[index];
    if (item.role === "user" && typeof item.message === "string" && hasMeaningfulSpokenContent(item.message)) {
      latestUserIndex = index;
      break;
    }
  }
  if (latestUserIndex < 0 || !/^\s*(?:please\s+)?cancel(?:\s+please)?[.!?]*\s*$/i.test(transcript[latestUserIndex].message ?? "")) {
    return false;
  }
  const precedingAssistant = [...transcript.slice(0, latestUserIndex)].reverse().find((item) =>
    (item.role === "assistant" || item.role === "agent") && typeof item.message === "string" && hasMeaningfulSpokenContent(item.message));
  const context = normalizeText(precedingAssistant?.message ?? "");
  return !/\b(?:callback|call you back|email|send (?:you )?(?:the )?information|transfer|join (?:this|the) call|yoni)\b/.test(context);
}

export type VoiceContactResult =
  | "do_not_call"
  | "call_end_requested"
  | "call_ended_by_request"
  | "contact_request_review"
  | "interested_followup_review"
  | "deferred_contact"
  | "not_short_sale"
  | "already_working_with_negotiator"
  | "answered_not_interested";

export function hasConfirmedInformationRequestAfterAbandonedTransfer(conversation: ElevenLabsConversation): boolean {
  if (conversation.status !== "done" || !(Number(conversation.metadata?.call_duration_secs) > 0)) return false;
  const turns = conversation.transcript ?? [];
  const abandoned = turns.findIndex(turn => turn.tool_results?.some(result =>
    result.tool_name === "live_transfer_requested" && result.is_error === true &&
    result.result_value === "Tool execution was abandoned due to user input"));
  if (abandoned < 0) return false;

  const laterTurns = turns.slice(abandoned + 1);
  const callIndex = laterTurns.findIndex(turn => turn.tool_calls?.some(call =>
    call.tool_name === "information_requested" && typeof call.request_id === "string" && call.request_id));
  if (callIndex < 0) return false;

  const priorSpeech = laterTurns.slice(0, callIndex).filter(turn => hasMeaningfulSpokenContent(turn.message ?? ""));
  const [request, recap, answer] = priorSpeech.slice(-3);
  const liveMessages = new Set(liveContactMessages(conversation));
  if (request?.role !== "user" || !request.message || !liveMessages.has(request.message) ||
      !/\b(?:please |can you |could you |would you )(?:send|email)\b.{0,120}\b(?:email|information|details|packet|agreement)\b/i.test(request.message) ||
      !["assistant", "agent"].includes(recap?.role ?? "") ||
      !/\bbest email\b.*\?\s*$/i.test(recap?.message ?? "") ||
      answer?.role !== "user" || !isSimplePositiveResponse(answer.message ?? "")) return false;

  const call = laterTurns[callIndex].tool_calls?.find(tool => tool.tool_name === "information_requested");
  const email = String(readToolCallParameters(call ?? {}).email ?? "").trim().toLowerCase();
  const spoken = normalizeText(recap?.message ?? "").replace(/\s+at\s+/g, "@").replace(/\s+dot\s+/g, ".");
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) ||
      !spoken.split(/[\s,;?!]+/).includes(email)) return false;

  if (laterTurns.slice(callIndex + 1).some(turn => turn.role === "user" && turn.message &&
      /\b(?:cancel|never mind|no longer|wrong email|different email|(?:don't|do not) (?:email|send|contact))\b/i.test(normalizeText(turn.message)))) return false;
  return laterTurns.slice(callIndex).some(turn => turn.tool_results?.some(result => {
    if (result.tool_name !== "information_requested" || !call?.request_id || result.request_id !== call.request_id ||
        result.is_error !== false || result.is_blocked !== false || typeof result.result_value !== "string") return false;
    try {
      const receipt = JSON.parse(result.result_value);
      return receipt?.ok === true && receipt.requestCaptured === true && receipt.email?.toLowerCase() === email;
    } catch {
      return false;
    }
  }));
}

export function getVoiceContactRequestResult(conversation: ElevenLabsConversation): VoiceContactResult | undefined {
  if (shouldTreatAsDoNotCall(conversation) || shouldTreatAsScreeningAssistedDoNotCall(conversation)) {
    return "do_not_call";
  }
  if (shouldTreatAsDeferredContact(conversation)) {
    return "deferred_contact";
  }
  if (shouldTreatAsPositiveNeedsAnswer(conversation)) {
    return "interested_followup_review";
  }
  if (shouldTreatAsCallEndedByRequest(conversation)) {
    return "call_end_requested";
  }

  const transferReview = getUnconsentedTransferReviewResult(conversation);
  if (transferReview) {
    // A later confirmed email-only request is stronger than an interrupted
    // transfer review. The ordinary information pipeline keeps its own approval.
    return hasConfirmedInformationRequestAfterAbandonedTransfer(conversation) ? undefined : transferReview;
  }

  const summary = conversation.analysis?.transcript_summary ?? "";
  if (
    !shouldTreatAsRecordingArtifact(conversation) &&
    !shouldTreatAsVoicemail(conversation) &&
    (looksLikeDoNotCall(summary) || looksLikeCallEndingRequest(summary) ||
      (hasToolCall(conversation, "not_interested") && liveContactMessages(conversation).length === 0))
  ) {
    return "contact_request_review";
  }
  return undefined;
}

export function classifyElevenLabsNotInterested(conversation?: ElevenLabsConversation): VoiceContactResult {
  if (!conversation) {
    return "contact_request_review";
  }

  const contactResult = getVoiceContactRequestResult(conversation);
  if (contactResult) {
    return contactResult;
  }

  // Tool arguments and provider summaries are model-generated, not caller
  // consent. Sales dispositions also need actual intelligible caller words.
  const callerOnly = { transcript: liveContactMessages(conversation).map((message) => ({ role: "user", message })) };
  if (shouldTreatAsDeferredContact(callerOnly)) {
    return "deferred_contact";
  }
  if (shouldTreatAsNotShortSale(callerOnly)) {
    return "not_short_sale";
  }
  if (shouldTreatAsAlreadyHasShortSaleHelp(callerOnly)) {
    return "already_working_with_negotiator";
  }
  if (shouldTreatAsNotInterested(callerOnly) || /\b(?:no thanks|all set)\b/i.test(userMessages(callerOnly).join(" "))) {
    return "answered_not_interested";
  }
  return "contact_request_review";
}

export async function getElevenLabsNotInterestedEvidence(conversationId: string): Promise<ElevenLabsConversation> {
  return fetchConversation(conversationId, 2_500);
}

export function isElevenLabsContactEvidenceBound(
  conversation: ElevenLabsConversation,
  expected: { rowNumber: number; callAttemptNumber: number; matchesKnownCallContext: boolean },
): boolean {
  const variables = conversation.conversation_initiation_client_data?.dynamic_variables ?? {};
  const rowNumber = readDynamicNumber(variables, "rowNumber");
  const callAttemptNumber = readDynamicNumber(variables, "callAttemptNumber");
  if ((rowNumber !== undefined && rowNumber !== expected.rowNumber) ||
    (callAttemptNumber !== undefined && callAttemptNumber !== expected.callAttemptNumber)) {
    return false;
  }
  return expected.matchesKnownCallContext ||
    (rowNumber === expected.rowNumber && callAttemptNumber === expected.callAttemptNumber);
}

export function buildVoiceContactOutcomeUpdates(
  callResult: VoiceContactResult,
  conversation?: ElevenLabsConversation,
): SheetUpdateRequest {
  const updates: SheetUpdateRequest = {
    callResult,
    responseStatus: buildVoiceResponseStatus(callResult),
    ...(["do_not_call", "not_short_sale", "already_working_with_negotiator", "answered_not_interested"].includes(callResult)
      ? { leadStatusCode: "R" } : {}),
    ...(callResult === "interested_followup_review" ? { leadStatusCode: "Y" } : {}),
    ...(["call_end_requested", "call_ended_by_request", "contact_request_review"].includes(callResult) ? {} : {
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
    }),
  };
  if (callResult === "call_end_requested" || callResult === "call_ended_by_request") {
    updates.liveTransferRequested = "";
  }
  if (!["call_end_requested", "call_ended_by_request"].includes(callResult) || !conversation) {
    return updates;
  }

  const transcript = conversation.transcript ?? [];
  const stopIndex = transcript.findIndex((item) => item.role === "user" && looksLikeCallEndingRequest(item.message ?? ""));
  const prior = { transcript: transcript.slice(0, stopIndex) };
  const callbackConsent = getExplicitCallbackConsent(conversation);
  const callerText = userMessages(conversation).join(" ");
  if (!callbackConsent && /\b(?:cancel (?:that |the |my )?(?:callback|call back)|no callback|no call back|(?:do not|don't|dont) (?:have (?:him|yoni) )?call (?:me )?back)\b/i.test(callerText)) {
    updates.callbackRequested = "";
    updates.callbackTime = "";
  }

  // Retain an already requested callback as history, without creating a new
  // notification or automatic call. A bare closing does not revoke it.
  if (callbackConsent) {
    updates.callbackRequested = "yes";
    if (callbackConsent.callbackTime !== "unspecified") updates.callbackTime = callbackConsent.callbackTime;
  }
  if (hasSuccessfulTransfer(prior)) {
    updates.liveTransferRequested = "yes";
    updates.liveTransferCompleted = "yes";
  }
  return updates;
}

type PersistVoiceContactOutcomeDependencies = {
  directSheetUpdate?: typeof updateVoiceLeadRow;
  appsScriptPost?: typeof axios.post;
};

async function persistDirectVoiceContactOutcome(
  payload: SheetUpdateRequest,
  directSheetUpdate: typeof updateVoiceLeadRow,
): Promise<void> {
  const fields = await directSheetUpdate(Number(payload.rowNumber), payload);
  if (!fields.some((field) => field.endsWith(":callResult") ||
      (payload.voiceTerminalReceipt && field === "AP:voiceTerminalReceipt_verified"))) {
    throw new Error("Direct terminal voice outcome write was not acknowledged");
  }
}

export async function persistVoiceContactOutcome(
  payload: SheetUpdateRequest,
  dependencies: PersistVoiceContactOutcomeDependencies = {},
): Promise<void> {
  if (!Number.isInteger(payload.rowNumber) || Number(payload.rowNumber) < 2) {
    throw new Error("A valid lead row is required for a terminal voice outcome");
  }
  const directSheetUpdate = dependencies.directSheetUpdate ?? updateVoiceLeadRow;
  const appsScriptPost = dependencies.appsScriptPost ?? axios.post;

  if (payload.voiceTerminalReceipt || !config.googleAppsScript.webhookUrl) {
    await persistDirectVoiceContactOutcome(payload, directSheetUpdate);
    return;
  }

  // Preserve the configured transport, but do not mistake a relay's HTTP 200
  // (or the shared client's void return) for a confirmed terminal write.
  let relayError: unknown;
  try {
    const response = await appsScriptPost(config.googleAppsScript.webhookUrl, {
      ...(config.googleAppsScript.token ? { token: config.googleAppsScript.token } : {}),
      ...payload,
    }, {
      timeout: 10_000,
      headers: {
        "Content-Type": "application/json",
        ...(config.googleAppsScript.token ? { "X-Crisp-Token": config.googleAppsScript.token } : {}),
      },
    });
    const receipt = response.data as { ok?: boolean; rowNumber?: number; fieldsWritten?: unknown } | undefined;
    const fields = receipt?.fieldsWritten;
    const required = [":callResult", ":call_eligible", ":call_time_bucket", ":call_scheduled_for"];
    if (receipt?.ok !== true || receipt.rowNumber !== payload.rowNumber || !Array.isArray(fields) ||
      !required.every((suffix) => fields.some((field) => typeof field === "string" && field.endsWith(suffix)))) {
      throw new Error("Terminal voice outcome relay receipt is unconfirmed");
    }
    return;
  } catch (error) {
    relayError = error;
    logger.error("Terminal voice outcome relay failed; trying direct Sheets fallback", {
      rowNumber: payload.rowNumber,
      callAttemptNumber: payload.callAttemptNumber,
      callResult: payload.callResult,
      message: error instanceof Error ? error.message : String(error),
    });
  }

  try {
    await persistDirectVoiceContactOutcome(payload, directSheetUpdate);
    logger.info("Terminal voice outcome persisted by direct Sheets fallback", {
      rowNumber: payload.rowNumber,
      callAttemptNumber: payload.callAttemptNumber,
      callResult: payload.callResult,
    });
  } catch (directError) {
    const relayMessage = relayError instanceof Error ? relayError.message : String(relayError);
    const directMessage = directError instanceof Error ? directError.message : String(directError);
    throw new Error(`Terminal voice outcome persistence failed after relay failure (${relayMessage}): ${directMessage}`);
  }
}

function declinedServiceAfterIdentityClarification(conversation: ElevenLabsConversation): boolean {
  const messages = conversation.transcript ?? [];
  const liveMessages = new Set(liveContactMessages(conversation));
  return messages.some((item, index) => {
    if ((item.role !== "assistant" && item.role !== "agent") ||
        !(MAYA_SERVICE_CHECK.test(item.message ?? "") || /\bwould help with\b.{0,100}\bbe useful\b/i.test(item.message ?? ""))) return false;
    // An identity answer does not consume the pending service question.
    const next = messages.slice(index + 1).filter(turn => turn.message && hasMeaningfulSpokenContent(turn.message)).slice(0, 3);
    const [question, identity, refusal] = next;
    if (question?.role !== "user" || !question.message || !liveMessages.has(question.message) ||
        (identity?.role !== "assistant" && identity?.role !== "agent") || !identity.message ||
        refusal?.role !== "user" || !refusal.message || !liveMessages.has(refusal.message)) return false;
    const asksIdentity = /\bwho\b.{0,40}\b(?:speaking|calling|this|you)\b|\b(?:are you|is this)\b.{0,35}\b(?:ai|bot|robot|automated|human|real person)\b/i.test(question.message);
    const answersIdentity = identity.message.length <= 180 && !identity.message.includes("?") &&
      /\b(?:i['’]?m|i am|this is)\b.{0,65}\b(?:maya|crisp|ai|assistant)\b/i.test(identity.message);
    const answer = normalizeText(refusal.message).replace(/^(?:(?:uh+|oh)[, ]*)/, "");
    return asksIdentity && answersIdentity &&
      /^(?:no|nope)[, ]+(?:(?:i['’]?m|i am|we['’]?re|we are) (?:okay|ok|good|fine|all set)|thanks|thank you)(?:[, ]+(?:thanks|thank you))?[.! ]*$/.test(answer);
  });
}

function confirmedListingWithExplicitServiceDecline(conversation: ElevenLabsConversation): boolean {
  const messages = conversation.transcript ?? [];
  const liveMessages = new Set(liveContactMessages(conversation));
  return messages.some((item, index) => {
    if ((item.role !== "assistant" && item.role !== "agent") ||
        !(MAYA_LISTING_CHECK.test(item.message ?? "") || /\bis\b.{0,120}\byour listing\b/i.test(item.message ?? "") ||
          /\bdo you (?:have|handle)\b.{0,80}\b(?:this|that|the)?\s*listing\b/i.test(item.message ?? ""))) return false;
    const next = messages.slice(index + 1).find(turn =>
      turn.role === "user" && typeof turn.message === "string" && hasMeaningfulSpokenContent(turn.message));
    if (!next?.message || (!liveMessages.has(next.message) && !hasLiveHumanAfterAutomatedScreening(conversation))) return false;
    const answer = normalizeText(next.message).replace(/[.!?]+/g, " ").replace(/\s+/g, " ").trim();
    if (/^(?:yes|yeah|yep|it is)(?:[, ]+it is)?[, ]+(?:but|and)\b/.test(answer) &&
        /\b(?:i|we) know how to (?:do|handle) short sales\b/.test(answer) &&
        /\b(?:certified|experienced)\b/.test(answer) &&
        /\b(?:thank you anyway|no thanks|not interested)\b/.test(answer)) return true;
    return /^(?:yes|yeah|yep|it is|i do|that is mine|that's mine)[, ]+(?:but|and)[, ]+(?:(?:i'm|i am|we're|we are) (?:good|all set|fine|okay|ok)|no thanks|not interested|(?:i|we) (?:do not|don't|dont) need (?:(?:any|your) )?help)(?:[, ]+(?:thanks|thank you))?$/.test(answer);
  });
}

export function shouldTreatAsNotInterested(conversation: ElevenLabsConversation): boolean {
  const messages = conversation.transcript ?? [];
  const confirmedListingDecline = confirmedListingWithExplicitServiceDecline(conversation);
  const directPoliteRefusal = messages.some((item, index) =>
    item.role === "user" &&
    /^no[, ]+(?:thanks|thank you)[.!? ]*$/i.test((item.message ?? "").trim()) &&
    !MAYA_JOIN_CHECK.test(messages.slice(0, index).reverse().find(turn => hasMeaningfulSpokenContent(turn.message ?? ""))?.message ?? "") &&
    messages.slice(0, index).some((prior) =>
      (prior.role === "assistant" || prior.role === "agent") &&
      typeof prior.message === "string" && hasMeaningfulSpokenContent(prior.message)));
  if (
    (shouldTreatAsRecordingArtifact(conversation) && !directPoliteRefusal && !confirmedListingDecline) ||
    shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) ||
    shouldTreatAsDeferredContact(conversation) ||
    getExplicitCallbackConsent(conversation)
  ) {
    return false;
  }

  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);
  const liveMessages = new Set(liveContactMessages(conversation));
  const declineTurns = messages.filter(turn => hasMeaningfulSpokenContent(turn.message ?? ""));
  const decline = declineTurns.filter(turn => turn.role === "user" &&
    !/^(?:(?:oh|ok(?:ay)?|thank you|thanks|goodbye|bye)[.!?, ]*)+$/.test(normalizeText(turn.message ?? ""))).at(-1);
  const offer = decline && declineTurns[declineTurns.indexOf(decline) - 1];
  const offerText = normalizeText(offer?.message ?? "");
  const contextualClosingRefusal = decline?.message && liveMessages.has(decline.message) &&
    (offer?.role === "assistant" || offer?.role === "agent") && !decline.message.includes("?") && (
      (/\bwe help with short[- ]sale lender paperwork\b.{0,140}\bis\b.{1,120}\byour listing\?$/.test(offerText) &&
        /^(?:(?:i|we) )?(?:do not|don't) need (?:the |any |your )?help(?:[,.! ]+(?:thank you|thanks))?[.! ]*$/.test(normalizeText(decline.message))) ||
      ((MAYA_SERVICE_CHECK.test(offerText) || /\bwould help with lender paperwork or calls be useful for this listing\?$/.test(offerText)) &&
        /^i (?:do not|don't) think so(?:[,.! ]+(?:thank you|thanks))?[.! ]*$/.test(normalizeText(decline.message)))
    );
  const serviceWasOffered = messages.some(item => ["agent", "assistant"].includes(item.role ?? "") &&
    (MAYA_SERVICE_CHECK.test(item.message ?? "") || /\bwould help with lender paperwork or calls be useful\b/i.test(item.message ?? "")));
  const lastSubstantiveCallerTurn = liveContactMessages(conversation).map(normalizeText).filter(message =>
    !/^(?:(?:oh|ok(?:ay)?|thank you|thanks|goodbye|bye)[.!?, ]*)+$/.test(message)).at(-1) ?? "";
  const terminalServiceRefusal = serviceWasOffered &&
    isExplicitServiceRefusalText(lastSubstantiveCallerTurn);
  const crispServiceContextDecline = messages.some((item, index) => {
    if ((item.role !== "assistant" && item.role !== "agent") || !item.message ||
        !/\bcrisp short sales\b/i.test(item.message) ||
        !/\bshort[- ]sale\b.{0,80}\b(?:lender|paperwork|listing)\b/i.test(item.message)) return false;
    const next = messages.slice(index + 1).find(turn =>
      turn.role === "user" && turn.message && liveMessages.has(turn.message) && hasMeaningfulSpokenContent(turn.message));
    if (!next?.message || next.message.includes("?")) return false;
    const answer = normalizeText(next.message).replace(/[.!]+$/g, "").trim();
    return /^(?:i(?:'m| am) good to go(?:,? but i appreciate (?:the )?outreach)?|it(?:'s| is) all good)(?:,? (?:thanks|thank you))?$/.test(answer);
  });
  const contextualServiceDecline = messages.some((item, index) => {
    if ((item.role !== "assistant" && item.role !== "agent") || !item.message) return false;
    const question = normalizeText(item.message);
    const helpQuestion = MAYA_SERVICE_CHECK.test(question) || /\bwould help with\b.{0,100}\bbe useful\b/.test(question);
    const spanishHelpQuestion = /\bte gustar[ií]a ayuda con\b.{0,120}\b(?:papeleo|tr[aá]mites|llamadas)\b/.test(question);
    const priorHelpQuestion = messages.slice(0, index).some(prior =>
      (prior.role === "assistant" || prior.role === "agent") &&
      (MAYA_SERVICE_CHECK.test(prior.message ?? "") || /\bwould help with\b.{0,100}\bbe useful\b/i.test(prior.message ?? "")));
    const clarification = priorHelpQuestion && (
      /\bwould (?:that|this) help on (?:this|the) file\?/.test(question) ||
      (/\bwe help (?:collect|prepare)\b.{0,100}\b(?:documents?|paperwork|lender|bank)\b/.test(question) &&
        /\bwould you like\b/.test(question)));
    if (!helpQuestion && !spanishHelpQuestion && !clarification) return false;
    // Never borrow a No from a later assistant question, a recording or a callback request.
    for (const next of messages.slice(index + 1)) {
      if (!next.message || !hasMeaningfulSpokenContent(next.message)) continue;
      if (next.role !== "user" || !liveMessages.has(next.message)) return false;
      const answer = normalizeText(next.message).replace(/^(?:(?:u[hm]+|oh|n-)[, ]*)/, "");
      if (helpQuestion && /^(?:no|nope)[, ]+it(?:['’]s| is) fine(?:[,.! ]+(?:thanks|thank you))?[.! ]*$/.test(answer)) return true;
      // A direct answer naming active short-sale coverage closes this offer.
      // A domain with no short-sale meaning or a compound request does not.
      if (helpQuestion && /^(?:no[, ]+)?(?:i(?:'m| am)|we(?:'re| are)) (?:already )?(?:using|working with) (?:shortsale\.co|(?:a|an|our|my) (?:own )?short[- ]sale (?:coordinator|negotiator|processor))(?:[,. ]+(?:thanks|thank you))?[.! ]*$/.test(answer)) return true;
      if (helpQuestion && /^no[, ]+(?:i|we)(?:'ve| have)? already (?:have |got )?(?:contacts?|a contact) (?:with|at) (?:the |my |our )?(?:bank|lender)\b/.test(answer) &&
          !/\?|\bbut\b(?! so far\b)|\b(?:call me|call us|call back|can you|could you|would you|i (?:want|need|would like))\b/.test(answer)) return true;
      if (/^(?:no|nope)[, ]+(?:i think )?(?:we're|we are) (?:good|all set|fine)[.!? ]*$/.test(answer)) return true;
      if (/^(?:no[, ]+)?(?:we're|we are) all good(?: on (?:it|this|that|the file))?(?:[,.!? ]+(?:thanks|thank you))?[.!? ]*$/.test(answer)) return true;
      if (helpQuestion && /^(?:no|nope)[,; ]+(?:(?:a|an|the) )?(?:(?:signed|purchase) )?(?:contract|offer|buyer) would be (?:useful|helpful)(?:[,.! ]+(?:thanks|thank you))?[.! ]*$/.test(answer)) return true;
      return /^(?:no|nope)(?:[, ]+(?:that['’]?s (?:okay|ok)|i(?:['’]m| am) (?:(?:doing|handling) (?:everything|it|this|the file)|okay|ok|good|fine|all set)))?(?:[,.!? ]+(?:thanks|thank you))?[.!? ]*$/.test(answer);
    }
    return false;
  });
  const directServiceRefusal = liveContactMessages(conversation).some((message) => {
    const callerText = normalizeText(message);
    return (
      /\b(?:i|we)\s+(?:do not|don't|dont)\s+(?:believe|think)?\s*(?:i|we)?\s*(?:need|want)\s+(?:any\s+)?(?:help|assistance|services?)\b/.test(callerText) ||
      /\b(?:i|we)\s+(?:have|got)\s+(?:a\s+)?(?:pretty\s+)?clear\s+(?:cut\s+)?plan\b/.test(callerText)
    );
  });
  const completedHelpDecline = messages.some((item, index) => {
    if ((item.role !== "assistant" && item.role !== "agent") || typeof item.message !== "string") {
      return false;
    }
    const question = normalizeText(item.message);
    if (MAYA_JOIN_CHECK.test(question)) return false;
    const asksWhetherServiceIsNeeded = MAYA_SERVICE_CHECK.test(question) ||
      /\bdoes (?:that|this) sound like\b.{0,60}\b(?:need|useful|helpful|beneficial)\b/.test(question);
    if (
      !(
        /\b(?:would you like|do you want|do you need|anything else i can assist|specific questions|something you'd like|any part|you need|need help)\b/.test(
          question,
        ) ||
        /\bwould help with\b.*\bbe useful\b/.test(question) ||
        /\bhelp with\b.*\bwould be useful\b/.test(question) ||
        asksWhetherServiceIsNeeded
      ) ||
      !/\b(?:help|assist|details|questions|services?|need)\b/.test(question)
    ) {
      return false;
    }
    const next = messages.slice(index + 1).find(
      (next) => typeof next.message === "string" && hasMeaningfulSpokenContent(next.message),
    );
    const answer = next?.role === "user" ? next : undefined;
    return Boolean(
      answer?.message &&
        /^(?:(?:uh+|oh)[, ]*)?(?:no(?:[, ]+not today)?|not right now|no[, ]+(?:thanks|thank you)|no[, ]+that['’]?s (?:okay|ok)|nothing right now)[.!?]*$/i.test(answer.message.trim()),
    );
  });
  const declinedOpeningPermission = messages.some((item, index) => {
    if ((item.role !== "assistant" && item.role !== "agent") || typeof item.message !== "string") {
      return false;
    }
    const question = normalizeText(item.message);
    if (!/\b(?:is it okay if i ask|may i ask|can i ask|got a quick second)\b/.test(question)) {
      return false;
    }
    const next = messages.slice(index + 1).find(
      (next) => typeof next.message === "string" && hasMeaningfulSpokenContent(next.message),
    );
    const answer = next?.role === "user" ? next : undefined;
    return Boolean(answer?.message && /^(?:uh+[, ]*)?(?:no|no[, ]+thanks|not interested)[.!?]*$/i.test(answer.message.trim()));
  });
  return (
    shouldTreatAsAlreadyHasShortSaleHelp(conversation) ||
    confirmedListingDecline ||
    directServiceRefusal ||
    terminalServiceRefusal ||
    crispServiceContextDecline ||
    Boolean(contextualClosingRefusal) ||
    directPoliteRefusal ||
    declinedServiceAfterIdentityClarification(conversation) ||
    contextualServiceDecline ||
    completedHelpDecline ||
    declinedOpeningPermission ||
    text.includes("not interested") ||
    text.includes("has it handled") ||
    text.includes("have it handled") ||
    text.includes("already have someone handling") ||
    text.includes("already handling it") ||
    text.includes("already working with an attorney") ||
    text.includes("already working with attorney") ||
    text.includes("already working with a negotiator") ||
    text.includes("already working with negotiator") ||
    text.includes("already have a specialist") ||
    text.includes("already got someone handling") ||
    text.includes("already got it handled")
  );
}

function hasAcknowledgedWrongPerson(conversation: ElevenLabsConversation): boolean {
  if (conversation.has_user_audio !== true || shouldTreatAsRecordingArtifact(conversation) ||
      shouldTreatAsVoicemail(conversation)) return false;
  const spoken = (conversation.transcript ?? []).filter(turn => hasMeaningfulSpokenContent(turn.message ?? ""));
  return spoken.some((turn, index) => {
    const text = normalizeText(turn.message ?? "");
    const next = spoken[index + 1];
    if (turn.role !== "user" ||
        !/\b(?:i'm|i am) not (?:that (?:[a-z'-]+ ){0,4}person|the (?:person|one) you(?:'re| are) (?:calling|looking for))\b/.test(text) ||
        /\b(?:said|says|asked|pretend|if)\b/.test(text) ||
        (next?.role !== "agent" && next?.role !== "assistant") ||
        !/^(?:(?:oh[,. ]+)?sorry[,!. ]+)?i (?:reached|have reached|called) (?:the wrong (?:person|contact|number)\b|the(?:\.{2,}|…|—)\s*$)/i.test(next.message ?? "")) {
      return false;
    }
    return !spoken.slice(index + 2).some(later => later.role === "user" &&
      /\b(?:this is|i am|i'm|you (?:did|do) have)\b.{0,40}\b(?:the (?:right person|listing agent)|my listing)\b/i.test(later.message ?? ""));
  });
}

export function shouldTreatAsWrongListingContact(
  conversation: ElevenLabsConversation, expected: { firstName?: string; lastName?: string } = {},
): boolean {
  if (shouldTreatAsRecordingArtifact(conversation) || shouldTreatAsVoicemail(conversation)) return false;
  const messages = conversation.transcript ?? [];
  // A bare name alone is ambiguous. Require both identity mismatch and Maya's
  // explicit acknowledgment, with no later speech that could correct either.
  const spoken = messages.filter(turn => hasMeaningfulSpokenContent(turn.message ?? ""));
  const [pickup, acknowledgment] = spoken;
  const name = pickup?.role === "user" && normalizeText(pickup.message ?? "")
    .match(/^(?:(?:this is|i am|i'm) )?([a-z][a-z'-]+) ([a-z][a-z'-]+)[.!]?$/);
  if (conversation.has_user_audio === true && spoken.length === 2 && name &&
      expected.firstName && expected.lastName &&
      !matchesReviewedFirstName(name[1], normalizeText(expected.firstName)) &&
      !nameSoundsSimilar(name[2], expected.lastName) &&
      ["agent", "assistant"].includes(acknowledgment?.role ?? "") &&
      /^(?:sorry[,. ]+)?i (?:reached|have reached) the wrong contact\b/i.test(acknowledgment.message ?? "")) {
    return true;
  }
  for (let index = 0; index < messages.length; index += 1) {
    const item = messages[index];
    if ((item.role !== "assistant" && item.role !== "agent") ||
        !(MAYA_LISTING_CHECK.test(item.message ?? "") || /\b(?:is\b.{1,140}\byour listing|do you have the listing at (?:that|this) address)\?/i.test(item.message ?? ""))) continue;
    const answerIndex = messages.slice(index + 1).findIndex((next) =>
      next.role === "user" && typeof next.message === "string" && hasMeaningfulSpokenContent(next.message));
    if (answerIndex < 0) continue;
    const absoluteAnswerIndex = index + 1 + answerIndex;
    const answer = normalizeText(messages[absoluteAnswerIndex].message ?? "")
      .replace(/[.!?]+/g, " ").replace(/\s+/g, " ").trim();
    if (!/^(?:(?:uh|um),? )?(?:no(?:,? i (?:do not|don't))?|nope|not mine|not ours|that is not mine|that's not mine)$/.test(answer)) continue;
    const acknowledgment = messages.slice(absoluteAnswerIndex + 1).find((next) =>
      (next.role === "assistant" || next.role === "agent") &&
      typeof next.message === "string" && hasMeaningfulSpokenContent(next.message));
    if (acknowledgment?.message &&
        /\b(?:wrong contact|thanks for correcting me|not your listing)\b/i.test(acknowledgment.message)) return true;
  }
  return false;
}

export function shouldTreatAsVoicemail(conversation: ElevenLabsConversation): boolean {
  if (hasTerminalRecordedMailbox(conversation.transcript ?? [])) return true;
  if (completedMailboxGreetings(conversation.transcript ?? []).size > 0) {
    // A later genuine human supersedes the recording, but never erase an actual delivered message.
    if (!isRecordingOrScreeningArtifact(conversation.transcript ?? []) && !usedVoicemailDetectionTool(conversation)) return false;
    return true;
  }
  if (usedVoicemailDetectionTool(conversation)) {
    return true;
  }

  if (hasUnavailableVoicemailMailbox(conversation)) {
    return true;
  }

  if (hasFirstPersonVoicemailGreeting(conversation)) {
    return true;
  }

  if (hasTruncatedFirstPersonCallbackGreeting(conversation)) {
    return true;
  }

  // Earlier menu instructions mentioning voicemail cannot erase the live
  // office listener who joined afterward. Strong terminal mailbox evidence
  // above retains its precedence.
  if (hasLiveHumanGatekeeperEvidence(conversation)) return false;

  // An assistant's offer to leave a message is not evidence of a mailbox.
  const callerWords = userMessages(conversation).filter(hasMeaningfulSpokenContent);
  const text = normalizeText(callerWords.length ? callerWords.join(" ") : conversation.analysis?.transcript_summary ?? "");
  return (
    text.includes("voicemail") ||
    text.includes("voice mail") ||
    text.includes("answering machine") ||
    /\bmailbox is full\b/.test(text) ||
    /\bmailbox (?:cannot|can't) accept (?:any )?messages\b/.test(text) ||
    text.includes("leave a message") ||
    text.includes("left a message") ||
    text.includes("after the tone") ||
    text.includes("at the beep")
  );
}

function hasTruncatedFirstPersonCallbackGreeting(conversation: ElevenLabsConversation): boolean {
  const hasAssistantSpeech = (conversation.transcript ?? []).some(
    (item) => (item.role === "assistant" || item.role === "agent") &&
      typeof item.message === "string" && hasMeaningfulSpokenContent(item.message),
  );
  if (hasAssistantSpeech) return false;

  const spokenUserTurns = userMessages(conversation).filter(hasMeaningfulSpokenContent);
  if (spokenUserTurns.length !== 1) return false;
  const text = normalizeText(spokenUserTurns[0]);
  return /^(?:(?:hi|hello)[, ]+)?(?:this is|you(?:'ve| have) reached)\s+[a-z][a-z'-]*(?:\s+[a-z][a-z'-]*){0,3}\b/.test(text) &&
    /\bi(?:'ll| will) call you back (?:shortly|soon|as soon as i can)\b/.test(text) &&
    /\b(?:thanks|thank you)\b[.! ]*$/.test(text);
}

function hasFirstPersonVoicemailGreeting(conversation: ElevenLabsConversation): boolean {
  return userMessages(conversation).some((message) => {
    const text = normalizeText(message);
    const firstPersonIntroduction = /^(?:(?:hi|hello|aloha|good (?:morning|afternoon|evening))[\s,.!?-]+)?(?:this is|you(?:'ve| have) reached)\s+[a-z][a-z'-]*(?:\s+[a-z][a-z'-]*){0,3}\b/.test(text);
    const leaveContactInstruction = /\b(?:please|kindly)?\s*leave\s+(?:me\s+)?(?:your\s+)?(?:name|number|phone number|contact information|details?|message)\b/.test(text);
    const emailInstruction = /\b(?:please\s+)?(?:email me|send me an email|contact me by email|reach me by email|send (?:the|your|that|this) (?:information|info|details?) (?:to|by) email)\b/.test(text);
    const textInstruction = /\b(?:please\s+)?(?:text (?:me|us|this number|the number)|send (?:me|us) (?:a )?text(?: message)?|leave (?:me|us) (?:a )?(?:brief )?text message)\b/.test(text);
    const unavailableOrReturnCue = /\b(?:sorry i missed your call|can't (?:answer|take) (?:the |your )?call|cannot (?:answer|take) (?:the |your )?call|away from (?:my )?phone|not available|i(?:'ll| will) (?:call|get) (?:you )?back|return your call|get back to you)\b/.test(text);
    const reachedGreeting = /^(?:(?:hi|hello|aloha)[\s,.!?-]+)?you(?:'ve| have) reached\b/.test(text);
    const recordedSignoff = /\b(?:thanks|thank you|goodbye|have a (?:great|good|nice) day)\b[.! ]*$/.test(text);
    return firstPersonIntroduction && (
      (leaveContactInstruction && unavailableOrReturnCue) ||
      (emailInstruction && (unavailableOrReturnCue || reachedGreeting || recordedSignoff)) ||
      (textInstruction && unavailableOrReturnCue)
    );
  });
}

function hasUnavailableVoicemailMailbox(conversation: ElevenLabsConversation): boolean {
  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);
  const mailbox = String.raw`(?:voicemail box|voice mail box|mailbox)`;
  return (
    new RegExp(String.raw`\b${mailbox} (?:has not|hasn't) been (?:set up|initialized)\b`).test(text) ||
    new RegExp(String.raw`\b${mailbox} (?:is not|isn't) (?:set up|initialized)\b`).test(text) ||
    new RegExp(String.raw`\b${mailbox} (?:is )?(?:currently )?unavailable to receive (?:any )?messages\b`).test(text) ||
    new RegExp(String.raw`\b${mailbox} (?:is )?(?:currently )?full\b`).test(text) ||
    new RegExp(String.raw`\b${mailbox} (?:cannot|can't|isn't able to) accept (?:any )?messages\b`).test(text)
  );
}

export function getVoicemailOrNoAnswerCallResult(
  conversation: ElevenLabsConversation,
  callAttemptNumber: number,
): "voicemail_left" | "voicemail_reached" | "voicemail_reached_final_attempt" | "no_answer_first_attempt" | "no_response_second_attempt" | undefined {
  const voicemailDetected = shouldTreatAsVoicemail(conversation);
  if (!voicemailDetected && !shouldTreatAsNoAnswer(conversation)) {
    return undefined;
  }
  if (callAttemptNumber > 1) {
    return voicemailDetected ? "voicemail_reached_final_attempt" : "no_response_second_attempt";
  }
  if (!voicemailDetected) {
    return "no_answer_first_attempt";
  }
  return hasDeliveredVoicemailMessage(conversation) ? "voicemail_left" : "voicemail_reached";
}

export type AuthoritativeTerminalCallResult =
  | "do_not_call"
  | "identity_mismatch_voicemail"
  | "voicemail_left"
  | "voicemail_reached"
  | "voicemail_reached_final_attempt"
  | "no_answer_first_attempt"
  | "no_response_second_attempt"
  | "human_answered_no_response_first_attempt"
  | "human_answered_no_response_final_attempt"
  | "gatekeeper_admin_early_exit"
  | "apparent_human_early_exit"
  | "agent_not_available"
  | "repeated_ivr_review"
  | "wrong_contact"
  | "call_end_requested"
  | "answered_not_interested";

function hasUnansweredOpeningAfterHumanGreeting(conversation: ElevenLabsConversation): boolean {
  if (conversation.has_user_audio === false) return false;
  const transcript = conversation.transcript ?? [];
  const lastCaller = transcript.map(turn => turn.role === "user" &&
    hasMeaningfulSpokenContent(turn.message ?? "") && !isRecordingTimerEvent(turn.message ?? "")).lastIndexOf(true);
  if (lastCaller < 0) return false;
  const greeting = normalizeText(transcript[lastCaller].message ?? "");
  if (!/^(?:(?:hi|hello|hey|good (?:morning|afternoon|evening))[.!?, ]*)?(?:(?:this is [a-z][a-z'-]+(?: [a-z][a-z'-]+)?|[a-z][a-z'-]+ speaking)[.!? ]*)?$/.test(greeting)) {
    return false;
  }
  return transcript.slice(lastCaller + 1).some(turn =>
    (turn.role === "agent" || turn.role === "assistant") &&
    (/\b(?:maya|crisp short sales)\b/i.test(turn.message ?? "") ||
      (conversation.has_response_audio === true && turn.interrupted === true && /^\.{3}$/.test(turn.message ?? ""))));
}

export function getAuthoritativeTerminalCallResult(
  conversation: ElevenLabsConversation,
  callAttemptNumber: number,
  expected: { firstName?: string; lastName?: string; fullName?: string; email?: string } = {},
): AuthoritativeTerminalCallResult | undefined {
  // A live opt-out is stronger than a generic disconnect, wrong-contact,
  // recording, or hangup label and must suppress every later voice attempt.
  if (shouldTreatAsDoNotCall(conversation) || shouldTreatAsScreeningAssistedDoNotCall(conversation)) {
    return "do_not_call";
  }
  if (hasTerminalMailboxDeliveryFailure(conversation.transcript ?? [])) {
    return callAttemptNumber > 1 ? "voicemail_reached_final_attempt" : "voicemail_reached";
  }
  const transcript = conversation.transcript ?? [];
  if (hasTerminalCarrierUnavailable(transcript)) {
    return callAttemptNumber > 1 ? "no_response_second_attempt" : "no_answer_first_attempt";
  }
  if (shouldTreatAsIdentityMismatchVoicemail(
    conversation,
    expected.firstName ?? "",
    expected.lastName ?? "",
    expected.fullName ?? "",
    expected.email ?? "",
  )) return "identity_mismatch_voicemail";

  if (hasScreeningMailboxHandoff(transcript) ||
      (completedMailboxGreetings(transcript).size > 0 && shouldTreatAsVoicemail(conversation)) ||
      (shouldTreatAsRecordedScreenerTerminal(conversation) && getVoicemailDetectionMessage(conversation) &&
        hasDeliveredVoicemailMessage(conversation))) {
    return callAttemptNumber > 1 ? "voicemail_reached_final_attempt" :
      hasDeliveredVoicemailMessage(conversation) ? "voicemail_left" : "voicemail_reached";
  }

  if (hasTerminalRecordedMailbox(transcript)) {
    return callAttemptNumber > 1 ? "voicemail_reached_final_attempt" :
      hasDeliveredVoicemailMessage(conversation) ? "voicemail_left" : "voicemail_reached";
  }
  if (hasTerminalGoogleCallAssistUnavailable(conversation.transcript ?? [])) return "agent_not_available";

  const callerTurns = (conversation.transcript ?? []).filter(item => item.role === "user" && typeof item.message === "string");
  const phoneMenuIndexes = callerTurns.flatMap((item, index) =>
    /\b(?:press|dial)\s+(?:zero|one|two|three|four|five|six|seven|eight|nine|[0-9])\b/i.test(item.message ?? "") ? [index] : []);
  const lastPhoneMenuIndex = phoneMenuIndexes.at(-1) ?? -1;
  const explicitLivePickupAfterMenu = callerTurns.slice(lastPhoneMenuIndex + 1).some(item =>
    /\b(?:this is [a-z][a-z'-]*|[a-z][a-z'-]* speaking|how (?:can|may) i help|yes[, ]+that is my listing)\b/i.test(item.message ?? "") &&
    !/\b(?:press|dial)\s+(?:zero|one|two|three|four|five|six|seven|eight|nine|[0-9])\b/i.test(item.message ?? ""));
  const unresolvedPhoneMenu = phoneMenuIndexes.length > 0 && !explicitLivePickupAfterMenu &&
    (isRecordingOrScreeningArtifact(conversation.transcript ?? []) || phoneMenuIndexes.length >= 2);
  if (unresolvedPhoneMenu && phoneMenuIndexes.length >= 2 &&
      !usedVoicemailDetectionTool(conversation) && !hasDeliveredVoicemailMessage(conversation)) {
    const menuTurns = phoneMenuIndexes.map(index =>
      normalizeText(callerTurns[index].message ?? "").replace(/[^a-z0-9]/g, ""));
    const substantiveTurns = callerTurns.filter(turn => /[a-z0-9]/i.test(turn.message ?? "")).length;
    if (new Set(menuTurns).size === 1 && substantiveTurns === phoneMenuIndexes.length &&
        !(conversation.transcript ?? []).some(turn => turn.role !== "user" && /[a-z0-9]/i.test(turn.message ?? ""))) {
      return "repeated_ivr_review";
    }
  }
  if ((unresolvedPhoneMenu || hasTerminalNonleadPlayback(conversation)) && !usedVoicemailDetectionTool(conversation) && !hasDeliveredVoicemailMessage(conversation)) {
    return "agent_not_available";
  }
  // A recorded screener can offer to take an additional message and thereby
  // trip the generic voicemail detector. The terminal screener artifact is
  // still authoritative unless a live human actually joins afterward.
  if (shouldTreatAsRecordedScreenerTerminal(conversation)) return "agent_not_available";
  const voicemailOrNoAnswer = getVoicemailOrNoAnswerCallResult(conversation, callAttemptNumber);
  if (voicemailOrNoAnswer?.startsWith("voicemail_")) return voicemailOrNoAnswer;
  // Terminal automated screening must outrank any gatekeeper-like wording in
  // the recording (for example "stay on the line" or "try to connect you").
  if (shouldTreatAsRecordingArtifact(conversation)) return "agent_not_available";
  if (hasAcknowledgedWrongPerson(conversation)) return "wrong_contact";
  if (shouldTreatAsNotInterested(conversation)) return "answered_not_interested";
  if (shouldTreatAsWrongListingContact(conversation, expected)) return "wrong_contact";
  // A real affirmative answer to the needs question is stronger than a later
  // silence/no-response fallback. Let the contact-outcome path preserve it as
  // interested follow-up without inventing callback or transfer consent.
  if (shouldTreatAsPositiveNeedsAnswer(conversation)) return undefined;
  if (hasCompletedGatekeeperMessage(conversation)) return "gatekeeper_admin_early_exit";
  if (shouldTreatAsGatekeeperAdminEarlyExit(conversation, expected.firstName) ||
    shouldTreatAsUnrelatedLiveBusiness(conversation, expected.firstName)) return "gatekeeper_admin_early_exit";
  const contactResult = getVoiceContactRequestResult(conversation);
  if (contactResult === "call_end_requested") return "call_end_requested";
  if (shouldTreatAsAgentUnavailable(conversation, expected.firstName)) {
    if (!hasReciprocalListingConversation(transcript)) return "agent_not_available";
    // The assistant offering to check Yoni's availability can trip the
    // generic screening fallback even after a reciprocal listing exchange.
    if (contactResult || hasClearLiveTransferConsent(transcript, "")) return undefined;
    return "apparent_human_early_exit";
  }
  if (!contactResult && hasUnansweredOpeningAfterHumanGreeting(conversation)) {
    return callAttemptNumber > 1 ? "human_answered_no_response_final_attempt" : "human_answered_no_response_first_attempt";
  }
  if (shouldTreatAsApparentHumanAfterAutomatedScreening(conversation, expected.firstName)) {
    return "apparent_human_early_exit";
  }
  return voicemailOrNoAnswer;
}

function getVoicemailDetectionMessage(conversation: ElevenLabsConversation): string {
  for (const item of conversation.transcript ?? []) {
    for (const toolResult of item.tool_results ?? []) {
      if (toolResult.tool_name !== "voicemail_detection" || toolResult.is_error === true || toolResult.is_blocked === true ||
          /^(?:failed|error|cancelled|canceled|interrupted|blocked)$/i.test(String(toolResult.result?.status ?? ""))) {
        continue;
      }

      const voicemailMessage =
        typeof toolResult.result?.voicemail_message === "string"
          ? toolResult.result.voicemail_message
          : undefined;
      if (voicemailMessage?.trim()) {
        return voicemailMessage.trim();
      }

      if (typeof toolResult.result_value === "string" && toolResult.result_value.trim()) {
        try {
          const parsed = JSON.parse(toolResult.result_value) as { voicemail_message?: unknown; status?: unknown; result_type?: unknown };
          if (/^(?:failed|error|cancelled|canceled|interrupted|blocked)$/i.test(String(parsed.status ?? "")) ||
              /(?:failed|failure|error|interrupted|blocked)/i.test(String(parsed.result_type ?? ""))) continue;
          if (typeof parsed.voicemail_message === "string" && parsed.voicemail_message.trim()) {
            return parsed.voicemail_message.trim();
          }
        } catch {
          // Ignore malformed result_value payloads and fall through to transcript heuristics.
        }
      }
    }
  }

  return "";
}

function usedVoicemailDetectionTool(conversation: ElevenLabsConversation): boolean {
  const voicemailFeatureUsed = conversation.metadata?.features_usage?.voicemail_detection?.used === true;
  const terminationReason = normalizeText(conversation.metadata?.termination_reason ?? "");

  if (voicemailFeatureUsed || terminationReason.includes("voicemail_detection tool was called")) {
    return true;
  }

  return (conversation.transcript ?? []).some((item) =>
    (item.tool_calls ?? []).some((toolCall) => toolCall.tool_name === "voicemail_detection" || toolCall.name === "voicemail_detection") ||
    (item.tool_results ?? []).some((toolResult) => toolResult.tool_name === "voicemail_detection"),
  );
}

function hasDeliveredVoicemailMessage(conversation: ElevenLabsConversation): boolean {
  // Provider transcripts can contain the assistant's intended voicemail pitch
  // even when the carrier immediately reports that the mailbox cannot accept it.
  // The carrier recording is the authoritative delivery evidence.
  if (hasTerminalMailboxDeliveryFailure(conversation.transcript ?? []) || hasUnavailableVoicemailMailbox(conversation)) {
    return false;
  }

  if (getVoicemailDetectionMessage(conversation)) {
    return true;
  }

  // Native tool attempts and their intended speech are not completion receipts.
  if ((conversation.transcript ?? []).some(item =>
      item.agent_metadata?.workflow_node_id === "first_attempt_voicemail" ||
      item.tool_calls?.some(call => (call.tool_name ?? call.name) === "voicemail_detection") ||
      item.tool_results?.some(result => result.tool_name === "voicemail_detection"))) return false;

  const assistantText = normalizeText(assistantMessages(conversation).join(" "));

  if (!assistantText) {
    return false;
  }

  return /\bthis is [a-z]+ with crisp short sales\b/.test(assistantText) &&
    assistantText.includes("call back at 404-300-9526");
}

function shouldTreatAsNoAnswer(conversation: ElevenLabsConversation): boolean {
  if (hasLiveHumanAssistantExchange(conversation) || liveContactMessages(conversation).length > 0) {
    return false;
  }
  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);
  return (
    text.includes("no answer") ||
    text.includes("did not answer") ||
    text.includes("went unanswered") ||
    text.includes("could not reach") ||
    text.includes("didn't pick up") ||
    text.includes("did not pick up")
  );
}

export function shouldTreatAsHumanAnsweredNoBotResponse(conversation: ElevenLabsConversation): boolean {
  const liveMessages = liveContactMessages(conversation).map(normalizeText);
  const hasPickupGreeting = liveMessages.some((message) =>
    /^(?:hello|hi|hey|good morning|good afternoon|good evening)\b/.test(message),
  );
  const containsOnlyPickupSpeech = liveMessages.every((message) =>
    /^(?:(?:hello|hi|hey|good morning|good afternoon|good evening|yes|yeah|yep|uh huh|mm hmm|anyone there)[\s,.!?-]*)+$/.test(message),
  );
  return (
    conversation.has_user_audio !== false &&
    !shouldTreatAsVoicemail(conversation) &&
    !shouldTreatAsRecordingArtifact(conversation) &&
    liveMessages.length > 0 &&
    hasPickupGreeting &&
    containsOnlyPickupSpeech &&
    assistantMessages(conversation).length === 0
  );
}

export function shouldTreatAsUnconnectedInitiatedConversation(conversation: ElevenLabsConversation): boolean {
  return (
    conversation.status === "initiated" &&
    !conversation.metadata?.accepted_time_unix_secs &&
    !conversation.metadata?.call_duration_secs &&
    conversation.has_audio !== true &&
    conversation.has_user_audio !== true &&
    conversation.has_response_audio !== true &&
    (conversation.transcript ?? []).length === 0
  );
}

export function shouldRetryUnconnectedConversation(
  _conversation: ElevenLabsConversation,
  _metadata: Pick<CallMetadata, "callConnectRetryCount">,
): boolean {
  // An initiated provider receipt is uncertain, not definitive non-delivery.
  // Only the normal queue may place another call after a final outcome.
  return false;
}

function userMessages(conversation: ElevenLabsConversation): string[] {
  return (conversation.transcript ?? [])
    .filter(
      (item) =>
        item.role === "user" &&
        typeof item.message === "string" &&
        hasMeaningfulSpokenContent(item.message),
    )
    .map((item) => item.message!.trim());
}

function endedBecauseCallerStoppedResponding(conversation: ElevenLabsConversation): boolean {
  const summary = normalizeText(conversation.analysis?.transcript_summary ?? "");
  if (
    summary.includes("no verbal responses") ||
    summary.includes("lack of engagement") ||
    summary.includes("lack of response") ||
    summary.includes("no response from the user")
  ) {
    return true;
  }

  return (conversation.transcript ?? []).some((item) =>
    (item.tool_calls ?? []).some((toolCall) => {
      if (toolCall.tool_name !== "end_call" && toolCall.name !== "end_call") {
        return false;
      }

      const params = typeof toolCall.params_as_json === "string" ? toolCall.params_as_json : "";
      const normalizedParams = normalizeText(params);
      return normalizedParams.includes("no response") || normalizedParams.includes("lost connection");
    }),
  );
}

function hasMeaningfulUserInteraction(conversation: ElevenLabsConversation): boolean {
  const messages = meaningfulUserMessages(conversation);
  if (messages.length >= 2) {
    return true;
  }

  return messages.some((message) => normalizeText(message).split(" ").filter(Boolean).length >= 3);
}

function meaningfulUserMessages(conversation: ElevenLabsConversation): string[] {
  return userMessages(conversation).filter(hasMeaningfulSpokenContent);
}

function hasLiveHumanAssistantExchange(conversation: ElevenLabsConversation): boolean {
  if (
    conversation.has_user_audio === false ||
    shouldTreatAsVoicemail(conversation) ||
    hasDeliveredVoicemailMessage(conversation) ||
    isRecordingOrScreeningArtifact(conversation.transcript ?? [], conversation.analysis?.transcript_summary ?? "")
  ) {
    return false;
  }

  const messages = conversation.transcript ?? [];
  return messages.some((item, index) => {
    if (
      item.role !== "user" ||
      typeof item.message !== "string" ||
      !hasMeaningfulSpokenContent(item.message) ||
      /^\s*\[?(?:inaudible|unintelligible|silence|noise)\]?\s*$/i.test(item.message)
    ) {
      return false;
    }
    return messages.slice(index + 1).some(
      (next) =>
        (next.role === "assistant" || next.role === "agent") &&
        typeof next.message === "string" &&
        hasMeaningfulSpokenContent(next.message),
    );
  });
}

function nameSoundsSimilar(actualName: string, expectedName: string): boolean {
  const actual = normalizeText(actualName).replace(/[^a-z]/g, "");
  const expected = normalizeText(expectedName).replace(/[^a-z]/g, "");
  if (!actual || !expected) {
    return false;
  }
  if (matchesReviewedFirstName(actual, expected)) {
    return true;
  }

  const rows = Array.from({ length: actual.length + 1 }, () => Array<number>(expected.length + 1).fill(0));
  for (let i = 0; i <= actual.length; i += 1) rows[i][0] = i;
  for (let j = 0; j <= expected.length; j += 1) rows[0][j] = j;
  for (let i = 1; i <= actual.length; i += 1) {
    for (let j = 1; j <= expected.length; j += 1) {
      rows[i][j] = Math.min(
        rows[i - 1][j] + 1,
        rows[i][j - 1] + 1,
        rows[i - 1][j - 1] + (actual[i - 1] === expected[j - 1] ? 0 : 1),
      );
    }
  }
  if (rows[actual.length][expected.length] <= 2) {
    return true;
  }

  // Long names with the same consonant body can sound alike even when the
  // first consonant is transcribed differently (for example Deneen/Janine).
  const actualConsonants = actual.replace(/[aeiouy]/g, "");
  const expectedConsonants = expected.replace(/[aeiouy]/g, "");
  return actual.length >= 6 && expected.length >= 6 &&
    actualConsonants.slice(1).length >= 2 &&
    actualConsonants.slice(1) === expectedConsonants.slice(1);
}

export function getDifferentNamedLiveResponder(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): string | undefined {
  const expected = normalizeText(expectedFirstName).replace(/[^a-z'-]/g, "");
  if (!expected || shouldTreatAsRecordingArtifact(conversation) || shouldTreatAsVoicemail(conversation)) return undefined;
  const live = new Set(liveContactMessages(conversation));
  for (const item of conversation.transcript ?? []) {
    if (item.role !== "user" || !item.message || !live.has(item.message)) continue;
    const introduction = item.message.trim().match(/^(?:i am|i['’]?m|this is)[,. ]+([a-z][a-z'-]*)(?: speaking)?[.!? ]*$/i) ??
      item.message.trim().match(/^([a-z][a-z'-]*) speaking[.!? ]*$/i);
    const responder = introduction?.[1];
    if (responder && !nameSoundsSimilar(responder, expected)) return responder;
  }
  return undefined;
}

export function shouldTreatAsIdentityMismatchVoicemail(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
  expectedLastName = "",
  expectedFullName = "",
  expectedEmail = "",
): boolean {
  if (hasLiveHumanGatekeeperEvidence(conversation)) {
    return false;
  }

  const text = normalizeText(userMessages(conversation).join(" "));
  if (!text) {
    return false;
  }

  const explicitRecordedBusinessGreeting =
    /\b(?:thank you for calling|welcome to)\b/.test(text) &&
    /\b(?:hotline|store|shop|restaurant|hotel|clinic|department|company|customer service)\b/.test(text);
  if (
    !shouldTreatAsVoicemail(conversation) &&
    !shouldTreatAsRecordingArtifact(conversation) &&
    !explicitRecordedBusinessGreeting
  ) {
    return false;
  }

  const expected = normalizeText(expectedFirstName).split(/\s+/)[0]?.replace(/[^a-z0-9'-]/g, "") ?? "";
  const expectedLast = normalizeText(expectedLastName).replace(/[^a-z0-9'-]/g, "");
  const mentionsExpectedTarget =
    Boolean(expected && new RegExp(`\\b${expected}\\b`).test(text)) ||
    Boolean(expectedLast && new RegExp(`\\b${expectedLast}\\b`).test(text));
  const recordedNewspaperOffice =
    /\b(?:thank you for (?:calling|contacting)|welcome to)\b.{0,80}\b(?:bulletin|newspaper|gazette)\b/.test(text) &&
    /\bclassified(?:s| ads| advertising)\b/.test(text) &&
    /\b(?:menu options and extension|(?:press|dial)\s+(?:\d|one|two|three|four|five|six|seven|eight|nine|zero))\b/.test(text) &&
    userMessages(conversation).some(isCompletedRecordedMailboxGreeting);
  if (recordedNewspaperOffice && !mentionsExpectedTarget &&
      !hasLiveHumanAfterAutomatedScreening(conversation) &&
      !hasReciprocalListingConversation(conversation.transcript ?? [])) return true;
  const namedGreeting = text.match(
    /\b(?:you(?:'ve| have) reached|this is|mailbox (?:for|belonging to)|voicemail (?:for|of))\s+([a-z][a-z'-]*)(?:\s+([a-z][a-z'-]*))?\b/,
  );
  const recordedFullName = userMessages(conversation).filter(isCompletedRecordedMailboxGreeting)
    .map(message => normalizeText(message).match(/\b(?:thank you|thanks) for calling ([a-z][a-z'-]+) ([a-z][a-z'-]+) (?:with|from|of)\b/))
    .find(match => match !== null);
  if (recordedFullName && expected && expectedLast && !mentionsExpectedTarget &&
      !nameSoundsSimilar(recordedFullName[2], expectedLast)) return true;
  const namedOrganizationGreeting = /\b(?:you(?:'ve| have) reached|this is)\s+[a-z0-9 &'/-]{2,80}\b(?:enterprises?|realty|real estate|properties|brokerage|group|team|company|inc|llc|corp(?:oration)?)\b/.test(text) &&
    !/\bthis is [a-z][a-z'-]*\s+with\b/.test(text);
  const greetingLast = normalizeText(namedGreeting?.[2] ?? "").replace(/[^a-z0-9'-]/g, "");
  const matchingSurname = Boolean(expectedLast && greetingLast && greetingLast === expectedLast);
  // A row can store a middle/preferred name with the surname (for example
  // Constantin | Oliver Ene). Only trust that name on a recorded greeting when
  // the same name also anchors the lead's own email address. A shared phone or
  // an unverified middle-name token alone is not enough to dismiss a mismatch.
  const greetingFirst = normalizeText(namedGreeting?.[1] ?? "").replace(/[^a-z0-9'-]/g, "");
  const fullNameTokens = normalizeText(expectedFullName).split(/\s+/).map((token) => token.replace(/[^a-z0-9'-]/g, ""));
  const emailLocalPart = normalizeText(expectedEmail).split("@")[0] ?? "";
  const matchingVerifiedMiddleName = Boolean(
    greetingFirst &&
    fullNameTokens.slice(1, -1).some((middleName) =>
      middleName.length >= 4 &&
      middleName === greetingFirst &&
      (emailLocalPart === middleName ||
        emailLocalPart.startsWith(`${middleName}.`) ||
        emailLocalPart.startsWith(`${middleName}_`) ||
        emailLocalPart.startsWith(`${middleName}-`) ||
        emailLocalPart.startsWith(`${middleName}+`)),
    ),
  );
  if (
    namedGreeting && !namedOrganizationGreeting && expected && !mentionsExpectedTarget && !matchingSurname && !matchingVerifiedMiddleName &&
    !nameSoundsSimilar(namedGreeting[1], expected)
  ) {
    return true;
  }

  const clearlyUnrelatedBusiness =
    /\b(?:hotline|superstore|retail store|customer service|service department|sales department)\b/.test(text) ||
    /\b(?:thank you for calling|welcome to)\b.{0,80}\b(?:store|shop|restaurant|hotel|clinic|department|company)\b/.test(
      text,
    );
  return clearlyUnrelatedBusiness && !mentionsExpectedTarget;
}

export function hasLiveHumanGatekeeperEvidence(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  if (isRecordingOrScreeningArtifact(conversation.transcript ?? [])) return false;
  if (confirmedListingWithExplicitServiceDecline(conversation)) return false;
  if (hasTargetIdentityAfterAutomatedScreening(conversation, expectedFirstName)) return false;
  const callerMessages = meaningfulUserMessages(conversation);
  if (callerMessages.length === 1 && isOfficeCallRoutingGreeting(callerMessages[0])) return true;
  const transcript = conversation.transcript ?? [];
  let lastScreeningIndex = -1;
  for (let index = 0; index < transcript.length; index += 1) {
    const item = transcript[index];
    if (item.role !== "user" || typeof item.message !== "string") continue;
    const text = normalizeText(item.message);
    if (/\b(?:record|state) (?:your )?name(?: and (?:the )?reason)?\b/.test(text) ||
      /\b(?:call assist by google|call screening|screening (?:service|assistant)|automated (?:system|assistant)|please stay on the(?: line)?|please hold while|one moment while|checking with the person you called|see if (?:this person|they|he|she) is available|(?:the )?call could not be connected)\b/.test(text)) {
      lastScreeningIndex = index;
    }
  }
  const summary = normalizeText(conversation.analysis?.transcript_summary ?? "");
  const summaryNamesLiveRole =
    /\b(?:live |human )?(?:gatekeeper|receptionist|administrator|admin|office assistant|answering service)\b/.test(summary) &&
    !/\b(?:automated|recorded|virtual|ai)\b.{0,40}\b(?:screening service|gatekeeper|receptionist|administrator|admin|office assistant|answering service)\b/.test(summary);
  const contextualUserTurns = transcript.filter((item, index) => {
    if (index <= lastScreeningIndex || item.role !== "user" || typeof item.message !== "string" ||
      !hasMeaningfulSpokenContent(item.message)) {
      return false;
    }

    return transcript.slice(0, index).some(
      (prior) => (prior.role === "assistant" || prior.role === "agent") &&
        typeof prior.message === "string" && hasMeaningfulSpokenContent(prior.message),
    );
  });

  const expected = normalizeText(expectedFirstName).replace(/[^a-z0-9'-]/g, "");
  const brokeragePrefix = (value: string): boolean =>
    /\b(?:real estate|realty|properties|brokerage|office|group|team|auctioneers?|keller williams|coldwell banker|century 21|compass|e\s*x\s*p|re\/?max|sotheby'?s|berkshire hathaway)\b/.test(value);
  const brokerageResponder = transcript.map((item, index) => {
    if (item.role !== "user" || typeof item.message !== "string" || !hasMeaningfulSpokenContent(item.message)) {
      return undefined;
    }
    const message = normalizeText(item.message);
    const assistantTo = message.match(/^(?:hi[, ]+)?this is ([a-z][a-z'-]*),? assistant to ([a-z][a-z'-]*)\b.{0,60}\bat (.{2,90})/);
    if (assistantTo && expected && !nameSoundsSimilar(assistantTo[1], expected) &&
        (nameSoundsSimilar(assistantTo[2], expected) || (assistantTo[2] === "ray" && expected === "raymond")) && brokeragePrefix(assistantTo[3])) {
      return { index, responder: assistantTo[1] };
    }
    const introduction = message.match(/^(?:thank you for calling\s+)?(.{2,90}?)[,.]\s*this is\s+([a-z][a-z'-]*)(?:[.!?, ]|$)/) ??
      message.match(/^this is\s+([a-z][a-z'-]*)\s+(?:with|at|from)\s+(.{2,90})$/);
    if (!introduction) return undefined;
    const reverse = /^this is\b/.test(message);
    const responder = reverse ? introduction[1] : introduction[2];
    const organization = reverse ? introduction[2] : introduction[1];
    // A named professional-office pickup may end at "Hello?" before Maya
    // finishes the opener. Require live audio and exclude a later listing exchange.
    const professionalOfficePickup = !reverse && conversation.has_user_audio === true &&
      /\b(?:professionals|associates|consultants|partners)\s*$/.test(organization) &&
      /\bthis is [a-z][a-z'-]*[.!]\s*hello\?$/.test(message) &&
      !/\b(?:recorded|automated|virtual|voicemail|mailbox)\b/.test(organization) &&
      !hasReciprocalListingConversation(transcript);
    if ((!brokeragePrefix(organization) && !professionalOfficePickup) ||
        !expected || nameSoundsSimilar(responder, expected)) return undefined;
    return { index, responder };
  }).find(Boolean);

  if (brokerageResponder) {
    let lastAssistantMessage = "";
    for (let index = brokerageResponder.index + 1; index < transcript.length; index += 1) {
      const item = transcript[index];
      if ((item.role === "assistant" || item.role === "agent") && typeof item.message === "string") {
        lastAssistantMessage = normalizeText(item.message);
        continue;
      }
      if (item.role !== "user" || typeof item.message !== "string") continue;
      const message = normalizeText(item.message);
      const namesExpected = new RegExp(`\\b(?:this is|it is|it's|i am|i'm)\\s+${expected}\\b|\\b${expected}\\s+(?:speaking|here)\\b`).test(message);
      const directIdentityAnswer = /^(?:yes|yeah|yep|speaking|this is (?:he|she)|i am)[.!? ]*$/.test(message) &&
        new RegExp(`\\b(?:is this|am i speaking (?:with|to))\\s+${expected}\\b`).test(lastAssistantMessage);
      if (namesExpected || directIdentityAnswer) return false;
    }
  }
  const differentNamedPickup = Boolean(expected) && transcript.some((item, index) => {
    if (item.role !== "user" || typeof item.message !== "string" || !hasMeaningfulSpokenContent(item.message)) {
      return false;
    }
    const message = normalizeText(item.message);
    const introduction = message.match(/^(?:i am|i'm|this is)[,. ]+([a-z][a-z'-]*)(?: speaking)?[.!?]*$/) ??
      message.match(/^([a-z][a-z'-]*) speaking[.!?]*$/);
    const actual = normalizeText(introduction?.[1] ?? "").replace(/[^a-z0-9'-]/g, "");
    const reviewedDifferentResponder = actual === "donna" && expected === "johnna";
    if (!actual || (nameSoundsSimilar(actual, expected) && !reviewedDifferentResponder)) {
      return false;
    }
    return transcript.slice(index + 1).some((next) =>
      (next.role === "assistant" || next.role === "agent") &&
      typeof next.message === "string" && hasMeaningfulSpokenContent(next.message),
    );
  });
  if (brokerageResponder && transcript.slice(brokerageResponder.index + 1).some(next =>
    (next.role === "assistant" || next.role === "agent") &&
    typeof next.message === "string" && hasMeaningfulSpokenContent(next.message))) return true;

  // An office pickup may be the first human turn after a phone menu; it
  // need not follow an assistant turn to establish the new live listener.
  const namedOfficePickup = transcript.some((item, index) => {
    if (index <= lastScreeningIndex || item.role !== "user" || typeof item.message !== "string") return false;
    const text = normalizeText(item.message);
    const pickup = text.match(/^(?:thank you for calling|welcome to)\s+(.{2,80}?)[.!?]\s*this is\s+([a-z][a-z'-]*)[.!?, ]+\s*how (?:can|may) i help (?:you|ya)[?.! ]*$/) ??
      (expected && text.match(/^([a-z][a-z0-9 '&-]{2,79}),\s*this is\s+([a-z][a-z'-]*)[.! ]*$/));
    if (!pickup || /^(?:hello|hi|hey|good (?:morning|afternoon|evening)|yes|yeah|sure|okay|speaking)$/.test(pickup[1]) ||
        /\b(?:voicemail|leave (?:a |your )?message|recorded|automated)\b/.test(text)) return false;
    if (expected && nameSoundsSimilar(pickup[2], expected)) return false;
    return transcript.slice(index + 1).some(next =>
      (next.role === "assistant" || next.role === "agent") &&
      typeof next.message === "string" && hasMeaningfulSpokenContent(next.message));
  });
  if (namedOfficePickup) return true;
  const initialOrganizationServiceGreeting = callerMessages.some(isOrganizationServiceGreeting);
  if (contextualUserTurns.length === 0) return differentNamedPickup || initialOrganizationServiceGreeting;

  const contextualText = normalizeText(contextualUserTurns.map((item) => item.message ?? "").join(" "));
  const liveOfficeInteraction =
    /\b(?:can i have|may i have|give me|repeat|what(?:'s| is))\b.{0,45}\b(?:phone|callback)?\s*number\b/.test(
      contextualText,
    ) ||
    /\b(?:take|leave|send|give)\b.{0,35}\bmessage\b/.test(contextualText) ||
    /\b(?:you(?:'ll| will)\s+have\s+to|please|need\s+to)\s+call\s+(?:him|her|them|the agent)\s+directly\b/.test(
      contextualText,
    ) ||
    /\b(?:hold|one moment|stay on the line|transfer you|see if (?:he|she|they) (?:is|are) available)\b/.test(
      contextualText,
    );
  const officeSelfIdentification = meaningfulUserMessages(conversation).some((message) =>
    /\b(?:real estate|realty|properties|brokerage|office|group|team|keller williams|coldwell banker|century 21|compass|e\s*x\s*p|re\/?max|sotheby'?s|berkshire hathaway)\b.{0,35}\bthis is\b/i.test(message) ||
    /\bthis is\b.{0,35}\b(?:real estate|realty|properties|brokerage|office|group|team|keller williams|coldwell banker|century 21|compass|e\s*x\s*p|re\/?max|sotheby'?s|berkshire hathaway)\b/i.test(message),
  );
  const liveBusinessGreeting = meaningfulUserMessages(conversation).some((message) => {
    const text = normalizeText(message);
    if (/^[a-z0-9 '&-]{2,80}\b(?:realty|real estate|brokerage|auctioneers?)[.!?, ]+(?:(?:[a-z]-\s*)?how )?(?:can|may) i help (?:you|ya)\b/.test(text)) return true;
    if (isOrganizationServiceGreeting(text)) return true;
    const organizationPrefix = text.match(/^(.{3,80}),\s*how (?:can|may) i help (?:you|ya)\b/)?.[1] ?? "";
    const namedOfficeGreeting = text.match(
      /^(?:thank you for calling|welcome to)\s+(.{2,80}?)[.!?]\s*this is\s+([a-z][a-z'-]*)[.!?, ]+\s*how (?:can|may) i help (?:you|ya)\b/,
    );
    if (namedOfficeGreeting) {
      const responderName = namedOfficeGreeting[2];
      return !(expected && nameSoundsSimilar(responderName, expected));
    }
    return Boolean(organizationPrefix) &&
      !/^(?:hi|hello|yes|sure|okay|this is [a-z][a-z'-]*)$/.test(organizationPrefix) &&
      !(expected && new RegExp(`\\b${expected}\\b`).test(organizationPrefix));
  });
  const responderAuthorityConfirmed =
    /\b(?:i|we)\s+(?:am |are |(?:'m|'re) )?(?:the )?(?:listing agent|agent of record|handling|handle|manage|responsible for)\b.{0,80}\b(?:short sale|listing|bank|lender)\b/.test(
      contextualText,
    );
  const differentTeamResponder = Boolean(expected) && contextualUserTurns.some((item) => {
    const message = normalizeText(item.message ?? "");
    const forwardIntroduction = message.match(
      /\bthis is\s+([a-z][a-z'-]*)\b.{0,60}\b(?:real estate|realty|properties|brokerage|office|group|team)\b/,
    );
    const reverseIntroduction = message.match(
      /\b(?:real estate|realty|properties|brokerage|office|group|team)\b.{0,60}\bthis is\s+([a-z][a-z'-]*)\b/,
    );
    const responderName = forwardIntroduction?.[1] ?? reverseIntroduction?.[1] ?? "";
    return Boolean(responderName && !nameSoundsSimilar(responderName, expected));
  });

  const differentNamedAgentResponder = Boolean(expected) && contextualUserTurns.some((item) => {
    const message = normalizeText(item.message ?? "");
    const introduction = message.match(
      /^(?:i am|i'm|this is)[,. ]+([a-z][a-z'-]*)[, ]+(?:the )?(?:listing )?agent\b/,
    );
    return Boolean(introduction?.[1] && !nameSoundsSimilar(introduction[1], expected));
  });

  return liveBusinessGreeting || liveOfficeInteraction || (summaryNamesLiveRole && contextualUserTurns.length > 0) ||
    (officeSelfIdentification && contextualUserTurns.length >= 2) ||
    (differentTeamResponder && !responderAuthorityConfirmed) || differentNamedAgentResponder || differentNamedPickup;
}

export function shouldTreatAsTargetReachedSelfHandlingDisconnect(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  if (
    shouldTreatAsRecordingArtifact(conversation) ||
    shouldTreatAsVoicemail(conversation) ||
    shouldTreatAsNoAnswer(conversation) ||
    shouldTreatAsCallback(conversation) ||
    shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) ||
    shouldTreatAsNotShortSale(conversation) ||
    shouldTreatAsAlreadyHasShortSaleHelp(conversation) ||
    shouldTreatAsNotInterested(conversation) ||
    hasSuccessfulTransfer(conversation)
  ) {
    return false;
  }

  const terminationReason = normalizeText(conversation.metadata?.termination_reason ?? "");
  if (!terminationReason.includes("client disconnected")) {
    return false;
  }

  const expected = normalizeText(expectedFirstName).replace(/[^a-z0-9'-]/g, "");
  const messages = conversation.transcript ?? [];
  const identityConfirmed = messages.some((item) => {
    if (item.role !== "user" || typeof item.message !== "string") {
      return false;
    }
    const message = normalizeText(item.message);
    return Boolean(
      expected &&
        (new RegExp(`\\bthis is ${expected}\\b`).test(message) ||
          new RegExp(`\\b(?:it is|it's) ${expected}\\b`).test(message) ||
          new RegExp(`\\b${expected} (?:speaking|here)\\b`).test(message)),
    );
  });

  let selfHandlingConfirmed = false;
  for (let index = 0; index < messages.length; index += 1) {
    const item = messages[index];
    if (item.role !== "assistant" || typeof item.message !== "string") {
      continue;
    }
    const question = normalizeText(item.message);
    if (!/\b(?:are you|you are)\b.{0,80}\bhandling\b.{0,60}\b(?:bank|lender|short sale)\b/.test(question)) {
      continue;
    }
    const answer = messages.slice(index + 1).find(
      (next) => next.role === "user" && typeof next.message === "string" && hasMeaningfulSpokenContent(next.message),
    );
    if (answer?.message && /^(?:yes|yeah|yep)(?:,?\s+i\s+am)?[.!?]*$/i.test(answer.message.trim())) {
      selfHandlingConfirmed = true;
      break;
    }
  }

  return identityConfirmed && selfHandlingConfirmed;
}

export function hasLiveHumanAfterAutomatedScreening(conversation: ElevenLabsConversation): boolean {
  const transcript = conversation.transcript ?? [];
  let sawScreening = false;
  let assistantAnsweredScreening = false;

  for (const item of transcript) {
    if (item.role === "user" && typeof item.message === "string") {
      const text = normalizeText(item.message);
      const screeningTurn = isClippedScreeningInstruction(item.message) || /\b(?:record|state) (?:your )?name(?: and (?:the )?reason)?\b/.test(text) ||
        /\b(?:call assist by google|call screening|screening (?:service|assistant)|automated (?:system|assistant)|please stay on the(?: line)?|please hold while|one moment while|checking with the person you called|see if (?:this person|they|he|she) is available|(?:the )?call could not be connected)\b/.test(text);
      if (screeningTurn) {
        sawScreening = true;
        continue;
      }
      if (!sawScreening || !assistantAnsweredScreening || !hasMeaningfulSpokenContent(item.message)) {
        continue;
      }
      const automatedContinuation = /\b(?:person (?:you called|you are calling|you're calling) (?:is|was) (?:not )?available|leave an additional message|can you tell me more about the details|checking with the person you called)\b/.test(text) ||
        isScreeningNameEcho(text) ||
        /\b(?:person|party) you(?:'re| are) (?:calling|trying to reach)\b.{0,45}\b(?:cannot|can't|could not|is not|isn't) (?:take|answer) (?:your |the )?call\b/.test(text) ||
        /\b(?:the )?call could not be connected\b/.test(text) ||
        /^(?:(?:as soon as possible|thank you|thanks|goodbye|good day|not available|please hold|one moment)[.!? ]*)+$/.test(text) ||
        /^(?:thank you|thanks|please hold|one moment|not available)[.!? ]*$/.test(text) ||
        /-\s*$/.test(item.message.trim());
      if (!automatedContinuation) {
        return true;
      }
      continue;
    }
    if (sawScreening && (item.role === "assistant" || item.role === "agent") &&
      typeof item.message === "string" && hasMeaningfulSpokenContent(item.message)) {
      assistantAnsweredScreening = true;
    }
  }
  return false;
}

function hasTargetIdentityAfterAutomatedScreening(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  const expected = normalizeText(expectedFirstName).replace(/[^a-z0-9'-]/g, "");
  let sawScreening = false;
  let lastAssistantMessage = "";

  for (const item of conversation.transcript ?? []) {
    if ((item.role === "assistant" || item.role === "agent") && typeof item.message === "string") {
      if (sawScreening && hasMeaningfulSpokenContent(item.message)) {
        lastAssistantMessage = normalizeText(item.message);
      }
      continue;
    }
    if (item.role !== "user" || typeof item.message !== "string" || !hasMeaningfulSpokenContent(item.message)) {
      continue;
    }
    const text = normalizeText(item.message);
    if (/\b(?:record|state) (?:your )?name(?: and (?:the )?reason)?\b/.test(text) ||
      /\b(?:call assist by google|call screening|screening (?:service|assistant)|automated (?:system|assistant)|please stay on the(?: line)?|please hold while|one moment while|checking with the person you called|see if (?:this person|they|he|she) is available|(?:the )?call could not be connected)\b/.test(text)) {
      sawScreening = true;
      lastAssistantMessage = "";
      continue;
    }
    if (!sawScreening) continue;
    const actual = normalizeText(
      text.match(/\b(?:this is|it is|it's|i am|i'm)[,. ]+([a-z][a-z'-]*)\b/)?.[1] ??
      text.match(/^([a-z][a-z'-]*)\s+(?:speaking|here)\b/)?.[1] ?? "",
    ).replace(/[^a-z0-9'-]/g, "");
    if ((expected && actual && nameSoundsSimilar(actual, expected)) ||
      /\bi(?: am|'m) (?:the )?(?:listing agent|agent of record)\b/.test(text)) {
      return true;
    }
    if (/^(?:yes|yeah|yep|speaking|this is (?:he|she)|i am)[.!?]*$/.test(text) &&
      (MAYA_LISTING_CHECK.test(lastAssistantMessage) || /\bis .{1,120} your listing\?/.test(lastAssistantMessage))) {
      return true;
    }
  }
  return false;
}

export function shouldTreatAsApparentHumanAfterAutomatedScreening(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  if (!normalizeText(expectedFirstName)) return false;
  return hasLiveHumanAfterAutomatedScreening(conversation) &&
    !hasLiveHumanGatekeeperEvidence(conversation, expectedFirstName) &&
    !hasTargetIdentityAfterAutomatedScreening(conversation, expectedFirstName);
}

export function shouldTreatAsAgentUnavailable(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  if (confirmedListingWithExplicitServiceDecline(conversation)) return false;
  if (shouldTreatAsDoNotCall(conversation) || shouldTreatAsCallEndedByRequest(conversation)) {
    return false;
  }

  if (hasDeliveredVoicemailMessage(conversation)) {
    return false;
  }

  const earlyText = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);
  const liveHumanAfterScreening = hasLiveHumanAfterAutomatedScreening(conversation);
  const automatedScreenUnavailable =
    (earlyText.includes("record your name and reason") ||
      earlyText.includes("name and reason for calling") ||
      earlyText.includes("call screening") ||
      earlyText.includes("please stay on the line") ||
      earlyText.includes("stay on the line")) &&
    (earlyText.includes("person is not available") ||
      earlyText.includes("person you are calling is not available") ||
      earlyText.includes("currently unavailable") ||
      earlyText.includes("unavailable to take your call") ||
      earlyText.includes("leave an additional message"));
  if (automatedScreenUnavailable && !liveHumanAfterScreening) {
    return true;
  }

  if (hasLiveHumanGatekeeperEvidence(conversation, expectedFirstName)) {
    return true;
  }

  if (shouldTreatAsRecordingArtifact(conversation)) {
    return true;
  }

  if (
    shouldTreatAsVoicemail(conversation) ||
    shouldTreatAsNoAnswer(conversation) ||
    shouldTreatAsCallback(conversation) ||
    shouldTreatAsNotShortSale(conversation) ||
    shouldTreatAsNotInterested(conversation) ||
    hasToolCall(conversation, "callback_requested") ||
    hasToolCall(conversation, "information_requested") ||
    hasToolCall(conversation, "not_interested") ||
    hasSuccessfulTransfer(conversation)
  ) {
    return false;
  }

  const text = normalizeText(`${conversation.analysis?.transcript_summary ?? ""} ${transcriptText(conversation)}`);
  const assistantText = normalizeText(assistantMessages(conversation).join(" "));
  const messages = meaningfulUserMessages(conversation).map(normalizeText);
  const hasAvailabilityScreen =
    text.includes("see if this person is available") ||
    text.includes("see if they are available") ||
    text.includes("see if he is available") ||
    text.includes("see if she is available") ||
    text.includes("check if") ||
    text.includes("check whether") ||
    text.includes("record your name and reason") ||
    text.includes("name and reason for calling");
  const hasGatekeeper =
    text.includes("gatekeeper") ||
    text.includes("receptionist") ||
    text.includes("administrative assistant") ||
    text.includes("office assistant") ||
    text.includes("call-screening") ||
    text.includes("call screening");
  const targetUnavailable =
    text.includes("agent was not available") ||
    text.includes("agent is not available") ||
    text.includes("person is not available") ||
    text.includes("person you are calling is not available") ||
    text.includes("was unavailable") ||
    text.includes("is unavailable") ||
    text.includes("was busy") ||
    text.includes("is busy") ||
    text.includes("was out of the office") ||
    text.includes("is out of the office");
  const wasPlacedOnHold =
    messages.some(
      (message) =>
        message.includes("please stay on the line") ||
        message.includes("stay on the line") ||
        message.includes("hold on") ||
        message.includes("one moment") ||
        message.includes("transfer you"),
    ) ||
    text.includes("placed the agent on hold") ||
    text.includes("placed maya on hold") ||
    text.includes("asked maya to stay on the line");
  const assistantWaited =
    assistantText.includes("i'll wait") ||
    assistantText.includes("i will wait") ||
    assistantText.includes("sure, i'll wait") ||
    assistantText.includes("sure, i will wait") ||
    assistantText.includes("okay, i'll wait");

  return (
    (hasAvailabilityScreen && !liveHumanAfterScreening) ||
    (hasGatekeeper && targetUnavailable) ||
    (wasPlacedOnHold && !liveHumanAfterScreening && (assistantWaited || text.includes("placed the agent on hold")))
  );
}

export function shouldTreatAsGatekeeperAdminEarlyExit(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  return hasLiveHumanGatekeeperEvidence(conversation, expectedFirstName);
}

export function hasCompletedGatekeeperMessage(conversation: ElevenLabsConversation): boolean {
  const turns = conversation.transcript ?? [];
  const request = turns.findIndex(turn => {
    if (turn.role !== "user" || !turn.message) return false;
    const text = normalizeText(turn.message);
    return /\b(?:i am|i'm|this is)\b.{0,25}\b(?:assistant|office admin|receptionist)\b/.test(text) &&
      /\b(?:leave|give|share|have|take)\b.{0,32}\b(?:contact (?:details|information)|(?:phone|callback) number|your message)\b/.test(text) &&
      !/\b(?:automated|virtual|ai|at the tone|recorded)\b/.test(text);
  });
  if (request < 0) return false;
  const contact = turns.findIndex((turn, index) => index > request &&
    (turn.role === "assistant" || turn.role === "agent") && /\b(?:number|contact details)\b/i.test(turn.message ?? "") &&
    /\b(?:yoni|crisp short sales)\b/i.test(turn.message ?? ""));
  if (contact < 0) return false;
  const followup = turns.slice(contact + 1).filter(turn => turn.role === "user" && hasMeaningfulSpokenContent(turn.message ?? ""));
  const passesMessage = /\b(?:i'll|i will) (?:pass\b.{0,70}\b(?:to|along|on)\b|let\b.{0,40}\bknow\b|relay\b)/i;
  return followup.some(turn => passesMessage.test(turn.message ?? "")) && followup.every(turn =>
    passesMessage.test(turn.message ?? "") || /^(?:thank you|thanks|got it|okay|goodbye)[.! ]*$/i.test(turn.message ?? ""));
}

/** A live human can answer for a completely different business. Treat that
 * as target unavailable so it is not reported as an agent hanging up. */
export function shouldTreatAsUnrelatedLiveBusiness(
  conversation: ElevenLabsConversation,
  expectedFirstName = "",
): boolean {
  if (
    shouldTreatAsRecordingArtifact(conversation) ||
    shouldTreatAsVoicemail(conversation) ||
    shouldTreatAsNoAnswer(conversation)
  ) {
    return false;
  }
  const text = normalizeText(userMessages(conversation).join(" "));
  if (!text || !hasMeaningfulUserInteraction(conversation)) return false;
  const expected = normalizeText(expectedFirstName).replace(/[^a-z0-9'-]/g, "");
  if (expected && new RegExp(`\\b${expected}\\b`).test(text)) return false;
  return /(?:\b(?:this is|welcome to|thank you for calling)\b.{0,80}\b(?:thermostats?|heating|cooling|hvac|plumbing|roofing|restaurant|hotel|clinic|dental|insurance|title company|customer service|service department|sales department|realty|real estate)\b|\b(?:thermostats?|heating|cooling|hvac|plumbing|roofing|restaurant|hotel|clinic|dental|insurance|title company|customer service|service department|sales department|realty|real estate)\b.{0,80}\bthis is\b)/.test(text);
}

export function shouldTreatAsAgentHungUp(conversation: ElevenLabsConversation): boolean {
  if (commitmentReview(conversation.transcript).length) return false;
  if (
    shouldTreatAsRecordingArtifact(conversation) ||
    shouldTreatAsDoNotCall(conversation) ||
    shouldTreatAsCallEndedByRequest(conversation) ||
    getUnconsentedTransferReviewResult(conversation) !== undefined ||
    shouldTreatAsVoicemail(conversation) ||
    shouldTreatAsNoAnswer(conversation) ||
    shouldTreatAsCallback(conversation) ||
    shouldTreatAsAgentUnavailable(conversation) ||
    shouldTreatAsUnrelatedLiveBusiness(conversation) ||
    shouldTreatAsAcceptedTransferCallback(conversation) ||
    shouldTreatAsMisfiredTransferInterestedCallback(conversation) ||
    shouldTreatAsNotShortSale(conversation) ||
    shouldTreatAsNotInterested(conversation) ||
    hasToolCall(conversation, "callback_requested") ||
    hasToolCall(conversation, "information_requested") ||
    hasToolCall(conversation, "not_interested") ||
    hasSuccessfulTransfer(conversation)
  ) {
    return false;
  }

  const terminationReason = normalizeText(conversation.metadata?.termination_reason ?? "");
  if (!terminationReason.includes("client disconnected")) {
    return false;
  }

  return hasMeaningfulUserInteraction(conversation) || hasLiveHumanAssistantExchange(conversation);
}

async function fetchConversation(conversationId: string, timeoutMs?: number): Promise<ElevenLabsConversation> {
  const response = await elevenLabsApi.get<ElevenLabsConversation>(`/v1/convai/conversations/${conversationId}`,
    timeoutMs === undefined ? undefined : { timeout: timeoutMs });
  return response.data;
}

function readDynamicString(dynamicVariables: Record<string, unknown>, key: string): string | undefined {
  const value = dynamicVariables[key];
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function readDynamicNumber(dynamicVariables: Record<string, unknown>, key: string): number | undefined {
  const value = dynamicVariables[key];

  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }

  if (typeof value === "string" && value.trim()) {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : undefined;
  }

  return undefined;
}

function readDynamicBoolean(dynamicVariables: Record<string, unknown>, key: string): boolean {
  const value = dynamicVariables[key];

  if (typeof value === "boolean") {
    return value;
  }

  if (typeof value === "string") {
    return ["true", "1", "yes"].includes(value.trim().toLowerCase());
  }

  return false;
}

function metadataFromConversation(conversation: ElevenLabsConversation): CallMetadata | undefined {
  const dynamicVariables = conversation.conversation_initiation_client_data?.dynamic_variables;

  if (!dynamicVariables) {
    return undefined;
  }

  const rowNumber = readDynamicNumber(dynamicVariables, "rowNumber");
  const callAttemptNumber = readDynamicNumber(dynamicVariables, "callAttemptNumber");
  const listingAddress = readDynamicString(dynamicVariables, "listingAddress");
  const requestedPhone = readDynamicString(dynamicVariables, "requestedPhone") ?? readDynamicString(dynamicVariables, "phone");
  const dialedPhone =
    readDynamicString(dynamicVariables, "phone") ?? conversation.phone_call?.external_number ?? requestedPhone;

  if (!rowNumber || !callAttemptNumber || !listingAddress || !requestedPhone || !dialedPhone) {
    return undefined;
  }

  const firstName = readDynamicString(dynamicVariables, "firstName");
  const lastName = readDynamicString(dynamicVariables, "lastName");
  const fullName =
    readDynamicString(dynamicVariables, "agentName") || [firstName, lastName].filter(Boolean).join(" ").trim() || "Unknown agent";

  return {
    rowNumber,
    firstName,
    lastName,
    fullName,
    email: readDynamicString(dynamicVariables, "email"),
    callAttemptNumber,
    listingAddress,
    scheduledWindow: readDynamicString(dynamicVariables, "scheduledWindow"),
    agentTimeZone: readDynamicString(dynamicVariables, "agentTimeZone"),
    requestedPhone,
    dialedPhone,
    testMode: readDynamicBoolean(dynamicVariables, "testMode"),
    assistantName: readDynamicString(dynamicVariables, "assistantName"),
    voiceVariant: readDynamicString(dynamicVariables, "voiceVariant"),
    voiceName: readDynamicString(dynamicVariables, "voiceName"),
    voiceId: readDynamicString(dynamicVariables, "voiceId"),
    openerVariant: readDynamicString(dynamicVariables, "openerVariant"),
    openerVariantLabel: readDynamicString(dynamicVariables, "openerVariantLabel"),
    openerScript: readDynamicString(dynamicVariables, "openerScript"),
    initialOpeningPolicy: readDynamicString(dynamicVariables, "initialOpeningPolicy"),
    declaredConversationPolicyVersion: readDynamicString(dynamicVariables, "declaredConversationPolicyVersion"),
  };
}

async function sendTranscriptEmailIfEnabled(params: {
  conversationId: string;
  metadata: CallMetadata;
  outcome: string;
  summary: string;
  transcript: string;
}): Promise<void> {
  if (!config.emailAlerts.sendCallTranscripts) {
    return;
  }

  try {
    await sendCallTranscriptEmail({
      agentName: params.metadata.fullName,
      requestedPhone: params.metadata.requestedPhone,
      dialedPhone: params.metadata.dialedPhone,
      listingAddress: params.metadata.listingAddress,
      rowNumber: params.metadata.rowNumber,
      callAttemptNumber: params.metadata.callAttemptNumber,
      conversationId: params.conversationId,
      outcome: params.outcome,
      summary: params.summary,
      transcript: params.transcript,
      testMode: params.metadata.testMode,
      assistantName: params.metadata.assistantName,
      voiceName: params.metadata.voiceName,
      voiceVariant: params.metadata.voiceVariant,
    });
  } catch (error) {
    logger.error("Call transcript email failed", {
      conversationId: params.conversationId,
      rowNumber: params.metadata.rowNumber,
      callAttemptNumber: params.metadata.callAttemptNumber,
      ...getErrorDetails(error),
    });
  }
}

async function processPostCallOutcome(
  conversationId: string,
  metadata: CallMetadata,
  options: PostCallOptions = {},
): Promise<boolean> {
  const conversation = await fetchConversation(conversationId);
  return processPostCallOutcomeForConversation(conversationId, metadata, conversation, options);
}

async function processPostCallOutcomeForConversation(
  conversationId: string, metadata: CallMetadata, conversation: ElevenLabsConversation, options: PostCallOptions = {},
): Promise<boolean> {
  const running = processingConversations.get(conversationId);
  if (running) return running;
  const operation = processPostCallOutcomeForConversationUnlocked(conversationId, metadata, conversation, options);
  processingConversations.set(conversationId, operation);
  const release = () => { if (processingConversations.get(conversationId) === operation) processingConversations.delete(conversationId); };
  void operation.then(release, release);
  return operation;
}

async function processPostCallOutcomeForConversationUnlocked(
  conversationId: string,
  metadata: CallMetadata,
  conversation: ElevenLabsConversation,
  options: PostCallOptions = {},
): Promise<boolean> {
  if (conversation.conversation_id === conversationId && ["done", "failed"].includes(conversation.status ?? "") &&
      !config.testMode && hasToolCall(conversation, MAYA_BUYER_REVIEW_TOOL)) {
    try {
      const status = await settleMayaBuyerReview({ conversationId, metadata }, conversation.transcript ?? []);
      if (status) logger.info("Maya buyer offer review reconciled", { conversationId, rowNumber: metadata.rowNumber, status });
    } catch {
      // Keep the item awaiting final review and preserve the normal call writeback.
      logger.warn("Maya buyer offer review final unconfirmed", { conversationId, rowNumber: metadata.rowNumber });
    }
  }
  if (processedConversationIds.has(conversationId)) {
    logger.info("Skipping already processed ElevenLabs post-call outcome", {
      conversationId,
      rowNumber: metadata.rowNumber,
    });
    return true;
  }

  const summary = conversation.analysis?.transcript_summary ?? transcriptText(conversation);
  const fullTranscript = transcriptForEmail(conversation, metadata.assistantName ?? "Emmy");
  const reviewFlags = commitmentReview(conversation.transcript);
  if (reviewFlags.length) {
    logger.warn("Maya commitment review required", {conversationId, rowNumber: metadata.rowNumber, reviewFlags});
  }
  const expectedFirstName = metadata.firstName ?? metadata.fullName.split(/\s+/)[0] ?? "";
  const automatedMessageTaker = isAutomatedMessageTakerConversation(conversation.transcript ?? []);
  const terminalCallResult = getAuthoritativeTerminalCallResult(conversation, metadata.callAttemptNumber, {
    firstName: expectedFirstName,
    lastName: metadata.lastName,
    fullName: metadata.fullName,
    email: metadata.email,
  });
  const buildPerformanceNotes = (outcome: string, performanceSummary = summary): string =>
    buildVoicePerformanceLog({
      callbackConsent: getExplicitCallbackConsent(conversation) ?? null,
      callbackAppointmentTime: getCallbackAppointmentTimeForPerformance(conversation),
      latestContactPreference: hasConfirmedInformationRequestAfterAbandonedTransfer(conversation) ? "email_only" : undefined,
      conversationId,
      metadata,
      conversation,
      outcome,
      summary: performanceSummary,
      transcript: fullTranscript,
      terminalCallResult,
    });
  const persistSheetUpdate = (payload: SheetUpdateRequest) => (options.postSheetUpdate ?? postSheetUpdate)({
    ...payload, voiceTerminalReceipt: { conversationId, phone: metadata.requestedPhone,
      fullName: metadata.fullName, listingAddress: metadata.listingAddress },
  });

  if (isAcceptedZeroDurationDisconnect(conversation)) {
    const outcome = "Provider accepted call but disconnected at zero seconds; no automatic retry";
    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: ACCEPTED_ZERO_DURATION_REVIEW,
      voiceReceiptOnly: true,
      voiceNotes: buildPerformanceNotes(outcome),
    });
    conversationsWithoutQueueRefill.add(conversationId);
    processedConversationIds.add(conversationId);
    return true;
  }

  // A verified callback is stronger than an earlier affirmative needs answer or
  // a generic hangup. Save notification work before lead persistence can fail.
  const callbackConsent = terminalCallResult === "do_not_call" ? undefined : getExplicitCallbackConsent(conversation);
  if (callbackConsent) {
    if (!["done", "failed"].includes(conversation.status ?? "") || !(Number(conversation.metadata?.call_duration_secs) > 0)) return false;
    const alerts = options.callbackAlerts ?? voiceCallbackAlerts;
    await alerts.enqueue({ conversationId, rowNumber: metadata.rowNumber, callAttemptNumber: metadata.callAttemptNumber,
      agentName: metadata.fullName, phone: metadata.requestedPhone, listingAddress: metadata.listingAddress,
      testMode: metadata.testMode, providerProofCall: metadata.providerProofCall });
    const callbackTime = callbackConsent.callbackTime;
    const handoffReady = shouldTreatAsHandoffReadyCallback(conversation);
    const outcome = buildCallbackResponseStatus(callbackTime, handoffReady);
    const previouslyCaptured = hasToolCall(conversation, "callback_requested");
    const endedByRequest = shouldTreatAsCallEndedByRequest(conversation);
    const payload = { rowNumber: metadata.rowNumber, callAttemptNumber: metadata.callAttemptNumber,
      ...(endedByRequest ? buildVoiceContactOutcomeUpdates("call_end_requested", conversation) : {
        callResult: "callback_requested", callbackRequested: "yes",
        ...(!previouslyCaptured ? { leadStatusCode: handoffReady ? "G" : "Y" } : {}),
        ...(!previouslyCaptured || callbackConsent.timingSource === "caller" ? { responseStatus: outcome, callbackTime } : {}),
      }),
      voiceNotes: buildPerformanceNotes(outcome), voiceTerminalReceipt: { conversationId, phone: metadata.requestedPhone,
        fullName: metadata.fullName, listingAddress: metadata.listingAddress } };
    let persistenceError: unknown;
    try { await (options.postSheetUpdate ?? persistVoiceContactOutcome)(payload); }
    catch (error) { persistenceError = error; }
    const notification = await alerts.settle(conversationId);
    logger.info("Verified phone callback captured and owner alert reconciled", { conversationId, rowNumber: metadata.rowNumber,
      callbackTime, notification, owningPersistenceConfirmed: !persistenceError });
    if (persistenceError) throw persistenceError;
    processedConversationIds.add(conversationId);
    return true;
  }

  const transferCompleted = hasSuccessfulTransfer(conversation);
  const transferAlert = getAcceptedLiveTransferNotification(conversation);
  if (transferAlert) {
    const alerts = options.callbackAlerts ?? voiceCallbackAlerts;
    await alerts.enqueue({ conversationId, rowNumber: metadata.rowNumber, callAttemptNumber: metadata.callAttemptNumber,
      agentName: metadata.fullName, phone: metadata.requestedPhone, listingAddress: metadata.listingAddress,
      testMode: metadata.testMode, providerProofCall: metadata.providerProofCall, liveTransfer: true });
    await alerts.settle(conversationId);
  }
  if (terminalCallResult && (terminalCallResult === "do_not_call" || !transferCompleted)) {
    if (conversation.status !== "done" && conversation.status !== "failed") return false;
    const outcome = terminalCallResult === "apparent_human_early_exit" &&
      !hasLiveHumanAfterAutomatedScreening(conversation) ? "Call ended without a follow-up request" :
      buildVoiceResponseStatus(terminalCallResult, undefined, metadata.assistantName);
    const terminalUpdate = terminalCallResult === "call_end_requested"
      ? buildVoiceContactOutcomeUpdates(terminalCallResult, conversation)
      : {
          callResult: terminalCallResult,
          responseStatus: outcome,
          ...(["do_not_call", "answered_not_interested", "identity_mismatch_voicemail", "wrong_contact"].includes(terminalCallResult)
            ? { leadStatusCode: "R" } : {}),
          ...(automatedMessageTaker && terminalCallResult !== "do_not_call" ? { leadStatusCode: "N" } : {}),
          ...(terminalCallResult === "apparent_human_early_exit" ? { leadStatusCode: "N" } : {}),
          ...(terminalCallResult === "gatekeeper_admin_early_exit" && hasCompletedGatekeeperMessage(conversation) &&
              metadata.callAttemptNumber === 1 ? { leadStatusCode: "" } : {}),
          ...(isFinalUnansweredVoiceResult(terminalCallResult, metadata.callAttemptNumber)
            ? { leadStatusCode: "N" } : {}),
          ...(terminalCallResult === "voicemail_left" ? { vmLeft: "yes" } : {}),
          callbackRequested: "",
          callbackTime: "",
          liveTransferRequested: "",
          liveTransferCompleted: "",
        };
    const terminalRequest = {
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      ...terminalUpdate,
      voiceNotes: buildPerformanceNotes(outcome),
    };
    if (terminalCallResult === "call_end_requested") await persistVoiceContactOutcome(terminalRequest);
    else await persistSheetUpdate(terminalRequest);
    await sendTranscriptEmailIfEnabled({ conversationId, metadata, outcome, summary, transcript: fullTranscript });
    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs authoritative terminal evidence persisted", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: terminalCallResult,
    });
    return true;
  }

  if (transferCompleted) {
    if (conversation.status !== "done") return false;
    const outcome = buildVoiceResponseStatus("warm_transfer_completed");
    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "warm_transfer_completed",
      responseStatus: outcome,
      leadStatusCode: "G",
      liveTransferRequested: "yes",
      liveTransferCompleted: "yes",
      voiceNotes: buildPerformanceNotes(outcome),
    });
    await sendTranscriptEmailIfEnabled({ conversationId, metadata, outcome, summary, transcript: fullTranscript });
    processedConversationIds.add(conversationId);
    return true;
  }

  const contactResult = getVoiceContactRequestResult(conversation);
  if (contactResult) {
    if (conversation.status !== "done" && conversation.status !== "failed") {
      return false;
    }
    const updates = buildVoiceContactOutcomeUpdates(contactResult, conversation);
    const handoffReview = contactResult === "interested_followup_review" && !transferAlert ? getMissingHandoffReview(conversation) : undefined;
    const outcome = updates.responseStatus!;
    await (options.postSheetUpdate ?? persistVoiceContactOutcome)({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      ...updates,
      voiceNotes: buildPerformanceNotes(outcome) + (handoffReview ? `\nCODEX_VOICE_TRANSFER_OPPORTUNITY_REVIEW_V1 ${JSON.stringify({ conversationId, ...handoffReview, callbackConsent: false, transferCompleted: false })}` : ""),
    });
    if (handoffReview) {
      const notification = await (options.notifyHandoffReview ?? notifyMissingHandoffReview)({ conversationId, metadata, review: handoffReview, transcript: fullTranscript });
      logger.info("Missing live connection owner review alert reconciled", { conversationId, rowNumber: metadata.rowNumber, notification });
    }
    await sendTranscriptEmailIfEnabled({
      conversationId, metadata, outcome, summary, transcript: fullTranscript,
    });
    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs terminal caller contact outcome persisted", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: contactResult,
    });
    return true;
  }

  if (metadata.providerProofCall && conversation.status === "done") {
    resetProviderCircuit(`Successful provider proof call ${conversationId}`);
    logger.info("Provider circuit reset after successful proof call", {
      conversationId,
      rowNumber: metadata.rowNumber,
    });
  }

  if (shouldTreatAsTelnyxD17Failure(conversation)) {
    const failureReason = getFailedConversationReason(conversation);
    const outcome = buildVoiceResponseStatus("provider_d17_failure");
    const outcomeSummary = `${failureReason}${summary ? ` ${summary}` : ""}`.trim();
    const circuit = recordTelnyxD17Failure({
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      reason: failureReason,
    });

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "provider_d17_failure",
      responseStatus: outcome,
      providerD17Failure: true,
      voiceNotes: buildPerformanceNotes(outcome, outcomeSummary),
    });

    processedConversationIds.add(conversationId);
    conversationsWithoutQueueRefill.add(conversationId);
    if (circuit.status.open) {
      await ensureProviderCircuitAlert();
    }
    logger.error("Telnyx D17 provider failure; call attempt preserved for retry", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      failureReason,
      consecutiveFailures: circuit.status.consecutiveFailures,
      circuitOpen: circuit.status.open,
    });
    return true;
  }

  if (shouldTreatAsProviderQuotaExceeded(conversation)) {
    const failureReason = getFailedConversationReason(conversation);
    const outcome = buildVoiceResponseStatus("provider_quota_exceeded");
    const outcomeSummary = `${failureReason}${summary ? ` ${summary}` : ""}`.trim();
    const circuit = recordProviderQuotaFailure({
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      reason: failureReason,
    });

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "provider_quota_exceeded",
      responseStatus: outcome,
      providerQuotaExceeded: true,
      voiceNotes: buildPerformanceNotes(outcome, outcomeSummary),
    });

    processedConversationIds.add(conversationId);
    conversationsWithoutQueueRefill.add(conversationId);
    await ensureProviderCircuitAlert();
    logger.error("ElevenLabs provider quota exceeded; call attempt will not be counted", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      failureReason,
      circuitOpen: circuit.status.open,
    });
    return true;
  }

  if (shouldTreatAsElevenLabsLlmFailure(conversation)) {
    const failureReason = getFailedConversationReason(conversation);
    const placed = Number(conversation.metadata?.call_duration_secs) > 0;
    const outcome = placed ? "ElevenLabs LLM failure after the call started - attempt preserved"
      : buildVoiceResponseStatus("provider_llm_failure");
    const outcomeSummary = `${failureReason}${summary ? ` ${summary}` : ""}`.trim();
    const circuit = recordElevenLabsLlmFailure({
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      reason: failureReason,
    });

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "provider_llm_failure",
      responseStatus: outcome,
      // A placed call has reached the recipient's line. Keep its exact attempt and
      // close the cold lane using the existing guarded terminal receipt path.
      ...(placed ? { voiceReceiptOnly: true } : { providerLlmFailure: true }),
      voiceNotes: buildPerformanceNotes(outcome, outcomeSummary),
    });

    processedConversationIds.add(conversationId);
    conversationsWithoutQueueRefill.add(conversationId);
    await ensureProviderCircuitAlert();
    logger.error(placed ? "ElevenLabs LLM provider failure after call start; attempt preserved"
      : "ElevenLabs LLM provider failure; call attempt will not be counted", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      failureReason,
      circuitOpen: circuit.status.open,
    });
    return true;
  }

  if (shouldTreatAsIdentityMismatchVoicemail(
    conversation,
    expectedFirstName,
    metadata.lastName ?? "",
    metadata.fullName,
    metadata.email ?? "",
  )) {
    const outcome = buildVoiceResponseStatus("identity_mismatch_voicemail");
    const mismatchSummary =
      "The recorded greeting explicitly identified another person or an unrelated business; the target was not reached and no sales handoff was created.";

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "identity_mismatch_voicemail",
      responseStatus: outcome,
      leadStatusCode: "N",
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome, `${mismatchSummary} ${summary}`.trim()),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary: mismatchSummary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded explicit voicemail identity mismatch", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }

  const gatekeeperAdminEarlyExit = !automatedMessageTaker && shouldTreatAsGatekeeperAdminEarlyExit(conversation, expectedFirstName);
  if (automatedMessageTaker || gatekeeperAdminEarlyExit || shouldTreatAsAgentUnavailable(conversation, expectedFirstName) || shouldTreatAsUnrelatedLiveBusiness(conversation, expectedFirstName)) {
    const callResult = gatekeeperAdminEarlyExit ? "gatekeeper_admin_early_exit" : "agent_not_available";
    const outcome = buildVoiceResponseStatus(callResult);

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult,
      responseStatus: outcome,
      ...(automatedMessageTaker || metadata.callAttemptNumber > 1 ? { leadStatusCode: "N" } : {}),
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded screening, hold, gatekeeper, or unavailable agent", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      summary,
      callResult,
      automatedMessageTaker,
    });
    return true;
  }

  if (shouldTreatAsRecordingArtifact(conversation)) {
    const isFirstAttempt = metadata.callAttemptNumber <= 1;
    const callResult = isFirstAttempt ? "no_answer_first_attempt" : "no_response_second_attempt";
    const outcome = buildVoiceResponseStatus(callResult);
    const recordingSummary =
      "Automated recording, call-screening system, phone tree, or canned playback answered; no live agent intent was confirmed.";

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult,
      responseStatus: outcome,
      ...(isFirstAttempt ? {} : { leadStatusCode: "N" }),
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome, `${recordingSummary} ${summary}`.trim()),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary: recordingSummary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback classified automated recording without human intent", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult,
    });
    return true;
  }

  if (shouldTreatAsHumanAnsweredNoBotResponse(conversation)) {
    const isFirstAttempt = metadata.callAttemptNumber <= 1;
    const callResult = isFirstAttempt
      ? "human_answered_no_bot_response"
      : "human_answered_no_bot_response_final_attempt";
    const outcome = buildVoiceResponseStatus(callResult);

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult,
      responseStatus: outcome,
      ...(isFirstAttempt ? {} : { leadStatusCode: "N" }),
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(
        outcome,
        `A live human greeting was captured, but the provider transcript contains no assistant turn. ${summary}`.trim(),
      ),
    });

    await sendTranscriptEmailIfEnabled({ conversationId, metadata, outcome, summary, transcript: fullTranscript });
    processedConversationIds.add(conversationId);
    logger.error("ElevenLabs post-call fallback recorded live answer with no bot response", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }

  if (hasToolCall(conversation, "information_requested")) {
    const outcome = buildVoiceResponseStatus("information_requested");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "information_requested",
      responseStatus: outcome,
      leadStatusCode: "G",
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    const providerStartedAtUnix = conversation.metadata?.start_time_unix_secs;
    const requestedPhone = normalizePhoneToE164(metadata.requestedPhone);
    const confirmedEmail = confirmedFinalInformationEmail(conversation);
    if (conversation.status === "done" && Number(conversation.metadata?.call_duration_secs) > 0 &&
        !metadata.testMode && !metadata.providerProofCall && conversation.conversation_id === conversationId &&
        typeof providerStartedAtUnix === "number" && confirmedEmail &&
        requestedPhone && requestedPhone === normalizePhoneToE164(metadata.dialedPhone)) {
      try {
        await requestInfoEmailApproval({
          rowNumber: metadata.rowNumber,
          phone: metadata.dialedPhone,
          email: confirmedEmail,
          conversationId,
          providerStartedAtUnix,
          conversationSummary: summary,
          conversationTranscript: fullTranscript,
        });
      } catch (error) {
        // Apps Script owns the durable terminal alert claim for handled failures.
        // Never send a second alert over SMTP on an ambiguous HTTP response.
        logger.error("Maya final information email approval unconfirmed", {
          conversationId, rowNumber: metadata.rowNumber,
          message: error instanceof Error ? error.message : "Unknown approval error",
        });
      }
    }

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call recorded information request", {
      conversationId,
      rowNumber: metadata.rowNumber,
    });
    return true;
  }


  if (hasToolCall(conversation, "not_interested") && shouldTreatAsDeferredContact(conversation)) {
    const outcome = buildVoiceResponseStatus("deferred_contact");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "deferred_contact",
      responseStatus: outcome,
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback corrected self-initiated future contact to deferred", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }

  if (hasToolCall(conversation, "not_interested")) {
    const updates = buildVoiceContactOutcomeUpdates(classifyElevenLabsNotInterested(conversation), conversation);
    const outcome = updates.responseStatus!;

    await persistVoiceContactOutcome({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      ...updates,
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback reconciled not-interested tool with caller evidence", {
      conversationId,
      rowNumber: metadata.rowNumber,
    });
    return true;
  }

  if (shouldTreatAsNotShortSale(conversation)) {
    const outcome = buildVoiceResponseStatus("not_short_sale");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "not_short_sale",
      responseStatus: outcome,
      leadStatusCode: "R",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded listing is not a short sale", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }

  if (shouldTreatAsAlreadyHasShortSaleHelp(conversation)) {
    const outcome = buildVoiceResponseStatus("already_working_with_negotiator");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "already_working_with_negotiator",
      responseStatus: outcome,
      leadStatusCode: "R",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded existing short sale help", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }



  if (shouldTreatAsTargetReachedSelfHandlingDisconnect(conversation, expectedFirstName)) {
    const outcome = buildVoiceResponseStatus("agent_reached_self_handling_disconnected");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "agent_reached_self_handling_disconnected",
      responseStatus: outcome,
      leadStatusCode: "N",
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded confirmed target self-handling before disconnect", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }

  // Keep actual contact decisions (including refusal) ahead of a quality incident.
  if (reviewFlags.length && !shouldTreatAsNotInterested(conversation) &&
      !shouldTreatAsVoicemail(conversation) && !shouldTreatAsNoAnswer(conversation) &&
      !shouldTreatAsDoNotCall(conversation) && !shouldTreatAsCallback(conversation)) {
    if (!["done", "failed"].includes(conversation.status ?? "")) return false;
    const outcome = "Maya commitment needs owner review: " + reviewFlags.join(", ");
    await persistSheetUpdate({
      rowNumber: metadata.rowNumber, callAttemptNumber: metadata.callAttemptNumber,
      callResult: "maya_commitment_review", responseStatus: outcome,
      voiceNotes: buildPerformanceNotes(outcome),
    });
    processedConversationIds.add(conversationId);
    return true;
  }

  if (shouldTreatAsAgentHungUp(conversation)) {
    const outcome = buildVoiceResponseStatus("call_received_agent_hung_up", undefined, metadata.assistantName);

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "call_received_agent_hung_up",
      responseStatus: outcome,
      leadStatusCode: "N",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded answered call that ended with agent hangup", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      summary,
    });
    return true;
  }


  const failedVoicemailOrNoAnswer = conversation.status === "failed"
    ? getVoicemailOrNoAnswerCallResult(conversation, metadata.callAttemptNumber)
    : undefined;
  if (failedVoicemailOrNoAnswer) {
    const isFirstAttempt = metadata.callAttemptNumber <= 1;
    const voicemailDetected = shouldTreatAsVoicemail(conversation);
    const voicemailLeft = voicemailDetected && hasDeliveredVoicemailMessage(conversation);
    const callResult = failedVoicemailOrNoAnswer;
    const outcome = buildVoiceResponseStatus(callResult);

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult,
      responseStatus: outcome,
      ...(isFirstAttempt ? {} : { leadStatusCode: "N" }),
      ...(voicemailLeft && isFirstAttempt ? { vmLeft: "yes" } : {}),
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback converted failed voicemail/no-answer into normal outcome handling", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      voicemailDetected,
      voicemailLeft,
      status: conversation.status,
    });
    return true;
  }

  if (conversation.status !== "done") {
    if (conversation.status === "failed") {
      const failureReason = getFailedConversationReason(conversation);
      const invalidDestinationNumber = isInvalidDestinationNumberFailure(conversation);
      if (!metadata.testMode && !metadata.providerProofCall && !invalidDestinationNumber &&
        conversation.conversation_id === conversationId &&
        conversation.metadata?.call_duration_secs === 0 &&
        !(conversation.transcript ?? []).some((item) => item.message && hasMeaningfulSpokenContent(item.message))) {
        const providerStart = conversation.metadata?.start_time_unix_secs;
        recordProviderStartFailure({ conversationId, rowNumber: metadata.rowNumber,
          callAttemptNumber: metadata.callAttemptNumber,
          occurredAt: typeof providerStart === "number" && Number.isFinite(providerStart)
            ? new Date(providerStart * 1000).toISOString() : new Date().toISOString(), reason: failureReason });
        await ensureProviderStartFailureAlert();
      }
      const outcome = getTerminalFailedConversationCallResult(conversation);
      const responseStatus = buildVoiceResponseStatus(outcome);
      const outcomeSummary = `${failureReason}${summary ? ` ${summary}` : ""}`.trim();

      if (transportFailureKind(conversation) === "destination_blocked") {
        await persistSheetUpdate({ rowNumber: metadata.rowNumber, callAttemptNumber: metadata.callAttemptNumber,
          callResult: "provider_destination_blocked", responseStatus: "Provider blocked destination; contact review required, no cold retry",
          voiceNotes: buildPerformanceNotes("Provider blocked destination; contact review required, no cold retry", outcomeSummary) });
      } else if (invalidDestinationNumber) {
        await persistSheetUpdate({
          rowNumber: metadata.rowNumber,
          callAttemptNumber: metadata.callAttemptNumber,
          callResult: outcome,
          responseStatus: "Invalid destination number; contact review required, no cold retry",
          voiceNotes: buildPerformanceNotes(responseStatus, outcomeSummary),
        });
      } else {
        await persistSheetUpdate({
          rowNumber: metadata.rowNumber,
          callAttemptNumber: metadata.callAttemptNumber,
          callResult: outcome,
          responseStatus,
          voiceNotes: buildPerformanceNotes(responseStatus, outcomeSummary),
        });
      }

      await sendTranscriptEmailIfEnabled({
        conversationId,
        metadata,
        outcome: responseStatus,
        summary: outcomeSummary,
        transcript: fullTranscript,
      });

      processedConversationIds.add(conversationId);
      logger.info(
        invalidDestinationNumber
          ? "ElevenLabs post-call fallback recorded invalid destination number"
          : "ElevenLabs post-call fallback recorded terminal failure before completion",
        {
          conversationId,
          rowNumber: metadata.rowNumber,
          callAttemptNumber: metadata.callAttemptNumber,
          status: conversation.status,
          failureReason,
        },
      );
      return true;
    }

    logger.info("ElevenLabs conversation not finished yet; will retry post-call outcome", {
      conversationId,
      rowNumber: metadata.rowNumber,
      status: conversation.status,
    });
    return false;
  }

  if (shouldTreatAsDeferredContact(conversation)) {
    const outcome = buildVoiceResponseStatus("deferred_contact");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "deferred_contact",
      responseStatus: outcome,
      callbackRequested: "",
      callbackTime: "",
      liveTransferRequested: "",
      liveTransferCompleted: "",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded self-initiated future contact as deferred", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }


  if (shouldTreatAsNotInterested(conversation)) {
    const outcome = buildVoiceResponseStatus("answered_not_interested");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "answered_not_interested",
      responseStatus: outcome,
      leadStatusCode: "R",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded not interested", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
    return true;
  }

  const hasLiveWordsBeforeDisconnect = (conversation.transcript ?? []).some((item, index, turns) => {
    if (item.role !== "user" || typeof item.message !== "string" || !hasMeaningfulSpokenContent(item.message)) return false;
    const answer = normalizeText(item.message).replace(/[.!?]+/g, "").trim();
    if (/^(?:hello|hi|hey|can you hear me|are you there|anyone there|\.\.\.)$/.test(answer)) return false;
    const priorAssistant = [...turns.slice(0, index)].reverse().find(prior =>
      (prior.role === "assistant" || prior.role === "agent") && typeof prior.message === "string")?.message ?? "";
    return answer.split(/\s+/).length >= 3 ||
      (/^(?:yes|yeah|yep|correct|it is)$/.test(answer) && (MAYA_LISTING_CHECK.test(priorAssistant) || /\bis\b.{1,120}\byour listing\?/i.test(priorAssistant)));
  });
  if (hasLiveWordsBeforeDisconnect && hasLiveHumanAssistantExchange(conversation) &&
      /(?:silence|no response|lost connection)/i.test(conversation.metadata?.termination_reason ?? "")) {
    // Callback, transfer and other protected dispositions have already been
    // handled above. A fragment or a listing confirmation alone is not a request.
    const needsReview = hasSubstantiveCallerRequest(conversation);
    const callResult = needsReview ? "contact_request_review" : "apparent_human_early_exit";
    const outcome = needsReview
      ? "Live person reached; connection lost; follow-up requires review"
      : "Call ended without a follow-up request";
    await persistSheetUpdate({ rowNumber: metadata.rowNumber, callAttemptNumber: metadata.callAttemptNumber,
      callResult, responseStatus: outcome, voiceNotes: buildPerformanceNotes(outcome) });
    processedConversationIds.add(conversationId);
    return true;
  }

  const voicemailOrNoAnswer = getVoicemailOrNoAnswerCallResult(conversation, metadata.callAttemptNumber);
  if (voicemailOrNoAnswer) {
    const isFirstAttempt = metadata.callAttemptNumber <= 1;
    const voicemailDetected = shouldTreatAsVoicemail(conversation);
    const voicemailLeft = voicemailDetected && hasDeliveredVoicemailMessage(conversation);
    const callResult = voicemailOrNoAnswer;
    const outcome = buildVoiceResponseStatus(callResult);

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult,
      responseStatus: outcome,
      ...(isFirstAttempt ? {} : { leadStatusCode: "N" }),
      ...(voicemailLeft && isFirstAttempt ? { vmLeft: "yes" } : {}),
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback recorded unanswered call", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      voicemailDetected,
      voicemailLeft,
      hadAssistantVoicemailMessage: hasDeliveredVoicemailMessage(conversation),
      finalOutcome: isFirstAttempt ? "follow_up_call_pending" : "no_response_closed_out",
    });
    return true;
  }

  if (metadata.callAttemptNumber <= 1) {
    const outcome = buildVoiceResponseStatus("no_answer_first_attempt");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "no_answer_first_attempt",
      responseStatus: outcome,
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback converted unclear answered call into retryable first miss", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      summary,
    });
    return true;
  }

  if (metadata.callAttemptNumber > 1) {
    const outcome = buildVoiceResponseStatus("no_response_second_attempt");

    await persistSheetUpdate({
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      callResult: "no_response_second_attempt",
      responseStatus: outcome,
      leadStatusCode: "N",
      voiceNotes: buildPerformanceNotes(outcome),
    });

    await sendTranscriptEmailIfEnabled({
      conversationId,
      metadata,
      outcome,
      summary,
      transcript: fullTranscript,
    });

    processedConversationIds.add(conversationId);
    logger.info("ElevenLabs post-call fallback converted unclear second attempt into no-response closeout", {
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
      summary,
    });
    return true;
  }

  await sendTranscriptEmailIfEnabled({
    conversationId,
    metadata,
    outcome: "No actionable outcome detected",
    summary,
    transcript: fullTranscript,
  });

  logger.info("ElevenLabs post-call fallback found no actionable outcome", {
    conversationId,
    rowNumber: metadata.rowNumber,
    summary,
  });
  processedConversationIds.add(conversationId);
  return true;
}

export async function handleElevenLabsPostCallWebhook(conversationId: string): Promise<boolean> {
  const metadata = getElevenLabsCallContextByConversationId(conversationId);

  if (!metadata) {
    logger.warn("Skipping ElevenLabs post-call webhook because call context was not found", {
      conversationId,
    });
    return false;
  }

  const done = await processPostCallOutcome(conversationId, metadata);

  if (done && shouldRequestQueueRefillAfterPostCall(conversationId)) {
    await requestVoiceQueueRefill({
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
  }

  return done;
}

export async function processPostCallOutcomeFromConversationId(
  conversationId: string,
  options: Pick<PostCallOptions, "postSheetUpdate" | "callbackAlerts"> & { requestQueueRefill?: typeof requestVoiceQueueRefill } = {},
): Promise<boolean> {
  const conversation = await fetchConversation(conversationId);
  const metadata = metadataFromConversation(conversation);

  if (!metadata) {
    logger.warn("Skipping ElevenLabs post-call webhook because conversation metadata could not be reconstructed", {
      conversationId,
      hasDynamicVariables: Boolean(conversation.conversation_initiation_client_data?.dynamic_variables),
      externalNumber: conversation.phone_call?.external_number,
    });
    return false;
  }

  const done = await processPostCallOutcomeForConversation(conversationId, metadata, conversation, options);

  if (done && shouldRequestQueueRefillAfterPostCall(conversationId)) {
    await (options.requestQueueRefill ?? requestVoiceQueueRefill)({
      conversationId,
      rowNumber: metadata.rowNumber,
      callAttemptNumber: metadata.callAttemptNumber,
    });
  }

  return done;
}

export function scheduleElevenLabsPostCallFallback(params: {
  conversationId: string;
  metadata: CallMetadata;
}): void {
  const run = (attempt: number) => {
    void processPostCallOutcome(params.conversationId, params.metadata)
      .then((done) => {
        if (done) {
          if (!shouldRequestQueueRefillAfterPostCall(params.conversationId)) {
            return;
          }

          void requestVoiceQueueRefill({
            conversationId: params.conversationId,
            rowNumber: params.metadata.rowNumber,
            callAttemptNumber: params.metadata.callAttemptNumber,
          }).catch((error) => {
            logger.error("Voice queue post-call refill failed; scheduler will retry", {
              conversationId: params.conversationId,
              message: error instanceof Error ? error.message : String(error),
            });
          });
          return;
        }

        if (shouldContinuePostCallFallback(attempt)) {
          setTimeout(() => run(attempt + 1), RETRY_DELAY_MS);
        }
      })
      .catch((error) => {
    logger.error("ElevenLabs post-call fallback failed", {
      conversationId: params.conversationId,
      rowNumber: params.metadata.rowNumber,
      callAttemptNumber: params.metadata.callAttemptNumber,
      attempt,
      ...getErrorDetails(error),
    });

        if (shouldContinuePostCallFallback(attempt)) {
          setTimeout(() => run(attempt + 1), RETRY_DELAY_MS);
        }
      });
  };

  setTimeout(() => run(1), FIRST_CHECK_DELAY_MS);

  logger.info("Scheduled ElevenLabs post-call fallback", {
    conversationId: params.conversationId,
    rowNumber: params.metadata.rowNumber,
    callAttemptNumber: params.metadata.callAttemptNumber,
    firstCheckDelayMs: FIRST_CHECK_DELAY_MS,
  });
}
