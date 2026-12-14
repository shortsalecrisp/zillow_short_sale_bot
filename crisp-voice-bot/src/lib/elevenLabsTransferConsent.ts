import { MAYA_JOIN_CHECK } from "./elevenLabsMayaTurns";
export type TransferConsentTranscriptItem = {
  role?: string;
  message?: string | null;
  tool_calls?: Array<{ tool_name?: string; name?: string; request_id?: string }>;
  tool_results?: Array<{ tool_name?: string; request_id?: string; is_error?: boolean; result_value?: string }>;
};

function normalizeText(value: string): string {
  return value.toLowerCase().replace(/[\u2018\u2019]/g, "'").replace(/\s+/g, " ").trim();
}

function isAssistantRole(role?: string): boolean {
  const normalizedRole = role?.toLowerCase();
  return normalizedRole === "assistant" || normalizedRole === "agent";
}

function hasToolCall(item: TransferConsentTranscriptItem, toolName: string): boolean {
  return (item.tool_calls ?? []).some((toolCall) => toolCall.tool_name === toolName || toolCall.name === toolName);
}

function getLiveTransferToolIndex(transcript: TransferConsentTranscriptItem[]): number {
  return transcript.findIndex((item) => hasToolCall(item, "live_transfer_requested"));
}

function latestMessageBefore(
  transcript: TransferConsentTranscriptItem[],
  beforeIndex: number,
  predicate: (item: TransferConsentTranscriptItem) => boolean,
): string {
  for (let index = beforeIndex - 1; index >= 0; index -= 1) {
    const item = transcript[index];
    if (predicate(item) && typeof item.message === "string" && item.message.trim() !== "") {
      return item.message.trim();
    }
  }

  return "";
}

function latestMessageIndexBefore(
  transcript: TransferConsentTranscriptItem[],
  beforeIndex: number,
  predicate: (item: TransferConsentTranscriptItem) => boolean,
): number {
  for (let index = beforeIndex - 1; index >= 0; index -= 1) {
    const item = transcript[index];
    if (predicate(item) && typeof item.message === "string" && item.message.trim() !== "") {
      return index;
    }
  }

  return -1;
}

function assistantOfferedImmediateLiveTransfer(message: string): boolean {
  const text = normalizeText(message);
  if (/\bjoin us\b/.test(text)) return MAYA_JOIN_CHECK.test(text);
  return (
    /\b(?:yoni|him)\b/.test(text) &&
    (/\b(?:right now|now|on the phone|hop on|hop on with us|bring (?:him|yoni) in|connect|transfer|patch)\b/.test(
      text,
    ) ||
      /\b(?:available|free)\s+(?:right\s+)?now\b/.test(text))
  );
}

function isDirectLiveTransferRequest(message: string): boolean {
  const text = normalizeText(message);
  return (
    /\b(?:connect me|transfer me|patch (?:me|him)|put (?:him|yoni) on|get (?:him|yoni) on|try (?:him|yoni)|see if (?:he|yoni) (?:is )?(?:available|free)|talk to yoni now|right now is fine|go ahead and (?:connect|try))\b/.test(text)
  );
}

function isSimplePositiveReply(message: string): boolean {
  const text = normalizeText(message)
    .replace(/[.!?]/g, "")
    .replace(/,+/g, " ")
    .trim();

  return (
    /^(?:yes|yeah|yep|sure|ok|okay|sounds good|go ahead|please do|i'd like that|i would like that|that's fine|that works|if (?:he|yoni)'?s available|if (?:he|yoni) is available|right now is fine)$/.test(text) ||
    /^(?:yes|yeah|yep|sure|ok|okay)\s+go ahead$/.test(text) ||
    /^(?:yes|yeah|yep|sure|ok|okay)\s+(?:please do|that's fine|that works)$/.test(text)
  );
}

function hasAmbiguousOrConflictingSignal(message: string): boolean {
  const text = normalizeText(message);

  return (
    text.includes("...") ||
    /\b(yes|yeah|ok|okay)\b[\s,.]+\1\b/.test(text) ||
    /\b(?:i,?\s+so|uh|um|huh|what|which|meeting|busy|driving|later|tomorrow|afternoon|not now|call (?:you|me|us)?\s*back|call later|can't talk|cannot talk)\b/.test(text)
  );
}

export function hasLiveTransferToolCall(transcript: TransferConsentTranscriptItem[]): boolean {
  return getLiveTransferToolIndex(transcript) !== -1;
}

function completeJoinOffer(message: string): boolean {
  return MAYA_JOIN_CHECK.test(message) ||
    /(?:^|[.!?]\s+)would you like me to (?:see|check) if yoni\b[^.!?]{0,100}\b(?:join (?:this|the) call|speak with you) (?:right )?now\?$/i.test(message.trim());
}

// Owner notification evidence only. Never authorizes a call or a transfer.
export function getAcceptedLiveTransferOffer(
  transcript: TransferConsentTranscriptItem[], isLive: (message: string) => boolean,
): { offer: string; reply: string } | undefined {
  let offer = "";
  let accepted: { offer: string; reply: string } | undefined;
  for (const turn of transcript) {
    if (!turn.message || !/[\p{L}\p{N}]/u.test(turn.message)) continue;
    if (isAssistantRole(turn.role)) {
      offer = completeJoinOffer(turn.message) ? turn.message : "";
    } else if (turn.role === "user") {
      const message = turn.message;
      if (isLive(message)) {
        const normalized = normalizeText(message);
        if (/\b(?:cancel|never mind|nevermind|not interested|no thanks|not now|(?:don't|do not) (?:call|connect|transfer|contact)|(?:only|just) (?:email|text|send)|(?:email|text) (?:me|us) instead|(?:i'll|i will) call you)\b/.test(normalized) ||
            (offer && /^(?:no|nope)[.! ]*$/.test(normalized))) accepted = undefined;
        else if (offer && !hasAmbiguousOrConflictingSignal(message) &&
          (isSimplePositiveReply(message) || /^(?:sure[, ]+yes|yes[, ]+sure)[.!]?$/.test(normalized))) accepted = { offer, reply: message };
      }
      offer = "";
    }
  }
  return accepted;
}

/** Historical reporting only. This is never used to authorize a transfer. */
export function getLiveTransferAvailabilityEvidence(transcript: TransferConsentTranscriptItem[]): {
  initialConsent: boolean;
  checkInterrupted: boolean;
} {
  const attemptedRequests = new Set<string>();
  let initialConsent = hasClearLiveTransferConsent(transcript);
  let checkInterrupted = false;
  let previousSpeaker: TransferConsentTranscriptItem | undefined;
  for (const turn of transcript) {
    for (const call of turn.tool_calls ?? []) {
      if ((call.tool_name ?? call.name) === "live_transfer_requested" && call.request_id) {
        attemptedRequests.add(call.request_id);
      }
    }
    checkInterrupted ||= (turn.tool_results ?? []).some(result =>
      result.tool_name === "live_transfer_requested" &&
      Boolean(result.request_id && attemptedRequests.has(result.request_id)) &&
      result.is_error === true && result.result_value === "Tool execution was abandoned due to user input");
    if (!turn.message || !/[a-z0-9]/i.test(turn.message)) continue;
    const offer = previousSpeaker?.message ?? "";
    if (turn.role === "user" && isAssistantRole(previousSpeaker?.role) &&
        completeJoinOffer(offer) &&
        !hasAmbiguousOrConflictingSignal(turn.message) &&
        (isSimplePositiveReply(turn.message) || /^(?:sure[, ]+yes|yes[, ]+sure)[.!]?$/.test(normalizeText(turn.message)))) {
      initialConsent = true;
    }
    previousSpeaker = turn;
  }
  return { initialConsent, checkInterrupted };
}

export function hasCallbackOrLaterSignal(
  transcript: TransferConsentTranscriptItem[],
  summary = "",
): boolean {
  const userText = normalizeText(
    transcript
      .filter((item) => item.role === "user" && typeof item.message === "string")
      .map((item) => item.message)
      .join(" "),
  );
  const text = normalizeText(`${summary} ${userText}`);

  return (
    /\b(?:meeting|busy|driving|can't talk|cannot talk|not a good time|with a client)\b/.test(text) &&
    /\b(?:later|tomorrow|afternoon|call (?:you|me|us)?\s*back|call later|callback|follow up)\b/.test(text)
  ) || /\b(?:later|tomorrow|afternoon)\b.{0,80}\bcall (?:you|me|us)?\s*back\b/.test(text);
}

export function hasClearLiveTransferConsent(
  transcript: TransferConsentTranscriptItem[],
  summary = "",
): boolean {
  const transferIndex = getLiveTransferToolIndex(transcript);
  if (transferIndex === -1 || hasCallbackOrLaterSignal(transcript.slice(0, transferIndex))) {
    return false;
  }

  const latestUserIndex = latestMessageIndexBefore(
    transcript,
    transferIndex,
    (item) => item.role === "user",
  );
  const latestUserMessage = latestUserIndex === -1 ? "" : transcript[latestUserIndex]?.message?.trim() ?? "";
  if (!latestUserMessage || hasAmbiguousOrConflictingSignal(latestUserMessage)) {
    return false;
  }

  if (isDirectLiveTransferRequest(latestUserMessage)) {
    return true;
  }

  // Pair consent with the offer before the caller's reply, not a later
  // procedural "hold on" message emitted before the transfer tool.
  const latestAssistantMessage = latestMessageBefore(
    transcript,
    latestUserIndex,
    (item) => isAssistantRole(item.role),
  );
  return assistantOfferedImmediateLiveTransfer(latestAssistantMessage) && isSimplePositiveReply(latestUserMessage);
}

export function isMisfiredLiveTransferRequest(
  transcript: TransferConsentTranscriptItem[],
  summary = "",
): boolean {
  return hasLiveTransferToolCall(transcript) && !hasClearLiveTransferConsent(transcript, summary);
}
