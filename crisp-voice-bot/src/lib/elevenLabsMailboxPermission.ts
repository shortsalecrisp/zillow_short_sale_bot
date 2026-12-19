import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { matchesReviewedFirstName } from "./elevenLabsContactIdentity";
import { looksLikeCallEndingRequest, looksLikeDoNotCall } from "./elevenLabsDoNotCall";
import {
  completedMailboxGreetings, hasReciprocalListingConversation, hasTerminalCarrierUnavailable, hasTerminalGoogleCallAssistUnavailable,
  hasTerminalMailboxDeliveryFailure,
  hasTerminalScreeningMailbox, hasTerminalVoicemailManagementMenu, isCompletedRecordedMailboxGreeting,
  isCarrierMailboxUnavailableNotice, isRecordedNoVoicemailGreeting,
  isRecordedTextOnlyGreeting, isRecordingTimerEvent,
} from "./elevenLabsRecordingState";
import { readProviderConversationHistory } from "./elevenLabsTerminalPermission";

export const MAILBOX_SETTLE_MS = 10_000;
const END_PUNCTUATION = /[.!]$/;
const READY = /^(?:(?:nothing has been recorded[.! ]+|(?:we have |the system has )?not detected a message[.! ]+))?(?:please )?(?:(?:record|start recording) your message after the (?:tone|beep)|(?:start recording|record) after the (?:tone|beep)|leave your message at the (?:tone|beep))\b(?:[.! ]*$|[.! ]+(?:simply hang up|press (?:#|pound)|when you have finished recording)\b)/;
const CARRIER_RECORD_PROMPT = /^(?:i (?:couldn't|could not) hear you[.!] please try again[.!] )?at the (?:tone|beep),? please record your message[.!] when you(?:'ve| have) finished recording,? (?:simply |you may )?hang up or press (?:pound|#) for (?:further|more) options[.!]$/;
const MENU = /^(?:(?:hi|hello)[.! ]+)?(?:thank you for calling[.! ]+)?(?:to speak (?:to|with) (?:a|an|our) [a-z -]{2,50},? )?(?:please )?(?:press|dial) (?:one|two|three|four|five|six|seven|eight|nine|zero|[0-9])[.! ]*$/;

type Decision = "settle" | "deliver" | "exit" | "live" | "hold";
type Permission = { ok: boolean; decision: Decision; wait_token: string };
const normalize = (text: string) => text.trim().toLowerCase().replace(/[\u2018\u2019]/g, "'").replace(/\s+/g, " ");

function completeInvitation(text: string): boolean {
  if (isRecordedNoVoicemailGreeting(text) || isRecordedTextOnlyGreeting(text) || isCarrierMailboxUnavailableNotice(text) ||
      /\b(?:do not|don't|dont|never) leave (?:me |us )?(?:a |any )?(?:message|voice ?mail)\b/.test(text)) return false;
  if (isCompletedRecordedMailboxGreeting(text)) return true;
  if (!END_PUNCTUATION.test(text) || /\?|\.{2,}|\b(?:i(?:'m| am) here|my greeting says|reading|for example)\b/.test(text)) return false;
  const namedGreeting = /^(?:(?:hi|hello)[.!?, ]+)?(?:you(?:'ve| have) reached|this is|it's|thank(?:s| you) for calling)\b/.test(text);
  const textOption = /\b(?:text me|send (?:me )?(?:a )?text|shoot me (?:a )?text)(?: message)?\b/.test(text);
  const farewell = /\b(?:thank you|thanks|(?:you )?have a (?:good|great|nice|blessed|wonderful|magical|fantastic) day|goodbye|bye(?:-bye)?)[.! ]*$/.test(text) ||
    /\b(?:thank you|thanks)\b.{0,45}\bi look forward to (?:speaking|talking) (?:to|with) you(?: soon)?[.! ]*$/.test(text) ||
    /\b(?:i hope you(?:'re| are) (?:having|enjoying)|hope you have) a (?:good|great|nice|wonderful) day[.! ]*$/.test(text);
  const invitation = /\bleave (?:me |us )?(?:a |your )?(?:(?:brief|quick|detailed) (?:but detailed )?)?(?:message|voice ?mail|name\b.{0,48}\b(?:(?:phone )?number|(?:a )?(?:brief )?message))\b/.test(text) ||
    /\bappreciate you leaving (?:me )?(?:a )?(?:message|voice ?mail)\b/.test(text);
  const officeClosing = /\b(?:(?:someone|one of (?:our|the) (?:team members|agents|staff)) will|(?:i|we)(?: will|'ll)) (?:return your call|get (?:right )?back (?:to|with) you|give you a call back|call you back)\b/.test(text);
  const completedClosing = farewell ||
    /\b(?:as soon as possible|as soon as i can|shortly)[.! ]*$/.test(text) ||
    /\b(?:thanks|thank you) for calling\b.{0,80}[.! ]*$/.test(text);
  const recordedUnavailable = /\b(?:(?:(?:we(?:'re| are)|i(?:'m| am)) )?(?:so )?sorry (?:we |i )?(?:missed your call|(?:am |are )?not able to take your call)|unable to answer|can't come to the phone|en este momento no puedo contestar)\b/.test(text);
  return (namedGreeting && textOption && invitation && farewell) ||
    (namedGreeting && textOption && invitation && officeClosing &&
      /\bi look forward to connecting with you(?: and making your real estate dreams a reality)?[.!]$/.test(text)) ||
    (invitation && officeClosing && (namedGreeting || /^(?:please|if you) leave\b/.test(text)) && completedClosing) ||
    (recordedUnavailable && invitation && officeClosing && farewell);
}

function isUnrelatedMailbox(messages: string[], index: number, firstName: string, fullName: string): boolean {
  const greeting = messages[index] ?? "";
  const surname = fullName.split(" ").at(-1);
  const names = new Set(greeting.match(/[a-z'-]+/g) ?? []);
  if (names.has(firstName) || (surname && surname !== firstName && names.has(surname))) return false;
  const newspaper = messages.slice(0, index).some(text =>
    /\b(?:thank you for (?:calling|contacting)|welcome to)\b.{0,80}\b(?:bulletin|newspaper|gazette)\b/.test(text) &&
    /\b(?:classifieds?|legal ads)\b/.test(text) && /\b(?:menu options|extension|press|dial)\b/.test(text));
  if (newspaper && /\b(?:classifieds?|invoices|publisher|office coordinator)\b/.test(greeting)) return true;
  const named = greeting.match(/^(?:(?:hi|hello|hey)(?:,? there)?[.!?, ]+)?(?:(?:thanks|thank you)(?: so much)? for calling[.!?, ]+)?(?:you(?:'ve| have) reached|this is|it's) ([a-z][a-z'-]+)\b/)?.[1];
  return Boolean(/^[a-z][a-z'-]{2,}$/.test(firstName) && named && !matchesReviewedFirstName(named, firstName) &&
    named !== firstName && named[0] !== firstName[0] &&
    !/\b(?:team|group|office|realty|realtors?|brokerage|properties|homes|associates|department|administration)\b/.test(greeting));
}

function verifyWaitToken(value: unknown, identity: string, secret: string): number | null {
  if (typeof value !== "string" || !/^\d{13}\.[a-f0-9]{64}$/.test(value)) return null;
  const [started, signature] = value.split(".");
  const want = createHmac("sha256", secret).update(`${identity}:${started}`).digest();
  return timingSafeEqual(want, Buffer.from(signature, "hex")) ? Number(started) : null;
}

function receiptIdentity(conversationId: string, attempt: number, messages: string[]): string {
  const fingerprint = createHash("sha256").update(JSON.stringify(messages)).digest("hex");
  return `${conversationId}:${attempt}:${fingerprint}`;
}

function callerTurns(entries: NonNullable<ReturnType<typeof readProviderConversationHistory>>) {
  return entries.flatMap(({ role, message }, index) => role === "user" && message && /[\p{L}\p{N}]/u.test(message) &&
    !isRecordingTimerEvent(message) ? [{ index, text: normalize(message) }] : []);
}

// A tool-dispatch node waits; it never speaks or returns delivery permission.
// A separate guard invocation is required with freshly bound caller history.
export function getMailboxQuietWaitMs(value: unknown, secret: string, now = Date.now()): number | null {
  const input = value as Record<string, unknown> | null;
  if (!secret || !input || typeof input.conversation_id !== "string" ||
      !/^conv_[a-z0-9]+$/i.test(input.conversation_id) || ![1, "1"].includes(input.attempt as number | string)) return null;
  const entries = readProviderConversationHistory(input.history);
  if (!entries) return null;
  const messages = callerTurns(entries).map(turn => turn.text);
  const started = verifyWaitToken(input.wait_token, receiptIdentity(input.conversation_id, 1, messages), secret);
  if (started === null || started > now || now - started > 60_000) return null;
  return Math.max(0, MAILBOX_SETTLE_MS - (now - started));
}

// Only provider-bound transcript/attempt bindings from the authenticated tool
// may call this. A signed receipt proves wall time, not that audio was heard.
export function assessElevenLabsMailboxPermission(value: unknown, secret: string, now = Date.now()): Permission {
  const input = value as Record<string, unknown> | null;
  if (!secret || !input || typeof input.conversation_id !== "string" || !/^conv_[a-z0-9]+$/i.test(input.conversation_id)) {
    return { ok: false, decision: "hold", wait_token: "" };
  }
  const attempt = input.attempt === 1 || input.attempt === "1" ? 1 : input.attempt === 2 || input.attempt === "2" ? 2 : 0;
  // The existing tool writes wait_token back to the conversation. Keep a
  // one-shot receipt once delivery is authorized, even if native events are
  // missing from a subsequent history binding or a caller interrupts.
  const authorizationSignature = createHmac("sha256", secret).update(`voicemail-authorized:${input.conversation_id}:${attempt}`).digest();
  const priorReceipt = typeof input.wait_token === "string" && /^authorized\.[a-f0-9]{64}$/.test(input.wait_token) &&
    timingSafeEqual(authorizationSignature, Buffer.from(input.wait_token.slice("authorized.".length), "hex"));
  const answer = (decision: Decision, wait_token = "", ok = true): Permission => ({
    ok,
    decision: decision === "deliver" && priorReceipt ? "hold" : decision,
    wait_token: priorReceipt || decision === "deliver" ? "authorized." + authorizationSignature.toString("hex") : wait_token,
  });
  const entries = readProviderConversationHistory(input.history);
  if (!entries) return answer("hold", "", false);
  if (!attempt) return answer("hold");
  if (hasReciprocalListingConversation(entries)) return answer("live");

  const turns = callerTurns(entries);
  const messages = turns.map(turn => turn.text);
  const latest = messages.at(-1) ?? "";
  if (!latest) return answer("hold");
  if (messages.some(text => looksLikeDoNotCall(text) || looksLikeCallEndingRequest(text))) return answer("live");
  if (/\b(?:who is this|what(?:'s| is) this about|i(?:'m| am) (?:here|listening)|can you hear me|can you call me back|(?:don't|do not) (?:connect|transfer|call)|never mind)\b/.test(latest)) return answer("live");
  if (/^(?:please[, ]+)?(?:hold on|hold please|please hold|please wait|wait(?: a (?:second|moment))?)[.! ]*$/.test(latest)) return answer("live");
  const menuKey = (text: string) => text.replace(/[.!?,]/g, "").replace(/\b0\b/g, "zero").replace(/\s+/g, " ").trim();
  const prior = messages.at(-2) ?? "";
  const repeatedMenu = END_PUNCTUATION.test(latest) && MENU.test(latest) &&
    END_PUNCTUATION.test(prior) && MENU.test(prior) && menuKey(prior) === menuKey(latest);
  const greetings = completedMailboxGreetings(entries, text => isCompletedRecordedMailboxGreeting(text) || completeInvitation(text));
  const latestGreeting = greetings.get(turns.at(-1)?.index ?? -1)?.text ?? latest;
  const screeningMailbox = hasTerminalScreeningMailbox(entries);
  const combinedFullMailbox = /^(?:please leave your message for [^.]{1,80}[.! ]+)?sorry,? (?:the )?mailbox is full\b/.test(latest);
  if (repeatedMenu || hasTerminalVoicemailManagementMenu(entries) || hasTerminalCarrierUnavailable(entries) || (screeningMailbox && attempt === 2) ||
    hasTerminalGoogleCallAssistUnavailable(entries) || isRecordedNoVoicemailGreeting(latestGreeting) || isRecordedTextOnlyGreeting(latestGreeting) ||
    isCarrierMailboxUnavailableNotice(latestGreeting) || combinedFullMailbox || hasTerminalMailboxDeliveryFailure(entries, false)) return answer("exit");

  const preliminaryCarrier = /^your call has been forwarded to (?:an )?automated (?:voice messaging|voicemail) system[.! ]*$/.test(latest);
  const isPreliminaryUnavailable = (text: string) => /^(?:(?:telephone number[, ]+)?[+\d ()-]{7,}[.! ]+)?can't take your call now[.! ]*$/.test(text) ||
    /^[+\d ()-]{7,} is not available[.! ]*$/.test(text);
  const preliminaryUnavailable = isPreliminaryUnavailable(latest);
  if (attempt === 1 && (preliminaryCarrier || preliminaryUnavailable)) {
    const identity = receiptIdentity(input.conversation_id, attempt, messages);
    if (typeof input.wait_token === "string" && input.wait_token !== "") return answer("hold", input.wait_token);
    const signature = createHmac("sha256", secret).update(`${identity}:${now}`).digest("hex");
    return answer("settle", `${now}.${signature}`);
  }
  const carrierReadyText = latest.replace(/^(?:[+\d ()-]{7,}|[a-z][a-z' -]{1,80}) is not available[.! ]+/, "");
  const standaloneCarrierReady = /^(?:at the (?:tone|beep),? please record your message|(?:please )?(?:record|leave) your message (?:at|after) the (?:tone|beep))\b/.test(carrierReadyText) &&
    /\b(?:hang up|press (?:one|1|#|pound)|more options|callback number)\b/.test(carrierReadyText);
  const priorCarrierFragment = /^your call has been forwarded to (?:an )?automated (?:voice messaging|voicemail) system[.! ]*$/.test(prior) ||
    /^(?:[+\d ()-]{7,}|[a-z][a-z' -]{1,80}) is not available[.! ]*$/.test(prior) || isPreliminaryUnavailable(prior);
  const carrierReadyAfterFragment = standaloneCarrierReady && priorCarrierFragment;
  const screeningReady = attempt === 1 && screeningMailbox;
  const freshCarrierPrompt = CARRIER_RECORD_PROMPT.test(latest) && !carrierReadyAfterFragment;
  // A repeated carrier cue can still be fresh, but cannot borrow permission
  // across an intervening live turn, hold, stop or different recording.
  let precedingGreetingIndex = messages.length - 2;
  if (freshCarrierPrompt) {
    while (precedingGreetingIndex >= 0 && CARRIER_RECORD_PROMPT.test(messages[precedingGreetingIndex])) precedingGreetingIndex -= 1;
    const turnIndex = turns[precedingGreetingIndex]?.index;
    if (turnIndex === undefined) return answer("hold");
    const invitation = greetings.get(turnIndex)?.text;
    if (!invitation || !completeInvitation(invitation) || entries.slice(turnIndex + 1).some(entry =>
      entry.role === "agent" && /[\p{L}\p{N}]/u.test(entry.message ?? ""))) return answer("hold");
  }
  const ready = screeningReady || carrierReadyAfterFragment ||
    freshCarrierPrompt ||
    (latestGreeting === latest && END_PUNCTUATION.test(latest) && READY.test(latest));
  const ordinary = screeningReady || carrierReadyAfterFragment || completeInvitation(latestGreeting);
  if (!ordinary && !ready) {
    if (/\?|\b(?:hello|hi|speaking|go ahead|send (?:me|us)|call (?:me|us) back)\b/.test(latest) &&
      !/\b(?:press|dial|hold|record|message|leave|calling|voicemail)\b/.test(latest)) return answer("live");
    return answer("hold");
  }
  // A completed native record-after-tone instruction is sufficient for a
  // silent second-attempt exit, not for first-attempt delivery on its own.
  if (attempt === 2) return answer("exit");
  const directReady = screeningReady || carrierReadyAfterFragment;
  const greetingIndex = ready && !directReady ? precedingGreetingIndex : messages.length - 1;
  const greeting = ready && !directReady ? greetings.get(turns[greetingIndex]?.index ?? -1)?.text : latestGreeting;
  if (ready && !directReady && (!greeting || !completeInvitation(greeting))) return answer("hold");
  const first = typeof input.first_name === "string" ? normalize(input.first_name).split(" ")[0] ?? "" : "";
  const full = typeof input.full_name === "string" ? normalize(input.full_name) : "";
  if (!directReady && isUnrelatedMailbox(messages.map((text, index) => index === greetingIndex ? greeting ?? text : text), greetingIndex, first, full)) return answer("exit");
  if (entries.some(entry => entry.nativeVoicemail || (entry.role === "agent" &&
    /\b(?:your listing|are you the listing agent for|bring yoni|join this call now|join us now|would help with lender|would that help on this one)\b/.test(normalize(entry.message ?? ""))))) return answer("hold");
  if (ready) return answer("deliver");

  const identity = receiptIdentity(input.conversation_id, attempt, messages);
  const token = input.wait_token;
  if (typeof token === "string" && token !== "") {
    const started = verifyWaitToken(token, identity, secret);
    if (started !== null && now - started >= MAILBOX_SETTLE_MS && now - started <= 60_000) return answer("deliver");
    return answer("hold", token);
  }
  const signature = createHmac("sha256", secret).update(`${identity}:${now}`).digest("hex");
  return answer("settle", `${now}.${signature}`);
}
