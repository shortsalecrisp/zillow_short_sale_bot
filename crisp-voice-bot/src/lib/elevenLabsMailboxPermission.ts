import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { matchesReviewedFirstName } from "./elevenLabsContactIdentity";
import { looksLikeCallEndingRequest, looksLikeDoNotCall } from "./elevenLabsDoNotCall";
import {
  hasReciprocalListingConversation, hasTerminalCarrierUnavailable, hasTerminalGoogleCallAssistUnavailable,
  hasTerminalVoicemailManagementMenu, isCompletedPersonalVoicemailGreeting, isRecordedNoVoicemailGreeting,
  isRecordedTextOnlyGreeting,
} from "./elevenLabsRecordingState";
import { readProviderConversationHistory } from "./elevenLabsTerminalPermission";

const SETTLE_MS = 10_000;
const END_PUNCTUATION = /[.!]$/;
const NO_MESSAGE = /\b(?:(?:mailbox|voice ?mail box) (?:is )?(?:currently )?full|(?:mailbox|voice ?mail box) (?:has not|hasn't) been set up|(?:mailbox|voice ?mail box) (?:cannot|can't) accept (?:any )?messages)\b/;
const READY = /^(?:(?:nothing has been recorded[.! ]+|(?:we have |the system has )?not detected a message[.! ]+))?(?:please )?(?:(?:record|start recording) your message after the (?:tone|beep)|(?:start recording|record) after the (?:tone|beep)|leave your message at the (?:tone|beep))\b(?:[.! ]*$|[.! ]+(?:simply hang up|press (?:#|pound)|when you have finished recording)\b)/;
const MENU = /^(?:(?:hi|hello)[.! ]+)?(?:thank you for calling[.! ]+)?(?:to speak (?:to|with) (?:a|an|our) [a-z -]{2,50},? )?(?:please )?(?:press|dial) (?:one|two|three|four|five|six|seven|eight|nine|zero|[0-9])[.! ]*$/;

type Decision = "settle" | "deliver" | "exit" | "live" | "hold";
type Permission = { ok: boolean; decision: Decision; wait_token: string };
const answer = (decision: Decision, wait_token = "", ok = true): Permission => ({ ok, decision, wait_token });
const normalize = (text: string) => text.trim().toLowerCase().replace(/[\u2018\u2019]/g, "'").replace(/\s+/g, " ");

function completeInvitation(text: string): boolean {
  if (isCompletedPersonalVoicemailGreeting(text)) return true;
  if (!END_PUNCTUATION.test(text) || /\?|\.{2,}|\b(?:i(?:'m| am) here|my greeting says|reading|for example)\b/.test(text)) return false;
  const namedGreeting = /^(?:(?:hi|hello)[.!?, ]+)?(?:you(?:'ve| have) reached|this is|thank you for calling)\b/.test(text);
  const textOption = /\b(?:text me|send me (?:a )?text)\b/.test(text);
  const farewell = /\b(?:thank you|thanks|(?:you )?have a (?:good|great|nice|blessed|wonderful) day|goodbye)[.! ]*$/.test(text) ||
    /\b(?:thank you|thanks)\b.{0,45}\bi look forward to (?:speaking|talking) (?:to|with) you(?: soon)?[.! ]*$/.test(text);
  const invitation = /\bleave (?:me |us )?(?:a |your )?(?:(?:brief|quick|detailed) (?:but detailed )?)?(?:message|voice ?mail|name\b.{0,24}\b(?:phone )?number)\b/.test(text);
  const officeClosing = /\b(?:someone|i|we) (?:will|'ll) (?:return your call|get back (?:to|with) you|call you back)\b/.test(text);
  return (namedGreeting && textOption && invitation && farewell) ||
    (invitation && officeClosing && (namedGreeting || /^(?:please|if you) leave\b/.test(text)) &&
      (farewell || /\b(?:as soon as possible|as soon as i can)[.! ]*$/.test(text)));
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
  const named = greeting.match(/^(?:(?:hi|hello)[.!?, ]+)?(?:you(?:'ve| have) reached|this is) ([a-z][a-z'-]+)\b/)?.[1];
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

// Only provider-bound transcript/attempt bindings from the authenticated tool
// may call this. A signed receipt proves wall time, not that audio was heard.
export function assessElevenLabsMailboxPermission(value: unknown, secret: string, now = Date.now()): Permission {
  const input = value as Record<string, unknown> | null;
  if (!secret || !input || typeof input.conversation_id !== "string" || !/^conv_[a-z0-9]+$/i.test(input.conversation_id)) return answer("hold", "", false);
  const entries = readProviderConversationHistory(input.history);
  if (!entries) return answer("hold", "", false);
  const attempt = input.attempt === 1 || input.attempt === "1" ? 1 : input.attempt === 2 || input.attempt === "2" ? 2 : 0;
  if (!attempt) return answer("hold");
  if (hasReciprocalListingConversation(entries)) return answer("live");

  const userEntries = entries.filter(entry => entry.role === "user" && /[\p{L}\p{N}]/u.test(entry.message ?? ""));
  const messages = userEntries.map(entry => normalize(entry.message!));
  const latest = messages.at(-1) ?? "";
  if (!latest) return answer("hold");
  if (looksLikeDoNotCall(latest) || looksLikeCallEndingRequest(latest) ||
      /\b(?:who is this|what(?:'s| is) this about|i(?:'m| am) (?:here|listening)|can you hear me|can you call me back|(?:don't|do not) (?:connect|transfer|call)|never mind)\b/.test(latest)) return answer("live");
  const menuKey = (text: string) => text.replace(/[.!?,]/g, "").replace(/\b0\b/g, "zero").replace(/\s+/g, " ").trim();
  const prior = messages.at(-2) ?? "";
  const repeatedMenu = END_PUNCTUATION.test(latest) && MENU.test(latest) &&
    END_PUNCTUATION.test(prior) && MENU.test(prior) && menuKey(prior) === menuKey(latest);
  if (repeatedMenu || hasTerminalVoicemailManagementMenu(entries) || hasTerminalCarrierUnavailable(entries) ||
    hasTerminalGoogleCallAssistUnavailable(entries) || isRecordedNoVoicemailGreeting(latest) || isRecordedTextOnlyGreeting(latest) ||
    (END_PUNCTUATION.test(latest) && NO_MESSAGE.test(latest) && !latest.includes("?") && !/\b(?:if|says|said|your mailbox)\b/.test(latest))) return answer("exit");

  const ready = END_PUNCTUATION.test(latest) && READY.test(latest);
  const ordinary = completeInvitation(latest);
  if (!ordinary && !ready) {
    if (/\?|\b(?:hello|hi|speaking|go ahead|send (?:me|us)|call (?:me|us) back)\b/.test(latest) &&
      !/\b(?:press|dial|hold|record|message|leave|calling|voicemail)\b/.test(latest)) return answer("live");
    return answer("hold");
  }
  const greetingIndex = ready ? messages.length - 2 : messages.length - 1;
  if (ready && (greetingIndex < 0 || !completeInvitation(messages[greetingIndex]))) return answer("hold");
  const first = typeof input.first_name === "string" ? normalize(input.first_name).split(" ")[0] ?? "" : "";
  const full = typeof input.full_name === "string" ? normalize(input.full_name) : "";
  if (isUnrelatedMailbox(messages, greetingIndex, first, full) || attempt === 2) return answer("exit");
  if (entries.some(entry => entry.role === "agent" && /\b(?:your listing|bring yoni|join this call now|would help with lender)\b/.test(normalize(entry.message ?? "")))) return answer("hold");
  if (ready) return answer("deliver");

  const fingerprint = createHash("sha256").update(JSON.stringify(messages)).digest("hex");
  const identity = `${input.conversation_id}:${attempt}:${fingerprint}`;
  const token = input.wait_token;
  if (typeof token === "string" && token !== "") {
    const started = verifyWaitToken(token, identity, secret);
    if (started !== null && now - started >= SETTLE_MS && now - started <= 60_000) return answer("deliver");
    return answer("hold", token);
  }
  const signature = createHmac("sha256", secret).update(`${identity}:${now}`).digest("hex");
  return answer("settle", `${now}.${signature}`);
}
