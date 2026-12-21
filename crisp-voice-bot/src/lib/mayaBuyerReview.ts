import { config } from "./config";
import { looksLikeDoNotCall } from "./elevenLabsDoNotCall";
import { isAutomatedMessageTakerConversation, isClippedScreeningInstruction, isCompletedRecordedMailboxGreeting } from "./elevenLabsRecordingState";
import { isExplicitServiceRefusalText } from "./elevenLabsServiceRefusal";
import { readProviderConversationHistory } from "./elevenLabsTerminalPermission";
import { appendGmailImportStateOnce, listGmailImportStates, readGmailImportState, writeGmailImportState } from "./gmailImportState";
import { getGoogleSheetsClient } from "./googleSheets";
import { readWithSheetsQuota } from "./sheetsReadQuota";
import { buildVoiceBotListingAddress, normalizePhoneToE164, normalizeString } from "./voiceSheet";
import type { CallMetadata } from "../types";

export const MAYA_BUYER_REVIEW_TOOL = "request_buyer_offer_review";
const PREFIX = "maya_buyer_offer_review_v1:";
const CONFIRMED = "Thanks. I’ve passed your request to our team.";
const UNCONFIRMED = "Thanks for letting me know.";
const normalize = (text: string) => text.toLowerCase().replace(/[’‘]/g, "'").replace(/\s+/g, " ").trim();

type Turn = { role?: string; message?: string | null; nativeVoicemail?: true };
type Preference = { method: "email" | "text" | "phone" | "unspecified";
  addressStatus: "caller_supplied" | "on_file_unverified" | "missing" | "not_applicable"; email?: string };
type Review = Preference & { conversationId: string; rowNumber: number; attempt: number; listingAddress: string;
  status: "awaiting_final" | "owner_review" | "withdrawn" | "identity_hold"; createdAt: string };
type Identity = { conversationId: string; metadata: CallMetadata };

const noAddress: Preference = { method: "unspecified", addressStatus: "not_applicable" };
const listingQuestion = /\bare you the (?:listing agent|agent handling)\b[^?]*\?/;
const listingAnswer = /^(?:yes|yeah|yep|i am|that's correct)(?:[,.! ]+(?:i am|that's me|this call (?:will|may) be recorded))?[.! ]*$/;
const selfConfirmed = /^i(?:'m| am) the listing agent(?:\b[^?]*)?[.! ]*$/;
const asksForBuyerFollowUp = /(?:^|\b(?:please|(?:can|could|would|will) you)\s+)(?:send|e-mail|email|text|share|forward|pass along|follow up (?:with|on))\b[^.!?]{0,90}\b(?:buyer|offer)s?\b|\b(?:i|we)(?: want| would like|'d like) to (?:see|review|receive)\b[^.!?]{0,90}\b(?:buyer|offer)s?\b/;
const withdrawal = /\b(?:never mind|nevermind|no thanks|not interested|cancel (?:that|it|the request)|(?:do not|don't) (?:send|forward|share) (?:it|that|the (?:buyer|offer|request)))\b/;
const address = /\b[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)+\b/gi;

export function buyerReviewPreference(turns: Turn[]): Preference | undefined {
  if (turns.some(turn => turn.nativeVoicemail) || isAutomatedMessageTakerConversation(turns)) return;
  let previousAgent = "";
  let confirmedAgent = false;
  let explicitRequest = false;
  let preference = noAddress;
  for (const turn of turns) {
    const message = normalize(turn.message ?? "");
    if (!/\p{L}/u.test(message)) continue;
    if (turn.role === "agent" || turn.role === "assistant") {
      previousAgent = message;
      continue;
    }
    if (turn.role !== "user") continue;
    if (looksLikeDoNotCall(message) || isExplicitServiceRefusalText(message) || withdrawal.test(message)) return;
    if (isClippedScreeningInstruction(message) || isCompletedRecordedMailboxGreeting(message) ||
        /\b(?:record your name|please stay on the line|you(?:'ve| have) reached the voicemail|record your message after the tone)\b/.test(message)) {
      confirmedAgent = false;
      explicitRequest = false;
      previousAgent = "";
      continue;
    }
    if (selfConfirmed.test(message) || (listingQuestion.test(previousAgent) && listingAnswer.test(message))) confirmedAgent = true;
    if (/\b(?:i(?:'m| am) not the listing agent|wrong (?:number|person)|the (?:listing )?agent (?:isn't|is not) (?:me|here|available))\b/.test(message)) return;
    if (confirmedAgent && asksForBuyerFollowUp.test(message) &&
      !/\b(?:if|hypothetically|suppose|for example|quoting|don't|do not)\b/.test(message)) explicitRequest = true;
    if (explicitRequest) {
      const emails = [...new Set(message.match(address) ?? [])];
      if (/\b(?:text (?:it to )?me|by (?:text|sms)|text only)\b/.test(message) || /^text[.! ]*$/.test(message)) {
        preference = { method: "text", addressStatus: "not_applicable" };
      } else if (/\b(?:call me(?: back)?|by phone|phone only)\b/.test(message) || /^phone[.! ]*$/.test(message)) {
        preference = { method: "phone", addressStatus: "not_applicable" };
      } else if (/\b(?:don't|do not|no) (?:e-mail|email)\b/.test(message)) {
        preference = noAddress;
      } else if (emails.length === 1) {
        preference = { method: "email", addressStatus: "caller_supplied", email: emails[0] };
      } else if (/\bon file\b/.test(message) &&
          (preference.method === "email" || /\b(?:email|e-mail|address on file)\b/.test(message + " " + previousAgent))) {
        preference = { method: "email", addressStatus: "on_file_unverified" };
      } else if (emails.length > 1 || /\b(?:wrong|different|new) (?:email|e-mail|address)\b/.test(message)) {
        preference = { method: "email", addressStatus: "missing" };
      } else if (/\be-?mail\b/.test(message) && preference.method !== "email") {
        preference = { method: "email", addressStatus: "missing" };
      }
    }
    previousAgent = "";
  }
  return confirmedAgent && explicitRequest ? preference : undefined;
}

function validIdentity({ conversationId, metadata }: Identity): boolean {
  const phone = normalizePhoneToE164(metadata.requestedPhone);
  return /^conv_[a-z0-9]{1,80}$/i.test(conversationId) && Number.isSafeInteger(metadata.rowNumber) &&
    metadata.rowNumber >= 2 && [1, 2].includes(metadata.callAttemptNumber) &&
    Boolean(phone && phone === normalizePhoneToE164(metadata.dialedPhone) && metadata.listingAddress?.trim()) &&
    metadata.testMode === false && !metadata.providerProofCall;
}

async function currentListing(metadata: CallMetadata): Promise<boolean> {
  const sheets = await getGoogleSheetsClient();
  const rowNumber = metadata.rowNumber;
  const tab = config.googleSheets.tabName.replace(/'/g, "''");
  const { data } = await readWithSheetsQuota(() => sheets.spreadsheets.values.get({
    spreadsheetId: config.googleSheets.sheetId, range: `'${tab}'!A${rowNumber}:AS${rowNumber}`,
  }, { timeout: 4_000, retry: false }));
  const row = data.values?.[0] ?? [];
  return normalizePhoneToE164(row[2]) === normalizePhoneToE164(metadata.requestedPhone) &&
    buildVoiceBotListingAddress(row) === metadata.listingAddress &&
    row.slice(0, 2).map(normalizeString).filter(Boolean).join(" ") === metadata.fullName &&
    normalizeString(row[10]) !== "R" && ![9, 12, 13, 28].some(index => looksLikeDoNotCall(normalizeString(row[index])));
}

function sameIdentity(a: Review | undefined, b: Identity): a is Review {
  return Boolean(a && a.conversationId === b.conversationId && a.rowNumber === b.metadata.rowNumber &&
    a.attempt === b.metadata.callAttemptNumber && a.listingAddress === b.metadata.listingAddress);
}

type ReviewDeps = {
  current?: typeof currentListing;
  append?: (key: string, value: Review) => Promise<Review>;
  read?: (key: string) => Promise<Review | undefined>;
  write?: (key: string, value: Review) => Promise<void>;
};

export async function captureMayaBuyerReview(identity: Identity, history: unknown, deps: ReviewDeps = {}) {
  const turns = readProviderConversationHistory(history);
  const preference = turns && buyerReviewPreference(turns);
  if (!validIdentity(identity) || !preference || !await (deps.current ?? currentListing)(identity.metadata)) return false;
  const { conversationId, metadata } = identity;
  const confirmed = await (deps.append ?? appendGmailImportStateOnce)(PREFIX + conversationId, {
    ...preference, conversationId, rowNumber: metadata.rowNumber, attempt: metadata.callAttemptNumber,
    listingAddress: metadata.listingAddress, status: "awaiting_final", createdAt: new Date().toISOString(),
  });
  return sameIdentity(confirmed, identity) && ["awaiting_final", "owner_review"].includes(confirmed.status) &&
    confirmed.method === preference.method && confirmed.addressStatus === preference.addressStatus && confirmed.email === preference.email;
}

export async function settleMayaBuyerReview(identity: Identity, turns: Turn[], deps: ReviewDeps = {}) {
  if (!validIdentity(identity)) return undefined;
  const read = deps.read ?? ((key: string) => readGmailImportState<Review | undefined>(key, undefined, true));
  const key = PREFIX + identity.conversationId;
  const saved = await read(key);
  if (!sameIdentity(saved, identity) || saved.status !== "awaiting_final") return saved?.status;
  const preference = buyerReviewPreference(turns);
  const current = preference && await (deps.current ?? currentListing)(identity.metadata);
  const status = !preference ? "withdrawn" : current ? "owner_review" : "identity_hold";
  const { email: _priorAddress, ...withoutAddress } = saved;
  const next: Review = { ...withoutAddress, ...(current ? preference : noAddress), status };
  await (deps.write ?? writeGmailImportState)(key, next);
  const confirmed = await read(key);
  if (!sameIdentity(confirmed, identity) || confirmed.status !== status || confirmed.method !== next.method ||
    confirmed.addressStatus !== next.addressStatus || confirmed.email !== next.email) throw new Error("Buyer review final readback was unconfirmed");
  return confirmed.status;
}

export async function mayaBuyerReviewStatus() {
  const records = await listGmailImportStates<Review>(PREFIX);
  return { awaitingFinal: records.filter(x => x.value.status === "awaiting_final").length,
    ownerReview: records.filter(x => x.value.status === "owner_review").length };
}

export function mayaBuyerReviewResponse(saved: boolean) {
  return { ok: saved, durablePersistenceConfirmed: saved, acknowledgment: saved ? CONFIRMED : UNCONFIRMED,
    nextAction: "If this is still the caller’s current preference, say acknowledgment once and wait. " +
      "A new question, correction, refusal, or contact preference overrides the acknowledgement. " +
      "This item is for owner review. Never promise a buyer or an offer, send an email, or infer callback or transfer consent from it." };
}
