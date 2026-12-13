import { createHash } from "node:crypto";
import {
  getNextVoiceBotFollowupAttemptWindowStart,
  getVoiceBotLocalDateKey,
  getVoiceBotPreferredCallWindowName,
  normalizeMarker,
  normalizePhoneToE164,
  parseVoiceBotDate,
  VOICE_BOT_COL_CALL_1_RESULT,
  VOICE_BOT_COL_CALL_1_SENT,
  VOICE_BOT_COL_CALL_ELIGIBLE,
  VOICE_BOT_COL_CALL_TIME_BUCKET,
  VOICE_BOT_COL_PHONE,
} from "./voiceSheet";

export const VOICE_RETRY_TRIAL = Object.freeze({
  version: "maya-retry-v1", startLocal: "2027-01-11", endLocalExclusive: "2027-05-11",
});

export type VoiceRetryTrial = {
  version: string;
  arm: "same_afternoon" | "next_afternoon";
  firstSentAt: string;
  dueAt: string;
};

// Stable across row moves. Do not reuse the first-call slot hash: this cohort
// consists solely of morning first calls. Group by actual local start, not run date.
export function getVoiceRetryTrial(
  first: Date | undefined, timeZone: string, phone: unknown, firstResult: unknown,
): VoiceRetryTrial | undefined {
  if (!first || !Number.isFinite(first.getTime()) || !timeZone ||
      !["voicemail_left", "voicemail_reached", "no_answer_first_attempt"].includes(normalizeMarker(firstResult))) {
    return undefined;
  }
  const normalized = normalizePhoneToE164(phone);
  if (!/^\+1\d{10}$/.test(normalized)) return undefined;
  const localDate = getVoiceBotLocalDateKey(first, timeZone);
  if (localDate < VOICE_RETRY_TRIAL.startLocal || localDate >= VOICE_RETRY_TRIAL.endLocalExclusive ||
      getVoiceBotPreferredCallWindowName(first, timeZone) !== "reach_morning_v1") return undefined;
  const version = VOICE_RETRY_TRIAL.version;
  const sameDay = createHash("sha256").update(version + ":" + normalized.slice(-10)).digest()[0] < 128;
  return {
    version, arm: sameDay ? "same_afternoon" : "next_afternoon", firstSentAt: first.toISOString(),
    dueAt: getNextVoiceBotFollowupAttemptWindowStart(first, timeZone, sameDay ? 0 : 1).toISOString(),
  };
}

// Explicit schedules and technical recovery lanes keep their owning policies.
// This helper determines timing only. It is never permission to place a call.
export function getAutomaticVoiceRetryTrial(row: unknown[], timeZone: string): VoiceRetryTrial | undefined {
  if (normalizeMarker(row[VOICE_BOT_COL_CALL_ELIGIBLE - 1]) !== "yes" ||
      normalizeMarker(row[VOICE_BOT_COL_CALL_TIME_BUCKET - 1]) !== "voice_call_2_due") return undefined;
  return getVoiceRetryTrial(parseVoiceBotDate(row[VOICE_BOT_COL_CALL_1_SENT - 1]), timeZone,
    row[VOICE_BOT_COL_PHONE - 1], row[VOICE_BOT_COL_CALL_1_RESULT - 1]);
}
