/** Offline only. One complete private A2:AP snapshot. No network or row writes.
 * Report the observable cohort separately from owner-reviewed conversions.
 * A schedule, unresolved start or completed voicemail is not a live contact.
 */
import { readFileSync } from "node:fs";
import { currentPhoneVoiceRow } from "./voicePhoneEpisode";
import { getVoicePhoneAttemptIdentity } from "./voicePhoneIdentity";
import { getVoiceRetryTrial, VOICE_RETRY_TRIAL } from "./voiceRetryTrial";
import {
  getVoiceBotAgentTimeZone, getVoiceBotLocalDateKey, getVoiceBotPreferredCallWindowName,
  normalizeMarker, normalizePhoneToE164, parseVoiceBotDate,
} from "./voiceSheet";

type Snapshot = { complete: boolean; through: string; values: unknown[][] };

export function voiceRetryScorecard(snapshot: Snapshot) {
  const through = Date.parse(snapshot.through);
  if (snapshot.complete !== true || !Number.isFinite(through) || !/(Z|[+-]\d\d:\d\d)$/.test(snapshot.through) ||
      !Array.isArray(snapshot.values)) throw new Error("Complete timestamped capture required");
  const counters = () => ({ observed: 0, immature: 0, mature: 0, noSecondStart: 0, secondNeedsProof: 0,
    secondWithReceipt: 0, outsideAssignedWindow: 0, finalNMarker: 0 });
  const arms = { same_afternoon: counters(), next_afternoon: counters() };
  const excluded = { ambiguousPhone: 0, incompleteFirstProof: 0 };
  const counts = new Map<string, number>();
  for (const values of snapshot.values) {
    const phone = normalizePhoneToE164(values[2]);
    counts.set(phone, (counts.get(phone) ?? 0) + 1);
  }
  for (const values of snapshot.values) {
    const row = currentPhoneVoiceRow(values);
    const first = parseVoiceBotDate(row[32]);
    if (!first || normalizeMarker(row[8]) !== "x") continue;
    const zone = getVoiceBotAgentTimeZone(row);
    const phone = normalizePhoneToE164(row[2]);
    const trial = getVoiceRetryTrial(first, zone, phone, row[33]);
    if (!trial) continue;
    if (counts.get(phone) !== 1) { excluded.ambiguousPhone++; continue; }
    const proof = getVoicePhoneAttemptIdentity(row);
    const second = parseVoiceBotDate(row[39]);
    // Require a matched, positive-duration, non-test final provider receipt
    // on this number for the first attempt. Second-only proof cannot stand in.
    const firstProof = getVoicePhoneAttemptIdentity(row.map((v,i) => i === 39 ? "" : v));
    if (first.getTime() > through || proof.reviewReason || firstProof.currentPhoneAttempts !== 1) {
      excluded.incompleteFirstProof++; continue;
    }
    const result = arms[trial.arm];
    result.observed++;
    if (through - first.getTime() < 7 * 86_400_000) { result.immature++; continue; }
    result.mature++;
    if (normalizeMarker(row[10]) === "n") result.finalNMarker++;
    if (!row[39] && !row[40]) { result.noSecondStart++; continue; }
    if (!second || !row[40] || second <= first || second.getTime() > through ||
        proof.unknownAttempts || proof.currentPhoneAttempts !== 2) { result.secondNeedsProof++; continue; }
    result.secondWithReceipt++;
    if (getVoiceBotLocalDateKey(second, zone) !== getVoiceBotLocalDateKey(new Date(trial.dueAt), zone) ||
        getVoiceBotPreferredCallWindowName(second, zone) !== "reach_afternoon_v1") result.outsideAssignedWindow++;
  }
  return { version: VOICE_RETRY_TRIAL.version, through: snapshot.through, arms, excluded };
}

if (require.main === module) {
  try {
    const data = JSON.parse(readFileSync(0, "utf8"));
    console.log(JSON.stringify(voiceRetryScorecard(data), null, 2));
  } catch {
    console.error("Invalid or incomplete local retry capture");
    process.exitCode = 1;
  }
}
