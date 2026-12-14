import axios from "axios";
import { config } from "./config";
import type { VoiceOutcomeRecoveryProof } from "./voiceOutcomeRecovery";
import { normalizePhoneToE164 } from "./voiceSheet";
import { fetchVoiceTerminalReceipt } from "./voiceTerminalReceipt";

export const CARRIER_DECLINED_NO_REDIAL = "carrier_declined_before_answer_no_redial";
export const CARRIER_RECEIPT_MARKER = "CODEX_VOICE_CARRIER_TERMINAL_RECEIPT_V1";

type ProviderPins = { agentId?: string; phoneNumberId?: string; callerId: string };
type CarrierLookup = { sipCallId: string; phone: string; caller: string; start: number };
type CarrierProof = { carrierRecordId: string; sipCallId: string; startedAt: string; finishedAt: string; sipStatus: "603" };

export function getStaleBusySipIdentity(
  value: unknown, conversationId: string, row: number, proof: VoiceOutcomeRecoveryProof, now: Date, pins: ProviderPins,
): CarrierLookup | undefined {
  const c = value as {
    conversation_id?: string; agent_id?: string; status?: string;
    has_audio?: boolean; has_user_audio?: boolean; has_response_audio?: boolean; transcript?: unknown[];
    metadata?: { start_time_unix_secs?: number; accepted_time_unix_secs?: number | null; call_duration_secs?: number;
      phone_call?: { direction?: string; type?: string; call_id?: string; call_result?: string;
        external_number?: string; agent_number?: string; phone_number_id?: string } };
    conversation_initiation_client_data?: { dynamic_variables?: Record<string, unknown> };
  } | null;
  const m = c?.metadata;
  const d = c?.conversation_initiation_client_data?.dynamic_variables ?? {};
  const p = m?.phone_call;
  const caller = normalizePhoneToE164(pins.callerId);
  const start = m?.start_time_unix_secs;
  const sentAt = Date.parse(proof.sentAt);
  if (!pins.agentId || !pins.phoneNumberId || !caller ||
      !/^conv_[a-z0-9]+$/i.test(conversationId) || c?.conversation_id !== conversationId || c.agent_id !== pins.agentId ||
      c.status !== "initiated" || m?.accepted_time_unix_secs !== null || m.call_duration_secs !== 0 ||
      !Array.isArray(c.transcript) || c.transcript.length || [c.has_audio, c.has_user_audio, c.has_response_audio].some(x => x !== false) ||
      !Number.isFinite(sentAt) || !Number.isSafeInteger(start) || Math.abs(start! * 1000 - sentAt) > 10_000 ||
      now.getTime() - start! * 1000 < 60 * 60_000 || p?.type !== "sip_trunking" || p.direction !== "outbound" ||
      p.call_result !== "busy" || p.phone_number_id !== pins.phoneNumberId ||
      !p.call_id || !/^otb_[a-z0-9]+$/i.test(p.call_id) ||
      Number(d.rowNumber) !== row || Number(d.callAttemptNumber) !== proof.callAttemptNumber ||
      ![false, "false"].includes(d.testMode as boolean | string) ||
      [d.providerProof, d.providerProofCall, d.isTestCall].some(x => x === true || x === 1 || x === "1" || String(x).toLowerCase() === "true") ||
      normalizePhoneToE164(p.agent_number) !== caller ||
      [p.external_number, d.requestedPhone, d.phone].some(x => normalizePhoneToE164(x) !== proof.phone) ||
      !proof.phone) return undefined;
  return { sipCallId: p.call_id, phone: proof.phone, caller, start: start! };
}

export function verifyCarrierDecline(value: unknown, lookup: CarrierLookup): CarrierProof | undefined {
  const response = value as { data?: Record<string, unknown>[]; meta?: { total_results?: number; total_pages?: number } } | null;
  if (!Array.isArray(response?.data) || response.data.length !== 1 || response.meta?.total_results !== 1 || response.meta.total_pages !== 1) return undefined;
  const d = response.data[0];
  const start = typeof d?.started_at === "string" ? Date.parse(d.started_at) : NaN;
  const finish = typeof d?.finished_at === "string" ? Date.parse(d.finished_at) : NaN;
  if (d?.record_type !== "sip-trunking" || d.sip_call_id !== lookup.sipCallId || d.direction !== "outbound" ||
      typeof d.id !== "string" || !/^[a-f0-9-]{36}$/i.test(d.id) || !d.connection_id ||
      normalizePhoneToE164(d.cld) !== lookup.phone || normalizePhoneToE164(d.cli) !== lookup.caller ||
      !Number.isFinite(start) || !Number.isFinite(finish) || Math.abs(start - lookup.start * 1000) > 10_000 ||
      finish < start || finish - start > 60_000 || d.answered_at !== null ||
      d.connected !== 0 || d.completed !== 0 || d.attempted !== 1 || d.call_sec !== 0 || d.billed_sec !== 0 ||
      d.sip_invite_failure_status !== "603" || d.hangup_cause !== "DECLINE") return undefined;
  return { carrierRecordId: d.id, sipCallId: lookup.sipCallId, startedAt: new Date(start).toISOString(),
    finishedAt: new Date(finish).toISOString(), sipStatus: "603" };
}

export async function fetchVerifiedCarrierDecline(
  receipt: unknown, conversationId: string, rowNumber: number, proof: VoiceOutcomeRecoveryProof, now: Date,
): Promise<CarrierProof | undefined> {
  const pins = { agentId: config.elevenLabs.agentId, phoneNumberId: config.elevenLabs.agentPhoneNumberId, callerId: config.telnyx.callerId };
  const lookup = getStaleBusySipIdentity(receipt, conversationId, rowNumber, proof, now, pins);
  if (!lookup) return undefined;
  const response = await axios.get("https://api.telnyx.com/v2/detail_records", {
    headers: { Authorization: `Bearer ${config.telnyx.apiKey}` }, timeout: 6_000,
    params: { "filter[record_type]": "sip-trunking", "filter[sip_call_id]": lookup.sipCallId,
      "filter[started_at][gte]": new Date(lookup.start * 1000 - 10_000).toISOString(),
      "filter[started_at][lte]": new Date(lookup.start * 1000 + 10_000).toISOString() },
  });
  const carrier = verifyCarrierDecline(response.data, lookup);
  if (!carrier) return undefined;
  const fresh = getStaleBusySipIdentity(await fetchVoiceTerminalReceipt(conversationId), conversationId, rowNumber, proof, now, pins);
  return fresh?.sipCallId === lookup.sipCallId && fresh.start === lookup.start ? carrier : undefined;
}
