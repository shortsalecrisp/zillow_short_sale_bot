import { createHash, randomUUID } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import type { sheets_v4 } from "googleapis";
import { normalizePhoneToE164 } from "./voiceSheet";

export const VOICE_START_GUARD_VERSION = "sheets-atomic-phone-v1";
const CLAIM_KEY = "crisp_voice_start_v1";
const ROW_KEY = "crisp_voice_start_row_v1";
const PROBE_KEY = "crisp_voice_probe_v1";
const PROBE_ROW_KEY = "crisp_voice_probe_row_v1";

type Identity = { phone: string; rowNumber: number; attempt: number };
type ClaimData = { d: string; r: number; a: number; t: number; q: string };
export type VoiceStartClaim = { id: number; key: string; value: string; rowId?: number };
export type VoiceStartClaimStore = ReturnType<typeof createVoiceStartClaimStore>;

function target(key: string, identity: string) {
  const digest = createHash("sha256").update(key).update(":").update(identity).digest();
  return { id: 1 + (digest.readUInt32BE() >>> 1) % 0x7ffffffe, digest: digest.subarray(0, 16).toString("hex") };
}

function decode(claim: VoiceStartClaim): ClaimData | undefined {
  try {
    const d = JSON.parse(claim.value) as ClaimData;
    if (claim.key !== CLAIM_KEY || !/^[a-f0-9]{32}$/.test(d.d) || !Number.isSafeInteger(d.r) || d.r < 2 ||
      ![1, 2].includes(d.a) || !Number.isSafeInteger(d.t) || d.t <= 0 ||
      typeof d.q !== "string" || !d.q.startsWith(`${d.r}-${d.a}-`)) return undefined;
    return d;
  } catch { return undefined; }
}

export function ownsVoiceStartClaim(claim: VoiceStartClaim, identity: Identity, requestId?: string): boolean {
  const d = decode(claim);
  const phone = normalizePhoneToE164(identity.phone);
  if (!phone || !d) return false;
  const expected = target(CLAIM_KEY, phone);
  return claim.id === expected.id && claim.rowId === target(ROW_KEY, String(identity.rowNumber)).id && d.d === expected.digest && d.r === identity.rowNumber &&
    d.a === identity.attempt && (requestId === undefined || d.q === requestId);
}

function sameRecord(record: sheets_v4.Schema$DeveloperMetadata | undefined, claim: VoiceStartClaim) {
  return record?.metadataId === claim.id && record.metadataKey === claim.key &&
    record.metadataValue === claim.value && record.visibility === "PROJECT" &&
    record.location?.spreadsheet === true;
}

export function createVoiceStartClaimStore(api: sheets_v4.Resource$Spreadsheets, spreadsheetId: string) {
  function entries(claim: VoiceStartClaim): VoiceStartClaim[] {
    return claim.rowId === undefined ? [claim] : [claim, {
      id: claim.rowId, key: claim.key === PROBE_KEY ? PROBE_ROW_KEY : ROW_KEY, value: claim.value,
    }];
  }

  // Explicit metadata IDs are spreadsheet-wide unique. One batch atomically claims both the lead row and phone.
  // A lost create acknowledgment never grants permission to call, even if GET sees our record.
  async function create(claim: VoiceStartClaim): Promise<"won" | "held" | "unavailable"> {
    try {
      const locks = entries(claim);
      const { data } = await api.batchUpdate({ spreadsheetId, requestBody: { requests: locks.map(lock => ({
        createDeveloperMetadata: { developerMetadata: {
          metadataId: lock.id, metadataKey: lock.key, metadataValue: lock.value,
          location: { spreadsheet: true }, visibility: "PROJECT",
        } },
      })) } }, { timeout: 10_000, retry: false });
      return locks.every((lock, index) => sameRecord(data.replies?.[index]?.createDeveloperMetadata?.developerMetadata, lock))
        ? "won" : "unavailable";
    } catch (error) {
      const status = (error as { response?: { status?: number } })?.response?.status;
      // Google exposes explicit-ID conflicts as a client error. A failed read is never ownership.
      if (status !== 400 && status !== 409) return "unavailable";
      const conflicts = await Promise.all(entries(claim).map(async lock => {
        try {
          const { data } = await api.developerMetadata.get({ spreadsheetId, metadataId: lock.id }, { timeout: 8_000, retry: false });
          return data.metadataId === lock.id && data.metadataValue !== lock.value;
        } catch { return false; }
      }));
      return conflicts.some(Boolean) ? "held" : "unavailable";
    }
  }

  async function release(claim: VoiceStartClaim): Promise<boolean> {
    // Match the nonce/value as well as the ID. A delayed release cannot erase a later owner's claim.
    const locks = entries(claim);
    const { data } = await api.batchUpdate({ spreadsheetId, requestBody: { requests: locks.map(lock => ({
      deleteDeveloperMetadata: { dataFilter: { developerMetadataLookup: {
        metadataId: lock.id, metadataKey: lock.key, metadataValue: lock.value, visibility: "PROJECT",
      } } },
    })) } }, { timeout: 10_000, retry: false });
    return locks.every((lock, index) =>
      (data.replies?.[index]?.deleteDeveloperMetadata?.deletedDeveloperMetadata ?? []).some(record => sameRecord(record, lock)));
  }

  return {
    async acquire(identity: Identity, now = new Date()) {
      const phone = normalizePhoneToE164(identity.phone);
      if (!phone || !Number.isSafeInteger(identity.rowNumber) || identity.rowNumber < 2 || ![1, 2].includes(identity.attempt)) {
        return { status: "unavailable" } as const;
      }
      const { id, digest } = target(CLAIM_KEY, phone);
      const startedAt = Math.floor(now.getTime() / 1000);
      const requestId = `${identity.rowNumber}-${identity.attempt}-${randomUUID()}`;
      const claim = { id, rowId: target(ROW_KEY, String(identity.rowNumber)).id, key: CLAIM_KEY, value: JSON.stringify({
        d: digest, r: identity.rowNumber, a: identity.attempt, t: startedAt, q: requestId,
      }) };
      const status = await create(claim);
      return status === "won" ? { status, claim, requestId, startedAt } as const : { status };
    },
    release,
    async releaseResolved(identity: Identity, requestId: string) {
      const phone = normalizePhoneToE164(identity.phone);
      if (!phone || !requestId) return false;
      const { id } = target(CLAIM_KEY, phone);
      const settle = async () => {
        try {
          const { data } = await api.developerMetadata.get({ spreadsheetId, metadataId: id }, { timeout: 8_000, retry: false });
          const claim = { id, rowId: target(ROW_KEY, String(identity.rowNumber)).id, key: data.metadataKey ?? "", value: data.metadataValue ?? "" };
          return sameRecord(data, claim) && ownsVoiceStartClaim(claim, identity, requestId) && await release(claim);
        } catch (error) {
          if ((error as { response?: { status?: number } })?.response?.status === 404) return false;
          throw error;
        }
      };

      try {
        return await settle();
      } catch (error) {
        const fault = error as { code?: string; response?: { status?: number } } | undefined;
        const transient = [408, 429, 500, 502, 503, 504].includes(fault?.response?.status ?? 0) ||
          ["ECONNABORTED", "ECONNRESET", "ETIMEDOUT"].includes(fault?.code ?? "");
        if (!transient) throw error;

        // Reload ownership before retrying a delete whose acknowledgement may have been lost.
        await wait(500);
        return settle();
      }
    },
    async probe() {
      const { id } = target(PROBE_KEY, randomUUID());
      const claims = [randomUUID(), randomUUID()].map(value => ({
        id, rowId: target(PROBE_ROW_KEY, value).id, key: PROBE_KEY, value,
      }));
      // Exercise the same network create-if-absent path, in a namespace that cannot start calls.
      const results = await Promise.all(claims.map(create));
      const index = results.indexOf("won");
      const cleaned = index >= 0 && await release(claims[index]);
      return { ok: results.filter(r => r === "won").length === 1 &&
        results.filter(r => r === "held").length === 1 && cleaned, results, cleaned };
    },
  };
}
