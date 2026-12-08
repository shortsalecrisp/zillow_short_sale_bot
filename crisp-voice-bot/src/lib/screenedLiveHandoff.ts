import { createHmac, timingSafeEqual } from "node:crypto";
import { buildLiveTransferAnnouncement } from "./ownerCallAnnouncement";
import { responseXml, xmlEscape } from "./returnCallFlow";

export const SCREENED_HANDOFF_CELL = "+19542053205";
export const SCREENED_HANDOFF_TTL_MS = 55_000;
const tokenPattern = /^[a-f0-9]{48}$/;
const sidPattern = /^[a-z0-9:_-]{8,200}$/i;
const unavailable = responseXml("<Say>Yoni is not available right now. Thank you for your time.</Say><Hangup/>");
const hangup = responseXml("<Hangup/>");
const stages = ["screen", "accept", "result"] as const;
type Stage = typeof stages[number];
type Phase = "prepared" | "dial_issued" | "screened" | "accepted" | "closed";

export type ScreenedHandoffLease = {
  conversationId: string;
  rowNumber: number;
  attempt: 1 | 2;
  phone: string;
  announcement: string;
  expiresAt: number;
  phase: Phase;
  parent?: string;
  account?: string;
  cellLeg?: string;
  acceptedAt?: number;
};
export type ScreenedHandoffSettings = {
  baseUrl: string;
  sipHost: string;
  applicationId: string;
  callerId: string;
  secret: string;
};
export type ScreenedHandoffStore = {
  read: (key: string) => Promise<ScreenedHandoffLease | null>;
  write: (key: string, value: ScreenedHandoffLease) => Promise<void>;
};

const hmac = (secret: string, values: unknown[]) => createHmac("sha256", secret).update(JSON.stringify(values)).digest("hex");
export function screenedHandoffToken(secret: string, conversationId: string): string {
  return hmac(secret, ["screened-live-handoff-v1", conversationId]).slice(0, 48);
}
const storageKey = (secret: string, token: string) => "screened_live_handoff_v1:" + hmac(secret, ["storage", token]);

function validHex(value: string, expected: string): boolean {
  return /^[a-f0-9]+$/.test(value) && value.length === expected.length &&
    timingSafeEqual(Buffer.from(value, "hex"), Buffer.from(expected, "hex"));
}
export function screenedHandoffIngressKey(secret: string, sipHost: string): string {
  return hmac(secret, ["screened-live-handoff-ingress-v1", sipHost]);
}

export function parseScreenedHandoffDestination(value: string, host: string): string | null {
  const match = /^(?:sips?:)?([a-f0-9]{48})@([a-z0-9.-]+)(?::(?:5060|5061))?$/i.exec(value);
  return match && match[2].toLowerCase() === host ? match[1].toLowerCase() : null;
}

export function liveHandoffStageUrl(settings: ScreenedHandoffSettings, token: string, lease: ScreenedHandoffLease, stage: Stage): string {
  const url = new URL(settings.baseUrl + "/live-handoffs/" + stage);
  url.searchParams.set("ticket", token);
  url.searchParams.set("sig", hmac(settings.secret, ["stage", token, lease.parent, stage, lease.expiresAt]));
  return url.toString();
}

export function buildScreenedCellDial(settings: ScreenedHandoffSettings, screen: string, result: string): string {
  if (!/^\+[1-9]\d{7,14}$/.test(settings.callerId)) throw new Error("Invalid screened handoff caller ID");
  return responseXml(`<Dial action="${xmlEscape(result)}" method="POST" timeout="20" callerId="${settings.callerId}" record="do-not-record"><Number url="${xmlEscape(screen)}">${SCREENED_HANDOFF_CELL}</Number></Dial>`);
}

// Like the existing return-call flow, the deployment must remain single-instance:
// BotState is durable, and this lock makes instruction handling exclusive locally.
const locks = new Map<string, Promise<void>>();
async function serial<T>(key: string, run: () => Promise<T>): Promise<T> {
  const previous = locks.get(key);
  let release!: () => void;
  const current = new Promise<void>(resolve => { release = resolve; });
  locks.set(key, current);
  await previous;
  try { return await run(); }
  finally {
    release();
    if (locks.get(key) === current) locks.delete(key);
  }
}

function validLease(lease: ScreenedHandoffLease, token: string, settings: ScreenedHandoffSettings): boolean {
  return Boolean(lease && /^conv_[a-z0-9]{10,80}$/i.test(lease.conversationId) &&
    screenedHandoffToken(settings.secret, lease.conversationId) === token &&
    Number.isSafeInteger(lease.rowNumber) && lease.rowNumber >= 2 && [1, 2].includes(lease.attempt) &&
    /^\+[1-9]\d{7,14}$/.test(lease.phone) && typeof lease.announcement === "string" &&
    lease.announcement.length > 0 && lease.announcement.length <= 1500 &&
    Number.isSafeInteger(lease.expiresAt) && ["prepared", "dial_issued", "screened", "accepted", "closed"].includes(lease.phase));
}

export async function prepareScreenedHandoff(
  settings: ScreenedHandoffSettings, store: ScreenedHandoffStore,
  input: Pick<ScreenedHandoffLease, "conversationId" | "rowNumber" | "attempt" | "phone"> &
    { agentName: string; listingAddress: string },
  now = Date.now(),
): Promise<string | null> {
  const { conversationId, rowNumber, attempt, phone, agentName, listingAddress } = input;
  if (!agentName.trim() || !listingAddress.trim()) return null;
  const token = screenedHandoffToken(settings.secret, conversationId);
  const key = storageKey(settings.secret, token);
  return serial(key, async () => {
    const prior = await store.read(key);
    if (prior) return null;
    const lease: ScreenedHandoffLease = {
      conversationId, rowNumber, attempt, phone, announcement: buildLiveTransferAnnouncement({ agentName, listingAddress }),
      expiresAt: now + SCREENED_HANDOFF_TTL_MS, phase: "prepared",
    };
    if (!validLease(lease, token, settings)) return null;
    await store.write(key, lease);
    return `sip:${token}@${settings.sipHost}`;
  });
}

export async function handleScreenedHandoff(
  settings: ScreenedHandoffSettings, store: ScreenedHandoffStore,
  stage: string, query: Record<string, unknown>, form: Record<string, string>,
  canConnect: (lease: ScreenedHandoffLease) => Promise<boolean>,
  now = Date.now(),
): Promise<string> {
  const token = stage === "incoming" ? parseScreenedHandoffDestination(form.ToSipUri || form.To || "", settings.sipHost)
    : typeof query.ticket === "string" ? query.ticket : "";
  if (!token || !tokenPattern.test(token) || !sidPattern.test(form.CallSid ?? "") ||
      !sidPattern.test(form.AccountSid ?? "")) return hangup;
  if (stage === "incoming") {
    if (form.ConnectionId !== settings.applicationId ||
        !validHex(String(query.key ?? ""), screenedHandoffIngressKey(settings.secret, settings.sipHost))) return hangup;
  } else if (!stages.includes(stage as Stage) || (form.ConnectionId && form.ConnectionId !== settings.applicationId)) {
    return hangup;
  }
  const key = storageKey(settings.secret, token);
  return serial(key, async () => {
    const lease = await store.read(key);
    if (!lease || !validLease(lease, token, settings)) return hangup;
    const link = (next: Stage) => liveHandoffStageUrl(settings, token, lease, next);
    if (stage === "incoming") {
      if (lease.phase !== "prepared" || now >= lease.expiresAt) return hangup;
      const next: ScreenedHandoffLease = { ...lease, parent: form.CallSid, account: form.AccountSid, phase: "dial_issued" };
      // Claim the dial before issuing XML. Ambiguous delivery never authorizes a second ring.
      await store.write(key, next);
      if (!await canConnect(next)) {
        await store.write(key, { ...next, phase: "closed" });
        return unavailable;
      }
      return buildScreenedCellDial(settings, liveHandoffStageUrl(settings, token, next, "screen"),
        liveHandoffStageUrl(settings, token, next, "result"));
    }
    if (!lease.parent || lease.account !== form.AccountSid ||
        !validHex(String(query.sig ?? ""), hmac(settings.secret, ["stage", token, lease.parent, stage, lease.expiresAt]))) return hangup;
    if (stage === "result") {
      if (form.CallSid !== lease.parent || lease.phase === "closed") return hangup;
      await store.write(key, { ...lease, phase: "closed" });
      // Owner approval alone is not a carrier bridge receipt.
      return lease.acceptedAt ? hangup : unavailable;
    }
    if (now >= lease.expiresAt || form.To !== SCREENED_HANDOFF_CELL || form.CallSid === lease.parent ||
        (form.ParentCallSid && form.ParentCallSid !== lease.parent)) return hangup;
    if (stage === "screen") {
      if (lease.phase !== "dial_issued" && lease.phase !== "screened") return hangup;
      if (lease.cellLeg && lease.cellLeg !== form.CallSid) return hangup;
      if (lease.phase === "dial_issued") await store.write(key, { ...lease, phase: "screened", cellLeg: form.CallSid });
      return responseXml(`<Gather numDigits="1" timeout="6" action="${xmlEscape(link("accept"))}" method="POST"><Say>${xmlEscape(lease.announcement)}</Say></Gather><Hangup/>`);
    }
    if (form.CallSid !== lease.cellLeg || form.Digits !== "1") return hangup;
    if (lease.phase === "accepted") return responseXml("");
    if (lease.phase !== "screened") return hangup;
    if (!await canConnect(lease)) {
      await store.write(key, { ...lease, phase: "closed" });
      return hangup;
    }
    await store.write(key, { ...lease, phase: "accepted", acceptedAt: now });
    return responseXml("");
  });
}
