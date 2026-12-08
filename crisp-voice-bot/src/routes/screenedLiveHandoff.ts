import express, { Router } from "express";
import { config } from "../lib/config";
import { getElevenLabsCallContextByConversationId } from "../lib/elevenLabsCallContext";
import { looksLikeCallEndingRequest, looksLikeDoNotCall } from "../lib/elevenLabsDoNotCall";
import { isRecordingOrScreeningArtifact } from "../lib/elevenLabsRecordingState";
import { readProviderConversationHistory } from "../lib/elevenLabsTerminalPermission";
import { hasClearLiveTransferConsent } from "../lib/elevenLabsTransferConsent";
import { readGmailImportState, writeGmailImportState } from "../lib/gmailImportState";
import { getGoogleSheetsClient } from "../lib/googleSheets";
import { logger } from "../lib/logger";
import { matchOwnerCallContext } from "../lib/ownerCallContext";
import { parseTelnyxForm, responseXml, verifyTelnyxForm } from "../lib/returnCallFlow";
import {
  SCREENED_HANDOFF_CELL, handleScreenedHandoff, prepareScreenedHandoff,
  type ScreenedHandoffLease, type ScreenedHandoffSettings,
} from "../lib/screenedLiveHandoff";
import { finalUnansweredPreservationReason } from "../lib/voiceFinalUnanswered";
import { getInboundQuietGate } from "../lib/voiceSafety";
import { escapeSheetName, normalizePhoneToE164 } from "../lib/voiceSheet";
import { authorizeOwnerAnnouncementPreview } from "./returnCalls";

const router = Router();
const store = {
  read: (key: string) => readGmailImportState<ScreenedHandoffLease | null>(key, null, true),
  write: (key: string, value: ScreenedHandoffLease) => writeGmailImportState(key, value),
};
const hold = responseXml("<Hangup/>");

function settings(): ScreenedHandoffSettings | null {
  const { enabled, applicationId, sipHost } = config.screenedLiveHandoff;
  const secret = config.elevenLabs.toolSecret;
  if (!enabled || config.testMode || !config.outboundVoice.enabled ||
      normalizePhoneToE164(config.liveTransferNumber) !== SCREENED_HANDOFF_CELL ||
      !applicationId || !/^\d{10,30}$/.test(applicationId) || applicationId === config.returnCalls.applicationId ||
      !sipHost || !/^[a-z0-9-]{3,63}\.sip\.telnyx\.com$/.test(sipHost) ||
      !secret || secret.length < 32 || !config.returnCalls.publicKey ||
      !config.baseUrl.startsWith("https://")) return null;
  return { baseUrl: config.baseUrl, sipHost, applicationId, callerId: config.telnyx.callerId, secret };
}

export function getScreenedLiveHandoffStatus() {
  return { ready: Boolean(settings()), requested: config.screenedLiveHandoff.enabled,
    destination: "owner_cell", mode: "screened_sip_press_1" };
}

export function hasScreenedHandoffConsent(history: unknown): boolean {
  const transcript = readProviderConversationHistory(history)?.filter(item =>
    typeof item.message === "string" && /[\p{L}\p{N}]/u.test(item.message));
  if (!transcript?.length || isRecordingOrScreeningArtifact(transcript)) return false;
  const spokenByCaller = transcript.filter(turn => turn.role === "user");
  if (spokenByCaller.some(turn => looksLikeDoNotCall(turn.message!) || looksLikeCallEndingRequest(turn.message!))) return false;
  const last = spokenByCaller.at(-1)?.message;
  if (!last || /\?|\b(?:wait|hold|cancel|never mind|not now|later|tomorrow|busy|callback|call me back|email|text me|if)\b/i.test(last)) return false;
  return hasClearLiveTransferConsent([...transcript, {
    role: "agent", tool_calls: [{ tool_name: "live_transfer_requested" }],
  }]);
}

function exactContext(conversationId: string) {
  const context = getElevenLabsCallContextByConversationId(conversationId);
  if (!context || context.conversationId !== conversationId || context.testMode !== false || context.providerProofCall ||
      !Number.isSafeInteger(context.rowNumber) || context.rowNumber < 2 ||
      (context.callAttemptNumber !== 1 && context.callAttemptNumber !== 2)) return null;
  const phone = normalizePhoneToE164(context.requestedPhone);
  if (!phone || phone !== normalizePhoneToE164(context.dialedPhone) || phone === SCREENED_HANDOFF_CELL) return null;
  return { conversationId, rowNumber: context.rowNumber, attempt: context.callAttemptNumber, phone } as const;
}

async function readCurrentHandoff(lease: Pick<ScreenedHandoffLease, "conversationId" | "phone" | "rowNumber" | "attempt">) {
  const context = exactContext(lease.conversationId);
  if (!context || context.rowNumber !== lease.rowNumber || context.attempt !== lease.attempt || context.phone !== lease.phone) return null;
  const sheets = await getGoogleSheetsClient();
  const response = await sheets.spreadsheets.values.get({
    spreadsheetId: config.googleSheets.sheetId,
    range: `${escapeSheetName(config.googleSheets.tabName)}!A${lease.rowNumber}:AS${lease.rowNumber}`,
  }, { timeout: 2000, retry: false });
  const row = response.data.values?.[0];
  if (!row || finalUnansweredPreservationReason(row)) return null;
  const owner = matchOwnerCallContext(lease.phone, [{ rowNumber: lease.rowNumber, values: row }], lease.rowNumber);
  if (owner.status !== "matched" || !owner.agentName || !owner.listingAddress ||
      (await getInboundQuietGate(sheets, lease.phone)).blocked) return null;
  return { agentName: owner.agentName, listingAddress: owner.listingAddress };
}

router.post("/prepare", express.json({ limit: "260kb" }), async (req, res) => {
  res.set("Cache-Control", "no-store");
  const ready = settings();
  if (!ready) { res.status(503).json({ ok: false, handoff_uri: "" }); return; }
  if (!authorizeOwnerAnnouncementPreview(req.get("x-crisp-elevenlabs-secret"), config.elevenLabs.toolSecret)) {
    res.status(401).json({ ok: false, handoff_uri: "" }); return;
  }
  try {
    const conversation = req.body?.conversation_id;
    const context = typeof conversation === "string" && /^conv_[a-z0-9]{10,80}$/i.test(conversation) ? exactContext(conversation) : null;
    if (!context || !hasScreenedHandoffConsent(req.body?.history)) {
      res.status(409).json({ ok: false, handoff_uri: "" }); return;
    }
    const owner = await readCurrentHandoff(context);
    const uri = owner && await prepareScreenedHandoff(ready, store, { ...context, ...owner });
    res.status(uri ? 200 : 409).json({ ok: Boolean(uri), handoff_uri: uri ?? "", mode: "screened_sip_press_1" });
  } catch {
    logger.warn("Screened live handoff preparation held");
    res.status(503).json({ ok: false, handoff_uri: "" });
  }
});

// Mounted before global JSON parsing so provider signatures cover the exact form.
router.post("/:stage", express.text({ type: "application/x-www-form-urlencoded", limit: "32kb" }), async (req, res) => {
  res.set({ "Cache-Control": "no-store", "Referrer-Policy": "no-referrer" });
  const ready = settings();
  if (!ready) { res.status(503).type("text/xml").send(hold); return; }
  const signature = req.get("telnyx-signature-ed25519"), timestamp = req.get("telnyx-timestamp");
  if (typeof req.body !== "string" ||
      ((signature || timestamp) && !verifyTelnyxForm(req.body, timestamp ?? "", signature ?? "", config.returnCalls.publicKey!))) {
    res.status(401).type("text/xml").send(hold); return;
  }
  try {
    const form = parseTelnyxForm(req.body);
    const xml = await handleScreenedHandoff(ready, store, req.params.stage, req.query, form, async lease => Boolean(await readCurrentHandoff(lease)));
    res.type("text/xml").send(xml);
  } catch {
    logger.warn("Screened live handoff stopped without retry");
    res.status(503).type("text/xml").send(hold);
  }
});

export default router;
