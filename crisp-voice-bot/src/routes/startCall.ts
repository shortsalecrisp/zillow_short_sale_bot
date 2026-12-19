import { AxiosError } from "axios";
import { getGoogleSheetsClient } from "../lib/googleSheets";
import { getInboundQuietGate } from "../lib/voiceSafety";
import { getVoiceBotCallCandidateFromRowValues, getVoiceBotRowByNumber, getVoiceBotRows, isVoiceBotPhoneBlocked, hasVoiceQueueDispatchHeadroom } from "../lib/voiceQueue";
import { createVoiceStartClaimStore, type VoiceStartClaim, type VoiceStartClaimStore } from "../lib/voiceStartClaim";
import { Router, type NextFunction, type Request, type Response } from "express";
import { saveInitialCallState } from "../lib/callState";
import { getStartCallWindowBlockReason } from "../lib/callWindowGuard";
import { config } from "../lib/config";
import {
  isElevenLabsCallStartUncertainError,
  placeElevenLabsOutboundCall,
} from "../lib/elevenLabs";
import { logger } from "../lib/logger";
import { getOutboundCallPause } from "../lib/outboundCallPause";
import { getProviderCircuitStatus } from "../lib/providerCircuitBreaker";
import { placeOutboundCall } from "../lib/telnyx";
import type { CallMetadata, StartCallRequest } from "../types";
import { voiceListingAddressBlockReason } from "../lib/voiceListingAddress";

const router = Router();

const E164_PHONE = /^\+[1-9]\d{6,14}$/;

type ValidatedStartCallRequest = StartCallRequest & {
  fullName: string;
  listingAddress: string;
  phone: string;
  rowNumber: number;
};

class ValidationError extends Error {
  public readonly statusCode = 400;

  constructor(message: string) {
    super(message);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function readString(body: Record<string, unknown>, key: keyof StartCallRequest, required = false): string | undefined {
  const value = body[key];

  if (value === undefined || value === null || value === "") {
    if (required) {
      throw new ValidationError(`${String(key)} is required`);
    }

    return undefined;
  }

  if (typeof value !== "string") {
    throw new ValidationError(`${String(key)} must be a string`);
  }

  const trimmed = value.trim();
  if (trimmed === "") {
    if (required) {
      throw new ValidationError(`${String(key)} is required`);
    }

    return undefined;
  }

  return trimmed;
}

function readPositiveInteger(
  body: Record<string, unknown>,
  key: keyof StartCallRequest,
  fallback: number,
): number {
  const value = body[key];

  if (value === undefined || value === null || value === "") {
    return fallback;
  }

  if (typeof value === "number" && Number.isInteger(value) && value > 0) {
    return value;
  }

  if (typeof value === "string") {
    const parsed = Number(value);
    if (Number.isInteger(parsed) && parsed > 0) {
      return parsed;
    }
  }

  throw new ValidationError(`${String(key)} must be a positive integer when provided`);
}

function readBoolean(body: Record<string, unknown>, key: keyof StartCallRequest): boolean {
  const value = body[key];
  if (value === undefined || value === null || value === "") return false;
  if (typeof value === "boolean") return value;
  throw new ValidationError(`${String(key)} must be a boolean when provided`);
}

function validateStartCallRequest(body: unknown): ValidatedStartCallRequest {
  if (!isRecord(body)) {
    throw new ValidationError("Request body must be a JSON object");
  }

  const rowNumber = body.rowNumber;
  if (typeof rowNumber !== "number" || !Number.isInteger(rowNumber) || rowNumber <= 0) {
    throw new ValidationError("rowNumber must be a positive integer");
  }

  const firstName = readString(body, "firstName");
  const lastName = readString(body, "lastName");
  const providedFullName = readString(body, "fullName");
  const fullName = providedFullName ?? ([firstName, lastName].filter(Boolean).join(" ") || "Unknown");
  const phone = readString(body, "phone", true)!;
  const listingAddress = readString(body, "listingAddress", true)!;
  const listingAddressIssue = voiceListingAddressBlockReason(listingAddress);
  if (listingAddressIssue) {
    throw new ValidationError(`listingAddress requires review: ${listingAddressIssue}`);
  }

  if (!E164_PHONE.test(phone)) {
    throw new ValidationError("phone must be in E.164 format, for example +19542053205");
  }

  const email = readString(body, "email");
  if (email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
    throw new ValidationError("email must be a valid email address when provided");
  }

  return {
    rowNumber,
    firstName,
    lastName,
    fullName,
    callAttemptNumber: readPositiveInteger(body, "callAttemptNumber", 1),
    phone,
    email,
    listingAddress,
    createdAt: readString(body, "createdAt"),
    scheduledForEt: readString(body, "scheduledForEt"),
    scheduledWindow: readString(body, "scheduledWindow"),
    agentTimeZone: readString(body, "agentTimeZone"),
    responseStatus: readString(body, "responseStatus"),
    notes: readString(body, "notes"),
    sheetName: readString(body, "sheetName"),
    providerProofCall: readBoolean(body, "providerProofCall"),
  };
}

router.post("/", async (req: Request, res: Response, next: NextFunction) => {
  try {
    const payload = validateStartCallRequest(req.body);
    const outboundPause = getOutboundCallPause();
    const providerCircuit = getProviderCircuitStatus();
    const proofCallToken = req.header("X-Crisp-Token")?.trim();

    if (
      payload.providerProofCall &&
      (!config.googleAppsScript.token || proofCallToken !== config.googleAppsScript.token)
    ) {
      res.status(401).json({ ok: false, error: "unauthorized_provider_proof_call" });
      return;
    }

    if (!config.outboundVoice.enabled) {
      logger.warn("Outbound voice call blocked by owner control", {
        rowNumber: payload.rowNumber,
        reason: config.outboundVoice.pauseReason,
      });
      res.status(503).json({
        ok: false,
        error: "outbound_voice_owner_paused",
        reason: config.outboundVoice.pauseReason,
        requiresExplicitApproval: true,
      });
      return;
    }

    if (outboundPause) {
      logger.warn("Outbound voice call start paused", {
        rowNumber: payload.rowNumber,
        pausedUntil: outboundPause.pausedUntil.toISOString(),
        reason: outboundPause.reason,
      });

      res.status(503).json({
        ok: false,
        error: "outbound_calling_paused",
        reason: outboundPause.reason,
        pausedUntil: outboundPause.pausedUntil.toISOString(),
      });
      return;
    }

    if (providerCircuit.open && !payload.providerProofCall) {
      logger.warn("Outbound voice call blocked by provider circuit", {
        rowNumber: payload.rowNumber,
        signature: providerCircuit.signature,
        openedAt: providerCircuit.openedAt,
      });
      res.status(503).json({
        ok: false,
        error: "provider_circuit_open",
        reason: `Provider circuit is open: ${providerCircuit.signature}`,
        openedAt: providerCircuit.openedAt,
      });
      return;
    }

    const callWindowBlockReason = getStartCallWindowBlockReason(payload);
    if (callWindowBlockReason) {
      logger.warn("Outbound voice call blocked outside approved local window", {
        rowNumber: payload.rowNumber,
        scheduledWindow: payload.scheduledWindow,
        agentTimeZone: payload.agentTimeZone,
        reason: callWindowBlockReason,
      });

      res.status(409).json({
        ok: false,
        error: "outside_approved_local_call_window",
        reason: callWindowBlockReason,
        rowNumber: payload.rowNumber,
        scheduledWindow: payload.scheduledWindow,
        agentTimeZone: payload.agentTimeZone,
      });
      return;
    }

    const weekendPilot = payload.scheduledWindow?.endsWith("_pilot");
    if (weekendPilot && (payload.providerProofCall || payload.callAttemptNumber !== 1 || config.voiceProvider !== "elevenlabs")) {
      res.status(409).json({ ok: false, error: "invalid_weekend_pilot_start" });
      return;
    }

    const dialedPhone = config.testMode ? config.testDestinationNumber : payload.phone;

    if (!E164_PHONE.test(dialedPhone)) {
      throw new ValidationError("Configured destination number must be in E.164 format");
    }

    const metadata: CallMetadata = {
      rowNumber: payload.rowNumber,
      firstName: payload.firstName,
      lastName: payload.lastName,
      fullName: payload.fullName,
      email: payload.email,
      callAttemptNumber: payload.callAttemptNumber ?? 1,
      listingAddress: payload.listingAddress,
      sheetName: payload.sheetName,
      scheduledWindow: payload.scheduledWindow,
      agentTimeZone: payload.agentTimeZone,
      requestedPhone: payload.phone,
      dialedPhone,
      testMode: config.testMode,
      providerProofCall: payload.providerProofCall,
    };

    let sharedStart: { store: VoiceStartClaimStore; claim: VoiceStartClaim; requestId: string; startedAt: number } | undefined;
    if (config.voiceProvider === "elevenlabs" && !config.testMode) {
      try {
        const sheets = await getGoogleSheetsClient();
        const store = createVoiceStartClaimStore(sheets.spreadsheets, config.googleSheets.sheetId);
        const reservation = await store.acquire({ phone: dialedPhone, rowNumber: payload.rowNumber, attempt: metadata.callAttemptNumber });
        if (reservation.status !== "won") {
          logger.warn("Shared voice start guard refused dispatch", { rowNumber: payload.rowNumber, reason: reservation.status });
          res.status(reservation.status === "held" ? 409 : 503).json({ ok: false, error: `shared_voice_start_${reservation.status}` });
          return;
        }
        sharedStart = { store, ...reservation };
        metadata.callStartRequestId = reservation.requestId;
        // Re-read after acquiring. A late request must not dial an old row after its previous owner settled and released.
        if (!payload.providerProofCall) {
          const rows = weekendPilot ? await getVoiceBotRows(sheets) : undefined;
          const row = rows ? rows.find(item => item.rowNumber === payload.rowNumber)?.values ?? []
            : await getVoiceBotRowByNumber(sheets, payload.rowNumber);
          const now = new Date();
          const candidate = getVoiceBotCallCandidateFromRowValues(payload.rowNumber, row, now);
          if (!candidate || candidate.phone !== dialedPhone || candidate.callAttemptNumber !== metadata.callAttemptNumber ||
              (rows && isVoiceBotPhoneBlocked(candidate, rows, now)) ||
              candidate.callWindow !== payload.scheduledWindow || candidate.agentTimeZone !== payload.agentTimeZone ||
              candidate.listingAddress !== payload.listingAddress || !hasVoiceQueueDispatchHeadroom(candidate, now) ||
              (await getInboundQuietGate(sheets, dialedPhone, now)).blocked ||
              !hasVoiceQueueDispatchHeadroom(candidate, new Date())) {
            await store.release(reservation.claim);
            res.status(409).json({ ok: false, error: "shared_voice_start_row_changed" });
            return;
          }
        }
      } catch {
        // No provider call was attempted. Only release an explicitly acquired claim.
        if (sharedStart) await sharedStart.store.release(sharedStart.claim).catch(() => false);
        logger.warn("Shared voice start guard preflight unavailable", { rowNumber: payload.rowNumber });
        res.status(503).json({ ok: false, error: "shared_voice_start_unavailable" });
        return;
      }
    }

    logger.info("Starting outbound call attempt", {
      rowNumber: payload.rowNumber,
      providedPhone: payload.phone,
      actualDialedPhone: dialedPhone,
      listingAddress: payload.listingAddress,
      callAttemptNumber: payload.callAttemptNumber ?? 1,
      scheduledWindow: payload.scheduledWindow,
      agentTimeZone: payload.agentTimeZone,
      testMode: config.testMode,
    });

    if (config.voiceProvider === "elevenlabs") {
      try {
        const elevenLabsResponse = await placeElevenLabsOutboundCall({
          to: dialedPhone,
          metadata,
        });

        if (sharedStart && !elevenLabsResponse.conversation_id?.startsWith("conv_")) {
          // No usable acceptance receipt: retain the shared claim and let the existing
          // uncertain-start reconciler look up this exact request instead of redialing.
          throw new Error("ElevenLabs call start response did not identify the conversation");
        }
        res.status(202).json({
          ok: true,
          provider: "elevenlabs",
          testMode: config.testMode,
          requestedPhone: payload.phone,
          dialedPhone,
          rowNumber: payload.rowNumber,
          ...(sharedStart ? { callStartRequestId: sharedStart.requestId } : {}),
          elevenLabs: {
            conversationId: elevenLabsResponse.conversation_id,
            sipCallId: elevenLabsResponse.sip_call_id,
            message: elevenLabsResponse.message,
          },
        });
        return;
      } catch (error) {
        logger.error("ElevenLabs call failed; not falling back to Telnyx because VOICE_PROVIDER=elevenlabs", {
          rowNumber: payload.rowNumber,
          message: error instanceof Error ? error.message : String(error),
        });
        const uncertain = isElevenLabsCallStartUncertainError(error);
        const status = error instanceof AxiosError ? error.response?.status : undefined;
        const rejected = !uncertain && status !== undefined && [400, 401, 403, 404, 422, 429].includes(status);
        res.status(502).json({
          ok: false,
          provider: "elevenlabs",
          error: "ElevenLabs outbound call failed",
          message: error instanceof Error ? error.message : String(error),
          ...(uncertain || (sharedStart && !rejected)
            ? {
                callStartUncertain: true,
                callStartRequestId: uncertain ? error.callStartRequestId : sharedStart!.requestId,
                requestStartedAtUnixSecs: uncertain ? error.requestStartedAtUnixSecs : sharedStart!.startedAt,
                callAttemptNumber: metadata.callAttemptNumber,
              }
            : sharedStart && rejected ? { rejectedSharedStartRequestId: sharedStart.requestId } : {}),
        });
        return;
      }
    }

    const telnyxResponse = await placeOutboundCall({
      to: dialedPhone,
      metadata,
    });

    if (telnyxResponse.data?.call_control_id) {
      saveInitialCallState(telnyxResponse.data.call_control_id, metadata);
    }

    logger.info("Outbound call accepted by Telnyx", {
      rowNumber: payload.rowNumber,
      providedPhone: payload.phone,
      actualDialedPhone: dialedPhone,
      listingAddress: payload.listingAddress,
      fullName: payload.fullName,
      callControlId: telnyxResponse.data?.call_control_id,
      callLegId: telnyxResponse.data?.call_leg_id,
      testMode: config.testMode,
    });

    res.status(202).json({
      ok: true,
      provider: "telnyx",
      testMode: config.testMode,
      requestedPhone: payload.phone,
      dialedPhone,
      rowNumber: payload.rowNumber,
      telnyx: {
        callControlId: telnyxResponse.data?.call_control_id,
        callLegId: telnyxResponse.data?.call_leg_id,
        callSessionId: telnyxResponse.data?.call_session_id,
      },
    });
  } catch (error) {
    next(error);
  }
});

export default router;
