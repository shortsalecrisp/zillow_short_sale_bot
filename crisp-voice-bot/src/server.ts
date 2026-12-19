import { VOICE_START_GUARD_VERSION } from "./lib/voiceStartClaim";
import express, { type ErrorRequestHandler, type NextFunction, type Request, type Response } from "express";
import { getConfiguredCallWindows } from "./lib/callWindowGuard";
import { config } from "./lib/config";
import { getElevenLabsVoiceExperimentStatus } from "./lib/elevenLabsVoiceVariant";
import { getElevenLabsRuntimeExperimentStatus } from "./lib/elevenLabsRuntimeExperiment";
import { VOICE_CONVERSATION_POLICY_VERSION } from "./lib/elevenLabsConversationPolicy";
import { getVoiceBotCallWindowsForDay, WEEKEND_PILOT } from "./lib/voiceSheet";
import { VOICE_RETRY_TRIAL } from "./lib/voiceRetryTrial";
import { getProviderCircuitStatus } from "./lib/providerCircuitBreaker";
import { getProviderStartFailureStatus } from "./lib/providerStartFailureAlert";
import { FINAL_RECEIPT_CIRCUIT_THRESHOLD, FINAL_RECEIPT_STALE_AFTER_MINUTES, INBOUND_QUIET_PERIOD_MS } from "./lib/voiceSafety";
import { startGmailImportSchedulers } from "./lib/gmailImporters";
import { logger } from "./lib/logger";
import { startMailshakeSyncScheduler } from "./lib/mailshakeSync";
import { getVoiceQueueDispatchStatus, startVoiceQueueScheduler } from "./lib/voiceQueue";
import { getVoiceOverdueFallbackStatus } from "./lib/voiceOverdueFallback";
import elevenLabsRouter from "./routes/elevenLabs";
import gmailImportRouter from "./routes/gmailImport";
import infoEmailRouter from "./routes/infoEmail";
import mailshakeSyncRouter from "./routes/mailshakeSync";
import smsReplyRouter from "./routes/smsReply";
import startCallRouter from "./routes/startCall";
import sheetUpdateRouter from "./routes/sheetUpdate";
import telnyxWebhookRouter from "./routes/telnyxWebhook";
import voiceQueueRouter from "./routes/voiceQueue";
import returnCallsRouter, { returnCallsReady } from "./routes/returnCalls";
import screenedLiveHandoffRouter, { getScreenedLiveHandoffStatus } from "./routes/screenedLiveHandoff";
import callbackAlertsRouter from "./routes/callbackAlerts";
import { OWNER_CALL_BLACKOUT_DATES } from "./lib/ownerContactCalendar";
import { getVoiceCallbackAlertStatus, startVoiceCallbackAlertWorker } from "./lib/voiceCallbackAlerts";

const app = express();

app.use("/return-calls", returnCallsRouter);
app.use("/live-handoffs", screenedLiveHandoffRouter);
app.use(express.json({ limit: "1mb" }));

app.get("/health", (_req: Request, res: Response) => {
  res.status(200).json({
    ok: true,
    service: "crisp-voice-bot",
    testMode: config.testMode,
    commit: process.env.RENDER_GIT_COMMIT ?? process.env.GIT_COMMIT ?? null,
    timestamp: new Date().toISOString(),
  });
});

app.get("/experiment-status", (_req: Request, res: Response) => {
  const providerCircuit = getProviderCircuitStatus();
  res.status(200).json({
    ok: true,
    service: "crisp-voice-bot",
    testMode: config.testMode,
    commit: process.env.RENDER_GIT_COMMIT ?? process.env.GIT_COMMIT ?? null,
    voiceExperiment: getElevenLabsVoiceExperimentStatus(),
    runtimeExperiment: getElevenLabsRuntimeExperimentStatus(),
    conversationPolicyVersion: VOICE_CONVERSATION_POLICY_VERSION,
    queueDispatch: getVoiceQueueDispatchStatus(),
    overdueVoiceFallback: getVoiceOverdueFallbackStatus(),
    returnCalls: {
      ready: returnCallsReady({ ...config.returnCalls, baseUrl: config.baseUrl }),
      officeAcceptance: "private_announcement_press_1",
      ownerAnnouncement: "matched_agent_first_name_row_v2",
      unansweredFallback: "dedicated_voicemail",
      recordOfficeConversation: false,
    },
    screenedLiveHandoff: getScreenedLiveHandoffStatus(),
    coldOutreachSchedule: {
      version: "listing-local-reach-v1",
      timeBasis: "listing_city_state",
      weekdaysOnly: Date.now() >= Date.parse(WEEKEND_PILOT.endLocalExclusive + "T10:00:00Z"),
      weekendPilot: WEEKEND_PILOT,
      firstAttemptAssignment: "stable_normalized_phone_50_50",
      windows: getVoiceBotCallWindowsForDay(1),
      coldRetryPolicy: "next_eligible_call_slot",
      coldRetryBusinessDays: null,
      coldRetryMorning: "same_weekday_afternoon",
      retryTimingTrial: {
        ...VOICE_RETRY_TRIAL,
        enrollment: "first_local_morning_no_answer_or_voicemail",
        assignment: "stable_normalized_phone_50_50",
        arms: ["same_afternoon", "next_afternoon"],
      },
      coldRetryAfternoon: "next_weekday_morning",
      coldRetryMaxAttempts: 2,
      providerStartRecoveryBusinessDays: 1,
      unresolvedTimeZone: "hold_for_review",
      ownerBlackoutLocalDates: OWNER_CALL_BLACKOUT_DATES,
      thanksgivingReschedule: "November 26 calls join November 27 calls in their existing local windows",
    },
    ownerControl: {
      outboundEnabled: config.outboundVoice.enabled,
      paused: !config.outboundVoice.enabled,
      reason: config.outboundVoice.enabled ? null : config.outboundVoice.pauseReason,
      requiresExplicitApproval: true,
    },
    callWindowGuard: {
      requiresScheduledWindow: true,
      requiresAgentTimeZone: true,
      windows: getConfiguredCallWindows(),
      minCandidateDueAt: config.voiceQueue.minCandidateDueAt.toISOString(),
    },
    providerCircuit: {
      open: providerCircuit.open,
      signature: providerCircuit.signature,
      consecutiveFailures: providerCircuit.consecutiveFailures,
      threshold: providerCircuit.threshold,
      windowMinutes: providerCircuit.windowMinutes,
      openedAt: providerCircuit.openedAt,
      alertSentAt: providerCircuit.alertSentAt,
      resetAt: providerCircuit.resetAt,
      resetReason: providerCircuit.resetReason,
    },
    sharedStartGuard: {
      version: VOICE_START_GUARD_VERSION,
      enforced: config.voiceProvider === "elevenlabs" && !config.testMode,
    },
    finalReceiptCircuit: {
      enforced: true,
      threshold: FINAL_RECEIPT_CIRCUIT_THRESHOLD,
      staleAfterMinutes: FINAL_RECEIPT_STALE_AFTER_MINUTES,
      monitorStartedAt: config.voiceQueue.finalReceiptMonitorStartedAt.toISOString(),
    },
    providerStartFailures: getProviderStartFailureStatus(),
    callbackAlerts: getVoiceCallbackAlertStatus(),
    scheduledNoStartRecovery: {
      enforced: true,
      monitorStartedAt: config.voiceQueue.scheduledNoStartMonitorStartedAt.toISOString(),
      preMonitorOverdueRows: "frozen_pending_separate_approval",
      durableMarker: "CODEX_VOICE_SCHEDULED_NO_START_V1",
    },
    inboundQuietGate: {
      enforced: true,
      quietPeriodSeconds: INBOUND_QUIET_PERIOD_MS / 1000,
      blocksUnprocessedInbound: true,
    },
    timestamp: new Date().toISOString(),
  });
});

app.use("/start-call", startCallRouter);
app.use("/telnyx/webhook", telnyxWebhookRouter);
app.use("/sheet-update", sheetUpdateRouter);
app.use("/sms-reply", smsReplyRouter);
app.use("/elevenlabs", elevenLabsRouter);
app.use("/voice-queue", voiceQueueRouter);
app.use("/mailshake-sync", mailshakeSyncRouter);
app.use("/gmail-import", gmailImportRouter);
app.use("/info-email", infoEmailRouter);
app.use("/callback-alerts", callbackAlertsRouter);

app.use((_req: Request, res: Response) => {
  res.status(404).json({
    ok: false,
    error: "Route not found",
  });
});

const errorHandler: ErrorRequestHandler = (error: unknown, _req: Request, res: Response, _next: NextFunction) => {
  const statusCode =
    typeof error === "object" &&
    error !== null &&
    "statusCode" in error &&
    typeof error.statusCode === "number"
      ? error.statusCode
      : typeof error === "object" &&
          error !== null &&
          "status" in error &&
          typeof error.status === "number"
        ? error.status
      : 500;

  const message = error instanceof Error ? error.message : "Unexpected server error";

  logger.error("Request failed", {
    statusCode,
    message,
    stack: error instanceof Error ? error.stack : undefined,
  });

  res.status(statusCode).json({
    ok: false,
    error: message,
  });
};

app.use(errorHandler);

app.listen(config.port, () => {
  logger.info("crisp-voice-bot listening", {
    port: config.port,
    baseUrl: config.baseUrl,
    testMode: config.testMode,
  });
  startVoiceQueueScheduler();
  startMailshakeSyncScheduler();
  startGmailImportSchedulers();
  startVoiceCallbackAlertWorker();
});

// TODO: Add live transfer support once call qualification logic is ready.

export default app;
