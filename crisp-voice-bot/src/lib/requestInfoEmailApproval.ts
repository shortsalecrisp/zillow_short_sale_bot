import axios from "axios";
import { config } from "./config";
import { buildElevenLabsPlaybackUrl } from "./elevenLabsPlayback";
import { logger } from "./logger";

// Production is pinned after independently reading back the dedicated Apps Script deployment.
const MAYA_INFO_APPROVAL_WEB_APP = "https://script.google.com/macros/s/AKfycbyLSyOXt4UmLyZB_mdkWro-wJH5UMm7NTUxUWSG_xK7UQC-JUiez6znUmvxruK-Zj0Ljw/exec";

export type InfoEmailApprovalRequest = {
  rowNumber: number;
  phone: string;
  email?: string;
  conversationId: string;
  providerStartedAtUnix: number;
  conversationSummary?: string;
  conversationTranscript?: string;
};

type InfoEmailApprovalResponse = {
  ok: true;
  approval_id: string;
  approval_state: "pending" | "sent";
  conversation_id: string;
  row: number;
  agent_email?: string;
  subject?: string;
};

export function buildInfoEmailApprovalRequestPayload(input: InfoEmailApprovalRequest): Record<string, unknown> {
  const conversationId = input.conversationId?.trim();

  return {
    ...(config.googleAppsScript.token ? { token: config.googleAppsScript.token } : {}),
    action: "request_maya_info_email_approval_v1",
    row: input.rowNumber,
    phone: input.phone,
    email: input.email?.trim() || "",
    conversation_id: conversationId || "",
    provider_started_at_unix: input.providerStartedAtUnix,
    playback_url: conversationId ? buildElevenLabsPlaybackUrl(conversationId) : "",
    conversation_summary: input.conversationSummary?.trim() || "",
    conversation_transcript: input.conversationTranscript?.trim() || "",
  };
}

export function parseMayaInfoApprovalResponse(data: unknown, input: InfoEmailApprovalRequest): InfoEmailApprovalResponse {
  const value = data as Partial<InfoEmailApprovalResponse> | null;
  if (value?.ok === true && !("delivery_mode" in value) &&
      typeof value.approval_id === "string" && /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value.approval_id) &&
      (value.approval_state === "pending" || value.approval_state === "sent") &&
      value.conversation_id === input.conversationId && value.row === input.rowNumber) return value as InfoEmailApprovalResponse;
  const raw = (data as { code?: unknown } | null)?.code;
  const code = typeof raw === "string" && [
    "busy", "outside_approval_boundary", "invalid_identity", "identity_conflict", "recipient_changed",
    "listing_or_recipient_unverified", "notification_uncertain", "prepare_failed", "terminal", "send_uncertain",
    "unauthorized", "approval_service_error",
  ].includes(raw) ? raw : "unrecognized_response";
  throw new Error("Maya info-email approval not confirmed: " + code);
}

export async function requestInfoEmailApproval(input: InfoEmailApprovalRequest): Promise<InfoEmailApprovalResponse> {
  const url = config.testMode ? config.googleAppsScript.webhookUrl : MAYA_INFO_APPROVAL_WEB_APP;
  if (!url || !config.googleAppsScript.token) {
    throw new Error("Authenticated Apps Script webhook is required for info-email approval");
  }
  if (!/^conv_[a-z0-9]{1,80}$/i.test(input.conversationId) || !Number.isSafeInteger(input.providerStartedAtUnix) ||
      input.providerStartedAtUnix <= 0) {
    throw new Error("Final provider identity and start required for Maya info-email approval");
  }

  const payload = { ...buildInfoEmailApprovalRequestPayload(input), approval_webapp_url: url };
  try {
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const { data } = await axios.post<unknown>(url, payload, {
        timeout: 15_000,
        headers: {
          "Content-Type": "application/json",
          "X-Crisp-Token": config.googleAppsScript.token,
        },
      });
      if ((data as { code?: string } | null)?.code === "busy" && attempt === 0) continue;
      const receipt = parseMayaInfoApprovalResponse(data, input);
      logger.info("Maya information email approval receipt", {
        rowNumber: input.rowNumber, conversationId: input.conversationId, state: receipt.approval_state,
      });
      return receipt;
    }
    throw new Error("Maya info-email approval did not return a receipt");
  } catch (error) {
    // The provider response and transport exception can contain tokens or lead data.
    if (axios.isAxiosError(error)) throw new Error("Maya info-email approval transport unconfirmed");
    throw error;
  }
}
