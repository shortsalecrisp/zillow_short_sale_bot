import assert from "node:assert/strict";
import test from "node:test";

process.env.BASE_URL = "https://voice.example.com";
process.env.TELNYX_API_KEY = "test";
process.env.TELNYX_CALLER_ID = "+12175550100";
process.env.TELNYX_CONNECTION_ID = "test";
process.env.TELNYX_OUTBOUND_VOICE_PROFILE_ID = "test";
process.env.TEST_DESTINATION_NUMBER = "+12175550101";
process.env.ELEVENLABS_TOOL_SECRET = "playback-signing-secret";
process.env.GOOGLE_APPS_SCRIPT_WEBHOOK_URL = "https://script.google.com/macros/s/test/exec";
process.env.GOOGLE_APPS_SCRIPT_TOKEN = "apps-script-secret";

test("voice information request creates one transcript-rich Apps Script approval payload", async () => {
  const { buildInfoEmailApprovalRequestPayload } = await import("../src/lib/requestInfoEmailApproval");

  const result = buildInfoEmailApprovalRequestPayload({
    rowNumber: 23,
    phone: "+12175550101",
    email: " agent@example.invalid ",
    conversationId: "conv_fictional",
    providerStartedAtUnix: 1797850000,
    conversationSummary: "Caller requested information by email.",
    conversationTranscript: "Maya: Would information help?\nAgent: Yes, email it.",
  });

  assert.equal(result.action, "request_maya_info_email_approval_v1");
  assert.equal(result.row, 23);
  assert.equal(result.email, "agent@example.invalid");
  assert.equal(result.conversation_id, "conv_fictional");
  assert.equal(result.provider_started_at_unix, 1797850000);
  assert.match(String(result.playback_url), /^https:\/\/voice\.example\.com\/elevenlabs\/playback\/conv_fictional\?sig=[a-f0-9]{32}$/);
  assert.match(String(result.conversation_transcript), /Agent: Yes, email it\./);
  assert.equal(result.token, "apps-script-secret");
});

test("Render rejects fake automatic success, replies for another request, and sanitized endpoint failures", async () => {
  const { parseMayaInfoApprovalResponse } = await import("../src/lib/requestInfoEmailApproval");
  const request = { rowNumber: 23, phone: "+12175550101", conversationId: "conv_fictional", providerStartedAtUnix: 1797850000 };
  const good = { ok: true, approval_id: "f645697d-ee0b-40c8-a3dd-0aee4e3892cb", approval_state: "pending",
    conversation_id: request.conversationId, row: request.rowNumber };
  assert.equal(parseMayaInfoApprovalResponse(good, request), good);
  for (const invalid of [null, "<html>unavailable</html>", { ...good, ok: "true" }, { ...good, row: 24 },
    { ...good, conversation_id: "conv_other" }, { ok: true, approval_id: "INFO_EMAIL_AUTO_RECEIPT_FAKE" }]) {
    assert.throws(() => parseMayaInfoApprovalResponse(invalid, request), /unrecognized_response/);
  }
  assert.throws(() => parseMayaInfoApprovalResponse({ ok: false, code: "prepare_failed", detail: "private" }, request),
    { message: "Maya info-email approval not confirmed: prepare_failed" });
});

test("post-call recovery prefers the caller-confirmed tool email and rejects an empty tool value", async () => {
  const { extractInformationRequestEmail } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(
    extractInformationRequestEmail({
      transcript: [{
        tool_calls: [{
          tool_name: "information_requested",
          params_as_json: '{"email":"Confirmed.Agent@Example.com"}',
        }],
      }],
    }),
    "confirmed.agent@example.com",
  );
  assert.equal(
    extractInformationRequestEmail({
      transcript: [{
        tool_calls: [{ tool_name: "information_requested", params_as_json: '{"email":""}' }],
      }],
    }),
    "",
  );
});
