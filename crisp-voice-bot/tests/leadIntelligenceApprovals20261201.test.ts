import assert from "node:assert/strict";
import test, { after } from "node:test";
import axios from "axios";

Object.assign(process.env, {
  BASE_URL: "https://example.com",
  TELNYX_API_KEY: "test",
  TELNYX_CALLER_ID: "+12175550100",
  TELNYX_CONNECTION_ID: "test",
  TELNYX_OUTBOUND_VOICE_PROFILE_ID: "test",
  TEST_DESTINATION_NUMBER: "+12175550101",
  ELEVENLABS_API_KEY: "synthetic-test-key",
  ELEVENLABS_BASE_URL: "https://elevenlabs.invalid/approved-20261201",
  GOOGLE_APPS_SCRIPT_WEBHOOK_URL: "https://sheet.invalid/approved-20261201",
  GOOGLE_SHEETS_SPREADSHEET_ID: "synthetic-sheet",
  CALL_TRANSCRIPT_EMAILS_ENABLED: "false",
});

const opener = "Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork. Is One Fifty One Test Street your listing?";
const textOnlyGreeting = "Hi. Thank you for calling. This is Holly Example with Example Realty. Thank you for your interest in any listings that I have listed at this point. If you would like more information on those listings, please send me a text message. That will be the fastest way for me to get you a response. Thanks again. Bye.";
const returnGreeting = "Thank you for calling Kim Example at Example Realty. Please leave your name and number, and I will get back with you as soon as I'm able.";
const receptionist = "Thanks for calling Example Broking. How may I direct your call?";
const caller = (message: string) => ({ role: "user", message });
const maya = (message: string) => ({ role: "agent", message });

test("terminal outcomes and contact metrics agree on the reviewed voicemail and receptionist calls", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  for (const [fullName, attempt, transcript, expectedResult, expectedBucket] of [
    ["Holly Example", 2, [caller("..."), caller(textOnlyGreeting)], "voicemail_reached_final_attempt", "voicemail"],
    ["Kim Example", 2, [caller("..."), caller(returnGreeting)], "voicemail_reached_final_attempt", "voicemail"],
    ["Michael Example", 1, [caller(receptionist), maya(opener)], "gatekeeper_admin_early_exit", "human_gatekeeper"],
  ] as const) {
    const conversation = { status: "done", has_user_audio: true, transcript: [...transcript] };
    const terminalCallResult = api.getAuthoritativeTerminalCallResult(conversation, attempt, { firstName: fullName.split(" ")[0] });
    assert.equal(terminalCallResult, expectedResult);
    const log = JSON.parse(buildVoicePerformanceLog({
      conversationId: "conv_synthetic", metadata: { rowNumber: 100, fullName, callAttemptNumber: attempt },
      conversation, terminalCallResult, outcome: expectedResult, summary: "", transcript: "",
    }).split("\n").slice(1).join("\n"));
    assert.equal(log.contactEvidence.reviewBucket, expectedBucket);
    assert.equal(log.contactEvidence.targetAgentAnswered, false);
  }
  assert.equal(api.getAuthoritativeTerminalCallResult({ transcript: [caller(returnGreeting)] }, 1), "voicemail_reached");
  assert.equal(api.shouldTreatAsVoicemail({ transcript: [caller(textOnlyGreeting), caller("I picked up. Can you hear me?")] }), false);
  assert.equal(api.hasLiveHumanGatekeeperEvidence({
    transcript: [caller(receptionist), maya(opener), caller("This is Michael, the listing agent. What is this about?")],
  }, "Michael"), false);
  assert.equal(api.hasLiveHumanGatekeeperEvidence({
    transcript: [caller("Thanks for calling Example Broking. Press one. How may I direct your call?")],
  }, "Michael"), false);
});

const receipts = new Map<string, Record<string, unknown>>();
const originalAdapter = axios.defaults.adapter;
axios.defaults.adapter = async request => {
  const receipt = receipts.get(request.url?.split("/").at(-1) ?? "");
  if (request.method !== "get" || request.baseURL !== process.env.ELEVENLABS_BASE_URL || !receipt) {
    throw new Error("Unexpected external request in voice classifier test");
  }
  return { data: structuredClone(receipt), status: 200, statusText: "OK", headers: {}, config: request };
};
after(() => { axios.defaults.adapter = originalAdapter; });

test("final writeback requires a substantive request to escalate an interrupted call", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  for (const [id, transcript, expected] of [
    ["conv_synthetic_clipped", [caller("Hi. If you..."), maya(opener), caller("...")], "apparent_human_early_exit"],
    ["conv_synthetic_request", [caller("Could you help me with the lender paperwork?"), maya(opener), caller("...")], "contact_request_review"],
  ] as const) {
    receipts.set(id, {
      conversation_id: id, status: "done", has_user_audio: true, transcript,
      metadata: { termination_reason: "Ending conversation after 45 seconds of silence.", call_duration_secs: 60 },
      conversation_initiation_client_data: {
        dynamic_variables: { rowNumber: 100, callAttemptNumber: 1, agentName: "Example Agent", firstName: "Example",
          listingAddress: "151 Test Street", requestedPhone: "+12025550123", phone: "+12025550123", testMode: true },
      },
    });
    const writes: Array<Record<string, unknown>> = [];
    assert.equal(await api.processPostCallOutcomeFromConversationId(id, {
      postSheetUpdate: async payload => { writes.push(payload); }, requestQueueRefill: async () => {},
    }), true);
    assert.equal(writes.length, 1);
    assert.equal(writes[0].callResult, expected);
  }
});
