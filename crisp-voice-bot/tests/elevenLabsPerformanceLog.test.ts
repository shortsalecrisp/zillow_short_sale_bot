import assert from "node:assert/strict";
import test from "node:test";
import type { CallMetadata } from "../src/types";

process.env.BASE_URL = "https://example.com";
process.env.TELNYX_API_KEY = "test";
process.env.TELNYX_CALLER_ID = "+12175550100";
process.env.TELNYX_CONNECTION_ID = "test";
process.env.TELNYX_OUTBOUND_VOICE_PROFILE_ID = "test";
process.env.TEST_DESTINATION_NUMBER = "+12175550101";

test("final performance evidence keeps an interrupted availability check separate from email preference and completion", async () => {
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const { hasClearLiveTransferConsent } = await import("../src/lib/elevenLabsTransferConsent");
  const consent = [
    { role: "user", message: "This is Alex." },
    { role: "agent", message: "We collect documents. Would you like me to see if Yoni, our short-sale specialist, can join this call now?" },
    { role: "user", message: "Sure, yes." },
    { role: "agent", message: "Please hold while I connect you to Yoni." },
    { role: "agent", tool_calls: [{ tool_name: "live_transfer_requested", request_id: "check-1" }] },
    { role: "agent", tool_results: [{ tool_name: "live_transfer_requested", request_id: "check-1",
      is_error: true, result_value: "Tool execution was abandoned due to user input" }] },
    { role: "user", message: "Please email the agreement instead." },
  ];
  const conversationId = "conv_transfer_evidence";
  const build = (transcript: typeof consent, receiptId = conversationId) => JSON.parse(buildVoicePerformanceLog({
    conversationId, outcome: "Requested information by email - send not verified", summary: "", transcript: "",
    metadata: { rowNumber: 123, fullName: "Alex Sample", callAttemptNumber: 1 },
    conversation: { conversation_id: receiptId, status: "done", metadata: { call_duration_secs: 100 }, transcript },
    latestContactPreference: "email_only",
  }).split("\n").slice(1).join("\n")).handoffEvidence;
  const recorded = build(consent);
  assert.equal(recorded.initialLiveTransferConsent, true);
  assert.equal(recorded.transferAvailabilityCheckInterrupted, true);
  assert.equal(recorded.transferCompleted, false);
  assert.equal(recorded.latestContactPreference, "email_only");
  assert.equal(hasClearLiveTransferConsent(consent), false, "historical evidence must not change the operational predicate");
  assert.equal(build(consent.map((turn, index) => index === 2 ? { ...turn, message: "Maybe later." } : turn)).initialLiveTransferConsent, false);
  assert.equal(build(consent.map((turn, index) => index === 1 ? { ...turn, message: "Would a quick overview help?" } : turn)).initialLiveTransferConsent, false);
  assert.equal(build(consent.map(turn => turn.tool_results ?
    { ...turn, tool_results: turn.tool_results.map(result => ({ ...result, request_id: "other" })) } : turn)).transferAvailabilityCheckInterrupted, false);
  assert.equal(build(consent, "conv_mismatched").initialLiveTransferConsent, null);
  assert.equal(build(consent, "conv_mismatched").transferAvailabilityCheckInterrupted, null);
});

test("no-voicemail recording is automated evidence, while a later live agent still supersedes it", async () => {
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const greeting = "Thank you for calling Jana. I'm not able to take your call. Please do not leave me a voicemail; send me a text. Have a great day.";
  const base = { conversationId: "conv_no_message", metadata: { rowNumber: 123, fullName: "Jana Synthetic", callAttemptNumber: 1 },
    outcome: "Voicemail reached without a message", summary: "", transcript: "", terminalCallResult: "voicemail_reached" };
  const parse = (transcript: Array<{ role: string; message: string }>, terminalCallResult = "voicemail_reached") => JSON.parse(buildVoicePerformanceLog({ ...base, terminalCallResult,
    conversation: { conversation_id: base.conversationId, status: "done", transcript } }).split("\n").slice(1).join("\n"));
  const recorded = parse([{ role: "user", message: greeting }]);
  assert.equal(recorded.rawSignals.recordedNoVoicemailGreeting, true);
  assert.equal(recorded.contactEvidence.humanAnswered, false);
  assert.equal(recorded.contactEvidence.reviewBucket, "voicemail");
  assert.equal(recorded.flags.callbackRequested, false);
  const split = parse(["Hi, this is Jana. I can't answer your call right now.", "Please leave me a message.",
    "I will call you back. Thank you."].map(message => ({ role: "user", message })));
  assert.equal(split.contactEvidence.humanAnswered, false);
  assert.equal(split.contactEvidence.reviewBucket, "voicemail");
  assert.equal(split.flags.callbackRequested, false);
  const live = parse([{ role: "user", message: greeting }, { role: "user", message: "This is Jana, the listing agent. What is this about?" }], "call_received_agent_hung_up");
  assert.equal(live.contactEvidence.targetAgentAnswered, true);
});

test("voice performance log stores codex-readable cohort metrics in one cell block", async () => {
  const { buildVoicePerformanceLog, VOICE_PERFORMANCE_LOG_MARKER } = await import(
    "../src/lib/elevenLabsPerformanceLog"
  );

  const log = buildVoicePerformanceLog({
    conversationId: "conv_test",
    outcome: "Call received but agent hung up on Maya",
    summary: "The agent asked if Maya was a chatbot and hung up early.",
    transcript:
      "Maya: Hi, this is Maya with Crisp Short Sales. I'm calling about your short sale listing.\nAgent: Hello.\nMaya: Are you handling the short sale paperwork and lender calls yourself?\nAgent: Are you a chatbot?",
    metadata: {
      rowNumber: 3481,
      fullName: "Chris Agent",
      callAttemptNumber: 1,
      listingAddress: "123 Main St, Tampa, FL",
      requestedPhone: "+18135550123",
      dialedPhone: "+18135550123",
      testMode: false,
      voiceVariant: "eryn",
      voiceName: "Eryn",
      assistantName: "Maya",
      voiceId: "voice_eryn",
      openerVariant: "direct_reason",
      openerVariantLabel: "Permission-first handling check",
      openerScript: "I was calling about the short-sale paperwork and lender calls. Is it okay if I ask one quick question about that?",
      initialOpeningPolicy: "listen_first_uniform_v1",
      declaredConversationPolicyVersion: "declared-test-policy",
      scheduledWindow: "late_morning",
      agentTimeZone: "America/New_York",
    },
    conversation: {
      conversation_id: "conv_test",
      agent_id: "agent_actualtest",
      version_id: "agtvrsn_actualtest",
      branch_id: "agtbrch_actualtest",
      status: "done",
      metadata: {
        termination_reason: "Client disconnected: 1000",
        call_duration_secs: 18,
      },
      transcript: [
        {
          role: "agent",
          message: "Hi, this is Maya with Crisp Short Sales. I'm calling about your short sale listing.",
          time_in_call_secs: 0.7,
        },
        { role: "user", message: "Hello.", time_in_call_secs: 3 },
        {
          role: "agent",
          message: "Are you handling the short sale paperwork and lender calls yourself?",
          time_in_call_secs: 4,
        },
        { role: "user", message: "Are you a chatbot?", time_in_call_secs: 12 },
      ],
    },
  });

  assert.match(log, new RegExp(`^--- ${VOICE_PERFORMANCE_LOG_MARKER} ---\\n`));

  const parsed = JSON.parse(log.replace(`--- ${VOICE_PERFORMANCE_LOG_MARKER} ---\n`, ""));
  assert.equal(parsed.schema, "voice_call_metrics_v1");
  assert.equal(parsed.abTestScope.cohort, "time_bucket_and_voice_rotation");
  assert.deepEqual(parsed.abTestScope.includeOnlyVoiceVariants, ["eryn", "finch"]);
  assert.equal(parsed.abTestScope.excludePriorSingleVoiceEmmyCalls, true);
  assert.match(parsed.abTestScope.analysisRule, /Exclude all previous single-voice Emmy calls/i);
  assert.equal(parsed.proveItCohort.startedAt, "2026-09-03T14:20:21Z");
  assert.equal(parsed.proveItCohort.baselineConversationCount, 1063);
  assert.equal(parsed.proveItCohort.targetAdditionalCallsMin, 300);
  assert.equal(parsed.proveItCohort.targetAdditionalCallsMax, 400);
  assert.equal(parsed.ttsModelExperiment.startedAt, "2026-09-28T22:30:50.974Z");
  assert.equal(parsed.ttsModelExperiment.commonTurnModel, "turn_v3");
  assert.deepEqual(
    Object.values(parsed.ttsModelExperiment.arms).map((arm: any) => arm.ttsModel),
    ["eleven_flash_v2", "eleven_v4_turbo"],
  );
  assert.equal(parsed.call.voiceVariant, "eryn");
  assert.equal(parsed.call.assistantName, "Maya");
  assert.equal(parsed.call.openerVariant, "direct_reason");
  assert.equal(parsed.call.openerVariantLabel, "Permission-first handling check");
  assert.match(parsed.call.openerScript, /short-sale paperwork and lender calls/);
  assert.equal(parsed.call.initialOpeningPolicy, "listen_first_uniform_v1");
  assert.equal(parsed.call.declaredConversationPolicyVersion, "declared-test-policy");
  assert.deepEqual(parsed.providerIdentity, {
    source: "final_conversation_receipt",
    agentId: "agent_actualtest",
    versionId: "agtvrsn_actualtest",
    branchId: "agtbrch_actualtest",
  });
  assert.equal(parsed.call.scheduledWindow, "late_morning");
  assert.equal(parsed.call.agentTimeZone, "America/New_York");
  assert.equal(parsed.metrics.durationSecs, 18);
  assert.equal(parsed.metrics.agentTurns, 2);
  assert.equal(parsed.metrics.assistantTurns, 2);
  assert.equal(parsed.metrics.reasonMentionedAtSecs, 0.7);
  assert.equal(parsed.metrics.openingQuestionAtSecs, 4);
  assert.equal(parsed.metrics.identityStatementCount, 1);
  assert.equal(parsed.flags.aiSuspicion, true);
  assert.equal(parsed.flags.reasonDelivered, true);
  assert.equal(parsed.flags.openingQuestionDelivered, true);
  assert.equal(parsed.flags.agentRespondedAfterReason, true);
  assert.equal(parsed.flags.agentRespondedAfterOpeningQuestion, true);
  assert.equal(parsed.flags.hangupBeforeReason, false);
  assert.equal(parsed.flags.hangupBeforeOpeningQuestion, false);
  assert.equal(parsed.flags.repeatedIdentityStatement, false);
  assert.equal(parsed.flags.liveYoniNowOfferDelivered, false);
  assert.match(parsed.codexInstructions, /Compare voiceVariant/i);
  assert.match(parsed.codexInstructions, /scheduledWindow by agent local time bucket/i);
  assert.match(parsed.codexInstructions, /openerVariant/i);
  assert.match(parsed.codexInstructions, /hangupBeforeReason/i);
  assert.match(parsed.codexInstructions, /Current calls under eryn-self-handler-ai-optout-20260925 should show Eryn\/Maya only/i);
  assert.match(parsed.codexInstructions, /previous single-voice Emmy calls/i);
  assert.match(parsed.codexInstructions, /Pro prove-it cohort/i);
  assert.match(parsed.codexInstructions, /transcript\/playback-verified handoff-ready leads/i);
  assert.match(parsed.codexInstructions, /First stratify by call.initialOpeningPolicy, call.declaredConversationPolicyVersion/);
  assert.match(parsed.codexInstructions, /providerIdentity.agentId, versionId and branchId/);
  assert.match(parsed.codexInstructions, /post-intro continuation assignment, not proof of delivery/);
  assert.match(parsed.codexInstructions, /initial introduction is uniform and permission-first/);
  assert.match(parsed.codexInstructions, /Before that policy, row-parity assignments paired Eryn\/direct_reason and Finch\/benefit_hook/);
  assert.match(parsed.codexInstructions, /Starting with permission-screener-20260918, voiceVariant and openerVariant rotated independently/);
  assert.match(parsed.codexInstructions, /Starting with eryn-self-handler-ai-optout-20260925, voice is owner-fixed to Eryn\/Maya/);
  assert.match(parsed.codexInstructions, /Starting with maya-short-opener-ai-closeout-20261002 and listen_first_listing_agent_v2/);
  assert.match(parsed.codexInstructions, /do not pool this stratum with the earlier permission-first opening/);
  assert.match(parsed.codexInstructions, /main branch is Flash v2 control and the experiment branch is v4 Turbo/);
  assert.match(parsed.abTestScope.analysisRule, /Missing or null historical values are unknown/);
  assert.match(parsed.abTestScope.analysisRule, /not proof of audible delivery/);
  assert.match(parsed.transcript, /Are you a chatbot/);
});

async function measurementLog(input: { metadata?: Partial<CallMetadata>; conversation?: Record<string, unknown>;
  callbackConsent?: { callbackTime: string } | null; terminalCallResult?: string | null } = {}) {
  const { buildVoicePerformanceLog, VOICE_PERFORMANCE_LOG_MARKER } = await import("../src/lib/elevenLabsPerformanceLog");
  return JSON.parse(buildVoicePerformanceLog({
    conversationId: "conv_measurement",
    outcome: "Synthetic measurement only",
    summary: "No delivered continuation is asserted.",
    transcript: "",
    callbackConsent: input.callbackConsent,
    terminalCallResult: input.terminalCallResult,
    metadata: {
      rowNumber: 123, fullName: "Synthetic Caller", callAttemptNumber: 1,
      listingAddress: "123 Fictional Street", requestedPhone: "+12025550123", dialedPhone: "+12025550123",
      testMode: true, ...input.metadata,
    },
    conversation: { conversation_id: "conv_measurement", status: "done", ...input.conversation },
  }).replace(`--- ${VOICE_PERFORMANCE_LOG_MARKER} ---\n`, ""));
}

test("recovered production metrics retain the receipt's script phase rather than the current version", async () => {
  const { ELEVENLABS_V4_PRODUCTION, ELEVENLABS_V4_PRODUCTION_RELEASES } = await import("../src/lib/elevenLabsRuntimeExperiment");
  for (const release of ELEVENLABS_V4_PRODUCTION_RELEASES) {
    const result = await measurementLog({ metadata: { testMode: false }, conversation: {
      branch_id: ELEVENLABS_V4_PRODUCTION.branchId, version_id: release.versionId,
      metadata: { call_duration_secs: 20, start_time_unix_secs: Math.floor(Date.parse(release.releaseStartedAt) / 1000) + 1 },
    } });
    assert.equal(result.ttsProduction.finalReceiptMatched, true);
    assert.equal(result.ttsProduction.releaseId, release.releaseId);
    assert.equal(result.ttsProduction.versionId, release.versionId);
    assert.equal(result.ttsProduction.startedAt, "2026-11-25T17:40:58.963Z");
    assert.equal(result.ttsModelExperiment.uniformComparison.eligibleArm, null);
  }
  const unknown = await measurementLog({ metadata: { testMode: false }, conversation: { branch_id: ELEVENLABS_V4_PRODUCTION.branchId,
    version_id: "unknown", metadata: { call_duration_secs: 20, start_time_unix_secs: 1795690000 } } });
  assert.equal(unknown.ttsProduction.finalReceiptMatched, false);
  assert.equal(unknown.ttsProduction.versionId, null);
  assert.equal(unknown.ttsProduction.releaseId, null);
});

test("terminal outcome precedence drives the metrics contact bucket", async () => {
  const voicemail = await measurementLog({ terminalCallResult: "voicemail_reached", conversation: { transcript: [
    { role: "user", message: "Hello." },
    { role: "agent", message: "This is Maya with Crisp Short Sales." },
    { role: "user", message: "You've reached Michele. Please leave your name and number after the tone." },
  ] } });
  assert.equal(voicemail.contactEvidence.reviewBucket, "voicemail");
  assert.equal(voicemail.contactEvidence.humanAnswered, false);
  assert.equal(voicemail.contactEvidence.targetAgentAnswered, false);

  const screener = await measurementLog({ terminalCallResult: "agent_not_available", conversation: { transcript: [
    { role: "user", message: "Hello." },
    { role: "agent", message: "Maya with Crisp Short Sales." },
  ] } });
  assert.equal(screener.contactEvidence.reviewBucket, "recorded_screener");
  assert.equal(screener.contactEvidence.humanAnswered, false);

  const gatekeeper = await measurementLog({ terminalCallResult: "gatekeeper_admin_early_exit", conversation: { transcript: [
    { role: "agent", message: "I'm trying to reach Gustavo." },
    { role: "user", message: "Pacific Homebrokers, how may I help you?" },
  ] } });
  assert.equal(gatekeeper.contactEvidence.reviewBucket, "human_gatekeeper");
  assert.equal(gatekeeper.contactEvidence.humanAnswered, true);
  assert.equal(gatekeeper.contactEvidence.targetAgentAnswered, false);
});

test("a completed staged message taker is measured as automated screening", async () => {
  const result = await measurementLog({
    metadata: { fullName: "Harrison Green" },
    terminalCallResult: "agent_not_available",
    conversation: { transcript: [
      { role: "user", message: "Would you like me to pass a message to Sold By Harrison? What is the best number to reach you back?" },
      { role: "agent", message: "Yoni at Crisp Short Sales, 404-300-9526." },
      { role: "user", message: "Just to confirm, you want me to let Harrison know Yoni can help?" },
      { role: "agent", message: "That is correct." },
      { role: "user", message: "I'll pass that message along. Someone from Sold By Harrison will get back to you if needed. Have a good day." },
    ] },
  });
  assert.equal(result.contactEvidence.reviewBucket, "recorded_screener");
  assert.equal(result.contactEvidence.humanAnswered, false);
  assert.equal(result.contactEvidence.targetAgentAnswered, false);
  assert.equal(result.contactEvidence.gatekeeper, false);
  assert.deepEqual(result.contactEvidence.humanTurnIndexes, []);
});

test("performance evidence counts a named live human reached after screening", async () => {
  const parsed = await measurementLog({ metadata: { fullName: "Amelia Colonna" }, conversation: { transcript: [
    { role: "user", message: "Please state your name and reason for calling, then stay on the line." },
    { role: "agent", message: "Maya with Crisp Short Sales, about the short-sale listing at 410 Lake Drive." },
    { role: "user", message: "Please stay on the line while I try to reach them." },
    { role: "agent", message: "Sure, I'll wait." },
    { role: "user", message: "Good afternoon. This is Amelia." },
    { role: "agent", message: "I'm calling about the short-sale listing at 410 Lake Drive." },
    { role: "user", message: "That isn't the correct property. My listing is on Lakeview Drive." },
  ] } });

  assert.equal(parsed.contactEvidence.reviewBucket, "target_live");
  assert.equal(parsed.contactEvidence.humanAnswered, true);
  assert.equal(parsed.contactEvidence.targetAgentAnswered, true);
});

for (const status of ["done", "failed"]) {
  test(`provider identity comes from a matching final ${status} receipt, separately from declarations`, async () => {
    const parsed = await measurementLog({
      metadata: { initialOpeningPolicy: "historical-opening-policy", declaredConversationPolicyVersion: "declared-code-label" },
      conversation: {
        status, agent_id: "agent_receipt", version_id: "agtvrsn_receipt", branch_id: "agtbrch_receipt",
        conversation_initiation_client_data: { dynamic_variables: {
          agent_id: "agent_not_the_receipt", version_id: "agtvrsn_not_the_receipt", branch_id: "agtbrch_not_the_receipt",
        } },
      },
    });
    assert.equal(parsed.call.declaredConversationPolicyVersion, "declared-code-label");
    assert.equal(parsed.call.initialOpeningPolicy, "historical-opening-policy");
    assert.deepEqual(parsed.providerIdentity, {
      source: "final_conversation_receipt", agentId: "agent_receipt", versionId: "agtvrsn_receipt", branchId: "agtbrch_receipt",
    });
  });
}

test("provider identity stays unknown for an unfinished, missing or mismatched final receipt", async () => {
  for (const receipt of [
    { status: "processing" }, { status: undefined }, { conversation_id: undefined }, { conversation_id: "conv_other" },
  ]) {
    const parsed = await measurementLog({ conversation: {
      agent_id: "agent_notfinal", version_id: "agtvrsn_notfinal", branch_id: "agtbrch_notfinal", ...receipt,
    } });
    assert.deepEqual(parsed.providerIdentity, { source: null, agentId: null, versionId: null, branchId: null });
  }
});

test("historical missing declarations and provider versions remain unknown without current-policy backfill", async () => {
  const parsed = await measurementLog({ conversation: { agent_id: "agent_legacy" } });
  assert.equal(parsed.call.initialOpeningPolicy, null);
  assert.equal(parsed.call.declaredConversationPolicyVersion, null);
  assert.deepEqual(parsed.providerIdentity, {
    source: "final_conversation_receipt", agentId: "agent_legacy", versionId: null, branchId: null,
  });
  for (const absent of [undefined, null, "", "   ", 7, {}, []]) {
    const result = await measurementLog({ conversation: { agent_id: absent, version_id: absent, branch_id: absent } });
    assert.equal(result.providerIdentity.agentId, null);
    assert.equal(result.providerIdentity.versionId, null);
    assert.equal(result.providerIdentity.branchId, null);
  }
  const blank = await measurementLog({ metadata: { initialOpeningPolicy: " ", declaredConversationPolicyVersion: "" } });
  assert.equal(blank.call.initialOpeningPolicy, null);
  assert.equal(blank.call.declaredConversationPolicyVersion, null);
});

test("post-intro assignment alone does not establish a delivered continuation", async () => {
  for (const openerVariant of ["direct_reason", "benefit_hook"]) {
    const parsed = await measurementLog({
      metadata: { openerVariant, initialOpeningPolicy: "listen_first_uniform_v1" },
      conversation: { transcript: [
        { role: "user", message: "Hello.", time_in_call_secs: 0 },
        { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. I'm calling about your short sale listing.", time_in_call_secs: 1 },
      ] },
    });
    assert.equal(parsed.call.openerVariant, openerVariant);
    assert.equal(parsed.call.initialOpeningPolicy, "listen_first_uniform_v1");
    assert.equal(parsed.flags.reasonDelivered, true);
    assert.equal(parsed.flags.openingQuestionDelivered, false);
    assert.equal(parsed.metrics.openingQuestionAtSecs, null);
  }
});

test("listing-agent opening keeps identity response separate from the service reason", async () => {
  const parsed = await measurementLog({
    metadata: {
      initialOpeningPolicy: "listen_first_listing_agent_v2",
      declaredConversationPolicyVersion: "maya-short-opener-ai-closeout-20261002",
    },
    conversation: { transcript: [
      { role: "user", message: "Hello.", time_in_call_secs: 0 },
      { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. Are you the listing agent for the short sale at 123 Main Street?", time_in_call_secs: 1 },
      { role: "user", message: "Yes.", time_in_call_secs: 4 },
      { role: "agent", message: "We help with lender paperwork and calls. Are you handling those yourself?", time_in_call_secs: 5 },
      { role: "user", message: "I am.", time_in_call_secs: 8 },
    ] },
  });
  assert.equal(parsed.flags.openingQuestionDelivered, true);
  assert.equal(parsed.flags.agentRespondedAfterOpeningQuestion, true);
  assert.equal(parsed.metrics.openingQuestionAtSecs, 1);
  assert.equal(parsed.flags.reasonDelivered, true);
  assert.equal(parsed.flags.agentRespondedAfterReason, true);
  assert.equal(parsed.metrics.reasonMentionedAtSecs, 5);
});

test("listing-agent opening does not count the address check as the service reason", async () => {
  const parsed = await measurementLog({
    metadata: { initialOpeningPolicy: "listen_first_listing_agent_v2" },
    conversation: { metadata: { call_duration_secs: 10, termination_reason: "Client disconnected: 1000" }, transcript: [
      { role: "user", message: "Hello.", time_in_call_secs: 0 },
      { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. Are you the listing agent for the short sale at 123 Main Street?", time_in_call_secs: 1 },
      { role: "user", message: "This is she.", time_in_call_secs: 4 },
    ] },
  });
  assert.equal(parsed.flags.openingQuestionDelivered, true);
  assert.equal(parsed.flags.agentRespondedAfterOpeningQuestion, true);
  assert.equal(parsed.flags.reasonDelivered, false);
  assert.equal(parsed.flags.hangupBeforeReason, true);
});

test("voice performance log does not count confused live-transfer tool fire as clear consent", async () => {
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");

  const log = buildVoicePerformanceLog({
    conversationId: "conv_3701ktskd6ehedgrg0n56rptbx38",
    outcome: "Requested callback later",
    summary: "The caller was in a meeting and said she would call back later or tomorrow.",
    transcript:
      "Maya: Should I see if Yoni can hop on for sixty seconds and explain it?\nAgent: I, so... Okay. Okay.\nMaya: Ok, hold on, let me see if he's available one second.\nAgent: Right now, I am on the meeting. On the afternoon or tomorrow, I call you back.",
    metadata: {
      rowNumber: 3651,
      fullName: "Norma Lagonell",
      callAttemptNumber: 1,
      listingAddress: "7733 Stone Creek Trl, Kissimmee, FL",
      requestedPhone: "+19545441676",
      dialedPhone: "+19545441676",
      testMode: false,
      voiceVariant: "eryn",
      voiceName: "Eryn",
      assistantName: "Maya",
      voiceId: "dMyQqiVXTU80dDl2eNK8",
    },
    conversation: {
      status: "done",
      metadata: {
        termination_reason: "Client disconnected: 1000",
        call_duration_secs: 72,
      },
      transcript: [
        {
          role: "agent",
          message:
            "Got it. We can take the lender paperwork and bank calls off your plate at no cost to you or the seller. Should I see if Yoni, our short sale specialist, can hop on for sixty seconds and explain it?",
          time_in_call_secs: 25,
        },
        { role: "user", message: "I, so... Okay. Okay.", time_in_call_secs: 26 },
        {
          role: "agent",
          message: "Ok, hold on, let me see if he's available one second.",
          time_in_call_secs: 38,
        },
        { role: "agent", tool_calls: [{ tool_name: "live_transfer_requested" }], time_in_call_secs: 38 },
        {
          role: "user",
          message:
            "Right now, I am on the meeting. On the afternoon or tomorrow, I call you back. Okay.",
          time_in_call_secs: 37,
        },
      ],
    },
  });

  const parsed = JSON.parse(log.replace(`--- CODEX_VOICE_CALL_METRICS_V1 ---\n`, ""));
  assert.equal(parsed.flags.liveTransferToolFired, true);
  assert.equal(parsed.flags.liveTransferRequested, false);
  assert.equal(parsed.flags.clearLiveTransferConsent, false);
  assert.equal(parsed.flags.misfiredLiveTransferRequest, true);
  assert.equal(parsed.flags.callbackOrLaterSignal, true);
  assert.equal(parsed.flags.transferCompleted, false);
  assert.match(parsed.codexInstructions, /clearLiveTransferConsent/);
});

test("voice performance log keeps transfer consent separate from later callback fallback", async () => {
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");

  const transcript = [
    { role: "agent", message: "Want me to try to get Yoni on the phone now?", time_in_call_secs: 20 },
    { role: "user", message: "Yes, go ahead.", time_in_call_secs: 21 },
    { role: "agent", tool_calls: [{ tool_name: "live_transfer_requested" }], time_in_call_secs: 22 },
    { role: "agent", message: "He was not available. Should I have him call you back ASAP?", time_in_call_secs: 35 },
    { role: "user", message: "Yes, please.", time_in_call_secs: 36 },
    { role: "agent", tool_calls: [{ tool_name: "callback_requested" }], time_in_call_secs: 37 },
  ];
  const log = buildVoicePerformanceLog({
    conversationId: "conv_transfer_then_callback",
    callbackConsent: { callbackTime: "asap" },
    outcome: "Requested callback ASAP",
    summary: "The caller agreed to a live transfer; it did not complete, so an ASAP callback was arranged.",
    transcript: "Agent explicitly consented to a live transfer and then accepted a callback fallback.",
    metadata: {
      rowNumber: 4001,
      fullName: "Aira Agent",
      callAttemptNumber: 1,
      listingAddress: "1 Main St",
      requestedPhone: "+14045550123",
      dialedPhone: "+14045550123",
      testMode: false,
    },
    conversation: {
      status: "done",
      metadata: { call_duration_secs: 42 },
      transcript,
    },
  });

  const parsed = JSON.parse(log.replace(`--- CODEX_VOICE_CALL_METRICS_V1 ---\n`, ""));
  assert.equal(parsed.flags.liveTransferToolFired, true);
  assert.equal(parsed.flags.liveTransferRequested, true);
  assert.equal(parsed.flags.clearLiveTransferConsent, true);
  assert.equal(parsed.flags.callbackRequested, true);
  assert.equal(parsed.flags.transferCompleted, false);
  assert.equal(parsed.flags.misfiredLiveTransferRequest, false);
  assert.equal(parsed.flags.liveYoniNowOfferDelivered, true);
  assert.equal(parsed.flags.agentRespondedAfterLiveYoniNowOffer, true);
  assert.equal(parsed.metrics.liveYoniNowOfferAtSecs, 20);
});

test("voice performance log excludes punctuation-only silence from engagement", async () => {
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const log = buildVoicePerformanceLog({
    conversationId: "conv_punctuation_silence",
    outcome: "Agent was not available",
    summary: "Only placeholder silence followed the opening question.",
    transcript: "Maya: Are you handling the bank side yourself?\nAgent: ...",
    metadata: {
      rowNumber: 5391,
      fullName: "Phillis Nealy",
      callAttemptNumber: 1,
      listingAddress: "1 Main St",
      requestedPhone: "+14045550123",
      dialedPhone: "+14045550123",
      testMode: false,
    },
    conversation: {
      status: "done",
      metadata: { call_duration_secs: 21, termination_reason: "Client disconnected: 1000" },
      transcript: [
        { role: "agent", message: "Are you handling the bank side yourself?", time_in_call_secs: 4 },
        { role: "user", message: "...", time_in_call_secs: 8 },
        { role: "user", message: "?!", time_in_call_secs: 10 },
      ],
    },
  });

  const parsed = JSON.parse(log.replace(`--- CODEX_VOICE_CALL_METRICS_V1 ---\n`, ""));
  assert.equal(parsed.metrics.agentTurns, 0);
  assert.equal(parsed.metrics.agentWords, 0);
  assert.equal(parsed.flags.liveAnswered, false);
  assert.equal(parsed.flags.agentRespondedAfterOpeningQuestion, false);
});

for (const recording of [
  "Your call has been forwarded to voicemail. Please leave a message after the tone.",
  "Hello, you've reached Morgan. Leave your name and number and I will call back.",
  "The mailbox is full and cannot accept messages.",
  "The voicemail box has not been set up.",
  "The voice mail box is not initialized.",
  "Hello, this is Morgan at Example Realty. Please leave your name, phone number, and I'll call back.",
  "Hi. Sorry I missed your call. If you'll leave me your name and your number, I'll call back.",
  "Leave a brief message with your name, phone number, and how I can help, and I'll return your call.",
  "Your voicemail is being transcribed by YouMail.",
  "Please record your message. When you have finished recording, you may hang up.",
  "Hi, this is Kevin. I'm away from my phone right now; please leave a message or send me a text.",
  "This is Linda Lykoff with Panhandle Plains Realty. I'm sorry I missed your call. Please leave your number and a detailed message and I'll get back to you at my earliest convenience.",
]) {
  test(`recorded endpoint is not human contact: ${recording}`, async () => {
    const result = await measurementLog({ conversation: {
      metadata: { call_duration_secs: 15, termination_reason: "Client disconnected: 1000" },
      transcript: [
        { role: "user", message: recording, time_in_call_secs: 0 },
        { role: "agent", message: "I'm calling about your short sale listing. Call back when you can.", time_in_call_secs: 8 },
        { role: "user", message: "Thank you. Goodbye.", time_in_call_secs: 12 },
      ],
    } });
    assert.equal(result.measurementRevision, "handoff-evidence-v3");
    assert.equal(result.rawSignals.hasMeaningfulUserTranscript, true);
    assert.equal(result.rawSignals.userTurns, 2);
    assert.equal(result.contactEvidence.category, "voicemail");
    assert.equal(result.flags.liveAnswered, false);
    assert.equal(result.flags.humanAnswered, false);
    assert.equal(result.flags.targetAgentAnswered, false);
    assert.equal(result.metrics.agentTurns, 0);
    assert.equal(result.flags.reasonDelivered, false);
    assert.equal(result.flags.agentRespondedAfterReason, false);
    assert.equal(result.flags.callbackOrLaterSignal, false);
    assert.equal(result.flags.earlyHangupUnder20Secs, false);
    assert.equal(result.flags.hangupBeforeReason, false);
    assert.equal(result.metrics.avgAgentToAssistantDelaySecs, null);
  });
}

test("greeting split across a voicemail recording cannot create human or target identity evidence", async () => {
  const result = await measurementLog({ conversation: { transcript: [
    { role: "user", message: "Hello. This is Synthetic Caller." },
    { role: "user", message: "I can't get to the phone. Please leave a message." },
  ] } });
  assert.equal(result.contactEvidence.category, "voicemail");
  assert.equal(result.flags.humanAnswered, false);
  assert.equal(result.flags.targetAgentAnswered, false);
});

test("screening then voicemail and canned thanks never establish engagement", async () => {
  const result = await measurementLog({ conversation: { transcript: [
    { role: "user", message: "Record your name and reason for calling. I'll see if this person is available." },
    { role: "agent", message: "Maya with Crisp Short Sales about the short sale listing." },
    { role: "user", message: "Thanks. Please stay on the line." },
    { role: "user", message: "Please leave a message after the beep." },
  ] } });
  assert.deepEqual(result.contactEvidence.automatedStages, ["screening", "voicemail"]);
  assert.equal(result.flags.humanAnswered, false);
  assert.equal(result.flags.agentRespondedAfterReason, false);
  assert.equal(result.metrics.agentTurns, 0);
});

test("Google screening detail questions remain automation until a human pickup", async () => {
  const result = await measurementLog({ conversation: { transcript: [
    { role: "user", message: "This is Call Assist by Google. May I ask who's calling?" },
    { role: "agent", message: "Maya with Crisp Short Sales about the short sale listing." },
    { role: "user", message: "Can you tell me more about the details?" },
    { role: "agent", message: "We help with lender paperwork and calls." },
    { role: "user", message: "I'm checking with the person you called." },
    { role: "user", message: "Thank you." },
  ] } });
  assert.equal(result.contactEvidence.category, "screening");
  assert.equal(result.flags.humanAnswered, false);
  assert.equal(result.flags.agentRespondedAfterReason, false);
});

test("clipped screen announcements and mailbox digits do not become human responses", async () => {
  for (const tail of ["Thanks, Maya. Please stay on the", "Thanks, Maya. Please-", "I'm sorry, this per-"]) {
    const result = await measurementLog({ conversation: { transcript: [
      { role: "agent", message: "Hi, I'm calling about your short sale listing." },
      { role: "user", message: "... is available." },
      { role: "agent", message: "Are you handling the short sale paperwork yourself?" },
      { role: "user", message: "Thanks. Please stay on the line." },
      { role: "user", message: tail },
    ] } });
    assert.equal(result.flags.humanAnswered, false);
    assert.equal(result.flags.agentRespondedAfterOpeningQuestion, false);
  }
  const mailbox = await measurementLog({ conversation: { transcript: [
    { role: "agent", message: "Hi, I'm calling about your short sale listing." },
    { role: "user", message: "2025550123." },
    { role: "user", message: "Nothing has been recorded. Record your message after the tone." },
  ] } });
  assert.equal(mailbox.flags.humanAnswered, false);
  assert.equal(mailbox.metrics.agentTurns, 0);
});

test("IVR menus and explicit AI receptionists are not human agents", async () => {
  for (const message of [
    "Thank you for calling. Press one for sales or two for the directory.",
    "I'm Morgan's AI assistant. How may I help?",
  ]) {
    const result = await measurementLog({ conversation: { transcript: [{ role: "user", message }] } });
    assert.equal(result.flags.humanAnswered, false);
    assert.equal(result.flags.liveAnswered, false);
    assert.notEqual(result.contactEvidence.category, "apparent_human");
  }
});

test("greeting-only pickup is apparent human without invented target identity or engagement", async () => {
  const result = await measurementLog({ conversation: { transcript: [
    { role: "user", message: "Hello?" },
    { role: "agent", message: "Hi, I'm calling about your short sale listing." },
  ] } });
  assert.equal(result.contactEvidence.category, "apparent_human");
  assert.equal(result.contactEvidence.greetingOnly, true);
  assert.equal(result.flags.humanAnswered, true);
  assert.equal(result.flags.targetAgentAnswered, null);
  assert.equal(result.flags.agentRespondedAfterReason, false);
});

test("Cathy and Kathy count as the same stated first name only for target pickup metrics", async () => {
  const cases = [
    { fullName: "Cathy Bonham", greeting: "This is Kathy.", bucket: "target_live", target: true },
    { fullName: "Kathy Example", greeting: "This is Cathy.", bucket: "target_live", target: true },
    { fullName: "Cathy Bonham", greeting: "This is Katie.", bucket: "apparent_human", target: null },
    { fullName: "Cathy Bonham", greeting: "This is Kathy from the office. How can I help?", bucket: "human_gatekeeper", target: false },
    { fullName: "Cathy Bonham", greeting: "This is Kathy. Please leave a message after the tone.", bucket: "voicemail", target: false },
  ];

  for (const { fullName, greeting, bucket, target } of cases) {
    const result = await measurementLog({ metadata: { fullName }, conversation: { transcript: [
      { role: "user", message: greeting },
      { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. Is Fourteen Eleven East Florida your..." },
    ] } });
    assert.equal(result.contactEvidence.reviewBucket, bucket, greeting);
    assert.equal(result.contactEvidence.targetAgentAnswered, target, greeting);
    assert.equal(result.flags.agentRespondedAfterOpeningQuestion, false, greeting);
  }
});

test("missing transcript and unresolved speech remain unknown even when provider reports success", async () => {
  for (const transcript of [undefined, [], [{ role: "user", message: "..." }], [{ role: "user", message: "Mm." }]]) {
    const result = await measurementLog({ conversation: { analysis: { call_successful: "success" }, transcript } });
    assert.equal(result.flags.liveAnswered, false);
    assert.equal(result.flags.humanAnswered, null);
    assert.equal(result.flags.targetAgentAnswered, null);
    assert.equal(result.contactEvidence.humanRespondedAfterReason, null);
    assert.equal(result.rawSignals.providerCallSuccessful, "success");
    if (transcript === undefined) {
      assert.equal(result.rawSignals.hasMeaningfulUserTranscript, null);
      assert.equal(result.metrics.agentTurns, null);
    }
  }
});

test("screener followed by human counts only the human exchange", async () => {
  const result = await measurementLog({ metadata: { fullName: "Morgan Example" }, conversation: { transcript: [
    { role: "user", message: "Record your name and reason for calling." },
    { role: "agent", message: "Maya with Crisp Short Sales about the short sale listing." },
    { role: "user", message: "Thanks. Please stay on the line." },
    { role: "user", message: "Hello, this is Morgan." },
    { role: "agent", message: "Are you handling the short sale paperwork yourself?" },
    { role: "user", message: "Yes, I am." },
  ] } });
  assert.equal(result.contactEvidence.category, "target_agent");
  assert.equal(result.flags.humanAnswered, true);
  assert.equal(result.flags.targetAgentAnswered, true);
  assert.equal(result.metrics.agentTurns, 2);
  assert.deepEqual(result.contactEvidence.humanTurnIndexes, [3, 5]);
  assert.equal(result.flags.agentRespondedAfterOpeningQuestion, true);
});

test("ambiguous live answer after Google screening is apparent human, not a recorded screener", async () => {
  const result = await measurementLog({
    metadata: { fullName: "Chris Ferguson" },
    terminalCallResult: "apparent_human_early_exit",
    conversation: { transcript: [
      { role: "user", message: "Hi. An AI assistant recording this call for the person you're trying to reach. Please say who you are and why you're calling." },
      { role: "agent", message: "Maya with Crisp Short Sales, about the short-sale listing at Seventeen Thirty Two Xenia." },
      { role: "user", message: "Thank you. Please hold while I connect you. Hello?" },
      { role: "agent", message: "Hi, Maya with Crisp Short Sales. Is Seventeen Thirty Two Xenia your listing?" },
      { role: "user", message: "Maybe." },
      { role: "agent", message: "No problem. Do you handle the listing at Seventeen Thirty Two Xenia?" },
    ] },
  });
  assert.equal(result.contactEvidence.reviewBucket, "apparent_human");
  assert.equal(result.contactEvidence.humanAnswered, true);
  assert.equal(result.contactEvidence.targetAgentAnswered, null);
  assert.deepEqual(result.contactEvidence.humanTurnIndexes, [4]);
});

test("admin contact and subsequent target pickup are tracked separately", async () => {
  const transcript = [
    { role: "user", message: "Hello, this is her admin. How can I help?" },
    { role: "agent", message: "I'm calling about the short sale listing." },
    { role: "user", message: "Could you repeat the number?" },
  ];
  const admin = await measurementLog({ conversation: { transcript } });
  assert.equal(admin.contactEvidence.category, "human_gatekeeper");
  assert.equal(admin.flags.humanAnswered, true);
  assert.equal(admin.flags.humanGatekeeperAnswered, true);
  assert.equal(admin.flags.targetAgentAnswered, false);
  const target = await measurementLog({ conversation: { transcript: [
    ...transcript,
    { role: "user", message: "I'm the listing agent." },
  ] } });
  assert.equal(target.contactEvidence.category, "target_agent");
  assert.equal(target.flags.humanGatekeeperAnswered, true);
  assert.equal(target.flags.targetAgentAnswered, true);
});

test("a different named office responder is not silently counted as the target agent", async () => {
  const result = await measurementLog({ metadata: { fullName: "Morgan Example" }, conversation: { transcript: [
    { role: "user", message: "Good morning, thank you for calling Example Realty. This is Alex. How can I help?" },
    { role: "agent", message: "Maya with Crisp Short Sales about a short sale." },
    { role: "user", message: "May I take a number?" },
  ] } });
  assert.equal(result.contactEvidence.category, "human_gatekeeper");
  assert.equal(result.flags.targetAgentAnswered, false);
});

test("a named pickup after a business name is human but its target role remains unknown", async () => {
  const result = await measurementLog({ metadata: { fullName: "Morgan Example" }, conversation: { transcript: [
    { role: "user", message: "Example Services, this is Alex speaking. Hello?" },
    { role: "agent", message: "Maya with Crisp Short Sales about a short sale." },
  ] } });
  assert.equal(result.contactEvidence.category, "apparent_human");
  assert.equal(result.flags.targetAgentAnswered, null);
});

test("a contextual it is after the exact listing question confirms the target agent", async () => {
  const result = await measurementLog({ metadata: { fullName: "Debra Cole" }, conversation: { transcript: [
    { role: "user", message: "It's Deborah." },
    { role: "agent", message: "Is 110 Huckleberry your listing?" },
    { role: "user", message: "It is." },
    { role: "agent", message: "Would help with lender paperwork or calls be useful for this listing?" },
    { role: "user", message: "No." },
  ] } });
  assert.equal(result.contactEvidence.category, "target_agent");
  assert.equal(result.flags.targetAgentAnswered, true);
});

test("a contextual listing affirmative followed by a same-turn refusal confirms the target agent", async () => {
  const result = await measurementLog({ metadata: { fullName: "Stefanie Johnson" }, conversation: { transcript: [
    { role: "user", message: "This is Stephanie." },
    { role: "agent", message: "Is 207 Stevens Street your listing?" },
    { role: "user", message: "It is, but I don't need any help. Thank you for reaching out. Goodbye." },
  ] } });
  assert.equal(result.contactEvidence.category, "target_agent");
  assert.equal(result.contactEvidence.reviewBucket, "target_live");
  assert.equal(result.flags.targetAgentAnswered, true);
  assert.equal(result.flags.liveTransferRequested, false);
  assert.equal(result.flags.callbackRequested, false);
});

test("same-turn refusals do not make contextual affirmatives target evidence after other questions", async () => {
  for (const question of [
    "Is this a good time?",
    "Would help with lender paperwork or calls be useful for this listing?",
    "Is 207 Stevens Street still active?",
  ]) {
    const result = await measurementLog({ metadata: { fullName: "Stefanie Johnson" }, conversation: { transcript: [
      { role: "user", message: "Hello." },
      { role: "agent", message: question },
      { role: "user", message: "It is, but I don't need any help." },
    ] } });
    assert.notEqual(result.flags.targetAgentAnswered, true, question);
  }
});

test("a negative listing correction is not an affirmative prefix", async () => {
  const result = await measurementLog({ metadata: { fullName: "Stefanie Johnson" }, conversation: { transcript: [
    { role: "user", message: "Hello." },
    { role: "agent", message: "Is 207 Stevens Street your listing?" },
    { role: "user", message: "It is not my listing, and I don't need help." },
  ] } });
  assert.notEqual(result.flags.targetAgentAnswered, true);
});

test("a target saying their name followed by speaking is target-live evidence", async () => {
  const result = await measurementLog({ metadata: { fullName: "Diana Cardona Castro" }, conversation: { transcript: [
    { role: "user", message: "Diana speaking." },
    { role: "agent", message: "Hi, Maya with Crisp Short Sales. Is 123 Fictional Street your listing?" },
  ] } });
  assert.equal(result.contactEvidence.reviewBucket, "target_live");
  assert.equal(result.flags.targetAgentAnswered, true);
});

test("a differently named agent responder is recorded as a human gatekeeper", async () => {
  const result = await measurementLog({ metadata: { fullName: "Sandra Velasquez" }, conversation: { transcript: [
    { role: "agent", message: "Hi, Maya with Crisp Short Sales. Is 123 Fictional Street your listing?" },
    { role: "user", message: "I am. Felicity, agent." },
  ] } });
  assert.equal(result.contactEvidence.reviewBucket, "human_gatekeeper");
  assert.equal(result.flags.targetAgentAnswered, false);
});

test("truncated callback voicemail text stays automated in performance evidence", async () => {
  const result = await measurementLog({ metadata: { fullName: "Kristina Melkonyan" }, conversation: { transcript: [
    { role: "user", message: "This is Christina. I'll call you back shortly. Thanks." },
  ] }, terminalCallResult: "voicemail_reached_final_attempt" });
  assert.equal(result.contactEvidence.reviewBucket, "voicemail");
  assert.equal(result.flags.targetAgentAnswered, false);
});

test("no-assistant diagnostics preserve provider audio and tool lifecycle without assigning a cause", async () => {
  const result = await measurementLog({
    metadata: { fullName: "Ernest Van Glahn", callStartRequestId: "voice-row-6421-attempt-2" },
    conversation: {
      has_audio: true,
      has_user_audio: true,
      has_response_audio: false,
      phone_call: { sip_call_id: "sip-secret-value" },
      transcript: [
        { role: "user", message: "Okay." },
        { role: "agent", tool_calls: [{ tool_name: "diagnostic_probe" }] },
        { role: "agent", tool_results: [{ tool_name: "diagnostic_probe", result_value: '{"status":"ok"}' }] },
      ],
    },
  });
  assert.deepEqual(result.responseDiagnostics, {
    classification: "human_speech_no_assistant_turn",
    callStartRequestId: "voice-row-6421-attempt-2",
    providerAudio: { hasAudio: true, hasUserAudio: true, hasResponseAudio: false },
    sipCallIdPresent: true,
    userTranscriptTurns: 1,
    assistantTranscriptTurns: 0,
    toolCalls: ["diagnostic_probe"],
    toolResults: ["diagnostic_probe"],
    interpretation: result.responseDiagnostics.interpretation,
  });
  assert.match(result.responseDiagnostics.interpretation, /not proof of the failure lane/i);
  assert.doesNotMatch(JSON.stringify(result.responseDiagnostics), /sip-secret-value/);
});

test("contextual listing affirmatives do not confirm a target after other questions", async () => {
  for (const question of [
    "Is this a good time?",
    "Would help with lender paperwork or calls be useful for this listing?",
    "Is 110 Huckleberry still active?",
  ]) {
    const result = await measurementLog({ metadata: { fullName: "Debra Cole" }, conversation: { transcript: [
      { role: "user", message: "Hello." },
      { role: "agent", message: question },
      { role: "user", message: "It is." },
    ] } });
    assert.notEqual(result.flags.targetAgentAnswered, true, question);
  }
});

for (const policy of [
  "maya-service-first-recovery-20261003",
  "maya-uniform-lead-conversion-20261009",
  "maya-uniform-lead-conversion-20261009-r2",
  "maya-uniform-lead-conversion-20261011-r3",
  "maya-uniform-lead-conversion-20261016-r4",
  "maya-uniform-lead-conversion-20261017-r5",
  "maya-uniform-lead-conversion-20261019-r6",
  "maya-uniform-lead-conversion-20261023-r7",
  "maya-uniform-lead-conversion-20261027-r8",
  "maya-uniform-lead-conversion-20261028-r9",
  "maya-uniform-lead-conversion-20261029-r10",
  "maya-uniform-lead-conversion-20261029-r11",
  "maya-uniform-lead-conversion-20261029-r12",
  "maya-uniform-lead-conversion-20261030-r13",
  "maya-uniform-lead-conversion-20261102-r14",
  "maya-uniform-lead-conversion-20261103-r15",
  "maya-uniform-lead-conversion-20261104-r16",
  "maya-uniform-lead-conversion-20261105-r17",
  "maya-uniform-lead-conversion-20261105-r18",
  "maya-uniform-lead-conversion-20261111-r19",
  "maya-uniform-lead-conversion-20261113-r20",
  "maya-uniform-lead-conversion-20261116-r21",
  "maya-uniform-lead-conversion-20990101-r999",
]) {
test(`${policy} measures service and listing question while yes only confirms the listing`, async () => {
  const result = await measurementLog({ metadata: { declaredConversationPolicyVersion: policy }, conversation: { transcript: [
    { role: "user", message: "Hello." },
    { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork. Is 123 Fictional Street your listing?" },
    { role: "user", message: "Yes." },
  ] } });
  assert.equal(result.flags.reasonDelivered, true);
  assert.equal(result.flags.openingQuestionDelivered, true);
  assert.equal(result.flags.targetAgentAnswered, true);
  assert.equal(result.flags.clearLiveTransferConsent, false);
  assert.equal(result.flags.callbackRequested, false);
});
}

for (const sample of [
  { name: "Arshia", question: "Is Fourteen Thirty Seven One Wood Sugar your listing?", answer: "Yes.",
    needs: "Would help with lender paperwork or calls be useful for this listing?", reply: undefined },
  { name: "Joshua", question: "Is Twelve Sixty Four One Mourning Dove your listing?", answer: "That is my listing.",
    needs: "Would help with lender paperwork or calls be useful for this listing?", reply: "No." },
  { name: "Elena", question: "Is Thirty Nine Valiant Ridge your listing?", answer: "Yeah.",
    needs: "Would help with lender paperwork or calls be useful for ...", reply: undefined },
]) {
  test(`current policy measures ${sample.name}'s answered listing check, not a hangup before opening`, async () => {
    const { VOICE_CONVERSATION_POLICY_VERSION } = await import("../src/lib/elevenLabsConversationPolicy");
    const result = await measurementLog({ metadata: { fullName: `${sample.name} Synthetic`,
      initialOpeningPolicy: "listen_first_listing_agent_v2", declaredConversationPolicyVersion: VOICE_CONVERSATION_POLICY_VERSION },
      conversation: { metadata: { call_duration_secs: 23, termination_reason: "Client disconnected: 1000" }, transcript: [
        { role: "user", message: `This is ${sample.name}.`, time_in_call_secs: 0 },
        { role: "agent", message: sample.question, time_in_call_secs: 2 },
        { role: "user", message: sample.answer, time_in_call_secs: 6 },
        { role: "agent", message: sample.needs, time_in_call_secs: 8 },
        ...(sample.reply ? [{ role: "user", message: sample.reply, time_in_call_secs: 12 }] : []),
      ] } });
    assert.equal(result.openingMeasurementRevision, "listing-opening-evidence-v1");
    assert.equal(result.flags.openingQuestionDelivered, true);
    assert.equal(result.flags.agentRespondedAfterOpeningQuestion, true);
    assert.equal(result.flags.hangupBeforeOpeningQuestion, false);
    assert.equal(result.metrics.openingQuestionAtSecs, 2);
    assert.equal(result.contactEvidence.targetAgentAnswered, true);
    assert.equal(result.flags.needsQuestionDelivered, !sample.needs.endsWith("..."));
    assert.equal(result.flags.agentRespondedAfterNeedsQuestion, Boolean(sample.reply));
    assert.equal(result.flags.reasonDelivered, false, "A listing check is not the service explanation");
    assert.equal(result.flags.clearLiveTransferConsent, false);
    assert.equal(result.flags.callbackRequested, false);
  });
}

test("uniform opening measurement rejects truncated questions and policy-only delivery claims", async () => {
  for (const message of [undefined, "Hi, Maya with Crisp Short Sales.", "Is Thirty Six Fifty Nine Yale your lis..."]) {
    const result = await measurementLog({ metadata: { declaredConversationPolicyVersion: "maya-uniform-lead-conversion-20261116-r21" },
      conversation: { metadata: { call_duration_secs: 6, termination_reason: "Client disconnected: 1000" }, transcript: [
        { role: "user", message: "Hello?", time_in_call_secs: 0 },
        ...(message ? [{ role: "agent", message, time_in_call_secs: 2 }] : []),
      ] } });
    assert.equal(result.flags.openingQuestionDelivered, false);
    assert.equal(result.flags.agentRespondedAfterOpeningQuestion, false);
    assert.equal(result.metrics.openingQuestionAtSecs, null);
    assert.equal(result.flags.hangupBeforeOpeningQuestion, true);
  }
});

test("screening and voicemail cannot supply live opening delivery or response credit", async () => {
  const result = await measurementLog({ metadata: { fullName: "Elena Synthetic",
    declaredConversationPolicyVersion: "maya-uniform-lead-conversion-20261116-r21" }, conversation: { transcript: [
      { role: "user", message: "Please state your name and reason for calling, then stay on the line." },
      { role: "agent", message: "We help with short-sale lender paperwork. Is 123 Fictional Street your listing?" },
      { role: "user", message: "Please stay on the line while I try to reach them." },
      { role: "user", message: "This is Elena." },
      { role: "agent", message: "Is 123 Fictional Street your lis..." },
    ] } });
  assert.equal(result.flags.openingQuestionDelivered, false);
  assert.equal(result.flags.agentRespondedAfterOpeningQuestion, false);
  assert.equal(result.flags.reasonDelivered, false);
  const recorded = await measurementLog({ metadata: { declaredConversationPolicyVersion: "maya-uniform-lead-conversion-20261116-r21" },
    terminalCallResult: "voicemail_left", conversation: { transcript: [
      { role: "user", message: "Please leave your name and number after the tone." },
      { role: "agent", message: "We help with short-sale lender paperwork. Is 123 Fictional Street your listing?" },
      { role: "user", message: "Your message has been sent. Goodbye." },
    ] } });
  assert.equal(recorded.flags.openingQuestionDelivered, false);
  assert.equal(recorded.flags.agentRespondedAfterOpeningQuestion, false);
  assert.equal(recorded.flags.reasonDelivered, false);
});

test("future uniform policy wording recognition does not admit unknown final provider versions", async () => {
  const { ELEVENLABS_UNIFORM_COMPARISON } = await import("../src/lib/elevenLabsRuntimeExperiment");
  const result = await measurementLog({ metadata: { testMode: false, providerProofCall: false,
    declaredConversationPolicyVersion: "maya-uniform-lead-conversion-20990101-r999" },
    conversation: { agent_id: "agent_unknown", branch_id: "branch_unknown", version_id: "version_unknown",
      metadata: { start_time_unix_secs: Math.ceil(Date.parse(ELEVENLABS_UNIFORM_COMPARISON.startedAt) / 1000) + 60, call_duration_secs: 20 }, transcript: [
      { role: "user", message: "Hello." },
      { role: "agent", message: "Is 123 Fictional Street your listing?" },
      { role: "user", message: "Yes." },
    ] } });
  assert.equal(result.flags.openingQuestionDelivered, true);
  assert.equal(result.providerIdentity.versionId, "version_unknown");
  assert.equal(result.call.testMode, false);
  assert.equal(result.ttsModelExperiment.uniformComparison.eligibleArm, null);
});

test("uniform conversion measures the needs question separately and excludes proof calls", async () => {
  const result = await measurementLog({ metadata: { declaredConversationPolicyVersion: "maya-uniform-lead-conversion-20261009", providerProofCall: true }, conversation: { transcript: [
    { role: "user", message: "Hello, I am the listing agent." },
    { role: "agent", message: "Would help with lender paperwork or calls be useful for this listing?" },
    { role: "user", message: "Yes." },
  ] } });
  assert.equal(result.flags.needsQuestionDelivered, true);
  assert.equal(result.flags.agentRespondedAfterNeedsQuestion, true);
  assert.equal(result.flags.clearLiveTransferConsent, false);
  assert.equal(result.call.providerProofCall, true);
  assert.equal(result.ttsModelExperiment.uniformComparison.eligibleArm, null);
});

test("Call Assist recordings have their own review bucket without target-agent credit", async () => {
  const result = await measurementLog({ conversation: { transcript: [
    { role: "user", message: "This is Call Assist. Please say your name and reason." },
    { role: "agent", message: "Maya with Crisp Short Sales about the listing." },
    { role: "user", message: "Please remove this number from your mailing list." },
    { role: "agent", tool_calls: [{ tool_name: "callback_requested" }] },
  ] }, callbackConsent: null });
  assert.equal(result.contactEvidence.reviewBucket, "recorded_screener");
  assert.equal(result.flags.targetAgentAnswered, false);
  assert.equal(result.handoffEvidence.callbackRequested, false);
  assert.equal(result.handoffEvidence.callbackToolFired, true);
  assert.equal(result.handoffEvidence.callbackRequestCaptured, false);
});

test("callback tool fire, caller request, capture receipt and completion are distinct", async () => {
  const conversation = { transcript: [
    { role: "user", message: "Hello, I'm the listing agent." },
    { role: "agent", message: "Would help be useful?" },
    { role: "user", message: "Have Yoni call me tomorrow at four." },
    { role: "agent", tool_calls: [{ tool_name: "callback_requested" }] },
    { role: "agent", tool_results: [{ tool_name: "callback_requested", result_value: '{"queued":true}' }] },
  ] };
  const unconsented = await measurementLog({ conversation, callbackConsent: null });
  assert.equal(unconsented.flags.callbackRequested, false);
  const requested = await measurementLog({ conversation, callbackConsent: { callbackTime: "tomorrow at four" } });
  assert.equal(requested.handoffEvidence.callbackRequested, true);
  assert.equal(requested.handoffEvidence.callbackRequestCaptured, false);
  conversation.transcript[4].tool_results![0].result_value = '{"requestCaptured":true,"queued":true,"callbackTime":"tomorrow at four"}';
  const captured = await measurementLog({ conversation, callbackConsent: { callbackTime: "tomorrow at four" } });
  assert.equal(captured.handoffEvidence.callbackRequestCaptured, true);
  assert.equal(captured.handoffEvidence.callbackTime, "tomorrow at four");
  assert.equal(captured.handoffEvidence.callbackCompleted, null);
  assert.equal(captured.handoffEvidence.positiveHandoffVerified, null);
  conversation.transcript[4].tool_results![0].result_value = '{"requestCaptured":true,"callbackTime":"today at four o clock p m"}'.replace('o clock', "o'clock");
  const spoken = await measurementLog({ conversation, callbackConsent: { callbackTime: "Today at 4:00 p.m" } });
  assert.equal(spoken.handoffEvidence.callbackRequestCaptured, true);
  conversation.transcript[4].tool_results![0].result_value = JSON.stringify({requestCaptured:true,callbackTime:"tomorrow morning, ten o'clock a.m., Eastern Standard"});
  const zoned = await measurementLog({conversation,callbackConsent:{callbackTime:"Tomorrow morning, 10:00 a.m., Eastern Standard"}});
  assert.equal(zoned.handoffEvidence.callbackRequestCaptured,true);
  const differentZone = await measurementLog({conversation,callbackConsent:{callbackTime:"Tomorrow morning, 10:00 a.m., Pacific Standard"}});
  assert.equal(differentZone.handoffEvidence.callbackRequestCaptured,false);
  conversation.transcript[4].tool_results![0].result_value = '{"requestCaptured":true,"queued":true,"callbackTime":"tomorrow at four"}';
  const corrected = await measurementLog({ conversation, callbackConsent: { callbackTime: "tomorrow at five" } });
  assert.equal(corrected.handoffEvidence.callbackRequestCaptured, false);
  const unfinished = await measurementLog({ conversation: { ...conversation, status: "in-progress" },
    callbackConsent: { callbackTime: "tomorrow at four" } });
  assert.equal(unfinished.handoffEvidence.callbackRequestCaptured, false);
});

test("transfer completion requires consent and a parsed result from a matching final receipt", async () => {
  const transcript = [
    { role: "user", message: "I'm the listing agent." },
    { role: "agent", message: "Want me to try to get Yoni on the phone now?" },
    { role: "user", message: "Yes, go ahead." },
    { role: "agent", tool_calls: [{ tool_name: "live_transfer_requested" }] },
    { role: "agent", tool_results: [{ tool_name: "transfer_to_number", result_value: 'unparsed text "status":"success"' }] },
  ];
  assert.equal((await measurementLog({ conversation: { transcript } })).flags.transferCompleted, false);
  transcript[4].tool_results![0].result_value = '{"status":"success"}';
  assert.equal((await measurementLog({ conversation: { transcript } })).flags.transferCompleted, true);
  assert.equal((await measurementLog({ conversation: { transcript, conversation_id: "other" } })).flags.transferCompleted, false);
  transcript[2].message = "No, email only.";
  assert.equal((await measurementLog({ conversation: { transcript } })).flags.transferCompleted, false);
});

test("a stored early exit cannot turn a mailbox or a name-only pickup into a gatekeeper", async () => {
  const read = (message: string) => measurementLog({
    terminalCallResult: "gatekeeper_admin_early_exit",
    conversation: { transcript: [{ role: "user", message }] },
  });
  const recorded = await read("Thank you for calling. I'm currently unable to take your call. Please leave your name, number, and a brief message, and I'll return your call.");
  assert.equal(recorded.contactEvidence.reviewBucket, "voicemail");
  assert.equal(recorded.contactEvidence.humanAnswered, false);
  const nameOnly = await read("This is Pat.");
  assert.equal(nameOnly.contactEvidence.reviewBucket, "apparent_human");
});

test("voicemail tool success does not assert delivery and the carrier rejection stays visible", async () => {
  const result = await measurementLog({ conversation: { transcript: [
    { role: "agent", tool_calls: [{ tool_name: "voicemail_detection" }] },
    { role: "agent", tool_results: [{ tool_name: "voicemail_detection",
      result: { result_type: "voicemail_detection_success", status: "success" } }] },
    { role: "user", message: "Sorry, this mailbox is full and cannot accept any more recordings." },
  ] } });
  assert.deepEqual(result.voicemailEvidence, {
    nativeInvocation: true, nativeError: false, nativeSuccessReceipt: true,
    terminalRecordingRefused: true, deliveryVerified: null,
  });
});
