import assert from "node:assert/strict";
import test from "node:test";
import { assessElevenLabsTerminalPermission } from "../src/lib/elevenLabsTerminalPermission";
import { hasReciprocalListingConversation } from "../src/lib/elevenLabsRecordingState";
import { hasClearLiveTransferConsent } from "../src/lib/elevenLabsTransferConsent";

Object.assign(process.env, {
  BASE_URL: "https://example.invalid", TELNYX_API_KEY: "test", TELNYX_CALLER_ID: "+12175550100",
  TELNYX_CONNECTION_ID: "test", TELNYX_OUTBOUND_VOICE_PROFILE_ID: "test", TEST_DESTINATION_NUMBER: "+12175550101",
  ELEVENLABS_ERYN_VOICE_ID: "eryn-voice-id", ELEVENLABS_VOICE_AB_TEST_ENABLED: "false",
});

const agent = (message: string) => ({role:"agent", message});
const user = (message: string) => ({role:"user", message});
const opening = "Hi, this is Maya, the AI assistant at Crisp Short Sales. Are you the listing agent for 123 Fictional Street?";
const bridge = "I work with Yoni Kutler, our short-sale negotiator. He handles the lender calls and paperwork at no cost to you or the seller. Would that help on this one?";
const offers = [
  "Would you like me to see if Yoni can join us now?",
  "Yoni can help find out why the bank keeps asking for the same paperwork. Would you like me to see if he can join us now?",
];
const listed = [user("Hi."), agent(opening), user("Yes.")];
const interest = [...listed, agent(bridge), user("Yes.")];
const tool = {role:"agent", tool_calls:[{tool_name:"live_transfer_requested"}]};
const conversation = (transcript: ReturnType<typeof user>[]) => ({
  status:"done", conversation_id:"conv_syntheticfirst", has_user_audio:true, metadata:{call_duration_secs:40}, transcript,
});
const terminal = (entries: ReturnType<typeof user>[]) => assessElevenLabsTerminalPermission({
  conversation_id:"conv_syntheticfirst", history:JSON.stringify({"x-elevenlabs-history":true, entries}),
});

test("listing confirmation, lender-help interest and permission to check for Yoni stay separate", async () => {
  const lib = await import("../src/lib/elevenLabsPostCall");
  assert.equal(lib.shouldTreatAsPositiveNeedsAnswer(conversation(listed)), false);
  assert.equal(lib.shouldTreatAsPositiveNeedsAnswer(conversation(interest)), true);
  assert.equal(hasReciprocalListingConversation(interest), true);
  assert.equal(lib.shouldTreatAsPositiveNeedsAnswer(conversation([...listed, agent(bridge), agent("Is that your number?"), user("Yes.")])), false);
  for (const script of [listed, interest]) {
    assert.equal(lib.getExplicitCallbackConsent(conversation(script)), undefined);
    assert.equal(lib.getAcceptedLiveTransferNotification(conversation(script)), undefined);
    assert.equal(hasClearLiveTransferConsent([...script, tool]), false);
  }
  for (const offer of offers) {
    const spoken = [...interest, agent(offer), user("Yes.")];
    const call = conversation(spoken);
    assert.equal(hasClearLiveTransferConsent([...spoken, tool]), true);
    assert.equal(lib.getMissingHandoffReview(call)?.evidence, "explicit_live_now");
    assert.equal(lib.getAcceptedLiveTransferNotification(call)?.connected, false);
    assert.equal(lib.getExplicitCallbackConsent(call), undefined);
    for (const objection of ["No.", "No thanks.", "Not now.", "I'm busy.", "Yes, but email instead."]) {
      const declined = [...interest, agent(offer), user(objection)];
      assert.equal(hasClearLiveTransferConsent([...declined, tool]), false, objection);
      assert.equal(lib.getAcceptedLiveTransferNotification(conversation(declined)), undefined, objection);
      assert.equal(lib.shouldTreatAsNotInterested(conversation(declined)), false, objection);
      assert.equal(terminal(declined).permission, false, objection);
    }
    assert.equal(lib.getAcceptedLiveTransferNotification(conversation([...spoken, user("Please don't call me again.")])), undefined);
  }
  for (const vague of ["Would you like me to see if Yoni can join us now or call later?", "Would you like me to see if he can join us now?", "Yoni can join us now..."]) {
    assert.equal(hasClearLiveTransferConsent([...interest, agent(vague), user("Yes."), tool]), false);
  }
});

test("a refused service, declined transfer and wrong listing retain different dispositions", async () => {
  const lib = await import("../src/lib/elevenLabsPostCall");
  assert.equal(lib.shouldTreatAsNotInterested(conversation([...listed, agent(bridge), user("No.")])), true);
  assert.equal(lib.shouldTreatAsNotInterested(conversation([agent(opening), user("Yes, but I'm good.")])), true);
  assert.equal(lib.shouldTreatAsWrongListingContact(conversation([agent(opening), user("No."), agent("Sorry, I reached the wrong contact.")])), true);
  assert.equal(terminal([...listed, agent(bridge), user("No, I don't need that.")]).permission, true);
  assert.equal(terminal([...interest, agent(offers[0]), user("No, I don't need that.")]).permission, false);
  assert.equal(terminal([...interest, agent(offers[0]), user("Cancel.")]).permission, false);
});

test("the first voicemail includes only the street and spoken digits while every other attempt is silent", async () => {
  const {buildElevenLabsOutboundCallBody} = await import("../src/lib/elevenLabs");
  const voicemail = (callAttemptNumber: number) => buildElevenLabsOutboundCallBody({
    agentId:"agent_test", agentPhoneNumberId:"phone_test", to:"+12025550123",
    metadata:{rowNumber:404, fullName:"Test Agent", listingAddress:"123 Fictional Street, Orlando, FL", callAttemptNumber,
      testMode:true, requestedPhone:"+12025550123", dialedPhone:"+12025550123"},
  }).conversation_initiation_client_data.dynamic_variables.voicemailMessage;
  assert.equal(voicemail(1), "Hi, this is Maya, the AI assistant at Crisp Short Sales, calling about One Twenty Three Fictional. Yoni Kutler handles the lender calls and paperwork for short sales. You can reach him at four zero four, three zero zero, nine five two six.");
  for (const n of [0, 2, 3]) assert.equal(voicemail(n), "");
  const lib = await import("../src/lib/elevenLabsPostCall");
  const greeting = user("Hi, this is Test. Please leave a message after the beep.");
  const result = {role:"agent", tool_results:[{tool_name:"voicemail_detection", result:{voicemail_message:voicemail(1)}}]};
  const withResult = {...conversation([greeting]), transcript:[greeting, result]};
  assert.equal(lib.getVoicemailOrNoAnswerCallResult(withResult, 1), "voicemail_left");
  assert.equal(lib.getVoicemailOrNoAnswerCallResult({...withResult,transcript:[greeting, result, user("The mailbox is full.")]}, 1), "voicemail_reached");
});

test("transcript metrics measure the property question, explanation and transfer independently", async () => {
  const {buildVoicePerformanceLog} = await import("../src/lib/elevenLabsPerformanceLog");
  const parse = (script: ReturnType<typeof user>[]) => JSON.parse(buildVoicePerformanceLog({
    conversationId:"conv_syntheticfirst", outcome:"", summary:"", transcript:"",
    metadata:{rowNumber:405, fullName:"Test Agent", callAttemptNumber:1, declaredConversationPolicyVersion:"maya-v4-production-20261213-r39"},
    conversation:conversation(script),
  }).split("\n").slice(1).join("\n"));
  const partial = parse(listed);
  assert.equal(partial.flags.reasonDelivered, false);
  assert.equal(partial.flags.openingQuestionDelivered, true);
  assert.equal(partial.flags.targetAgentAnswered, true);
  assert.equal(partial.flags.needsQuestionDelivered, false);
  assert.equal(partial.flags.clearLiveTransferConsent, false);
  for (const offer of offers) {
    const complete = parse([...interest, agent(offer), user("Yes.")]);
    assert.equal(complete.openingMeasurementRevision, "listing-first-evidence-v2");
    assert.equal(complete.metrics.identityStatementCount, 1);
    assert.equal(complete.flags.reasonDelivered, true);
    assert.equal(complete.flags.needsQuestionDelivered, true);
    assert.equal(complete.flags.liveYoniNowOfferDelivered, true);
    assert.equal(complete.handoffEvidence.initialLiveTransferConsent, true);
    assert.equal(complete.handoffEvidence.transferCompleted, false);
  }
});

test("the short-opener trial assigns an exact first-attempt phone and is time bounded", async () => {
  const { selectShortOpeningPilot } = await import("../src/lib/elevenLabs");
  const date = new Date("2026-12-21T16:00:00Z");
  const metadata = { rowNumber: 500, fullName: "Pat Synthetic", callAttemptNumber: 1,
    requestedPhone: "+12025550100", dialedPhone: "202-555-0100", scheduledWindow: "reach_morning_v1", testMode: false };
  const arm = selectShortOpeningPilot(metadata, date);
  assert.ok(arm === "control" || arm === "short");
  assert.equal(selectShortOpeningPilot({ ...metadata, rowNumber: 599 }, date), arm);
  assert.equal(selectShortOpeningPilot({ ...metadata, callAttemptNumber: 2 }, date), "outside");
  assert.equal(selectShortOpeningPilot({ ...metadata, dialedPhone: "202-555-0110" }, date), "outside");
  assert.equal(selectShortOpeningPilot({ ...metadata, testMode: true }, date), "outside");
  assert.equal(selectShortOpeningPilot(metadata, new Date("2026-12-21T04:59:59Z")), "outside");
  assert.equal(selectShortOpeningPilot(metadata, new Date("2027-01-23T05:00:00Z")), "outside");
});
