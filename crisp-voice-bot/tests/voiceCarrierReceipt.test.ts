import assert from "node:assert/strict";
import test from "node:test";

Object.assign(process.env, {
  BASE_URL: "https://voice.example.test", TELNYX_API_KEY: "test", TELNYX_CALLER_ID: "+12025550199",
  TELNYX_CONNECTION_ID: "test", TELNYX_OUTBOUND_VOICE_PROFILE_ID: "test", TEST_DESTINATION_NUMBER: "+12025550198",
  ELEVENLABS_AGENT_ID: "agent_test", ELEVENLABS_API_KEY: "test", ELEVENLABS_AGENT_PHONE_NUMBER_ID: "phnum_test",
});

const sentAt = "2026-12-14T16:16:09.308Z";
const now = new Date("2026-12-14T17:20:00Z");
const proof = { phone: "+12025550123", callAttemptNumber: 1 as const, sentAt, previousResult: "", fullName: "Synthetic Agent", listingAddress: "123 Test St, Miami, FL" };
const pins = { agentId: "agent_test", phoneNumberId: "phnum_test", callerId: "+12025550199" };
const call = {
  conversation_id: "conv_test", agent_id: pins.agentId, status: "initiated", has_audio: false,
  has_user_audio: false, has_response_audio: false, transcript: [] as unknown[],
  metadata: { start_time_unix_secs: Math.floor(Date.parse(sentAt) / 1000), call_duration_secs: 0,
    accepted_time_unix_secs: null as number | null, phone_call: { direction: "outbound", type: "sip_trunking",
      call_id: "otb_test", call_result: "busy", external_number: proof.phone, agent_number: pins.callerId, phone_number_id: pins.phoneNumberId } },
  conversation_initiation_client_data: { dynamic_variables: {
    rowNumber: 120, callAttemptNumber: 1, phone: proof.phone, requestedPhone: proof.phone, testMode: false,
  } },
};
const cdr = { id: "ac702a12-f7d9-11f1-85da-02420a0dda20", sip_call_id: "otb_test", direction: "outbound", connection_id: "test",
  started_at: "2026-12-14T16:16:09Z", finished_at: "2026-12-14T16:16:10Z", answered_at: null as string | null,
  cld: "12025550123", cli: "12025550199", record_type: "sip-trunking", attempted: 1, connected: 0, completed: 0,
  call_sec: 0, billed_sec: 0, sip_invite_failure_status: "603", hangup_cause: "DECLINE" };
const result = (data = [cdr]) => ({ data, meta: { total_results: data.length, total_pages: 1 } });

test("carrier closeout requires stale unconnected production receipt with exact row, date and phone", async () => {
  const { getStaleBusySipIdentity, verifyCarrierDecline } = await import("../src/lib/voiceCarrierReceipt");
  const identify = (x = call, time = now) => getStaleBusySipIdentity(x, "conv_test", 120, proof, time, pins);
  const exact = identify();
  assert.ok(exact);
  assert.equal(verifyCarrierDecline(result(), exact)?.sipStatus, "603");
  assert.equal(identify(call, new Date("2026-12-14T17:00:00Z")), undefined);
  for (const modify of [
    (x: typeof call) => { x.status = "in-progress"; },
    (x: typeof call) => { x.status = "done"; },
    (x: typeof call) => { x.metadata.accepted_time_unix_secs = 1; },
    (x: typeof call) => { x.metadata.phone_call.external_number = "+12025550188"; },
    (x: typeof call) => { x.metadata.phone_call.phone_number_id = "phnum_wrong"; },
    (x: typeof call) => { x.has_audio = true; },
    (x: typeof call) => { x.conversation_initiation_client_data.dynamic_variables.testMode = true; },
    (x: typeof call) => { x.conversation_initiation_client_data.dynamic_variables.callAttemptNumber = 2; },
  ]) {
    const x = structuredClone(call); modify(x); assert.equal(identify(x), undefined);
  }
});

test("zero, duplicate, contradictory, and nonterminal carrier records never clear the hold", async () => {
  const { getStaleBusySipIdentity, verifyCarrierDecline } = await import("../src/lib/voiceCarrierReceipt");
  const lookup = getStaleBusySipIdentity(call, "conv_test", 120, proof, now, pins)!;
  for (const data of [[], [cdr, cdr], [{ ...cdr, sip_call_id: "otb_other" }], [{ ...cdr, answered_at: cdr.started_at }],
    [{ ...cdr, connected: 1 }], [{ ...cdr, billed_sec: 1 }], [{ ...cdr, finished_at: "" }],
    [{ ...cdr, sip_invite_failure_status: "480" }], [{ ...cdr, cld: "+12025550111" }]]) {
    assert.equal(verifyCarrierDecline(result(data), lookup), undefined);
  }
  assert.equal(verifyCarrierDecline({ ...result(), meta: { total_pages: 2, total_results: 1 } }, lookup), undefined);
});

test("matched closeout stores receipt and owner no-redial without changing attempt or protected fields", async () => {
  const { planCarrierDeclineCloseout } = await import("../src/lib/voiceQueue");
  const { CARRIER_DECLINED_NO_REDIAL, getStaleBusySipIdentity, verifyCarrierDecline } = await import("../src/lib/voiceCarrierReceipt");
  const { isVoiceAutomatedCallCancelled } = await import("../src/lib/voiceAutomatedCallCancellation");
  const { evaluateFinalReceiptCircuit } = await import("../src/lib/voiceSafety");
  const { isRetryableVoiceBotResult } = await import("../src/lib/voiceSheet");
  const { formatVoiceAttemptIdentity } = await import("../src/lib/voicePhoneIdentity");
  const row = Array(45).fill("");
  Object.assign(row, { 0: "Synthetic", 1: "Agent", 2: proof.phone, 4: "123 Test St", 5: "Miami", 6: "FL",
    10: "R", 19: "yes", 29: "queued", 30: "voice_call_1_due", 31: "2026-12-14T16:15:00Z",
    32: sentAt, 41: formatVoiceAttemptIdentity(7498, proof.phone, 1, new Date(sentAt)) });
  const carrier = verifyCarrierDecline(result(), getStaleBusySipIdentity(call, "conv_test", 120, proof, now, pins)!)!;
  const id = "conv_8201m9tne3smejva3pd321b539zz";
  const writes = planCarrierDeclineCloseout(7498, row, proof, id, carrier, now);
  assert.deepEqual(writes.map(w => w.columnNumber), [34, 42, 30, 31, 32]);
  const after = [...row];
  for (const w of writes) after[w.columnNumber - 1] = w.value;
  assert.equal(after[32], sentAt);
  assert.equal(after[10], "R");
  assert.equal(after[19], "yes");
  assert.equal(isVoiceAutomatedCallCancelled(7498, after), true);
  assert.equal(isRetryableVoiceBotResult(CARRIER_DECLINED_NO_REDIAL), false);
  assert.equal(evaluateFinalReceiptCircuit([{rowNumber: 7498, values: row}, {rowNumber: 7523, values: row}], now).open, true);
  assert.equal(evaluateFinalReceiptCircuit([{rowNumber: 7498, values: after}, {rowNumber: 7523, values: after}], now).open, false);
  assert.deepEqual(planCarrierDeclineCloseout(7498, after, proof, id, carrier, now), []);
  const callback = [...row]; callback[37] = "yes"; callback[38] = "Tomorrow";
  assert.deepEqual(planCarrierDeclineCloseout(7498, callback, proof, id, carrier, now).map(w => w.columnNumber), [34, 42]);
});
