import assert from "node:assert/strict";
import test from "node:test";
import { getVoiceRetryTrial } from "../src/lib/voiceRetryTrial";
import { formatVoiceAttemptIdentity } from "../src/lib/voicePhoneIdentity";
import { formatVoiceAutomatedCallCancellation } from "../src/lib/voiceAutomatedCallCancellation";
import { getVoiceBotFirstAttemptWindowName } from "../src/lib/voiceSheet";

Object.assign(process.env, {
  BASE_URL: "https://example.com", TELNYX_API_KEY: "test", TELNYX_CALLER_ID: "+12175550100",
  TELNYX_CONNECTION_ID: "test", TELNYX_OUTBOUND_VOICE_PROFILE_ID: "test", TEST_DESTINATION_NUMBER: "+12175550101",
  GOOGLE_SHEETS_TAB_NAME: "Sheet1", GOOGLE_SHEETS_SPREADSHEET_ID: "synthetic-test-sheet",
});
const zone = "America/New_York";
const first = "2027-01-11T14:21:00.000Z";
const delayed = "+12175550101";
const same = "+12175550103";
const now = (day: number, time = "20:15") => new Date("2027-01-" + day + "T" + time + ":00Z");

async function scheduled(phone: string, result = "voicemail_left", sent = first): Promise<unknown[]> {
  const { buildVoiceLeadRowWrites } = await import("../src/lib/updateVoiceLeadRow");
  const row = Array(45).fill("");
  Object.assign(row, { 0: "Test", 1: "Agent", 2: phone, 4: "123 Test St", 6: "NJ", 8: "x",
    23: "2027-01-08T21:00:00Z", 32: sent, 41: formatVoiceAttemptIdentity(513, phone, 1, new Date(sent)) });
  for (const w of buildVoiceLeadRowWrites(row, { callAttemptNumber: 1, callResult: result }, new Date(sent))) {
    row[w.columnNumber-1] = w.value;
  }
  return row;
}

test("same morning slot has independent assignments stable across normalized phones", () => {
  for (const [phone, arm] of [[same,"same_afternoon"], [delayed,"next_afternoon"]]) {
    assert.equal(getVoiceBotFirstAttemptWindowName(phone), "reach_morning_v1");
    const assignment = getVoiceRetryTrial(new Date(first), zone, phone, "voicemail_left");
    assert.equal(assignment?.arm, arm);
    assert.deepEqual(assignment, getVoiceRetryTrial(new Date(first), zone, phone.slice(-10), "voicemail_reached"));
    assert.equal(assignment?.arm, getVoiceRetryTrial(now(14,"14:16"), zone, phone, "no_answer_first_attempt")?.arm);
  }
});

test("strict first-call cohort, fixed boundaries and correct next weekday across DST", () => {
  const group = (d: string, z = zone) => getVoiceRetryTrial(new Date(d), z, delayed, "no_answer_first_attempt");
  for (const stamp of ["2027-01-08T14:30Z", "2027-01-11T14:14Z", "2027-01-11T14:45Z", "2027-01-11T20:30Z",
      "2027-01-16T14:15Z", "2027-05-11T13:15Z"]) assert.equal(group(stamp), undefined, stamp);
  assert.equal(group("2027-01-11T14:15Z")?.dueAt, "2027-01-12T20:00:00.000Z");
  assert.equal(group("2027-03-12T17:30Z", "America/Los_Angeles")?.dueAt, "2027-03-15T22:00:00.000Z");
  assert.equal(group("2027-05-10T13:44Z")?.dueAt, "2027-05-11T19:00:00.000Z");
  for (const result of ["agent_not_available", "human_answered_no_response_first_attempt", "call_start_failed",
    "call_start_receipt_missing", "call_failed_before_completion_retryable", "information_requested", "do_not_call"]) {
    assert.equal(getVoiceRetryTrial(new Date(first), zone, delayed, result), undefined, result);
  }
  for (const phone of ["", "invalid", "+442012345678"]) {
    assert.equal(getVoiceRetryTrial(new Date(first), zone, phone, "voicemail_left"), undefined);
  }
});

test("only one assigned afternoon can dispatch, with normal final-minute headroom and phone deduplication", async () => {
  const q = await import("../src/lib/voiceQueue");
  for (const [phone, day, arm] of [[same,11,"same_afternoon"], [delayed,12,"next_afternoon"]] as const) {
    for (const result of ["voicemail_left", "voicemail_reached", "no_answer_first_attempt"]) {
      const row = await scheduled(phone, result);
      assert.equal(row[31], now(day, "20:00").toISOString());
      const pick = (date: Date) => q.getVoiceBotCallCandidateFromRowValues(513, row, date);
      for (const d of [11,12,13]) {
        assert.equal(pick(now(d, "14:30")), undefined);
        if (d !== day) assert.equal(pick(now(d)), undefined);
      }
      const call = pick(now(day))!;
      assert.equal(call.callAttemptNumber, 2);
      assert.equal(call.retryTrial?.arm, arm);
      assert.equal(call.dueAt.toISOString(), row[31]);
      assert(!q.hasVoiceQueueDispatchHeadroom(call, now(day, "20:44")));
      assert.equal(q.getVoiceBotCallCandidatesFromRows([{rowNumber:513,values:row},{rowNumber:514,values:[...row]}], now(day), 10).length, 0);
      row[39] = now(day).toISOString();
      assert.equal(pick(now(day, "20:30")), undefined);
    }
  }
});

test("changed schedules, terminal status, cancellations and ownership holds remain protected", async () => {
  const q = await import("../src/lib/voiceQueue");
  const row = await scheduled(delayed);
  const cancellation = formatVoiceAutomatedCallCancellation({
    rowNumber:513, phone:delayed, approvedAt:first, reason:"No further automated calls",
  });
  for (const [column, value] of [[31, now(11).toISOString()], [31, now(13).toISOString()], [31,""], [29,""], [29,"queued"], [29,"no"],
    [35,"yes"], [36,"yes"], [37,"yes"], [38,"Tomorrow"], [16,"yes"], [19,"TRUE"], [9,"Email only"], [10,"N"],
    [10,"R"], [10,"G"], [10,"Y"], [39,"bad timestamp"], [40,"no_response_second_attempt"], [2,same],
    [41,row[41] + "\n" + cancellation], [41,""]] as const) {
    const changed = [...row]; changed[column] = value;
    assert.equal(q.getVoiceBotCallCandidateFromRowValues(513, changed, now(12)), undefined, String(column));
  }
});

test("missed trial windows never become morning replacements and WF-N keeps its two-day evidence gate", async () => {
  const q = await import("../src/lib/voiceQueue");
  const { getVoiceOverdueFallbackPlan, hasAcceptedVoiceFallbackEvidence } = await import("../src/lib/voiceOverdueFallback");
  for (const [phone, day] of [[same,11],[delayed,12]] as const) {
    const row = await scheduled(phone);
    assert.equal(q.getScheduledVoiceNoStartRecoveryPlan(513, row, now(day+1,"14:20")), undefined);
    assert.equal(q.getVoiceBotCallCandidateFromRowValues(513, row, now(day+1)), undefined);
    assert.equal(getVoiceOverdueFallbackPlan(513,row,now(day+2,"20:44")), undefined);
    const plan = getVoiceOverdueFallbackPlan(513,row,now(day+2,"20:45"))!;
    assert.equal(plan.scheduledFor.toISOString(), row[31]);
    assert.equal(plan.callAttemptNumber, 2);
    assert(hasAcceptedVoiceFallbackEvidence(plan,{since: plan.evidenceSince, verifiedAt: now(day+2,"20:45"),
      calls:[{accepted:true, attempt:2, phone, conversationId:"test", startedAt:now(day).getTime()/1000}]}));
  }
});

test("afternoon first calls and technical recovery remain outside the trial", async () => {
  const q = await import("../src/lib/voiceQueue");
  const row = await scheduled(delayed, "voicemail_left", now(11).toISOString());
  assert.equal(row[31], now(12,"14:15").toISOString());
  assert.equal(q.getVoiceBotCallCandidateFromRowValues(513,row,now(12,"14:25"))?.callAttemptNumber, 2);
  const recovery = await scheduled(same, "call_start_failed");
  assert.equal(recovery[31], now(12,"20:00").toISOString());
  assert.equal(q.getVoiceBotCallCandidateFromRowValues(513,recovery,now(12))?.retryTrial, undefined);
});

test("offline scorecard reports missing receipts, out-of-window calls, duplicates and held records separately", async () => {
  const { voiceRetryScorecard } = await import("../src/lib/voiceRetryScorecard");
  const record = (phone: string, attempt: number) => "\n--- CODEX_VOICE_CALL_METRICS_V1 ---\n" + JSON.stringify({
    schema:"voice_call_metrics_v1", providerIdentity:{source:"final_conversation_receipt"},
    call:{requestedPhone:phone,dialedPhone:phone,conversationId:"synthetic" + attempt,status:"done",callAttemptNumber:attempt},
    metrics:{durationSecs:30},
  });
  const a = await scheduled(same), b = await scheduled(delayed);
  const summarize = (values: unknown[][], through="2027-01-19T00:00:00Z") => voiceRetryScorecard({complete:true,through,values});
  assert.equal(summarize([a]).excluded.incompleteFirstProof,1);
  a[41] += record(same,1); b[41] += record(delayed,1);
  assert.equal(summarize([a,a]).excluded.ambiguousPhone,2);
  assert.equal(summarize([b],"2027-01-12T19:00Z").arms.next_afternoon.immature,1);
  assert.equal(summarize([b]).arms.next_afternoon.noSecondStart,1);
  b[39] = now(12).toISOString(); b[40]="no_response_second_attempt"; b[10]="N";
  assert.equal(summarize([b]).arms.next_afternoon.secondNeedsProof,1);
  b[41] += record(delayed,2);
  const result = summarize([a,b]);
  assert.equal(result.arms.next_afternoon.secondWithReceipt,1);
  assert.equal(result.arms.next_afternoon.finalNMarker,1);
  assert.equal(result.arms.next_afternoon.outsideAssignedWindow,0);
  assert.equal(result.arms.same_afternoon.noSecondStart,1);
  assert(!JSON.stringify(result).includes(delayed));
  b[39] = now(11).toISOString();
  assert.equal(summarize([b]).arms.next_afternoon.outsideAssignedWindow,1);
  assert.throws(() => voiceRetryScorecard({complete:false,through:first,values:[a]}));
});
