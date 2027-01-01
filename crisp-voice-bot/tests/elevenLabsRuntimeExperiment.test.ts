import assert from "node:assert/strict";
import test from "node:test";
import {
  buildTurnV3Patch,
  buildV4TurboBranchOverrides,
  ELEVENLABS_TTS_TEST_MODEL,
  ELEVENLABS_TURN_MODEL,
  expectedRuntimeConfig,
  getElevenLabsRuntimeExperimentStatus,
  ELEVENLABS_TTS_COMPARISON_ENDED_AT,
  ELEVENLABS_V4_PRODUCTION,
  ELEVENLABS_V4_PRODUCTION_RELEASES,
  ELEVENLABS_UNIFORM_COMPARISON,
  uniformComparisonArm,
  v4ProductionReceiptMatched,
  v4ProductionReceiptRelease,
} from "../src/lib/elevenLabsRuntimeExperiment";

function baseline() {
  return {
    turn: {
      turn_timeout: 1.5,
      initial_wait_time: 1.6,
      turn_model: "turn_v2",
      retranscribe_on_turn_timeout: true,
    },
    tts: {
      model_id: "eleven_flash_v2",
      voice_id: "eryn-voice-id",
      stability: 0.55,
      similarity_boost: 0.8,
      speed: 0.95,
    },
    agent: { prompt: { prompt: "unchanged" } },
  };
}

test("turn patch preserves all existing turn settings and changes only the turn model", () => {
  const current = baseline();
  const before = structuredClone(current);
  assert.deepEqual(buildTurnV3Patch(current), {
    conversation_config: {
      turn: { ...current.turn, turn_model: ELEVENLABS_TURN_MODEL },
    },
  });
  assert.deepEqual(current, before);
});

test("v4 branch keeps Maya voice settings and adopts turn_v3", () => {
  const current = baseline();
  const overrides = buildV4TurboBranchOverrides(current);
  assert.equal(overrides.conversation_config.turn.turn_model, "turn_v3");
  assert.equal(overrides.conversation_config.tts.model_id, ELEVENLABS_TTS_TEST_MODEL);
  assert.equal(overrides.conversation_config.tts.voice_id, "eryn-voice-id");
  assert.equal(overrides.conversation_config.tts.stability, 0.55);
  assert.equal(overrides.conversation_config.tts.similarity_boost, 0.8);
  assert.equal(overrides.conversation_config.tts.speed, 0.95);
  assert.equal(current.tts.speed, 0.95);
});

test("expected branch configs preserve unrelated agent settings", () => {
  const current = baseline();
  const expected = expectedRuntimeConfig(current, ELEVENLABS_TTS_TEST_MODEL);
  assert.deepEqual(expected.agent, current.agent);
  assert.equal(expected.turn?.turn_model, "turn_v3");
  assert.equal(expected.tts?.model_id, ELEVENLABS_TTS_TEST_MODEL);
  assert.equal(expected.tts?.speed, 0.95);
});

test("runtime declares owner-selected v4-only production and closes the historical experiment", () => {
  const status = getElevenLabsRuntimeExperimentStatus();
  assert.equal(status.enabled, false);
  assert.equal(status.mode, "v4_production");
  assert.equal(status.commonSettings.publicAssistantName, "Maya");
  assert.equal(status.commonSettings.voiceName, "Eryn");
  assert.equal(status.commonSettings.turnModel, "turn_v3");
  assert.deepEqual(status.arms.map((arm) => arm.trafficPercent), [0, 100]);
  assert.deepEqual(status.arms.map((arm) => arm.ttsModel), ["eleven_flash_v2", "eleven_v4_turbo"]);
});

test("new production calls and the ambiguous cutover second never enter the historical comparison", () => {
  const input = { finalReceiptMatched: true, testMode: false, durationSecs: 20,
    startTimeUnixSecs: Math.ceil(Date.parse(ELEVENLABS_UNIFORM_COMPARISON.startedAt) / 1000),
    branchId: ELEVENLABS_V4_PRODUCTION.branchId, versionId: ELEVENLABS_UNIFORM_COMPARISON.testVersionId };
  assert.equal(uniformComparisonArm(input), "v4_turbo_test");
  assert.equal(v4ProductionReceiptMatched(input), false);
  input.startTimeUnixSecs = Math.floor(Date.parse(ELEVENLABS_TTS_COMPARISON_ENDED_AT) / 1000);
  assert.equal(uniformComparisonArm(input), null);
  assert.equal(v4ProductionReceiptMatched(input), false);
  input.startTimeUnixSecs = Math.ceil(Date.parse(ELEVENLABS_V4_PRODUCTION.startedAt) / 1000);
  assert.equal(uniformComparisonArm(input), null);
  assert.equal(v4ProductionReceiptMatched(input), true);
  for (const edit of [{ testMode: true }, { finalReceiptMatched: false }, { versionId: 'unknown' },
    { branchId: 'unknown' }, { durationSecs: 0 }, { durationSecs: Number.NaN }, { startTimeUnixSecs: null }]) {
    assert.equal(v4ProductionReceiptMatched({ ...input, ...edit }), false);
  }
});

test("production script repair preserves the adoption boundary and older receipt phase without admitting transition seconds", () => {
  const [old, current] = ELEVENLABS_V4_PRODUCTION_RELEASES;
  const input = { finalReceiptMatched: true, testMode: false, durationSecs: 20,
    branchId: ELEVENLABS_V4_PRODUCTION.branchId, versionId: old.versionId,
    startTimeUnixSecs: Math.ceil(Date.parse(old.releaseStartedAt) / 1000) };
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId, old.releaseId);
  assert.equal(ELEVENLABS_V4_PRODUCTION.startedAt, "2026-11-25T17:40:58.963Z");
  assert.equal(ELEVENLABS_UNIFORM_COMPARISON.testVersionId, old.versionId);
  input.startTimeUnixSecs = Math.floor(Date.parse(current.releaseStartedAt) / 1000);
  assert.equal(v4ProductionReceiptRelease(input), null);
  input.versionId = current.versionId;
  assert.equal(v4ProductionReceiptRelease(input), null);
  input.startTimeUnixSecs = Math.ceil(Date.parse(current.releaseStartedAt) / 1000);
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId, current.releaseId);
  input.versionId = old.versionId;
  assert.equal(v4ProductionReceiptRelease(input), null);
});

test("r30 keeps r29 receipts and excludes the second of its verified boundary", () => {
  const [, previous, current] = ELEVENLABS_V4_PRODUCTION_RELEASES;
  const input = {finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId,
    versionId:previous.versionId,startTimeUnixSecs:Math.floor(Date.parse(current.releaseStartedAt)/1000)-1};
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId, previous.releaseId);
  input.startTimeUnixSecs = Math.floor(Date.parse(current.releaseStartedAt)/1000);
  assert.equal(v4ProductionReceiptRelease(input), null);
  input.versionId = current.versionId;
  assert.equal(v4ProductionReceiptRelease(input), null);
  input.startTimeUnixSecs += 1;
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId, current.releaseId);
});

test("r31 preserves all historical phases and excludes its boundary second", () => {
  const releases=ELEVENLABS_V4_PRODUCTION_RELEASES;
  assert.deepEqual(releases.slice(0, 4).map(r => r.releaseId), [
    'maya_v4_production_20261125_r28', 'maya_v4_production_20261126_r29',
    'maya_v4_production_20261127_r30', 'maya_v4_production_20261129_r31',
  ]);
  assert.equal(releases[1].releaseEndedAt,'2026-11-27T18:20:45.246Z');
  assert.equal(releases[2].releaseStartedAt,'2026-11-27T18:20:45.246Z');
  const previous=releases[2],current=releases[3];
  const input={finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId,
    versionId:previous.versionId,startTimeUnixSecs:Math.floor(Date.parse(current.releaseStartedAt)/1000)-1};
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId,previous.releaseId);
  input.startTimeUnixSecs+=1;assert.equal(v4ProductionReceiptRelease(input),null);
  input.versionId=current.versionId;assert.equal(v4ProductionReceiptRelease(input),null);
  input.startTimeUnixSecs+=1;assert.equal(v4ProductionReceiptRelease(input)?.releaseId,current.releaseId);
  assert.equal(uniformComparisonArm(input),null);
});

test("r32 preserves r31 and rejects both versions throughout the transition second", () => {
  const releases=ELEVENLABS_V4_PRODUCTION_RELEASES,previous=releases[3],current=releases[4];
  assert.equal(previous.releaseStartedAt,'2026-11-29T14:29:29.708Z');
  assert.equal(previous.releaseEndedAt,current.releaseStartedAt);
  assert.equal(current.releaseId,'maya_v4_production_20261130_r32');
  const input={finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId,
    versionId:previous.versionId,startTimeUnixSecs:Math.floor(Date.parse(current.releaseStartedAt)/1000)-1};
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId,previous.releaseId);
  input.startTimeUnixSecs++;assert.equal(v4ProductionReceiptRelease(input),null);
  input.versionId=current.versionId;assert.equal(v4ProductionReceiptRelease(input),null);
  input.startTimeUnixSecs++;assert.equal(v4ProductionReceiptRelease(input)?.releaseId,current.releaseId);
  assert.equal(uniformComparisonArm(input),null);
});

test("r33 keeps historical r32 receipts separate and excludes its transition second", () => {
  const releases=ELEVENLABS_V4_PRODUCTION_RELEASES,previous=releases[4],current=releases[5];
  assert.equal(previous.releaseStartedAt,'2026-12-01T03:40:21.467Z');
  assert.equal(previous.releaseEndedAt,current.releaseStartedAt);
  assert.equal(current.releaseId,'maya_v4_production_20261201_r33');
  const input={finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId,
    versionId:previous.versionId,startTimeUnixSecs:Math.floor(Date.parse(current.releaseStartedAt)/1000)-1};
  assert.equal(v4ProductionReceiptRelease(input)?.releaseId,previous.releaseId);
  input.startTimeUnixSecs++;assert.equal(v4ProductionReceiptRelease(input),null);
  input.versionId=current.versionId;assert.equal(v4ProductionReceiptRelease(input),null);
  input.startTimeUnixSecs++;assert.equal(v4ProductionReceiptRelease(input)?.releaseId,current.releaseId);
  assert.equal(uniformComparisonArm(input),null);
});

test("r34 preserves the reconciled r33 interval and excludes its transition second",()=>{
 const releases=ELEVENLABS_V4_PRODUCTION_RELEASES,previous=releases[5],current=releases[6];
 assert.equal(previous.releaseStartedAt,'2026-12-02T01:57:32.971Z');assert.equal(previous.releaseEndedAt,current.releaseStartedAt);
 assert.equal(current.releaseId,'maya_v4_production_20261202_r34');
 const input={finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId,versionId:previous.versionId,startTimeUnixSecs:Math.floor(Date.parse(current.releaseStartedAt)/1000)-1};
 assert.equal(v4ProductionReceiptRelease(input)?.releaseId,previous.releaseId);input.startTimeUnixSecs++;assert.equal(v4ProductionReceiptRelease(input),null);
 input.versionId=current.versionId;assert.equal(v4ProductionReceiptRelease(input),null);input.startTimeUnixSecs++;assert.equal(v4ProductionReceiptRelease(input)?.releaseId,current.releaseId);assert.equal(uniformComparisonArm(input),null);
});

test("r35 keeps the r34 interval and rejects the mixed transition second",()=>{
 const [previous,current]=ELEVENLABS_V4_PRODUCTION_RELEASES.slice(6, 8);
 assert.equal(previous.releaseId,'maya_v4_production_20261202_r34');
 assert.equal(previous.releaseEndedAt,current.releaseStartedAt);
 assert.equal(current.releaseId,'maya_v4_production_20261204_r35');
 const input={finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId,
   versionId:previous.versionId,startTimeUnixSecs:Math.floor(Date.parse(current.releaseStartedAt)/1000)-1};
 assert.equal(v4ProductionReceiptRelease(input)?.releaseId,previous.releaseId);
 input.startTimeUnixSecs++; assert.equal(v4ProductionReceiptRelease(input),null);
 input.versionId=current.versionId; assert.equal(v4ProductionReceiptRelease(input),null);
 input.startTimeUnixSecs++; assert.equal(v4ProductionReceiptRelease(input)?.releaseId,current.releaseId);
});

test("r36 preserves r35 as a separate completed phase and requires exact final identity", () => {
  const [old, current] = ELEVENLABS_V4_PRODUCTION_RELEASES.slice(7, 9);
  assert.equal(old.releaseId, "maya_v4_production_20261204_r35");
  assert.equal(old.releaseEndedAt, current.releaseStartedAt);
  assert.equal(current.releaseId, "maya_v4_production_20261207_r36");
  const transition = Math.floor(Date.parse(current.releaseStartedAt) / 1000);
  const receipt = { finalReceiptMatched: true, testMode: false, durationSecs: 20, branchId: ELEVENLABS_V4_PRODUCTION.branchId,
    versionId: old.versionId, startTimeUnixSecs: transition - 1 };
  assert.equal(v4ProductionReceiptRelease(receipt)?.releaseId, old.releaseId);
  assert.equal(v4ProductionReceiptRelease({ ...receipt, startTimeUnixSecs: transition }), null);
  assert.equal(v4ProductionReceiptRelease({ ...receipt, versionId: current.versionId, startTimeUnixSecs: transition }), null);
  assert.equal(v4ProductionReceiptRelease({ ...receipt, versionId: current.versionId, startTimeUnixSecs: transition + 1 })?.releaseId, current.releaseId);
  assert.equal(v4ProductionReceiptRelease({ ...receipt, versionId: old.versionId, startTimeUnixSecs: transition + 1 }), null);
});

test("r37 keeps r36 receipts at their original release and excludes the mixed transition second", () => {
  const [old, current] = ELEVENLABS_V4_PRODUCTION_RELEASES.slice(8, 10);
  assert.equal(old.releaseId, "maya_v4_production_20261207_r36");
  assert.equal(old.releaseEndedAt, current.releaseStartedAt);
  assert.equal(current.releaseId, "maya_v4_production_20261208_r37");
  const second = Math.floor(Date.parse(current.releaseStartedAt) / 1000);
  const r = {finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId};
  for (const versionId of [old.versionId, current.versionId]) {
    assert.equal(v4ProductionReceiptRelease({...r,versionId,startTimeUnixSecs:second}),null);
  }
  assert.equal(v4ProductionReceiptRelease({...r,versionId:old.versionId,startTimeUnixSecs:second-1})?.releaseId,old.releaseId);
  assert.equal(v4ProductionReceiptRelease({...r,versionId:current.versionId,startTimeUnixSecs:second+1})?.releaseId,current.releaseId);
  assert.equal(v4ProductionReceiptRelease({...r,versionId:old.versionId,startTimeUnixSecs:second+1}),null);
});

test("r38 admits only the verified fee revision and preserves r37 receipts", () => {
  const [old, current] = ELEVENLABS_V4_PRODUCTION_RELEASES.slice(9, 11);
  assert.equal(old.releaseId, "maya_v4_production_20261208_r37");
  assert.equal(old.releaseEndedAt, current.releaseStartedAt);
  assert.equal(current.releaseId, "maya_v4_production_20261213_r38");
  const second = Math.floor(Date.parse(current.releaseStartedAt) / 1000);
  const receipt = {finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId};
  const at = (versionId: string, startTimeUnixSecs: number) => v4ProductionReceiptRelease({...receipt, versionId, startTimeUnixSecs});
  assert.equal(at(old.versionId, second-1)?.releaseId, old.releaseId);
  assert.equal(at(old.versionId, second), null);
  assert.equal(at(current.versionId, second-1), null);
  assert.equal(at(current.versionId, second+1)?.releaseId, current.releaseId);
  assert.equal(at(old.versionId, second+1), null);
});

test("r39 admits only the verified outreach revision and preserves r38 receipts", () => {
  const [old, current] = ELEVENLABS_V4_PRODUCTION_RELEASES.slice(10, 12);
  assert.equal(old.releaseId, "maya_v4_production_20261213_r38");
  assert.equal(old.releaseEndedAt, current.releaseStartedAt);
  assert.equal(current.releaseId, "maya_v4_production_20261213_r39");
  const second = Math.floor(Date.parse(current.releaseStartedAt) / 1000);
  const receipt = {finalReceiptMatched:true,testMode:false,durationSecs:20,branchId:ELEVENLABS_V4_PRODUCTION.branchId};
  const at = (versionId: string, startTimeUnixSecs: number) => v4ProductionReceiptRelease({...receipt, versionId, startTimeUnixSecs});
  assert.equal(at(old.versionId, second-1)?.releaseId, old.releaseId);
  assert.equal(at(old.versionId, second), null);
  assert.equal(at(current.versionId, second-1), null);
  assert.equal(at(current.versionId, second+1)?.releaseId, current.releaseId);
  assert.equal(at(old.versionId, second+1), null);
});

test("R47 attribution preserves earlier pins and excludes the active-branch cutover gap", () => {
  const [r40, r41, r42, r43, r44, r45, r46, r47] = ELEVENLABS_V4_PRODUCTION_RELEASES.slice(-8);
  const receipt = { finalReceiptMatched: true, testMode: false, durationSecs: 20, branchId: ELEVENLABS_V4_PRODUCTION.branchId };
  const at = (versionId: string, startTimeUnixSecs: number) => v4ProductionReceiptRelease({ ...receipt, versionId, startTimeUnixSecs });
  assert.match(r40.releaseId, /_r40$/);
  assert.match(r41.releaseId, /_r41$/);
  assert.match(r42.releaseId, /_r42$/);
  for (const [prior, next] of [[r40, r41], [r41, r42], [r42, r43], [r43, r44], [r44, r45], [r45, r46]]) {
    const second = Math.floor(Date.parse(next.releaseStartedAt) / 1000);
    assert.equal(prior.releaseEndedAt, next.releaseStartedAt);
    assert.equal(at(prior.versionId, second - 1)?.releaseId, prior.releaseId);
    assert.equal(at(prior.versionId, second), null);
    assert.equal(at(next.versionId, second), null);
    assert.equal(at(next.versionId, second + 1)?.releaseId, next.releaseId);
  }
  const endR46 = Math.floor(Date.parse(r46.releaseEndedAt!) / 1000);
  const startR47 = Math.floor(Date.parse(r47.releaseStartedAt) / 1000);
  assert.ok(startR47 > endR46);
  assert.equal(at(r46.versionId, endR46 - 1)?.releaseId, r46.releaseId);
  for (let second = endR46; second <= startR47; second += 1) {
    assert.equal(at(r46.versionId, second), null);
    assert.equal(at(r47.versionId, second), null);
  }
  assert.equal(at(r47.versionId, startR47 + 1)?.releaseId, r47.releaseId);
});
