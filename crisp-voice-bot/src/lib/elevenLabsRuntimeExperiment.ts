export const ELEVENLABS_TURN_MODEL = "turn_v3";
export const ELEVENLABS_TTS_CONTROL_MODEL = "eleven_flash_v2";
export const ELEVENLABS_TTS_TEST_MODEL = "eleven_v4_turbo";
export const ELEVENLABS_TTS_EXPERIMENT_BRANCH_NAME = "crisp-v4-turbo-turn-v3-20260928";
export const ELEVENLABS_TTS_EXPERIMENT_STARTED_AT = "2026-09-28T22:30:50.974Z";
export const ELEVENLABS_TTS_CONTROL_BRANCH_ID = "agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks";
export const ELEVENLABS_TTS_TEST_BRANCH_ID = "agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv";
export const ELEVENLABS_TTS_COMPARISON_ENDED_AT = "2026-11-25T17:40:58.101Z";
export const ELEVENLABS_V4_PRODUCTION = Object.freeze({
  mode: "v4_production",
  startedAt: "2026-11-25T17:40:58.963Z",
  branchId: ELEVENLABS_TTS_TEST_BRANCH_ID,
  versionId: "agtvrsn_0801mb7fmesne0qv4a4dm7k20c10",
  releaseId: "maya_v4_production_20261231_r47",
  releaseStartedAt: "2027-01-01T02:00:36.923Z",
  ttsModel: ELEVENLABS_TTS_TEST_MODEL,
  trafficPercent: 100,
  selectionReason: "Owner-selected production model; not a statistically established A/B winner",
});

export const ELEVENLABS_V4_PRODUCTION_RELEASES = Object.freeze([
  { releaseId: "maya_v4_production_20261125_r28", releaseStartedAt: ELEVENLABS_V4_PRODUCTION.startedAt,
    releaseEndedAt: "2026-11-26T13:34:56.850Z", versionId: "agtvrsn_1301m89e87r0expr4tenxnxjqngj" },
  { releaseId: "maya_v4_production_20261126_r29", releaseStartedAt: "2026-11-26T13:34:56.850Z",
    releaseEndedAt: "2026-11-27T18:20:45.246Z", versionId: "agtvrsn_1001m8c11yw2e1nbvnew4v7qvtqq" },
  { releaseId: "maya_v4_production_20261127_r30", releaseStartedAt: "2026-11-27T18:20:45.246Z",
    releaseEndedAt: "2026-11-29T14:29:29.708Z", versionId: "agtvrsn_6701m8f3t0dwffv95mh3hxvv474d" },
  { releaseId: "maya_v4_production_20261129_r31", releaseStartedAt: "2026-11-29T14:29:29.708Z",
    releaseEndedAt: "2026-12-01T03:40:21.467Z", versionId: "agtvrsn_7101m8kvc06neqh8xy7tgba3xmp6" },
  { releaseId: "maya_v4_production_20261130_r32", releaseStartedAt: "2026-12-01T03:40:21.467Z",
    releaseEndedAt: "2026-12-02T01:57:32.971Z", versionId: "agtvrsn_6001m8qv0tm6f4vtt359m8r7ds2q" },
  { releaseId: "maya_v4_production_20261201_r33", releaseStartedAt: "2026-12-02T01:57:32.971Z",
    releaseEndedAt: "2026-12-03T03:28:55.125Z", versionId: "agtvrsn_0101m8t7h9vdfp6r0cghb6ffx5h7" },
  { releaseId: "maya_v4_production_20261202_r34", releaseStartedAt: "2026-12-03T03:28:55.125Z",
    releaseEndedAt: "2026-12-04T14:01:31.139Z", versionId: "agtvrsn_3101m8wz5acreg5s8qeew1hed34b" },
  { releaseId: "maya_v4_production_20261204_r35", releaseStartedAt: "2026-12-04T14:01:31.139Z",
    releaseEndedAt: "2026-12-08T02:24:02.195Z", versionId: "agtvrsn_4001m90nr6xqfmnbqgf7m5akz87w" },
  { releaseId: "maya_v4_production_20261207_r36", releaseStartedAt: "2026-12-08T02:24:02.195Z",
    releaseEndedAt: "2026-12-09T03:06:10.826Z", versionId: "agtvrsn_2901m99qe3b8ehgs5rxppjray89e" },
  { releaseId: "maya_v4_production_20261208_r37", releaseStartedAt: "2026-12-09T03:06:10.826Z",
    releaseEndedAt: "2026-12-13T21:07:41.202Z", versionId: "agtvrsn_7901m9cc7zxtftprs4r7tcyb775j" },
  { releaseId: "maya_v4_production_20261213_r38", releaseStartedAt: "2026-12-13T21:07:41.202Z",
    releaseEndedAt: "2026-12-14T00:20:44.442Z", versionId: "agtvrsn_4001m9rkq5jcejvb542xvfd33d8e" },
  { releaseId: "maya_v4_production_20261213_r39", releaseStartedAt: "2026-12-14T00:20:44.442Z",
    releaseEndedAt: "2026-12-18T20:01:44.876Z", versionId: "agtvrsn_2701m9ryrmpbfnesgmcj359vt3rz" },
  { releaseId: "maya_v4_production_20261218_r40", releaseStartedAt: "2026-12-18T20:01:44.876Z",
    releaseEndedAt: "2026-12-19T02:22:42.099Z", versionId: "agtvrsn_3801ma5by0zdf7bbqbt1bz1bevzm" },
  { releaseId: "maya_v4_production_20261218_r41", releaseStartedAt: "2026-12-19T02:22:42.099Z",
    releaseEndedAt: "2026-12-21T23:18:22.684Z", versionId: "agtvrsn_4601ma61qjmgeeyaec868k7f08qw" },
  { releaseId: "maya_v4_production_20261221_r42", releaseStartedAt: "2026-12-21T23:18:22.684Z",
    releaseEndedAt: "2026-12-28T16:16:50.000Z", versionId: "agtvrsn_6001madec80zenssjw88bjyqpnp3" },
  { releaseId: "maya_v4_production_20261228_r43", releaseStartedAt: "2026-12-28T16:16:50.000Z",
    releaseEndedAt: "2026-12-28T16:28:54.000Z", versionId: "agtvrsn_3501mayq1db6e46a2tpkswnyxdqd" },
  { releaseId: "maya_v4_production_20261228_r44", releaseStartedAt: "2026-12-28T16:28:54.000Z",
    releaseEndedAt: "2026-12-28T17:32:54.000Z", versionId: "agtvrsn_4301mayqqgsbfq2btd5spp344ran" },
  { releaseId: "maya_v4_production_20261228_r45", releaseStartedAt: "2026-12-28T17:32:54.000Z",
    releaseEndedAt: "2026-12-28T17:34:56.000Z", versionId: "agtvrsn_4701mayvcpjafzrsaj1nv1wcpk8x" },
  { releaseId: "maya_v4_production_20261228_r46", releaseStartedAt: "2026-12-28T17:34:56.000Z",
    releaseEndedAt: "2027-01-01T02:00:33.650Z", versionId: "agtvrsn_0601mayvgdt9ekps7bzjwqy0e2h8" },
  { releaseId: ELEVENLABS_V4_PRODUCTION.releaseId, releaseStartedAt: ELEVENLABS_V4_PRODUCTION.releaseStartedAt,
    releaseEndedAt: null, versionId: ELEVENLABS_V4_PRODUCTION.versionId },
]);

export const ELEVENLABS_UNIFORM_COMPARISON = Object.freeze({
  cohort: "maya_uniform_lead_conversion_20261125_r28",
  startedAt: "2026-11-25T13:27:50.274Z",
  endedAt: ELEVENLABS_TTS_COMPARISON_ENDED_AT,
  controlVersionId: "agtvrsn_5901m89e84k7f28rmq7bqzwshx2q",
  testVersionId: "agtvrsn_1301m89e87r0expr4tenxnxjqngj",
  sharedConfigSha256: "589bcded16b57433a442cd0ab5caaeda0e7786c00f7288cbe7b774295d9d301c",
  workflowSha256: "7267d6f9a5cb7321486d349f81ee5040dbb409d59baa5832076d1b2ce0b12a74",
  waitingAudio: { sound: "elevator1", availabilityToolId: "tool_4101m64g0xqteevsgfwtpgxv4he6",
    availabilityToolHash: "6eb7797a911ea9dc3b2feb834932fa63f38f7121858f22476eb54a245f7fae63" },
  minimumTrueLiveConversationsPerArm: 15,
  dedicatedReviewGenuineCalls: 100,
  primaryOutcome: "Verified positive handoffs per genuine call; require caller consent and completion evidence",
  analysisRule: "Require a matching final receipt, exact branch/version below, start at or after this boundary, positive duration and non-test call. Older calls are historical only. Stratify scheduledWindow, listing-local time and lead quality. No winner until each arm has 15 verified true live-agent conversations; prefer the dedicated 100-genuine-call review. Missing identity/start evidence is unknown, never inferred from current settings. A TTS difference does not prove a turn-model effect.",
});

type FinalReceiptInput = { finalReceiptMatched: boolean; testMode: boolean; durationSecs: number | null;
  startTimeUnixSecs: unknown; branchId: unknown; versionId: unknown };

export function uniformComparisonArm(input: FinalReceiptInput): "flash_v2_control" | "v4_turbo_test" | null {
  if (!input.finalReceiptMatched || input.testMode || input.durationSecs === null || input.durationSecs <= 0
    || typeof input.startTimeUnixSecs !== "number" || !Number.isFinite(input.startTimeUnixSecs)
    || input.startTimeUnixSecs < Math.ceil(Date.parse(ELEVENLABS_UNIFORM_COMPARISON.startedAt) / 1000)
    || input.startTimeUnixSecs >= Math.floor(Date.parse(ELEVENLABS_TTS_COMPARISON_ENDED_AT) / 1000)) return null;
  if (input.branchId === ELEVENLABS_TTS_CONTROL_BRANCH_ID && input.versionId === ELEVENLABS_UNIFORM_COMPARISON.controlVersionId) return "flash_v2_control";
  if (input.branchId === ELEVENLABS_TTS_TEST_BRANCH_ID && input.versionId === ELEVENLABS_UNIFORM_COMPARISON.testVersionId) return "v4_turbo_test";
  return null;
}

export function v4ProductionReceiptRelease(input: FinalReceiptInput) {
  if (!input.finalReceiptMatched || input.testMode || typeof input.durationSecs !== "number" ||
    !Number.isFinite(input.durationSecs) || input.durationSecs <= 0 ||
    typeof input.startTimeUnixSecs !== "number" || !Number.isFinite(input.startTimeUnixSecs) ||
    input.branchId !== ELEVENLABS_V4_PRODUCTION.branchId) return null;
  const start = input.startTimeUnixSecs;
  return ELEVENLABS_V4_PRODUCTION_RELEASES.find(release => input.versionId === release.versionId &&
    // Provider times are second-precision. Exclude the transition second on both sides.
    start > Math.floor(Date.parse(release.releaseStartedAt) / 1000) &&
    (release.releaseEndedAt === null || start < Math.floor(Date.parse(release.releaseEndedAt) / 1000))) ?? null;
}

export function v4ProductionReceiptMatched(input: FinalReceiptInput): boolean {
  return v4ProductionReceiptRelease(input) !== null;
}

export function getElevenLabsRuntimeExperimentStatus() {
  return {
    enabled: false,
    mode: "v4_production",
    startedAt: ELEVENLABS_TTS_EXPERIMENT_STARTED_AT,
    endedAt: ELEVENLABS_TTS_COMPARISON_ENDED_AT,
    production: ELEVENLABS_V4_PRODUCTION,
    productionReleases: ELEVENLABS_V4_PRODUCTION_RELEASES,
    uniformComparison: ELEVENLABS_UNIFORM_COMPARISON,
    selectionRule: "Owner-approved ElevenLabs native allocation: v4 Turbo 100%, Flash v2 0%",
    commonSettings: {
      publicAssistantName: "Maya",
      voiceName: "Eryn",
      turnModel: ELEVENLABS_TURN_MODEL,
    },
    arms: [
      {
        key: "flash_v2_control",
        branchId: ELEVENLABS_TTS_CONTROL_BRANCH_ID,
        ttsModel: ELEVENLABS_TTS_CONTROL_MODEL,
        trafficPercent: 0,
      },
      {
        key: "v4_turbo_test",
        branchId: ELEVENLABS_TTS_TEST_BRANCH_ID,
        ttsModel: ELEVENLABS_TTS_TEST_MODEL,
        trafficPercent: 100,
      },
    ],
  };
}

export type ElevenLabsRuntimeConfig = {
  turn?: Record<string, unknown>;
  tts?: Record<string, unknown>;
  [key: string]: unknown;
};

export function buildTurnV3Patch(conversationConfig: ElevenLabsRuntimeConfig) {
  return {
    conversation_config: {
      turn: {
        ...(conversationConfig.turn ?? {}),
        turn_model: ELEVENLABS_TURN_MODEL,
      },
    },
  };
}

export function buildV4TurboBranchOverrides(conversationConfig: ElevenLabsRuntimeConfig) {
  const tts: Record<string, unknown> = {
    ...(conversationConfig.tts ?? {}),
    model_id: ELEVENLABS_TTS_TEST_MODEL,
  };

  return {
    conversation_config: {
      turn: {
        ...(conversationConfig.turn ?? {}),
        turn_model: ELEVENLABS_TURN_MODEL,
      },
      tts,
    },
  };
}

export function expectedRuntimeConfig(
  conversationConfig: ElevenLabsRuntimeConfig,
  modelId: string,
): ElevenLabsRuntimeConfig {
  const expected = structuredClone(conversationConfig);
  expected.turn = {
    ...(expected.turn ?? {}),
    turn_model: ELEVENLABS_TURN_MODEL,
  };
  expected.tts = {
    ...(expected.tts ?? {}),
    model_id: modelId,
  };

  return expected;
}
