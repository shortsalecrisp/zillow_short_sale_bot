import assert from "node:assert/strict";
import test from "node:test";
import {
  claimProviderCircuitAlertAttempt,
  getProviderCircuitStatus,
  initialProviderCircuitState,
  markProviderCircuitAlertSent,
  recordElevenLabsLlmFailure,
  recordProviderQuotaFailure,
  recordTelnyxD17Failure,
  resetProviderCircuit,
  resetProviderCircuitForTests,
} from "../src/lib/providerCircuitBreaker";

test("an existing open provider hold and already-sent alert survive a deploy", () => {
  const hold = { signature: "elevenlabs_llm_failure", consecutiveFailures: 3,
    openedAt: "2026-12-22T21:01:00Z", alertSentAt: "2026-12-22T21:02:00Z" };
  assert.equal(initialProviderCircuitState(undefined).open, false);
  assert.deepEqual(initialProviderCircuitState("released"), initialProviderCircuitState(undefined));
  assert.throws(() => initialProviderCircuitState("release"));
  assert.deepEqual(initialProviderCircuitState(JSON.stringify(hold)), {
    ...hold, open: true, threshold: 1, windowMinutes: 0, evidence: [],
  });
  for (const invalid of ["", "null", JSON.stringify({ ...hold, signature: "unknown" }),
    JSON.stringify({ ...hold, alertSentAt: undefined })]) {
    assert.throws(() => initialProviderCircuitState(invalid));
  }
});

function failure(rowNumber: number, conversationId: string) {
  return {
    rowNumber,
    conversationId,
    callAttemptNumber: 1,
    reason: "SIP status: 403. Account is disabled. D17",
  };
}

test("two consecutive D17 failures within ten minutes open the provider circuit", () => {
  resetProviderCircuitForTests();
  const first = recordTelnyxD17Failure(failure(4593, "conv_one"), new Date("2026-07-24T12:00:00Z"));
  const second = recordTelnyxD17Failure(failure(4595, "conv_two"), new Date("2026-07-24T12:09:59Z"));

  assert.equal(first.status.open, false);
  assert.equal(second.justOpened, true);
  assert.equal(second.status.open, true);
  assert.equal(second.status.consecutiveFailures, 2);
  assert.deepEqual(second.status.evidence.map((item) => item.rowNumber), [4593, 4595]);
});

test("D17 failures outside the ten-minute window do not accumulate", () => {
  resetProviderCircuitForTests();
  recordTelnyxD17Failure(failure(4593, "conv_one"), new Date("2026-07-24T12:00:00Z"));
  const result = recordTelnyxD17Failure(failure(4595, "conv_two"), new Date("2026-07-24T12:10:01Z"));

  assert.equal(result.status.open, false);
  assert.equal(result.status.consecutiveFailures, 1);
});

test("alert is claimed once and confirmed restoration resets the circuit", () => {
  resetProviderCircuitForTests();
  recordTelnyxD17Failure(failure(4593, "conv_one"), new Date("2026-07-24T12:00:00Z"));
  recordTelnyxD17Failure(failure(4595, "conv_two"), new Date("2026-07-24T12:01:00Z"));

  assert.ok(claimProviderCircuitAlertAttempt(new Date("2026-07-24T12:01:01Z")));
  markProviderCircuitAlertSent(new Date("2026-07-24T12:01:02Z"));
  assert.equal(claimProviderCircuitAlertAttempt(new Date("2026-07-24T12:20:00Z")), undefined);

  const restored = resetProviderCircuit("Telnyx support confirmed restoration", new Date("2026-07-24T12:30:00Z"));
  assert.equal(restored.open, false);
  assert.equal(restored.consecutiveFailures, 0);
  assert.equal(getProviderCircuitStatus().resetReason, "Telnyx support confirmed restoration");
});

test("one provider quota failure opens the global circuit immediately", () => {
  resetProviderCircuitForTests();
  const result = recordProviderQuotaFailure(
    { ...failure(5001, "conv_quota"), reason: "ElevenLabs quota exceeded" },
    new Date("2026-08-03T12:00:00Z"),
  );

  assert.equal(result.justOpened, true);
  assert.equal(result.status.open, true);
  assert.equal(result.status.signature, "elevenlabs_quota_exceeded");
  assert.equal(result.status.threshold, 1);
});

test("one ElevenLabs LLM cascade failure opens its own circuit signature", () => {
  resetProviderCircuitForTests();
  const result = recordElevenLabsLlmFailure(
    { ...failure(5589, "conv_llm"), reason: "LLM Cascade Error:" },
    new Date("2026-09-03T13:16:01Z"),
  );

  assert.equal(result.justOpened, true);
  assert.equal(result.status.open, true);
  assert.equal(result.status.signature, "elevenlabs_llm_failure");
  assert.equal(result.status.threshold, 1);
  assert.deepEqual(result.status.evidence.map((item) => item.rowNumber), [5589]);
});

test("reprocessing an LLM failure preserves the original alert and evidence", () => {
  resetProviderCircuitForTests();
  const evidence = failure(7682, "conv_original");
  const opened = new Date("2026-12-22T21:02:49Z");
  recordElevenLabsLlmFailure(evidence, opened);
  assert.ok(claimProviderCircuitAlertAttempt(opened));
  markProviderCircuitAlertSent(opened);

  const repeated = recordElevenLabsLlmFailure(evidence, new Date("2026-12-22T21:04:00Z"));
  assert.equal(repeated.justOpened, false);
  assert.equal(repeated.status.consecutiveFailures, 1);
  assert.equal(repeated.status.evidence.length, 1);
  assert.equal(repeated.status.alertSentAt, opened.toISOString());
  assert.equal(claimProviderCircuitAlertAttempt(new Date("2026-12-22T21:14:00Z")), undefined);

  const distinct = recordElevenLabsLlmFailure(failure(7683, "conv_distinct"), new Date("2026-12-22T21:15:00Z"));
  assert.equal(distinct.status.consecutiveFailures, 2);
});
