import assert from "node:assert/strict";
import test from "node:test";
import {
  SCREENED_HANDOFF_CELL, handleScreenedHandoff, parseScreenedHandoffDestination, prepareScreenedHandoff,
  screenedHandoffIngressKey, type ScreenedHandoffLease, type ScreenedHandoffSettings,
} from "../src/lib/screenedLiveHandoff";

const config: ScreenedHandoffSettings = {
  baseUrl: "https://voice.example.com", sipHost: "screened-test.sip.telnyx.com",
  applicationId: "123456789012345", callerId: "+12025550110", secret: "synthetic-screened-handoff-secret",
};
const clock = 1_800_000_000_000;
const lead = { conversationId: "conv_onlysynthetic", rowNumber: 42, attempt: 1 as const,
  phone: "+12025550190", agentName: "Casey & Taylor", listingAddress: "123 Synthetic Street" };
const parent = { AccountSid: "account-synthetic", CallSid: "parent-synthetic", ConnectionId: config.applicationId };
const child = { ...parent, CallSid: "cell-leg-synthetic", ParentCallSid: parent.CallSid, To: SCREENED_HANDOFF_CELL };
const queryOf = (xml: string, route: string) => {
  const url = xml.match(new RegExp(`https://voice\\.example\\.com/live-handoffs/${route}\\?[^"]+`))?.[0];
  assert.ok(url, `Missing ${route} link`);
  return Object.fromEntries(new URL(url.replace(/&amp;/g, "&")).searchParams);
};

function setup() {
  const state = new Map<string, ScreenedHandoffLease>();
  const store = { read: async (key: string) => state.get(key) ?? null,
    write: async (key: string, val: ScreenedHandoffLease) => { state.set(key, { ...val }); } };
  const prep = async () => {
    const uri = await prepareScreenedHandoff(config, store, lead, clock);
    assert.ok(uri);
    return uri;
  };
  const webhook = (stage: string, query: Record<string, string>, form: Record<string, string>, yes = true, now = clock + 1000) =>
    handleScreenedHandoff(config, store, stage, query, form, async () => yes, now);
  const ingress = { key: screenedHandoffIngressKey(config.secret, config.sipHost) };
  return { state, store, prep, webhook, ingress };
}

test("one screened cell leg gets private context and press 1 connects that same leg", async () => {
  const { prep, webhook, ingress, state, store } = setup();
  const uri = await prep();
  assert.equal(await prepareScreenedHandoff(config, store, lead, clock), null);
  const [a, b] = await Promise.all([webhook("incoming", ingress, { ...parent, ToSipUri: uri }),
    webhook("incoming", ingress, { ...parent, ToSipUri: uri })]);
  const dispatches = [a, b].filter(xml => xml.includes("<Dial "));
  assert.equal(dispatches.length, 1);
  const dial = dispatches[0];
  assert.match(dial, new RegExp(`>${SCREENED_HANDOFF_CELL.replace("+", "\\+")}</Number>`));
  assert.match(dial, /record="do-not-record"/);
  assert.doesNotMatch(dial, /Casey|Synthetic Street|<Say>/);
  const screen = await webhook("screen", queryOf(dial, "screen"), child);
  assert.match(screen, /Casey &amp; Taylor.*123 Synthetic Street.*Press 1 to accept/);
  const accept = queryOf(screen, "accept");
  assert.match(await webhook("accept", accept, { ...child, Digits: "2" }), /<Hangup\/>/);
  assert.match(await webhook("accept", accept, { ...child, Digits: "1", CallSid: "other-cell-leg" }), /<Hangup\/>/);
  assert.match(await webhook("accept", accept, { ...child, Digits: "1" }), /<Response><\/Response>/);
  assert.match(await webhook("accept", accept, { ...child, Digits: "1" }), /<Response><\/Response>/);
  assert.equal([...state.values()][0].phase, "accepted");
  assert.match(await webhook("result", queryOf(dial, "result"), parent), /<Hangup\/>/);
  assert.equal([...state.values()][0].phase, "closed");
  assert.match(await webhook("incoming", ingress, { ...parent, ToSipUri: uri }), /<Hangup\/>/);
});

test("wrong ingress, wrong connection, expired leases and changed preferences do not dial a cell", async () => {
  const { prep, webhook, ingress } = setup();
  const uri = await prep();
  assert.doesNotMatch(await webhook("incoming", { key: "invalid" }, { ...parent, To: uri }), /<Dial /);
  assert.doesNotMatch(await webhook("incoming", ingress, { ...parent, To: uri, ConnectionId: "other-app" }), /<Dial /);
  assert.doesNotMatch(await webhook("incoming", ingress, { ...parent, To: uri }, true, clock + 55_000), /<Dial /);
  assert.doesNotMatch(await webhook("incoming", ingress, { ...parent, To: uri }, false), /<Dial /);
  assert.doesNotMatch(await webhook("incoming", ingress, { ...parent, To: uri }), /<Dial /);
  assert.equal(parseScreenedHandoffDestination(uri.replace(config.sipHost, "elsewhere.invalid"), config.sipHost), null);
});

test("a caller hangup or new protected preference invalidates a pending screen with no second dial", async () => {
  for (const cause of ["caller-ended", "preference"]) {
    const { prep, webhook, ingress } = setup();
    const dial = await webhook("incoming", ingress, { ...parent, To: await prep() });
    const screen = await webhook("screen", queryOf(dial, "screen"), child);
    if (cause === "caller-ended") {
      assert.match(await webhook("result", queryOf(dial, "result"), parent), /not available/);
    }
    const declined = await webhook("accept", queryOf(screen, "accept"), { ...child, Digits: "1" }, cause !== "preference");
    assert.match(declined, /<Hangup\/>/);
    assert.doesNotMatch(declined, /<Dial /);
  }
});

test("routing requires current live transfer consent, not a recording, callback, or stale yes", async () => {
  Object.assign(process.env, { BASE_URL: "https://voice.example.com", TELNYX_API_KEY: "synthetic",
    TELNYX_CALLER_ID: "+12025550110", TELNYX_CONNECTION_ID: "synthetic", TELNYX_OUTBOUND_VOICE_PROFILE_ID: "synthetic",
    TEST_DESTINATION_NUMBER: "+12025550111" });
  const { hasScreenedHandoffConsent } = await import("../src/routes/screenedLiveHandoff");
  const offer = { role: "agent", message: "Would you like me to see if Yoni, our short-sale specialist, can join this call now?" };
  const yes = { role: "user", message: "Yes, please do." };
  const history = (...entries: unknown[]) => JSON.stringify({ "x-elevenlabs-history": true, entries });
  const acceptedOffer = { role: "user", message: "Yes." };
  assert.equal(hasScreenedHandoffConsent(history(offer, acceptedOffer)), true);
  assert.equal(hasScreenedHandoffConsent(history({ role: "agent", message: "Is this your listing?" }, yes)), false);
  for (const message of ["Can you call me back?", "Wait, what's the fee?", "Never mind.", "Take me off your call list."]) {
    assert.equal(hasScreenedHandoffConsent(history(offer, acceptedOffer, { role: "user", message })), false);
  }
  assert.equal(hasScreenedHandoffConsent(history({ role: "user", message: "You've reached Casey. Please leave a message." })), false);
});
