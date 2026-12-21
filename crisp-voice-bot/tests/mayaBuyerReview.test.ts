import assert from "node:assert/strict";
import test, { before } from "node:test";
import type { CallMetadata } from "../src/types";

process.env.TELNYX_CALLER_ID ??= "+12025550100";
process.env.TELNYX_API_KEY ??= "offline";
process.env.TELNYX_CONNECTION_ID ??= "offline";
process.env.TELNYX_OUTBOUND_VOICE_PROFILE_ID ??= "offline";
process.env.TEST_DESTINATION_NUMBER ??= "+12025550101";
process.env.GOOGLE_APPS_SCRIPT_WEBHOOK_URL ??= "https://example.test/webhook";
type BuyerReview = typeof import("../src/lib/mayaBuyerReview");
let buyerReviewPreference: BuyerReview["buyerReviewPreference"];
let captureMayaBuyerReview: BuyerReview["captureMayaBuyerReview"];
let mayaBuyerReviewResponse: BuyerReview["mayaBuyerReviewResponse"];
let settleMayaBuyerReview: BuyerReview["settleMayaBuyerReview"];
before(async () => {
  ({ buyerReviewPreference, captureMayaBuyerReview, mayaBuyerReviewResponse, settleMayaBuyerReview } =
    await import("../src/lib/mayaBuyerReview"));
});

const user = (message: string) => ({ role: "user", message });
const agent = (message: string) => ({ role: "agent", message });
const listing = agent("Hi, this is Maya, the AI assistant at Crisp Short Sales. Are you the listing agent for 123 Example Way?");
const verified = [user("Record your name and reason for calling."), listing, user("Yes. This call will be recorded.")];
const request = user("Could you email me an offer?");
const askAddress = agent("What’s the best email address, or should we use the one on file?");
const onFile = [...verified, request, askAddress, user("On file.")];
const history = (entries: typeof verified) => JSON.stringify({ "x-elevenlabs-history": true, entries });
const metadata: CallMetadata = {
  rowNumber: 200, callAttemptNumber: 1, fullName: "Sample Agent", listingAddress: "123 Example Way, Example, ZZ 12345",
  requestedPhone: "+12025550123", dialedPhone: "+12025550123", testMode: false,
};
const identity = { conversationId: "conv_example", metadata };

test("the reviewed R41 offer sequence does not turn generic assent into an owner request", () => {
  assert.equal(buyerReviewPreference([...verified,
    agent("Would it help if we brought you a qualified buyer ready for a short sale?"), user("Yes."),
    agent("Is there anything we should know before we send a buyer’s offer?"), user("No."),
    agent("Would you prefer email or another method?"), user("Email."), askAddress, user("On file."),
    agent("We’ll send the offer to the address on file."),
  ]), undefined);
});

test("explicit follow-through records either the address from caller speech or unverified on-file preference", () => {
  assert.deepEqual(buyerReviewPreference(onFile), { method: "email", addressStatus: "on_file_unverified" });
  assert.deepEqual(buyerReviewPreference([...verified,
    user("Please send me the offer at agent@example.test."),
  ]), { method: "email", addressStatus: "caller_supplied", email: "agent@example.test" });
  assert.deepEqual(buyerReviewPreference([...verified, user("Please send me the offer."), agent("Can you confirm your email address?"),
    user("Use the one on file.")]), { method: "email", addressStatus: "on_file_unverified" });
  assert.deepEqual(buyerReviewPreference([...verified, user("Send me the offer by email."), agent("Which address?"),
    user("Use the one on file.")]), { method: "email", addressStatus: "on_file_unverified" });
  assert.deepEqual(buyerReviewPreference([...verified, user("I'd like to review a buyer's offer.")]),
    { method: "unspecified", addressStatus: "not_applicable" });
});

test("an unconfirmed caller, availability question, generic information request, conditional request and decline do not qualify", () => {
  for (const turns of [
    [user("Hi."), request],
    [...verified, user("Do you have a qualified buyer?")],
    [...verified, user("Could you email me information?")],
    [...verified, user("If you find a buyer could you email me the offer?")],
    [...onFile, user("No thanks. Please cancel that.")],
    [...verified, user("Please record your message after the tone."), request],
  ]) assert.equal(buyerReviewPreference(turns), undefined);
});

test("the latest caller preference clears old address information and no contact method is execution consent", () => {
  assert.deepEqual(buyerReviewPreference([...onFile, user("Actually, text me instead.")]),
    { method: "text", addressStatus: "not_applicable" });
  assert.deepEqual(buyerReviewPreference([...onFile, user("Actually, use a different email.")]),
    { method: "email", addressStatus: "missing" });
  assert.equal(buyerReviewPreference([...onFile, user("Do not contact me again.")]), undefined);
});

test("capture confirms exact durable readback, and finals update once with no contact side effects", async () => {
  type Deps = NonNullable<Parameters<typeof captureMayaBuyerReview>[2]>;
  let saved: Parameters<NonNullable<Deps["append"]>>[1] | undefined;
  let creates = 0, updates = 0;
  const deps = {
    current: async () => true,
    append: async (_key: string, value: NonNullable<typeof saved>) => {
      if (!saved) { creates += 1; saved = value; }
      return saved;
    },
    read: async () => saved,
    write: async (_key: string, value: NonNullable<typeof saved>) => { updates += 1; saved = value; },
  };
  assert.deepEqual(await Promise.all([captureMayaBuyerReview(identity, history(onFile), deps),
    captureMayaBuyerReview(identity, history(onFile), deps)]), [true, true]);
  assert.equal(creates, 1);
  assert.equal(saved?.status, "awaiting_final");
  const final = [...onFile, user("Actually, text me instead.")];
  assert.equal(await settleMayaBuyerReview(identity, final, deps), "owner_review");
  assert.equal(await settleMayaBuyerReview(identity, final, deps), "owner_review");
  assert.equal(updates, 1);
  assert.equal(saved?.method, "text");
  assert.ok(!("email" in (saved ?? {})));
  assert.ok(!("callbackRequested" in (saved ?? {})));
  assert.ok(!("transferRequested" in (saved ?? {})));
});

test("write failure, unavailable identity and a later withdrawal cannot confirm an actionable review", async () => {
  assert.equal(await captureMayaBuyerReview(identity, history(onFile), { current: async () => false }), false);
  assert.equal(await captureMayaBuyerReview({ ...identity, metadata: { ...metadata, testMode: true } }, history(onFile)), false);
  await assert.rejects(captureMayaBuyerReview(identity, history(onFile), {
    current: async () => true, append: async () => { throw new Error("no receipt"); },
  }), /no receipt/);
  assert.equal(mayaBuyerReviewResponse(false).acknowledgment, "Thanks for letting me know.");
  assert.equal(mayaBuyerReviewResponse(true).acknowledgment, "Thanks. I’ve passed your request to our team.");
  type Deps = NonNullable<Parameters<typeof captureMayaBuyerReview>[2]>;
  let saved: Parameters<NonNullable<Deps["append"]>>[1] | undefined;
  await captureMayaBuyerReview(identity, history(onFile), {
    current: async () => true, append: async (_key, value) => (saved = value),
  });
  assert.equal(await settleMayaBuyerReview(identity, [...onFile, user("Never mind.")], {
    read: async () => saved, write: async (_key, value) => { saved = value; },
  }), "withdrawn");
});
