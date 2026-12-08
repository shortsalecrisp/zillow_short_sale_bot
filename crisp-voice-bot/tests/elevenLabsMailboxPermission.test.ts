import assert from "node:assert/strict";
import test from "node:test";
import { assessElevenLabsMailboxPermission } from "../src/lib/elevenLabsMailboxPermission";

const secret = "synthetic-mailbox-test";
const time = 1_800_000_000_000;
const mailbox = "Hi. You've reached Alex Owner. Feel free to send me a text or leave me a voicemail. Thank you.";
const office = "Please leave a brief but detailed message, and someone will return your call as soon as possible. Thank you, and have a great day.";
const carrier = "Nothing has been recorded. Record your message after the tone.";
const menu = "Thank you for calling. To speak to a representative, please press zero.";
const run = (messages: string[], extra = {}, now = time) => assessElevenLabsMailboxPermission({
  history: JSON.stringify({ "x-elevenlabs-history": true, entries: messages.map(message => ({ role: "user", message })) }),
  conversation_id: "conv_synthetic", attempt: 1, first_name: "Alex", full_name: "Alex Owner", ...extra,
}, secret, now);

test("ordinary mailbox permission requires ten real seconds and an unaltered authenticated history receipt", () => {
  const check = run([mailbox]);
  assert.equal(check.decision, "settle");
  const state = { wait_token: check.wait_token };
  assert.equal(run([mailbox], state, time + 9_999).decision, "hold");
  assert.equal(run([mailbox, "..."], state, time + 10_000).decision, "deliver");
  assert.equal(run([mailbox], { ...state, conversation_id: "conv_other" }, time + 11_000).decision, "hold");
  assert.equal(run([mailbox, office], state, time + 11_000).decision, "hold");
  assert.equal(run([mailbox], { wait_token: check.wait_token.slice(0, -1) + "z" }, time + 11_000).decision, "hold");
  assert.equal(run([mailbox], state, time + 61_000).decision, "hold");
  assert.equal(run([mailbox], { ...state, attempt: false }, time + 11_000).decision, "hold");
});

test("carrier readiness is an exception only immediately after a completed, relevant invitation", () => {
  assert.equal(run([office]).decision, "settle");
  assert.equal(run([office, carrier]).decision, "deliver");
  assert.equal(run([carrier]).decision, "hold");
  assert.equal(run([office, "Please hold while we connect you.", carrier]).decision, "hold");
  assert.equal(run([office, "Record your message after..."]).decision, "hold");
  assert.equal(run([office, carrier], { attempt: "2" }).decision, "exit");
  assert.equal(run([mailbox], { attempt: 2 }).decision, "exit");
});

test("a faster-text alternative in either order remains an ordinary voicemail invitation", () => {
  const greetings = [
    "You have reached Alex Example with Example Realty. I'm sorry to have missed your call, but if you will leave me your name, number, and a brief message, I will get back with you as soon as possible. For a quicker response, you may also send me a text. Thank you for your call. Have a blessed day.",
    "Hello. You've reached Alex Owner for Grove Realty. Thank you for calling. Unfortunately, I can't take your call at this time, but please feel free to leave me a message, or for a faster response, you can send me a text. Thank you so much, and I look forward to talking to you soon.",
  ];
  for (const greeting of greetings) {
    assert.equal(run([greeting]).decision, "settle");
    assert.equal(run([greeting], { attempt: 2 }).decision, "exit");
  }
  assert.equal(run([
    "Hi, this is Giselle. Thank you so much for calling. I am unable to answer the phone right now, but if you would, please leave a message or for a faster response, please feel free to text me. I look forward to talking with you soon, and you have a wonderful day.",
  ]).decision, "exit");
});
test("repeated completed menus, terminal mailboxes and unrelated recordings never authorize a message", () => {
  assert.equal(run([menu]).decision, "hold");
  assert.equal(run([menu, menu]).decision, "exit");
  assert.notEqual(run([menu, "Hello, can I help you?", menu]).decision, "exit");
  assert.notEqual(run([menu, "Thank you for calling. To speak to a representative, please press..."]).decision, "exit");
  assert.equal(run([menu, menu, "Hello, who is this?"]).decision, "live");
  assert.equal(run([mailbox, "This mailbox is full."]).decision, "exit");
  assert.equal(run(["Hi. You've reached Giselle. Please leave a message and I will return your call. Thank you for calling."]).decision, "exit");
  const business = "Hello. Thank you for contacting the River Bulletin. Please listen carefully to the menu options and extension. Publisher, 119. Classified, legal ads, invoices, 117.";
  const department = "Hi, you've reached Brenda, office coordinator at extension 117. If you have questions about classifieds or regarding invoices, please leave your name and number and brief message, and I will get back to you as soon as I can. Thank you. Have a great day.";
  assert.equal(run([business, "Please stay on the line while your call is transferred to the operator.", department, carrier]).decision, "exit");
});

test("new live interruption or opt-out takes precedence over every previous recording", () => {
  for (const latest of ["Please take me off your call list.", "Can you call me back?", "Wait, who is this?", "Never mind, don't transfer me."]) {
    assert.equal(run([mailbox, carrier, latest]).decision, "live");
  }
  assert.equal(run([mailbox], { history: '{"entries":[]}' }).ok, false);
  assert.equal(run([mailbox], { first_name: "Alex", attempt: "attempt one" }).decision, "hold");
});
