import assert from "node:assert/strict";
import test from "node:test";
import { assessElevenLabsMailboxPermission, getMailboxQuietWaitMs } from "../src/lib/elevenLabsMailboxPermission";
import { hasTerminalMailboxDeliveryFailure, isRecordingOrScreeningArtifact } from "../src/lib/elevenLabsRecordingState";

const secret = "synthetic-mailbox-test";
const time = 1_800_000_000_000;
const mailbox = "Hi. You've reached Alex Owner. Feel free to send me a text or leave me a voicemail. Thank you.";
const office = "Please leave a brief but detailed message, and someone will return your call as soon as possible. Thank you, and have a great day.";
const carrier = "Nothing has been recorded. Record your message after the tone.";
const menu = "Thank you for calling. To speak to a representative, please press zero.";
const wrap = (messages: string[]) => JSON.stringify({ "x-elevenlabs-history": true, entries: messages.map(message => ({ role: "user", message })) });
const run = (messages: string[], extra = {}, now = time) => assessElevenLabsMailboxPermission({
  history: wrap(messages),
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

test("provider timer continuation is not spoken history; the quiet wait only returns a bounded delay", () => {
  const wait_token = run([mailbox]).wait_token;
  const input = { wait_token, history: wrap([mailbox]), conversation_id: "conv_synthetic", attempt: 1 };
  assert.equal(getMailboxQuietWaitMs(input, secret, time), 10_000);
  assert.equal(getMailboxQuietWaitMs(input, secret, time + 9_990), 10);
  assert.equal(getMailboxQuietWaitMs(input, secret, time + 10_000), 0);
  assert.equal(getMailboxQuietWaitMs({ ...input, history: wrap([mailbox, "Who is this?"]) }, secret, time), null);
  assert.equal(getMailboxQuietWaitMs({ ...input, attempt: 2 }, secret, time), null);
  assert.equal(getMailboxQuietWaitMs({ ...input, wait_token: "" }, secret, time), null);
  assert.equal(run([mailbox, "[skip_turn_wait_elapsed]"], { wait_token }, time + 10_000).decision, "deliver");
  assert.equal(run([mailbox, "Hold on."], { wait_token }, time + 10_000).decision, "live");
  assert.equal(run([mailbox, "Who is this?"], { wait_token }, time + 10_000).decision, "live");
  assert.equal(isRecordingOrScreeningArtifact([{ role: "user", message: mailbox }, { role: "user", message: "[skip_turn_wait_elapsed]" }]), true);
});

test("completed carrier, personal and screening mailboxes end attempt two without authority to deliver", () => {
  for (const text of [
    "Your call has been forwarded to voicemail. The person you're trying to reach is not available. At the tone, please record your message. When you have finished recording, you may hang up.",
    "The Google subscriber you have called is not available. Please leave a message after the tone.",
    "Hey, it's Alex. Leave a message. I'll call you back.",
    "Hey, there. Thanks so much for calling. This is Alex Owner. I'm unable to come to the phone. Please leave me a message or feel free to text. We will talk soon. Bye.",
    "Hi, this is Alex Owner. I am either with a client or away from my phone. If you wanna leave me a brief message or shoot me a text, I will get back to you as soon as I can.",
  ]) {
    assert.equal(run([text], { attempt: 2 }).decision, "exit", text);
    assert.notEqual(run([text]).decision, "deliver");
  }
  assert.equal(run(["Your call has been forwarded to voicemail. At the tone, please..."], { attempt: 2 }).decision, "hold");
  const screener = ["Hi. If you record your name and reason for calling, I'll see if this person is available.",
    "Thanks, Maya. Please stay on the line.",
    "I'm sorry, this person is not available. If you would like to leave an additional message, please reply after the tone."];
  assert.equal(run(screener, { attempt: 2 }).decision, "exit");
  assert.equal(run(screener.slice(0, -1), { attempt: 2 }).decision, "hold");
  assert.equal(run([...screener, "Can you call me back?"], { attempt: 2 }).decision, "live");
});

test("first-attempt terminal screeners deliver once while the same second-attempt path stays silent", () => {
  const screener = ["Hi. If you record your name and reason for calling, I'll see if this person is available.",
    "Thanks, Maya. Please stay on the line.",
    "I'm sorry, this person is not available. If you would like to leave an additional message, please reply after the tone."];
  assert.equal(run(screener).decision, "deliver");
  assert.equal(run(screener, { attempt: 2 }).decision, "exit");
  assert.equal(run([...screener, "Who is this?"]).decision, "live");
});

test("carrier fragments settle safely and only a later completed record prompt can authorize delivery", () => {
  const fragment = "Your call has been forwarded to an automated voice messaging system.";
  const ready = "At the tone, please record your message. When you've finished recording, you may hang up or press one for more options.";
  const pending = run([fragment]);
  assert.equal(pending.decision, "settle");
  assert.equal(run([fragment], { wait_token: pending.wait_token }, time + 10_000).decision, "hold");
  assert.equal(run([fragment, ready], { wait_token: pending.wait_token }, time + 10_000).decision, "deliver");
  assert.equal(run([fragment, "Who is this?"], { wait_token: pending.wait_token }, time + 10_000).decision, "live");
  assert.equal(run([fragment, "This mailbox is full."], { wait_token: pending.wait_token }, time + 10_000).decision, "exit");
});

test("completed leave-message greetings keep common send-text wording in the guarded mailbox path", () => {
  for (const [greeting, identity] of [
    ["Hi, this is Greg. I can't come to the phone right now, so please leave a message. And for a quicker reply, please do send a text. Thanks so much. Bye-bye.",
      { first_name: "Gregg", full_name: "Gregg Example" }],
    ["It's Lisa Owner at Example Realty. Sorry I missed your call. Feel free to leave a message or shoot me a text message. Have a great day.",
      { first_name: "Lisa", full_name: "Lisa Owner" }],
    ["I'm your real estate agent, Alyssa, with Example Realty. I'm so sorry I missed your call. If you leave a message, I will return your call at my very earliest opportunity. Have a great day.",
      { first_name: "Alyssa", full_name: "Alyssa Example" }],
    ["Hola, has llamado a Abril Example. En este momento no puedo contestar. Hi, you have reached Abril Example. I am unable to answer right now. Please leave your name and a brief message and I will return your call as soon as possible. Thank you.",
      { first_name: "Abril", full_name: "Abril Example" }],
    ["Hello, and thanks for calling the Example Real Estate Group. Sorry we missed your call, but if you leave us your name and number, we will get back with you as soon as possible. Thanks.",
      { first_name: "Alex", full_name: "Alex Example" }],
  ]) {
    const pending = run([greeting], identity);
    assert.equal(pending.decision, "settle", greeting);
    assert.equal(run([greeting], { ...identity, wait_token: pending.wait_token }, time + 10_000).decision, "deliver", greeting);
    assert.equal(run([greeting], { ...identity, attempt: 2 }).decision, "exit", greeting);
  }
});

test("December 15 organic mailbox variants receive a bounded first-attempt decision", () => {
  const invitations = [
    ["Hi. You've reached Fernando Example with Example Realty. I'm sorry I'm not able to take your call right now, but please do leave me a message, and I will return your call as soon as possible. Thank you, and have a magical day.",
      { first_name: "Fernando", full_name: "Fernando Example" }],
    ["Hi, you've reached Maggie Example with Example Realty. I'm sorry I missed your call, but please leave me a message or send me a text, and I'll get back with you as soon as possible. Thanks so much, and I hope you're having a great day.",
      { first_name: "Margaret", full_name: "Margaret Example" }],
    ["Hello. You've reached Example Collective, your trusted real estate brokerage. We're sorry we missed your call. Please leave your name, number, and a brief message, and one of our team members will return your call as soon as possible. We look forward to helping you with your real estate needs. Have a great day.",
      { first_name: "Alex", full_name: "Alex Example" }],
    ["Hello, this is Jeff Demo, realtor and sales agent for Demo Homebuilder. If you will, leave your name, number, and a brief message, and I'll get back to you as soon as possible. Thank you.",
      { first_name: "Jeffery", full_name: "Jeffery Demo" }],
  ] as const;
  for (const [greeting, identity] of invitations) {
    const pending = run([greeting], identity);
    assert.equal(pending.decision, "settle", greeting);
    assert.equal(run([greeting], { ...identity, wait_token: pending.wait_token }, time + 10_000).decision, "deliver", greeting);
    assert.equal(run([greeting], { ...identity, attempt: 2 }).decision, "exit", greeting);
  }

  const unavailable = "Telephone number, 404 555 0100. Can't take your call now.";
  const record = "At the tone, please record your message. When you've finished recording, simply hang up or press pound for further options.";
  const pending = run([unavailable]);
  assert.equal(pending.decision, "settle");
  assert.equal(run([unavailable], { wait_token: pending.wait_token }, time + 10_000).decision, "hold");
  assert.equal(run([unavailable, record], { wait_token: pending.wait_token }, time + 10_000).decision, "deliver");

  const full = "Please leave your message for [phone]. Sorry, mailbox is full. To send an SMS notification, press five.";
  assert.equal(run([full]).decision, "exit");
  assert.equal(run([full], { attempt: 2 }).decision, "exit");
});

test("December 16 complete organic mailbox variants deliver once and remain silent on attempt two", () => {
  const greetings = [
    ["Hi. Thanks for calling Chris Example with Example Real Estate and the Example team. Please leave your name and number and a brief message, and I'll get right back to you. Thanks for calling. And remember, Example sells.",
      { first_name: "Chris", full_name: "Chris Example" }],
    ["Thank you for calling Peggy at Example Realty. I'm sorry I missed your call, but if you would, please leave your name and number, and I'll give you a call back as soon as I can. Thank you. Bye-bye.",
      { first_name: "Peggy", full_name: "Peggy Example" }],
    ["Hi. Thank you for calling Vivian Example. I'm sorry I wasn't able to take your call personally. Please do leave me your name and number, and I will return your call shortly.",
      { first_name: "Vivian", full_name: "Vivian Example" }],
    ["Thanks for calling Greg Example with Example Real Estate. Sorry I missed your call. I so appreciate you leaving a message for me, and I'll call you back as soon as I can. Thank you.",
      { first_name: "Greg", full_name: "Greg Example" }],
  ] as const;
  for (const [greeting, identity] of greetings) {
    const pending = run([greeting], identity);
    assert.equal(pending.decision, "settle", greeting);
    assert.equal(run([greeting], { ...identity, wait_token: pending.wait_token }, time + 10_000).decision, "deliver", greeting);
    assert.equal(run([greeting], { ...identity, attempt: 2 }).decision, "exit", greeting);
  }

  const fragment = "Your call has been forwarded to an automated voice messaging system.";
  const combined = "404 555 0100 is not available. At the tone, please record your message. When you've finished recording, you may hang up or press one for more options.";
  const pending = run([fragment]);
  assert.equal(pending.decision, "settle");
  assert.equal(run([fragment, combined], { wait_token: pending.wait_token }, time + 10_000).decision, "deliver");
  assert.equal(run([fragment, combined], { attempt: 2 }).decision, "exit");
});

test("completed conditional tone invitation, unavailable mailbox and rejected recording get distinct decisions", () => {
  const tone = "Hi, this is Alex Owner. Thank you for calling. I'm with clients, so if you'd like to leave a message, please do so at the tone, or you can call my main office. Thank you very much and have a great day. Bye-bye.";
  const unconfigured = "I'm sorry. The person you are trying to reach has a voicemail box that has not been set up yet. Please try your call again later. Goodbye.";
  const rejected = "We didn't get your message either because you were not speaking or because of a bad connection";
  assert.equal(run([tone]).decision, "settle");
  assert.equal(run([tone], {attempt:2}).decision, "exit");
  for (const notice of [unconfigured, rejected, rejected + ". To disconnect, press one. To record your message, press two."]) {
    assert.equal(run([tone, notice]).decision, "exit");
    assert.equal(run([notice], {attempt:2}).decision, "exit");
    assert.equal(run([notice, "Can you call me back?"], {attempt:2}).decision, "live");
    assert.equal(run([notice, "Please hold."], {attempt:2}).decision, "live");
  }
  for (const text of ["Please tell me: my voicemail box has not been set up yet.",
    "The person you are trying to reach has a voicemail box that has not...",
    "Hi, this is Alex Owner. If you'd like to leave a message, please do so at the tone...",
    "We didn't get your message either because you were not...",
    "Is it because we didn't get your message because of a bad connection?"]) {
    assert.notEqual(run([text], {attempt:2}).decision, "exit", text);
  }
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

test("fresh retry prompt after a complete personal invitation rechecks silently and retains attempt limits", () => {
  const greeting = "Hi, this is Alex Owner. Please leave me a message with your name and number, and I'll get back to you as soon as possible. For a quicker response, please shoot me a text. I look forward to connecting with you and making your real estate dreams a reality.";
  const prompt = "I couldn’t hear you. Please try again. At the tone, please record your message. When you’ve finished recording, simply hang up or press pound for further options.";
  const wait_token = run([greeting]).wait_token;
  assert.ok(wait_token);
  for (const sequence of [[greeting, prompt], [greeting, "[skip_turn_wait_elapsed]", "...", prompt, prompt]]) {
    assert.equal(run(sequence, { wait_token }).decision, "deliver");
    assert.equal(run(sequence, { attempt: 2 }).decision, "exit");
  }
  for (const sequence of [[prompt], ["Thank you for calling. Our office is open from nine to five.", prompt],
    [greeting, "Please hold while we connect you.", prompt], [greeting, "Who is this?", prompt],
    [greeting, "I couldn't hear you. Please try again. At the tone..."],
    [greeting.replace("Please leave", "Do not leave"), prompt]]) {
    assert.equal(run(sequence).decision, "hold");
  }
  assert.equal(run([greeting, prompt], { first_name: "Morgan", full_name: "Morgan Doe" }).decision, "exit");
  assert.equal(run([greeting, prompt, "Please stop calling me."]).decision, "live");
  assert.equal(run([greeting, prompt, "Can you call me back?"]).decision, "live");
  assert.equal(run([greeting, prompt, "The mailbox is full."]).decision, "exit");
  const sent = run([greeting, prompt], { wait_token });
  const repeat = { wait_token: sent.wait_token };
  assert.match(sent.wait_token, /^authorized\./);
  assert.deepEqual(run([greeting, prompt, prompt], repeat), { ok: true, decision: "hold", ...repeat });
  assert.deepEqual(run([greeting, prompt, "Please stop calling me."], repeat), { ok: true, decision: "live", ...repeat });
  for (const kind of ["tool_requests", "tool_calls", "tool_results"]) {
    const history = JSON.stringify({ "x-elevenlabs-history": true, entries: [
      { role: "user", message: greeting },
      { role: "agent", [kind]: [{ tool_name: "voicemail_detection" }] },
      { role: "user", message: prompt },
    ] });
    assert.equal(run([], { history }).decision, "hold");
  }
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

test("complete greeting fragments preserve silence, wait receipts, and the first-attempt limit", () => {
  const opening = "Hi, this is Alex Owner. I can't answer your call right now.";
  const invitation = "Please leave me a message.";
  const end = "I will get back to you as soon as possible. Thank you.";
  for (const messages of [[opening, invitation + " " + end], [opening, invitation, end],
    [opening, invitation, "[skip_turn_wait_elapsed]", end]]) {
    const result = run(messages);
    assert.equal(result.decision, "settle");
    assert.equal(run(messages, { wait_token: result.wait_token }, time + 10_000).decision, "deliver");
    assert.equal(run(messages, { attempt: 2 }).decision, "exit");
    assert.equal(run([...messages, "Please call me back."], { wait_token: result.wait_token }, time + 10_000).decision, "live");
    assert.equal(run([...messages, carrier]).decision, "deliver");
    assert.equal(run(messages, { first_name: "Brenda", full_name: "Brenda Example" }).decision, "exit");
  }
  assert.equal(run([opening, invitation, "I will get back to you..."], { attempt: 2 }).decision, "hold");
  assert.equal(run([opening, invitation, "Hello.", end]).decision, "hold");
  assert.equal(run([opening, invitation, end], { history: JSON.stringify({
    "x-elevenlabs-history": true, entries: [
      { role: "user", message: opening }, { role: "agent", message: "Is Oak Street your listing?" },
      { role: "user", message: invitation }, { role: "user", message: end },
    ],
  }) }).decision, "hold");
  assert.equal(run([opening, invitation, "Please take me off your call list.", end]).decision, "live");
  assert.equal(run([opening, "Please don't leave a voicemail. Send me a text instead. Goodbye."]).decision, "exit");
  const forwarded = ["Your call has been forwarded to voicemail.", "Please leave your message at the tone."];
  assert.equal(run(forwarded).decision, "settle");
  assert.equal(run(forwarded, { attempt: 2 }).decision, "exit");
});

test("canned carrier aftermath cannot undo a failed recording or hide a later human", () => {
  const messages = [
    "We didn't get your message because you were not speaking.",
    "To disconnect, press one. To record your message, press two.",
    "Your message has been sent. Goodbye.",
  ];
  const entries = (words: string[]) => words.map(message => ({ role: "user", message }));
  assert.equal(hasTerminalMailboxDeliveryFailure(entries(messages)), true);
  assert.equal(run(messages).decision, "exit");
  assert.equal(run(messages, { attempt: 2 }).decision, "exit");
  assert.equal(hasTerminalMailboxDeliveryFailure(entries([...messages, "Can you call me back?"])), false);
  assert.equal(run([...messages, "Can you call me back?"]).decision, "live");
  assert.equal(hasTerminalMailboxDeliveryFailure([...entries(messages.slice(0, -1)),
    { role: "agent", message: "This is a separately recorded message." }, ...entries(messages.slice(-1))]), false);
});
