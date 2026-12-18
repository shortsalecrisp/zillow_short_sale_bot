import test from 'node:test';
import assert from 'node:assert/strict';
import {smsHarness} from './helpers/sms_core_harness.mjs';

const backupReply = "Totally understand. Glad you already have help on it. If anything changes or the file stalls, please keep me in mind. I'm happy to be backup.";

test('working with Crisp on this listing alerts the owner and stops bot replies', () => {
  for (const message of [
    "It’s me Yoni. We’re already working together on this one!",
    "Hi Yoni, I'm already working with you on this listing. Can you email me an update?",
    "We've been working with Crisp on this file. It's now under contract.",
  ]) {
    const h = smsHarness({auto_reply_count: 3});
    const result = h.incoming(message, {messageId: 'relationship-inbound'});
    assert.equal(result.should_reply, false);
    assert.equal(result.reply_text, '');
    assert.equal(h.state.human_override, 'TRUE');
    assert.equal(h.state.handoff_flag, 'TRUE');
    assert.equal(h.state.mailshake_status, 'R');
    assert.equal(h.effects.length, 1);
    assert.equal(h.effects[0].type, 'handoff');
    assert.equal(h.effects[0].reason, 'EXISTING CRISP CLIENT');
    assert.equal(h.incoming(message, {messageId: 'relationship-inbound'}).should_reply, false);
    assert.equal(h.effects.length, 1);
    assert.equal(h.incoming('What is your fee?').should_reply, false);
  }
});

test('ambiguous collaboration and opt-outs do not trigger a new relationship handoff', () => {
  const h = smsHarness();
  for (const message of [
    "We're already working together with another negotiator on this listing.",
    "We're already working together on a different listing.",
    "We're already working together on this one?",
    "If we're already working together on this one, can you check?",
    "We're looking forward to working together on this listing.",
  ]) {
    assert.equal(h.evaluate(`isCurrentListingCrispRelationshipSignal_(${JSON.stringify(message)})`), false);
  }
  assert.equal(h.incoming("We're already working together on this one. Stop.").should_reply, false);
  assert.equal(h.effects.length, 0);
});

for (const text of [
  'I already have a negotiator.',
  'We already have a processor handling it.',
  'I have an attorney handling the short sale.',
  'Our title company is handling the short sale.',
  'We have Sean Wilder doing it.',
  'I have one already.',
]) {
  test(`existing provider receives the approved backup acknowledgment: ${text}`, () => {
    const h = smsHarness();
    const r = h.incoming(text);
    assert.equal(r.reply_text, backupReply);
    assert.equal(r.handoff_needed, false);
    assert.equal(h.state.mailshake_status, 'H');
    assert.equal(h.state.ai_state, 'done');
    assert.doesNotMatch(r.reply_text, /\$|credit|referral|bonus/);
    assert.equal(h.incoming('Thank you').should_reply, false);
  });
}

for (const text of ['No thanks, I already have an attorney.', 'Not interested, we have a negotiator.']) {
  test(`explicit refusal with an outside provider still enters the H campaign: ${text}`, () => {
    const h = smsHarness();
    const r = h.incoming(text);
    assert.equal(r.reply_text, h.evaluate('getStandardNoCloseoutReply_()'));
    assert.equal(h.state.mailshake_status, 'H');
  });
}

test('opt-out with existing coverage remains silent', () => {
  const h = smsHarness();
  const r = h.incoming('Stop. I already have a negotiator.');
  assert.equal(r.should_reply, false);
  assert.equal(h.state.mailshake_status, 'R');
});

test('not-a-short-sale and self-handling replies do not enter the H campaign', () => {
  const notShortSale = smsHarness();
  notShortSale.incoming('This is not a short sale.');
  assert.equal(notShortSale.state.mailshake_status, 'R');

  const selfHandling = smsHarness();
  selfHandling.incoming("I'm handling it myself.");
  assert.notEqual(selfHandling.state.mailshake_status, 'H');

  const underContract = smsHarness();
  underContract.incoming('This listing is already under contract.');
  assert.equal(underContract.state.mailshake_status, 'R');
});

test('existing coverage does not replace a substantive fee answer', () => {
  const h = smsHarness();
  const r = h.incoming('I already have an attorney, but what is your fee?');
  assert.match(r.reply_text, /\$5,?000/);
  assert.notEqual(r.reply_text, backupReply);
});

test('human takeover prevents an automated backup response', () => {
  const h = smsHarness({human_override: 'TRUE', handoff_flag: 'TRUE', ai_state: 'handoff'});
  const r = h.incoming('I already have a negotiator.');
  assert.equal(r.should_reply, false);
});

for (const text of ['Who gets the credit?', 'Can I receive the $1,000?', 'Can the referral fee go to my broker?', 'How is the first file credit applied?']) {
  test(`credit allocation is handed to Yoni without an automated payment promise: ${text}`, () => {
    const h = smsHarness();
    const r = h.incoming(text);
    assert.equal(r.should_reply, false);
    assert.equal(r.handoff_needed, true);
    assert.equal(h.effects.at(-1).reason, 'FIRST-FILE CREDIT REVIEW');
  });
}

test('seller credit score question does not trigger compensation review', () => {
  const h = smsHarness();
  assert.equal(h.evaluate('isFirstFileCreditQuestionSignal_("The seller has a low credit score")'), false);
});
