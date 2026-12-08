import assert from 'node:assert/strict';
import test from 'node:test';
import {smsHarness} from './helpers/sms_core_harness.mjs';

const question = 'Hello nice to hear from you. Can you explain me how do you work with short sales?';
const variants = [question, 'How do you work with short sales?',
  'Can you explain how you work on a short sale?',
  'How does your short-sale process work?', 'Please explain your short sale process.'];
const expected = 'I handle the lender side of the short sale, including the paperwork, calls, follow-up, and negotiations through approval. It takes that work off your plate so you can focus on the listing and your client.';

test('short-sale process questions get the approved explanation without model fallback or takeover', () => {
  for (const text of variants) {
    const h = smsHarness();
    const result = h.incoming(text, {deliver: false});
    assert.equal(result.should_reply, true, text);
    assert.equal(result.reply_text, expected, text);
    assert.equal(result.handoff_needed, false, text);
    assert.equal(h.state.human_override, 'FALSE');
    assert.equal(h.effects.length, 0);
    assert.equal(h.evaluate(`containsUnsupportedStatsClaim_(${JSON.stringify(result.reply_text)})`), false);
  }
});

test('process explanation does not consume a compound fee question', () => {
  const result = smsHarness().incoming(question + ' How much is your fee?', {deliver: false});
  assert.equal(result.should_reply, true);
  assert.match(result.reply_text, /lender.side paperwork/i);
  assert.match(result.reply_text, /\$5,?000/);
  assert.equal(result.handoff_needed, false);
});

test('real controls, unsupported statistics, concessions, and duplicates keep precedence', () => {
  for (const fields of [{human_override: 'TRUE'}, {handoff_flag: 'TRUE', ai_state: 'handoff'},
    {phone: '4045393880'}, {auto_reply_count: 6}]) {
    assert.equal(smsHarness(fields).incoming(question).should_reply, false, JSON.stringify(fields));
  }
  assert.equal(smsHarness().incoming(question + ' Stop texting me.').should_reply, false);
  for (const extra of [' What is your success rate?', ' Can you reduce your fee to $1000?']) {
    const result = smsHarness().incoming(question + extra);
    assert.equal(result.should_reply, false, extra);
    assert.equal(result.handoff_needed, true, extra);
  }
  const h = smsHarness();
  h.incoming(question, {messageId: 'exact-original'});
  assert.equal(h.incoming(question, {messageId: 'exact-original'}).should_reply, false);
  assert.equal(h.evaluate('containsUnsupportedStatsClaim_("Our success rate is 95%.")'), true);
});

test('unrelated work questions do not enter the new short-sale process matcher', () => {
  for (const text of ['How do you work?', 'How do you work with software?', 'Explain your tax process.']) {
    assert.equal(smsHarness().evaluate(`isShortSaleProcessExplanationQuestion_(${JSON.stringify(text)})`), false);
  }
});
