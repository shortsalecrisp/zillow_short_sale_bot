import test from 'node:test';
import assert from 'node:assert/strict';
import {smsHarness} from './helpers/sms_core_harness.mjs';

const questions = new Map([
  ["I'm handling it myself.", 'Makes sense. Have you already submitted the package to the lender?'],
  ["We don't have an offer yet.", 'Have you started working with the lender already?'],
  ["I've done a lot of short sales.", 'Are you running into any issues with this particular lender?'],
  ["We're having trouble getting anywhere.", "What's been holding things up with the lender?"],
  ["We're waiting on approval.", 'How long has the lender had the complete package?'],
]);
const review = 'Hey Taylor, one thing I can help with on 123 Example Lane is reviewing where things stand with the lender and identifying anything that could hold up the sale. Would a quick review be helpful?';

function assertNoCall(h) {
  assert.notEqual(h.state.callback_requested, 'yes');
  assert.ok(!['scheduled_callback', 'call_now'].includes(h.state.call_booking_status));
  assert.ok(!h.state.callback_time);
}

for (const [inbound, question] of questions) {
  test('one discovery question only — ' + inbound, () => {
    const h = smsHarness();
    const r = h.incoming(inbound);
    assert.equal(r.should_reply, true);
    assert.equal(r.reply_text, question);
    assert.equal(r.handoff_needed, false);
    assert.equal(h.state.last_outbound_text, question);
    assertNoCall(h);
    const other = inbound === "I'm handling it myself." ? "We're waiting on approval." : "I'm handling it myself.";
    assert.ok(![...questions.values()].includes(h.incoming(other).reply_text));
    assertNoCall(h);
  });
}

for (const inbound of [...questions.keys()].slice(0, 3)) {
  for (const answer of ['Yes', 'No']) {
    test(inbound + ' → ' + answer + ' is a fact, not call consent', () => {
      const h = smsHarness();
      h.incoming(inbound);
      const result = h.incoming(answer);
      assertNoCall(h);
      assert.equal(result.should_reply, false);
      assert.equal(result.handoff_needed, inbound === "I've done a lot of short sales." && answer === 'Yes');
    });
  }
}

for (const [inbound, answer] of [
  ["We're waiting on approval.", 'Six weeks'],
  ["We're having trouble getting anywhere.", 'The lender keeps losing our paperwork.'],
]) {
  test('file detail goes to the owner without booking — ' + answer, () => {
    const h = smsHarness();
    h.incoming(inbound);
    assert.equal(h.incoming(answer).handoff_needed, true);
    assert.equal(h.state.human_override, 'TRUE');
    assert.equal(h.effects.filter(x => x.type === 'handoff').length, 1);
    assertNoCall(h);
  });
}

for (const answer of ['Yes', 'Yes, please', 'That would be great', 'Yes please take a look', 'Sure, take a look', 'Sounds good to me', 'Yes, that would be helpful!', 'Yes I would']) {
  test('review request without a call — ' + answer, () => {
    const h = smsHarness({last_outbound_text: review, followup_text_sent: 'x'});
    const r = h.incoming(answer);
    assert.equal(r.handoff_needed, true);
    assert.equal(h.state.human_override, 'TRUE');
    assert.match(h.effects[0].reason, /review/i);
    assertNoCall(h);
  });
}

test('declines, outside help and opt-outs do not invite discovery', () => {
  for (const message of ["No thanks, I'm handling it myself.", 'I have an attorney handling the short sale.', "I'm handling it myself. Stop"]) {
    const r = smsHarness().incoming(message);
    assert.equal(r.conversation_done, true, message);
    assert.equal(r.handoff_needed, false, message);
    assert.ok(![...questions.values()].includes(r.reply_text));
    if (message.endsWith('Stop')) assert.equal(r.should_reply, false);
  }
});

test('direct fee question and existing human takeover retain precedence', () => {
  assert.match(smsHarness().incoming("I'm handling it myself, but how much is your fee?").reply_text, /5,?000/);
  const h = smsHarness({human_override:'TRUE', handoff_flag:'TRUE', ai_state:'handoff'});
  assert.equal(h.incoming("We're waiting on approval.").should_reply, false);
});

test('urgent file review and explicit callback remain distinct after discovery', () => {
  const urgent = smsHarness();
  urgent.incoming("We're waiting on approval.");
  assert.equal(urgent.incoming('The auction is tomorrow at 3 pm. Can you stop it?').handoff_needed, true);
  assertNoCall(urgent);
  const requested = smsHarness();
  requested.incoming("I'm handling it myself.");
  assert.equal(requested.incoming('Call me tomorrow at 2 PM Eastern').handoff_needed, true);
  assert.equal(requested.state.call_booking_status, 'scheduled_callback');
});

for (const message of [
  "I'm handling it myself and already submitted the package",
  "I'm handling it myself, but my attorney is helping",
]) {
  test('skip discovery when the answer or existing help is known — ' + message, () => {
    const h = smsHarness();
    const result = h.incoming(message);
    assert.ok(![...questions.values()].includes(result.reply_text));
    assert.doesNotMatch(result.reply_text || '', /\?/);
    assertNoCall(h);
  });
}

for (const answer of ['No, not yet', 'Yes, I have', 'Yes we have', 'No, we have not', 'Yes, the lender has it']) {
  test('package status only — ' + answer, () => {
    const h = smsHarness({last_outbound_text: questions.get("I'm handling it myself.")});
    const result = h.incoming(answer);
    assert.equal(result.should_reply, false);
    assert.equal(result.handoff_needed, false);
    assertNoCall(h);
  });
}

test('no to a review is a decline', () => {
  const h = smsHarness({last_outbound_text: review, followup_text_sent: 'x'});
  const result = h.incoming('No');
  assert.equal(result.handoff_needed, false);
  assert.equal(result.conversation_done, true);
  assertNoCall(h);
});

test('the agent supplied package status earlier in the conversation', () => {
  const h = smsHarness({history_json: JSON.stringify([
    {role: 'agent', text: 'The package has already been submitted to the lender.'},
  ])});
  assert.doesNotMatch(h.incoming("I'm handling it myself.").reply_text || '', /\?/);
  assertNoCall(h);
});

for (const inbound of ["I'm handling it myself.", "We're waiting on approval."]) {
  test('closed thread does not restart discovery — ' + inbound, () => {
    const h = smsHarness({ai_state:'done', mailshake_status:'R', call_booking_status:'closed_no_interest'});
    const result = h.incoming(inbound);
    assert.equal(result.should_reply, false);
    assert.equal(result.handoff_needed, false);
    assert.equal(h.state.ai_state, 'done');
    assertNoCall(h);
  });
}

for (const [inbound, known] of [
  ["We don't have an offer yet.", "I've spoken to the lender and submitted a package."],
  ["I've done a lot of short sales.", "The bank is unresponsive."],
  ["We're having trouble getting anywhere.", "They lost the paperwork."],
  ["We're waiting on approval.", "They have had it for six weeks."],
]) {
  test('no question when file detail is known — ' + inbound, () => {
    const h = smsHarness({history_json: JSON.stringify([{role: 'agent', text: known}])});
    assert.equal(h.incoming(inbound).should_reply, false);
    assertNoCall(h);
  });
}
