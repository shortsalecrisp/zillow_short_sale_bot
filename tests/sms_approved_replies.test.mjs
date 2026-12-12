import test from 'node:test';
import assert from 'node:assert/strict';
import {smsHarness} from './helpers/sms_core_harness.mjs';

test('initial-opener anaphoric correction asks which assertion was denied', () => {
  const opener = "Hey Sarah, this is Yoni Kutler with Crisp Short Sales. I saw 123 Main St listed as a short sale. I can take the lender paperwork, calls, and follow-up off your plate. There's no service fee to you or the seller; my fee is buyer-paid at closing. Are you handling the lender side yourself, or do you already have help?";
  for (const inbound of ["No it's not", "No it isn't.", "It is not"]) {
    const result = smsHarness({last_outbound_text: opener}).incoming(inbound);
    assert.equal(result.reply_text, "Do you mean the listing isn't a short sale?", inbound);
    assert.equal(result.conversation_done, false, inbound);
    assert.equal(result.handoff_needed, false, inbound);
  }

  const explicit = smsHarness({last_outbound_text: opener}).incoming("It's not a short sale");
  assert.match(explicit.reply_text, /thanks for letting me know/i);
  assert.equal(explicit.conversation_done, true);

  const laterHarness = smsHarness({last_outbound_text: 'Is that still correct?'});
  assert.equal(laterHarness.evaluate(`buildAmbiguousShortSaleCorrectionDecision_("No it's not", state)`), null);

  const bareNoHarness = smsHarness({last_outbound_text: opener});
  assert.equal(bareNoHarness.evaluate(`buildAmbiguousShortSaleCorrectionDecision_('No', state)`), null);
});

const answer = (text, row = {}, options = {}) => {
  const h = smsHarness(row, options);
  return {h, r: h.incoming(text)};
};

test('personalized courtesy in a closed thread stays silent before model generation', () => {
  const h = smsHarness({ai_state: 'done', mailshake_status: 'R', call_booking_status: 'closed_no_interest'});
  const result = h.incoming('Thanks Yoni!!');
  assert.equal(result.should_reply, false);
  assert.equal(result.handoff_needed, false);
  assert.equal(h.effects.length, 0);
  assert.equal(h.evaluate('isFinalCourtesyReply_("Thanks Yoni, can you call tomorrow?")'), false);
  assert.equal(h.evaluate('isFinalCourtesyReply_("Thanks Yoni, please stop texting me")'), false);
});

test('Apps Script falls back once only after model_not_found', () => {
  for (const [status, code] of [[404, 'model_not_found'], [404, 'not_found'], [429, 'model_not_found'], [null, 'timeout']]) {
    const models = [];
    const urlFetch = {fetch(_url, options) {
      models.push(JSON.parse(options.payload).model);
      if (models.length > 1) {
        return {getResponseCode: () => 200, getContentText: () => JSON.stringify({
          output: [{content: [{type: 'output_text', text: '{"reply_text":"Synthetic reply"}'}]}],
        })};
      }
      if (status === null) throw new Error('synthetic timeout');
      return {getResponseCode: () => status, getContentText: () => JSON.stringify({error: {code}})};
    }};
    const h = smsHarness({}, {urlFetch});
    h.props.setProperty('OPENAI_API_KEY', 'synthetic-token');
    const run = () => h.evaluate('getAiDecision_({rowObj: state}, "Can you explain?")');
    if (status === 404 && code === 'model_not_found') {
      assert.equal(run().reply_text, 'Synthetic reply');
      assert.deepEqual(models, ['gpt-5.4-mini', 'gpt-4o-mini']);
    } else {
      assert.throws(run, /OpenAI API error|synthetic timeout/);
      assert.deepEqual(models, ['gpt-5.4-mini']);
    }
  }
});

test('narrow bank compensation questions get the direct approved answer', () => {
  const expected = 'No—the bank does not compensate me. My fee is a flat $5,000 paid by the buyer at closing only if the deal closes. There is no fee to you or the seller, and I do not take anything from your commission.';
  for (const text of ['Out of curiosity, would you be compensated through the bank?', 'Does the lender pay you?']) {
    assert.equal(answer(text).r.reply_text, expected);
  }
  assert.notEqual(answer('Does the bank pay you? Can you call me tomorrow?').r.reply_text, expected);
});

test('buyer affordability right now is answered without call-now takeover', () => {
  const h = smsHarness();
  const r = h.incoming("Oh wow Okay, thanks most buyers don't have that much right now");
  assert.equal(r.handoff_needed, false);
  assert.match(r.reply_text, /buyer-paid fee/i);
  for (const text of ["I'm free right now", "I'm available now", "Call me right now"]) {
    assert.equal(h.evaluate(`isOpenCallWindowSignal_(${JSON.stringify(text)})`), true);
  }
  assert.equal(h.evaluate('isOpenCallWindowSignal_("I have no short sales right now")'), false);
});

test('an exact delayed reaction to an older bot reply is suppressed before human handoff', () => {
  const olderReply = 'I handle the lender-side short-sale paperwork, calls, follow-up, and negotiations through approval.';
  const h = smsHarness({
    last_outbound_text: 'Ok, no problem. Please keep me in mind.',
    history_json: JSON.stringify([{role: 'assistant', text: olderReply, receipt_id: 'older-receipt'}]),
    human_override: 'TRUE',
    ai_state: 'handoff',
    handoff_flag: 'TRUE',
  });

  const suppressed = h.incoming(`to “${olderReply}”`, {deliver: false});
  assert.equal(suppressed.reaction, true);
  assert.equal(suppressed.should_reply, false);
  assert.equal(suppressed.handoff_needed, false);
  assert.equal(h.effects.length, 0);

  const novel = smsHarness({
    last_outbound_text: 'Ok, no problem. Please keep me in mind.',
    history_json: JSON.stringify([{role: 'assistant', text: olderReply, receipt_id: 'older-receipt'}]),
  }).incoming(`to “${olderReply} Can you call me?”`, {deliver: false});
  assert.notEqual(novel.reaction, true);
});

test('exact Thx is a terminal courtesy without reply or handoff', () => {
  const h = smsHarness();
  const r = h.incoming('Thx!');
  assert.equal(r.should_reply, false);
  assert.equal(r.handoff_needed, false);
  assert.equal(h.state.human_override, 'FALSE');
  assert.equal(h.effects.length, 0);
  assert.equal(h.evaluate('isFinalCourtesyReply_("Thx")'), true);
  assert.equal(h.evaluate('isExactThxCourtesyReply_("Thx, can you call me?")'), false);
});

test('untimed explicit callback is acknowledged and persisted without inventing a time', () => {
  const h = smsHarness();
  const r = h.incoming('Hello can you call me at 9109653013');
  assert.equal(r.should_reply, true);
  assert.equal(r.reply_text, 'Perfect, thanks.');
  assert.equal(r.handoff_needed, true);
  assert.equal(h.state.call_booking_status, 'call_now');
  assert.equal(h.state.callback_requested, 'yes');
  assert.equal(h.state.callback_time, '');
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'handoff', reason: 'CALL REQUESTED'}]);
});

test('untimed callback rule does not steal scheduled, conditional, or caller-initiated contact', () => {
  const h = smsHarness();
  assert.equal(h.evaluate('isUntimedExplicitCallbackSignal_("Can you call me tomorrow at 3 PM?")'), false);
  assert.equal(h.evaluate('isUntimedExplicitCallbackSignal_("If I need help, can you call me?")'), false);
  assert.equal(h.evaluate('isUntimedExplicitCallbackSignal_("I will call you")'), false);
});

test('an exact recorded callback replay preserves the original schedule without a second handoff', () => {
  const inbound = "Let's talk tomorrow. I am actually out of office right now.";
  const h = smsHarness({
    last_inbound_text: inbound,
    ai_state: 'handoff',
    call_booking_status: 'scheduled_callback',
    callback_requested: 'yes',
    callback_time: 'September 27, 2026',
    handoff_flag: 'TRUE',
    human_override: 'TRUE',
    history_json: JSON.stringify([{role: 'agent', text: inbound, ts: '2026-09-26T17:38:00-04:00'}]),
  });

  const replay = h.incoming(inbound, {receivedAt: '2026-09-27T17:38:00-04:00'});
  assert.equal(replay.duplicate, true);
  assert.equal(replay.should_reply, false);
  assert.equal(h.state.callback_time, 'September 27, 2026');
  assert.equal(h.effects.length, 0);
  assert.equal(h.evaluate(`isDurableHandledDuplicateInbound_(state, ${JSON.stringify(inbound)})`), true);
  assert.equal(h.evaluate('isDurableHandledDuplicateInbound_(state, "Monday at 3:00 PM works instead")'), false);
});

test('neutral self-handling gets one transparent value response, then closes', () => {
  const h = smsHarness();
  const first = h.incoming("I'm handling it myself thank you");
  assert.equal(first.should_reply, true);
  assert.match(first.reply_text, /You keep the listing and client relationship/);
  assert.match(first.reply_text, /buyer pays my fee at closing/);
  assert.match(first.reply_text, /Would a brief call/);
  assert.equal(JSON.parse(h.state.history_json).at(-1).response_id, 'self_handling_value');
  const second = h.incoming('I am doing it myself');
  assert.equal(second.lead_status, 'R');
  assert.match(second.reply_text, /^Ok, no problem/);
});

test('first-person handling without myself gets the self-handler value response', () => {
  const h = smsHarness();
  const result = h.incoming("I'm handling it, thank you.");
  assert.equal(result.should_reply, true);
  assert.equal(result.lead_status, 'Y');
  assert.equal(result.conversation_done, false);
  assert.equal(JSON.parse(h.state.history_json).at(-1).response_id, 'self_handling_value');
  assert.match(result.reply_text, /You keep the listing and client relationship/);
});

test('first-person lender-side handling is self-handling, not outside help', () => {
  const h = smsHarness();
  const result = h.incoming("I'm already handling the Lender side");
  assert.equal(result.should_reply, true);
  assert.equal(JSON.parse(h.state.history_json).at(-1).response_id, 'self_handling_value');
  assert.match(result.reply_text, /You keep the listing and client relationship/);
  assert.doesNotMatch(result.reply_text, /already have help/i);

  const provider = answer('We already have an attorney handling it.').r;
  assert.equal(provider.lead_status, 'H');
  assert.equal(provider.conversation_done, true);
  assert.match(provider.reply_text, /already have help/i);
});

test('self-handler classification requires a first-person subject', () => {
  const selfHandler = answer('I do all the negotiating with the bank.').r;
  assert.equal(selfHandler.lead_status, 'Y');
  assert.equal(selfHandler.conversation_done, false);
  assert.equal(JSON.parse(answer('I do all the negotiating with the bank.').h.state.history_json).at(-1).response_id, 'self_handling_value');

  const provider = answer('I already have someone working with the lender.').r;
  assert.equal(provider.lead_status, 'H');
  assert.equal(provider.conversation_done, true);
  assert.match(provider.reply_text, /already have help/i);
});

test('provider loyalty after a completed coverage closeout is recorded without a second closeout', () => {
  const h = smsHarness({
    mailshake_status: 'H',
    ai_state: 'done',
    call_booking_status: 'closed_no_interest',
    response_status: 'I already have someone helping me.',
    conversation_summary: 'Agent already has help; closed out',
    history_json: JSON.stringify([
      {role: 'agent', text: 'I already have someone helping me.'},
      {role: 'assistant', text: 'Totally understand. Glad you already have help on it.'},
    ]),
  });
  const result = h.incoming("I've used him for a few hundred short sales and really like him. Thank you though.");
  assert.equal(result.should_reply, false);
  assert.match(result.reason, /Reinforcing decline/);
  assert.equal(result.lead_status, 'H');
  assert.equal(result.conversation_done, true);
  assert.equal(h.state.ai_state, 'done');
  assert.equal(h.state.call_booking_status, 'closed_no_interest');
});

test('coverage explanation after an explicit rejection closeout stays silent', () => {
  const h = smsHarness();
  const first = h.incoming('Not interested');
  assert.equal(first.should_reply, true);
  assert.match(first.reply_text, /^Ok, no problem/);

  const explanation = h.incoming('I have attorneys and short sale negotiators that we already use.');
  assert.equal(explanation.should_reply, false);
  assert.match(explanation.reason, /Reinforcing decline/);
  assert.equal(h.state.ai_state, 'done');
  assert.equal(h.state.call_booking_status, 'closed_no_interest');
});

test('keep-you-posted courtesy after a coverage closeout stays silent', () => {
  const h = smsHarness();
  const first = h.incoming("We already have a short sale negotiator on our side. I'll definitely keep your information for future deals. Thanks.");
  assert.equal(first.should_reply, true);
  assert.match(first.reply_text, /reach out if a short sale comes up/i);

  const courtesy = h.incoming("You're welcome and I'll certainly keep you posted.");
  assert.equal(courtesy.should_reply, false);
  assert.match(courtesy.reason, /Reinforcing decline/);
  assert.equal(h.state.call_booking_status, 'warm_future_interest');

  const passiveFuture = h.incoming('But i will keep your number just in case and for the future!');
  assert.equal(passiveFuture.should_reply, false);
  assert.match(passiveFuture.reason, /Reinforcing decline/);
  assert.equal(h.state.call_booking_status, 'warm_future_interest');

  const question = h.incoming('What is your fee?');
  assert.equal(question.should_reply, true);
  assert.match(question.reply_text, /\$5,?000/);
});

test('passive future contact retention does not suppress questions or open conversations', () => {
  const closed = smsHarness({
    mailshake_status: 'H',
    ai_state: 'done',
    call_booking_status: 'closed_no_interest',
    response_status: 'I already have help.',
    conversation_summary: 'Current file already covered',
  });
  const question = closed.incoming("I'll save your contact for future listings. What is your fee?");
  assert.equal(question.should_reply, true);
  assert.match(question.reply_text, /\$5,?000/);

  const open = smsHarness();
  assert.equal(open.evaluate(
    `isReinforcingDeclineAfterCloseout_("I'll keep your number just in case and for the future.", {})`
  ), false);
});

test('a substantive question still reopens after a completed coverage closeout', () => {
  const h = smsHarness({
    mailshake_status: 'H',
    ai_state: 'done',
    call_booking_status: 'closed_no_interest',
    response_status: 'I already have someone helping me.',
    conversation_summary: 'Agent already has help; closed out',
    history_json: JSON.stringify([{role: 'agent', text: 'I already have someone helping me.'}]),
  });
  const result = h.incoming('What is your fee?');
  assert.equal(result.should_reply, true);
  assert.match(result.reply_text, /\$5,?000/);
});

test('historical experience does not close an undecided current file', () => {
  const text = "So I've not decided which direction I'm gonna go on this. I have handled them on many occasions though that was during the great recession so I have not decided which direction but I'll keep your information";
  const {h, r} = answer(text);
  assert.equal(r.should_reply, true);
  assert.equal(r.lead_status, 'Y');
  assert.equal(r.conversation_done, false);
  assert.equal(r.handoff_needed, false);
  assert.match(r.reply_text, /lender paperwork, follow-up, and negotiations on this file/);
  assert.match(r.reply_text, /Would it help to see what I'd need to get started\?/);
  assert.equal(h.state.call_booking_status, 'interested_no_call');
  assert.equal(h.evaluate(`isCurrentFileDecisionUndecidedSignal_(${JSON.stringify(text)})`), true);
});

test('an explicit current provider still closes despite undecided wording', () => {
  const {r} = answer("I already have an attorney handling this file, but I haven't decided whether I should keep your information.");
  assert.equal(r.lead_status, 'O');
  assert.equal(r.conversation_done, true);
});

for (const text of ["What's the cost?", 'How much?', 'How much is your fee?', "What's your buyers fee?", 'What’s your buyer’s fee?', 'What is your flat buyer-paid fee?', 'What do you charge?', 'What does your service cost?', 'How much does the Buyer need to pay?', 'What work would you take off my plate and how much is the flat fee?']) {
  test(`amount question answered directly: ${text}`, () => {
    const {r} = answer(text);
    assert.equal(r.should_reply, true);
    assert.match(r.reply_text, /\$5,?000/);
    assert.match(r.reply_text, /paid only if\/when the deal closes/);
    assert.equal(r.handoff_needed, false);
  });
}

test('compound buyer-paid fee and timing question answers amount, duration invariance, and timing', () => {
  const {r} = answer('What is your flat buyer-paid fee, and is that the total fee regardless of how long the short-sale negotiation takes?');
  assert.match(r.reply_text, /\$5,?000/);
  assert.match(r.reply_text, /does not increase/);
  assert.match(r.reply_text, /60-90 days/);
});

test('payer, amount, and buyer concern are distinct questions, not a loop', () => {
  const h = smsHarness();
  assert.match(h.incoming('How do you get paid?').reply_text, /5,?000/);
  const r = h.incoming("Won't the buyer lower their offer because of that cost?");
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /buyer-paid fee covers Crisp's short-sale processing/);
  assert.equal(r.handoff_needed, false);
});

test('pending-only payer explanation does not advance fee history', () => {
  const {r} = answer('How do you get paid?', {}, {pendingFeeStage: 'initial_pending'});
  assert.match(r.reply_text, /5,?000/);
});

for (const text of ["I'm confused about how the buyer pays you", "What if the buyer won't pay the fee?", 'Will the buyer lower their offer because of the cost?']) {
  test(`buyer economics are answered without an automatic loop: ${text}`, () => {
    const h = smsHarness();
    h.incoming('What is your fee?');
    const r = h.incoming(text);
    assert.equal(r.should_reply, true);
    assert.equal(r.handoff_needed, false);
    assert.match(r.reply_text, /buyer-paid fee covers Crisp's short-sale processing/);
  });
}

test('existing provider and explicit refusal outrank Equator, including at cap', () => {
  for (const [text, expectedStatus] of [
    ['I have a negotiator handling this in Equator, thanks.', 'H'],
    ['No thanks, I handle Equator myself.', 'R'],
  ]) {
    for (const count of [0, 3]) {
      const {r} = answer(text, {auto_reply_count: count});
      assert.equal(r.lead_status, expectedStatus);
      assert.equal(r.handoff_needed, false);
      assert.equal(r.should_reply, count < 3);
    }
  }
});

test('not a short sale at cap still updates R without an extra SMS', () => {
  const {h, r} = answer('This is not a short sale', {auto_reply_count: 3});
  assert.equal(r.should_reply, false);
  assert.equal(h.state.mailshake_status, 'R');
  assert.equal(h.effects.length, 0);
});

test('negated rejection does not close and buyer-role answer is factual', () => {
  const {r} = answer("I'm not saying I'm not interested. So you bring the buyer?!");
  assert.equal(r.should_reply, true);
  assert.notEqual(r.lead_status, 'R');
  assert.match(r.reply_text, /don't bring the buyer/);
  assert.doesNotMatch(r.reply_text, /never any issue/);
});

for (const text of ['Who collects the documents?', 'How can you speed up the process?']) {
  test(`materials sanitizer preserves substantive answer: ${text}`, () => {
    const {r} = answer(text);
    assert.equal(r.should_reply, true);
    assert.match(r.reply_text, /documents/);
    assert.doesNotMatch(r.reply_text, /^I appreciate it/);
  });
}

test('supported multi-question answer covers location, fee, scope, and tenure', () => {
  const {r} = answer('Are you local? What do you do? What is your fee? How long have you handled short sales?');
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /Atlanta/);
  assert.match(r.reply_text, /paperwork/);
  assert.match(r.reply_text, /5,?000/);
  assert.match(r.reply_text, /15 years/);
});

test('email before deciding on call follows approval workflow without call consent', () => {
  const {h, r} = answer('Email me the details at taylor@example.com before I decide whether to schedule a call.');
  assert.equal(r.should_reply, true);
  assert.equal(r.reply_text, "Yes, I'll send it to taylor@example.com now.");
  assert.match(r.reply_text, /taylor@example.com/);
  assert.doesNotMatch(r.reply_text, /shortly|already sent|Thanks for sending/);
  assert.equal(r.handoff_needed, false);
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'email_approval', to: 'taylor@example.com'}]);
  assert.notEqual(h.state.call_booking_status, 'scheduled_callback');
});

test('information email acknowledgement speaks as the sender and preserves approval', () => {
  const {h, r} = answer(
    'I already have a company doing that but what is your fee for future deals. Also email me any information on your business ricardo@capitalrea.net'
  );
  assert.equal(r.should_reply, true);
  assert.equal(r.lead_status, 'O');
  assert.equal(r.reply_text,
    "Yes, I'll send it to ricardo@capitalrea.net now.");
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)),
    [{type: 'email_approval', to: 'ricardo@capitalrea.net'}]);
});

test('name requests use a first-person introduction without breaking prior courtesy detection', () => {
  const h = smsHarness();
  const r = h.incoming('What is your name and number?', {deliver: false});
  assert.equal(r.reply_text, 'My name is Yoni Kutler. You can call or text me at 404-300-9526 anytime.');
  assert.equal(h.evaluate('hasThirdPersonSelfReference_(' + JSON.stringify(r.reply_text) + ')'), false);
  const legacy = smsHarness({
    last_outbound_text: 'Yoni Kutler - 404-300-9526. You can call or text anytime.'
  });
  assert.equal(legacy.evaluate('lastOutboundWasYoniNameAndNumberReply_({...state})'), true);
});

test('business-card requests return a deterministic complete contact card without takeover', () => {
  const {h, r} = answer('Can you send me your business card and contact number?');
  assert.equal(r.handoff_needed, false);
  assert.match(r.reply_text, /Yoni Kutler/);
  assert.match(r.reply_text, /404-300-9526/);
  assert.match(r.reply_text, /yoni@crispshortsales\.com/);
  assert.match(r.reply_text, /crispshortsales\.com/);
  assert.equal(JSON.parse(h.state.history_json).at(-1).response_id, 'contact_card');
});

test('an agent offering to call later gets the number without a human takeover', () => {
  const {h, r} = answer('Can I call you tomorrow to discuss this?');
  assert.equal(r.handoff_needed, false);
  assert.equal(h.state.call_booking_status, 'interested_no_call');
  assert.match(r.reply_text, /404-300-9526/);
  assert.equal(JSON.parse(h.state.history_json).at(-1).response_id, 'caller_initiated_call_offer');
});

test('an agent promising to reach out gets a no-question acknowledgment without takeover', () => {
  const {h, r} = answer("Thank you for your information. I'll reach out to you soon.");
  assert.equal(r.reply_text, "Sounds good—I’ll be here when you’re ready.");
  assert.equal(r.handoff_needed, false);
  assert.equal(r.alert_needed, false);
  assert.equal(r.handoff_type || '', '');
  assert.equal(r.callback_time || '', '');
  assert.equal(h.state.call_booking_status, 'interested_no_call');
  assert.equal(JSON.parse(h.state.history_json).at(-1).response_id, 'self_initiated_contact_ack');
});

test('third-person self-reference is blocked at both reply and outbox boundaries', () => {
  const h = smsHarness();
  const draft = "I'll have Yoni review your file.";
  const guarded = h.evaluate('JSON.stringify(applyReplySanitizers_({reply_text:' +
    JSON.stringify(draft) + ', block_reply:false}, {...state}))');
  const decision = JSON.parse(guarded);
  assert.equal(decision.reply_text, '');
  assert.equal(decision.block_reply, true);
  assert.equal(decision.handoff_needed, true);
  assert.equal(decision.handoff_type, 'SPEAKER PERSPECTIVE REVIEW');

  const outbox = JSON.parse(h.evaluate('JSON.stringify(normalizeTaskerPayload_({should_reply:true, reply_text:' +
    JSON.stringify(draft) + '}))'));
  assert.equal(outbox.should_reply, false);
  assert.equal(outbox.speaker_perspective_blocked, true);
  assert.equal(outbox.reply_text, '');
  assert.equal(h.evaluate('hasThirdPersonSelfReference_("My name is Yoni Kutler.")'), false);
  assert.equal(h.evaluate('hasThirdPersonSelfReference_("Email me at yoni@crispshortsales.com.")'), false);
});

test('email missing collects address; future info with provider remains O', () => {
  assert.match(answer('Please send me some information').r.reply_text, /What's the best email for an overview/);
  const {r} = answer('I already have someone helping but email your information for the future', {email: 'future@example.com'});
  assert.equal(r.lead_status, 'O');
  assert.match(r.reply_text, /What's the best email/);
  assert.equal(Boolean(r.send_info_email), false);
  assert.doesNotMatch(r.reply_text, /future@example.com/);
});

test('failed approval enqueue cannot return a false email promise', () => {
  const h = smsHarness({}, {emailFailure: true});
  assert.throws(() => h.incoming('Email me at taylor@example.com'), /approval unavailable/);
  assert.equal(h.state.auto_reply_count, 0);
});

test('verified tenure + unknown recent count gets answer and named handoff', () => {
  const {h, r} = answer("What's your fee and how many short sales have you closed in the last six months?");
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /15 years/);
  assert.match(r.reply_text, /5,?000/);
  assert.match(r.reply_text, /(?:don't have|verify|confirm|check).{0,60}(?:count|number|figure)/i);
  assert.equal(r.handoff_needed, true);
  assert.equal(h.effects[0].reason, 'STATS QUESTION');
});

test('anaphoric completed-count question gets a candid answer-first handoff', () => {
  const {h, r} = answer('Sounds interesting. How many have you done?');
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /don't have a verified closed count/i);
  assert.match(r.reply_text, /over 15 years/i);
  assert.match(r.reply_text, /confirm the current figure/i);
  assert.equal(r.handoff_needed, true);
  assert.equal(h.effects[0].reason, 'STATS QUESTION');
});

test('configured verified completed count answers directly without takeover', () => {
  const h = smsHarness();
  h.evaluate('PropertiesService.getScriptProperties().setProperty("VERIFIED_CLOSED_COUNT", "247")');
  const r = h.incoming('How many have you done?');
  assert.equal(r.reply_text, "I've completed 247 short sales.");
  assert.equal(r.handoff_needed, false);
  assert.equal(h.effects.length, 0);
});

test('fee plus requested call may answer once, but never reopens old handoff', () => {
  const {h, r} = answer('What is your fee? Please call me tomorrow at 3 pm ET.');
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /5,?000/);
  assert.equal(r.handoff_needed, true);
  assert.match(h.state.callback_time, /Tomorrow.*3\s*pm.*ET/i);
  assert.equal(h.incoming('And how do you get paid?').should_reply, false);
  const locked = answer('What is your fee?', {human_override: 'TRUE', handoff_flag: 'TRUE', ai_state: 'handoff', conversation_summary: 'max replies reached'});
  assert.equal(locked.r.should_reply, false);
});

test('fee plus present help preserves an owner alert after the answer', () => {
  const {h, r} = answer('I need help. What is your fee?');
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /5,?000/);
  assert.equal(r.handoff_needed, true);
  assert.match(h.effects[0].reason, /FEE AND HELP/);
  assert.equal(h.state.human_override, 'TRUE');
});

test('open call-time plus fee question answers both and creates an unscheduled owner handoff', () => {
  const {h, r} = answer("This might be something we can talk about. When is a good time today to talk? If you don't charge for your services, how are you compensated?");
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /\$5000/);
  assert.match(r.reply_text, /what time works best for you/i);
  assert.equal(r.handoff_needed, true);
  assert.equal(h.effects[0].type, 'handoff');
  assert.equal(h.effects[0].reason, 'HOT LEAD - FEE AND CALL INTEREST');
  assert.equal(h.state.call_booking_status, 'interested_no_call');
  assert.equal(h.state.callback_time || '', '');
  assert.equal(h.state.callback_requested, 'no');
});

test('FHA fee plus a callback keeps timing and answers business details without a program claim', () => {
  const {h, r} = answer("I'm up for a call tomorrow morning after 10. Please some same your website, your business name, and instructions on how you get paid. Also, with an FHA. It has to be a set price, not a percentage.");
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /Crisp Short Sales.*\$5,000.*buyer at closing.*crispshortsales\.com.*review the FHA\/HUD/);
  assert.doesNotMatch(r.reply_text, /no extra money|ensure approval/i);
  assert.equal(h.effects[0].reason, 'HOT LEAD - FEE AND CALL INTEREST');
  assert.match(h.state.callback_time, /tomorrow morning after 10/i);
});

test('ordinary deal numbers are not an unsupported performance-stats question', () => {
  const h = smsHarness();
  const ordinary = "The title company gave me your numbers. If the numbers work out, I'll reach out.";
  assert.equal(h.evaluate(`isUnsupportedPerformanceStatsQuestionSignal_(${JSON.stringify(ordinary)})`), false);
  assert.equal(h.evaluate('isUnsupportedPerformanceStatsQuestionSignal_("What are your success numbers?")'), true);
});

test('callback keeps the date, timing qualifier, and timezone', () => {
  const {h, r} = answer('What is your fee? Call me tomorrow after 2 PM Eastern.');
  assert.equal(r.handoff_needed, true);
  assert.match(h.state.callback_time, /Tomorrow after 2\s*pm Eastern/i);
});

test('dot-delimited callback preserves minutes without treating prices or versions as times', () => {
  const {h, r} = answer('Hi Yes, can you call me around 3.30?');
  assert.equal(r.handoff_needed, true);
  assert.equal(h.state.callback_time, 'around 3:30');
  assert.equal(h.evaluate('extractCompleteCallbackTiming_("Call me tomorrow after 3.30 PM Eastern")'), 'Tomorrow after 3:30 pm Eastern');
  for (const text of ['The fee is $3.30', 'Call me about the $3.30 fee', 'Call me about version 3.30.1', 'Can you call me around 3.90?']) {
    assert.doesNotMatch(h.evaluate(`extractCompleteCallbackTiming_(${JSON.stringify(text)})`), /3:(?:30|90)/);
  }
});

test('compact same-day callback outranks the auto-reply cap, persists timing, and cancels a queued voice retry', () => {
  const {h, r} = answer('can we talk at 430pm?', {
    auto_reply_count: 3,
    call_eligible: 'yes',
    call_time_bucket: 'voice_call_2_due',
    call_scheduled_for: '2026-09-22T13:00:00Z',
  });
  assert.equal(r.should_reply, false);
  assert.equal(r.reply_text, '');
  assert.equal(r.handoff_needed, true);
  assert.equal(r.reason, 'Scheduled callback timing captured before handoff');
  assert.equal(h.state.call_booking_status, 'scheduled_callback');
  assert.equal(h.state.callback_requested, 'yes');
  assert.equal(h.state.callback_time, '4:30 pm');
  assert.equal(h.state.call_eligible, '');
  assert.equal(h.state.call_time_bucket, '');
  assert.equal(h.state.call_scheduled_for, '');
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'handoff', reason: 'SCHEDULED CALLBACK'}]);
});

test('compact clock parser rejects impossible times and phone-number suffixes', () => {
  const h = smsHarness();
  assert.equal(h.evaluate('extractSameDayCallbackReference_("can we talk at 1360pm?")'), '');
  assert.equal(h.evaluate('isSchedulingSignal_("can we talk at 1360pm?")'), false);
  assert.equal(h.evaluate('extractSameDayCallbackReference_("call me at 9109653013")'), '');
});

test('a time-only post-handoff update preserves owner context without silently changing callback state', () => {
  const {h, r} = answer('1:00 PM', {
    human_override: 'TRUE',
    handoff_flag: 'TRUE',
    ai_state: 'handoff',
    call_booking_status: 'scheduled_callback',
    callback_requested: 'yes',
    callback_time: '5:00 PM',
  });
  assert.equal(r.should_reply, false);
  assert.equal(r.callback_updated, false);
  assert.equal(r.handoff_type, 'HUMAN HANDOFF UPDATE');
  assert.equal(h.state.callback_time, '5:00 PM');
  assert.equal(h.state.callback_requested, 'yes');
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'handoff', reason: 'HUMAN HANDOFF UPDATE'}]);
});

test('future callback outranks unavailable-right-now language', () => {
  const h = smsHarness();
  const decision = h.incoming('Lets talk tomorrow im out right now with family', {
    receivedAt: '9-26-26 18.55'
  });

  assert.equal(h.state.call_booking_status, 'scheduled_callback');
  assert.equal(h.state.callback_time, 'September 27, 2026');
  assert.equal(decision.handoff_needed, true);
  assert.equal(decision.reply_text, 'No problem. What time September 27, 2026 works best for a quick call?');
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'handoff', reason: 'SCHEDULED CALLBACK'}]);
  assert.equal(h.evaluate('isFutureCallbackWhileUnavailableNowSignal_("I am free right now")'), false);
  assert.equal(h.evaluate('isFutureCallbackWhileUnavailableNowSignal_("Call me now")'), false);
  assert.equal(h.evaluate('isImmediateCallSignal_("Call me now")'), true);
});

test('named future day outranks generic right-now phrase from Karla case', () => {
  const h = smsHarness();
  const decision = h.incoming("I'm in class right now but tomorrow we can talk", {
    receivedAt: '9-29-26 17.23'
  });
  assert.equal(h.state.call_booking_status, 'scheduled_callback');
  assert.equal(h.state.callback_time, 'Tomorrow');
  assert.equal(decision.reply_text, 'Sounds good. What time works best for you?');
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'handoff', reason: 'SCHEDULED CALLBACK'}]);
});

test('unquoted doubled reaction is suppressed only for exact outbound copies', () => {
  const outbound = 'Thank you for getting back to me. If you ever need short sale help, please keep me in mind.';
  const h = smsHarness({last_outbound_text: outbound});
  const doubled = `Liked ${outbound} to ${outbound}`;
  assert.equal(h.evaluate(`isSmsReactionToLastOutbound_(${JSON.stringify(doubled)}, ${JSON.stringify({last_outbound_text: outbound})})`), true);
  assert.equal(h.incoming(doubled).should_reply, false);
  assert.equal(h.evaluate(`isSmsReactionToLastOutbound_(${JSON.stringify(`Liked ${outbound} to Can you call me tomorrow?`)}, ${JSON.stringify({last_outbound_text: outbound})})`), false);
});

test('leading to plus the exact latest outbound is a silent transport artifact', () => {
  const outbound = "I don't provide general transaction coordination. I handle the lender-side short-sale paperwork, calls, follow-up, and negotiations through approval.";
  const h = smsHarness({last_outbound_text: outbound});
  const r = h.incoming(`to ${outbound}`);
  assert.equal(r.should_reply, false);
  assert.equal(r.handoff_needed, false);
  assert.equal(h.effects.length, 0);
  assert.equal(h.evaluate(`isSmsReactionToLastOutbound_(${JSON.stringify(`to ${outbound}`)}, ${JSON.stringify({last_outbound_text: outbound})})`), true);
  assert.equal(h.evaluate(`isSmsReactionToLastOutbound_(${JSON.stringify(`to ${outbound} Please call me`)}, ${JSON.stringify({last_outbound_text: outbound})})`), false);
});

test('standalone flattened reaction tolerates transport punctuation loss before callback routing', () => {
  const outbound = "Sure, I'll call you Wednesday around 1. Thanks!";
  const h = smsHarness({
    last_outbound_text: outbound,
    human_override: 'TRUE',
    ai_state: 'handoff',
    handoff_flag: 'TRUE',
    call_booking_status: 'scheduled_callback',
    callback_time: 'Wednesday around 1',
  });
  const r = h.incoming('to Sure Ill call you Wednesday around 1 Thanks', {deliver: false});
  assert.equal(r.reaction, true);
  assert.equal(r.should_reply, false);
  assert.equal(r.handoff_needed, false);
  assert.equal(h.effects.length, 0);
});

test('seller and buyer representation is not lender-side processor coverage', () => {
  const text = "I'm handling both the Seller and Buyer side. You are more than welcome to submit offers. The sooner this sells the better.";
  const {h, r} = answer(text);
  assert.equal(h.evaluate(`isSellerBuyerRepresentationOnlySignal_(${JSON.stringify(text)})`), true);
  assert.equal(h.evaluate(`isAlreadyHandledSignal_(${JSON.stringify(text)})`), false);
  assert.equal(r.lead_status, 'Y');
  assert.equal(r.conversation_done, false);
  assert.equal(r.handoff_needed, false);
  assert.match(r.reply_text, /don't represent a buyer or submit offers/i);
  assert.match(r.reply_text, /lender-side short-sale paperwork/i);

  const covered = answer('I represent the seller and buyer, and I already have a short sale negotiator handling the file.').r;
  assert.equal(covered.conversation_done, true);
  assert.equal(covered.lead_status, 'H');
});

test('lender or agent questions get one plain-English bank-side role explanation', () => {
  for (const message of ['Are you a lender?', 'Are you a lender or an agent?', 'Are you a real estate agent?']) {
    const {r} = answer(message);
    assert.equal(r.should_reply, true);
    assert.equal(r.handoff_needed, false);
    assert.match(r.reply_text, /neither the lender nor the listing agent/);
    assert.match(r.reply_text, /third-party short-sale negotiator/);
    assert.match(r.reply_text, /work with the bank/);
    assert.match(r.reply_text, /buyer pays my fee at closing/);
  }
});

test('explicit confusion after the old role answer is rephrased instead of repeated', () => {
  const {r} = answer('Not sure I understand', {
    last_outbound_text: "No, I'm not a lender. I handle the lender-side short-sale work: the paperwork, calls, follow-up, and negotiations through approval and closing."
  });
  assert.equal(r.should_reply, true);
  assert.equal(r.handoff_needed, false);
  assert.match(r.reply_text, /neither the lender nor the listing agent/);
  assert.match(r.reply_text, /you keep the listing and client relationship/);
});

test('self-duplicated reaction is silent under human takeover without last outbound evidence', () => {
  const artifact = 'Loved Yes I can do that. Ill update the invite to Yes I can do that. Ill update the invite';
  const h = smsHarness({
    last_outbound_text: '', human_override: 'TRUE', handoff_flag: 'TRUE', ai_state: 'handoff'
  });
  const r = h.incoming(artifact);
  assert.equal(h.evaluate(`isSelfDuplicateSmsReactionArtifact_(${JSON.stringify(artifact)})`), true);
  assert.equal(h.evaluate(`isSelfDuplicateSmsReactionArtifact_(${JSON.stringify('Loved Yes I can do that to Please call me tomorrow')})`), false);
  assert.equal(r.should_reply, false);
  assert.equal(r.handoff_needed, false);
  assert.equal(h.effects.length, 0);
});

test('amount plus buyer concern answers both questions', () => {
  const {r} = answer('What is your fee, and what if the buyer cannot afford it?');
  assert.equal(r.should_reply, true);
  assert.equal(r.handoff_needed, false);
  assert.match(r.reply_text, /5,?000/);
  assert.match(r.reply_text, /buyer-paid fee covers Crisp's short-sale processing/);
});

test('existing first-fee-after-closeout cap exception also covers a compound question', () => {
  const {r} = answer('Are you local? What do you do? What is your fee?', {
    auto_reply_count: 3, mailshake_status: 'O', ai_state: 'done',
    last_outbound_text: 'Ok, no problem. Please keep me in mind.'
  });
  assert.equal(r.should_reply, true);
  assert.equal(r.lead_status, 'O');
  assert.match(r.reply_text, /5,?000/);
  assert.match(r.reply_text, /Atlanta/);
  assert.match(r.reply_text, /paperwork/);
});

test('agreement request preserves specific document handoff and existing cap exception', () => {
  const h = smsHarness({auto_reply_count: 3});
  const message = 'Please email me the current agreement and fee schedule at taylor@example.com.';
  const r = h.incoming(message, {deliver: false, messageId: 'documents-new'});
  assert.equal(r.should_reply, true);
  assert.equal(r.handoff_needed, true);
  assert.match(r.reply_text, /agreement and fee schedule/);
  assert.match(h.effects[0].reason, /DOCUMENTS/);
  assert.equal(h.effects.some(effect => effect.type === 'email_approval'), false);
  const outbox = ['', 'queued', 'request-docs', 'documents-new', h.state.phone, r.reply_text, message];
  assert.equal(h.evaluate(`getPendingSmsStaleReason_(${JSON.stringify(outbox)})`), '');
});

test('auction deadline is a review, never callback or generic timeline', () => {
  const {h, r} = answer('The auction is tomorrow at 3 pm. Can you stop it?');
  assert.equal(r.handoff_needed, true);
  assert.notEqual(h.state.call_booking_status, 'scheduled_callback');
  assert.doesNotMatch(r.reply_text || '', /60-90/);
  assert.match(h.effects[0].reason, /DEADLINE|AUCTION/);
});

test('failed prior processor gets acknowledgment and a concrete scope', () => {
  const {r} = answer('The last company took 2% and did nothing. I did all the work. What would you do differently?');
  assert.equal(r.should_reply, true);
  assert.match(r.reply_text, /why you'd be cautious/);
  assert.match(r.reply_text, /paperwork, calls, follow-up, and negotiations/);
});

test('opt out remains silent and immediate', () => {
  const {r} = answer('Please remove me from your database');
  assert.equal(r.should_reply, false);
  assert.equal(r.lead_status, 'R');
});

test('standalone trailing stop dominates an earlier self-handler decline', () => {
  const {r} = answer("Thanks for inquiring but I'm going to work this deal on my own. Stop");
  assert.equal(r.should_reply, false);
  assert.equal(r.lead_status, 'R');
  assert.equal(r.conversation_done, true);
  assert.equal(r.handoff_needed, false);
});

test('an unmonitored inbox phone-menu notice is silent and never becomes a lead handoff', () => {
  const {h, r} = answer(
    'This inbox is not monitored. Please call our office and select option 2 to leave a voicemail.',
    {auto_reply_count: 3, call_booking_status: 'not_requested'}
  );
  assert.equal(r.should_reply, false);
  assert.equal(r.handoff_needed, false);
  assert.equal(h.state.call_booking_status, 'not_requested');
  assert.equal(h.state.human_override, 'FALSE');
  assert.equal(h.effects.length, 0);
});

test('a categorical buyer-fee rejection closes at the reply cap without owner takeover', () => {
  const {h, r} = answer(
    'No buyer will pay 5k to get someone else to do what their agent can do!',
    {auto_reply_count: 3, call_booking_status: 'not_requested'}
  );
  assert.equal(r.lead_status, 'R');
  assert.equal(r.conversation_done, true);
  assert.equal(r.handoff_needed, false);
  assert.equal(r.should_reply, false);
  assert.equal(h.state.call_booking_status, 'closed_no_interest');
  assert.equal(h.state.human_override, 'FALSE');
  assert.equal(h.effects.length, 0);
});

test('clear renewed interest after opt-out alerts owner once while bot stays silent and opt-out stays authoritative', () => {
  const h = smsHarness({
    mailshake_status: 'R', human_override: 'TRUE', ai_state: 'done',
    handoff_flag: 'FALSE', call_booking_status: 'closed_no_interest',
    response_status: 'STOP', conversation_summary: 'Opt-out / stop request'
  });
  const first = h.incoming("Shoot me the info and I'll review");
  assert.equal(first.should_reply, false);
  assert.equal(first.handoff_needed, true);
  assert.equal(h.state.mailshake_status, 'R');
  assert.equal(h.state.ai_state, 'done');
  assert.equal(h.state.call_booking_status, 'closed_no_interest');
  assert.deepEqual(JSON.parse(JSON.stringify(h.effects)), [{type: 'handoff', reason: 'POST-OPT-OUT RENEWED INTEREST'}]);
  const second = h.incoming('Please send me the information');
  assert.equal(second.should_reply, false);
  assert.equal(second.handoff_needed, false);
  assert.equal(h.effects.length, 1);
});

test('new-handoff answer survives outbox checks only for that exact inbound and destination', () => {
  const h = smsHarness();
  const message = 'What is your fee? Please call me tomorrow at 3 pm ET.';
  const r = h.incoming(message, {deliver: false, messageId: 'handoff-new'});
  assert.equal(r.should_reply, true);
  const row = ['', 'queued', 'request-test', 'handoff-new', h.state.phone, r.reply_text, message];
  const stale = v => h.evaluate(`getPendingSmsStaleReason_(${JSON.stringify(v)})`);
  assert.equal(stale(row), '');
  assert.equal(stale(row.map((v, i) => i === 3 ? 'different-inbound' : v)), 'Human takeover is active');
  assert.equal(stale(row.map((v, i) => i === 5 ? 'different reply' : v)), 'Human takeover is active');
  assert.equal(stale(row.map((v, i) => i === 4 ? '2025550199' : v)), 'CRM row no longer matches destination');
  h.evaluate("applyOverrideCoreV11_('2025550101', 'TRUE')");
  assert.equal(stale(row), 'Human takeover is active');
});

test('an expired new-handoff permission cannot cause a late automatic reply', () => {
  const h = smsHarness();
  const message = 'What is your fee? Please call me.';
  const r = h.incoming(message, {deliver: false, messageId: 'handoff-expired'});
  const key = 'SMS_NEW_HANDOFF_REPLY_V1_2025550101';
  const permit = JSON.parse(h.props.getProperty(key));
  h.props.setProperty(key, JSON.stringify({...permit, expires_at: 1}));
  assert.equal(h.evaluate(`getPendingSmsStaleReason_(${JSON.stringify(['', 'queued', 'r', 'handoff-expired', h.state.phone, r.reply_text, message])})`), 'Human takeover is active');
});

test('a question at the normal reply cap hands off without creating a send permission', () => {
  const {h, r} = answer('What is your fee? Please call me tomorrow at 3 pm ET.', {auto_reply_count: 3});
  assert.equal(r.should_reply, false);
  assert.equal(h.props.getProperty('SMS_NEW_HANDOFF_REPLY_V1_2025550101'), null);
  assert.equal(h.effects[0].type, 'handoff');
});

test('delivered response IDs survive wording differences without relying on queued text', () => {
  const h = smsHarness({last_outbound_text: 'A prior approved version of the explanation.',
    history_json: JSON.stringify([{role: 'assistant', text: 'A prior approved version of the explanation.', response_id: 'self_handling_value', receipt_id: 'delivered'}])});
  assert.equal(h.incoming('I am handling it myself').lead_status, 'R');
  const fee = smsHarness({history_json: JSON.stringify([{role: 'assistant', text: 'Legacy exact price.', response_id: 'fee_specific', receipt_id: 'delivered'}])});
  assert.equal(fee.incoming('How much is the fee?').handoff_needed, true);
});

test('new questions and manual locks still outrank a courteous refusal fragment', () => {
  for (const message of ["I'm handling it myself, but how much is your fee?", "Thanks for reaching out. Who collects the documents?"]) {
    const {r} = answer(message);
    assert.equal(r.should_reply, true);
    assert.doesNotMatch(r.reply_text, /^Ok, no problem/);
    assert.equal(answer(message, {human_override: 'TRUE'}).r.should_reply, false);
  }
});

test('receipt ledger records delivered response ID once, atomically with reply count', () => {
  const h = smsHarness();
  const r = h.incoming('What is your fee?', {deliver: false, messageId: 'fee-ledger'});
  assert.equal(h.state.auto_reply_count, 0);
  assert.equal(JSON.parse(h.state.history_json).some(entry => entry.role === 'assistant'), false);
  h.evaluate(`
    var ledgerHeaders = [...new Set([...Object.values(HEADERS), ...Object.keys(state)])];
    getSheet_ = () => ({
      getLastColumn: () => ledgerHeaders.length,
      getRange: (row) => ({
        getValues: () => [row === 1 ? ledgerHeaders : ledgerHeaders.map(key => state[key])],
        setValues: rows => ledgerHeaders.forEach((key, index) => {state[key] = rows[0][index];})
      })
    });
  `);
  const receipt = {phone: h.state.phone, reply_text: r.reply_text,
    sent_at: '2026-09-12T18:00:00.000Z', message_id: 'fee-ledger',
    request_id: 'verified-request', lease_token: 'verified-lease'};
  const apply = () => h.evaluate(`handleReplySent_(${JSON.stringify(receipt)})`);
  assert.equal(apply().ok, true);
  const delivered = JSON.parse(h.state.history_json).filter(entry => entry.role === 'assistant');
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].response_id, 'fee_specific');
  assert.ok(delivered[0].receipt_id);
  assert.equal(h.state.auto_reply_count, 1);
  assert.equal(apply().duplicate, true);
  assert.equal(h.state.auto_reply_count, 1);
  assert.equal(JSON.parse(h.state.history_json).filter(entry => entry.role === 'assistant').length, 1);
});
