import assert from 'node:assert/strict';
import { sha256 } from './syncElevenLabsPromptOnly.mjs';

// R38 contains the business prompt twice and three additional opening policies.
// Edit only those exact text fields. Preserve tools, edges and all other settings.
const previous = '7263d92e31a0759b2fa2e0a497c2f9673d86fdffd765e00208df4ed3f1f62461';
const full = 'Hi, this is {{assistantName}} with Crisp Short Sales. We help with short-sale lender paperwork. Is {{streetAddress}} your listing?';
const screened = 'Hi, {{assistantName}} with Crisp Short Sales. Is {{streetAddress}} your listing?';
const question = 'Is {{streetAddress}} your listing?';
const needs = 'Would help with lender paperwork or calls be useful for this listing?';
const offer = 'Would you like me to see if Yoni, our short-sale specialist, can join this call now?';
export const opening = 'Hi, this is {{assistantName}}, the AI assistant at Crisp Short Sales. Are you the listing agent for {{streetAddress}}?';
export const listingCheck = 'Are you the listing agent for {{streetAddress}}?';
export const bridge = 'I work with Yoni Kutler, our short-sale negotiator. He handles the lender calls and paperwork at no cost to you or the seller. Would that help on this one?';
export const invitation = 'Would you like me to see if Yoni can join us now?';
const accepted = 'Offer Yoni once under the base prompt, without repeating the pitch. If the caller mentions trouble with the bank, use the problem-specific branch first.';
const rootChanges = [
  [full, opening],
  ['A new listener gets "' + screened + '"', 'A new listener gets the same AI introduction and listing question'],
  ['"I\'m here. ' + needs + '"', '"I\'m here. Would that help on this one?"'],
  ['Say exactly: "' + needs + '"', 'For a plain confirmation say exactly: "' + bridge + '"'],
  ['A clear yes to "' + needs + '" is durable interest until explicit rejection or opt-out. Explain: "We help collect the documents and follow up with the lender, so you can stay focused on the sale." Then make the single live-Yoni-now offer and wait.',
   'A clear yes to "Would that help on this one?" is durable interest until explicit rejection or opt-out. Make the single live-Yoni-now offer without repeating the pitch and wait. If they express possible interest and mention lender trouble without details, ask once: "What\'s been holding things up?" Wait for their answer. For repeated document requests: "Yoni can help find out why the bank keeps asking for the same paperwork. Would you like me to see if he can join us now?" Otherwise use their stated issue briefly without guessing or promising a result. Do not ask about an issue already explained.'],
  ['First identify Yoni as Crisp Short Sales\' short sale specialist', 'First identify Yoni as Crisp Short Sales\' short-sale negotiator'],
  ['If they want a real person instead of an AI, say:\n"Totally fair. ' + offer + '"',
   'If they want a real person instead of an AI, use the single live-transfer invitation, identifying Yoni first if needed.'],
  ['After answering pending questions, offer once when the caller wants help or a person:\n"' + offer + '"',
   'After answering pending questions, offer once when the caller wants help or a person. If Yoni is new to this listener, first say "Yoni Kutler is our short-sale negotiator."\n"' + invitation + '"'],
];

function edit(source, changes, undo = false) {
  let result = source;
  for (const [a,b,expected=1] of changes) {
    const [from,to] = undo ? [b,a] : [a,b];
    assert.equal(result.split(from).length - 1, expected, 'Unexpected number of prompt fragments for '+from);
    result = result.replaceAll(from, () => to);
  }
  return result;
}

export function previousBusinessPrompt(text) {
  const original = edit(text, [...rootChanges].reverse(), true);
  assert.equal(sha256(original), previous);
  return original;
}

function migrateOpening(text, fullCount, screenedCount, bareCount, countPolicy, repeatNeeds) {
  const updated = edit(text, [
    [full, opening, fullCount],
    [screened, opening, screenedCount],
    [question, listingCheck, bareCount],
    ['"I\'m here. ' + needs + '"', '"I\'m here. Would that help on this one?"', repeatNeeds],
    ['If that new reply contains no question, correction, hearing issue or requested next step, say exactly: "' + needs + '"',
      'On plain listing confirmation with no question, correction, hearing issue, refusal or requested next step, say exactly: "' + bridge + '"', countPolicy],
    ['Briefly explain what Crisp handles, then use the base prompt\'s single explicit live-Yoni-now offer and wait.', accepted, countPolicy],
  ]);
  assert(!updated.includes(needs));
  return updated;
}

export function applyOutreachPrompt(agent) {
  const next = structuredClone(agent);
  const business = next.conversation_config.agent.prompt;
  const { opening_listener, main_conversation, short_listing_recovery } = next.workflow.nodes;
  const listener = opening_listener.conversation_config.agent.prompt;
  const recovery = short_listing_recovery.conversation_config.agent.prompt;
  const oldRoot = business.prompt;
  assert.equal(sha256(oldRoot), previous);
  assert(listener.prompt.startsWith(oldRoot+'\n\n[CRISP_OPENING_HANDOFF_POLICY]'));
  business.prompt = edit(oldRoot, rootChanges);
  listener.prompt = business.prompt + migrateOpening(listener.prompt.slice(oldRoot.length),3,2,1,1,1);
  main_conversation.additional_prompt = migrateOpening(main_conversation.additional_prompt,2,0,0,1,0);
  recovery.prompt = migrateOpening(recovery.prompt,1,2,1,0,1);
  return next;
}
