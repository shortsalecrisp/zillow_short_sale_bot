import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { opening, bridge } from './elevenLabsOutreachPrompt.mjs';

export const currentRootHash = '81d0544201fb455fb5992d8b87144991f2185657f09535c6e79a5f8cbe62de9a';
export const shortOpening = 'Hi, I’m {{assistantName}}, Crisp Short Sales’ AI assistant. Are you the listing agent for {{streetAddress}}?';
export const shortBridge = 'Would help with the lender calls or paperwork be useful on this one?';
const pilot = '{{shortOpeningPilotArm}}';
const offer = 'Yoni is our short-sale negotiator. Would you like me to see if he can join us now?';
const humanRequest = 'For an explicit live request for a human, acknowledge it immediately and offer once: "' + offer +
  '" Wait for clear live-now consent to that offer. Do not repeat the listing check or pitch first.';
const transferFailure = 'A tool error, timeout, missing result, or declined check cannot authorize a transfer. Say once "I couldn’t reach Yoni right now" and wait for their choice. Never say you are connecting before current accepted availability and current caller consent. New questions, stop requests and contact preferences win.';
const shortFee = 'The fee is five thousand dollars, paid by the buyer at closing if the sale closes. You and the seller don’t pay it.';
const rootHash = text => createHash('sha256').update(text).digest('hex');

function replaceExact(text, oldText, replacement) {
  assert.equal(text.split(oldText).length, 2, 'Expected one canonical instruction');
  return text.replace(oldText, () => replacement);
}

function pilotText(text) {
  return text
    .replaceAll('"' + opening + '"', () => '"' + opening + '" (only if ' + pilot + ' equals short, say "' + shortOpening + '" instead)')
    .replaceAll('"' + bridge + '"', () => '"' + bridge + '" (only if ' + pilot + ' equals short, say "' + shortBridge + '" instead)');
}

export function applyCallReviewPrompt(agent, approvedFeeText) {
  const next = structuredClone(agent);
  const root = next.conversation_config.agent.prompt;
  assert.equal(rootHash(root.prompt), currentRootHash, 'R39 prompt does not match its approved root');
  const listener = next.workflow.nodes.opening_listener.conversation_config.agent.prompt;
  const main = next.workflow.nodes.main_conversation;
  const recovery = next.workflow.nodes.short_listing_recovery.conversation_config.agent.prompt;
  const fallback = next.workflow.nodes.callback_after_unavailable;
  assert.ok(listener.prompt.startsWith(root.prompt + '\n\n[CRISP_OPENING_HANDOFF_POLICY]'));
  const listenerSuffix = listener.prompt.slice(root.prompt.length);
  root.prompt = replaceExact(root.prompt,
    'If they want a real person instead of an AI, use the single live-transfer invitation, identifying Yoni first if needed.',
    humanRequest);
  root.prompt = replaceExact(root.prompt,
    'After answering pending questions, offer once when the caller wants help or a person.',
    'For an explicit live request for a human, use the immediate human-request instruction above. After answering pending questions, otherwise offer once when the caller wants help.');
  root.prompt = replaceExact(root.prompt,
    'Never say "Please hold while I connect you" before actual accepted approval.',
    transferFailure);
  root.prompt = replaceExact(root.prompt, approvedFeeText, shortFee);
  root.prompt = pilotText(root.prompt);
  listener.prompt = root.prompt + pilotText(listenerSuffix);
  main.additional_prompt = pilotText(main.additional_prompt) + '\n' + humanRequest + ' ' + transferFailure;
  recovery.prompt = pilotText(recovery.prompt) + '\n' + humanRequest;
  fallback.additional_prompt = replaceExact(fallback.additional_prompt,
    'If the caller has not chosen another next step, say once: "He isn\'t available right now. Would you like me to request a callback?" Then wait.',
    'If the caller has not chosen another next step, say once: "I couldn’t reach Yoni right now." Then wait for their choice.');
  fallback.additional_prompt = replaceExact(fallback.additional_prompt,
    'Only a clear yes to that callback offer allows asking their preferred time.',
    'Only an explicit callback request allows asking their preferred time.');
  const placeholders = next.conversation_config.agent.dynamic_variables.dynamic_variable_placeholders;
  assert.equal(Object.hasOwn(placeholders, 'shortOpeningPilotArm'), false);
  placeholders.shortOpeningPilotArm = 'outside';
  for (const text of [root.prompt, listener.prompt, main.additional_prompt, recovery.prompt]) {
    assert.ok(text.includes(shortOpening), 'A live opening override was missed');
  }
  assert.ok(root.prompt.includes(shortBridge)&&listener.prompt.includes(shortBridge)&&main.additional_prompt.includes(shortBridge));
  return next;
}
