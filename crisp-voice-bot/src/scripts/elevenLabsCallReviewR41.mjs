import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';

const baseRootHash = '0ad6c0f730959884d4f6853ee8817e7c4ab777c2d5dbd2c8b0fc430b24e75437';
const feeAnswer = '- Cost / exact amount: "The fee is five thousand dollars, paid by the buyer at closing if the sale closes. You and the seller don’t pay it." Give this complete answer, then wait. Do not append a Yoni offer, qualification question, or transfer pitch. Never describe the service simply as free or volunteer the fee answer when it was not asked.';
const feePolicy = 'Fee questions or follow-ups: answer and wait, even after prior interest. No transfer, callback, or pitch. For an explicit request to speak to Yoni now, confirm live permission once. For an email request, confirm the address and use the information-only path. Answer other pending questions.';
const whoPays = '- Who pays, including "I only asked who pays the fee": "The buyer typically pays the flat fee, only if the deal closes." If another question or request accompanies it, address that too.';
const buyerBudget = '- Buyer budget or offer: "It can affect the buyer\'s total budget. Yoni can explain the fee and offer structure before you decide." Do not promise an unchanged offer, lender net, commission, or approval.';

const waitNode = 'mailbox_unknown_carrier_wait';
const liveEdge = 'mailbox_unknown_live_turn';
const recheckEdge = 'mailbox_unknown_fresh_carrier_prompt';
const carrierCondition = 'A NEW complete prerecorded carrier prompt to record after the tone arrived after entering this wait, following a completed recorded message invitation (which may offer text as an alternative). Includes a complete "I couldn\'t hear you. Please try again. At the tone, please record your message" carrier prompt, including its finished hang-up/options instruction. Reenter the authenticated mailbox check silently. Never use a clipped prompt, timer, tool result, silence, active hold, or prompt already processed. A genuine live interruption, preference, opt-out, cancellation, answer to a pending question, or takeover goes to the live edge first. Do not retry native voicemail after any earlier native voicemail attempt.';

function replaceExact(text, before, after) {
  assert.equal(text.split(before).length, 2, 'Expected one pinned prompt clause');
  return text.replace(before, () => after);
}

export function applyCallReviewR41(agent) {
  const next = structuredClone(agent);
  const root = next.conversation_config.agent.prompt;
  const original = root.prompt;
  assert.equal(createHash('sha256').update(original).digest('hex'), baseRootHash, 'Unexpected R40 root');
  const { nodes, edges } = next.workflow;
  const listener = nodes.opening_listener.conversation_config.agent.prompt;
  assert.ok(listener.prompt.startsWith(original + '\n\n[CRISP_OPENING_HANDOFF_POLICY]'));
  const suffix = listener.prompt.slice(original.length);
  root.prompt = replaceExact(original, feeAnswer,
    feeAnswer.replace('Give this complete answer, then wait. Do not append a Yoni offer, qualification question, or transfer pitch.', feePolicy));
  root.prompt = replaceExact(root.prompt, whoPays,
    '- Who pays: "The buyer pays the flat fee at closing, only if the deal closes."');
  root.prompt = replaceExact(root.prompt, buyerBudget,
    buyerBudget.replace(' Yoni can explain the fee and offer structure before you decide.', ''));
  root.prompt = replaceExact(root.prompt, 'For an accompanying question, answer first; defer the offer until resolved.',
    'Answer accompanying questions first; the no-offer fee rule below takes priority.');
  listener.prompt = root.prompt + suffix;
  nodes.main_conversation.additional_prompt += '\n' + feePolicy;

  // Do not change general terminal wait, or add a reverse edge to the same
  // dispatch node. This wait can recheck once; an uncertain recheck stays held.
  assert.equal(Object.hasOwn(nodes, waitNode), false);
  assert.equal(Object.hasOwn(edges, liveEdge), false);
  assert.equal(Object.hasOwn(edges, recheckEdge), false);
  const wait = nodes.terminal_guard_wait;
  const live = edges.terminal_wait_new_turn;
  assert.deepEqual(wait.edge_order, ['terminal_wait_new_turn']);
  assert.equal(edges.mailbox_dispatch_unknown.target, 'terminal_guard_wait');
  assert.equal(edges.mailbox_recheck_hold.target, 'terminal_guard_wait');
  assert.equal(nodes.mailbox_guard_recheck.type, 'tool');
  nodes[waitNode] = {
    ...structuredClone(wait),
    position: { x: wait.position.x + 240, y: wait.position.y },
    edge_order: [liveEdge, recheckEdge],
  };
  nodes[waitNode].conversation_config.agent.prompt.prompt +=
    '\nOn a fresh complete carrier prompt after a completed recorded message invitation, use the mailbox recheck edge silently. Ask no question and leave no voicemail in this wait. A live turn keeps priority.';
  edges.mailbox_dispatch_unknown.target = waitNode;
  edges[liveEdge] = { ...structuredClone(live), source: waitNode };
  edges[recheckEdge] = { ...structuredClone(live), source: waitNode, target: 'mailbox_guard_recheck' };
  edges[recheckEdge].forward_condition.condition = carrierCondition;
  const pairs = Object.values(edges).map(e => [e.source, e.target].sort().join(':'));
  assert.equal(new Set(pairs).size, pairs.length, 'Duplicate node pair');
  return next;
}

export function assertOnlyCallReviewR41Fields(before, after) {
  const restored = structuredClone(after);
  restored.conversation_config.agent.prompt.prompt = before.conversation_config.agent.prompt.prompt;
  const { nodes, edges } = restored.workflow;
  nodes.opening_listener.conversation_config.agent.prompt.prompt =
    before.workflow.nodes.opening_listener.conversation_config.agent.prompt.prompt;
  nodes.main_conversation.additional_prompt = before.workflow.nodes.main_conversation.additional_prompt;
  edges.mailbox_dispatch_unknown.target = before.workflow.edges.mailbox_dispatch_unknown.target;
  delete nodes[waitNode];
  delete edges[liveEdge];
  delete edges[recheckEdge];
  assert.deepEqual(restored, before, 'Change outside the approved fee and mailbox wait paths');
}
