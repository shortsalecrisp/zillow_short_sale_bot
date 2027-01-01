import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { R46_PRODUCTION } from './verifyElevenLabsComparison.mjs';

export const maya02Reply = 'The standard fee is $5,000, paid by the buyer at closing if the sale closes. You and the seller don’t pay it. I don’t have information about exceptions.';
export const maya02Instruction = 'For a live caller’s explicit question about negotiating the standard fee or making a fee exception, say exactly: “' +
  maya02Reply + '” Then wait. Use the existing requested-contact and consent rules for a separate explicit email, callback, or transfer request.';

const anchor = 'Fee questions or follow-ups: answer and wait, even after prior interest.';
const recoveryRule = 'Route fees and questions back to main for a direct answer, never a pitch.';
const promptSlots = [
  agent => agent.conversation_config.agent.prompt,
  agent => agent.workflow.nodes.opening_listener.conversation_config.agent.prompt,
  agent => agent.workflow.nodes.main_conversation,
];
const fields = ['prompt', 'prompt', 'additional_prompt'];
const reviewedHashes = [
  ['1b6dfea5e185310b7efd67a4e6a3a7003bfac968fa121439f87b3b4d58790c74', '44488552d223fa106daf10c80c90eae54cb732dc5eac5da1058f17adede4d1c7'],
  ['c5d874d132503df9214051e11c8ca789445cf749e04caf77a19e2702d2f16b9d', 'dba5b7613ccb4a885016286cc15bf1b79851e961c642833d38d9024b7db880d1'],
  ['8c4f1b33a914c2aafaf2e3a50fb1f75e09f4af3ee90fc9f627baa86b70177b2b', 'e59a11efa45eb1aa9574d1161e8deb01e48f85af4fe562033a7831d38d6d7303'],
];
const sha = value => createHash('sha256').update(value).digest('hex');
const values = agent => promptSlots.map((slot, i) => slot(agent)[fields[i]]);

export function insertMaya02Instruction(text) {
  assert.equal(typeof text, 'string');
  assert.equal(text.split(anchor).length, 2, 'Expected one approved fee-policy anchor');
  assert.ok(!text.includes(maya02Instruction), 'MAYA-02 is already present');
  const nextLine = text.indexOf('\n', text.indexOf(anchor) + anchor.length);
  const end = nextLine < 0 ? text.length : nextLine;
  return text.slice(0, end) + '\n' + maya02Instruction + text.slice(end);
}

export function assertMaya02Fields(agent, after) {
  assert.deepEqual(values(agent).map(sha), reviewedHashes.map(pair => pair[Number(after)]),
    'MAYA-02 prompt field hashes do not match the reviewed change');
}

export function applyMaya02(agent) {
  assert.equal(agent.agent_id, R46_PRODUCTION.agentId);
  assert.ok(R46_PRODUCTION.arms.some(a => a.branchId === agent.branch_id && a.versionId === agent.version_id),
    'Expected the exact reviewed R46 branch and version');
  assertMaya02Fields(agent, false);
  const [root, opening, main] = values(agent);
  assert.ok(opening.startsWith(root + '\n\n[CRISP_OPENING_HANDOFF_POLICY]'));
  assert.ok(agent.workflow.nodes.short_listing_recovery.conversation_config.agent.prompt.prompt.includes(recoveryRule));
  const next = structuredClone(agent);
  const newRoot = insertMaya02Instruction(root);
  [newRoot, newRoot + opening.slice(root.length), insertMaya02Instruction(main)].forEach((text, i) => {
    promptSlots[i](next)[fields[i]] = text;
  });
  assertMaya02Fields(next, true);
  return next;
}
