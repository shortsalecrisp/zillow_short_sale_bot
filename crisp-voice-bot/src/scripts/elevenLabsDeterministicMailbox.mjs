import assert from 'node:assert/strict';
import { buildMailboxGuardTool } from './elevenLabsMailboxGuardRelease.mjs';
import { comparisonV4MailboxReleaseBody, digest, R36_PRODUCTION } from './verifyElevenLabsComparison.mjs';

const wait = 'first_attempt_mailbox_wait';
const delivery = 'first_attempt_voicemail';
const recheck = 'mailbox_guard_recheck';
const waitEdge = 'mailbox_wait_complete';
const waitLive = 'mailbox_wait_live';

export function buildMailboxWaitTool(secret) {
  const tool = buildMailboxGuardTool(secret);
  tool.name = 'wait_for_recorded_mailbox';
  tool.description = 'Wait silently for an authenticated first-attempt mailbox receipt to mature, then recheck caller history. Never authorizes delivery.';
  tool.response_timeout_secs = 15;
  tool.assignments = [];
  tool.api_schema.url = tool.api_schema.url.replace(/validate-mailbox$/, 'wait-for-mailbox');
  for (const name of ['first_name', 'full_name']) delete tool.api_schema.request_body_schema.properties[name];
  tool.api_schema.request_body_schema.required = Object.keys(tool.api_schema.request_body_schema.properties);
  return tool;
}

export function mailboxNativeDelivery(agent) {
  const tool = agent.workflow.nodes[delivery].conversation_config.agent.prompt.built_in_tools.voicemail_detection;
  assert.equal(tool.type, 'system');
  assert.equal(tool.name, 'voicemail_detection');
  assert.equal(tool.params.system_tool_type, 'voicemail_detection');
  assert.equal(tool.params.voicemail_message, '{{voicemailMessage}}');
  assert.equal(tool.pre_tool_speech, 'off');
  assert.equal(tool.force_pre_tool_speech, false);
  assert.equal(tool.interruption_mode, 'allow');
  assert.equal(tool.disable_interruptions, false);
  return structuredClone(tool);
}

function dispatch(original, toolId, edgeOrder) {
  return { type: 'tool', label: original.label, position: original.position, parent_subgraph_id: null,
    parent_frame_id: null, system_tool: null, edge_order: edgeOrder, tools: [{ tool_id: toolId, schema_overrides: null }] };
}

export function buildDeterministicMailboxWorkflow(agent, { waitToolId }) {
  assert.equal(digest(comparisonV4MailboxReleaseBody(agent)), R36_PRODUCTION.sharedHash);
  assert.match(waitToolId, /^tool_[a-z0-9]+$/);
  assert.equal(new Set([waitToolId, R36_PRODUCTION.mailboxGuard.toolId,
    R36_PRODUCTION.waitingAudio.availabilityToolId]).size, 3);
  mailboxNativeDelivery(agent);
  const workflow = structuredClone(agent.workflow);
  const { nodes, edges } = workflow;
  assert.deepEqual(nodes[wait].edge_order, [waitLive, waitEdge]);
  assert.equal(edges[waitEdge].source, wait);
  assert.equal(edges[waitEdge].target, recheck);
  assert.deepEqual(nodes[recheck].tools, [{ tool_id: R36_PRODUCTION.mailboxGuard.toolId, schema_overrides: null }]);
  nodes[wait] = dispatch(nodes[wait], waitToolId, [waitEdge]);
  // Successful wait, changed history, and transport errors all go through a
  // fresh authenticated decision. No timed-skip utterance can enter the LLM.
  edges[waitEdge].forward_condition = { type: 'unconditional', label: null, exit_slot: { type: 'any' } };
  delete edges[waitLive];
  assert.deepEqual(Object.entries(edges).filter(([, e]) => e.target === delivery).map(([id]) => id),
    ['mailbox_dispatch_deliver', 'mailbox_recheck_deliver']);
  return workflow;
}
