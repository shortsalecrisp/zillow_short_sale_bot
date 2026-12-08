import assert from 'node:assert/strict';
import {
  R35_PRODUCTION, comparisonAvailabilityTool, comparisonV4MailboxReleaseBody,
  comparisonV4MailboxReleasePlatform, digest,
} from './verifyElevenLabsComparison.mjs';

export const R36_ROOT_HASH = '222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9';
export const MAILBOX_GUARD_TOOL_NAME = 'validate_recorded_mailbox';
export const OLD_AVAILABILITY_ID = 'tool_4101m64g0xqteevsgfwtpgxv4he6';
const contextIds = ['opening_listener', 'main_conversation', 'short_listing_recovery'];
const transferIds = ['opening_listener', 'main_conversation', 'patch_transfer', 'callback_after_unavailable'];
const guard = 'recorded_mailbox_dispatch', wait = 'first_attempt_mailbox_wait';
const recheck = 'mailbox_guard_recheck';
const silent = 'recorded_no_voicemail_exit', delivery = 'first_attempt_voicemail', hold = 'terminal_guard_wait';
const changedEdges = [...contextIds.flatMap(id => [id + '_to_recorded_no_voicemail_exit', id + '_to_mailbox_dispatch']),
  'opening_to_unrelated_recording_exit', 'mailbox_wait_complete', 'mailbox_wait_stop',
  'mailbox_dispatch_first', 'mailbox_dispatch_second', 'mailbox_dispatch_unknown'];
const newEdges = ['mailbox_dispatch_failed', 'mailbox_dispatch_live', 'mailbox_dispatch_deliver', 'mailbox_dispatch_exit',
  'mailbox_recheck_failed', 'mailbox_recheck_live', 'mailbox_recheck_deliver', 'mailbox_recheck_exit', 'mailbox_recheck_hold'];
const replacedEdges = new Set([...contextIds.map(id => id + '_to_recorded_no_voicemail_exit'),
  'opening_to_unrelated_recording_exit', 'mailbox_wait_stop', 'mailbox_dispatch_second']);
const decision = value => comparison('mailbox_decision', 'string_literal', value);
const comparison = (name, type, value) => ({ type: 'eq_operator',
  left: { type: 'dynamic_variable', name }, right: { type, value } });
const attempts = value => ({ type: 'or_operator', children: [
  comparison('callAttemptNumber', 'number_literal', value), comparison('callAttemptNumber', 'string_literal', String(value)),
] });
const condition = (expression, attempt) => ({ type: 'expression',
  expression: attempt ? { type: 'and_operator', children: [expression, attempts(attempt)] } : expression });
const edge = (source, target, forward) => ({ source, target,
  forward_condition: { label: null, exit_slot: { type: 'any' }, ...forward }, backward_condition: null, reroutes: [] });
const recorded = 'Only on a completed prerecorded mailbox instruction or greeting, including a full, disabled, no-message or text-only greeting, an invitation offering text OR voicemail, or a clearly unrelated office or personal mailbox; a repeated instance of the same completed phone menu; or a completed terminal screener. Use the validation workflow before any ending or voicemail. Not a live person, an active hold still connecting someone, a fragment, silence, or a new genuine question, correction, callback, preference, opt-out, cancellation or takeover. Existing live-contact guards keep priority.';

export function buildMailboxGuardTool(secret) {
  if (typeof secret !== 'string' || !secret.trim()) throw Error('Configured tool secret required');
  const binding = (dynamic_variable, type = 'string') => ({ type, dynamic_variable });
  return {
    type: 'webhook', name: MAILBOX_GUARD_TOOL_NAME,
    description: 'Inspect provider-bound recording evidence and validate the first-attempt quiet period. No outreach or contact writes.',
    response_timeout_secs: 10, interruption_mode: 'allow', pre_tool_speech: 'off', execution_mode: 'immediate',
    assignments: [
      { source: 'response', dynamic_variable: 'mailbox_decision', value_path: 'decision', sanitize: true, preserve_native_type: true },
      { source: 'response', dynamic_variable: 'mailbox_wait_token', value_path: 'wait_token', sanitize: true, preserve_native_type: true },
    ],
    dynamic_variables: { dynamic_variable_placeholders: {} },
    api_schema: {
      url: 'https://crisp-voice-bot.onrender.com/elevenlabs/conversation-control/validate-mailbox',
      method: 'POST', request_headers: { 'x-crisp-elevenlabs-secret': secret }, path_params_schema: {}, query_params_schema: null,
      request_body_schema: {
        type: 'object', required: ['conversation_id', 'history', 'attempt', 'first_name', 'full_name', 'wait_token'],
        properties: {
          conversation_id: binding('system__conversation_id'), history: binding('system__conversation_history'),
          attempt: binding('callAttemptNumber', 'integer'), first_name: binding('firstName'),
          full_name: binding('agentName'), wait_token: binding('mailbox_wait_token'),
        },
      },
    },
    follow_redirects: false, follow_redirects_allowed_domains: [],
  };
}

export function buildQuietAvailabilityTool(tool) {
  assert.equal(digest(comparisonAvailabilityTool(tool)), R35_PRODUCTION.waitingAudio.availabilityToolHash,
    'Original availability tool drifted');
  assert.equal(tool.pre_tool_speech, 'force');
  assert.equal(tool.force_pre_tool_speech, true);
  return { ...comparisonAvailabilityTool(tool), pre_tool_speech: 'off', force_pre_tool_speech: false };
}

function replaceAvailabilityBindings(agent, from, to) {
  const { conversation_config, workflow: { nodes } } = agent;
  for (const prompt of [conversation_config.agent.prompt, ...transferIds.map(id => nodes[id].conversation_config.agent.prompt)]) {
    assert.equal(prompt.tool_ids.filter(id => id === from).length, 1, 'Availability registry binding drifted');
    prompt.tool_ids = prompt.tool_ids.map(id => id === from ? to : id);
  }
  assert.equal(nodes.transfer_check.tools.length, 1);
  assert.equal(nodes.transfer_check.tools[0].tool_id, from);
  nodes.transfer_check.tools[0].tool_id = to;
}

export function protectedMailboxRelease(agent, released = false, quietId = OLD_AVAILABILITY_ID) {
  const copy = structuredClone(agent);
  const { workflow: { nodes, edges }, conversation_config } = copy;
  if (released) {
    replaceAvailabilityBindings(copy, quietId, OLD_AVAILABILITY_ID);
    delete conversation_config.agent.dynamic_variables.dynamic_variable_placeholders.mailbox_decision;
    delete conversation_config.agent.dynamic_variables.dynamic_variable_placeholders.mailbox_wait_token;
  }
  delete nodes[guard];
  delete nodes[recheck];
  delete nodes[wait].conversation_config.agent.prompt.prompt;
  delete nodes[delivery].conversation_config.agent.prompt.prompt;
  delete nodes[delivery].conversation_config.agent.prompt.built_in_tools.voicemail_detection.description;
  for (const id of [...contextIds, wait]) nodes[id].edge_order = nodes[id].edge_order.filter(key => !replacedEdges.has(key));
  for (const id of [...changedEdges, ...newEdges]) delete edges[id];
  return {
    body: digest(comparisonV4MailboxReleaseBody(copy)), model: conversation_config.tts.model_id,
    protectedPlatform: digest(comparisonV4MailboxReleasePlatform(agent.platform_settings)),
    rawProtected: Object.fromEntries(['platform_settings', 'phone_numbers', 'whatsapp_accounts', 'procedures'].map(k => [k, digest(agent[k] ?? null)])),
  };
}

export function applyMailboxGuardWorkflow(agent, { gateToolId, quietToolId }) {
  assert.match(gateToolId, /^tool_[a-z0-9]+$/);
  assert.match(quietToolId, /^tool_[a-z0-9]+$/);
  assert.equal(new Set([gateToolId, quietToolId, OLD_AVAILABILITY_ID]).size, 3);
  assert.equal(digest(comparisonV4MailboxReleaseBody(agent)), R35_PRODUCTION.sharedHash);
  const next = structuredClone(agent);
  const { workflow: { nodes, edges }, conversation_config } = next;
  const placeholders = conversation_config.agent.dynamic_variables.dynamic_variable_placeholders;
  assert.ok(!Object.hasOwn(placeholders, 'mailbox_decision') && !Object.hasOwn(placeholders, 'mailbox_wait_token'));
  assert.ok(newEdges.every(id => !Object.hasOwn(edges, id)));
  assert.ok(!Object.hasOwn(nodes, recheck));
  assert.equal(nodes[guard].type, 'override_agent');
  assert.equal(nodes[silent].type, 'end');
  assert.equal(nodes[wait].conversation_config.agent.prompt.built_in_tools.skip_turn.params.wait_timeout_secs, 10);
  assert.equal(nodes[wait].conversation_config.agent.prompt.built_in_tools.voicemail_detection, null);
  assert.equal(conversation_config.agent.prompt.built_in_tools.voicemail_detection, null);
  const voicemail = nodes[delivery].conversation_config.agent.prompt.built_in_tools.voicemail_detection;
  assert.equal(voicemail.params.voicemail_message, '{{voicemailMessage}}');
  assert.equal(voicemail.pre_tool_speech, 'off');
  assert.equal(voicemail.force_pre_tool_speech, false);
  placeholders.mailbox_decision = 'hold';
  placeholders.mailbox_wait_token = '';
  replaceAvailabilityBindings(next, OLD_AVAILABILITY_ID, quietToolId);

  for (const id of contextIds) {
    const current = edges[id + '_to_mailbox_dispatch'];
    assert.equal(current.target, guard);
    current.forward_condition.condition = recorded;
  }
  for (const id of replacedEdges) delete edges[id];
  for (const id of [...contextIds, wait]) nodes[id].edge_order = nodes[id].edge_order.filter(key => !replacedEdges.has(key));
  // The mailbox check is now a dispatch node. Its authenticated live result
  // replaces the previous listener's backward LLM edge to main.
  edges.main_conversation_to_mailbox_dispatch.backward_condition = null;
  edges.mailbox_wait_complete.target = recheck;
  edges.mailbox_wait_complete.forward_condition.condition =
    'After the one native skip_turn wait on this entry, revalidate the latest completed recording without speaking. Enter the guard on the resumed wait continuation, not immediate tool success. If a new completed carrier recording instruction or completed stop notice arrives, revalidate it promptly. The guard alone validates time and permission. Actual live speech or an unanswered question takes mailbox_wait_live first. Never change an incomplete recording, placeholder, silence alone, or active hold into permission.';
  const dispatch = (position, edge_order) => ({
    type: 'tool', label: null, position, parent_subgraph_id: null, parent_frame_id: null, system_tool: null,
    tools: [{ tool_id: gateToolId, schema_overrides: null }],
    edge_order,
  });
  const order = ['failed', 'live', 'deliver'];
  nodes[guard] = dispatch(nodes[guard].position, [
    ...order.map(id => 'mailbox_dispatch_' + id), 'mailbox_dispatch_first', 'mailbox_dispatch_exit', 'mailbox_dispatch_unknown',
  ]);
  nodes[recheck] = dispatch({ x: 245, y: 620 }, [...order, 'exit', 'hold'].map(id => 'mailbox_recheck_' + id));
  const failure = edges.terminal_validate_failure.target;
  const recover = edges.terminal_denied_wait.target;
  assert.equal(new Set([failure, hold, recover]).size, 3);
  edges.mailbox_dispatch_failed = edge(guard, failure, { type: 'result', successful: false });
  edges.mailbox_dispatch_live = edge(guard, recover, condition(decision('live')));
  edges.mailbox_dispatch_deliver = edge(guard, delivery, condition(decision('deliver'), 1));
  edges.mailbox_dispatch_first = edge(guard, wait, condition(decision('settle'), 1));
  edges.mailbox_dispatch_exit = edge(guard, silent, condition(decision('exit')));
  edges.mailbox_dispatch_unknown = edge(guard, hold, { type: 'unconditional' });
  edges.mailbox_recheck_failed = edge(recheck, failure, { type: 'result', successful: false });
  edges.mailbox_recheck_live = edge(recheck, recover, condition(decision('live')));
  edges.mailbox_recheck_deliver = edge(recheck, delivery, condition(decision('deliver'), 1));
  edges.mailbox_recheck_exit = edge(recheck, silent, condition(decision('exit')));
  edges.mailbox_recheck_hold = edge(recheck, hold, { type: 'unconditional' });

  nodes[wait].conversation_config.agent.prompt.prompt =
    'Silent first-attempt mailbox wait. Call native skip_turn only once here with its configured ten-second timeout. Do not speak, deliver a message or restart the timer. Immediate tool success is not expiry. On continuation or new completed carrier instruction, recheck using mailbox_wait_complete. A later live turn, pending live question, callback, opt-out, cancellation, preference or takeover goes to mailbox_wait_live first. An unfinished carrier instruction or active hold never authorizes voicemail.';
  nodes[delivery].conversation_config.agent.prompt.prompt =
    'Only the authenticated mailbox decision and the actual first-attempt check enter this state. In this turn invoke native voicemail_detection once, without any spoken text or reading of voicemailMessage. Native voicemail supplies the unchanged message. A new live interruption, question, callback, preference, opt-out, cancellation or takeover takes first_voicemail_live first. A newly completed full, disabled, no-message or genuinely text-only recording uses first_voicemail_recording_stop. An invitation with a text alternative is not a stop. If a new recording is unfinished or there is active hold, do not invoke voicemail. Never treat a recording as permission to contact.';
  voicemail.description =
    'Exactly once after authenticated current mailbox permission and a verified first attempt. No pre-tool speech or self-recitation. The native tool supplies the unmodified message. New live speech, active hold, incomplete recording or stop evidence prevents delivery.';
  const pairs = Object.values(edges).map(e => [e.source, e.target].sort().join(':'));
  assert.equal(new Set(pairs).size, pairs.length, 'Duplicate node-pair edge');
  assert.deepEqual(Object.entries(edges).filter(([, e]) => e.target === delivery).map(([id]) => id),
    ['mailbox_dispatch_deliver', 'mailbox_recheck_deliver']);
  assert.deepEqual(protectedMailboxRelease(next, true, quietToolId), protectedMailboxRelease(agent));
  return next;
}
