import { comparisonBody, digest } from './verifyElevenLabsComparison.mjs';
import { sha256 } from './syncElevenLabsPromptOnly.mjs';

export const MAILBOX_CONTEXTS = ['opening_listener', 'main_conversation', 'short_listing_recovery'];
export const MAILBOX_POLICY = 'Native voicemail delivery is unavailable in this conversational state. After a clearly completed recorded message invitation, route to recorded_mailbox_dispatch before skip_turn or speech. A first-person greeting identifying a broker, thanking you for calling, inviting a message and promising to return your call is voicemail, not a live gatekeeper. Do not wait again after its completed farewell. The dispatcher checks the actual attempt: only attempt one can reach the message tool; attempt two ends silently. A completed no-message instruction remains silent on either attempt. Never route on a live person, quoted greeting, incomplete recording or active hold/connecting. Later actual live questions, corrections, callbacks, information preferences, opt-outs, takeover and pending live questions retain priority; recordings create no contact consent.';
export const MAILBOX_CONDITION = 'A clearly PRERECORDED mailbox greeting has COMPLETED with a message invitation or final farewell after that invitation. This includes a first-person broker greeting thanking you for calling, asking you to leave a message and promising to return your call. Route before skip_turn or speech, not on a live admin, quoted greeting, incomplete recording, active hold/connecting or a no-message instruction. Any later actual live speech, question, correction, callback/information preference, opt-out, takeover or pending live question takes priority. Recorded promises to call back are not caller consent.';
const live = 'A NEW actual live caller interruption, question, correction, request to wait, callback/information preference, opt-out, cancellation or takeover has superseded the recording, or a live question remains unanswered. Return to the existing main policy before any tool or speech. A recording, tool result or silence alone is not live speech.';
const newNodes = ['recorded_mailbox_dispatch', 'first_attempt_voicemail'];
const newEdges = [...MAILBOX_CONTEXTS.map(s => s + '_to_mailbox_dispatch'), 'mailbox_dispatch_first', 'mailbox_dispatch_second', 'mailbox_dispatch_unknown', 'first_voicemail_live'];
const edge = (source, target, condition) => ({ source, target, forward_condition: { ...condition, label: null, exit_slot: { type: 'any' } }, backward_condition: null });
const attempt = value => ({ type: 'expression', expression: { type: 'or_operator', children: [
  { type: 'eq_operator', left: { type: 'dynamic_variable', name: 'callAttemptNumber' }, right: { type: 'number_literal', value } },
  { type: 'eq_operator', left: { type: 'dynamic_variable', name: 'callAttemptNumber' }, right: { type: 'string_literal', value: String(value) } },
] } });

export function mailboxProtectedHashes(agent) {
  const a = structuredClone(agent);
  delete a.conversation_config.agent.prompt.tools;
  delete a.conversation_config.agent.prompt.built_in_tools.voicemail_detection;
  for (const source of MAILBOX_CONTEXTS) {
    const node = a.workflow.nodes[source];
    node.edge_order = node.edge_order.filter(id => id !== source + '_to_mailbox_dispatch');
    if (node.additional_prompt?.startsWith(MAILBOX_POLICY + '\n\n')) node.additional_prompt = node.additional_prompt.slice(MAILBOX_POLICY.length + 2);
  }
  for (const key of newNodes) delete a.workflow.nodes[key];
  for (const key of newEdges) delete a.workflow.edges[key];
  return { unchanged: digest({ conversation_config: a.conversation_config, workflow: a.workflow }),
    ...Object.fromEntries(['platform_settings', 'phone_numbers', 'whatsapp_accounts', 'procedures'].map(k => [k, digest(agent[k] ?? null)])) };
}

export function applyMailboxDispatchRepair(agent, prompt) {
  const a = structuredClone(agent), root = a.conversation_config.agent.prompt;
  if (sha256(root.prompt) !== '222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9' || prompt !== root.prompt) throw Error('Exact unchanged r30 root required');
  const voicemail = structuredClone(root.built_in_tools?.voicemail_detection);
  if (voicemail?.params?.system_tool_type !== 'voicemail_detection' || voicemail.params.voicemail_message !== '{{voicemailMessage}}' ||
      a.workflow.nodes.recorded_no_voicemail_exit?.type !== 'end' || a.workflow.nodes.terminal_guard_wait?.type !== 'override_agent') throw Error('Existing voicemail and safe exits required');
  for (const id of newNodes) if (Object.hasOwn(a.workflow.nodes, id)) throw Error('Mailbox repair already present');
  for (const id of newEdges) if (Object.hasOwn(a.workflow.edges, id)) throw Error('Mailbox edge already present');
  root.built_in_tools.voicemail_detection = null;
  for (const source of MAILBOX_CONTEXTS) {
    const node = a.workflow.nodes[source], id = source + '_to_mailbox_dispatch';
    if (node.edge_order[0] !== 'terminal_contact_from_' + source || node.edge_order[1] !== 'terminal_guard_from_' + source ||
        node.edge_order[2] !== source + '_to_recorded_no_voicemail_exit' || typeof node.additional_prompt !== 'string') throw Error('Existing live guard priority drifted');
    node.edge_order.splice(3, 0, id);
    node.additional_prompt = MAILBOX_POLICY + '\n\n' + node.additional_prompt;
    a.workflow.edges[id] = edge(source, 'recorded_mailbox_dispatch', { type: 'llm', condition: MAILBOX_CONDITION });
  }
  const base = structuredClone(a.workflow.nodes.short_listing_recovery);
  const node = (label, text, order, tools, entry) => ({ ...structuredClone(base), label, edge_order: order,
    position: { x: 80, y: 750 }, forced_tool_name: null, entry_behavior: entry, additional_prompt: '',
    conversation_config: { agent: { first_message: '', prompt: { prompt: text, tool_ids: [], tools: [], knowledge_base: [],
      built_in_tools: { end_call: null, transfer_to_number: null, transfer_to_agent: null, voicemail_detection: tools,
        skip_turn: null, language_detection: null, play_keypad_touch_tone: null } } } } });
  a.workflow.nodes.recorded_mailbox_dispatch = node('Route Recorded Mailbox By Attempt',
    'Routing only. Do not speak, skip a turn or call any tool. Follow the live-interruption edge first, then the deterministic attempt edges. Unknown attempts return to silent waiting without delivery.',
    ['main_conversation_to_mailbox_dispatch', 'mailbox_dispatch_first', 'mailbox_dispatch_second', 'mailbox_dispatch_unknown'], null, 'auto');
  voicemail.description = 'Only in this first-attempt-only state, after its completed recorded message invitation and no later live interruption: invoke once immediately, without pre-tool speech or another wait. Use the unchanged backend voicemailMessage. Never improvise a message or infer live callback consent.';
  a.workflow.nodes.first_attempt_voicemail = node('First Attempt Voicemail Only',
    'You reached this state only through the deterministic first-attempt gate after a completed recorded message invitation. If actual live speech has superseded the recording, route to main before any action. Otherwise invoke voicemail_detection once immediately. No conversational speech, skip_turn, waiting for another beep, retry or improvised message. The native tool supplies the existing message and ends the call.',
    ['first_voicemail_live'], voicemail, 'generate_immediately');
  // Workflow edges are bidirectional; a second edge for the reverse pair is rejected.
  a.workflow.edges.main_conversation_to_mailbox_dispatch.backward_condition = { type: 'llm', condition: live, label: null, exit_slot: { type: 'any' } };
  a.workflow.edges.mailbox_dispatch_first = edge('recorded_mailbox_dispatch', 'first_attempt_voicemail', attempt(1));
  a.workflow.edges.mailbox_dispatch_second = edge('recorded_mailbox_dispatch', 'recorded_no_voicemail_exit', attempt(2));
  a.workflow.edges.mailbox_dispatch_unknown = edge('recorded_mailbox_dispatch', 'terminal_guard_wait', { type: 'unconditional' });
  a.workflow.edges.first_voicemail_live = edge('first_attempt_voicemail', 'main_conversation', { type: 'llm', condition: live });
  if (digest(mailboxProtectedHashes(agent)) !== digest(mailboxProtectedHashes(a))) throw Error('Protected mailbox release fields changed');
  return a;
}

// Resume only the independently read-back inactive branch, never repeat its PATCH.
export function prepareMailboxReleaseCandidate(agent, prompt) {
  if (agent.agent_id === 'agent_9901kpkhs1cmfgj8w9vm199nc92j' &&
      agent.branch_id === 'agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks' &&
      agent.version_id === 'agtvrsn_6801m8kv90r0fw6tc0vyjznzb0zv' &&
      agent.conversation_config?.agent?.prompt?.prompt === prompt &&
      digest(comparisonBody(agent)) === '4a2a1bc53168a18330ce39bd3864f257d82e61a084f27fa6db748a2ac7c5fdab') return structuredClone(agent);
  return applyMailboxDispatchRepair(agent, prompt);
}
