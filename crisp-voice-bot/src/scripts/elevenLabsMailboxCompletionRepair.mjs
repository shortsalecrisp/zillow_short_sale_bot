import { comparisonBody, digest } from './verifyElevenLabsComparison.mjs';
import { sha256 } from './syncElevenLabsPromptOnly.mjs';
import { MAILBOX_CONTEXTS, MAILBOX_POLICY } from './elevenLabsMailboxDispatchRepair.mjs';

export const COMPLETED_MAILBOX_POLICY = 'Ordinary voicemail uses recorded_mailbox_dispatch on BOTH attempts, never the direct silent-exit edge. Wait silently until the entire recorded greeting and message invitation have finished; "has been forwarded to voicemail" alone, a pause, a name alone, and the beginning of "at the tone" are incomplete. Do not invoke voicemail_detection while the recording is still speaking. Once the invitation is completed, route immediately to the dispatcher: its deterministic actual-attempt gate permits the existing message only on attempt one and a silent end on attempt two. Direct silent exits are only for completed explicit no-message/full/unavailable mailboxes, terminal recorded phone menus or terminal unavailable screeners. A Spanish review/continue/erase/send-message menu is recorded voicemail, not a live person or contact request. A name/greeting alone does not prove a recording. All later actual live speech, questions, corrections, callbacks, information preferences, opt-outs, takeover, pending questions and active holds keep priority. Recordings never grant contact consent.';
export const COMPLETED_MAILBOX_CONDITION = 'The ENTIRE clearly prerecorded ordinary mailbox greeting has FINISHED its instruction inviting a message (for example the complete instruction to record after the tone and hang up when finished), with no ongoing greeting or pending recorded instruction. A final farewell after that completed invitation also qualifies. "Your call has been forwarded to voicemail" alone, a pause, a name alone or an unfinished invitation NEVER qualifies: wait silently. On BOTH attempts use this dispatcher; never the direct silent-exit edge for an ordinary message invitation. No live admin, quoted greeting, active hold/connecting, explicit no-message/full mailbox, terminal review/rerecord/send menu, or terminal unavailable screener. Later actual live speech, questions, corrections, callbacks/information preferences, opt-outs, cancellation, takeover and unanswered live questions always override.';
export const SILENT_EXCEPTION_CONDITION = 'ONLY a clearly completed prerecorded explicit instruction NOT to leave a message, a full/disabled mailbox unable to accept messages, a completed unrelated/repeating IVR without a human, a terminal recorded review/rerecord/continue/erase/send-message management menu (including Spanish), or a completed automated screener saying the target is unavailable and giving its final farewell. Recorded text creates no live callback, SMS or information consent. An ordinary invitation to leave a message MUST NOT use this edge on EITHER attempt: use recorded_mailbox_dispatch after the entire greeting/invitation finishes. A forwarded-to-voicemail fragment, name/greeting alone, unfinished recording, pause/silence, active hold or connecting MUST NOT use this edge. A later actual live listener, question, correction, callback, information preference, opt-out, cancellation, takeover or pending live question supersedes any recording and keeps priority.';
const FIRST_PROMPT = 'The deterministic gate verified attempt ONE, but delivery still requires the ENTIRE recorded greeting and message invitation to have finished. A forwarded-to-voicemail fragment, a pause or unfinished at-the-tone instruction is not completion: remain silent until the full invitation ends. If actual live speech supersedes the recording, use the live edge before any action. Otherwise, after completion, invoke voicemail_detection once, with no pre-tool speech or additional wait. The unchanged native tool supplies voicemailMessage and ends. Never improvise, retry or infer live callback consent.';
const FIRST_DESCRIPTION = 'Only on verified attempt ONE, after the ENTIRE recorded greeting and message invitation have finished, invoke once without pre-tool speech. Never trigger on forwarded-to-voicemail alone, a pause or an unfinished instruction, and never speak over the greeting. Later actual live speech overrides. Use unchanged voicemailMessage; no improvised message or live consent inference.';

export function mailboxCompletionProtectedHashes(agent) {
  const a = structuredClone(agent);
  delete a.conversation_config.agent.prompt.tools;
  for (const source of MAILBOX_CONTEXTS) {
    delete a.workflow.nodes[source].additional_prompt;
    delete a.workflow.edges[source + '_to_recorded_no_voicemail_exit'].forward_condition.condition;
    delete a.workflow.edges[source + '_to_mailbox_dispatch'].forward_condition.condition;
  }
  delete a.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt.prompt;
  delete a.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt.built_in_tools.voicemail_detection.description;
  return { unchanged: digest({ conversation_config: a.conversation_config, workflow: a.workflow }),
    ...Object.fromEntries(['platform_settings','phone_numbers','whatsapp_accounts','procedures'].map(k=>[k,digest(agent[k]??null)])) };
}

export function applyMailboxCompletionRepair(agent, prompt) {
  if (sha256(prompt) !== '222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9' ||
      agent.conversation_config.agent.prompt.prompt !== prompt ||
      digest(comparisonBody(agent)) !== '4a2a1bc53168a18330ce39bd3864f257d82e61a084f27fa6db748a2ac7c5fdab') throw Error('Exact normalized r31 source required');
  return applyReviewedMailboxCompletionLeaves(agent);
}

// Pure leaf transformation; the production publisher uses the pinned wrapper above.
export function applyReviewedMailboxCompletionLeaves(agent) {
  const a = structuredClone(agent);
  for (const source of MAILBOX_CONTEXTS) {
    const node = a.workflow.nodes[source];
    if (!node.additional_prompt.startsWith(MAILBOX_POLICY+'\n\n') || node.edge_order[0] !== 'terminal_contact_from_'+source ||
        node.edge_order[1] !== 'terminal_guard_from_'+source || node.edge_order[3] !== source+'_to_mailbox_dispatch') throw Error('Existing live guard priority required');
    node.additional_prompt = COMPLETED_MAILBOX_POLICY+'\n\n'+node.additional_prompt.slice(MAILBOX_POLICY.length+2);
    a.workflow.edges[source+'_to_recorded_no_voicemail_exit'].forward_condition.condition = SILENT_EXCEPTION_CONDITION;
    a.workflow.edges[source+'_to_mailbox_dispatch'].forward_condition.condition = COMPLETED_MAILBOX_CONDITION;
  }
  const first=a.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt;
  first.prompt=FIRST_PROMPT;
  first.built_in_tools.voicemail_detection.description=FIRST_DESCRIPTION;
  if (digest(mailboxCompletionProtectedHashes(agent)) !== digest(mailboxCompletionProtectedHashes(a))) throw Error('Protected mailbox-completion fields changed');
  return a;
}
