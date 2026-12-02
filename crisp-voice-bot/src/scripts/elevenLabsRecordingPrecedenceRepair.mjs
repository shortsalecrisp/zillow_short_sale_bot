import { comparisonBody, digest } from './verifyElevenLabsComparison.mjs';
import { sha256 } from './syncElevenLabsPromptOnly.mjs';
import { MAILBOX_CONTEXTS } from './elevenLabsMailboxDispatchRepair.mjs';
import { COMPLETED_MAILBOX_POLICY } from './elevenLabsMailboxCompletionRepair.mjs';

export const RECORDING_PRECEDENCE_POLICY = 'A completed prerecorded text-only listing-information greeting with a final thanks/bye and NO invitation to leave a message is a silent recording exit on either attempt. It creates no text permission, callback consent or live target contact. A faster-text suggestion WITH a message invitation still uses normal attempt-specific voicemail. Ordinary completed message invitations use recorded_mailbox_dispatch on both attempts. A personal greeting may be followed by a carrier instruction or full-mailbox notice: do not start reciting a message at the personal farewell. Attempt one enters the dedicated quiet mailbox-completion listening state; the native voicemail tool alone supplies the message after the trailing carrier instruction finishes or the bounded quiet wait completes. Full/disabled/no-message notices suppress delivery even after entering that state. Attempt two still ends silently without a message. Never invoke skip_turn after a completed terminal text-only greeting. Active hold/incomplete recordings do not end; later actual live speech, questions, corrections, callbacks, information preferences, opt-outs, cancellation and takeover always retain priority. A recording, including a matching personal name or a promise to get back WITH you, is not human contact.';
export const SILENT_RECORDING_PRECEDENCE = 'ONLY after a clearly completed recording: an explicit no-message/full/disabled mailbox; a text-only listing-information greeting that invites a text as the fastest response, ends with thanks/bye and contains NO message invitation; a terminal review/rerecord/erase/send menu; an unrelated repeating IVR without a human; or a terminal unavailable screener. End silently before skip_turn, with no SMS/callback/information consent inferred. Text-for-faster-response WITH permission to leave a message is not text-only. Ordinary message invitations use recorded_mailbox_dispatch, not this edge. Never exit for a name alone, fragment, pause, incomplete recording or active hold. A later genuine live listener, question, correction, contact preference, opt-out, cancellation, takeover or pending question keeps priority.';
export const MAILBOX_COMPLETION_ENTRY = 'A clearly prerecorded ordinary message invitation has completed, with no active speaking/unfinished instruction. It may be a complete personal greeting promising to call back or get back TO/WITH you; do not treat that as live contact. Route to recorded_mailbox_dispatch on BOTH attempts, not skip_turn. Attempt one must use its dedicated bounded quiet listening state before native delivery so trailing carrier/full notices can arrive; never recite the message during this transition. A forwarded-to-voicemail fragment or unfinished at-the-tone instruction is not complete. Explicit no-message/full/disabled/text-only greetings and terminal menus use the silent recording exit. Later actual live speech, questions, corrections, contact preferences, opt-outs, takeover, cancellation, pending questions and active hold retain priority.';
const FIRST_POLICY = 'Quiet first-attempt mailbox-completion state. On entry wait for the user/carrier; do NOT speak or recite voicemailMessage. A personal farewell is not authority to talk over a following carrier announcement. If a carrier instruction arrives, remain silent until the ENTIRE instruction finishes. At the bounded quiet turn timeout, if the previous message invitation is complete and no later notice or live speech supersedes it, invoke voicemail_detection ONCE without any pre-tool speech; do not skip_turn or repeat the quiet wait after completion. The native tool alone supplies the unchanged message. A full/disabled/no-message or completed text-only recording takes first_voicemail_recording_stop silently BEFORE delivery. A genuine live question, callback, preference, opt-out, cancellation, takeover or interruption takes first_voicemail_live first. Do not improvise a message or infer contact consent from any recording.';
const FIRST_DESCRIPTION = 'Invoke once only on actual attempt ONE after the bounded quiet mailbox-completion wait and ENTIRE trailing carrier instruction. Never recite the message yourself or invoke during a greeting. Full/disabled/no-message/text-only notices suppress delivery. Genuine live speech supersedes delivery through the live guard. The unchanged voicemailMessage is authoritative.';
const STOP_CONDITION = 'A NEW recorded full/disabled mailbox, explicit no-message instruction, or clearly completed text-only greeting has superseded the earlier message invitation. Stop delivery and end silently; no retry or contact consent. An ordinary carrier instruction to record a message is NOT this stop: wait for it to finish, then use native voicemail. Later actual live speech, questions, corrections, contact preferences, opt-outs, cancellation or takeover take first_voicemail_live instead.';

export function recordingPrecedenceProtectedHashes(agent) {
  const a=structuredClone(agent);delete a.conversation_config.agent.prompt.tools;
  for(const source of MAILBOX_CONTEXTS){
    delete a.workflow.nodes[source].additional_prompt;
    delete a.workflow.edges[source+'_to_recorded_no_voicemail_exit'].forward_condition.condition;
    delete a.workflow.edges[source+'_to_mailbox_dispatch'].forward_condition.condition;
  }
  const first=a.workflow.nodes.first_attempt_voicemail,tool=first.conversation_config.agent.prompt.built_in_tools.voicemail_detection;
  for(const key of ['entry_behavior','allow_interruptions_on_entry','edge_order'])delete first[key];
  delete first.conversation_config.turn;delete first.conversation_config.agent.prompt.prompt;
  for(const key of ['description','disable_interruptions','interruption_mode'])delete tool[key];
  delete a.workflow.edges.first_voicemail_recording_stop;
  return {unchanged:digest({conversation_config:a.conversation_config,workflow:a.workflow}),
    ...Object.fromEntries(['platform_settings','phone_numbers','whatsapp_accounts','procedures'].map(k=>[k,digest(agent[k]??null)]))};
}

export function applyRecordingPrecedenceRepair(agent,prompt){
  if(sha256(prompt)!=='222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9'||agent.conversation_config.agent.prompt.prompt!==prompt||
    digest(comparisonBody(agent))!=='3ca9bc321d5f59af0bf711dbab993a98d98693acc80e78d875e1447b9e40e286')throw Error('Exact normalized r32 source required');
  return applyReviewedRecordingPrecedenceLeaves(agent);
}

export function applyReviewedRecordingPrecedenceLeaves(agent){
  const a=structuredClone(agent),first=a.workflow.nodes.first_attempt_voicemail;
  if(first.entry_behavior!=='generate_immediately'||first.allow_interruptions_on_entry!==false||Object.hasOwn(first.conversation_config,'turn')||
    JSON.stringify(first.edge_order)!==JSON.stringify(['first_voicemail_live'])||Object.hasOwn(a.workflow.edges,'first_voicemail_recording_stop'))throw Error('Expected exact first-attempt entry guards');
  for(const source of MAILBOX_CONTEXTS){
    const node=a.workflow.nodes[source];
    if(!node.additional_prompt.startsWith(COMPLETED_MAILBOX_POLICY+'\n\n')||node.edge_order[0]!=='terminal_contact_from_'+source||node.edge_order[1]!=='terminal_guard_from_'+source)throw Error('Existing live guard priority drifted');
    node.additional_prompt=RECORDING_PRECEDENCE_POLICY+'\n\n'+node.additional_prompt.slice(COMPLETED_MAILBOX_POLICY.length+2);
    a.workflow.edges[source+'_to_recorded_no_voicemail_exit'].forward_condition.condition=SILENT_RECORDING_PRECEDENCE;
    a.workflow.edges[source+'_to_mailbox_dispatch'].forward_condition.condition=MAILBOX_COMPLETION_ENTRY;
  }
  first.entry_behavior='wait_for_user';first.allow_interruptions_on_entry=true;
  first.conversation_config.turn={initial_wait_time:3,turn_timeout:3};
  first.conversation_config.agent.prompt.prompt=FIRST_POLICY;
  const tool=first.conversation_config.agent.prompt.built_in_tools.voicemail_detection;
  if(tool.params.voicemail_message!=='{{voicemailMessage}}'||tool.disable_interruptions!==true||tool.interruption_mode!=='disable_during_tool_and_turn')throw Error('Expected native message binding and interruption settings');
  tool.description=FIRST_DESCRIPTION;tool.disable_interruptions=false;tool.interruption_mode='allow';
  first.edge_order.push('first_voicemail_recording_stop');
  a.workflow.edges.first_voicemail_recording_stop={source:'first_attempt_voicemail',target:'recorded_no_voicemail_exit',forward_condition:{type:'llm',condition:STOP_CONDITION,label:null,exit_slot:{type:'any'}},backward_condition:null};
  if(digest(recordingPrecedenceProtectedHashes(agent))!==digest(recordingPrecedenceProtectedHashes(a)))throw Error('Protected recording-precedence release fields changed');
  return a;
}
