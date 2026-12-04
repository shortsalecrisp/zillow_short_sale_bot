import {comparisonBody,digest,R8_COMPARISON,withoutNullLauncherStyles} from './verifyElevenLabsComparison.mjs';
import {sha256} from './syncElevenLabsPromptOnly.mjs';

const listeners=['opening_listener','main_conversation','short_listing_recovery'];
const edges=[
  ...listeners.flatMap(id=>[id+'_to_recorded_no_voicemail_exit',id+'_to_mailbox_dispatch']),
  'mailbox_wait_complete','mailbox_wait_stop','first_voicemail_recording_stop',
];
const nodes=['first_attempt_mailbox_wait','first_attempt_voicemail'];
const stopGuard=" Full, disabled or explicit do-not-leave-message instructions still stop. Otherwise an explicit voicemail option, even 'send me a text OR leave me a voicemail', is never text-only. A recorded return-call promise is not consent.";
const ready="A complete carrier instruction such as 'Nothing has been recorded. Record your message after the tone' or 'Leave your message at the tone' following the established mailbox greeting is the recording-ready stage, not a reason to restart a timer. Never act on an unfinished instruction or while speech or an active hold continues.";

export function mailboxReadyProtectedHashes(agent) {
  const a=structuredClone(agent);
  delete a.conversation_config.agent.prompt.tools;
  for(const id of edges) delete a.workflow.edges[id].forward_condition.condition;
  for(const id of nodes) delete a.workflow.nodes[id].conversation_config.agent.prompt.prompt;
  delete a.workflow.nodes.first_attempt_mailbox_wait.conversation_config.agent.prompt.built_in_tools.skip_turn.description;
  return {unchanged:digest(comparisonBody(a)),...Object.fromEntries(['platform_settings','phone_numbers','whatsapp_accounts','procedures'].map(k=>[k,digest(k==='platform_settings'?withoutNullLauncherStyles(a[k]??null):a[k]??null)]))};
}

export function applyMailboxReadyWorkflow(agent) {
  const a=structuredClone(agent),w=a.workflow;
  const wait=w.nodes.first_attempt_mailbox_wait.conversation_config.agent.prompt;
  const delivery=w.nodes.first_attempt_voicemail.conversation_config.agent.prompt;
  if (wait.built_in_tools.skip_turn.params.wait_timeout_secs!==10 ||
      wait.built_in_tools.voicemail_detection!==null ||
      delivery.built_in_tools.voicemail_detection.pre_tool_speech!=='off' ||
      w.edges.mailbox_dispatch_first.target!=='first_attempt_mailbox_wait' ||
      w.edges.mailbox_dispatch_second.target!=='recorded_no_voicemail_exit') throw Error('Pinned r34 mailbox topology required');
  for (const id of edges) {
    if (id==='mailbox_wait_complete') continue;
    const condition=w.edges[id].forward_condition;
    condition.condition+=stopGuard;
    if(id.endsWith('_to_mailbox_dispatch')) condition.condition+=" A completed invitation with a text alternative must enter this dispatcher. Example: 'For a quick answer, please send me a text or leave me a voicemail.' A completed recording-ready carrier instruction also enters this dispatcher. Never infer human contact.";
  }
  w.edges.mailbox_wait_complete.forward_condition.condition=
    "Only in this actual first-attempt mailbox state: route silently to native voicemail when an ordinary invitation is complete and either the provider's skip_turn_wait_elapsed event occurred (not immediate tool success), or the latest completed carrier turn explicitly opens or reopens recording following the established mailbox greeting. "+ready+
    " No newer actual live speech, unanswered live question, callback, preference, opt-out, cancellation, takeover, hold, full/disabled mailbox or explicit no-message instruction. Live and stop edges retain priority. Never transition on a placeholder or an initial fragment.";
  wait.prompt="Actual first-attempt mailbox only. No speech. Native voicemail is unavailable here. Apply the live edge first and recording-stop edge second. "+ready+
    " If that recording-ready stage is present, immediately take mailbox_wait_complete without skip_turn. For an ordinary invitation without a later carrier recording-ready instruction, call skip_turn once with its configured ten-second timer. Its immediate result is not elapsed. On the provider elapsed continuation, take mailbox_wait_complete without speech if the invitation remains current. Never call a second timer here, even if the carrier repeats itself or a placeholder arrives. Follow the latest real speech, completed carrier instruction or stop condition; silence, incomplete announcements and active holds do not authorize delivery. A text alternative alongside voicemail is not a no-message instruction.";
  wait.built_in_tools.skip_turn.description="One speech-free ten-second settling wait for an ordinary invitation without a completed carrier recording-ready turn. Never repeat it. A completed recording-ready carrier instruction routes to delivery, not another wait; immediate tool success is not timer expiry.";
  delivery.prompt="Actual first attempt only. The mailbox guard already accepted the provider timer expiry or a completed recording-ready carrier turn. Do not wait again or speak first. A newer live interruption, question, contact preference, opt-out, cancellation or takeover routes to first_voicemail_live. A newer completed full, disabled, no-message or genuinely text-only announcement routes to first_voicemail_recording_stop. Otherwise invoke native voicemail_detection exactly once immediately, without reading the message yourself. The tool supplies the unchanged voicemailMessage. A recorded voicemail/text option or return-call promise creates no contact permission.";
  if(digest(mailboxReadyProtectedHashes(a))!==digest(mailboxReadyProtectedHashes(agent)))throw Error('Protected mailbox-ready fields changed');
  return a;
}

export function applyMailboxReadyRepair(agent,prompt) {
  if (sha256(prompt)!=='222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9' ||
      agent.conversation_config.agent.prompt.prompt!==prompt ||
      digest(comparisonBody(agent))!==R8_COMPARISON.sharedHash ||
      digest(withoutNullLauncherStyles(agent.platform_settings))!=='a94b7dd567e8d647b306ca177adc9a8cb07037a59c6b939c047610c9f2d20434') throw Error('Exact protected r34 source required');
  return applyMailboxReadyWorkflow(agent);
}
