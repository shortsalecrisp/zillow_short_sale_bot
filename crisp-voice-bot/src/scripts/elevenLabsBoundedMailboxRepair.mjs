import {comparisonBody,digest} from './verifyElevenLabsComparison.mjs';
import {sha256} from './syncElevenLabsPromptOnly.mjs';

export const MAILBOX_SETTLE_SECONDS=10;
export const MAILBOX_WAIT_POLICY='First-attempt-only quiet mailbox settling state. Never speak or recite voicemailMessage. Native voicemail is NOT available here. On entry call skip_turn ONCE to start its configured ten-second silent timer. Its immediate success result does NOT mean the wait elapsed. Stay silent until the provider skip_turn_wait_elapsed / wait-elapsed continuation, not another caller greeting. On that timer continuation, take mailbox_wait_complete without a spoken check-in or another skip_turn if the completed message invitation is still current. A placeholder, the tool result, or a timer event is not new caller speech and must not restart the timer. If a NEW carrier instruction arrives during the wait, listen to its ENTIRE instruction; when complete start one fresh ten-second skip_turn wait for that new instruction, never the old one. Do not speak a check-in. A genuine live question, correction, callback, information preference, opt-out, cancellation, takeover or pending live question takes mailbox_wait_live first. A completed full/disabled/no-message/text-only announcement takes mailbox_wait_stop second. Incomplete recordings and active holds never authorize delivery or ending. Only the elapsed quiet timer with a completed ordinary message invitation can take mailbox_wait_complete.';
export const MAILBOX_DELIVERY_POLICY='The deterministic actual first-attempt gate and the separate mailbox quiet-wait state led here only AFTER its skip_turn wait elapsed. Do not wait for another user turn, beep or placeholder. Check the latest caller turn first: actual live speech/questions/preferences/opt-out/takeover take first_voicemail_live; a superseding completed full/disabled/no-message/text-only recording takes first_voicemail_recording_stop. Otherwise invoke voicemail_detection ONCE immediately without any speech, pre-tool recitation or extra wait. The native tool alone supplies the unchanged voicemailMessage and terminates. Do not speak the message yourself, repeat the tool, or interpret a recording as contact consent.';
const COMPLETE='Only after this entry has actually completed its ten-second skip_turn silent wait: the provider wait-elapsed / skip_turn_wait_elapsed continuation has occurred, not merely the immediate tool success result. The ordinary message invitation is complete, no carrier is still speaking and no new full/disabled/no-message notice, genuine live speech, pending live question, hold, callback/preference, opt-out, cancellation or takeover supersedes it. A placeholder alone is not completion; never take this edge on initial entry or before the timer elapsed. Route silently without a check-in.';
const edge=(source,target,condition)=>({source,target,forward_condition:{type:'llm',condition,label:null,exit_slot:{type:'any'}},backward_condition:null});

export function boundedMailboxProtectedHashes(agent){
 const a=structuredClone(agent);delete a.conversation_config.agent.prompt.tools;
 const f=a.workflow.nodes.first_attempt_voicemail;
 delete f.entry_behavior;delete f.conversation_config.agent.prompt.prompt;
 const t=f.conversation_config.agent.prompt.built_in_tools.voicemail_detection;
 delete t.description;delete t.pre_tool_speech;
 delete a.workflow.edges.mailbox_dispatch_first.target;
 delete a.workflow.nodes.first_attempt_mailbox_wait;
 for(const id of ['mailbox_wait_live','mailbox_wait_stop','mailbox_wait_complete'])delete a.workflow.edges[id];
 return {unchanged:digest({conversation_config:a.conversation_config,workflow:a.workflow}),...Object.fromEntries(['platform_settings','phone_numbers','whatsapp_accounts','procedures'].map(k=>[k,digest(agent[k]??null)]))};
}

export function applyBoundedMailboxWorkflow(agent){
 const a=structuredClone(agent),w=a.workflow,f=w.nodes.first_attempt_voicemail;
 if(f.entry_behavior!=='wait_for_user'||f.allow_interruptions_on_entry!==true||
   JSON.stringify(f.edge_order)!==JSON.stringify(['first_voicemail_live','first_voicemail_recording_stop'])||
   w.edges.mailbox_dispatch_first.target!=='first_attempt_voicemail'||
   a.conversation_config.agent.prompt.built_in_tools.voicemail_detection!==null||
   f.conversation_config.agent.prompt.built_in_tools.voicemail_detection.params.voicemail_message!=='{{voicemailMessage}}')throw Error('Pinned r33 first-attempt topology required');
 if(w.nodes.first_attempt_mailbox_wait||['mailbox_wait_live','mailbox_wait_stop','mailbox_wait_complete'].some(id=>w.edges[id]))throw Error('Mailbox wait already present');
 const skip=structuredClone(a.conversation_config.agent.prompt.built_in_tools.skip_turn);
 if(skip?.type!=='system'||skip.params?.system_tool_type!=='skip_turn')throw Error('Existing native silent wait tool required');
 Object.assign(skip,{description:'Start one ten-second silent mailbox-settling wait on entry or after a NEW completed carrier instruction. No speech. Its immediate result is not timer completion; continue only after the provider wait-elapsed event. No repeated wait on placeholders or timer continuation.',pre_tool_speech:'off',disable_interruptions:false,interruption_mode:'allow'});
 skip.params.wait_timeout_secs=MAILBOX_SETTLE_SECONDS;
 const wait=structuredClone(f);
 Object.assign(wait,{label:'First Attempt Quiet Mailbox Timer',entry_behavior:'generate_immediately',edge_order:['mailbox_wait_live','mailbox_wait_stop','mailbox_wait_complete'],position:{x:80,y:650}});
 wait.conversation_config.agent.prompt.prompt=MAILBOX_WAIT_POLICY;
 wait.conversation_config.agent.prompt.built_in_tools.voicemail_detection=null;
 wait.conversation_config.agent.prompt.built_in_tools.skip_turn=skip;
 w.nodes.first_attempt_mailbox_wait=wait;
 w.edges.mailbox_dispatch_first.target='first_attempt_mailbox_wait';
 w.edges.mailbox_wait_live=edge('first_attempt_mailbox_wait','main_conversation',w.edges.first_voicemail_live.forward_condition.condition);
 w.edges.mailbox_wait_stop=edge('first_attempt_mailbox_wait','recorded_no_voicemail_exit',w.edges.first_voicemail_recording_stop.forward_condition.condition);
 w.edges.mailbox_wait_complete=edge('first_attempt_mailbox_wait','first_attempt_voicemail',COMPLETE);
 f.entry_behavior='generate_immediately';
 f.conversation_config.agent.prompt.prompt=MAILBOX_DELIVERY_POLICY;
 const tool=f.conversation_config.agent.prompt.built_in_tools.voicemail_detection;
 tool.pre_tool_speech='off';
 tool.description='Invoke exactly once only after the dedicated first-attempt quiet timer elapsed and the entire carrier instruction finished. No pre-tool speech or message recitation. A later live turn or full/disabled/no-message recording takes the protected edge instead. Native voicemail alone supplies the unchanged voicemailMessage and terminates.';
 if(digest(boundedMailboxProtectedHashes(a))!==digest(boundedMailboxProtectedHashes(agent)))throw Error('Protected bounded-mailbox fields changed');
 return a;
}

export function applyBoundedMailboxRepair(agent,prompt){
 if(sha256(prompt)!=='222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9'||agent.conversation_config.agent.prompt.prompt!==prompt||digest(comparisonBody(agent))!=='ea0c7d6b9a257abbe541a7b51701a494b4a31966d50fbaae4f9e098219ccb00f')throw Error('Exact normalized r33 source required');
 return applyBoundedMailboxWorkflow(agent);
}

// This inactive branch was independently read back after the accepted PATCH.
export function prepareBoundedMailboxCandidate(agent,prompt){
 if(agent.agent_id==='agent_9901kpkhs1cmfgj8w9vm199nc92j'&&agent.branch_id==='agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks'&&
   agent.version_id==='agtvrsn_0201m8wz1wegf3csnvhj81sk5rwf'&&agent.conversation_config?.agent?.prompt?.prompt===prompt&&
   sha256(prompt)==='222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9'&&
   digest(comparisonBody(agent))==='a1644cdf5dc5c5ce16838b89e9129df43396147b43dfb6fb35e814be33dcffab')return structuredClone(agent);
 return applyBoundedMailboxRepair(agent,prompt);
}
