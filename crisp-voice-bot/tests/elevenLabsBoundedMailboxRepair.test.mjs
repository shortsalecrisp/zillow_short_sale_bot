import assert from 'node:assert/strict';
import test from 'node:test';
import {applyBoundedMailboxWorkflow,applyBoundedMailboxRepair,boundedMailboxProtectedHashes,MAILBOX_SETTLE_SECONDS} from '../src/scripts/elevenLabsBoundedMailboxRepair.mjs';
import {applyMailboxReadyWorkflow,mailboxReadyProtectedHashes} from '../src/scripts/elevenLabsMailboxReadyRepair.mjs';
function fixture(){
 const vm={type:'system',name:'voicemail_detection',description:'old',pre_tool_speech:'auto',disable_interruptions:false,interruption_mode:'allow',params:{system_tool_type:'voicemail_detection',voicemail_message:'{{voicemailMessage}}'}};
 const first={type:'override_agent',entry_behavior:'wait_for_user',allow_interruptions_on_entry:true,edge_order:['first_voicemail_live','first_voicemail_recording_stop'],position:{x:80,y:750},conversation_config:{turn:{initial_wait_time:3,turn_timeout:3},agent:{prompt:{prompt:'old',tool_ids:[],built_in_tools:{skip_turn:null,voicemail_detection:vm}}}}};
 const edges={
  first_voicemail_live:{source:'first_attempt_voicemail',target:'main_conversation',forward_condition:{type:'llm',condition:'Protected live guard'},backward_condition:null},
  first_voicemail_recording_stop:{source:'first_attempt_voicemail',target:'recorded_no_voicemail_exit',forward_condition:{type:'llm',condition:'Protected completed full/no-message guard'},backward_condition:null},
  mailbox_dispatch_first:{source:'recorded_mailbox_dispatch',target:'first_attempt_voicemail',forward_condition:{type:'expression',expression:{type:'eq_operator',left:{type:'dynamic_variable',name:'callAttemptNumber'},right:{type:'number_literal',value:1}}}},
  mailbox_dispatch_second:{target:'recorded_no_voicemail_exit',forward_condition:{type:'expression',expression:'attempt2'}},
  mailbox_dispatch_unknown:{target:'terminal_guard_wait'}
 };
 return {conversation_config:{tts:{model_id:'eleven_v4_turbo'},turn:{turn_model:'turn_v3'},agent:{prompt:{prompt:'protected root',tools:[],built_in_tools:{voicemail_detection:null,skip_turn:{type:'system',name:'skip_turn',pre_tool_speech:'auto',disable_interruptions:true,params:{system_tool_type:'skip_turn',wait_timeout_secs:-1}}}}}},workflow:{nodes:{first_attempt_voicemail:first},edges},platform_settings:{protected:true},phone_numbers:[],whatsapp_accounts:[],procedures:{}};
}
test('r34 first attempt uses a native bounded silent timer before a speech-free native delivery state',()=>{
 const a=fixture(),before=structuredClone(a),b=applyBoundedMailboxWorkflow(a),wait=b.workflow.nodes.first_attempt_mailbox_wait,delivery=b.workflow.nodes.first_attempt_voicemail;
 assert.deepEqual(a,before);assert.deepEqual(boundedMailboxProtectedHashes(a),boundedMailboxProtectedHashes(b));assert.deepEqual(b.conversation_config,a.conversation_config);
 assert.equal(wait.entry_behavior,'generate_immediately');assert.equal(wait.allow_interruptions_on_entry,true);assert.equal(wait.conversation_config.agent.prompt.built_in_tools.voicemail_detection,null);
 const skip=wait.conversation_config.agent.prompt.built_in_tools.skip_turn;assert.equal(skip.params.wait_timeout_secs,MAILBOX_SETTLE_SECONDS);assert.equal(MAILBOX_SETTLE_SECONDS,10);assert.equal(skip.pre_tool_speech,'off');assert.equal(skip.disable_interruptions,false);assert.equal(skip.interruption_mode,'allow');
 assert.deepEqual(wait.edge_order,['mailbox_wait_live','mailbox_wait_stop','mailbox_wait_complete']);assert.match(b.workflow.edges.mailbox_wait_complete.forward_condition.condition,/not merely the immediate tool success/);assert.match(wait.conversation_config.agent.prompt.prompt,/must not restart the timer/);
 assert.equal(b.workflow.edges.mailbox_dispatch_first.target,'first_attempt_mailbox_wait');assert.deepEqual(b.workflow.edges.mailbox_dispatch_first.forward_condition,a.workflow.edges.mailbox_dispatch_first.forward_condition);
 for(const id of ['mailbox_dispatch_second','mailbox_dispatch_unknown','first_voicemail_live','first_voicemail_recording_stop'])assert.deepEqual(b.workflow.edges[id],a.workflow.edges[id]);
 assert.equal(delivery.entry_behavior,'generate_immediately');const vm=delivery.conversation_config.agent.prompt.built_in_tools.voicemail_detection;assert.equal(vm.pre_tool_speech,'off');assert.equal(vm.params.voicemail_message,'{{voicemailMessage}}');assert.equal(vm.interruption_mode,'allow');assert.equal(delivery.conversation_config.agent.prompt.built_in_tools.skip_turn,null);
 assert.equal(b.workflow.edges.mailbox_wait_live.forward_condition.condition,a.workflow.edges.first_voicemail_live.forward_condition.condition);assert.equal(b.workflow.edges.mailbox_wait_stop.forward_condition.condition,a.workflow.edges.first_voicemail_recording_stop.forward_condition.condition);
 assert.throws(()=>applyBoundedMailboxWorkflow(b),/Pinned r33/);assert.throws(()=>applyBoundedMailboxRepair(a,'protected root'),/Exact normalized r33/);
});

test('r35 keeps a single wait and advances a completed carrier prompt without touching attempt gates',()=>{
 const r34=applyBoundedMailboxWorkflow(fixture());
 for(const listener of ['opening_listener','main_conversation','short_listing_recovery']){
   for(const kind of ['recorded_no_voicemail_exit','mailbox_dispatch'])r34.workflow.edges[listener+'_to_'+kind]={
     target:kind,forward_condition:{type:'llm',condition:'Protected existing guard.'}
   };
 }
 const r35=applyMailboxReadyWorkflow(r34),w=r35.workflow,wait=w.nodes.first_attempt_mailbox_wait;
 assert.deepEqual(mailboxReadyProtectedHashes(r35),mailboxReadyProtectedHashes(r34));
 assert.deepEqual(w.edges.mailbox_dispatch_second,r34.workflow.edges.mailbox_dispatch_second);
 assert.deepEqual(w.edges.mailbox_dispatch_unknown,r34.workflow.edges.mailbox_dispatch_unknown);
 assert.deepEqual(w.edges.mailbox_wait_live,r34.workflow.edges.mailbox_wait_live);
 assert.deepEqual(wait.edge_order,['mailbox_wait_live','mailbox_wait_stop','mailbox_wait_complete']);
 assert.match(wait.conversation_config.agent.prompt.prompt,/Never call a second timer/);
 assert.match(w.edges.mailbox_wait_complete.forward_condition.condition,/Nothing has been recorded/);
 assert.match(w.edges.opening_listener_to_recorded_no_voicemail_exit.forward_condition.condition,/never text-only/);
 assert.equal(w.nodes.first_attempt_voicemail.conversation_config.agent.prompt.built_in_tools.voicemail_detection.pre_tool_speech,'off');
});
