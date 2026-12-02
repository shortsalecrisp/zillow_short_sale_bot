import assert from 'node:assert/strict';
import test from 'node:test';
import {MAILBOX_CONTEXTS} from '../src/scripts/elevenLabsMailboxDispatchRepair.mjs';
import {COMPLETED_MAILBOX_POLICY} from '../src/scripts/elevenLabsMailboxCompletionRepair.mjs';
import {applyRecordingPrecedenceRepair,applyReviewedRecordingPrecedenceLeaves,recordingPrecedenceProtectedHashes} from '../src/scripts/elevenLabsRecordingPrecedenceRepair.mjs';
const fixture=()=>({conversation_config:{agent:{prompt:{prompt:'unchanged',tools:[],built_in_tools:{voicemail_detection:null}}},tts:{model_id:'eleven_v4_turbo'},turn:{turn_model:'turn_v3',turn_timeout:1.5}},
 workflow:{nodes:{...Object.fromEntries(MAILBOX_CONTEXTS.map(s=>[s,{additional_prompt:COMPLETED_MAILBOX_POLICY+'\n\nProtected policy',edge_order:['terminal_contact_from_'+s,'terminal_guard_from_'+s,s+'_to_recorded_no_voicemail_exit',s+'_to_mailbox_dispatch']} ])),
 first_attempt_voicemail:{entry_behavior:'generate_immediately',allow_interruptions_on_entry:false,edge_order:['first_voicemail_live'],conversation_config:{agent:{first_message:'',prompt:{prompt:'old',built_in_tools:{voicemail_detection:{description:'old',disable_interruptions:true,interruption_mode:'disable_during_tool_and_turn',params:{voicemail_message:'{{voicemailMessage}}'}}}}}}}},
 edges:{...Object.fromEntries(MAILBOX_CONTEXTS.flatMap(s=>[s+'_to_recorded_no_voicemail_exit',s+'_to_mailbox_dispatch'].map(id=>[id,{forward_condition:{type:'llm',condition:'old',exit_slot:{type:'any'}},backward_condition:null}]))),
 first_voicemail_live:{forward_condition:{condition:'protected live guard'}},mailbox_dispatch_first:{forward_condition:{type:'expression',expression:{type:'eq_operator',left:{type:'dynamic_variable',name:'callAttemptNumber'},right:{type:'number_literal',value:1}}}},mailbox_dispatch_second:{target:'recorded_no_voicemail_exit'},mailbox_dispatch_unknown:{target:'terminal_guard_wait'}}},
 platform_settings:{protected:true},phone_numbers:[],whatsapp_accounts:[],procedures:{}});
test('r33 scopes bounded listening and interruption repair only to deterministic attempt-one voicemail',()=>{
 const a=fixture(),before=structuredClone(a),b=applyReviewedRecordingPrecedenceLeaves(a),first=b.workflow.nodes.first_attempt_voicemail;
 assert.deepEqual(a,before);assert.deepEqual(recordingPrecedenceProtectedHashes(a),recordingPrecedenceProtectedHashes(b));
 assert.equal(first.entry_behavior,'wait_for_user');assert.deepEqual(first.conversation_config.turn,{initial_wait_time:3,turn_timeout:3});
 assert.equal(first.allow_interruptions_on_entry,true);assert.deepEqual(first.edge_order,['first_voicemail_live','first_voicemail_recording_stop']);
 const tool=first.conversation_config.agent.prompt.built_in_tools.voicemail_detection;
 assert.equal(tool.disable_interruptions,false);assert.equal(tool.interruption_mode,'allow');assert.equal(tool.params.voicemail_message,'{{voicemailMessage}}');
 assert.equal(b.workflow.edges.first_voicemail_recording_stop.target,'recorded_no_voicemail_exit');
 assert.match(b.workflow.edges.first_voicemail_recording_stop.forward_condition.condition,/ordinary carrier instruction.*NOT this stop/);
 assert.deepEqual(b.workflow.edges.first_voicemail_live,a.workflow.edges.first_voicemail_live);
 for(const key of ['mailbox_dispatch_first','mailbox_dispatch_second','mailbox_dispatch_unknown'])assert.deepEqual(b.workflow.edges[key],a.workflow.edges[key]);
 assert.deepEqual(b.conversation_config,a.conversation_config);
 for(const s of MAILBOX_CONTEXTS){assert.deepEqual(b.workflow.nodes[s].edge_order,a.workflow.nodes[s].edge_order);assert.match(b.workflow.edges[s+'_to_recorded_no_voicemail_exit'].forward_condition.condition,/NO message invitation/);}
 assert.throws(()=>applyRecordingPrecedenceRepair(a,'unchanged'),/Exact normalized r32/);
 for(const edit of [a=>a.workflow.nodes.opening_listener.edge_order.reverse(),a=>a.workflow.nodes.first_attempt_voicemail.conversation_config.turn={},a=>a.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt.built_in_tools.voicemail_detection.params.voicemail_message='changed']){
  const c=fixture();edit(c);assert.throws(()=>applyReviewedRecordingPrecedenceLeaves(c));
 }
});
