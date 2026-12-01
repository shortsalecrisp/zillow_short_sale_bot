import assert from 'node:assert/strict';
import test from 'node:test';
import {MAILBOX_CONTEXTS,MAILBOX_POLICY} from '../src/scripts/elevenLabsMailboxDispatchRepair.mjs';
import {applyMailboxCompletionRepair,applyReviewedMailboxCompletionLeaves,mailboxCompletionProtectedHashes} from '../src/scripts/elevenLabsMailboxCompletionRepair.mjs';
const fixture=()=>({conversation_config:{agent:{prompt:{prompt:'unchanged',tools:[],built_in_tools:{voicemail_detection:null}}},tts:{model_id:'eleven_v4_turbo'}},
 workflow:{nodes:{...Object.fromEntries(MAILBOX_CONTEXTS.map(s=>[s,{additional_prompt:MAILBOX_POLICY+'\n\nProtected policy',edge_order:['terminal_contact_from_'+s,'terminal_guard_from_'+s,s+'_to_recorded_no_voicemail_exit',s+'_to_mailbox_dispatch']} ])),
 first_attempt_voicemail:{conversation_config:{agent:{prompt:{prompt:'old',built_in_tools:{voicemail_detection:{description:'old',params:{voicemail_message:'{{voicemailMessage}}'}}}}}}}},
 edges:{...Object.fromEntries(MAILBOX_CONTEXTS.flatMap(s=>[s+'_to_recorded_no_voicemail_exit',s+'_to_mailbox_dispatch'].map(id=>[id,{forward_condition:{type:'llm',condition:'old',exit_slot:{type:'any'}},backward_condition:null}]))),
 mailbox_dispatch_first:{forward_condition:{type:'expression',expression:{type:'eq_operator',left:{type:'dynamic_variable',name:'callAttemptNumber'},right:{type:'number_literal',value:1}}}},mailbox_dispatch_second:{target:'recorded_no_voicemail_exit'},mailbox_dispatch_unknown:{target:'terminal_guard_wait'}}},
 platform_settings:{protected:true},phone_numbers:[],whatsapp_accounts:[],procedures:{}});
test('completion repair changes exactly eleven reviewed leaves and retains all deterministic/live safeguards',()=>{
 const a=fixture(),before=structuredClone(a),b=applyReviewedMailboxCompletionLeaves(a);
 assert.deepEqual(a,before);assert.deepEqual(mailboxCompletionProtectedHashes(a),mailboxCompletionProtectedHashes(b));
 const paths=[];const diff=(a,b,p='')=>{if(JSON.stringify(a)===JSON.stringify(b))return;if(a&&b&&typeof a==='object'&&typeof b==='object'&&!Array.isArray(a)&&!Array.isArray(b)){for(const k of new Set([...Object.keys(a),...Object.keys(b)]))diff(a[k],b[k],p+'.'+k);}else paths.push(p);};diff(a,b);assert.equal(paths.length,11);
 for(const s of MAILBOX_CONTEXTS){
  assert.deepEqual(a.workflow.nodes[s].edge_order,b.workflow.nodes[s].edge_order);
  assert.match(b.workflow.edges[s+'_to_recorded_no_voicemail_exit'].forward_condition.condition,/MUST NOT use this edge on EITHER attempt/);
  assert.match(b.workflow.edges[s+'_to_mailbox_dispatch'].forward_condition.condition,/ENTIRE/);
  assert.match(b.workflow.edges[s+'_to_mailbox_dispatch'].forward_condition.condition,/unfinished invitation NEVER qualifies/);
 }
 assert.deepEqual(a.workflow.edges.mailbox_dispatch_first,b.workflow.edges.mailbox_dispatch_first);
 assert.equal(b.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt.built_in_tools.voicemail_detection.params.voicemail_message,'{{voicemailMessage}}');
 for(const mutate of [a=>a.workflow.nodes.opening_listener.edge_order.reverse(),a=>a.workflow.nodes.opening_listener.additional_prompt='drift']){const c=fixture();mutate(c);assert.throws(()=>applyReviewedMailboxCompletionLeaves(c));}
 assert.throws(()=>applyMailboxCompletionRepair(a,'unchanged'),/Exact normalized r31/);
});
