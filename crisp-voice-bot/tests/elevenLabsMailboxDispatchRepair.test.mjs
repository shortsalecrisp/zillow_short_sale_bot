import {previousBusinessPrompt} from '../src/scripts/elevenLabsOutreachPrompt.mjs';
import assert from 'node:assert/strict';
import test from 'node:test';
import {readFile, mkdtemp, writeFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {extractPrompt, sha256} from '../src/scripts/syncElevenLabsPromptOnly.mjs';
import {comparisonBody,digest} from '../src/scripts/verifyElevenLabsComparison.mjs';
import {applyMailboxDispatchRepair, prepareMailboxReleaseCandidate, mailboxProtectedHashes, MAILBOX_CONTEXTS} from '../src/scripts/elevenLabsMailboxDispatchRepair.mjs';
import {syncComparisonPrompts} from '../src/scripts/syncElevenLabsComparisonPrompts.mjs';
import {APPROVED_FEE, PRIOR_FEE} from '../src/scripts/elevenLabsFeePrompt.mjs';
// This migration expects the exact R30 body. Reconstruct and check its original hash.
const prompt=previousBusinessPrompt(extractPrompt(await readFile(new URL('../docs/elevenlabs-agent-prompt-r39.md',import.meta.url),'utf8')))
  .replace(APPROVED_FEE, () => PRIOR_FEE);
assert.equal(sha256(prompt), '222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9');
const ids=['agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks','agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv'];
function fixture(i=0){
  const nodes={recorded_no_voicemail_exit:{type:'end',edge_order:[]},terminal_guard_wait:{type:'override_agent'}},edges={};
  for(const s of MAILBOX_CONTEXTS){nodes[s]={type:'override_agent',additional_prompt:'Protected live policy',edge_order:['terminal_contact_from_'+s,'terminal_guard_from_'+s,s+'_to_recorded_no_voicemail_exit'],conversation_config:{agent:{prompt:{built_in_tools:{voicemail_detection:null}}}}};}
  return {agent_id:'agent_9901kpkhs1cmfgj8w9vm199nc92j',branch_id:ids[i],version_id:'old_'+i,
    conversation_config:{agent:{prompt:{prompt,llm:'gpt-4.1',tools:[],tool_ids:['protected'],built_in_tools:{
      skip_turn:{params:{system_tool_type:'skip_turn'}},
      voicemail_detection:{params:{system_tool_type:'voicemail_detection',voicemail_message:'{{voicemailMessage}}'}}}}},
      tts:{model_id:i?'eleven_v4_turbo':'eleven_flash_v2',voice_id:'eryn'},turn:{turn_model:'turn_v3'}},
    workflow:{nodes,edges},platform_settings:{protected:true},phone_numbers:[],whatsapp_accounts:[],procedures:{}};
}
test('message tool exists only behind the deterministic first-attempt gate; live guards remain first',()=>{
 const a=fixture(),before=structuredClone(a),b=applyMailboxDispatchRepair(a,prompt);
 assert.deepEqual(a,before);assert.deepEqual(mailboxProtectedHashes(a),mailboxProtectedHashes(b));
 assert.equal(b.conversation_config.agent.prompt.built_in_tools.voicemail_detection,null);
 assert.equal(digest(comparisonBody(b)),digest(comparisonBody(applyMailboxDispatchRepair(fixture(1),prompt))));
 for(const s of MAILBOX_CONTEXTS){assert.deepEqual(b.workflow.nodes[s].edge_order.slice(0,3),a.workflow.nodes[s].edge_order);}
 const incoming=Object.entries(b.workflow.edges).filter(([,e])=>e.target==='first_attempt_voicemail');
 assert.equal(incoming.length,1);assert.equal(incoming[0][0],'mailbox_dispatch_first');
 const evaluate=(expression,attempt)=>expression.type==='or_operator'?expression.children.some(e=>evaluate(e,attempt)):attempt===expression.right.value;
 for(const attempt of [1,'1'])assert.equal(evaluate(incoming[0][1].forward_condition.expression,attempt),true);
 for(const attempt of [2,'2',null,undefined,0,'01',true,'',{},[]])assert.equal(evaluate(incoming[0][1].forward_condition.expression,attempt),false);
 assert.equal(b.workflow.edges.mailbox_dispatch_second.target,'recorded_no_voicemail_exit');
 assert.equal(b.workflow.edges.mailbox_dispatch_unknown.target,'terminal_guard_wait');
 assert.equal(b.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt.built_in_tools.skip_turn,null);
 assert.equal(b.workflow.nodes.first_attempt_voicemail.conversation_config.agent.prompt.built_in_tools.voicemail_detection.params.voicemail_message,'{{voicemailMessage}}');
 assert.equal(b.workflow.nodes.recorded_mailbox_dispatch.edge_order[0],'main_conversation_to_mailbox_dispatch');
 assert.match(b.workflow.edges.main_conversation_to_mailbox_dispatch.backward_condition.condition,/NEW actual live caller/);
 const pairs=new Set();for(const e of Object.values(b.workflow.edges)){const pair=[e.source,e.target].sort().join(':');assert.ok(!pairs.has(pair),'duplicate bidirectional node pair');pairs.add(pair);}
 assert.equal(b.workflow.nodes.first_attempt_voicemail.edge_order[0],'first_voicemail_live');
 assert.throws(()=>applyMailboxDispatchRepair(b,prompt));
 b.version_id='agtvrsn_6801m8kv90r0fw6tc0vyjznzb0zv';
 assert.throws(()=>prepareMailboxReleaseCandidate(b,prompt),'the resume version alone cannot authorize an unpinned body');
 for(const mutate of [a=>a.workflow.nodes.opening_listener.edge_order.reverse(),a=>a.conversation_config.agent.prompt.prompt+='drift',a=>a.workflow.nodes.recorded_no_voicemail_exit.type='tool']){const a=fixture();mutate(a);assert.throws(()=>applyMailboxDispatchRepair(a,prompt));}
});
test('paired mailbox publisher requires dry-run, preserves allocation and writes only reviewed fields',async t=>{
 const dir=await mkdtemp(path.join(tmpdir(),'mailbox-profile-'));t.after(()=>rm(dir,{recursive:true,force:true}));
 const promptPath=path.join(dir,'prompt.md');await writeFile(promptPath,'## Prompt\n'+prompt);
 let agents=[fixture(),fixture(1)],allocation=[0,100],writes=[];
 const fetcher=async(url,o)=>{
  if(url.endsWith('/branches'))return{ok:true,json:async()=>({meta:{total:2},results:ids.map((id,i)=>({id,is_archived:false,current_live_percentage:allocation[i]}))})};
  const i=ids.indexOf(new URL(url).searchParams.get('branch_id'));assert.ok(i>=0);
  if(o.method==='PATCH'){writes.push(i);const body=JSON.parse(o.body);assert.deepEqual(Object.keys(body).sort(),['conversation_config','workflow']);
   assert.deepEqual(Object.keys(body.conversation_config.agent.prompt),['built_in_tools']);
   agents[i].conversation_config.agent.prompt.built_in_tools=body.conversation_config.agent.prompt.built_in_tools;agents[i].workflow=body.workflow;agents[i].version_id='new_'+i;
  }else assert.equal(o.method,'GET');return{ok:true,json:async()=>structuredClone(agents[i])};
 };
 const opts={apiKey:'synthetic',agentId:agents[0].agent_id,branches:agents.map(a=>({id:a.branch_id,version:a.version_id,promptHash:sha256(prompt)})),promptPath,receiptDir:dir,repairMailboxDispatch:true};
 await assert.rejects(syncComparisonPrompts({...opts,apply:true},fetcher));assert.deepEqual(writes,[]);
 allocation=[50,50];await assert.rejects(syncComparisonPrompts(opts,fetcher),/0 \/ v4 100/);allocation=[0,100];
 await syncComparisonPrompts(opts,fetcher);const result=await syncComparisonPrompts({...opts,apply:true},fetcher);
 assert.deepEqual(writes,[0,1]);assert.deepEqual(result.trafficPercent,[0,100]);assert.equal(result.realCallsPlaced,false);
});
