import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import test from 'node:test';
import {applyOutreachPrompt,previousBusinessPrompt,opening,bridge,invitation,listingCheck} from '../src/scripts/elevenLabsOutreachPrompt.mjs';
import {extractPrompt,sha256} from '../src/scripts/syncElevenLabsPromptOnly.mjs';
import {APPROVED_FEE} from '../src/scripts/elevenLabsFeePrompt.mjs';

const approved=extractPrompt(await readFile(new URL('../docs/elevenlabs-agent-prompt-r39.md',import.meta.url),'utf8'));
const old=previousBusinessPrompt(approved);
const bare='Is {{streetAddress}} your listing?';
const screen='Hi, {{assistantName}} with Crisp Short Sales. '+bare;
const intro='Hi, this is {{assistantName}} with Crisp Short Sales. We help with short-sale lender paperwork. '+bare;
const reason='Would help with lender paperwork or calls be useful for this listing?';
const policy='If that new reply contains no question, correction, hearing issue or requested next step, say exactly: "'+reason+'" Briefly explain what Crisp handles, then use the base prompt\'s single explicit live-Yoni-now offer and wait.';
const recovery='"I\'m here. '+reason+'"';
const node=prompt=>({conversation_config:{agent:{prompt:{prompt,tool_ids:['preserved']}}}});
function fixture(){
  return {...node(old),workflow:{nodes:{
    opening_listener:node(old+'\n\n[CRISP_OPENING_HANDOFF_POLICY]\n'+[intro,intro,intro,screen,screen,bare,policy,recovery].join('\n')),
    short_listing_recovery:node([intro,screen,screen,bare,recovery].join('\n')),
    main_conversation:{additional_prompt:[intro,intro,policy].join('\n')},
    mailbox:node('Do not touch')
  },edges:{guard:{condition:'check permission'}}},platform_settings:{protected:true}};
}

test('R39 updates each mirrored opening with explicit AI identity and preserves tools and contact gates',()=>{
  const source=fixture(),after=applyOutreachPrompt(source);
  assert.deepEqual(source,fixture());
  const main=after.conversation_config.agent.prompt.prompt;
  assert.equal(main,approved);
  assert(main.includes(bridge) && main.includes(invitation) && main.includes(APPROVED_FEE));
  assert(main.includes("What's been holding things up?"));
  assert(main.includes('Yoni can help find out why the bank keeps asking for the same paperwork. Would you like me to see if he can join us now?'));
  assert.equal(sha256(old),'7263d92e31a0759b2fa2e0a497c2f9673d86fdffd765e00208df4ed3f1f62461');
  const nodes=after.workflow.nodes;
  const listener=nodes.opening_listener.conversation_config.agent.prompt.prompt;
  const repair=nodes.short_listing_recovery.conversation_config.agent.prompt.prompt;
  assert(listener.startsWith(main+'\n\n[CRISP_OPENING_HANDOFF_POLICY]'));
  assert(repair.includes(listingCheck));
  for(const body of [main,listener,nodes.main_conversation.additional_prompt,repair]){
    assert(body.includes(opening));
    for(const text of [intro,screen,bare,reason])assert(!body.includes(text));
  }
  const restored=structuredClone(after);
  for(const item of [restored,restored.workflow.nodes.opening_listener,restored.workflow.nodes.short_listing_recovery]){
    const prior=item===restored?source:item===restored.workflow.nodes.opening_listener?source.workflow.nodes.opening_listener:source.workflow.nodes.short_listing_recovery;
    item.conversation_config.agent.prompt.prompt=prior.conversation_config.agent.prompt.prompt;
  }
  restored.workflow.nodes.main_conversation.additional_prompt=source.workflow.nodes.main_conversation.additional_prompt;
  assert.deepEqual(restored,source);
});
test('reapplication, missing mirrors and unverified business edits fail before any mutation',()=>{
  assert.throws(()=>applyOutreachPrompt(applyOutreachPrompt(fixture())));
  const missing=fixture();
  missing.workflow.nodes.main_conversation.additional_prompt=intro;
  assert.throws(()=>applyOutreachPrompt(missing));
  assert.throws(()=>previousBusinessPrompt(approved+' unexpected'));
  const drift=fixture();
  drift.workflow.nodes.opening_listener.conversation_config.agent.prompt.prompt='stale';
  assert.throws(()=>applyOutreachPrompt(drift));
});

test('R40 keeps the control wording and tests only the approved short opener and help question', async () => {
  const { applyCallReviewPrompt, shortOpening, shortBridge } = await import('../src/scripts/elevenLabsCallReviewR40.mjs');
  const source = applyOutreachPrompt(fixture());
  // Provider mirrors use quoted direct speech rather than bare test-fixture lines.
  const nodes = source.workflow.nodes;
  for (const name of ['opening_listener', 'short_listing_recovery']) {
    const prompt = nodes[name].conversation_config.agent.prompt;
    prompt.prompt = prompt.prompt.split('\n').map(line => line === opening ? '"' + opening + '"' : line).join('\n');
  }
  nodes.main_conversation.additional_prompt = nodes.main_conversation.additional_prompt.split('\n')
    .map(line => line === opening ? '"' + opening + '"' : line).join('\n');
  source.conversation_config.agent.dynamic_variables = { dynamic_variable_placeholders: { firstName: 'Pat' } };
  source.workflow.nodes.callback_after_unavailable = {additional_prompt:
    'If the caller has not chosen another next step, say once: "He isn\'t available right now. Would you like me to request a callback?" Then wait. Only a clear yes to that callback offer allows asking their preferred time.'};
  const updated = applyCallReviewPrompt(source, APPROVED_FEE);
  const root = updated.conversation_config.agent.prompt.prompt;
  assert(root.includes(opening) && root.includes(bridge));
  assert(root.includes(shortOpening) && root.includes(shortBridge));
  assert(root.includes('{{shortOpeningPilotArm}} equals short'));
  assert(root.includes('A tool error, timeout, missing result, or declined check cannot authorize a transfer.'));
  assert.equal(updated.conversation_config.agent.dynamic_variables.dynamic_variable_placeholders.shortOpeningPilotArm, 'outside');
  assert(!('shortOpeningPilotArm' in source.conversation_config.agent.dynamic_variables.dynamic_variable_placeholders));
  assert.deepEqual(updated.workflow.edges, source.workflow.edges);
  assert.deepEqual(updated.workflow.nodes.mailbox, source.workflow.nodes.mailbox);
  assert.throws(() => applyCallReviewPrompt(updated, APPROVED_FEE));
});
