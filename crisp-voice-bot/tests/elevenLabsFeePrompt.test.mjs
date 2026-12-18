import {previousBusinessPrompt} from '../src/scripts/elevenLabsOutreachPrompt.mjs';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import test from 'node:test';
import {applyFeePrompt, APPROVED_FEE, PRIOR_FEE, feePromptHashes} from '../src/scripts/elevenLabsFeePrompt.mjs';
import {extractPrompt, sha256} from '../src/scripts/syncElevenLabsPromptOnly.mjs';
import {comparisonV4MailboxReleaseBody, digest} from '../src/scripts/verifyElevenLabsComparison.mjs';

const approved = previousBusinessPrompt(extractPrompt(await readFile(new URL('../docs/elevenlabs-agent-prompt-r39.md',import.meta.url),'utf8')));
const original = approved.replace(APPROVED_FEE, () => PRIOR_FEE);
const suffix = '\n\n[CRISP_OPENING_HANDOFF_POLICY]\nFrozen opener, transfer and callback policy.';
const fixture = text => ({
  conversation_config: {
    agent: {prompt: {prompt:text, tool_ids:['unchanged'], enable_deferred_tool_loading:false}},
    tts: {model_id:'eleven_v4_turbo'},
  },
  workflow: {nodes: {
    opening_listener:{conversation_config:{agent:{prompt:{prompt:text+suffix}}}},
    voicemail: {additional_prompt:'No changes here'},
  },edges:{}},
  phone_numbers: [], platform_settings: {protected:true},
});

test('only the two approved R37 fee answers change and source data stays intact', () => {
  const source=fixture(original), candidate=applyFeePrompt(source);
  assert.equal(sha256(original),'222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9');
  assert.equal(sha256(approved),'7263d92e31a0759b2fa2e0a497c2f9673d86fdffd765e00208df4ed3f1f62461');
  assert.deepEqual(candidate,fixture(approved));
  assert.deepEqual(source,fixture(original));
  const body=comparisonV4MailboxReleaseBody(candidate,{reconcileR37Conditions:true});
  assert.deepEqual(feePromptHashes(candidate),{sharedHash:digest(body), workflowHash:digest(body.workflow)});
  assert.notDeepEqual(feePromptHashes(source),feePromptHashes(candidate));
});

test('fee candidate rejects changed roots, changed embedded copies, or repeated application', () => {
  for (const text of [original+' extra', original.replace(PRIOR_FEE,''), approved]) {
    assert.throws(()=>applyFeePrompt(fixture(text)));
  }
  for (const text of [approved+suffix, original+suffix+PRIOR_FEE, original]) {
    const source=fixture(original);
    source.workflow.nodes.opening_listener.conversation_config.agent.prompt.prompt=text;
    assert.throws(()=>applyFeePrompt(source));
  }
});
