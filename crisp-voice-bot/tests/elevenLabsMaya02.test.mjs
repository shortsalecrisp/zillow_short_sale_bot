import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { applyMaya02, insertMaya02Instruction, maya02Instruction, maya02Reply } from '../src/scripts/elevenLabsMaya02.mjs';
import { extractPrompt } from '../src/scripts/syncElevenLabsPromptOnly.mjs';

const doc = extractPrompt(readFileSync(new URL('../docs/elevenlabs-agent-prompt.md', import.meta.url), 'utf8'));
const original = doc.replace('\n' + maya02Instruction, '');
const transformed = insertMaya02Instruction(original);

test('negotiation and exception requests get the one exact approved reply and wait', () => {
  assert.equal(maya02Reply, "The standard fee is $5,000, paid by the buyer at closing if the sale closes. You and the seller don’t pay it. I don’t have information about exceptions.");
  assert.match(maya02Instruction, /live caller’s explicit question about negotiating the standard fee or making a fee exception/);
  assert.ok(maya02Instruction.includes('“' + maya02Reply + '” Then wait.'));
  assert.ok(transformed.includes(maya02Instruction));
});

test('standard fee facts and explicit email, callback and live-transfer paths survive byte-for-byte', () => {
  assert.equal(transformed.replace('\n' + maya02Instruction, ''), original);
  assert.match(original, /Who pays: "The buyer pays the flat fee at closing, only if the deal closes."/);
  assert.match(original, /No transfer, callback, or pitch/);
  assert.match(original, /For an email request, confirm the address and use the information-only path/);
  assert.match(original, /For an explicit request to speak to Yoni now, confirm live permission once/);
  assert.match(maya02Instruction, /existing requested-contact and consent rules for a separate explicit email, callback, or transfer request/);
  assert.throws(() => insertMaya02Instruction(transformed), /already present/);
  assert.throws(() => applyMaya02({ agent_id: 'agent_9901kpkhs1cmfgj8w9vm199nc92j' }), /exact reviewed R46/);
});
