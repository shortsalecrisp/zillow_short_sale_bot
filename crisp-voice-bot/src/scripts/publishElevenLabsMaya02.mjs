import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
import { setTimeout as wait } from 'node:timers/promises';
import { extractPrompt } from './syncElevenLabsPromptOnly.mjs';
import { applyMaya02, assertMaya02Fields } from './elevenLabsMaya02.mjs';
import {
  R46_PRODUCTION as old, validateV4Production, digest, comparisonV4MailboxReleaseBody,
  verifyLiveTransferAudio, verifyLiveMailboxGuard, verifyLiveMailboxWait,
} from './verifyElevenLabsComparison.mjs';

const oldBackend = 'f4fccf34bfa172870442561bb22fb4b1d98f7fe0';
const apiKey = process.env.ELEVENLABS_API_KEY;
const token = process.env.GOOGLE_APPS_SCRIPT_TOKEN;
const service = 'https://crisp-voice-bot.onrender.com';
const endpoint = 'https://api.elevenlabs.io/v1/convai/agents/' + old.agentId;
const branch = i => endpoint + '?branch_id=' + old.arms[i].branchId;
const doc = new URL('../../docs/elevenlabs-agent-prompt.md', import.meta.url);
const body = agent => comparisonV4MailboxReleaseBody(agent, {
  reconcileR37Conditions: true, reconcileDecember18Readback: true, reconcileDecember21Readback: true,
});
const zones = JSON.parse(await readFile(new URL('../config/us-city-timezones.json', import.meta.url), 'utf8')).zones;
const git = (...args) => execFileSync('git', args, { encoding: 'utf8', timeout: 25_000 }).trim();
const root = agent => agent.conversation_config.agent.prompt.prompt;

async function json(url, headers, patch) {
  const r = await fetch(url, {
    method: patch ? 'PATCH' : 'GET', headers, redirect: 'error', signal: AbortSignal.timeout(30_000),
    ...(patch && { body: JSON.stringify(patch) }),
  });
  if (!r.ok) throw Error((patch ? 'PATCH' : 'GET') + ' HTTP ' + r.status + ' ' + new URL(url).pathname);
  return r.json();
}
const readProvider = url => json(url, { 'xi-api-key': apiKey });
const allocation = () => readProvider(endpoint + '/branches');
const readPair = () => Promise.all([readProvider(branch(0)), readProvider(branch(1))]);
const checkTools = async () => {
  const tools = await Promise.all([verifyLiveTransferAudio({ apiKey }), verifyLiveMailboxGuard({ apiKey }), verifyLiveMailboxWait({ apiKey })]);
  assert.ok(tools.every(x => x.ok));
};
const withPins = (plan, versions) => ({ ...old, sharedHash: plan.sharedHash, workflowHash: plan.workflowHash,
  arms: old.arms.map((arm, i) => ({ ...arm, versionId: versions[i] })) });

async function preflight(mutation) {
  const s = await json(service + '/experiment-status');
  assert.equal(s.commit, oldBackend);
  assert.deepEqual([s.runtimeExperiment.production.releaseId, s.runtimeExperiment.production.versionId,
    s.runtimeExperiment.production.trafficPercent], [old.cohort, old.arms[1].versionId, 100]);
  assert.deepEqual([s.ownerControl.outboundEnabled, s.ownerControl.paused, s.testMode, s.providerCircuit.open,
    s.finalReceiptCircuit.enforced, s.sharedStartGuard.enforced], [true, false, false, false, true, true]);
  const circuit = await json(service + '/voice-queue/final-receipts/status', { 'X-Crisp-Token': token });
  assert.equal(circuit.finalReceiptCircuit.open, false);
  if (!mutation) return;
  assert.equal(git('ls-remote', '--heads', 'origin', 'refs/heads/codex/render-crisp-voice-bot').split(/\s+/)[0], oldBackend);
  const recent = new URL('https://api.elevenlabs.io/v1/convai/conversations');
  recent.search = new URLSearchParams({ agent_id: old.agentId, page_size: '100',
    call_start_after_unix: String(Math.floor(Date.now() / 1000) - 25 * 60) });
  const listing = await readProvider(recent.href);
  assert.ok(listing.has_more === false && listing.conversations.every(x => ['done', 'failed'].includes(x.status)),
    'Maya still has an active call or incomplete receipt coverage');
  for (const zone of zones) {
    const clock = new Intl.DateTimeFormat('en-US', { timeZone: zone, weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });
    for (const offset of [0, 2, 4, 6]) {
      const local = Object.fromEntries(clock.formatToParts(Date.now() + offset * 60000).map(({ type, value }) => [type, value]));
      const minutes = Number(local.hour) * 60 + Number(local.minute);
      assert.ok(s.callWindowGuard.windows.every(w =>
        (w.name === 'reach_saturday_pilot' && local.weekday !== 'Sat') ||
        (w.name === 'reach_sunday_pilot' && local.weekday !== 'Sun') ||
        minutes < w.startMinutes || minutes >= w.endMinutes),
        'A listing-local window is open near the release');
    }
  }
}

async function main() {
  const [mode, file, reviewedHash] = process.argv.slice(2);
  assert.ok(apiKey && token && file && ['plan', 'apply'].includes(mode));
  await preflight(mode === 'apply');
  await checkTools();
  const [originals, traffic] = await Promise.all([readPair(), allocation()]);
  validateV4Production(originals, traffic, old);
  const candidates = originals.map(applyMaya02);
  assert.equal(root(candidates[0]), extractPrompt(await readFile(doc, 'utf8')));
  const normalized = body(candidates[0]);
  const plan = { change: 'MAYA-02', prior: old.cohort, oldBackend, versions: originals.map(x => x.version_id),
    traffic: [0, 100], sharedHash: digest(normalized), workflowHash: digest(normalized.workflow) };
  validateV4Production(candidates, traffic, withPins(plan, plan.versions));
  const planHash = digest(plan);
  const save = (name, value) => writeFile(file + name, JSON.stringify(value, null, 2) + '\n', { mode: 0o600, flag: 'wx' });
  if (mode === 'plan') {
    await save('.plan.json', plan);
    return { ...plan, planHash, readOnly: true };
  }
  assert.equal(reviewedHash, planHash);
  assert.deepEqual(JSON.parse(await readFile(file + '.plan.json', 'utf8')), plan);
  const updatedVersions = [...plan.versions];
  let activeAttemptAt;
  for (let i = 0; i < candidates.length; i += 1) {
    await preflight(true);
    const [pair, currentAllocation] = await Promise.all([readPair(), allocation()]);
    assert.equal(pair[1].version_id, plan.versions[1]);
    assert.equal(digest(body(pair[1])), old.sharedHash);
    if (i === 0) validateV4Production(pair, currentAllocation, old);
    else validateV4Production([pair[0], applyMaya02(pair[1])], currentAllocation, withPins(plan, updatedVersions));
    const attemptedAt = new Date().toISOString();
    await save('.attempt-' + i + '.json', { attemptedAt, planHash, priorVersion: plan.versions[i], policy: 'never retry uncertain PATCH' });
    await json(branch(i) + '&enable_versioning_if_not_enabled=true', { 'xi-api-key': apiKey, 'Content-Type': 'application/json' },
      { workflow: candidates[i].workflow, conversation_config: { agent: { prompt: { prompt: root(candidates[i]) } } } });
    if (i === 1) activeAttemptAt = attemptedAt;
    let readback = await readProvider(branch(i));
    for (let n = 0; n < 4 && readback.version_id === plan.versions[i]; n += 1) {
      await wait(1000 * (n + 1));
      readback = await readProvider(branch(i));
    }
    assert.match(readback.version_id, /^agtvrsn_[a-z0-9]+$/);
    assert.ok(!plan.versions.includes(readback.version_id));
    updatedVersions[i] = readback.version_id;
    assertMaya02Fields(readback, true);
    validateV4Production(i === 0 ? [readback, candidates[1]] : [pair[0], readback],
      await allocation(), withPins(plan, updatedVersions));
    await save('.verified-' + i + '.json', { version: readback.version_id, at: new Date().toISOString(), planHash });
  }
  const [final, finalAllocation] = await Promise.all([readPair(), allocation()]);
  final.forEach(agent => assertMaya02Fields(agent, true));
  const pin = withPins(plan, updatedVersions);
  assert.ok(validateV4Production(final, finalAllocation, pin).ok);
  const startedAt = new Date().toISOString();
  await checkTools();
  const result = { ...plan, planHash, release: 'maya_v4_production_20261231_r47', startedAt, activeAttemptAt,
    previousVersions: plan.versions, versions: updatedVersions, providerVerified: true, toolsVerified: true, callsPlaced: 0 };
  await save('.receipt.json', result);
  return result;
}

main().then(value => console.log(JSON.stringify(value))).catch(error => {
  console.error(String(error.message).split('\n')[0]); process.exitCode = 1;
});
