import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import controlTools from './elevenLabsConversationControlTools.ts';
import {
  R35_PRODUCTION, comparisonAvailabilityTool, comparisonV4MailboxReleaseBody, comparisonV4MailboxReleasePlatform,
  digest, validateV4Production, verifyLiveTransferAudio,
} from './verifyElevenLabsComparison.mjs';
import {
  applyMailboxGuardWorkflow, buildMailboxGuardTool, buildQuietAvailabilityTool, OLD_AVAILABILITY_ID,
  protectedMailboxRelease, R36_ROOT_HASH,
} from './elevenLabsMailboxGuardRelease.mjs';

const service = 'https://crisp-voice-bot.onrender.com';
const api = 'https://api.elevenlabs.io/v1/convai';
const configVersion = 'r36_server_guard';
const { normalizeControlToolReadback } = controlTools;
const agentUrl = api + '/agents/' + R35_PRODUCTION.agentId;
const branchUrl = branch => agentUrl + '?branch_id=' + encodeURIComponent(branch.branchId);
const rootHash = d => createHash('sha256').update(d.conversation_config.agent.prompt.prompt).digest('hex');
const configHash = (tool, config) => digest(tool === 'gate'
  ? { ...config, api_schema: { ...config.api_schema, request_headers: { 'x-crisp-elevenlabs-secret': '[verified]' } } }
  : comparisonAvailabilityTool(config));

export async function publishMailboxGuard({ apiKey, secret, dir, action, expectedBackend }, fetcher = fetch) {
  assert.ok(apiKey && secret && dir && /^[a-f0-9]{40}$/.test(expectedBackend), 'Exact backend, credentials and receipt directory required');
  assert.ok(['prepare-tools', 'create-tools', 'prepare-pair', 'apply-pair'].includes(action));
  const request = async (url, method = 'GET', body) => {
    const response = await fetcher(url, { method, headers: { 'xi-api-key': apiKey, ...(body ? { 'Content-Type': 'application/json' } : {}) },
      ...(body ? { body: JSON.stringify(body) } : {}), signal: AbortSignal.timeout(60000) });
    if (!response.ok) {
      let fields = [];
      try {
        const data = await response.json();
        if (Array.isArray(data.detail)) fields = data.detail.map(item => ({ field: item.loc, type: item.type,
          ...(Array.isArray(item.loc) && item.loc.join('.') === 'body.workflow.edges' && typeof item.msg === 'string'
            ? { message: item.msg.slice(0, 300) } : {}) }));
      } catch {}
      throw Error(`${method} HTTP ${response.status}: ${JSON.stringify(fields)}`);
    }
    return response.json();
  };
  const status = async () => {
    const response = await fetcher(service + '/experiment-status', { signal: AbortSignal.timeout(15000) });
    assert.ok(response.ok, 'Cannot verify backend');
    const d = await response.json();
    assert.equal(d.commit, expectedBackend);
    assert.equal(d.runtimeExperiment?.mode, 'v4_production');
    assert.equal(d.runtimeExperiment?.production?.releaseId, R35_PRODUCTION.cohort);
    assert.equal(d.ownerControl?.outboundEnabled, true);
    assert.equal(d.ownerControl?.paused, false);
    assert.equal(d.providerCircuit?.open, false);
    assert.equal(d.finalReceiptCircuit?.enforced, true);
    assert.equal(d.testMode, false);
  };
  const readBranch = arm => request(branchUrl(arm));
  const readAllocation = () => request(agentUrl + '/branches');
  const readTool = async id => {
    const result = await request(api + '/tools/' + id);
    assert.equal(result.id, id);
    return result.tool_config;
  };
  const save = (name, data, flag = 'w') => writeFile(path.join(dir, name + '.json'), JSON.stringify(data, null, 2) + '\n', { mode: 0o600, flag });
  const load = async name => JSON.parse(await readFile(path.join(dir, name + '.json'), 'utf8'));
  const check = (actual, planned) => assert.equal(digest(actual), digest(planned), 'Reviewed plan changed');
  await status();
  const before = [];
  for (const arm of R35_PRODUCTION.arms) before.push(await readBranch(arm));
  const allocation = await readAllocation();
  validateV4Production(before, allocation, R35_PRODUCTION);
  for (const agent of before) assert.equal(rootHash(agent), R36_ROOT_HASH);
  const originalAudio = await readTool(OLD_AVAILABILITY_ID);
  const candidates = { gate: buildMailboxGuardTool(secret), quiet: buildQuietAvailabilityTool(originalAudio) };
  const normalize = (key, cfg) => key === 'gate'
    ? normalizeControlToolReadback(candidates.gate, comparisonAvailabilityTool(cfg))
    : comparisonAvailabilityTool(cfg);
  const hashes = Object.fromEntries(Object.entries(candidates).map(([key, cfg]) => [key, configHash(key, cfg)]));
  const toolsPlan = { profile: configVersion, expectedBackend, hashes, sourceToolId: OLD_AVAILABILITY_ID,
    sourceToolHash: R35_PRODUCTION.waitingAudio.availabilityToolHash, writes: ['new mailbox guard', 'new quiet availability clone'] };
  await mkdir(dir, { recursive: true, mode: 0o700 });
  if (action === 'prepare-tools') {
    await save('tools-plan', toolsPlan, 'wx');
    return { ...toolsPlan, status: 'prepared_no_provider_writes' };
  }
  const reviewedTools = await load('tools-plan');
  check(action === 'create-tools' ? toolsPlan : { ...toolsPlan, expectedBackend: reviewedTools.expectedBackend }, reviewedTools);
  if (action === 'create-tools') {
    const ids = {};
    for (const key of ['gate', 'quiet']) {
      await save(key + '-create-attempt', { ...toolsPlan, status: 'attempted_readback_required_do_not_retry' }, 'wx');
      const created = await request(api + '/tools', 'POST', { tool_config: candidates[key] });
      assert.match(created.id, /^tool_[a-z0-9]+$/);
      await save(key + '-create-receipt', { id: created.id, status: 'created_readback_required' }, 'wx');
      const actual = normalize(key, await readTool(created.id));
      check(candidates[key], actual);
      ids[key] = created.id;
    }
    assert.equal(new Set([ids.gate, ids.quiet, OLD_AVAILABILITY_ID]).size, 3);
    await save('verified-tools', { ids, hashes, verifiedAt: new Date().toISOString() }, 'wx');
    return { ids, hashes, status: 'verified_not_attached' };
  }

  const { ids } = await load('verified-tools');
  for (const key of ['gate', 'quiet']) check(candidates[key], normalize(key, await readTool(ids[key])));
  const settings = { gateToolId: ids.gate, quietToolId: ids.quiet };
  const updates = before.map(source => applyMailboxGuardWorkflow(source, settings));
  const bodies = updates.map(comparisonV4MailboxReleaseBody);
  check(bodies[0], bodies[1]);
  const plan = { profile: configVersion, tools: ids, toolHashes: hashes, expectedBackend,
    rootHash: R36_ROOT_HASH, expectedBefore: before.map(d => d.version_id), sharedHash: digest(bodies[0]), workflowHash: digest(bodies[0].workflow),
    protected: before.map(d => protectedMailboxRelease(d)), trafficPercent: [0, 100] };
  const validateCandidate = (actual, index) => {
    const arm = R35_PRODUCTION.arms[index];
    assert.equal(actual.agent_id, R35_PRODUCTION.agentId);
    assert.equal(actual.branch_id, arm.branchId);
    assert.notEqual(actual.version_id, arm.versionId);
    assert.match(actual.version_id, /^agtvrsn_[a-z0-9]+$/);
    assert.equal(rootHash(actual), R36_ROOT_HASH);
    check(bodies[index], comparisonV4MailboxReleaseBody(actual));
    check(plan.protected[index], protectedMailboxRelease(actual, true, ids.quiet));
  };
  if (action === 'prepare-pair') {
    await save('comparison-plan', plan, 'wx');
    return { ...plan, status: 'prepared_no_branch_writes' };
  }
  check(plan, await load('comparison-plan'));
  await status();
  const fresh = [];
  for (const arm of R35_PRODUCTION.arms) fresh.push(await readBranch(arm));
  validateV4Production(fresh, await readAllocation(), R35_PRODUCTION);
  const versions = [];
  for (const [i, arm] of R35_PRODUCTION.arms.entries()) {
    if (i === 1) {
      validateCandidate(await readBranch(R35_PRODUCTION.arms[0]), 0);
      const live = await readBranch(arm);
      assert.equal(live.version_id, arm.versionId);
      assert.equal(digest(comparisonV4MailboxReleaseBody(live)), R35_PRODUCTION.sharedHash);
      assert.equal(rootHash(live), R36_ROOT_HASH);
      check(plan.protected[1], protectedMailboxRelease(live));
      const oldSplit = await readAllocation();
      assert.equal(oldSplit.results?.length, oldSplit.meta?.total);
      assert.equal(oldSplit.results.filter(b => !b.is_archived && b.current_live_percentage > 0).length, 1);
      for (const [index, a] of R35_PRODUCTION.arms.entries()) assert.ok(oldSplit.results.some(b => !b.is_archived && b.id === a.branchId && b.current_live_percentage === index * 100));
    }
    await save('branch-' + i + '-attempt', { branchId: arm.branchId, beforeVersion: arm.versionId,
      status: 'patch_attempted_readback_required_do_not_retry' }, 'wx');
    const updated = updates[i];
    await request(branchUrl(arm) + '&enable_versioning_if_not_enabled=true', 'PATCH', {
      workflow: updated.workflow,
      conversation_config: { agent: {
        dynamic_variables: updated.conversation_config.agent.dynamic_variables,
        prompt: { tool_ids: updated.conversation_config.agent.prompt.tool_ids },
      } },
    });
    const after = await readBranch(arm);
    validateCandidate(after, i);
    versions.push(after.version_id);
    await save('branch-' + i + '-receipt', { branchId: arm.branchId, version: after.version_id,
      status: 'verified', checkedAt: new Date().toISOString() }, 'wx');
  }
  const final = [];
  for (const [i, arm] of R35_PRODUCTION.arms.entries()) {
    const readback = await readBranch(arm);
    validateCandidate(readback, i);
    assert.equal(readback.version_id, versions[i]);
    final.push(readback);
  }
  const finalSplit = await readAllocation();
  const verifiedAt = new Date().toISOString();
  // The standard verifier checks these same exact versions and hashes again
  // once they have been added to the backend's release registry.
  assert.equal(finalSplit.results?.length, finalSplit.meta?.total);
  assert.equal(finalSplit.results.filter(b => !b.is_archived && b.current_live_percentage > 0).length, 1);
  for (const [i, arm] of R35_PRODUCTION.arms.entries()) assert.ok(finalSplit.results.some(b => !b.is_archived && b.id === arm.branchId && b.current_live_percentage === i * 100));
  assert.deepEqual(comparisonV4MailboxReleaseBody(final[0]), comparisonV4MailboxReleaseBody(final[1]));
  assert.equal(digest(comparisonV4MailboxReleasePlatform(final[0].platform_settings)), R35_PRODUCTION.protectedPlatformHash);
  const audio = await verifyLiveTransferAudio({ apiKey, expected: { ...R35_PRODUCTION.waitingAudio,
    availabilityToolId: ids.quiet, availabilityToolHash: hashes.quiet } }, fetcher);
  check(candidates.gate, normalize('gate', await readTool(ids.gate)));
  const receipt = { ...plan, status: 'live_v4_production_release_verified', verifiedAt, versions,
    independentReadback: true, audio, genuineCallTested: false, callsPlaced: false };
  await save('comparison-receipt', receipt, 'wx');
  return receipt;
}

if (path.resolve(process.argv[1] ?? '') === fileURLToPath(import.meta.url)) {
  const [action, dir, expectedBackend, ...extra] = process.argv.slice(2);
  if (extra.length) throw Error('Unexpected arguments');
  publishMailboxGuard({ apiKey: process.env.ELEVENLABS_API_KEY, secret: process.env.ELEVENLABS_TOOL_SECRET,
    dir, action, expectedBackend }).then(result => console.log(JSON.stringify(result)))
    .catch(error => { console.error(error.message); process.exitCode = 1; });
}
