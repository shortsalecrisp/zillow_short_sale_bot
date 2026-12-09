import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import control from './elevenLabsConversationControlTools.ts';
import { mailboxNativeDelivery, buildMailboxWaitTool, buildDeterministicMailboxWorkflow } from './elevenLabsDeterministicMailbox.mjs';
import { comparisonAvailabilityTool, comparisonV4MailboxReleaseBody, digest, R36_PRODUCTION as pinned,
  validateV4Production, verifyLiveMailboxGuard, verifyLiveTransferAudio } from './verifyElevenLabsComparison.mjs';

const base = 'https://api.elevenlabs.io/v1/convai';
const agent = base + '/agents/' + pinned.agentId;
const branchUrl = arm => agent + '?branch_id=' + encodeURIComponent(arm.branchId);
const protectedKeys = ['platform_settings', 'phone_numbers', 'whatsapp_accounts', 'procedures'];
const protection = a => ({
  conversation: digest(comparisonV4MailboxReleaseBody(a).conversation_config),
  protected: Object.fromEntries(protectedKeys.map(k => [k, digest(a[k] ?? null)])),
  tts: a.conversation_config.tts.model_id,
});

export async function publishDeterministicMailbox({ apiKey, secret, directory, action, backend }, fetcher = fetch) {
  assert.ok(apiKey && secret && directory && /^[a-f0-9]{40}$/.test(backend));
  assert.ok(['verify-wait', 'plan-pair', 'apply-pair'].includes(action));
  const request = async (url, method = 'GET', payload) => {
    const response = await fetcher(url, { method, headers: { 'xi-api-key': apiKey, ...(payload ? { 'Content-Type': 'application/json' } : {}) },
      ...(payload ? { body: JSON.stringify(payload) } : {}), signal: AbortSignal.timeout(45000) });
    if (!response.ok) {
      const raw = await response.json().catch(() => null);
      const loc = Array.isArray(raw?.detail) ? raw.detail.map(x => ({ field: x.loc, type: x.type })) : [];
      throw Error(method + ' HTTP ' + response.status + ': ' + JSON.stringify(loc));
    }
    return response.json();
  };
  const status = async () => {
    const response = await fetcher('https://crisp-voice-bot.onrender.com/experiment-status', { signal: AbortSignal.timeout(15000) });
    assert.ok(response.ok);
    const d = await response.json();
    assert.equal(d.commit, backend);
    assert.equal(d.runtimeExperiment.production.releaseId, pinned.cohort);
    assert.equal(d.runtimeExperiment.production.versionId, pinned.arms[1].versionId);
    assert.equal(d.ownerControl.outboundEnabled, true);
    assert.equal(d.ownerControl.paused, false);
    assert.equal(d.providerCircuit.open, false);
    assert.equal(d.finalReceiptCircuit.enforced, true);
    assert.equal(d.testMode, false);
  };
  const save = (name, value) => writeFile(path.join(directory, name + '.json'), JSON.stringify(value, null, 2) + '\n', {mode:0o600, flag:'wx'});
  const load = async name => JSON.parse(await readFile(path.join(directory, name + '.json'), 'utf8'));
  const match = (a, b) => assert.equal(digest(a), digest(b), 'Reviewed plan or protected configuration changed');
  const readBranch = arm => request(branchUrl(arm));
  const allocation = () => request(agent + '/branches');
  const readTool = async id => {
    const t = await request(base + '/tools/' + id);
    assert.equal(t.id, id);
    return comparisonAvailabilityTool(t.tool_config);
  };
  await status();
  const originals = [];
  for (const arm of pinned.arms) originals.push(await readBranch(arm));
  validateV4Production(originals, await allocation(), pinned);
  await verifyLiveTransferAudio({apiKey}, fetcher);
  await verifyLiveMailboxGuard({apiKey}, fetcher);
  const candidate = buildMailboxWaitTool(secret);
  match(mailboxNativeDelivery(originals[0]), mailboxNativeDelivery(originals[1]));
  await mkdir(directory, {recursive:true, mode:0o700});
  const verifyTool = async id => {
    assert.match(id, /^tool_[a-z0-9]+$/);
    const readback = await readTool(id);
    control.normalizeControlToolReadback(candidate, readback);
    return digest(readback);
  };
  if (action === 'verify-wait') {
    const creation = await load('tool-wait-created');
    const result = { id: creation.id, hash: await verifyTool(creation.id) };
    await save('verified-wait', result);
    return result;
  }
  const waitTool = await load('verified-wait');
  assert.equal(await verifyTool(waitTool.id), waitTool.hash);
  const guardIds = { waitToolId:waitTool.id };
  const updates = originals.map(a => ({...a,workflow:buildDeterministicMailboxWorkflow(a, guardIds)}));
  const bodies = updates.map(a => comparisonV4MailboxReleaseBody(a));
  match(bodies[0], bodies[1]);
  const revisions = updates.map(a => protection(a));
  originals.forEach((a,i) => match(protection(a), revisions[i]));
  const plan = {backend, waitTool, versionsBefore:pinned.arms.map(a=>a.versionId), traffic:[0,100], protected:revisions,
    sharedHash:digest(bodies[0]), workflowHash:digest(bodies[0].workflow),
    changedNodes:['first_attempt_mailbox_wait'],
    changedEdges:['mailbox_wait_complete','mailbox_wait_live']};
  if (action === 'plan-pair') { await save('comparison-plan', plan); return plan; }
  match(plan, await load('comparison-plan'));
  const accepted = [];
  const checkBranch = (actual,i) => {
    assert.equal(actual.agent_id,pinned.agentId);
    assert.equal(actual.branch_id,pinned.arms[i].branchId);
    assert.notEqual(actual.version_id,pinned.arms[i].versionId);
    assert.match(actual.version_id,/^agtvrsn_[a-z0-9]+$/);
    match(revisions[i],protection(actual));
    match(bodies[i],comparisonV4MailboxReleaseBody(actual));
  };
  for (const [i,arm] of pinned.arms.entries()) {
    await status();
    if (i === 1) {
      const inactive = await readBranch(pinned.arms[0]), active = await readBranch(arm);
      checkBranch(inactive,0);
      assert.equal(inactive.version_id,accepted[0]);
      assert.equal(active.version_id,arm.versionId);
      match(originals[1].workflow,active.workflow);
      match(protection(originals[1]),protection(active));
      const a=await allocation();
      assert.equal(a.results.length,a.meta.total);
      assert.equal(a.results.filter(x=>!x.is_archived&&x.current_live_percentage>0).length,1);
      pinned.arms.forEach((x,j)=>assert.ok(a.results.some(y=>y.id===x.branchId&&!y.is_archived&&y.current_live_percentage===j*100)));
    }
    await save('branch-' + i + '-attempt', {status:'attempted_do_not_repeat', original:arm.versionId, planHash:digest(plan)});
    await request(branchUrl(arm)+'&enable_versioning_if_not_enabled=true','PATCH',{workflow:updates[i].workflow});
    const actual = await readBranch(arm);
    checkBranch(actual,i); accepted.push(actual.version_id);
    await save('branch-' + i + '-verified', {version:actual.version_id});
  }
  const final = [];
  for (const [i,arm] of pinned.arms.entries()) {
    const current=await readBranch(arm); checkBranch(current,i); assert.equal(current.version_id,accepted[i]); final.push(current);
  }
  const expected={...pinned, sharedHash:plan.sharedHash, workflowHash:plan.workflowHash, arms:pinned.arms.map((a,i)=>({...a,versionId:accepted[i]}))};
  validateV4Production(final,await allocation(),expected);
  await verifyLiveTransferAudio({apiKey}, fetcher);
  await verifyLiveMailboxGuard({apiKey}, fetcher);
  const result = {...plan, versions:accepted, verifiedAt:new Date().toISOString(), callsPlaced:false};
  await save('comparison-receipt',result);
  return result;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [action,directory,backend] = process.argv.slice(2);
  publishDeterministicMailbox({apiKey:process.env.ELEVENLABS_API_KEY, secret:process.env.ELEVENLABS_TOOL_SECRET, action,directory,backend})
    .then(r=>console.log(JSON.stringify(r))).catch(e=>{console.error(String(e.message).split('\n')[0]);process.exitCode=1});
}
