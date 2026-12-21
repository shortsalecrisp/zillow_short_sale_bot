import assert from 'node:assert/strict';
import test from 'node:test';
import * as validator from '../src/scripts/verifyElevenLabsComparison.mjs';
import { comparisonBody, comparisonWorkflow, digest, DISABLED_NOISY_ENVIRONMENT_MESSAGE, R8_COMPARISON, validateComparison, verifyLiveComparison } from '../src/scripts/verifyElevenLabsComparison.mjs';
import {withoutNullLauncherStyles} from '../src/scripts/verifyElevenLabsComparison.mjs';

test('only the six exact own null widget style defaults are ignored',()=>{
  const styles={launcher_base:null,launcher_base_hover:null,launcher_base_active:null,launcher_base_border:null,
    launcher_base_subtle:null,launcher_base_primary:null,launcher_other:null,nested:{launcher_base:null}};
  const input={widget:{styles},launcher_base:null};
  assert.deepEqual(withoutNullLauncherStyles(input),{widget:{styles:{launcher_other:null,nested:{launcher_base:null}}},launcher_base:null});
  assert.equal(Object.keys(styles).length,8);
  for(const value of [undefined,false,0,'',{},[],['configured']]){
    const configured={widget:{styles:{launcher_base:value}}};
    assert.deepEqual(withoutNullLauncherStyles(configured),configured);
  }
  for(const malformed of [null,[],false,0,'']) {
    const input={widget:{styles:malformed}};
    assert.deepEqual(withoutNullLauncherStyles(input),input);
  }
});

function fixture(index = 0) {
  const arm = R8_COMPARISON.arms[index];
  return { agent_id: R8_COMPARISON.agentId, branch_id: arm.branchId, version_id: arm.versionId,
    conversation_config: { asr: { provider: 'synthetic' }, tts: { model_id: arm.ttsModel, pvc_strength: 0, voice_id: 'synthetic_eryn', speed: 1 },
      agent: { subagents: [], prompt: { prompt: 'Synthetic policy', tool_ids: ['synthetic_tool'], tools: [{ expanded: true }], built_in_tools: { skip_turn: null, identity_challenge: null }, llm: 'gpt-4.1' } },
      turn: { turn_model: 'turn_v3' } },
    workflow: { edges: [{ order: 1 }, { order: 2 }] }, platform_settings: { test: false }, phone_numbers: [] };
}
function newShape(agent) {
  const result = structuredClone(agent);
  result.conversation_config.tts.clone_strength = 0;
  delete result.conversation_config.tts.pvc_strength;
  delete result.conversation_config.agent.subagents;
  result.conversation_config.agent.subagent_config = { agents: [], self_subagent: null };
  return result;
}
const expected = { ...R8_COMPARISON, sharedHash: digest(comparisonBody(fixture())), workflowHash: digest(fixture().workflow) };
const allocation = () => ({ meta: { total: 2 }, results: R8_COMPARISON.arms.map(arm => ({ id: arm.branchId, is_archived: false, current_live_percentage: 50 })) });

test('R37 strips only the approved exact condition metadata from the GET shape', () => {
  const original = fixture();
  original.workflow.edges = {
    opening_to_main: { forward_condition: { type: 'llm', condition: 'Continue' } },
    main_to_short_listing_recovery: { backward_condition: { type: 'llm', condition: 'Recover' } },
    mailbox_wait_live: { forward_condition: { type: 'llm', condition: 'Live caller' } },
  };
  const current = structuredClone(original);
  for (const condition of [current.workflow.edges.opening_to_main.forward_condition,
    current.workflow.edges.main_to_short_listing_recovery.backward_condition]) {
    Object.assign(condition, { source: 'manual', description: '' });
  }
  const match = a => validator.comparisonV4MailboxReleaseBody(a, { reconcileR37Conditions: true });
  assert.deepEqual(match(current), match(original));
  assert.notDeepEqual(validator.comparisonV4MailboxReleaseBody(current), match(original));
  for (const change of [
    edges => { edges.opening_to_main.forward_condition.source = 'generated'; },
    edges => { edges.opening_to_main.forward_condition.description = 'custom'; },
    edges => { edges.opening_to_main.forward_condition.extra = null; },
    edges => { edges.mailbox_wait_live.forward_condition.source = 'manual'; },
    edges => { edges.mailbox_wait_live.forward_condition.description = ''; },
  ]) {
    const changed = structuredClone(current);
    change(changed.workflow.edges);
    assert.notDeepEqual(match(changed), match(original));
  }
});

test('R37 normalizes only the approved disabled deferred tool loading field', () => {
  const original = fixture();
  const current = structuredClone(original);
  const prompt = current.conversation_config.agent.prompt;
  prompt.enable_deferred_tool_loading = false;
  const matched = [];
  const normalize = agent => validator.comparisonV4MailboxReleaseBody(agent, {reconcileR37Conditions: true, matched});
  assert.deepEqual(normalize(current), normalize(original));
  assert.deepEqual(matched, ['conversation_config.agent.prompt.enable_deferred_tool_loading']);
  assert.equal(prompt.enable_deferred_tool_loading, false);
  assert.notDeepEqual(validator.comparisonV4MailboxReleaseBody(current), normalize(original));
  for (const value of [true, null, 0, 'false']) {
    prompt.enable_deferred_tool_loading = value;
    assert.notDeepEqual(normalize(current), normalize(original));
  }
  prompt.enable_deferred_tool_loading = false;
  prompt.other_default = false;
  assert.notDeepEqual(normalize(current), normalize(original));
});

test('r35 verification reconciles only the exact provider readback shapes', () => {
  const baseline = [fixture(), fixture(1)];
  for (const [i, agent] of baseline.entries()) {
    agent.version_id = validator.R35_PRODUCTION.arms[i].versionId;
    agent.platform_settings = { widget: { keep: 1, styles: { keep: 2 } }, workspace_overrides: { webhooks: { send_audio: false } } };
    agent.conversation_config.conversation = { keep: true };
    agent.workflow.nodes = { start_node: { type: 'start' }, another_node: { type: 'end' } };
  }
  const pinned = { ...validator.R35_PRODUCTION, sharedHash: digest(comparisonBody(baseline[0])),
    workflowHash: digest(baseline[0].workflow), protectedPlatformHash: digest(baseline[0].platform_settings) };
  const split = allocation();
  split.results.forEach((branch, i) => { branch.current_live_percentage = i * 100; });
  const getFresh = () => structuredClone(baseline).map(agent => {
    agent.conversation_config.agent.prompt.procedures = { max_active_procedures: 5, loading_rules: null, speak_on_start: false };
    agent.conversation_config.conversation.persistent_sessions = { enabled: false, resume_window_seconds: 10800 };
    agent.workflow.nodes.start_node.label = null;
    agent.platform_settings.widget.start_collapsed = 'never';
    agent.platform_settings.widget.styles.launcher_accent = null;
    agent.platform_settings.workspace_overrides.webhooks.include_envelope = true;
    return agent;
  });
  const fresh = getFresh(), snapshot = structuredClone(fresh);
  assert.equal(validator.validateV4Production(fresh, split, pinned).ok, true);
  const priorShape = getFresh();
  priorShape.forEach(a => { delete a.conversation_config.agent.prompt.procedures.speak_on_start; });
  assert.equal(validator.validateV4Production(priorShape, split, pinned).ok, true);
  assert.deepEqual(fresh, snapshot);
  assert.throws(() => validator.validateV4Production(fresh, split, { ...pinned, cohort: 'other' }), /configuration digest/);
  for (const change of [
    a => { a.conversation_config.agent.prompt.procedures.max_active_procedures = 6; },
    a => { a.conversation_config.agent.prompt.procedures.loading_rules = []; },
    a => { a.conversation_config.agent.prompt.procedures.extra = null; },
    a => { a.conversation_config.agent.prompt.procedures.speak_on_start = true; },
    a => { a.conversation_config.conversation.persistent_sessions.enabled = true; },
    a => { a.conversation_config.conversation.persistent_sessions.resume_window_seconds = '10800'; },
    a => { a.conversation_config.conversation.persistent_sessions.extra = null; },
    a => { a.workflow.nodes.start_node.label = ''; },
    a => { a.workflow.nodes.another_node.label = null; },
    a => { a.workflow.nodes.start_node.nested = { label: null }; },
    a => { a.platform_settings.widget.styles.launcher_accent = false; },
    a => { a.platform_settings.widget.styles.launcher_accent_border = null; },
    a => { a.platform_settings.widget.start_collapsed = 'always'; },
    a => { a.platform_settings.widget.extra = { start_collapsed: 'never' }; },
    a => { a.platform_settings.workspace_overrides.webhooks.include_envelope = false; },
    a => { a.platform_settings.workspace_overrides.webhooks.include_envelope = 'true'; },
    a => { a.platform_settings.workspace_overrides.webhooks.send_audio = true; },
  ]) {
    const changed = getFresh();
    changed.forEach(change);
    assert.throws(() => validator.validateV4Production(changed, split, pinned), /configuration digest|protected platform digest/);
  }
});

test('approved December 2 response defaults are exact and nonmutating',()=>{
  const base=fixture(),fresh=newShape(base);fresh.conversation_config.agent.subagent_config.dynamic_subagent=null;
  const before=JSON.stringify(fresh);assert.deepEqual(comparisonBody(fresh),comparisonBody(base));assert.equal(JSON.stringify(fresh),before);
  for(const value of [false,true,0,'null',[],{}, {agent_id:'configured'}]){const a=newShape(base);a.conversation_config.agent.subagent_config.dynamic_subagent=value;assert.notEqual(digest(comparisonBody(a)),digest(comparisonBody(base)));}
  for(const change of [s=>s.agents.push({id:'configured'}),s=>s.self_subagent={},s=>s.extra=null]){const a=structuredClone(fresh);change(a.conversation_config.agent.subagent_config);assert.notEqual(digest(comparisonBody(a)),digest(comparisonBody(base)));}
  const settings={workspace_overrides:{additional_post_call_webhooks:[],protected:true}};
  assert.deepEqual(validator.comparisonPlatformSettings(settings),{workspace_overrides:{protected:true}});assert.deepEqual(settings.workspace_overrides.additional_post_call_webhooks,[]);
  for(const value of [null,false,true,0,'',{},['configured']]){const a={workspace_overrides:{additional_post_call_webhooks:value}};assert.deepEqual(validator.comparisonPlatformSettings(a),a);}
  for(const value of [null,false,0,'',[]]){const a={workspace_overrides:value};assert.deepEqual(validator.comparisonPlatformSettings(a),a);}
  const nested={workspace_overrides:{nested:{additional_post_call_webhooks:[]}}};assert.deepEqual(validator.comparisonPlatformSettings(nested),nested);
});

test('mailbox production accepts only the verified December 8 GET defaults', () => {
  const baseline = validator.R36_PRODUCTION.arms.map((arm, i) => ({
    ...fixture(i), version_id: arm.versionId,
    platform_settings: { workspace_overrides: { webhooks: { send_audio: false } },
      overrides: { conversation_config_override: { tts: { voice_id: true } } } },
    whatsapp_accounts: [], procedures: {},
  }));
  const pinned = { ...validator.R36_PRODUCTION,
    sharedHash: digest(comparisonBody(baseline[0])), workflowHash: digest(baseline[0].workflow),
    protectedPlatformHash: digest(baseline[0].platform_settings),
    protectedResourceHashes: Object.fromEntries(['phone_numbers', 'whatsapp_accounts', 'procedures'].map(k => [k, digest(baseline[0][k])])),
  };
  const split = allocation();
  split.results[0].current_live_percentage = 0;
  split.results[1].current_live_percentage = 100;
  const decorate = a => {
    const agent = a.conversation_config.agent;
    agent.subagent_config = { pre_tool_speech: 'off', self_subagent: null, agents: [], dynamic_subagent: null };
    agent.prompt.built_in_tools.run_code = null;
    a.platform_settings.workspace_overrides.webhooks.audio_as_url = false;
    a.platform_settings.overrides.conversation_config_override.tts.gain_db = false;
  };
  const fresh = structuredClone(baseline);
  decorate(fresh[0]);
  decorate(fresh[1]);
  const before = structuredClone(fresh);
  const exactPaths = ['conversation_config.agent.subagent_config', 'conversation_config.agent.prompt.built_in_tools.run_code',
    'platform_settings.workspace_overrides.webhooks.audio_as_url', 'platform_settings.overrides.conversation_config_override.tts.gain_db'];
  const report = validator.validateV4Production(fresh, split, pinned);
  assert.deepEqual(report.arms.map(arm => arm.reconciledResponseDefaults), [exactPaths, exactPaths]);
  assert.ok(report.arms.every(arm => arm.protectedPlatformHash === pinned.protectedPlatformHash));
  assert.deepEqual(fresh, before);
  assert.deepEqual(validator.validateV4Production([fresh[0], baseline[1]], split, pinned).arms[1].reconciledResponseDefaults, []);
  assert.doesNotThrow(() => fresh.map(validator.comparisonV4MailboxReleaseBody));

  for (const mutate of [
    a => { a.conversation_config.agent.subagent_config.pre_tool_speech = 'force'; },
    a => { a.conversation_config.agent.subagent_config.agents.push({ id: 'configured' }); },
    a => { a.conversation_config.agent.subagent_config.self_subagent = {}; },
    a => { a.conversation_config.agent.subagent_config.dynamic_subagent = {}; },
    a => { a.conversation_config.agent.subagent_config.extra = null; },
    a => { delete a.conversation_config.agent.subagent_config.dynamic_subagent; },
    a => { a.conversation_config.agent.subagent_config = []; },
    a => { a.conversation_config.agent.prompt.built_in_tools.run_code = {}; },
    a => { a.conversation_config.agent.prompt.built_in_tools.other_new_tool = null; },
    a => { a.platform_settings.workspace_overrides.webhooks.audio_as_url = true; },
    a => { a.platform_settings.workspace_overrides.webhooks.audio_as_url = 'false'; },
    a => { a.platform_settings.workspace_overrides.webhooks.audio_as_url = 0; },
    a => { a.platform_settings.workspace_overrides.webhooks.audio_as_url = null; },
    a => { a.platform_settings.workspace_overrides.webhooks.nested = { audio_as_url: false }; },
    a => { a.platform_settings.workspace_overrides.webhooks.send_audio = true; },
    a => { a.platform_settings.workspace_overrides.webhooks = []; },
    a => { a.platform_settings.overrides.conversation_config_override.tts.gain_db = true; },
    a => { a.platform_settings.overrides.conversation_config_override.tts.gain_db = 0; },
    a => { a.conversation_config.tts.gain_db = 0; },
    a => { a.phone_numbers = ['different']; },
    a => { a.whatsapp_accounts = ['different']; },
    a => { a.procedures = { added: true }; },
    a => { a.workflow.edges.reverse(); },
  ]) {
    const changed = structuredClone(fresh);
    changed.forEach(mutate);
    assert.throws(() => validator.validateV4Production(changed, split, pinned), /digest mismatch/);
  }
  assert.throws(() => validator.validateV4Production(fresh, split, { ...pinned, cohort: 'unreviewed' }), /digest mismatch/);
});

test('only the two disabled r37 privacy and webhook response fields are reconciled', () => {
  const base = {privacy:{conversation_history_redaction:{enabled:false}},
    workspace_overrides:{webhooks:{send_audio:true}}};
  const fresh = structuredClone(base);
  fresh.privacy.conversation_history_redaction.redact_monitoring_events = false;
  fresh.workspace_overrides.webhooks.lite_payload = false;
  const matched = [];
  assert.deepEqual(validator.comparisonV4MailboxReleasePlatform(fresh,{matched}),base);
  assert.deepEqual(matched,['platform_settings.privacy.conversation_history_redaction.redact_monitoring_events',
    'platform_settings.workspace_overrides.webhooks.lite_payload']);
  assert.equal(fresh.workspace_overrides.webhooks.lite_payload,false);
  for (const nonDefault of [true,null,0,'false',{},[]]) {
    const changed = structuredClone(fresh);
    changed.privacy.conversation_history_redaction.redact_monitoring_events = nonDefault;
    changed.workspace_overrides.webhooks.lite_payload = nonDefault;
    assert.deepEqual(validator.comparisonV4MailboxReleasePlatform(changed),changed);
  }
  const misplaced = {privacy:{redact_monitoring_events:false},workspace_overrides:{lite_payload:false,webhooks:[]}};
  assert.deepEqual(validator.comparisonV4MailboxReleasePlatform(misplaced),misplaced);
});

test('the mailbox guard tool requires a separate exact read-only config check', async () => {
  const cfg = { name: 'validate_recorded_mailbox', pre_tool_speech: 'off', assignments: [{ value_path: 'decision' }] };
  const expected = { toolId: 'tool_syntheticguard', configHash: digest(cfg) };
  let gets = 0;
  const fetcher = async (url, options) => {
    assert.ok(url.endsWith('/tools/' + expected.toolId));
    assert.equal(options.method, 'GET');
    gets++;
    return { ok: true, json: async () => ({ id: expected.toolId, tool_config: cfg }) };
  };
  assert.deepEqual(await validator.verifyLiveMailboxGuard({ apiKey: 'synthetic', expected }, fetcher),
    { ok: true, readOnly: true, ...expected });
  assert.equal(gets, 1);
  cfg.pre_tool_speech = 'force';
  await assert.rejects(validator.verifyLiveMailboxGuard({ apiKey: 'synthetic', expected }, fetcher), /config drifted/);
});

test('the speech-free wait tool has its own exact pin and requires one GET', async () => {
  const cfg = { name:'wait_for_recorded_mailbox', interruption_mode:'allow', pre_tool_speech:'off', response_timeout_secs:15 };
  const expected = { toolId:'tool_syntheticwait', configHash:digest(cfg) };
  const calls = [];
  const fetcher = async (url,options) => {
    calls.push([url,options.method]);
    return {ok:true,json:async()=>({id:expected.toolId,tool_config:cfg})};
  };
  assert.equal((await validator.verifyLiveMailboxWait({apiKey:'synthetic',expected},fetcher)).ok,true);
  assert.deepEqual(calls,[['https://api.elevenlabs.io/v1/convai/tools/tool_syntheticwait','GET']]);
  cfg.interruption_mode = 'disable_during_tool';
  await assert.rejects(validator.verifyLiveMailboxWait({apiKey:'synthetic',expected},fetcher),/config drifted/);
});

test('only an own null conversation max-duration warning is a response default', () => {
  const base=fixture();base.conversation_config.conversation={protected:true};
  const fresh=structuredClone(base);fresh.conversation_config.conversation.max_duration_warning_seconds=null;
  const before=JSON.stringify(fresh);assert.deepEqual(comparisonBody(fresh),comparisonBody(base));assert.equal(JSON.stringify(fresh),before);
  for(const value of [false,true,0,30,'null',[],{}]){
    const a=structuredClone(base);a.conversation_config.conversation.max_duration_warning_seconds=value;
    assert.notEqual(digest(comparisonBody(a)),digest(comparisonBody(base)));
  }
  for(const value of [null,false,0,'',[]]){
    const a=fixture();a.conversation_config.conversation=value;
    assert.deepEqual(comparisonBody(a).conversation_config.conversation,value);
  }
  const nested=structuredClone(base);nested.conversation_config.conversation.nested={max_duration_warning_seconds:null};
  assert.notEqual(digest(comparisonBody(nested)),digest(comparisonBody(base)));
});

test('only the own null built-in escalate response default is reconciled', () => {
  const fresh = fixture(); fresh.conversation_config.agent.prompt.built_in_tools.escalate = null;
  const before = JSON.stringify(fresh);
  assert.deepEqual(comparisonBody(fresh), comparisonBody(fixture()));
  assert.equal(JSON.stringify(fresh), before);
  for (const value of [false, true, 0, '', 'null', [], {}, { enabled: false }]) {
    const changed = fixture(); changed.conversation_config.agent.prompt.built_in_tools.escalate = value;
    assert.notEqual(digest(comparisonBody(changed)), expected.sharedHash);
  }
  const nested = fixture(); nested.conversation_config.agent.prompt.escalate = null;
  assert.notEqual(digest(comparisonBody(nested)), expected.sharedHash);
  for (const value of [null, false, [], 'malformed']) {
    const malformed = fixture(); malformed.conversation_config.agent.prompt.built_in_tools = value;
    assert.deepEqual(comparisonBody(malformed).conversation_config.agent.prompt.built_in_tools, value);
  }
});

test('approved provider defaults are scoped to their exact fields and values', () => {
  const settings = {widget:{layout:'default',text_contents:{resume_call:null, end_chat:'Configured', unrelated:null}}};
  assert.deepEqual(validator.comparisonPlatformSettings(settings),
    {widget:{text_contents:{end_chat:'Configured', unrelated:null}}});
  assert.equal(settings.widget.text_contents.resume_call, null);
  assert.deepEqual(validator.comparisonPlatformSettings({widget:{layout:'compact'}}), {widget:{layout:'compact'}});
  assert.deepEqual(validator.comparisonAvailabilityTool({api_schema:{mtls_on_token_request:false, timeout:20}}),
    {api_schema:{timeout:20}});
  assert.deepEqual(validator.comparisonAvailabilityTool({api_schema:{mtls_on_token_request:true}}),
    {api_schema:{mtls_on_token_request:true}});
});

test('response reconciliation preserves malformed containers, nested copies and every non-default value', () => {
  for (const value of [null, false, true, 0, 1, '', [], {}, 'configured']) {
    assert.deepEqual(validator.comparisonPlatformSettings({widget:{layout:value}}), {widget:{layout:value}});
    assert.deepEqual(validator.comparisonPlatformSettings({widget:{text_contents:{resume_call:value}}}),
      value === null ? {widget:{text_contents:{}}} : {widget:{text_contents:{resume_call:value}}});
    assert.deepEqual(validator.comparisonAvailabilityTool({api_schema:{mtls_on_token_request:value}}),
      value === false ? {api_schema:{}} : {api_schema:{mtls_on_token_request:value}});
  }
  for (const value of [null, false, 0, '', []]) {
    assert.deepEqual(validator.comparisonPlatformSettings({widget:value}), {widget:value});
    assert.deepEqual(validator.comparisonAvailabilityTool({api_schema:value}), {api_schema:value});
  }
  const settings={nested:{widget:{layout:'default',text_contents:{resume_call:null}}},layout:'default'};
  assert.deepEqual(validator.comparisonPlatformSettings(settings), settings);
  const tool={nested:{api_schema:{mtls_on_token_request:false}},mtls_on_token_request:false};
  assert.deepEqual(validator.comparisonAvailabilityTool(tool), tool);
});

test('only the exact direct workflow analysis response default is reconciled', () => {
  const fresh=fixture();fresh.workflow.analysis_settings={enabled:true,strict:false,ignore:{}};
  const before=JSON.stringify(fresh);
  assert.deepEqual(comparisonBody(fresh),comparisonBody(fixture()));
  assert.equal(JSON.stringify(fresh),before);
  assert.equal(validateComparison([fresh,fixture(1)],allocation(),expected).ok,true);
  for(const value of [null,false,[],{}, {enabled:false,strict:false,ignore:{}}, {enabled:true,strict:true,ignore:{}},
    {enabled:true,strict:false,ignore:[]}, {enabled:true,strict:false,ignore:{configured:true}},
    {enabled:'true',strict:false,ignore:{}}, {enabled:true,strict:null,ignore:{}},
    {enabled:true,strict:false,ignore:{},other:null}, {enabled:true,strict:false}]){
    const a=fixture();a.workflow.analysis_settings=value;
    assert.throws(()=>validateComparison([a,fixture(1)],allocation(),expected),/configuration digest/);
  }
  for(const edit of [a=>{a.workflow.edges[0].analysis_settings={enabled:true,strict:false,ignore:{}};},
    a=>{a.conversation_config.analysis_settings={enabled:true,strict:false,ignore:{}};},
    a=>{a.workflow.frames={};},a=>{a.conversation_config.agent.prompt.enable_prompt_caching=true;}]){
    const a=fixture();edit(a);assert.throws(()=>validateComparison([a,fixture(1)],allocation(),expected),/configuration digest/);
  }
});

test('only own root bi_reports with the single null enabled field is reconciled', () => {
  const base={test:false},fresh={...base,bi_reports:{enabled:null}},before=JSON.stringify(fresh);
  assert.deepEqual(validator.comparisonPlatformSettings(fresh),base);
  assert.equal(JSON.stringify(fresh),before);
  const agents=[fixture(),fixture(1)];agents[0].platform_settings=fresh;
  assert.equal(validateComparison(agents,allocation(),expected).ok,true);
  for(const value of [null,false,[],{}, {enabled:false},{enabled:true},{enabled:0},{enabled:'null'},{enabled:null,other:false}]){
    const a=[fixture(),fixture(1)];a[0].platform_settings.bi_reports=value;
    assert.throws(()=>validateComparison(a,allocation(),expected),/protected arm mismatch/);
  }
  const nested={test:false,nested:{bi_reports:{enabled:null}}};
  assert.deepEqual(validator.comparisonPlatformSettings(nested),nested);
});

test('only an own null root conversation avatar is a neutral GET default', () => {
  const fresh = fixture(); fresh.conversation_config.avatar = null;
  const before = JSON.stringify(fresh);
  assert.deepEqual(comparisonBody(fresh), comparisonBody(fixture()));
  assert.equal(JSON.stringify(fresh), before);
  assert.equal(validateComparison([fresh, fixture(1)], allocation(), expected).ok, true);
  for (const value of [false, true, 0, '', 'null', [], {}, { image_url: 'configured' }]) {
    const changed = fixture(); changed.conversation_config.avatar = value;
    assert.throws(() => validateComparison([changed, fixture(1)], allocation(), expected), /configuration digest/);
  }
  for (const change of [
    a => { a.conversation_config.agent.avatar = null; },
    a => { a.conversation_config.other_default = null; },
    a => { a.workflow.avatar = null; },
  ]) {
    const changed = fixture(); change(changed);
    assert.throws(() => validateComparison([changed, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('only the exact own false platform reasoning-effort override permission is reconciled', () => {
  const base = { test: false, overrides: { conversation_config_override: { agent: { prompt: {} } } } };
  const agents = [fixture(), fixture(1)]; agents.forEach(a => { a.platform_settings = structuredClone(base); });
  agents[0].platform_settings.overrides.conversation_config_override.agent.prompt.reasoning_effort = false;
  const before = JSON.stringify(agents);
  assert.equal(validateComparison(agents, allocation(), expected).ok, true);
  assert.deepEqual(validator.comparisonPlatformSettings(agents[0].platform_settings), base);
  assert.equal(JSON.stringify(agents), before);
  for (const value of [true, null, 0, 'false', '', [], {}, { configured: false }]) {
    const changed = structuredClone(agents);
    changed[0].platform_settings.overrides.conversation_config_override.agent.prompt.reasoning_effort = value;
    assert.throws(() => validateComparison(changed, allocation(), expected), /protected arm mismatch/);
  }
  for (const change of [
    p => { p.overrides.conversation_config_override.agent.prompt.other_permission = false; },
    p => { p.reasoning_effort = false; },
    p => { p.overrides.conversation_config_override.agent.reasoning_effort = false; },
    p => { p.overrides.conversation_config_override.agent.prompt = null; },
    p => { p.overrides.conversation_config_override.agent.prompt = []; },
    p => { delete p.overrides.conversation_config_override.agent.prompt; },
    p => { p.overrides.conversation_config_override.agent = []; },
    p => { p.overrides.conversation_config_override = null; },
    p => { p.overrides = []; },
  ]) {
    const changed = structuredClone(agents); change(changed[0].platform_settings);
    assert.throws(() => validateComparison(changed, allocation(), expected), /protected arm mismatch/);
  }
  for (const value of [undefined, null, [], false, 0, 'false', { overrides: null }]) {
    assert.deepEqual(validator.comparisonPlatformSettings(value), value);
  }
  const actualReasoning = fixture(); actualReasoning.conversation_config.agent.prompt.reasoning_effort = false;
  assert.throws(() => validateComparison([actualReasoning, fixture(1)], allocation(), expected), /configuration digest/);
});

test('only own empty reroutes arrays on direct workflow edge objects are reconciled', () => {
  const agents = [fixture(), fixture(1)];
  for (const agent of agents) agent.workflow = { edges: { first: { order: 1 }, second: { order: 2 } } };
  const pinned = { ...expected, sharedHash: digest(comparisonBody(agents[0])), workflowHash: digest(agents[0].workflow) };
  const fresh = structuredClone(agents);
  for (const agent of fresh) for (const edge of Object.values(agent.workflow.edges)) edge.reroutes = [];
  const before = JSON.stringify(fresh);
  assert.equal(validateComparison(fresh, allocation(), pinned).ok, true);
  assert.deepEqual(comparisonWorkflow(fresh[0].workflow), agents[0].workflow);
  assert.equal(JSON.stringify(fresh), before);
  for (const value of [null, false, 0, '', {}, ['configured'], [null]]) {
    const changed = structuredClone(fresh); changed[0].workflow.edges.first.reroutes = value;
    assert.throws(() => validateComparison(changed, allocation(), pinned), /configuration digest/);
  }
  for (const change of [
    a => { a.workflow.reroutes = []; },
    a => { a.workflow.edges.first.nested = { reroutes: [] }; },
    a => { a.workflow.edges.first.order = 3; },
    a => { a.workflow.edges.first = []; },
    a => { a.workflow.edges.first = null; },
    a => { a.workflow.edges = []; },
    a => { a.workflow.edges = null; },
    a => { delete a.workflow.edges; },
    a => { a.workflow = []; },
    a => { a.workflow = null; },
  ]) {
    const changed = structuredClone(fresh); change(changed[0]);
    assert.throws(() => validateComparison(changed, allocation(), pinned), /configuration digest/);
  }
  assert.deepEqual(comparisonWorkflow({ edges: [{ reroutes: [] }] }), { edges: [{ reroutes: [] }] });
  assert.equal(comparisonWorkflow(undefined), undefined);
});

test('only an own numeric direct workflow version equal to 1 is reconciled', () => {
  const agents = [fixture(), fixture(1)];
  const pinned = { ...expected, sharedHash: digest(comparisonBody(agents[0])), workflowHash: digest(agents[0].workflow) };
  const fresh = structuredClone(agents);
  for (const agent of fresh) agent.workflow.version = 1;
  const before = JSON.stringify(fresh);
  assert.equal(validateComparison(fresh, allocation(), pinned).ok, true);
  assert.deepEqual(comparisonWorkflow(fresh[0].workflow), agents[0].workflow);
  assert.equal(JSON.stringify(fresh), before);
  for (const value of [null, false, 0, 2, '1', '', [], {}, { configured: 1 }]) {
    const changed = structuredClone(fresh); changed[0].workflow.version = value;
    assert.throws(() => validateComparison(changed, allocation(), pinned), /configuration digest/);
  }
  for (const change of [
    a => { delete a.workflow.version; a.workflow.nested = { version: 1 }; },
    a => { delete a.workflow.version; a.workflow.edges[0].version = 1; },
    a => { delete a.workflow.version; a.workflow.other_version = 1; },
  ]) {
    const changed = structuredClone(fresh); change(changed[0]);
    assert.throws(() => validateComparison(changed, allocation(), pinned), /configuration digest/);
  }
  for (const value of [undefined, null, false, 0, 'workflow', []]) {
    assert.deepEqual(comparisonWorkflow(value), value);
  }
  assert.deepEqual(comparisonWorkflow({ version: '1', edges: [] }), { version: '1', edges: [] });
  assert.deepEqual(comparisonWorkflow({ nested: { version: 1 }, edges: [] }), { nested: { version: 1 }, edges: [] });
});

function disabledNoiseShape(agent) {
  const result = newShape(agent);
  result.conversation_config.turn.noisy_environment_detection = false;
  result.conversation_config.turn.noisy_environment_message = DISABLED_NOISY_ENVIRONMENT_MESSAGE;
  return result;
}

test('only the exact empty ASR keyterm library response default is reconciled', () => {
  const fresh = fixture(); fresh.conversation_config.asr.keyterm_libraries = [];
  const before = JSON.stringify(fresh);
  assert.deepEqual(comparisonBody(fresh), comparisonBody(fixture()));
  assert.equal(JSON.stringify(fresh), before);
  assert.equal(validateComparison([fresh, fixture(1)], allocation(), expected).ok, true);
  for (const value of [null, false, 0, '', {}, ['configured'], [null]]) {
    const changed = fixture(); changed.conversation_config.asr.keyterm_libraries = value;
    assert.throws(() => validateComparison([changed, fixture(1)], allocation(), expected), /configuration digest/);
  }
  for (const change of [
    a => { a.conversation_config.asr.other_default = []; },
    a => { a.conversation_config.asr = null; },
    a => { a.conversation_config.asr = []; },
    a => { delete a.conversation_config.asr; },
  ]) {
    const changed = fixture(); change(changed);
    assert.throws(() => validateComparison([changed, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('omitted identity_challenge reconstructs only the approved r7 null default', () => {
  const old = fixture(), fresh = disabledNoiseShape(fixture(1));
  delete old.conversation_config.agent.prompt.built_in_tools.identity_challenge;
  const before = JSON.stringify([old, fresh]);
  assert.deepEqual(comparisonBody(fresh), comparisonBody(old));
  assert.equal(JSON.stringify([old, fresh]), before);
  assert.equal(Object.hasOwn(comparisonBody(old).conversation_config.agent.prompt.built_in_tools, 'identity_challenge'), true);
  assert.equal(comparisonBody(old).conversation_config.agent.prompt.built_in_tools.identity_challenge, null);
  assert.equal(validateComparison([old, fresh], allocation(), expected).ok, true);
});

test('configured identity tools, other new tools and malformed containers remain drift', () => {
  for (const value of [false, 0, '', [], {}, { type: 'system', name: 'identity_challenge' }]) {
    const fresh = fixture();
    fresh.conversation_config.agent.prompt.built_in_tools.identity_challenge = value;
    assert.throws(() => validateComparison([fresh, fixture(1)], allocation(), expected), /configuration digest/);
  }
  for (const change of [
    a => { a.conversation_config.agent.prompt.built_in_tools.other_new_tool = null; },
    a => { a.conversation_config.agent.prompt.built_in_tools = null; },
    a => { a.conversation_config.agent.prompt.built_in_tools = []; },
    a => { delete a.conversation_config.agent.prompt.built_in_tools; },
  ]) {
    const fresh = fixture(); change(fresh);
    assert.throws(() => validateComparison([fresh, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('the exact disabled noise pair reproduces the approved digest without mutating the response', () => {
  const fresh = disabledNoiseShape(fixture()), before = JSON.stringify(fresh);
  assert.deepEqual(comparisonBody(fresh), comparisonBody(fixture()));
  assert.equal(JSON.stringify(fresh), before);
  assert.equal(validateComparison([fresh, disabledNoiseShape(fixture(1))], allocation(), expected).ok, true);
  assert.equal(validateComparison([fixture(), disabledNoiseShape(fixture(1))], allocation(), expected).ok, true);
});

test('enabled, malformed, partial or customized noise settings remain drift', () => {
  for (const change of [
    a => { a.conversation_config.turn.noisy_environment_detection = true; },
    a => { a.conversation_config.turn.noisy_environment_detection = null; },
    a => { a.conversation_config.turn.noisy_environment_detection = 0; },
    a => { a.conversation_config.turn.noisy_environment_detection = 'false'; },
    a => { delete a.conversation_config.turn.noisy_environment_detection; },
    a => { delete a.conversation_config.turn.noisy_environment_message; },
    a => { a.conversation_config.turn.noisy_environment_message = ''; },
    a => { a.conversation_config.turn.noisy_environment_message = null; },
    a => { a.conversation_config.turn.noisy_environment_message += ' changed'; },
    a => { a.conversation_config.turn.another_default = false; },
  ]) {
    const value = disabledNoiseShape(fixture()); change(value);
    assert.throws(() => validateComparison([value, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('old and exact approved new response shapes share one digest without mutating either readback', () => {
  const old = fixture(), fresh = newShape(old), before = JSON.stringify(fresh);
  assert.deepEqual(comparisonBody(old), comparisonBody(fresh));
  assert.equal(JSON.stringify(fresh), before);
  assert.equal(validateComparison([old, newShape(fixture(1))], allocation(), expected).ok, true);
});

test('non-neutral voice strength, ambiguous aliases and missing both fields remain visible', () => {
  for (const change of [
    a => { a.conversation_config.tts.clone_strength = 0.2; },
    a => { a.conversation_config.tts.clone_strength = null; },
    a => { a.conversation_config.tts.clone_strength = '0'; },
    a => { a.conversation_config.tts.pvc_strength = 0; },
    a => { delete a.conversation_config.tts.clone_strength; },
  ]) {
    const value = newShape(fixture()); change(value);
    assert.notEqual(digest(comparisonBody(value)), expected.sharedHash);
    assert.throws(() => validateComparison([value, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('configured, null or differently shaped subagents must never be normalized away', () => {
  for (const change of [
    a => { a.conversation_config.agent.subagents = [{ id: 'unexpected' }]; },
    a => { a.conversation_config.agent.subagents = null; },
    a => { a.conversation_config.agent.subagents = {}; },
    a => { a.conversation_config.agent.subagent_config.agents.push({ id: 'unexpected' }); },
    a => { a.conversation_config.agent.subagent_config.self_subagent = { id: 'unexpected' }; },
    a => { a.conversation_config.agent.subagent_config.extra = false; },
    a => { a.conversation_config.agent.subagent_config = null; },
    a => { a.conversation_config.agent.subagent_config = []; },
  ]) {
    const value = newShape(fixture()); change(value);
    assert.throws(() => validateComparison([value, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('prompt, tool IDs, voice, workflow order, new fields and LLM/turn changes still fail', () => {
  for (const change of [
    a => { a.conversation_config.agent.prompt.prompt += ' unreviewed'; },
    a => { a.conversation_config.agent.prompt.tool_ids = ['other_tool']; },
    a => { a.conversation_config.tts.voice_id = 'other_voice'; },
    a => { a.conversation_config.tts.speed = 0.95; },
    a => { a.conversation_config.agent.prompt.llm = 'other_model'; },
    a => { a.conversation_config.turn.turn_model = 'turn_v2'; },
    a => { a.workflow.edges.reverse(); },
    a => { a.conversation_config.new_default = null; },
  ]) {
    const value = newShape(fixture()); change(value);
    assert.throws(() => validateComparison([value, fixture(1)], allocation(), expected), /configuration digest/);
  }
});

test('unknown versions or branches are rejected even when their bodies match', () => {
  for (const key of ['agent_id', 'branch_id', 'version_id']) {
    const value = fixture(); value[key] = 'unexpected';
    assert.throws(() => validateComparison([value, fixture(1)], allocation(), expected), /mismatch|unknown version/);
  }
});

test('traffic drift and incomplete branch pagination fail closed', () => {
  for (const change of [
    a => { a.results[0].current_live_percentage = 60; },
    a => { a.results[0].is_archived = true; },
    a => { a.meta.total = 3; },
    a => { a.results.push({ id: 'third', current_live_percentage: 1 }); a.meta.total = 3; },
  ]) {
    const value = allocation(); change(value);
    assert.throws(() => validateComparison([fixture(), fixture(1)], value, expected), /traffic|branches|allocation/);
  }
});

test('protected platform, phone, WhatsApp and procedure differences remain failures', () => {
  for (const key of ['platform_settings', 'phone_numbers', 'whatsapp_accounts', 'procedures']) {
    const value = fixture(1); value[key] = { unexpected: true };
    assert.throws(() => validateComparison([fixture(), value], allocation(), expected), /protected arm mismatch/);
  }
});

test('live verifier makes exactly three GETs and never invokes a publisher or other mutation', async () => {
  const requests = [];
  const fetcher = async (url, options) => {
    assert.equal(options.method, 'GET'); requests.push(url);
    const value = url.endsWith('/branches') ? allocation()
      : disabledNoiseShape(fixture(url.includes(R8_COMPARISON.arms[1].branchId) ? 1 : 0));
    if (!url.endsWith('/branches')) {
      value.conversation_config.avatar = null;
      value.platform_settings.overrides = { conversation_config_override: { agent: { prompt: { reasoning_effort: false } } } };
    }
    return { ok: true, json: async () => value };
  };
  const result = await verifyLiveComparison({ apiKey: 'synthetic_key', expected }, fetcher);
  assert.equal(result.ok, true); assert.equal(result.readOnly, true); assert.equal(requests.length, 3);
  assert.equal(JSON.stringify(result).includes('synthetic_key'), false);
  await assert.rejects(verifyLiveComparison({ apiKey: 'synthetic_key', expected }, async () => ({ ok: false, status: 401 })), /HTTP 401/);
});

test('December 18 production readback removes only the proven own values', () => {
  const original = fixture();
  original.conversation_config.agent.prompt.rag = { enabled: false };
  original.conversation_config.agent.prompt.built_in_tools.skip_turn = { params: { large_result_handling: null } };
  const before = validator.comparisonV4MailboxReleaseBody(original);
  const response = structuredClone(original);
  const { agent } = response.conversation_config;
  agent.session_state_enabled = false;
  agent.prompt.built_in_tools.skip_turn.large_result_handling = null;
  agent.prompt.built_in_tools.web_search = null;
  agent.prompt.rag.retrieval_rules = null;
  agent.prompt.procedures = {
    max_active_procedures: 5, loading_rules: null, speak_on_start: false, freeform_procedures_in_tool_results: false,
  };
  const reconcile = input => validator.comparisonV4MailboxReleaseBody(input, { reconcileDecember18Readback: true });
  assert.deepEqual(reconcile(response), before);
  const configured = [
    [agent, 'session_state_enabled', true],
    [agent.prompt.built_in_tools.skip_turn, 'large_result_handling', {}],
    [agent.prompt.built_in_tools, 'web_search', { enabled: true }],
    [agent.prompt.rag, 'retrieval_rules', []],
    [agent.prompt, 'procedures', { ...agent.prompt.procedures, unexpected: null }],
  ];
  for (const [parent, key, value] of configured) {
    const saved = parent[key];
    parent[key] = value;
    assert.notEqual(digest(reconcile(response)), digest(before));
    parent[key] = saved;
  }
});

test('mailbox tool verification accepts an own null result setting and rejects a configured one', async () => {
  const config = { name: 'mailbox_guard', api_schema: { opaque: true } };
  const expected = { toolId: 'tool_example', configHash: digest(config) };
  const readback = value => async () => new Response(JSON.stringify({
    id: expected.toolId, tool_config: { ...config, large_result_handling: value },
  }));
  assert.equal((await validator.verifyLiveMailboxGuard({ apiKey: 'synthetic', expected }, readback(null))).ok, true);
  await assert.rejects(validator.verifyLiveMailboxGuard({ apiKey: 'synthetic', expected }, readback({})), /config drifted/);
});

test('December 21 restores only the missing root disabled tool without changing the readback', () => {
  const original = fixture();
  original.conversation_config.agent.prompt.built_in_tools.run_subagent = null;
  const normalize = (input, matched) =>
    validator.comparisonV4MailboxReleaseBody(input, { reconcileDecember21Readback: true, matched });
  const before = normalize(original);
  const response = structuredClone(original);
  const tools = response.conversation_config.agent.prompt.built_in_tools;
  delete tools.run_subagent;
  const matched = [];
  assert.deepEqual(normalize(response, matched), before);
  assert.deepEqual(matched, ['conversation_config.agent.prompt.built_in_tools.run_subagent']);
  assert.equal(Object.hasOwn(tools, 'run_subagent'), false);
  assert.notDeepEqual(validator.comparisonV4MailboxReleaseBody(response), before);
  for (const value of [false, true, '', 0, {}, [], { configured: true }]) {
    tools.run_subagent = value;
    assert.notDeepEqual(normalize(response), before);
  }
  delete tools.run_subagent;
  response.conversation_config.agent.prompt.built_in_tools = null;
  assert.notDeepEqual(normalize(response), before);
});

test('the R41 verifier keeps its pinned allocation, exact versions and three GETs after root reconciliation', async () => {
  const r41 = validator.R41_PRODUCTION;
  const arms = r41.arms.map((arm, i) => {
    const value = fixture(i);
    value.version_id = arm.versionId;
    value.conversation_config.agent.prompt.built_in_tools.run_subagent = null;
    return value;
  });
  const baseline = validator.comparisonV4MailboxReleaseBody(arms[0]);
  const pin = { ...r41, sharedHash: digest(baseline), workflowHash: digest(baseline.workflow),
    protectedPlatformHash: digest(arms[0].platform_settings), protectedResourceHashes: { phone_numbers: digest([]) } };
  const traffic = allocation();
  traffic.results.forEach((branch, i) => { branch.current_live_percentage = i * 100; });
  for (const arm of arms) {
    delete arm.conversation_config.agent.prompt.built_in_tools.run_subagent;
    arm.conversation_config.turn.async_result_turn_delay_secs = null;
  }
  const requests = [];
  const result = await validator.verifyLiveV4Production({ apiKey: 'synthetic', expected: pin }, async (url, req) => {
    assert.equal(req.method, 'GET');
    requests.push(url);
    const value = url.endsWith('/branches') ? traffic : arms[url.includes(pin.arms[1].branchId) ? 1 : 0];
    return Response.json(value);
  });
  assert.equal(requests.length, 3);
  assert.equal(result.sharedHash, pin.sharedHash);
  assert.deepEqual(result.arms.map(a => a.trafficPercent), [0, 100]);
  for (const mutate of [
    value => { value.version_id = 'unknown'; },
    value => { value.conversation_config.agent.prompt.built_in_tools.run_subagent = {}; },
    value => { value.conversation_config.agent.prompt.built_in_tools.unrelated_tool = null; },
    value => { value.conversation_config.turn.async_result_turn_delay_secs = 0; },
    value => { value.conversation_config.agent.async_result_turn_delay_secs = null; },
    value => { value.platform_settings.test = true; },
  ]) {
    const changed = structuredClone(arms);
    mutate(changed[1]);
    assert.throws(() => validator.validateV4Production(changed, traffic, pin));
  }
  traffic.results[1].current_live_percentage = 99;
  assert.throws(() => validator.validateV4Production(arms, traffic, pin));
});

test('only the three pinned shared tools reconcile the exact false concurrency response', async () => {
  const r41 = validator.R41_PRODUCTION;
  for (const [verifier, id, base] of [
    [validator.verifyLiveTransferAudio, r41.waitingAudio.availabilityToolId, { name: 'live_transfer_requested',
      tool_call_sound: 'elevator1', tool_call_sound_behavior: 'always', interruption_mode: 'allow',
      disable_interruptions: false, response_timeout_secs: 60 }],
    [validator.verifyLiveMailboxGuard, r41.mailboxGuard.toolId, { name: 'validate_recorded_mailbox' }],
    [validator.verifyLiveMailboxWait, r41.mailboxWait.toolId, { name: 'wait_for_recorded_mailbox' }],
  ]) {
    const hash = digest(validator.comparisonAvailabilityTool(base));
    const verify = (config, toolId = id) => verifier({ apiKey: 'synthetic',
      expected: { toolId, configHash: hash, availabilityToolId: toolId, availabilityToolHash: hash, sound: 'elevator1' } },
    async (url, req) => {
      assert.equal(req.method, 'GET');
      assert.ok(url.endsWith('/' + toolId));
      return Response.json({ id: toolId, tool_config: config });
    });
    assert.equal((await verify(base)).ok, true);
    assert.equal((await verify({ ...base, block_concurrent_calls: false })).ok, true);
    for (const value of [true, null, 0, 'false', [], {}]) {
      await assert.rejects(verify({ ...base, block_concurrent_calls: value }), /config drifted/);
    }
    await assert.rejects(verify({ ...base, block_concurrent_calls: false, unrelated: null }), /config drifted/);
    await assert.rejects(verify({ ...base, block_concurrent_calls: false }, 'tool_unapproved'), /config drifted/);
  }
});
