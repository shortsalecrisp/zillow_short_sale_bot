import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

export const R26_COMPARISON = {
  cohort: 'maya_uniform_lead_conversion_20261124_r26',
  startedAt: '2026-11-24T12:32:44.718Z',
  agentId: 'agent_9901kpkhs1cmfgj8w9vm199nc92j',
  sharedHash: 'd432abcf04075ad1175b4de50bcde27877622ca5131173e8212c804c1a5c2982',
  workflowHash: '86a1d97d080dea9d2ec47afe59c2146c2768aa6f7518a70792ad82e7f71aaf42',
  waitingAudio: { sound: 'elevator1', availabilityToolId: 'tool_4101m64g0xqteevsgfwtpgxv4he6',
    availabilityToolHash: '6eb7797a911ea9dc3b2feb834932fa63f38f7121858f22476eb54a245f7fae63' },
  arms: [
    { name: 'Flash', branchId: 'agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks', versionId: 'agtvrsn_6001m86rnxehf518mvew9ag9cpzd', ttsModel: 'eleven_flash_v2' },
    { name: 'v4', branchId: 'agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv', versionId: 'agtvrsn_8901m86rp00wff4a7rd97dfr2ca7', ttsModel: 'eleven_v4_turbo' },
  ],
};

export const R28_COMPARISON = {
  ...R26_COMPARISON,
  cohort: 'maya_uniform_lead_conversion_20261125_r28',
  startedAt: '2026-11-25T13:27:50.274Z',
  endedAt: '2026-11-25T17:40:58.101Z',
  sharedHash: '589bcded16b57433a442cd0ab5caaeda0e7786c00f7288cbe7b774295d9d301c',
  workflowHash: '7267d6f9a5cb7321486d349f81ee5040dbb409d59baa5832076d1b2ce0b12a74',
  arms: [
    { ...R26_COMPARISON.arms[0], versionId: 'agtvrsn_5901m89e84k7f28rmq7bqzwshx2q' },
    { ...R26_COMPARISON.arms[1], versionId: 'agtvrsn_1301m89e87r0expr4tenxnxjqngj' },
  ],
};

// Retain the existing export name for callers of the current production verifier.
export const R30_PRODUCTION = {
  ...R28_COMPARISON,
  cohort: 'maya_v4_production_20261127_r30',
  startedAt: '2026-11-27T18:20:45.246Z',
  endedAt: '2026-11-29T14:29:29.708Z',
  sharedHash: 'eccb0f1249860016420bb3af195c93984021291b8f665f70588c20edcead0815',
  workflowHash: '49026a1f9f84d9feac502538f62d8eec27aa9f37afc44d960936adbf56475478',
  arms: [
    { ...R28_COMPARISON.arms[0], versionId: 'agtvrsn_5601m8f3sxpbf8k9kqe0dvgbz53z' },
    { ...R28_COMPARISON.arms[1], versionId: 'agtvrsn_6701m8f3t0dwffv95mh3hxvv474d' },
  ],
};

export const R31_PRODUCTION = {
  ...R30_PRODUCTION,
  cohort: 'maya_v4_production_20261129_r31',
  startedAt: '2026-11-29T14:29:29.708Z',
  endedAt: '2026-12-01T03:40:21.467Z',
  sharedHash: '4a2a1bc53168a18330ce39bd3864f257d82e61a084f27fa6db748a2ac7c5fdab',
  workflowHash: 'c610e981f333f9d858495b2c7ebef49bce9f775370913339a63e0536eee377e9',
  arms: [
    { ...R30_PRODUCTION.arms[0], versionId: 'agtvrsn_6801m8kv90r0fw6tc0vyjznzb0zv' },
    { ...R30_PRODUCTION.arms[1], versionId: 'agtvrsn_7101m8kvc06neqh8xy7tgba3xmp6' },
  ],
};

export const R32_PRODUCTION = {
  ...R31_PRODUCTION,
  cohort: 'maya_v4_production_20261130_r32',
  startedAt: '2026-12-01T03:40:21.467Z',
  endedAt: '2026-12-02T01:57:32.971Z',
  sharedHash: '3ca9bc321d5f59af0bf711dbab993a98d98693acc80e78d875e1447b9e40e286',
  workflowHash: '1170be07c1375c03e0c29615164064d840204a312a8ddf42da1475eb951c5dee',
  arms: [
    { ...R31_PRODUCTION.arms[0], versionId: 'agtvrsn_4201m8qv0qdxf5nvnr906t96038k' },
    { ...R31_PRODUCTION.arms[1], versionId: 'agtvrsn_6001m8qv0tm6f4vtt359m8r7ds2q' },
  ],
};

export const R33_PRODUCTION = {
  ...R32_PRODUCTION,
  cohort: 'maya_v4_production_20261201_r33',
  startedAt: '2026-12-02T01:57:32.971Z',
  endedAt: '2026-12-03T03:28:55.125Z',
  sharedHash: 'ea0c7d6b9a257abbe541a7b51701a494b4a31966d50fbaae4f9e098219ccb00f',
  workflowHash: '47bad4762bdafccb10f3c21bfaa9e7e36b4b2fe5d4ee97a0868c3672778d1df1',
  arms: [
    { ...R32_PRODUCTION.arms[0], versionId: 'agtvrsn_4001m8t7h74ce2zbm5y4y26xzc8p' },
    { ...R32_PRODUCTION.arms[1], versionId: 'agtvrsn_0101m8t7h9vdfp6r0cghb6ffx5h7' },
  ],
};

export const R8_COMPARISON = {
  ...R33_PRODUCTION,
  cohort: 'maya_v4_production_20261202_r34',
  startedAt: '2026-12-03T03:28:55.125Z',
  endedAt: '2026-12-04T14:01:31.139Z',
  sharedHash: 'a1644cdf5dc5c5ce16838b89e9129df43396147b43dfb6fb35e814be33dcffab',
  workflowHash: 'b6463bb979f55689b1895d1793043064be72aedebe25366cb15aea26f2f3ca0d',
  arms: [
    {...R33_PRODUCTION.arms[0],versionId:'agtvrsn_0201m8wz1wegf3csnvhj81sk5rwf'},
    {...R33_PRODUCTION.arms[1],versionId:'agtvrsn_3101m8wz5acreg5s8qeew1hed34b'},
  ],
};

export const R35_PRODUCTION = {
  ...R8_COMPARISON,
  cohort: 'maya_v4_production_20261204_r35',
  startedAt: '2026-12-04T14:01:31.139Z',
  endedAt: '2026-12-08T02:24:02.195Z',
  sharedHash: 'd23c764303c7ef4b1ea9f4a0e06440ecbea0beb04c13043ddb9cae47363d76a1',
  workflowHash: 'd6c9f6b59e6d103a44214ae9b09a79ce01777f01d0510108748c373a1f36862c',
  protectedPlatformHash: 'a94b7dd567e8d647b306ca177adc9a8cb07037a59c6b939c047610c9f2d20434',
  arms: [
    {...R8_COMPARISON.arms[0],versionId:'agtvrsn_1701m90nr1v0edfsq3vm7qc3cs04'},
    {...R8_COMPARISON.arms[1],versionId:'agtvrsn_4001m90nr6xqfmnbqgf7m5akz87w'},
  ],
};

export const R36_PRODUCTION = {
  ...R35_PRODUCTION,
  cohort: 'maya_v4_production_20261207_r36',
  startedAt: '2026-12-08T02:24:02.195Z',
  endedAt: null,
  sharedHash: 'dc8c40dea9ff563d7a81e50c52dc2dee390444e6f4d8f6fbe2f5d71559e8a288',
  workflowHash: '0362c95489d3ef9c7705db58159eb099489407173f20f7065da0182d16bedfe3',
  protectedResourceHashes: {
    phone_numbers: 'e236dee7f0695e1ad70ccc2a2e6ff1dc12c46f6f742c84f5bd3c8bbe594fa185',
    whatsapp_accounts: '4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945',
    procedures: '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
  },
  arms: [
    {...R35_PRODUCTION.arms[0],versionId:'agtvrsn_1801m99qe021env8r0e2n0c3m0ga'},
    {...R35_PRODUCTION.arms[1],versionId:'agtvrsn_2901m99qe3b8ehgs5rxppjray89e'},
  ],
  waitingAudio: {
    ...R35_PRODUCTION.waitingAudio,
    availabilityToolId: 'tool_0401m99q1f2jfx1rkbprwys29eqa',
    availabilityToolHash: '6198e3a597d0ed90d4f6f41147798f8647ebd37cdd03b40c5af679ec8b6cb7c5',
    preToolSpeech: 'off',
  },
  mailboxGuard: {
    toolId: 'tool_0001m99q1ex5ety9hat1qpf9zpqz',
    configHash: 'f8558dd13bc320cd2b461ebd51fa3fd17e48a9febe283a8075ae8a19fa918434',
  },
};

export const R37_PRODUCTION = {
  ...R36_PRODUCTION,
  cohort: 'maya_v4_production_20261208_r37',
  startedAt: '2026-12-09T03:06:10.826Z',
  sharedHash: 'ea5c8707f4cc7eb1a0c694e7a34805ba28462ef68fa5e3c7af642f7b17fb6443',
  workflowHash: '4c0ea5c688ed492a6d13a114b43a59032944d53e0ad6f7bf50939e7e2b361892',
  arms: [
    {...R36_PRODUCTION.arms[0],versionId:'agtvrsn_1701m9cc7rkdfwhakv27fgse2amb'},
    {...R36_PRODUCTION.arms[1],versionId:'agtvrsn_7901m9cc7zxtftprs4r7tcyb775j'},
  ],
  mailboxWait: {
    toolId: 'tool_1001m9cc53csfj3vkhvk7hgrrg27',
    configHash: 'f525f0d88f699ec25e8cd64d3785e5f88c73afc06287392b9a7a6a7f2bb73900',
  },
};

export const R38_PRODUCTION = {
  ...R37_PRODUCTION,
  cohort: 'maya_v4_production_20261213_r38',
  startedAt: '2026-12-13T21:07:41.202Z',
  sharedHash: 'a6fe5254ace2f3c09003ad2bfb3651bb1a72acc35b39a9b5bee9f32c66b76068',
  workflowHash: '2dd1595f9105029a84f079f1fc2dbadc2f81d5276c386f8a04cba5fce744ee7c',
  arms: [
    { ...R37_PRODUCTION.arms[0], versionId: 'agtvrsn_6101m9rkq2wgepw89at1md3kctst' },
    { ...R37_PRODUCTION.arms[1], versionId: 'agtvrsn_4001m9rkq5jcejvb542xvfd33d8e' },
  ],
};

export const R39_PRODUCTION = {
  ...R38_PRODUCTION,
  cohort: 'maya_v4_production_20261213_r39',
  startedAt: '2026-12-14T00:20:44.442Z',
  sharedHash: 'bbe37bd776c9f2a043e7660f4771c5486651b495090ee1a2b7f04b0971f02d34',
  workflowHash: 'c5acb574b98ae082554031f44b2032086793b12dc94aebc1a31f518e7e6cc66a',
  arms: [
    { ...R38_PRODUCTION.arms[0], versionId: 'agtvrsn_6301m9ryrhdfe4z996m4bdxp5z7h' },
    { ...R38_PRODUCTION.arms[1], versionId: 'agtvrsn_2701m9ryrmpbfnesgmcj359vt3rz' },
  ],
};

export const R40_PRODUCTION = {
  ...R39_PRODUCTION,
  cohort: 'maya_v4_production_20261218_r40',
  startedAt: '2026-12-18T20:01:44.876Z',
  sharedHash: '914e6fe181d21b43a707949d9d7dcd20e50adb96eb51d44d1ea8efc96f22bf1c',
  workflowHash: '672fccf5f16a3ba8017b30f6888f8b8bfb1037519368058e6336cc2e51d406d9',
  arms: [
    { ...R39_PRODUCTION.arms[0], versionId: 'agtvrsn_1901ma5bxq24frksqp1bk19h8z1a' },
    { ...R39_PRODUCTION.arms[1], versionId: 'agtvrsn_3801ma5by0zdf7bbqbt1bz1bevzm' },
  ],
};

export const R41_PRODUCTION = {
  ...R40_PRODUCTION,
  cohort: 'maya_v4_production_20261218_r41',
  startedAt: '2026-12-19T02:22:42.099Z',
  sharedHash: '0c026f635ef93a8765a576d393c0afdbb01debdab1024d47248f6cb945de62e2',
  workflowHash: '326d12b8fb8c1f92c664f31ba74854fa9079861e39618e562915065892147e50',
  arms: [
    { ...R40_PRODUCTION.arms[0], versionId: 'agtvrsn_5901ma61q8kqfb48d6f0emddsd4f' },
    { ...R40_PRODUCTION.arms[1], versionId: 'agtvrsn_4601ma61qjmgeeyaec868k7f08qw' },
  ],
};

export const R42_PRODUCTION = {
  ...R41_PRODUCTION,
  cohort: 'maya_v4_production_20261221_r42',
  startedAt: '2026-12-21T23:18:22.684Z',
  sharedHash: '627be1a40ba4472c2030afae228c957e9aaba946406c55b8489ba03d3c34148d',
  workflowHash: 'e9c44aeb8c613f4a3a369380a62e95351126f12a34a2088cc60b06edf4fb9917',
  arms: [
    { ...R41_PRODUCTION.arms[0], versionId: 'agtvrsn_6101madec1xxe75v2bpz11arzy2g' },
    { ...R41_PRODUCTION.arms[1], versionId: 'agtvrsn_6001madec80zenssjw88bjyqpnp3' },
  ],
};

export const R43_PRODUCTION = {
  ...R42_PRODUCTION,
  protectedResourceHashes: {
    ...R42_PRODUCTION.protectedResourceHashes,
    phone_numbers: '1449b61f5a460f2d9825060b725133d5f242734fa983ef94050164919988a8ce',
  },
  cohort: 'maya_v4_production_20261228_r43',
  startedAt: '2026-12-28T16:16:50.000Z',
  sharedHash: '9d03e727ccfcad843eb153bc8b43d19a151a07da09f46991d8c933849788cc81',
  workflowHash: 'a560363eb05111d7ffc1d644cd7528eaee0928a83bb7c63ccbbcc4ca300d803f',
  protectedPlatformHash: '0e9b5598634b2f4cae053e139c8f6978d2fcc10183fea915afd988710b813b0c',
  arms: [
    { ...R42_PRODUCTION.arms[0], versionId: 'agtvrsn_0601mayq0ytcf978rbxn3nd3t45h' },
    { ...R42_PRODUCTION.arms[1], versionId: 'agtvrsn_3501mayq1db6e46a2tpkswnyxdqd' },
  ],
};

export const R44_PRODUCTION = {
  ...R43_PRODUCTION,
  cohort: 'maya_v4_production_20261228_r44',
  startedAt: '2026-12-28T16:28:54.000Z',
  sharedHash: '490e35b02b481c75881f6a8e30c69a4256d3776674b7bc2b6c69ab686ad5ca01',
  workflowHash: '98ee5e50abc1c37f6cc966eb4a56ab4717a7575169eba7c74b9ab5ef38428b0e',
  arms: [
    { ...R43_PRODUCTION.arms[0], versionId: 'agtvrsn_6101mayqprx5fkgshseh00mw018b' },
    { ...R43_PRODUCTION.arms[1], versionId: 'agtvrsn_4301mayqqgsbfq2btd5spp344ran' },
  ],
};

// R45 raises the shared generation limit from 80 to 512 including reasoning tokens.
export const R45_PRODUCTION = {
  ...R44_PRODUCTION,
  cohort: 'maya_v4_production_20261228_r45',
  startedAt: '2026-12-28T17:32:54.000Z',
  sharedHash: '852835e7ac7a3b0edde3329210f3ee512f2ca7a35ff506eccc13931e398c557f',
  workflowHash: '98ee5e50abc1c37f6cc966eb4a56ab4717a7575169eba7c74b9ab5ef38428b0e',
  arms: [
    { ...R44_PRODUCTION.arms[0], versionId: 'agtvrsn_4901mayvcmsnf51se830kxmx7wbk' },
    { ...R44_PRODUCTION.arms[1], versionId: 'agtvrsn_4701mayvcpjafzrsaj1nv1wcpk8x' },
  ],
};

// R46 reinforces wrong-agent, fee and representation replies in recovery and main.
export const R46_PRODUCTION = {
  ...R45_PRODUCTION,
  cohort: 'maya_v4_production_20261228_r46',
  startedAt: '2026-12-28T17:34:56.000Z',
  sharedHash: '088f9c0c2a9ecb7eb50c68dac68607ff9298f1e45284121bd31ce9fb8631cfb6',
  workflowHash: 'f643bacac3af8139e4d8fbab0ffc4ad4d481764aed002686b021b03d3d662a9e',
  arms: [
    { ...R45_PRODUCTION.arms[0], versionId: 'agtvrsn_4401mayvgc6meap84vbqsctm7gka' },
    { ...R45_PRODUCTION.arms[1], versionId: 'agtvrsn_0601mayvgdt9ekps7bzjwqy0e2h8' },
  ],
};

export const R47_PRODUCTION = {
  ...R46_PRODUCTION,
  cohort: 'maya_v4_production_20261231_r47',
  startedAt: '2027-01-01T02:00:36.923Z',
  sharedHash: 'c97396d01d0461a8af379afe4470ba843529f3c9c78bbc65be81d1d817ee717a',
  workflowHash: 'fa0dc0eb196190344072d19b72f683d6bf1b965f81f8959a5c9abdc53ff20925',
  arms: [
    { ...R46_PRODUCTION.arms[0], versionId: 'agtvrsn_0801mb7fm8g8eqb9mftx2ejfv4ds' },
    { ...R46_PRODUCTION.arms[1], versionId: 'agtvrsn_0801mb7fmesne0qv4a4dm7k20c10' },
  ],
};

export const canonical = value => Array.isArray(value) ? value.map(canonical)
  : value && typeof value === 'object'
    ? Object.fromEntries(Object.keys(value).sort().map(key => [key, canonical(value[key])])) : value;
export const digest = value => createHash('sha256').update(JSON.stringify(canonical(value))).digest('hex');
export const DISABLED_NOISY_ENVIRONMENT_MESSAGE = "Uhh ... sorry, I'm picking up some noise in the background. Could you move somewhere quieter?";
const isObject = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const approvedNullWidgetLabels = [
  'resume_call', 'end_chat', 'expand_widget', 'collapse_widget', 'dismiss', 'open_chat',
  'end_chat_confirmation_title', 'end_chat_confirmation_description',
  'end_call_confirmation_title', 'end_call_confirmation_description',
  'end_call_confirm', 'cancel_end_confirmation', 'reconnecting_status',
  'voice_mode_label', 'text_mode_label', 'thinking_status', 'carousel_previous',
  'carousel_next', 'new_message', 'new_messages',
];
const approvedNullLauncherStyles = [
  'launcher_base', 'launcher_base_hover', 'launcher_base_active',
  'launcher_base_border', 'launcher_base_subtle', 'launcher_base_primary',
];

export function withoutNullLauncherStyles(settings) {
  const result = structuredClone(settings);
  const widget = isObject(result) && Object.hasOwn(result, 'widget') ? result.widget : undefined;
  const styles = isObject(widget) && Object.hasOwn(widget, 'styles') ? widget.styles : undefined;
  if (isObject(styles)) {
    for (const key of approvedNullLauncherStyles) {
      if (Object.hasOwn(styles, key) && styles[key] === null) delete styles[key];
    }
  }
  return result;
}

export function comparisonAvailabilityTool(config) {
  const result = structuredClone(config);
  const schema = isObject(result) && Object.hasOwn(result, 'api_schema') ? result.api_schema : undefined;
  if (isObject(schema) && Object.hasOwn(schema, 'mtls_on_token_request') && schema.mtls_on_token_request === false) {
    delete schema.mtls_on_token_request;
  }
  return result;
}

// Historical r22 only: later cohorts explicitly pin these fields and must retain them.
export function comparisonBodyR22(agent) {
  const body = comparisonBody(agent), config = body.conversation_config;
  const turn = isObject(config) && Object.hasOwn(config, 'turn') ? config.turn : undefined;
  const timeout = isObject(turn) && Object.hasOwn(turn, 'soft_timeout_config') ? turn.soft_timeout_config : undefined;
  if (isObject(timeout) && Object.hasOwn(timeout, 'pause_after_filler') && timeout.pause_after_filler === false) {
    delete timeout.pause_after_filler;
  }
  const tts = isObject(config) && Object.hasOwn(config, 'tts') ? config.tts : undefined;
  if (isObject(tts) && Object.hasOwn(tts, 'gain_db') && tts.gain_db === 0) delete tts.gain_db;
  return body;
}

export function comparisonPlatformSettings(settings) {
  const result = withoutNullLauncherStyles(settings);
  const workspace = isObject(result) && Object.hasOwn(result, 'workspace_overrides') ? result.workspace_overrides : undefined;
  if (isObject(workspace) && Object.hasOwn(workspace, 'additional_post_call_webhooks')
      && Array.isArray(workspace.additional_post_call_webhooks) && workspace.additional_post_call_webhooks.length === 0) {
    delete workspace.additional_post_call_webhooks;
  }
  const widget = isObject(result) && Object.hasOwn(result, 'widget') ? result.widget : undefined;
  if (isObject(widget) && Object.hasOwn(widget, 'layout') && widget.layout === 'default') delete widget.layout;
  const labels = isObject(widget) && Object.hasOwn(widget, 'text_contents') ? widget.text_contents : undefined;
  if (isObject(labels)) {
    for (const key of approvedNullWidgetLabels) {
      if (Object.hasOwn(labels, key) && labels[key] === null) delete labels[key];
    }
  }
  const reports = isObject(result) && Object.hasOwn(result, 'bi_reports') ? result.bi_reports : undefined;
  if (isObject(reports) && Object.keys(reports).length === 1 && Object.hasOwn(reports, 'enabled')
      && reports.enabled === null) delete result.bi_reports;
  const path = ['overrides', 'conversation_config_override', 'agent', 'prompt'];
  let prompt = result;
  for (const key of path) {
    if (!isObject(prompt) || !Object.hasOwn(prompt, key)) return result;
    prompt = prompt[key];
  }
  // Disabled override permission only; this is not the agent's actual LLM reasoning setting.
  if (isObject(prompt) && Object.hasOwn(prompt, 'reasoning_effort') && prompt.reasoning_effort === false) {
    delete prompt.reasoning_effort;
  }
  return result;
}

export function comparisonWorkflow(workflow) {
  const result = structuredClone(workflow);
  const analysis = isObject(result) && Object.hasOwn(result, 'analysis_settings') ? result.analysis_settings : undefined;
  if (isObject(analysis) && Object.keys(analysis).length === 3
      && Object.hasOwn(analysis, 'enabled') && analysis.enabled === true
      && Object.hasOwn(analysis, 'strict') && analysis.strict === false
      && Object.hasOwn(analysis, 'ignore') && isObject(analysis.ignore) && Object.keys(analysis.ignore).length === 0) {
    delete result.analysis_settings;
  }
  // Reconcile only the provider's numeric GET-only workflow schema marker.
  if (isObject(result) && Object.hasOwn(result, 'version') && result.version === 1) {
    delete result.version;
  }
  const edges = isObject(result) ? result.edges : undefined;
  // Reconcile only the provider's empty GET-only edge rerouting default.
  if (edges && typeof edges === 'object' && !Array.isArray(edges)) {
    for (const edge of Object.values(edges)) {
      if (edge && typeof edge === 'object' && !Array.isArray(edge)
          && Object.hasOwn(edge, 'reroutes') && Array.isArray(edge.reroutes) && edge.reroutes.length === 0) {
        delete edge.reroutes;
      }
    }
  }
  return result;
}

export function comparisonBody(agent) {
  const body = structuredClone({ conversation_config: agent.conversation_config, workflow: agent.workflow });
  body.workflow = comparisonWorkflow(body.workflow);
  const conversation = body.conversation_config?.conversation;
  if (isObject(conversation) && Object.hasOwn(conversation, 'max_duration_warning_seconds')
      && conversation.max_duration_warning_seconds === null) {
    delete conversation.max_duration_warning_seconds;
  }
  if (isObject(body.conversation_config) && Object.hasOwn(body.conversation_config, 'avatar')
      && body.conversation_config.avatar === null) {
    delete body.conversation_config.avatar;
  }
  const asr = body.conversation_config.asr;
  if (asr && typeof asr === 'object' && !Array.isArray(asr)
      && Object.hasOwn(asr, 'keyterm_libraries') && Array.isArray(asr.keyterm_libraries)
      && asr.keyterm_libraries.length === 0) {
    delete asr.keyterm_libraries;
  }
  const { agent: config, tts } = body.conversation_config;
  delete tts.model_id;
  delete config.prompt.tools;
  const builtInTools = config.prompt.built_in_tools;
  // Approved disabled GET-only default; configured or malformed values remain visible.
  if (isObject(builtInTools) && Object.hasOwn(builtInTools, 'escalate') && builtInTools.escalate === null) {
    delete builtInTools.escalate;
  }
  // The approved r8 baseline includes the provider's disabled identity-tool default.
  if (builtInTools && typeof builtInTools === 'object' && !Array.isArray(builtInTools)
      && !Object.hasOwn(builtInTools, 'identity_challenge')) {
    builtInTools.identity_challenge = null;
  }
  const sub = config.subagent_config;
  if (isObject(sub) && Object.keys(sub).length === 3 && Object.hasOwn(sub, 'dynamic_subagent') && sub.dynamic_subagent === null
      && Object.hasOwn(sub, 'agents') && Array.isArray(sub.agents) && sub.agents.length === 0
      && Object.hasOwn(sub, 'self_subagent') && sub.self_subagent === null) {
    delete sub.dynamic_subagent;
  }
  if (sub && typeof sub === 'object' && !Array.isArray(sub) && Object.keys(sub).length === 2
      && Object.hasOwn(sub, 'agents') && Array.isArray(sub.agents) && sub.agents.length === 0
      && Object.hasOwn(sub, 'self_subagent') && sub.self_subagent === null) {
    delete config.subagent_config;
  }
  // Reconstruct only the exact neutral r5 GET-response shapes approved by Yoni.
  if (Object.hasOwn(tts, 'clone_strength') && tts.clone_strength === 0 && !Object.hasOwn(tts, 'pvc_strength')) {
    delete tts.clone_strength;
    tts.pvc_strength = 0;
  }
  if (!Object.hasOwn(config, 'subagents')) config.subagents = [];
  const turn = body.conversation_config.turn;
  // Reconcile only the exact disabled pair added to the pinned r6 GET responses.
  if (turn && Object.hasOwn(turn, 'noisy_environment_detection') && turn.noisy_environment_detection === false
      && Object.hasOwn(turn, 'noisy_environment_message') && turn.noisy_environment_message === DISABLED_NOISY_ENVIRONMENT_MESSAGE) {
    delete turn.noisy_environment_detection;
    delete turn.noisy_environment_message;
  }
  return body;
}

export function validateComparison(agents, allocation, expected = R28_COMPARISON) {
  return validatePinnedAllocation(agents, allocation, expected, [50, 50]);
}

export function validateV4Production(agents, allocation, expected = R47_PRODUCTION) {
  return { ...validatePinnedAllocation(agents, allocation, expected, [0, 100]), mode: 'v4_production',
    productionStartedAt: '2026-11-25T17:40:58.963Z', comparisonEndedAt: '2026-11-25T17:40:58.101Z' };
}

const r35NullWorkflowNodeLabels = [
  'start_node', 'transfer_check', 'phone_transfer', 'unrelated_recording_exit',
  'terminal_guard_record_contact', 'terminal_guard_reset', 'terminal_guard_validate',
  'terminal_guard_end', 'recorded_no_voicemail_exit',
];
const r35NullAccentStyles = [
  'launcher_accent', 'launcher_accent_hover', 'launcher_accent_active', 'launcher_accent_primary',
];

// GET-response reconciliation only. These shapes reproduce the original r35
// body, workflow and protected platform digests without changing provider data.
function normalizeR35BodyDefaults(body) {
  const prompt = body.conversation_config.agent.prompt;
  const procedures = prompt.procedures;
  if (Object.hasOwn(prompt, 'procedures') && isObject(procedures) &&
      Object.hasOwn(procedures, 'max_active_procedures') && procedures.max_active_procedures === 5 &&
      Object.hasOwn(procedures, 'loading_rules') && procedures.loading_rules === null &&
      (Object.keys(procedures).length === 2 ||
        (Object.keys(procedures).length === 3 && Object.hasOwn(procedures, 'speak_on_start') && procedures.speak_on_start === false))) {
    delete prompt.procedures;
  }
  const config = body.conversation_config;
  const conversation = Object.hasOwn(config, 'conversation') ? config.conversation : undefined;
  const sessions = isObject(conversation) && Object.hasOwn(conversation, 'persistent_sessions') ? conversation.persistent_sessions : undefined;
  if (isObject(sessions) && Object.keys(sessions).length === 2 &&
      Object.hasOwn(sessions, 'enabled') && sessions.enabled === false &&
      Object.hasOwn(sessions, 'resume_window_seconds') && sessions.resume_window_seconds === 10800) {
    delete conversation.persistent_sessions;
  }
  const nodes = isObject(body.workflow) && Object.hasOwn(body.workflow, 'nodes') ? body.workflow.nodes : undefined;
  if (isObject(nodes)) {
    for (const key of r35NullWorkflowNodeLabels) {
      const node = Object.hasOwn(nodes, key) ? nodes[key] : undefined;
      if (isObject(node) && Object.hasOwn(node, 'label') && node.label === null) delete node.label;
    }
  }
}

function normalizeR35PlatformDefaults(settings) {
  if (!isObject(settings)) return settings;
  const widget = Object.hasOwn(settings, 'widget') ? settings.widget : undefined;
  if (isObject(widget) && Object.hasOwn(widget, 'start_collapsed') && widget.start_collapsed === 'never') {
    delete widget.start_collapsed;
  }
  const styles = isObject(widget) && Object.hasOwn(widget, 'styles') ? widget.styles : undefined;
  if (isObject(styles)) {
    for (const key of r35NullAccentStyles) {
      if (Object.hasOwn(styles, key) && styles[key] === null) delete styles[key];
    }
  }
  const workspace = Object.hasOwn(settings, 'workspace_overrides') ? settings.workspace_overrides : undefined;
  const webhooks = isObject(workspace) && Object.hasOwn(workspace, 'webhooks') ? workspace.webhooks : undefined;
  if (isObject(webhooks) && Object.hasOwn(webhooks, 'include_envelope') && webhooks.include_envelope === true) {
    delete webhooks.include_envelope;
  }
  return settings;
}

// Whole-value guards: only the exact default at its exact own-property path is
// equivalent to absence. Matched paths can be recorded without exposing values.
const mailboxBodyReadbackDefaults = [
  [['conversation_config', 'agent', 'subagent_config'],
    { agents: [], self_subagent: null, dynamic_subagent: null, pre_tool_speech: 'off' }],
  [['conversation_config', 'agent', 'prompt', 'built_in_tools', 'run_code'], null],
];
const mailboxPlatformReadbackDefaults = [
  [['workspace_overrides', 'webhooks', 'audio_as_url'], false],
  [['overrides', 'conversation_config_override', 'tts', 'gain_db'], false],
  [['privacy', 'conversation_history_redaction', 'redact_monitoring_events'], false],
  [['workspace_overrides', 'webhooks', 'lite_payload'], false],
];

function omitExactReadbackDefaults(root, rules, matched, prefix = '') {
  for (const [segments, expected] of rules) {
    let parent = root;
    for (const key of segments.slice(0, -1)) {
      parent = isObject(parent) && Object.hasOwn(parent, key) ? parent[key] : undefined;
    }
    const key = segments.at(-1);
    if (!isObject(parent) || !Object.hasOwn(parent, key)) continue;
    if (!isDeepStrictEqual(canonical(parent[key]), canonical(expected))) continue;
    delete parent[key];
    matched?.push(prefix + segments.join('.'));
  }
}

// Exact R37 GET-only condition metadata approved on December 10.
const r37ConditionReadbackPaths = {
  forward_condition: [
    'main_to_patch_after_accepted_result',
    'main_to_callback_after_unavailable_result',
    'main_to_transfer_check',
    'patch_to_phone',
    'opening_to_main',
    'terminal_wait_new_turn',
    'terminal_contact_from_main_conversation',
    'terminal_guard_from_main_conversation',
    'terminal_contact_from_patch_transfer',
    'terminal_guard_from_patch_transfer',
    'terminal_contact_from_callback_after_unavailable',
    'terminal_guard_from_callback_after_unavailable',
    'terminal_contact_from_opening_listener',
    'terminal_guard_from_opening_listener',
    'opening_to_short_listing_recovery',
    'main_to_short_listing_recovery',
    'main_to_callback_receipt_wait',
    'terminal_contact_from_short_listing_recovery',
    'terminal_guard_from_short_listing_recovery',
    'terminal_contact_from_callback_receipt_wait',
    'terminal_guard_from_callback_receipt_wait',
    'opening_listener_to_mailbox_dispatch',
    'main_conversation_to_mailbox_dispatch',
    'short_listing_recovery_to_mailbox_dispatch',
    'first_voicemail_live',
    'first_voicemail_recording_stop',
  ],
  backward_condition: [
    'main_to_patch_after_accepted_result',
    'main_to_short_listing_recovery',
    'main_to_callback_receipt_wait',
  ],
};

const productionBodyReadbackDefaults20261218 = [
  [['conversation_config', 'agent', 'session_state_enabled'], false],
  [['conversation_config', 'agent', 'prompt', 'built_in_tools', 'skip_turn', 'large_result_handling'], null],
  [['conversation_config', 'agent', 'prompt', 'built_in_tools', 'web_search'], null],
  [['conversation_config', 'agent', 'prompt', 'rag', 'retrieval_rules'], null],
  [['conversation_config', 'agent', 'prompt', 'procedures'], {
    speak_on_start: false, freeform_procedures_in_tool_results: false, max_active_procedures: 5, loading_rules: null,
  }],
];

export function comparisonV4MailboxReleaseBody(agent, {
  matched, reconcileR37Conditions = false, reconcileDecember18Readback = false, reconcileDecember21Readback = false,
} = {}) {
  const body = comparisonBody(agent);
  if (reconcileDecember18Readback) {
    omitExactReadbackDefaults(body, productionBodyReadbackDefaults20261218, matched);
  }
  if (reconcileDecember21Readback) {
    omitExactReadbackDefaults(body, [
      [['conversation_config', 'turn', 'async_result_turn_delay_secs'], null],
    ], matched);
    // The approved body includes this disabled root tool; newer GETs omit it.
    const tools = body.conversation_config.agent.prompt.built_in_tools;
    if (isObject(tools) && !Object.hasOwn(tools, 'run_subagent')) {
      tools.run_subagent = null;
      matched?.push('conversation_config.agent.prompt.built_in_tools.run_subagent');
    }
  }
  normalizeR35BodyDefaults(body);
  omitExactReadbackDefaults(body, mailboxBodyReadbackDefaults, matched);
  if (reconcileR37Conditions) {
    omitExactReadbackDefaults(body, [
      [['conversation_config', 'agent', 'prompt', 'enable_deferred_tool_loading'], false],
    ], matched);
    const paths = Object.entries(r37ConditionReadbackPaths).flatMap(([condition, edgeIds]) =>
      edgeIds.flatMap(edgeId => [
        [['workflow', 'edges', edgeId, condition, 'source'], 'manual'],
        [['workflow', 'edges', edgeId, condition, 'description'], ''],
      ]));
    omitExactReadbackDefaults(body, paths, matched);
  }
  return body;
}

function normalizeMailboxPlatformDefaults(settings, matched) {
  normalizeR35PlatformDefaults(settings);
  omitExactReadbackDefaults(settings, mailboxPlatformReadbackDefaults, matched, 'platform_settings.');
  return settings;
}

export function comparisonV4MailboxReleasePlatform(settings, { matched } = {}) {
  return normalizeMailboxPlatformDefaults(withoutNullLauncherStyles(settings), matched);
}

function validatePinnedAllocation(agents, allocation, expected, percentages) {
  assert.equal(agents.length, 2, 'Exactly two provider readbacks required');
  const results = allocation?.results;
  assert.ok(Array.isArray(results) && allocation.meta?.total === results.length,
    'Complete provider branch allocation required');
  const active = results.filter(branch => !branch.is_archived && branch.current_live_percentage > 0);
  assert.equal(active.length, percentages.filter(value => value > 0).length, 'Unexpected live branch allocation');
  const usesR37AndLaterReadback = [R37_PRODUCTION, R38_PRODUCTION, R39_PRODUCTION, R40_PRODUCTION, R41_PRODUCTION, R42_PRODUCTION, R43_PRODUCTION, R44_PRODUCTION, R45_PRODUCTION, R46_PRODUCTION, R47_PRODUCTION]
    .some(pin => pin.cohort === expected.cohort);
  const usesMailboxReadbackDefaults = (usesR37AndLaterReadback ||
    [R35_PRODUCTION.cohort, R36_PRODUCTION.cohort].includes(expected.cohort)) &&
    percentages[0] === 0 && percentages[1] === 100;
  const bodies = [];
  const arms = agents.map((agent, index) => {
    const arm = expected.arms[index];
    assert.equal(agent.agent_id, expected.agentId, `${arm.name}: agent identity mismatch`);
    assert.equal(agent.branch_id, arm.branchId, `${arm.name}: branch mismatch`);
    assert.equal(agent.version_id, arm.versionId, `${arm.name}: unknown version requires fresh review`);
    assert.equal(agent.conversation_config?.tts?.model_id, arm.ttsModel, `${arm.name}: TTS model mismatch`);
    assert.ok(results.some(branch => branch.id === arm.branchId && !branch.is_archived
      && branch.current_live_percentage === percentages[index]),
      `${arm.name}: exact ${percentages.join('/')} live traffic required`);
    const reconciledResponseDefaults = [];
    const body = usesMailboxReadbackDefaults ? comparisonV4MailboxReleaseBody(agent, {
      matched: reconciledResponseDefaults,
      reconcileR37Conditions: usesR37AndLaterReadback,
      reconcileDecember18Readback: usesR37AndLaterReadback,
      reconcileDecember21Readback: usesR37AndLaterReadback,
    }) : comparisonBody(agent);
    bodies.push(body);
    const sharedHash = digest(body), workflowHash = digest(body.workflow);
    assert.equal(workflowHash, expected.workflowHash, `${arm.name}: shared configuration digest mismatch (workflow digest mismatch)`);
    assert.equal(sharedHash, expected.sharedHash, `${arm.name}: shared configuration digest mismatch`);
    let protectedPlatformHash;
    if (expected.protectedPlatformHash) {
      const platform = usesMailboxReadbackDefaults ? comparisonV4MailboxReleasePlatform(agent.platform_settings, { matched: reconciledResponseDefaults }) : withoutNullLauncherStyles(agent.platform_settings);
      protectedPlatformHash = digest(platform);
      assert.equal(protectedPlatformHash, expected.protectedPlatformHash,
        `${arm.name}: protected platform digest mismatch`);
    }
    for (const [key, hash] of Object.entries(expected.protectedResourceHashes ?? {})) {
      assert.equal(digest(agent[key] ?? null), hash, `${arm.name}: ${key} protected digest mismatch`);
    }
    return { name: arm.name, branchId: agent.branch_id, versionId: agent.version_id,
      ttsModel: arm.ttsModel, trafficPercent: percentages[index], sharedHash, workflowHash,
      ...(protectedPlatformHash && { protectedPlatformHash }),
      ...(usesMailboxReadbackDefaults && { reconciledResponseDefaults }) };
  });
  assert.deepEqual(canonical(bodies[0]), canonical(bodies[1]), 'Normalized bodies must be directly identical');
  for (const key of ['platform_settings', 'phone_numbers', 'whatsapp_accounts', 'procedures']) {
    const normalized = agents.map(agent => {
      if (key !== 'platform_settings') return agent[key] ?? null;
      const platform = comparisonPlatformSettings(agent[key] ?? null);
      return usesMailboxReadbackDefaults ? normalizeMailboxPlatformDefaults(platform) : platform;
    });
    assert.equal(digest(normalized[0]), digest(normalized[1]), `${key}: protected arm mismatch`);
  }
  return { ok: true, readOnly: true, cohort: expected.cohort, startedAt: expected.startedAt,
    sharedHash: expected.sharedHash, workflowHash: expected.workflowHash, arms };
}

export async function verifyLiveComparison({ apiKey, expected = R28_COMPARISON }, fetcher = fetch) {
  return verifyLivePinnedAllocation({ apiKey, expected }, validateComparison, fetcher);
}

export async function verifyLiveV4Production({ apiKey, expected = R47_PRODUCTION }, fetcher = fetch) {
  return verifyLivePinnedAllocation({ apiKey, expected }, validateV4Production, fetcher);
}

async function verifyLivePinnedAllocation({ apiKey, expected }, validate, fetcher) {
  assert.ok(apiKey, 'ELEVENLABS_API_KEY is required');
  const endpoint = `https://api.elevenlabs.io/v1/convai/agents/${expected.agentId}`;
  const get = async url => {
    const response = await fetcher(url, { method: 'GET', headers: { 'xi-api-key': apiKey }, signal: AbortSignal.timeout(45000) });
    if (!response.ok) throw new Error(`Read-only provider verification failed HTTP ${response.status}`);
    return response.json();
  };
  const agents = [];
  for (const arm of expected.arms) agents.push(await get(`${endpoint}?branch_id=${encodeURIComponent(arm.branchId)}`));
  return { ...validate(agents, await get(`${endpoint}/branches`), expected), verifiedAt: new Date().toISOString() };
}

// Separate from the canonical three-GET arm verifier: shared webhook settings are independent resources.
function verifiedToolReadbackHash(config, toolId) {
  const normalized = comparisonAvailabilityTool(config);
  omitExactReadbackDefaults(normalized, [[['large_result_handling'], null]]);
  if ([R41_PRODUCTION.waitingAudio.availabilityToolId, R41_PRODUCTION.mailboxGuard.toolId,
    R41_PRODUCTION.mailboxWait.toolId].includes(toolId)) {
    omitExactReadbackDefaults(normalized, [[['block_concurrent_calls'], false]]);
  }
  return digest(normalized);
}

export async function verifyLiveTransferAudio({ apiKey, expected = R36_PRODUCTION.waitingAudio }, fetcher = fetch) {
  assert.ok(apiKey && /^tool_[a-z0-9]+$/.test(expected?.availabilityToolId ?? ''), 'Exact availability audio tool required');
  const r = await fetcher('https://api.elevenlabs.io/v1/convai/tools/' + expected.availabilityToolId,
    { method: 'GET', headers: { 'xi-api-key': apiKey }, signal: AbortSignal.timeout(45000) });
  assert.ok(r.ok, `Availability audio read failed HTTP ${r.status}`);
  const t = await r.json(), c = t.tool_config;
  assert.equal(t.id, expected.availabilityToolId, 'Availability audio identity mismatch');
  const configHash = verifiedToolReadbackHash(c, t.id);
  assert.equal(configHash, expected.availabilityToolHash, 'Availability audio config drifted');
  assert.equal(c.name, 'live_transfer_requested'); assert.equal(c.tool_call_sound, expected.sound);
  assert.equal(c.tool_call_sound_behavior, 'always'); assert.equal(c.interruption_mode, 'allow');
  assert.equal(c.disable_interruptions, false); assert.equal(c.response_timeout_secs, 60);
  if (expected.preToolSpeech === 'off') {
    assert.equal(c.pre_tool_speech, 'off'); assert.equal(c.force_pre_tool_speech, false);
  }
  return { ok: true, readOnly: true, toolId: t.id, configHash, sound: c.tool_call_sound,
    behavior: 'always', interruptible: true, responseTimeoutSeconds: 60, audioPlaybackVerified: false };
}

export async function verifyLiveMailboxGuard({ apiKey, expected = R36_PRODUCTION.mailboxGuard }, fetcher = fetch) {
  assert.ok(apiKey && /^tool_[a-z0-9]+$/.test(expected.toolId), 'Exact mailbox guard required');
  const response = await fetcher('https://api.elevenlabs.io/v1/convai/tools/' + expected.toolId,
    { method: 'GET', headers: { 'xi-api-key': apiKey }, signal: AbortSignal.timeout(45000) });
  assert.ok(response.ok, `Mailbox tool read failed HTTP ${response.status}`);
  const tool = await response.json();
  assert.equal(tool.id, expected.toolId, 'Mailbox guard identity mismatch');
  const configHash = verifiedToolReadbackHash(tool.tool_config, tool.id);
  assert.equal(configHash, expected.configHash, 'Mailbox guard config drifted');
  return { ok: true, readOnly: true, toolId: tool.id, configHash };
}

export async function verifyLiveMailboxWait({ apiKey, expected = R40_PRODUCTION.mailboxWait }, fetcher = fetch) {
  assert.ok(apiKey && /^tool_[a-z0-9]+$/.test(expected?.toolId ?? ''), 'Exact mailbox wait tool required');
  const response = await fetcher('https://api.elevenlabs.io/v1/convai/tools/' + expected.toolId,
    { method: 'GET', headers: { 'xi-api-key': apiKey }, signal: AbortSignal.timeout(45000) });
  assert.ok(response.ok, `Mailbox wait tool read failed HTTP ${response.status}`);
  const tool = await response.json();
  assert.equal(tool.id, expected.toolId, 'Mailbox wait identity mismatch');
  const configHash = verifiedToolReadbackHash(tool.tool_config, tool.id);
  assert.equal(configHash, expected.configHash, 'Mailbox wait config drifted');
  return { ok: true, readOnly: true, toolId: tool.id, configHash };
}

if (path.resolve(process.argv[1] ?? '') === fileURLToPath(import.meta.url)) {
  if (process.argv.slice(2).length) {
    process.stderr.write('This read-only verifier accepts no mutation or cohort-override arguments.\n');
    process.exitCode = 1;
  } else {
    verifyLiveV4Production({ apiKey: process.env.ELEVENLABS_API_KEY })
      .then(result => process.stdout.write(`${JSON.stringify(result)}\n`))
      .catch(error => { process.stderr.write(`${error.message}\n`); process.exitCode = 1; });
  }
}
