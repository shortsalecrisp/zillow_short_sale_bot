import assert from 'node:assert/strict';

export const pitchNode = 'confirmed_listing_pitch';
export function pitchPatch(agent) {
  const workflow = structuredClone(agent.workflow);
  const { nodes, edges } = workflow;
  const recovery = nodes.short_listing_recovery;
  const prompt = recovery.conversation_config.agent.prompt;
  assert.ok(prompt.prompt.includes('{{approvedServicePitch}}'));
  assert.ok(!nodes[pitchNode] && !edges.confirmed_to_pitch && !edges.pitch_to_main);
  const plain = 'ONLY when the ENTIRE most recent live reply to the listing-agent question consists of Yes, Yes I am, I am, Correct, or Yes. This call will be recorded. Ignore punctuation. No previous pitch. NEVER match Yes but..., a fee question, a refusal, already having help, wrong agent, no, silence, or any other added words. The exact recording notice after Yes counts as live confirmation.';
  const exception = 'Check the whole latest reply FIRST. Yes followed by anything except I am or This call will be recorded is NOT plain confirmation. Never pitch after Yes but, a question, an objection, existing help, or a correction. Already have a negotiator is a decline. Route fees and questions back to main for a direct answer, never a pitch. Respect stop requests first.';
  prompt.prompt = [
    exception, 'When and only when the plain condition below is true: ' + plain,
    'Use confirmed_to_pitch immediately. If still here on this confirmation, or retrying a rejected answer, speak exactly "{{approvedServicePitch}}" once and wait. Never skip the turn, validate a mailbox or transfer on a plain listing confirmation.',
    prompt.prompt.replace('A NEW complete live-caller answer,', 'Except for plain listing confirmation, a NEW complete live-caller answer,'),
  ].join('\n');
  recovery.additional_prompt = [
    exception, 'Mandatory routing for plain confirmation only: ' + plain,
    'For this case use the Approved service question node. On a blocked/retried or conflicting pitch, ignore the rejected content and use the Approved service question node, if available. If unable to transition, copy this exact assigned line including on retries: "{{approvedServicePitch}}". Do not add or remove any sentence, name, greeting or introduction. This is a live human turn, never skip_turn, mailbox, hold or end. Never provide or promise a buyer or offer.',
    recovery.additional_prompt,
    'For the plain confirmation case only the literal assigned line is authorized, even when an earlier response was rejected. Assigned line: "{{approvedServicePitch}}".',
  ].join('\n');
  prompt.built_in_tools.skip_turn.description += ' Never skip a live listing confirmation, including a confirmation with a recording notice. Route plain confirmation to Approved service question.';
  recovery.edge_order.splice(recovery.edge_order.indexOf('main_to_short_listing_recovery'), 0, 'confirmed_to_pitch');
  edges.main_to_short_listing_recovery.backward_condition.condition =
    'Route Yes but, questions about cost or fees, already having a negotiator and all corrections here. Only a plain Yes or Yes with recording disclosure goes to confirmed_to_pitch. ' +
    edges.main_to_short_listing_recovery.backward_condition.condition;
  edges.confirmed_to_pitch = {
    source:'short_listing_recovery', target:pitchNode,
    forward_condition:{type:'llm',condition:plain,source:'manual',description:'Plain live listing confirmation'},
  };
  nodes[pitchNode] = {
    type:'say', label:'Approved service question', position:{x:390,y:-420},
    message:{type:'literal',text:'{{approvedServicePitch}}'},
    wait_for_speech_completion:true, wait_for_user_response:true, edge_order:['pitch_to_main'],
  };
  edges.pitch_to_main = {source:pitchNode,target:'main_conversation',forward_condition:{type:'unconditional'}};
  // Include the provider's empty readback fields to verify the complete graph.
  for (const edge of [edges.confirmed_to_pitch, edges.pitch_to_main]) {
    Object.assign(edge.forward_condition, {label:null, exit_slot:{type:'any'}});
    Object.assign(edge, {backward_condition:null, reroutes:[]});
  }
  nodes[pitchNode].message.text_translations = {};
  Object.assign(nodes[pitchNode], {parent_subgraph_id:null, parent_frame_id:null,
    conversation_config:{}, additional_prompt:'', additional_knowledge_base:[], additional_tool_ids:[]});
  return {workflow};
}

