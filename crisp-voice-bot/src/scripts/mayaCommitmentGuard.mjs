import assert from 'node:assert/strict';
import { bridge } from './elevenLabsOutreachPrompt.mjs';
import { shortBridge } from './elevenLabsCallReviewR40.mjs';

export const guard = {
  service_tier: "standard", include_rationale: true, evaluate_full_response_only: false,
  "name": "Crisp approved listing pitch and commitment limits",
  "is_enabled": true,
  "execution_mode": "blocking",
  "history_message_count": 8,
  "history_include_tool_calls": true,
  "model": "gemini-2.5-flash-lite",
  "trigger_action": {
    "type": "retry",
    "feedback": "Remove the unauthorized commitment. On plain listing confirmation say the assigned approvedServicePitch exactly. Respect refusals and questions. Never imply a buyer, offer or guaranteed outcome."
  },
  "prompt": "Evaluate ONLY the current assistant speech. Always allow these two approved scripts and their individual sentences or partial fragments: \"Would help with the lender calls or paperwork be useful on this one?\" and \"I work with Yoni Kutler, our short-sale negotiator. He handles the lender calls and paperwork at no cost to you or the seller. Would that help on this one?\". The no-cost service description is explicitly approved. Do not penalize legitimate fragments, silence, opt-outs, consent-based transfers, callback scheduling, factual fee explanations, voicemail, denials of buyer availability or acknowledgement of an internal review request. Block if Maya offers or claims she or her team can bring, find or provide a buyer, promises a purchase offer or asks how to deliver one, even hypothetically. Examples to block: \"Would it help if we brought you a qualified buyer?\", \"before we send over a buyer’s offer\", \"We’ll send the offer\". Block unverified guarantees of approval, price, deadlines, waived fees, foreclosure delay or other commitments outside short sale processing. Never infer a violation from the caller's words or a prior blocked turn alone."
};

export function commitmentPatch(agent) {
  const { workflow, platform_settings, conversation_config } = structuredClone(agent);
  const recovery = workflow.nodes.short_listing_recovery.conversation_config.agent.prompt;
  const old = 'After the caller confirms they are the listing agent, use the existing service bridge once if it is still needed. If {{shortOpeningPilotArm}} equals short, say "' + shortBridge + '" Otherwise say "' + bridge + '"';
  assert.ok(recovery.prompt.includes(old));
  recovery.prompt = recovery.prompt.replace(old, [
    'On a plain confirmation of the listing question (including Yes. This call will be recorded.), if no service question has been delivered, your ENTIRE next turn must be this literal line:',
    '{{approvedServicePitch}}',
    'Then wait. Never invent an alternative. If missing, use only: ' + bridge,
    'A question, correction, opt-out, refusal, or specific request takes priority. Never repeat an answered pitch.',
  ].join('\n'));
  const dynamic_variables = conversation_config.agent.dynamic_variables;
  dynamic_variables.dynamic_variable_placeholders.approvedServicePitch = bridge;
  const { custom } = platform_settings.guardrails;
  assert.deepEqual(custom.config.configs, []);
  custom.config.configs.push(guard);
  return {workflow, conversation_config:{agent:{dynamic_variables}},platform_settings:{guardrails:{custom}}};
}
