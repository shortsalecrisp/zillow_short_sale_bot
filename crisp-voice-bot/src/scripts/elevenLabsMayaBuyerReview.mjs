import assert from 'node:assert/strict';
import { bridge } from './elevenLabsOutreachPrompt.mjs';
import { shortBridge } from './elevenLabsCallReviewR40.mjs';
import { buildMailboxGuardTool } from './elevenLabsMailboxGuardRelease.mjs';

export const buyerReviewToolName = 'request_buyer_offer_review';
export const buyerReviewMarker = '[CRISP_MAYA_BUYER_OFFER_REVIEW]';

export function buildMayaBuyerReviewTool(secret) {
  const tool = buildMailboxGuardTool(secret);
  tool.name = buyerReviewToolName;
  tool.description = 'Save one owner-review item only for a confirmed listing agent’s explicit request for buyer or offer follow-up. Does not send anything or grant callback or transfer consent.';
  tool.response_timeout_secs = 18;
  tool.assignments = [];
  tool.api_schema.url = tool.api_schema.url.replace(/validate-mailbox$/, 'buyer-offer-review');
  const { conversation_id, history } = tool.api_schema.request_body_schema.properties;
  tool.api_schema.request_body_schema = {
    type: 'object', required: ['conversation_id', 'history'], properties: { conversation_id, history },
  };
  return tool;
}

export function applyMayaBuyerReview(agent, toolId) {
  assert.match(toolId, /^tool_[a-z0-9]+$/);
  const next = structuredClone(agent);
  const recovery = next.workflow.nodes.short_listing_recovery;
  assert.equal(recovery.type, 'override_agent');
  const prompt = recovery.conversation_config.agent.prompt;
  assert.ok(typeof prompt.prompt === 'string' && !prompt.prompt.includes(buyerReviewMarker));
  assert.ok(Array.isArray(prompt.tool_ids) && !prompt.tool_ids.includes(toolId));
  prompt.tool_ids.push(toolId);
  prompt.prompt = [
    buyerReviewMarker,
    'These rules govern buyer and offer requests only in this live post-screening recovery node.',
    `After the caller confirms they are the listing agent, use the existing service bridge once if it is still needed. If {{shortOpeningPilotArm}} equals short, say "${shortBridge}" Otherwise say "${bridge}"`,
    'Do not volunteer that Crisp can bring a buyer or send an offer. State buyer availability or offer status only with a verified record. If they simply ask whether you have a buyer or offer, answer only what is verified and wait for their choice.',
    `If the confirmed listing agent explicitly asks to receive or review buyer or offer follow-up, call ${buyerReviewToolName} once after capturing any stated contact preference. A bare yes, a generic information request, an automated recording, a decline, or a question about availability alone is insufficient.`,
    'Treat an address on file as unverified. Use only a caller-provided address or their stated preference in the request. After a current durable receipt, say “Thanks. I’ve passed your request to our team.” On a missing or failed receipt, say “Thanks for letting me know.”',
    'Honor new questions, refusals, opt-outs and changed preferences immediately. Do not promise or send an offer, infer a callback or transfer, or use the generic information email tool to fulfill a buyer or offer request. Keep the existing consent and ending rules.',
    '[/CRISP_MAYA_BUYER_OFFER_REVIEW]',
    '',
    prompt.prompt,
  ].join('\n');
  return next;
}
