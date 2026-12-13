import {sha256} from './syncElevenLabsPromptOnly.mjs';
import {comparisonV4MailboxReleaseBody, digest} from './verifyElevenLabsComparison.mjs';

export const PRIOR_FEE = "The fee is $5,000, paid by the buyer at closing only if the deal closes. There is no fee to you or the seller.";
export const APPROVED_FEE = "You and the seller pay nothing, and your commission stays yours. The key is disclosing the fee up front so buyers can factor it into their offer. It’s a flat $5,000 paid by the buyer at closing, only if the sale closes.";
const R37_PROMPT_SHA256 = '222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9';

// Pure candidate builder. The release caller verifies both provider identities,
// hashes, tools and traffic before publishing the candidate to either branch.
export function applyFeePrompt(agent) {
  const copy = structuredClone(agent);
  const main = copy.conversation_config?.agent?.prompt;
  const opening = copy.workflow?.nodes?.opening_listener?.conversation_config?.agent?.prompt;
  if (typeof main?.prompt !== 'string' || sha256(main.prompt) !== R37_PROMPT_SHA256 ||
      typeof opening?.prompt !== 'string' ||
      !opening.prompt.startsWith(main.prompt + '\n\n[CRISP_OPENING_HANDOFF_POLICY]')) {
    throw new Error('Expected the exact R37 main prompt and embedded opening policy');
  }
  for (const target of [main, opening]) {
    if (target.prompt.split(PRIOR_FEE).length !== 2 || target.prompt.includes(APPROVED_FEE)) {
      throw new Error('Expected a single reviewed R37 fee clause');
    }
    target.prompt = target.prompt.replace(PRIOR_FEE, () => APPROVED_FEE);
  }
  return copy;
}

export function feePromptHashes(agent) {
  const body = comparisonV4MailboxReleaseBody(agent, {reconcileR37Conditions: true});
  return {sharedHash: digest(body), workflowHash: digest(body.workflow)};
}
