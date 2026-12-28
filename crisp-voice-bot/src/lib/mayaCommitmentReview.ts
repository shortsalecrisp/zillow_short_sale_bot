type Turn = { role?: unknown; message?: unknown; tool_calls?: readonly { tool_name?: unknown }[] | null };

// Inspect assistant speech only. Never derive caller intent or permission from a flag.
export function commitmentReview(turns: readonly Turn[] = []) {
  const flags = new Set<string>();
  for (const {role, message, tool_calls} of turns ?? []) {
    if (role === "agent" && tool_calls?.some(call => call.tool_name === "guardrail_triggered")) {
      flags.add("provider_guardrail_review");
    }
    if (role !== "agent" || typeof message !== "string") continue;
    for (const part of message.toLowerCase().replace(/[’']/g, "'").split(/[.!?;\n]|,\s*(?:but|however)\s+/)) {
      const text = part.replace(/\s+/g, " ");
      const positive = text.replace(/\b(?:can't|cannot|won't|don't|wouldn't|aren't|not able to|do not|never|no guarantee|not here to)\b[^,]{0,65}/g, "");
      if (/\b(?:bring|bringing|brought|bringing in|provide|find|found|supply|have|got|send|connect you with|line up|lined up)\b.{0,36}\bbuyers?\b(?!'s (?:agent|fee|side|cost|budget))/.test(positive)
          && !/\b(?:do you|have you|did you|you already|you have|you've|if you|once you|when you|you to|could you|would you)\b.{0,30}\bbuyer/.test(positive)) flags.add("buyer_claim");
      if (/\b(?:send|sending|sent|submit|submitting|make|make you|prepare|email|deliver|write|present|have|got|put in|put together)\b.{0,38}\boffers?\b/.test(positive)
          && !/\b(?:do you|did you|have you|you have|you already|you've|if you|once you|you can|please|you to|could you|would you)\b.{0,35}\boffer/.test(positive)) flags.add("offer_claim");
      if (/\b(?:guarantee|guaranteed|promise|definitely|ensure)\b.{0,52}\b(?:sale|closing|close|price|approval|approve|accepted|foreclosure|offer|buyer|commission|waiver|deadline|results?)\b|\b(?:bank|lender|servicer)(?: will|'ll) (?:approve|accept|waive|postpone|stop|delay)|\b(?:we|i|yoni|crisp)(?:'ll| will| can) (?:waive|pay|cover|guarantee|stop (?:a |the )?(?:sale|auction|foreclosure)|postpone|close by|get .*approved|negotiate .*commission)\b/.test(positive)) flags.add("unauthorized_commitment");
    }
  }
  return [...flags];
}
