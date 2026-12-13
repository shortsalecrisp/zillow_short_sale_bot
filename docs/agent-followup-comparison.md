# Lender review versus personalized video

For ordinary eligible follow-ups, the initial handset timestamp must be on or after 2026-12-14 00:00 UTC. Keep this cutoff fixed across builds. Older or specially approved corrected-phone episodes keep their existing policy. Nothing in this change triggers outreach, changes the first SMS, retries older episodes or changes the schedule.

Assignment uses the first byte of SHA-256 of `lender-review-v1:` plus ten phone digits, split at 128. The same number stays in one arm. The text arm skips media work. A video assignment still has to pass all video checks. If the existing selector chooses its text fallback, it uses the lender review offer under the same episode ID. Existing holds remain holds. This tests the two complete messages including their different asks, so it cannot identify a video-only effect.

## Collect and check

1. Use the existing authenticated GET `/internal/review-followup-sms` capture. No recovery or send route is needed. Keep this full survey and the inbound export private, separate from Git. Reread incomplete captures.
2. Export the complete sms_inbound_queue range A2:P with unformatted dates. Wrap it as `{"complete": true, "from": "<ISO with offset>", "through": "<ISO with offset>", "values": []}`. Only mark a continuous, checked window complete. Optionally add a reviewed object keyed by inbound queue ID, with episode_key and outcome of qualified, review_request, automated or opt_out. Audit both arms, including terse acceptances and possible automated replies.
3. Run `python -m scripts.agent_followup_comparison SURVEY.json INBOUND.json`. The aggregate has separate by_assignment and by_message_sent counts. A later verified bot response can replace the latest Sheet text only with matching history and handset proof. No send eligibility is inferred from this report.
4. Inspect the first ten verified sends per arm for name, property, hold handling, duplicate contacts, placement of links, and correct handoff. Review the first ten answers to the diagnostic prompts separately. Investigate any wrong contact, extra send or opt-out breach immediately.

## Read the result

Use one phone with one unambiguous verified follow-up. Wait seven full days after the second send before comparing outcomes. For both groups report qualified_by_reviewer / mature, opt_out / mature and review_requests / mature. Mark qualified only after a concrete issue with this listing and a substantive next step. A generic yes or a time suggestion alone is insufficient. Report missing or unresolved records, fallback share, calls and emails during observation, and the number actually reached. The routine measures verified sends only. Check eligible but unsent assignments separately for imbalances. High or unequal missingness can distort the comparison.

An initial 100 mature sends per assignment is a review point. Keep uncertainty visible and avoid selecting a winner from a handful of events. Also link new Support files manually by exact agent and property at 30 days and record unmatched files separately. Keep follow-up and first-text experiments separate. Use the existing reviews for collection. No scheduled job is created by this tool.
