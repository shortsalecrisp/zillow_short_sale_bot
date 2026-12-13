# Morning retry timing trial

Use the first call’s listing-local timestamp from January 11 through May 10, 2027 inclusive. On May 11 new first calls return to the existing policy. A May 10 first call retains its assigned second slot. No historic backfill, new timer or new attempt is introduced.

Only a weekday first call in the 09:15–09:45 local slot ending in voicemail_left, voicemail_reached or no_answer_first_attempt qualifies. Normalize the current US phone to ten digits. SHA-256 of `maya-retry-v1:` followed by those digits selects same_afternoon if the first byte is below 128 and next_afternoon otherwise. This assignment is independent of the SMS opener, video and morning versus afternoon first-call choices.

Both groups use the existing weekday 15:00–15:45 local slot and the same preflight, quiet period, final-minute, opt-out, phone identity and capacity guards. Preserve the first SMS, second SMS, first-call slot, first-call voicemail policy and two-attempt ceiling. A later reply, callback, handoff or changed contact preference supersedes the cold call. Afternoon first calls keep next eligible weekday morning. Provider-start recovery and other non-trial outcomes retain separate rules.

The stored AF schedule, queue candidate and missed-window deadline use the same assignment. A missed trial slot cannot trigger a catch-up call. Existing provider checks and suppression still apply before the two-business-day missed-window fallback. A final unanswered second attempt can set K to N. WF-N eligibility may therefore shift with call two. No Mailshake settings change. This evaluates the downstream sequence, including that email shift.

## Verification and reporting

- Check `/experiment-status` under coldOutreachSchedule.retryTimingTrial. Logs labeled “Voice retry trial schedule verified” require actual AF readback. Queue summaries label the arm. Neither proves a completed call.
- Run `node --import tsx src/lib/voiceRetryScorecard.ts < private-capture.json` offline on a complete unformatted Sheet1 A2:AP capture, using `{"complete":true,"through":"<ISO with timezone>","values":[...]}`. Keep that source outside Git. Aggregate counts include observable first calls with matched current-phone terminal receipts and positive duration. Missing proofs, duplicate numbers, later preferences, capacity holds and technical failures need separate reconciliation against the original schedule logs. The N count is a current status marker, not a Mailshake delivery.
- Compare all verified assigned agents after seven full days from call one, even when the agent replied before the retry. Report confirmed substantive conversations, explicit review requests, opt-outs and actual new files at 30 days. Match terminal provider receipts, transcript evidence and Support links separately. Report unverified outcomes, later cancellations, and differences between assigned and actual timing. Check opener and video groups in each arm. Do not pick a winner on raw dial counts.
