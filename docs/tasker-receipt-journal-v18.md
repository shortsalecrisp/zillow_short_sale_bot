# Phone-side receipt journal V18 (staged, not installed)

This update addresses missing completion receipts after server send authorization.
It is prospective only. Do not import historical requests or replay old messages
to validate the update. On the server, the callback reports success only after
the applicable CRM write and the outbox commit. Scheduled follow-ups without
a completion receipt are reconcile-only, regardless of their message ID format.

## What Changes

Only a fingerprint-matched V12R6, V16, or V17 outbox dispatcher changes. Existing inbound, AutoRemote,
heartbeat profiles, timers, worker identity, server endpoint, credentials,
six-business-hour calendar, eligibility, opt-out/takeover/duplicate controls and
spending caps are preserved. All authorization still comes from the existing
server claim and send-start routes. There is one native Send SMS action, never
an SMS retry loop. Send-start HTTP is not automatically retried after uncertainty.
The V17 claim retains its pre-claim inbound snapshot capture and parameters.

Before calling Send SMS, the dispatcher writes and reads back an `invoking`
record in two app-private journal copies. A crash at or after that boundary
never permits automatic SMS replay. Native Send SMS continues on error only so
its numeric error and sanitized category can be recorded; an error never creates
a success receipt or calls a requeue endpoint. Android action acceptance keeps
the existing proof boundary: it is not carrier delivery or recipient viewing.

After acceptance, the exact original request/message/phone/text/lease/timestamp
receipt is persisted before posting. Lost acknowledgements survive restarts and
retry only `reply_sent`, with backoff and a maximum of ten attempts. Correlation
rejection or exhaustion retains the payload for review; it cannot resend an SMS.
Confirmed receipts retain a replay tombstone while dropping the private message
and lease from the journal. A late old receipt cannot clear a newer busy request.

The journal is stored under Tasker's app-private `files` directory, not Downloads
or shared storage. No authentication token is persisted. Mismatched/torn copies,
unavailable storage, unknown data or capacity exhaustion stop new dispatch rather
than discard evidence. Limits: 32 unacknowledged receipts, 4,096 replay records,
128 rotating diagnostic events and 2,000,000 characters per journal copy.
Never delete or reinitialize the journal to bypass a block. Operator review and
an evidence-preserving maintenance plan are required at those bounds.

Diagnostics include request ID, stage, device time, HTTP status, elapsed time,
numeric action error and a fixed error category. They never contain the response
body, SMS body, phone, lease, raw error text or token. Up to sixteen are forwarded
on the existing authenticated heartbeat route as `transport_diagnostics`; that
route's existing masked request log makes them remotely inspectable. Failed
diagnostic submissions retain the bounded local events. Duplicate event IDs can
be deduplicated by readers. Diagnostics never change outbox status or imply sent.

## Deployment Boundary

This repository contains a candidate generator, not proof of a phone release.
Use a fresh private export to identify the actual installed dispatcher. The
worker ID in the outbox alone does not prove the installed Tasker task revision.
Require separate Apps Script and handset rollout verification.

When the phone is available:

1. Reconcile all active original attempts and receipts; never clear uncertain
   requests or the existing busy guard. Leave video and scheduling settings unchanged.
2. Obtain a fresh private Tasker export and inspect its actual dispatcher and
   profile bindings. Quiesce only the outbox dispatcher for a controlled update;
   preserve inbound/heartbeat work and let an active task finish. Do not restore
   an old full backup over newer globals, inbound state or unrelated tasks.
3. Run the generator against the exact export hash. It refuses any unreviewed
   dispatcher customization, unexpected protocol or changed file. The canonical
   repository export is an offline fixture, not a current phone backup:

   ```bash
   python3 scripts/build_tasker_receipt_journal_patch.py CURRENT_PRIVATE_EXPORT.xml REVIEW_ONLY.xml --expected-sha256 EXACT_HASH
   ```

4. Inspect the candidate diff. Apply only the dispatcher changes and its manual
   initializer through Tasker, preserving the current global variables and all
   unrelated tasks/profiles. The generated full snapshot is for diff/review; do
   not blindly restore it. Confirm only one dispatcher can run. Keep a current
   private rollback export; no token or private export belongs in Git.
5. Run the initializer once, with no active dispatcher, only after confirming
   app-private file access and native JavaScriptlet/error-capture behavior. It
   refuses existing files, an initialized journal or an active busy state. If it
   fails, leave dispatch quiesced, preserve evidence and diagnose; never reset it.
6. Verify readback, existing profile bindings and `SMSJOURNAL_STATUS=ready-v18`,
   then restore only the preexisting dispatcher schedule. Observe a normally
   scheduled new message and its actual exact sent receipt; do not create a test
   outreach or replay an old job. Exercise failure behavior offline first.

Rollback is not permission to remove an ambiguous invocation or unacknowledged
receipt. Preserve both journal copies, reconcile them, and restore only the
reviewed dispatcher after proving no replay can occur.

## Offline Tests

`node --test tests/tasker_receipt_journal_v18.test.mjs` covers state transitions,
native bridge locals, safe diagnostics, response loss, torn writes, crashes,
false HTTP successes, exact receipt bindings, backoff, capacity and no replay.
`pytest -q tests/test_tasker_receipt_journal_patch.py` verifies export hashing,
unknown-source refusal, unchanged unrelated profiles/tasks and a single guarded
native Send SMS action. These tests do not prove Android import compatibility or
the phone's actual private-storage/Tasker error behavior.

Tasker API references: [JavaScript and private/global variable APIs](https://tasker.joaoapps.com/userguide/en/javascript.html),
[JavaScriptlet](https://tasker.joaoapps.com/userguide/en/help/ah_javascriptlet.html),
and [action error behavior](https://tasker.joaoapps.com/userguide_summary.html).
