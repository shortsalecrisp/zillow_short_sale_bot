# Initial SMS quota and review recovery

An API429 before the Initial SMS Queue read left a saved CRM lead without a
durable initial intent. Persist now retries only transient reads with bounded
5/20/45-second backoff. Each invocation appends at most once. After any append
exception it reconciles the exact key and payload through reads; it never
replays an uncertain write. Exhaustion remains an explicit failure for review,
not a claim that the request was saved or the message sent.

The native verifier accepts `initial_reviews`, an exact-row map of fresh
`initial-review-v1` evidence, on its existing final action. The installed
`verifier_run.py final --initial-reviews <JSON>` forwards this data. Every entry
pins row, stable listing, first/last name, phone, address, city and state plus:

- `observed_at`: timezone-aware research clock within15 minutes of native capture.
- `listing`: HTTPS `source_url`, literal `excerpt`, exact `address`, `mls_id`,
  `status=active`, `sales_type=short_sale`.
- `contact`: HTTPS source and excerpt plus matching first/last name, phone, email.
- `timezone`: HTTPS source and excerpt, matching city/state and valid IANA zone.

The native capture must contain that row's complete details. Wrong, stale,
partial or conflicting research fails closed. Evidence is retained with the
native snapshot; it supplies the existing recipient-zone diagnostic and never
grants outreach or overrides current controls. The established
`published_agent_business_email` classification is recognized with source
provenance; unsafe/conflicting/unknown contacts still require review.

For a never-attempted initial, a generic review label is not a concrete safety
blocker. The gate now reports an execution error until case-specific research
or an actual guarded initial is completed. A fresh complete review with closed
local hours stays deferred; with open hours and no other issue the operator
must perform the existing guarded initial and reconcile its actual receipt.
The gate remains read-only with respect to CRM, controls and messages.

Existing sent/pending/claimed/send_started/uncertain/failed attempts must never
be bypassed to obtain a clean result. Reply, STOP, takeover, duplicate, active
file, identity and sending-hour protections retain precedence. Sent proof
still requires an exact current-phone outbox sent receipt plus fresh H/W/L.
Contact research, AQ, full-grid and Pilot completion remain separate gates.

No worker, timer, schedule, Tasker, SMS copy, budget or video contract changes.
The broad video review remains paused. Deploy changes through the existing
web/worker release path and install the versioned verifier client locally.
