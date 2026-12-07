# Inbound answer claim priority

Durably anchored inbound answers are considered before bulk outreach when the
phone requests a NEW lease. FIFO is preserved within each class. An existing
active lease still wins and HTTP replay returns that same lease. Priority is
not eligibility or authorization: all original due-time, identity, stale-reply,
source-mute, takeover, duplicate and send-start checks remain unchanged.

The ordering helper only returns row indexes. It does not reorder the Sheet,
edit messages, create/retry requests, reopen terminal/uncertain attempts or
change media, budgets, calendars, phone settings or scheduling. Initial and
scheduled/CRM/probe metadata cannot masquerade as an inbound answer.

Regression: a pending substantive payment answer behind 40 outreach requests
must receive the next new eligible lease rather than wait for that batch.
Tests also cover FIFO, active/lost-response leases, future not-before times,
newer-message and control blocks, and terminal non-reopening.
