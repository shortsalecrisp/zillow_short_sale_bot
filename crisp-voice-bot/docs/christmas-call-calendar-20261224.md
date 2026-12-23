# December 24–25 outbound call pause

Maya does not start outbound calls on December 24 or 25, 2026, in each listing's
local time. The queue and final start guard use the same owner calendar. Skipped
dates do not consume attempts or count toward the missed-window deadline. There
are no bulk reschedules or make-up batches.

December 26 resumes the existing Saturday pilot (10:30–11:30 a.m. local for
eligible first attempts). Cold retries and other weekday-only work retain their
next eligible weekday, Monday, December 28. SMS and incoming return calls are
unchanged.

The existing ElevenLabs failure circuit was already open. Preserve its hold
across this deploy using `VOICE_PROVIDER_CIRCUIT_BOOT_HOLD`; the calendar
does not clear it. When provider recovery is independently confirmed and
authorized, reconcile both the active circuit and this startup setting so a
later restart does not reapply a stale hold.
