# Agent outreach comparison

Both trials are prospective and reuse normal authorized contacts. No additional calls or texts, change to timing of the first SMS or blanket follow-up, catch-up sends or list import. Existing identity, opt-out, suppression, local-time, duplicate and human takeover checks still apply.

## Initial SMS

The standard full opener and the shorter version in opener_comparison.py keep the same final question. The intake window is December 28, 2026 at 05:00 UTC until April 27, 2027 at 05:00 UTC, exclusive. One independent 50/50 assignment per normalized phone uses the first byte of SHA-256 with the agent-opener-v1 prefix. Ordinary eligible new contacts only. Preserve queued copy and suppress a mismatched assignment or changed listing. The existing full version resumes for new admissions at the end.

The authenticated read-only GET /internal/review-opener-sms reports verified sends, timing candidates and opt-outs. Confirm the proposed time in the original conversation. A candidate is never permission to call. Use a complete 24-hour window for the primary comparison and track timing before the second text separately. Report seven-day qualified conversations after transcript review and 30-day files using exact prospect and property matches. Do not infer unsupported zeros or count replays.

## Second SMS

See [follow-up measurement](agent-followup-comparison.md). Authenticated GET /internal/review-followup-comparison returns the aggregate seven-day survey by assignment and actual sends. Reviewer qualification is null until the transcript review. No write or recovery routes are used. Review by opener assignment when populations overlap. A pending video, unavailable file, or missing receipt is not proof of a video send.

## Availability

Only explicit immediate availability with a current, uniquely matched listing gets an elevated owner email. A 21-second one-off trigger gives the existing 20-second message grouping window time to close. The original queue remains the fallback. Read the latest preference before acting. SMS_AVAILABLE_NOW events measure queue time separately from handset precision. Monitor the fraction under 60 seconds and the 95th percentile from durable queue entry to mail acceptance. Delivery to a device, actual owner action and connected calls require independent confirmation.

Optional Pushover delivery is disabled by default. With explicit owner approval use the private Script Properties CRISP_NOW_PUSH_USER, CRISP_NOW_PUSH_TOKEN and CRISP_NOW_PUSH_DEVICES for the owner's verified account and one or two device names. Enable CRISP_NOW_PUSH_ENABLED only after confirming the devices and their notification settings. No credentials are stored in source. One high priority event per eligible email uses the remaining window as its expiry and includes no customer details. No auto-retry on uncertain receipt. Deactivate with CRISP_NOW_PUSH_ENABLED=false. Check that the phone can be heard in silent mode and that desktop notifications appear with an authorized synthetic event before relying on device alerts.
