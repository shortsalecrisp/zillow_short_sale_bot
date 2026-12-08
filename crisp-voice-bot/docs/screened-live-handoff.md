# Single-ring outbound handoff

This path is staged, not enabled. Maya's outbound handoff continues to use the existing approval flow. The separate returned-voicemail phone number and TeXML application are unchanged.

After clear live-now consent, the proposed route gives the active SIP call a short-lived, single-use destination. A dedicated Telnyx TeXML application calls the approved owner cell (ending in 3205) once. Its private announcement reads the listing agent's name and address, then collects `1`. Approval completes screening on the same cell call. A decline, timeout, missing evidence, or revoked consent does not redial or create a callback request. The gateway does not record the handoff.

`SCREENED_LIVE_HANDOFF_ENABLED` defaults to false. `SCREENED_LIVE_HANDOFF_APPLICATION_ID` and `SCREENED_LIVE_HANDOFF_SIP_HOST` identify the dedicated application. Do not reuse the returned-voicemail application or reassign its number. This implementation uses durable BotState plus process-local serialization; do not enable during multi-instance operation. Overlapping replicas require an atomic shared claim before activation.

Before enabling for leads:

1. Verify the real SIP REFER route in an isolated, authorized owner-only call. Confirm that the private announcement is not heard by the caller, one cell call receives the digit and stays connected, and both humans hear each other. Reject or time out without ringing again. Confirm the callback fields and authenticate all stages. This test is separate from provider configuration or mocked TeXML tests.
2. Wire Maya to the guarded preparation tool and dedicated SIP route instead of the old approval call and native cell redial. Preserve pending questions, pauses, consent and revocation, callbacks, opt-outs, takeover, the outbound windows, and all current-number and duplicate safeguards.
3. Require carrier bridge evidence before crediting a completed handoff. Sending the caller to the SIP gateway or receiving a press of `1` alone is not completion. Preserve all historical checkpoints and use the guarded, independently verified paired branch release; leave allocation at 0% Flash and 100% v4.

For rollback, restore the reviewed provider route before disabling the gateway. Do not change the returned-voicemail route or contact a lead to verify either direction.
