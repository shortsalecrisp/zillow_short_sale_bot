# Uniform Conversion Comparison

Current production script revision is r40. The owner ended the 50/50 experiment on November 25
and selected v4 Turbo for all new conversations. This is an owner decision, not a proven
statistical winner. Earlier releases and the closed comparison remain historical and are never pooled.

## December 14: Carrier-confirmed pre-answer receipt recovery

ElevenLabs can retain `initiated` with a SIP `busy` result after Telnyx has
already ended the exact outbound leg with SIP 603. Existing receipt maintenance
checks the matching Telnyx SIP record for stale attempts before evaluating the
unchanged missing-receipt circuit. It closes the attempt only when the provider,
current lead, SIP leg and carrier terminal evidence agree: no answer, no
connection, zero billed and connected seconds. The original sent timestamp
and history remain, with a distinct carrier receipt and nonretryable result.
No carrier match, competing evidence or pending inbound change leaves the
safeguard in place. Rows 7498 and 7523 additionally retain exact-phone owner
no-redial markers. The authenticated GET `/voice-queue/final-receipts/status`
reads the actual circuit from the sheet without running the queue.

## December 21: R41 provider readback reconciliation

ElevenLabs no longer returns the disabled root built-in tool
`conversation_config.agent.prompt.built_in_tools.run_subagent: null`.
Both exact R41 versions, and the historical R37 through R40 pins, reproduce
their original shared hashes when the verifier restores that null only for
an absent own property on the root built-in tools object. An explicit value
is never replaced. Workflow and protected platform hashes are unchanged.

The exact shared availability, mailbox guard, and mailbox wait tools now
return an own root `block_concurrent_calls: false`. Omitting only that
literal false on those three tool IDs restores their original hashes.
Non-default values, different paths, IDs or unrelated changes still fail.
The verifier keeps three branch/allocation GETs plus the three separate
tool GETs. No provider settings, R41 boundary, or 0/100 allocation changed.

Later December 21 readbacks returned `conversation_config.turn.async_result_turn_delay_secs: null`
on both current branch tips and the same immutable R41 versions. Omitting only that
literal null at that path restored both original shared configuration digests.
A configured delay or the field at another path still fails verification.

## December 18: R41 carrier recheck and fee answers

Both exact branches passed independent production readback at 2026-12-19T02:22:42.099Z.
Traffic remains v4 Turbo 100%, Flash v2 0%. Preserve the R40 boundary
and exclude the shared transition second. Do not reopen the TTS comparison.

A new complete carrier recording prompt after a complete message invitation
gets one silent authenticated recheck. Attempt one retains the one-use
delivery guard. Attempt two remains silent, and no invitation means no
delivery. Live questions, preferences, opt-outs and takeover win.
Maya answers fee questions and waits, with no callback or transfer pitch.
Explicitly requested email and live handoff keep their existing consent paths.
Provider readback and local tests do not establish organic call behavior.

## December 18: R40 call review repairs

The paired provider release was verified at 2026-12-18T20:01:44.876Z with v4 Turbo
at 100% and Flash at 0%. Exclude the transition second. Both original model
adoption and earlier release boundaries are preserved. Keep the prior r39
review cohort separate. Both branch readbacks and all three shared tools
matched the approved plan.

When a live caller asks for a human, answer that request first and ask
for live-now consent once. A failed availability check returns an explicit
failure and cannot authorize an announcement or a phone transfer. The fee
answer uses the approved buyer-paid-at-closing amount and condition.

The short opener and service question are a separate script trial. It assigns
ordinary first attempts by a stable exact phone hash from December 21, 2026
through January 22, 2027 Eastern. The default outside the trial keeps the
standard wording. Record actual spoken identity, listing confirmation,
response after the help question, and verified handoffs. Do not infer lift
from assignment or reopen the TTS comparison. Decline routing and voicemail
delivery remain subject to organic proof.

## December 11: R37 accepted live-transfer owner alerts

Final outbound receipts with a clear yes to the completed live-transfer offer
use the original hot-lead email layout whether or not the provider connected the
call. This shares the callback outbox's per-conversation send claim and SMTP
acceptance check. An alert is not a scheduled callback, permission to redial,
or proof that the owner spoke to the lead. Earlier calls are not automatically
backfilled; the owner approved one email-only recovery for Robert Los, row 7492.
No provider settings, consent gates, schedules or R37 pins changed.

## December 10 R37 verifier compatibility

The R37 production verifier recognizes the exact provider GET values
`source: "manual"` and `description: ""` on the 29 reviewed existing workflow
conditions enumerated in `verifyElevenLabsComparison.mjs`. Other paths and
values remain in the digest. The approved workflow, configuration and protected
digests, provider versions, allocation and cohort boundary are unchanged.

## December 9: R37 backend-only segmented mailbox recognition

The live mailbox guard, final call outcomes, and contact metrics recognize a
completed recording split across up to four adjacent caller fragments. Joining
requires a recording-style opening and a complete ending; it stops at spoken
assistant turns and obvious live interruptions. A carrier rejection remains
authoritative through a canned voicemail menu or sign-off, but not through a
later live pickup or separately recorded message.

The signed first-attempt wait, guarded silent second-attempt exit, v4-only
allocation, exact provider pins and R37 boundary are unchanged. Regression
fixtures and the authenticated decision endpoint do not prove organic audio.

## December 9: R37 backend-only mailbox recognition and readback repair

The guard and final classifier share recognition of completed conditional
record-at-tone invitations, unconfigured/disabled carrier mailboxes, and the
carrier's explicit recording rejection. A completed second-attempt mailbox
exits without a message. An explicit terminal recording rejection defeats
generic native voicemail success or intended assistant text; delivery remains
unconfirmed. Clipped greetings and superseding live contact retain their guards.
The existing interruptible speech-free wait, permissions, branch versions,
model allocation and release boundary are unchanged.

The only added GET reconciliations are an own boolean `false` at
`platform_settings.privacy.conversation_history_redaction.redact_monitoring_events`
and an own boolean `false` at
`platform_settings.workspace_overrides.webhooks.lite_payload`. Both live exact
branches reproduce the original pinned platform digest; no provider setting is
changed. Active, malformed, misplaced and unexpected values still fail closed.

## December 8: R37 speech-free mailbox wait

R37 starts at the independent final readback boundary `2026-12-09T03:06:10.826Z`
(exclude its transition second), with Flash inactive at 0% and v4 at 100%. The
release receipt is `r37-mailbox-release/comparison-receipt.json` in the local release
workspace. R36 remains separately attributable up to this boundary.

ElevenLabs timed skip-turn deliberately requests a generated check-in at expiry.
R37 replaces the first-attempt wait subagent with an authenticated, interruptible,
speech-free tool dispatch. It waits only for the remainder of the signed
ten-second interval, returns no authorization, and sends execution to the
existing mailbox guard with refreshed history. The native voicemail action and
its two live/stop overrides remain unchanged; only the two authenticated
first-attempt delivery edges reach it. Unknown, failed and interrupted checks
cannot authorize delivery. A provider timer marker is not caller speech.
Completed second-attempt carrier, screening and personal mailbox recordings enter
the guarded silent exit. The same recording recognition protects final contact
labels. Existing lead, takeover, opt-out, callback, transfer and schedule guards
remain in force.

Keep the three branch/allocation GETs and separately verify transfer audio, the
mailbox guard, and the new wait tool with one GET each. This release also
reconciles the exact own boolean `false` at
`platform_settings.overrides.conversation_config_override.tts.gain_db`, a disabled
override permission newly echoed by ElevenLabs on both branches. Reproduces the
original protected-platform digest; does not remove or change actual TTS gain.
Synthetic replays and readbacks are not acoustic or organic delivery evidence.

## December 8: Exact ElevenLabs readback compatibility

The branch-head and explicit-version GETs returned the same pinned r36 versions and workflow.
Three echoed defaults caused the strict shared and protected-platform hashes to fail. The mailbox
production readback profile reconciles only these exact own-property paths and whole JSON values:

- `conversation_config.agent.subagent_config`: exactly `{ "agents": [], "self_subagent": null,
  "dynamic_subagent": null, "pre_tool_speech": "off" }`.
- `conversation_config.agent.prompt.built_in_tools.run_code`: `null`.
- `platform_settings.workspace_overrides.webhooks.audio_as_url`: `false`.

This is GET-only normalization on a clone. It reproduces the original fingerprints without
rewriting a provider setting, moving a release boundary, or weakening a voice or transfer gate.
Unknown fields, configured values, unexpected siblings inside the subagent object, and alternate
paths remain visible to the original digest. The verifier records which exact defaults were
reconciled and separately identifies workflow, shared-body, protected platform, phone, WhatsApp,
and procedure mismatches. Both exact branch identities, versions, direct normalized parity and
complete native 0/100 allocation are still required. The availability and mailbox tools still
use separate exact GET checks.

For future API shape changes, compare both exact version GETs against the accepted release
fingerprints and save a redacted path/value-shape diagnostic. Reconcile only a reviewed default
that reproduces the original hashes, and add negative tests for configured and misplaced variants.
Never replace the expected hashes with live hashes or automatically ignore unknown fields.

## December 7: R36 mailbox and quiet transfer check

Both provider branches were independently read back before the boundary
`2026-12-08T02:24:02.195Z`; exclude its transition second. Release
`maya_v4_production_20261207_r36`, policy `maya-v4-production-20261207-r36`.
Flash remains inactive at 0%, version `agtvrsn_1801m99qe021env8r0e2n0c3m0ga`;
v4 remains at 100%, version `agtvrsn_2901m99qe3b8ehgs5rxppjray89e`.

All completed mailbox and recorded-exit routes go through an authenticated, read-only
provider-history check. A normal first-attempt invitation requires a signed receipt, at least ten
seconds of elapsed server time and the same caller history. A completed carrier recording-ready
instruction immediately following a completed matching invitation is the explicit exception.
A text option does not negate an invitation. A repeated completed menu, unrelated mailbox,
terminal recording, or recognized attempt-two mailbox cannot reach native voicemail.
Unknown, stale, or failed checks do not authorize speech, delivery, or retry. The existing
live-person, pending-question, consent, opt-out, takeover and call-window safeguards are unchanged.

The shared availability tool was cloned with only forced pre-tool speech turned off. Hold audio,
interruptibility, endpoint, schema, approval and conference gates were preserved. Initial checks
were authenticated synthetic requests without provider conversations. Playback and organic outcomes
remain unverified.

The branch verifier still uses three GETs. Use a separate GET each for the new quiet availability
tool and mailbox guard using `verifyLiveTransferAudio` and `verifyLiveMailboxGuard`. Their exact
identities, full config hashes, original root and protected-platform hashes, and the new shared
and workflow digests are pinned in `src/scripts/verifyElevenLabsComparison.mjs`. No new shape
exceptions or allocation updates were made. R35 is historical and must not be pooled with R36.

## December 5: R35 provider readback normalization

Owner-approved, verifier-only exceptions apply to the exact r35 production cohort and do not
change either provider version, 0/100 allocation, the phase boundary, or the original hashes.
The r35 validator reconciles these exact own fields from cloned readbacks:

- `conversation_config.agent.prompt.procedures` with exactly `max_active_procedures: 5` and `loading_rules: null`.
- `platform_settings.widget.start_collapsed` equal to `"never"`.
- `platform_settings.workspace_overrides.webhooks.include_envelope` equal to boolean `true`.

Configured values, malformed or nested lookalikes, and unrelated fields are still checked.
Admission still requires both provider branch/version pins, exact allocation, the shared and
workflow hashes, protected platform and cross-arm parity, separate shared audio verification,
and a genuine matching final call receipt. Admit r35 receipts into the r35 production cohort only.

## December 7: R35 readback and receipt safeguards

Both exact R35 versions reproduce the original three digests with these additional GET-only
defaults removed from the verifier's clones:

- The same exact procedures object with one extra own `speak_on_start: false`.
- `conversation_config.conversation.persistent_sessions` with exactly
  `enabled: false` and `resume_window_seconds: 10800`.
- Own null `label` on the nine explicitly listed existing workflow nodes in the R35 verifier.
- Own null `launcher_accent`, `launcher_accent_hover`, `launcher_accent_active`, and
  `launcher_accent_primary` at `platform_settings.widget.styles`.

No provider version, workflow, allocation, schedule, or phase boundary changes. The backend
keeps an accepted zero-second disconnect with an empty transcript as an audited attempt requiring
review, never a genuine conversation or authorization to redial. An unrelated recorded newspaper
switchboard followed by its classifieds mailbox is an identity mismatch, not listing-agent voicemail.

## December 4: Mailbox Recording-Ready Repair R35

The paired workflow release keeps the first-attempt ten-second settling timer for an ordinary
invitation, but never restarts it. A completed carrier recording-ready instruction after the
established greeting advances to the native voicemail tool, including a completed "Nothing has
been recorded. Record your message after the tone" prompt. Live interruptions and completed
stop notices retain priority; incomplete recordings do not authorize delivery. A voicemail
invitation alongside a text option is not text-only. The deterministic second-attempt silent
route, unknown-attempt hold, original message, root prompt, provider audio and consent are unchanged.
Final outcome parsing recognizes completed carrier and office mailboxes without treating their
return-call promises as consent or overriding a later genuine live exchange.

Paired final readback established `2026-12-04T14:01:31.139Z`; exclude the transition second.
Release `maya_v4_production_20261204_r35`, policy `maya-v4-production-20261204-r35`.
Flash 0%: `agtvrsn_1701m90nr1v0edfsq3vm7qc3cs04`;
v4 100%: `agtvrsn_4001m90nr6xqfmnbqgf7m5akz87w`.
Shared hash `d23c764303c7ef4b1ea9f4a0e06440ecbea0beb04c13043ddb9cae47363d76a1`;
workflow hash `d6c9f6b59e6d103a44214ae9b09a79ce01777f01d0510108748c373a1f36862c`.
The release pinned the original protected platform digest with six approved own strictly-null
launcher style exceptions at `platform_settings.widget.styles`. The December 5 additions are listed above.
Non-null, nested, malformed and unrelated fields remain visible. The separate hold-audio GET is unchanged.
These readbacks are not real-call playback or delivery proof.

## December 2: Approved Bounded Mailbox Repair R34

Yoni approved all newly reported opt-out, recorded-greeting label, mailbox timing and exact
validator-only reconciliation repairs. The guarded paired release changed nine reviewed workflow
paths per branch. Both final branches and native allocation were independently read back at
`2026-12-03T03:28:55.125Z` (December 2, 10:28:55.125 PM America/New_York).
Current release `maya_v4_production_20261202_r34`, policy `maya-v4-production-20261202-r34`.
Exclude the transition second. Original model adoption and closed comparison remain unchanged.

- Flash **0%**: `agtvrsn_0201m8wz1wegf3csnvhj81sk5rwf`, `eleven_flash_v2`.
- V4 **100%**: `agtvrsn_3101m8wz5acreg5s8qeew1hed34b`, `eleven_v4_turbo`.
- Unchanged root SHA-256: `222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9`.
- Shared normalized body: `a1644cdf5dc5c5ce16838b89e9129df43396147b43dfb6fb35e814be33dcffab`.
- Workflow: `b6463bb979f55689b1895d1793043064be72aedebe25366cb15aea26f2f3ca0d`.
- Paired plan/receipt: artifact root `voice-r34-approved-repairs-20261202/paired-r34-resume/`.

The deterministic actual-attempt-one edge now enters `first_attempt_mailbox_wait`, where native
voicemail is unavailable. Its first action is a speech-free native `skip_turn` with an explicit
ten-second timer, not passive `wait_for_user`. The immediate tool response is not timer completion;
only the provider's elapsed-wait continuation can route to delivery. A new completed carrier
instruction starts a fresh wait; placeholders and the timer event do not restart it. The existing
live guard is first, completed full/disabled/no-message/text-only stop second, elapsed-wait delivery
third. The separate delivery node generates immediately and invokes native voicemail once with
`pre_tool_speech=off`. The original message and interruptible delivery remain unchanged. Root
voicemail remains unavailable; second attempts and unknown attempts retain their original gates.
No new webhook resource, root prompt, voice/model, common turn setting, consent or window changed.

The provider rejected the proposed five-second timer with HTTP422: its supported minimum is ten
seconds. Both original versions were freshly confirmed unchanged before the revised dry run. The
accepted inactive PATCH materialized explicit null labels and any-slot selectors on the three new
edges; a fresh readback proved those were the only differences, with every protected field intact.
The reviewed graph now includes those defaults explicitly. The publisher resumed from the exact
inactive version/hash without repeating that write, then published active v4 once. This is release
reconciliation, not a broad normalizer or permission to retry ambiguous writes.

Backend recognition covers `off of your call list`, long personal greeting prefixes and invitations
to leave a quick/brief/detailed message, without treating a recorded return-call promise as live
deferred contact. Actual later live questions, preferences, callbacks, opt-outs and takeover retain
priority. The separately approved backend `529484e879a08424fc6c6a199d3d5a5661c0fc1c` is preserved,
including terminal mailbox delivery-failure precedence and final opt-out precedence.

Exactly two new GET-only defaults are reconciled. A non-array own `agent.subagent_config` with
exactly `agents=[]`, `self_subagent=null`, and own `dynamic_subagent=null` reduces to the already
approved empty two-key shape. Partial, configured, malformed or extra-key shapes stay visible.
For protected platform comparison only, remove an own strictly empty-array
`platform_settings.workspace_overrides.additional_post_call_webhooks` on an own non-array
workspace_overrides object. Missing fields stay missing; all other values/paths remain visible.
These change no provider settings or boundary and preserve every prior exact response recipe.
The original r33 body/workflow and protected hashes were reproduced before publication. All exact
30 held positive-duration r33 finals were freshly reverified against final branch/version, current
phone/row/attempt, owning metrics, duplicates and listing-local windows. R33 remains its original
interval with 30 genuine calls; total prior production is 182, not true-live or conversion counts.

Fresh row readbacks preserve Samuel7262's already-correct R/Do-not-call and Karyn7239's corrected
visible voicemail label. Their owning metrics were corrected, and Tyler7269's recorded callback
promise became final-attempt voicemail with exhausted N and empty cadence. Only six exact cells
changed; callbacks, opt-outs, takeover, real attempts and every other metric/format were preserved.
No calls, test calls, messages, queues, post-call replay or retry release was used. Configuration and
synthetic tests are not proof of organic timing, acoustic silence, completed delivery or conversion.
The next real r34 cases remain the behavioral verification gate.

## December 1: Approved Recording Precedence Repair R33

Yoni approved the newly reported completed text-only greeting stall, incorrect recording labels
and first-attempt carrier/full-mailbox precedence repairs. The paired publisher changed eighteen
reviewed workflow paths per arm, preserving the root prompt, original voicemail message, native
0/100 allocation, existing deterministic attempt gates, live guard precedence, tools/bindings
outside the first-attempt voicemail tool, all protected fields, callback/transfer consent and
listing-local windows. No calls, test calls, messages, queues or post-call replays were placed.

Both final branches and native allocation were independently read back at
`2026-12-02T01:57:32.971Z` (December 1, 8:57:32.971 PM America/New_York).
Exclude that transition second. Current release `maya_v4_production_20261201_r33`, policy
`maya-v4-production-20261201-r33`; November 25 model adoption and A/B closure are unchanged.

- Flash **0%**: `agtvrsn_4001m8t7h74ce2zbm5y4y26xzc8p`, `eleven_flash_v2`.
- V4 **100%**: `agtvrsn_0101m8t7h9vdfp6r0cghb6ffx5h7`, `eleven_v4_turbo`.
- Unchanged 6,411-word root SHA-256: `222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9`.
- Shared normalized body: `ea0c7d6b9a257abbe541a7b51701a494b4a31966d50fbaae4f9e098219ccb00f`.
- Workflow: `47bad4762bdafccb10f3c21bfaa9e7e36b4b2fe5d4ee97a0868c3672778d1df1`.
- Plan and paired receipt: artifact root `voice-r33-recording-repair-20261201/paired-r33/`.

A completed prerecorded listing-information greeting that asks for text as the fastest response,
closes with thanks/bye and contains no message invitation now takes the silent recording exit.
It is not SMS permission or live callback/information consent. Faster-text suggestions WITH a
message invitation retain normal attempt-specific voicemail. Backend classification and contact
metrics share the same completed-mailbox recognizer, including personal return-call greetings
using "get back with you" and "sorry that I missed your call". Later actual live speech and
preferences supersede the recording; named admins with real questions remain gatekeepers.

The dedicated first-attempt mailbox node no longer generates immediately on entry. Its scoped
`wait_for_user` entry and `initial_wait_time=3` / `turn_timeout=3` provide a bounded quiet listening
step for trailing carrier instructions. The root/common turn settings and turn_v3 are unchanged.
The first-attempt native voicemail tool alone retains the original message; its interruption
settings are now `disable_interruptions=false` / `interruption_mode=allow`. Entry interruption
allowance is enabled (the provider only applies it to immediate-generation entries). The existing
live-interruption edge remains first; a new recorded full/disabled/no-message/text-only stop edge
comes second, before delivery. Ordinary carrier instructions wait until complete rather than end.
Attempt two still uses the silent end and cannot reach this tool; unknown attempts still wait.
No new webhook/tool resource, transfer/audio change, global timing change or validator exception
was introduced. Canonical verification remains three GETs plus the separate shared-audio GET.

Fresh exact final receipts prove the three approved row corrections: Holly7208, Crystal7215 and
Kimberly7240 now say final-attempt voicemail reached, message not confirmed, rather than live,
gatekeeper or no-response outcomes. Only J/AO and each owning AP metric block changed. K=N,
empty cadence, both real attempts, callbacks, opt-outs, takeover, phone identity and other metrics
were preserved. No SMS or email was sent and no retry was reopened. First-attempt disputed audio
for7239/7237/7257 remains historical evidence, not a newly proven audible-overlap diagnosis.
An interrupted/blocked/failed native message or intended message text without a native completion
receipt is not marked delivered; the existing legacy non-native speech fallback remains separate.

Keep r32's 44 genuine calls and one excluded zero-duration failure separate from r33 and the closed
experiment. Organic r33 greeting-completion, actual interruption and audible-silence behavior remain
unverified until the next real calls. Configuration/readback and synthetic tests do not establish
acoustic overlap, delivered messages or conversion. Preserve all owner/caller no-contact exclusions.

## November 30: Approved Mailbox Completion And Callback Repair R32

Yoni approved the scoped callback, mailbox, labeling, guarded-ending and held-receipt repairs.
The guarded paired publisher changed exactly eleven workflow leaves per arm: three direct
silent-exception conditions, three completed-mailbox routing conditions, three local policy
prefixes, and the first-attempt voicemail prompt and tool description. The root remains the
unchanged 6,411-word r30 policy, SHA-256
`222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9`.

Both final branches and native allocation were independently read back at
`2026-12-01T03:40:21.467Z` (November 30, 10:40:21.467 PM America/New_York).
Exclude that transition second. Production release is `maya_v4_production_20261130_r32`,
policy `maya-v4-production-20261130-r32`. November 25 model adoption and closed A/B are unchanged.

- Flash **0%**: `agtvrsn_4201m8qv0qdxf5nvnr906t96038k`, `eleven_flash_v2`.
- V4 **100%**: `agtvrsn_6001m8qv0tm6f4vtt359m8r7ds2q`, `eleven_v4_turbo`.
- Shared normalized body: `3ca9bc321d5f59af0bf711dbab993a98d98693acc80e78d875e1447b9e40e286`.
- Workflow: `1170be07c1375c03e0c29615164064d840204a312a8ddf42da1475eb951c5dee`.
- Plan and exact paired receipt: artifact root `voice-r32-approved-repairs-20261130/paired-r32/`.

Ordinary message invitations now use the deterministic attempt dispatcher on both attempts;
the direct silent edge is limited to completed no-message/full mailboxes and terminal menus or
unavailable screeners. A forwarded-to-voicemail fragment, pause or unfinished instruction cannot
start message delivery. Native voicemail remains available only behind the exact first-attempt
gate. Attempt two remains silent, unknown attempts wait, and later live speech/preferences,
questions, hold, cancellation, opt-out and takeover retain priority. No tool binding, message,
voice, model, turn setting, audio, protected platform/phone/WhatsApp/procedure or allocation changed.

The validator additionally removes ONLY an own strictly-null
`conversation_config.conversation.max_duration_warning_seconds` on the non-array conversation
object. Absence stays absent; all other values, malformed containers and nested copies stay
visible. Fresh exact r31 versions reproduce the original r31 hashes with this approved exception.
The canonical verifier remains exactly three GETs plus the separate shared-audio GET.
All 34 held r31 calls were freshly reverified for final identity, current phone/attempt, owning
metrics, duplicates and listing-local windows. R31 has 34 genuine calls, not 34 true-live contacts
or conversions; r28 production 23, r29 25 and r30 26 remain separate.

The backend recognizes a timed appointment request followed by Maya's explicit callback recap
and the caller's number confirmation as callback consent, retaining later revocation safeguards.
The original hot-lead callback template is unchanged. A protected exact-identity recovery route
can recover only a parser-cancelled alert with fresh final consent, preserving its stable
Message-ID; accepted, sending, uncertain, held and actually revoked alerts cannot reopen.
Maidelys's explicit contextual service refusal can end after acknowledgement/courtesy without
turning silence into permission. Existing recording-label fixes are retained; four exact owning
historical metric blocks were corrected without post-call replay or changing lead preferences.

No calls, test calls, SMS, queue runs or transfer replays are authorized by this release.
Configuration and synthetic tests do not prove organic message delivery, acoustic silence,
overlap, handoff or conversion. Monitor the next genuine first/second-attempt mailboxes and
terminal screeners, later live interruptions, callback capture and duplicate-safe owner alerts.

## November 29: Approved Mailbox Dispatch Repair R31

Yoni approved all three flagged repairs: the exact null `escalate` response-default
reconciliation, Lance row7183's recorded-mailbox classification and stall, and the seven
attempt-two native-voicemail exits. No calls, test calls, messages or post-call replay were used.

The guarded paired publisher independently read both final branches and native 0/100 allocation
at `2026-11-29T14:29:29.708Z` (9:29:29.708 AM America/New_York). Exclude that transition second.
This is production release `maya_v4_production_20261129_r31`, policy
`maya-v4-production-20261129-r31`; the November 25 model-adoption boundary is unchanged.

- Flash remains **0%**, `agtvrsn_6801m8kv90r0fw6tc0vyjznzb0zv`, `eleven_flash_v2`.
- V4 remains **100%**, `agtvrsn_7101m8kvc06neqh8xy7tgba3xmp6`, `eleven_v4_turbo`.
- Root remains the unchanged r30 6,411-word policy, SHA-256
  `222f50cff8886fe5d42c456db7432b161c6aef525244e3ccd6006e83c1293ff9`.
- Shared normalized body: `4a2a1bc53168a18330ce39bd3864f257d82e61a084f27fa6db748a2ac7c5fdab`.
- Workflow: `c610e981f333f9d858495b2c7ebef49bce9f775370913339a63e0536eee377e9`.
- Reviewed plan, paired receipt and independent four-GET readback:
  `/Users/yonikutler/.codex/visualizations/2026/06/09/019ead1e-4b97-77d2-876e-58c9335a9df7/voice-mailbox-repair-20261129/paired-r31-final/`.

Native voicemail is disabled at the root and is available only in the dedicated
`first_attempt_voicemail` node. Its sole incoming edge is the deterministic numeric/string
attempt-one check in `recorded_mailbox_dispatch`. Attempt two takes the existing silent end;
unknown attempts return to silent waiting without delivery. Completed first-person broker
mailbox invitations route before skip_turn instead of being treated as live gatekeepers.
The existing live contact/ending guards and no-message exit remain first. Later genuine
live questions, corrections, callbacks, information preferences, opt-outs, cancellation,
takeover and pending questions take priority; incomplete recordings and active hold do not exit.
The new edge conditions explicitly pin the provider's `exit_slot: {type: "any"}` shape;
no workflow-wide normalization exception was added. Transfer tools, webhook bindings,
waiting audio, voices, models, LLM/turn settings, allocation and protected fields are unchanged.

The publisher stopped on a rejected duplicate reverse-edge schema and then on the inactive
branch's explicit edge-slot readback. Both were read back before any further action. The
inactive branch was not patched again: its exact version and body were pinned for the
guarded resume, and the active branch was updated only after a new matching dry-run.

The validator removes only an OWN strictly-null `escalate` at the root
`conversation_config.agent.prompt.built_in_tools` non-array object. Absence stays absent;
configured/non-null, nested and malformed values remain visible. This reproduces the original
r30 digest without a boundary reset. Canonical verification remains exactly three GETs plus
the separate shared-audio GET. All inherited narrow normalizers remain unchanged.

All 51 held finals were freshly reverified: r29 **25**, r30 **26**, with exact final
branch/version, current phone/attempt, owning metric, duplicate and listing-local window proof.
These are genuine-call counts, not true-live or conversion counts. Lance's exact J/AH/AP
classification was corrected to voicemail reached, message not confirmed; his lead code,
cadence, attempts, callbacks and preferences were not changed. No recorded callback promise
creates consent. Earlier checkpoints and the closed A/B remain separate.

Organic r31 ending behavior and acoustic silence have not yet been validated. Monitor the
next real first-attempt mailbox and second-attempt mailbox/terminal screener, plus later live
interruptions and the inherited repeated-number guard. Configuration, tests and readback do
not prove audible silence, message delivery, organic transfer success or conversion.

## November 27: Historical R30 Production Phase

R30 ran from `2026-11-27T18:20:45.246Z` to the r31 boundary above, with v4
`agtvrsn_6701m8f3t0dwffv95mh3hxvv474d` at 100% and Flash
`agtvrsn_5601m8f3sxpbf8k9kqe0dvgbz53z` at 0%. Original shared body
`eccb0f1249860016420bb3af195c93984021291b8f665f70588c20edcead0815`;
workflow `49026a1f9f84d9feac502538f62d8eec27aa9f37afc44d960936adbf56475478`.
The approved number-confirmation-loop guard remains in both r31 branches unchanged.
Keep r30's receipts and reported seven attempt-two native exits historical, never relabel them r31.

## November 26: Approved V4 Production Repair R29

Yoni approved repairing the flagged organic calls. The guarded paired production publisher
read both final versions and native allocation independently at `2026-11-26T13:34:56.850Z`
(8:34:56.850 AM America/New_York). This is a script release within v4-only production,
not a reopened experiment or a reset of the November 25 model-adoption boundary.

- Production release: `maya_v4_production_20261126_r29`; declared policy
  `maya-v4-production-20261126-r29`.
- Flash remains **0%**, `agtvrsn_5501m8c11ty3fyb90zk5hcr4cvy4`, `eleven_flash_v2`.
- V4 remains **100%**, `agtvrsn_1001m8c11yw2e1nbvnew4v7qvtqq`, `eleven_v4_turbo`.
- Root: 6,288 words, SHA-256 `97e11856922d164bdec3a3e8248d8412421a3760ad551ada461b8dbfe48fcd4a`.
- Shared normalized body: `5ce0c65a4c61dd2113b815fa2c2cb1bda5de9f2e05b946ce0ed280262708d5f5`.
- Workflow: `bcbbbca3e67c454ca97e393b572ae016f91fb84c9347dc765638b5306cadc467`.

Exactly eight reviewed paths changed: root, opening-listener prompt, main additional prompt,
short-listing-recovery prompt and edge order, both existing recording-exit conditions, and
one new recovery-to-existing-silent-end edge. Both stored branches remain identical except
TTS. The inactive Flash branch was patched first; no allocation write was made. All other
configuration, tools, audio, voice/settings, gpt-4.1/turn_v3 and protected fields were hashed
unchanged. Live contact/ending guards remain ahead of recording exits.

A completed attempt-two mailbox or terminal unavailable screener now takes one silent
workflow ending before skip_turn, not conflicting native-tool/fallback paths. Attempt-one
message invitations keep their existing native message. Active hold, incomplete recordings,
later real speech, pending questions, callbacks, opt-outs and takeover keep priority.
An unscreened presence check before introduction uses the opening, never the needs question.
New listeners hear Maya/Crisp identity even if they give the expected name. Confirmed-state
recovery requires actual delivered identity and explicit listing confirmation in this call.
A clipped "Hi, if you record your..." is incomplete screening, not a human pickup or an exit cue.

Backend classification and contact metrics recognize that clipped screening fragment and
preserve later live speech. Andrew row7115's owning metrics were reconciled from a fresh
exact final receipt without changing his already-correct unavailable label, exhausted cadence,
phone, attempts or contact preferences. No post-call replay, call or notification was triggered.

The r28 comparison remains closed with its original pins and boundaries. Earlier r28 v4-only
calls retain their own production phase, never relabeled r29. Attribution excludes ambiguous
release seconds and requires exact final branch/version plus start/duration/non-test evidence.
The canonical CLI still performs three GETs; shared audio is a separate fourth GET. Historical
`verifyLiveComparison` defaults to the closed r28 pins and still requires 50/50. No response
normalizer changed. The publisher's new repair profile alone requires exact 0/100; older
comparison profiles remain blocked on production allocation.

Thanksgiving blackout, six Friday carry-forwards, follow-up SMS hold until Friday 9 AM local,
original callback-email template/deduplication, consent and all safety exclusions remain unchanged.
Configuration and regression tests are not organic or acoustic proof. No test calls/messages
were placed; the next real Friday calls must confirm the repairs. Plan, final paired receipt
and independent canonical/audio readback: task artifact directory
`voice-terminal-opening-repair-20261126/`.

## November 25: Owner-Approved V4-Only Production

The allocation-only deployment began at `2026-11-25T17:40:58.101Z` and its independent
readback completed at `2026-11-25T17:40:58.963Z` (12:40:58 PM America/New_York).
The r28 comparison is closed at the first timestamp. Production receipt attribution begins
at the second timestamp; the ambiguous whole cutover second is excluded from both samples.
In-flight conversations are not restarted or redialed.

- Agent: `agent_9901kpkhs1cmfgj8w9vm199nc92j`.
- Flash branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`: **0%**, unchanged version
  `agtvrsn_5901m89e84k7f28rmq7bqzwshx2q` / `eleven_flash_v2`, retained for history.
- V4 branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`: **100%**, unchanged version
  `agtvrsn_1301m89e87r0expr4tenxnxjqngj` / `eleven_v4_turbo`.
- Prompt, workflow, voice, LLM, turn_v3, protected platform/phone/WhatsApp/procedures and
  audio digests remain exactly r28. No provider configuration PATCH was made.
- The allocation plan SHA-256 is `ea183e0489f29128455b81439d5586ac586844f4b9eb40bb3bcbe63a20f87406`.
  The guarded rollout issues only one allocation POST and reconciles an ambiguous response
  by reading, never by repeating the write. It refuses changed versions or protected state.
- The canonical CLI now runs `verifyLiveV4Production` (exactly three GETs); independently
  call `verifyLiveTransferAudio` for the fourth shared-audio GET. The historical exported
  `verifyLiveComparison` still requires 50/50 and must fail on production allocation.
- Runtime experiment status is disabled, mode `v4_production`, with explicit 0/100 arms.
  Metrics keep the historical comparison closed and identify new production calls only
  from matching final branch/version, positive duration, non-test and provider start evidence.
- Existing comparison prompt publishers refuse non-50/50 traffic; the legacy initial
  50/50 rollout is blocked. Do not reuse either to reopen the split or edit active production.
  Any later prompt release needs a separately reviewed production release and exact readback.
- Existing callbacks and original hot-lead email template/deduplication, opt-outs, takeover,
  two-attempt/current-phone protections, owner controls, local weekday windows, four slots,
  one parallel start, 60-second polling/headroom and monitoring schedule are unchanged.
- Configuration verification is not organic behavior or acoustic proof. No test calls were placed.

Plan and receipt: the task artifact directory `voice-v4-production-20261125/`.
The November 25 lifetime review remains a separate historical snapshot, not a final r28 count.
Rollback requires explicit owner approval and a freshly guarded allocation plan; never
automatically restore Flash traffic or reset historical counts.

## November 25 Backend Receipt Follow-Through

The matched r28 provider versions and boundary above remain unchanged. The backend now
compacts only repeated explanatory metrics boilerplate before the notes cell reaches its
limit, preserving structured call evidence; an oversized structured record fails closed
for archive review rather than clipping an older receipt. A successful final transfer can
settle its own provisional request flag, but not a callback, completed transfer, opt-out,
takeover or another attempt's preference. Its display label explicitly leaves the owner's
conversation unverified. Callback-alert templates, deduplication, schedules, four slots,
one parallel start, local windows and all provider settings remain unchanged.

All 61 held r26 positive-duration calls were reverified against final branch/version,
current row/normalized phone/attempt, owning metrics, duplicate identity and local windows:
Flash 34 and v4 27. Five unaccepted zero-duration failures remain excluded. Kelli row7097's
first metric was restored from its fresh final receipt; repeated second-call blocks count
once, and a missing optional voice ID is not a contradictory configured voice. These are
historical genuine-call counts, not true-live or conversion counts. No calls or messages
were placed, and playback was not validated. Evidence: the task artifact directory
`voice-terminal-safeguards-20261125/r26-final-inclusion-ledger.json` and exact Sheet readback.

## Approved Revision 28: Restore the Prompt Length Limit

Only the first unscreened opening instruction was shortened across the root prompt and two
workflow prompt copies. The operational r27 screening, hold, IVR and refusal rules still apply.
The canonical root is 6,294 words and SHA-256 `8b8d58e09f7c55af188845fb524a8cc387456e4c47c7e1d7e941cc8c3e38cb48`.

- Flash: `agtvrsn_5901m89e84k7f28rmq7bqzwshx2q`, eleven_flash_v2, 50%.
- v4: `agtvrsn_1301m89e87r0expr4tenxnxjqngj`, eleven_v4_turbo, 50%.
- Shared: `589bcded16b57433a442cd0ab5caaeda0e7786c00f7288cbe7b774295d9d301c`.
- Workflow: `7267d6f9a5cb7321486d349f81ee5040dbb409d59baa5832076d1b2ce0b12a74`.

## Approved Revision 27: Opening, Terminal Screening, and Repeated Menus

The first unscreened greeting requires the full identity and company opening even after a skipped turn.
A completed second-attempt screener invitation for an additional message and a repeated automated
phone menu with no live caller use the existing silent ending. Normal mailboxes and real holds retain
their existing paths. A repeated unresolved menu is held for review rather than re-enqueued.

- Flash: `agtvrsn_5101m89dxaghfw6aga5291nqb6p2`, eleven_flash_v2, 50%.
- v4: `agtvrsn_6201m89dxdx1fzmrx63d4h2jt472`, eleven_v4_turbo, 50%.
- Shared: `5e7b752152604f67cc73ef24eb9139f28de427df2f3d4ad4189a6c30ad963a3a`.
- Workflow: `4dfec36e867bd7f6e8dd7101ef72808022359bbecd6f2b8409adbfb5e82d61d8`.

November 25 readback approval covers only the 20 enumerated null widget labels,
`platform_settings.widget.layout = "default"`, and the shared availability tool's
`api_schema.mtls_on_token_request = false`. Both r26 arms were verified against the historical
release snapshot with these exact exceptions before the r27 publisher ran. Review historical
r26 candidate receipts separately using their original versions and the exact final-receipt gate.

## Approved Revision 26: Opening And Native Silent Ending

Yoni approved the November 23 monitor findings. The guarded paired publisher changed
exactly five string leaves: root policy, embedded opening policy/listening suffix,
main-conversation opening policy and both existing recording-exit entry conditions.
An unscreened first hello/name/readiness cue requires the full Maya/Crisp introduction;
a name or repeated hello alone never proves the listener heard it. Actual prior
screening/hold, delivered identity, confirmed listing and pending-question recovery remain
distinct. The embedded root is also brought into exact agreement with r25's approved
same-language AI disclosure; the r25 root had changed without changing that embedded prefix.

Completed second-attempt mailbox or terminal unavailable/message invitations use native
voicemail_detection only with an empty voicemailMessage, whose successful empty-message
result ends the call. No speech, improvised message, skip_turn or additional beep-wait
is allowed. The existing recording-only silent end remains fallback when that tool is
unavailable or its payload is not empty. First-attempt messages, explicit no-message and
unrelated-recording exits, active hold, uncertain/incomplete recordings, later real live
speech/questions, callbacks, information preferences, opt-outs and takeover keep priority.
No tool configuration, routing order, exit node, voices/models, audio, protected setting,
consent rule, schedule or local window changed. Both arms remain native 50/50.

- Cohort: `maya_uniform_lead_conversion_20261124_r26`.
- Boundary: `2026-11-24T12:32:44.718Z` (November 24, 7:32:44.718 AM America/New_York).
- Flash: `agtvrsn_6001m86rnxehf518mvew9ag9cpzd`, eleven_flash_v2, 50%.
- v4: `agtvrsn_8901m86rp00wff4a7rd97dfr2ca7`, eleven_v4_turbo, 50%.
- Root (6,299 words): `0c03fe95564803a76fae062433f9254653bbeaa2ea1b06aa36dce01fd56227be`.
- Shared: `d432abcf04075ad1175b4de50bcde27877622ca5131173e8212c804c1a5c2982`.
- Workflow: `86a1d97d080dea9d2ec47afe59c2146c2768aa6f7518a70792ad82e7f71aaf42`.

Evidence: `voice-flow-callback-repair-20261124/paired-r26/comparison-plan.json`,
`comparison-receipt.json` and `independent-final-verification.json` under the original
task artifact root. Canonical comparison performs exactly three GETs plus a separate
shared-audio GET; normalizers are unchanged. No calls, sessions or messages were placed.
Configuration and synthetic tests do not prove organic or acoustic silence. Inherited
r24 mailbox receipts show native empty-message completion without assistant transcript,
not playback-validated silence; a terminal-screener organic case remains unproven.

The shared backend now preserves Standard/Daylight timezone words in explicit callback
timing through the original hot-lead template, retaining durable no-resend protection.
A narrow immediate negative needs answer such as Greta's "No, a contract would be useful"
is classified as not interested, not generic hangup; a new question or contact request
retains priority. Greta row7077's J/AH labels were corrected after exact final-receipt
and fresh row readback; existing N status, history, preferences and empty cadence stayed
unchanged. Cally's accepted alert was not replayed by this repair. Earlier r24/r25 calls
and checkpoints remain separate and are never admitted to r26.

## Approved Revision 25: Same-Language AI Disclosure

Yoni approved the Lead Intelligence corrections and provider release. The only provider
change is the root prompt's AI/robot/computer answer: Maya must disclose truthfully in the
caller's current language, including the exact reviewed Spanish answer, and must never deny
AI status. All tools, workflow edges, audio, TTS models, turn model, phone bindings, protected
settings and native 50/50 allocation remain unchanged. The paired publisher performed an
exact r24 version and prompt-hash precondition check, wrote both arms once, and read back the
complete comparison. No call or metered session was started.

- Cohort: `maya_uniform_lead_conversion_20261124_r25`.
- Boundary: `2026-11-24T12:25:59.421Z` (November 24, 7:25:59.421 AM America/New_York).
- Flash: `agtvrsn_0901m86ra5erfe0vc79g474s6k9p`, eleven_flash_v2, 50%.
- v4: `agtvrsn_2401m86ra8jzfevacyr1rb0581fk`, eleven_v4_turbo, 50%.
- Root (6,285 words): `99611d35ede2f755905f4f0e568c1d0a7ebf9b95d8a059a11dca702ad4c2b1b0`.
- Shared: `c6f07086566f7f58ab9d4ba3f494bb6e3310db17ae2bb450bc4a02c56cec2c1e`.
- Workflow: `4cac6e95b63d256ecc125c739e8c41d0f23911a8eb7462e523c5f7ed5501ff08`.

The live paired receipt is `/tmp/voice-ai-disclosure-r25/comparison-receipt.json` on the
publishing service instance. Synthetic tests and configuration readback do not prove future
organic caller behavior.

## Approved Revision 24: Prompt Silent Recording Closeout

Yoni approved the r22 validator-only reconciliation, re-verification of all 46 held calls,
the prospective second-attempt silent-exit repair and monitor pin update after verification.
This release preserves the separately approved r23 opening guard. Exactly four provider
strings changed: root policy, embedded opening policy/listening suffix and the two existing
recording-exit entry conditions. Busy/unavailable terminal screeners plus message invitations
on attempt two now direct an immediate silent exit without skip_turn, voicemail_detection,
beep-wait or a spoken message. The conversational voicemail example was removed; the unchanged
backend tool remains the source of the exact first-attempt message. Empty voicemailMessage
never authorizes improvisation. Active connecting/hold, incomplete/uncertain recordings,
later real live speech, pending questions, callbacks, information preferences, opt-outs and
takeover retain their existing guards and priority. No edge order, exit node, tools, audio,
models, protected provider setting, local window or consent safeguard changed.

- Cohort: `maya_uniform_lead_conversion_20261121_r24`.
- Boundary: `2026-11-21T17:06:30.267Z` (November 21, 12:06:30.267 PM America/New_York).
- Flash: `agtvrsn_1901m7zh4kb1fd6asznabt3ke0e0`, eleven_flash_v2, 50%.
- v4: `agtvrsn_9901m7zh4nb1ef1ay4aemtcgcvhe`, eleven_v4_turbo, 50%.
- Root (6,269 words): `724663cff867f9712d3148c7064db02381ca0dd671217abef42b7c32d2ecd887`.
- Shared: `78bd9b9938f344beaeeb9ed16871b9c9c0764ddcce2adcf7ec14f4d5bb939136`.
- Workflow: `4cac6e95b63d256ecc125c739e8c41d0f23911a8eb7462e523c5f7ed5501ff08`.

Evidence: `voice-silent-exit-repair-20261121/paired-r24/comparison-plan.json`,
`comparison-receipt.json` and `independent-final-verification.json` under the original
task artifact root. Both final versions, protected settings and complete 50/50 allocation
were independently read back before the boundary. No calls or messages were placed.
Synthetic tests and readback do not prove future organic silence or acoustic behavior.
Katrina row7017 and Marielle row6982 remain N, exhausted, with no cadence; do not call again.

## Approved Historical r22 Response Reconciliation, November 21

The exported `comparisonBodyR22` applies only to historical r22 readback copies. Remove
only own boolean false `conversation_config.turn.soft_timeout_config.pause_after_filler`
and own numeric zero `conversation_config.tts.gain_db` inside own non-array object
containers. Absent stays absent; all other values, malformed containers, nested/unrelated
copies and other fields remain visible. No provider setting is written. Later cohorts
explicitly pin these fields; their canonical normalizer does not remove them.

Fresh exact r22 version GETs reproduce the original shared/workflow hashes and original
protected settings. All exact 46 held positive-duration final receipts (Flash19/v4 27)
were freshly matched to current phone/row/attempt, owning metrics, duplicates and local
windows. The restored r22 final checkpoint is 46 genuine calls, not true-live or conversion
counts. r23 history was separately checked with zero calls; neither cohort is pooled into r24.

## Approved Revision 23: Opening Workflow Guard

The two short-recovery routes require earlier screening or hold evidence in the current call. An unscreened self-introduction or readiness cue gets the full opening. Questions and contact preferences retain priority. The release changed six prompt and edge-condition strings, with provider readback confirming protected configuration, both TTS models and 50/50 allocation.

- Cohort: `maya_uniform_lead_conversion_20261121_r23`, boundary `2026-11-21T15:56:32.991Z`.
- Flash: `agtvrsn_7201m7zd5jzre2ea8ryvzrzvw31d`. v4: `agtvrsn_6501m7zd5n8mee5bjwfznztwt8h9`.
- The r23 digest includes the current provider response fields `pause_after_filler: false` and `gain_db: 0`. The later approved r22-only reconciliation above restores its original hashes without altering this cohort. Organic call behavior still needs evidence.

## Approved Revision 22: Exact AI Answer And Silent Second-Attempt Recording

Yoni approved all November 18 repairs and the monitor pin update after verification.
The guarded paired publisher changed exactly four reviewed strings: root policy,
embedded opening policy/listening suffix and the two existing silent-recording entry
conditions. The conflicting general AI answer is replaced by the exact approved
"I'm already an AI assistant with Crisp Short Sales." for AI/robot/automated/robocall
questions. Answer a genuinely accompanying substantive question; otherwise wait without
an unsolicited explanation, listing restart or Yoni offer. Existing opt-out precedence stays.

On attempt two, a completed recorded voicemail greeting or terminal screener saying
the person is unavailable and inviting an additional message uses the existing silent
exit before speech or voicemail_detection. Active hold/screening, incomplete recordings,
uncertain origin and later genuine live speech, questions, callbacks, opt-outs or takeover
retain their guarded paths. First-attempt normal voicemail handling remains unchanged.
All edge orders, live guard priority, exit node, tools, voices/models, gpt-4.1, turn_v3,
hold audio, consent, platform/phone/WhatsApp/procedure fields and local windows are unchanged.

- Cohort: `maya_uniform_lead_conversion_20261118_r22`.
- Boundary after independent final readback: `2026-11-19T02:16:54.894Z`.
- Policy: `maya-uniform-lead-conversion-20261118-r22`.
- Flash: `agtvrsn_2301m7rsddpefbztdt2w86wfj32k`, `eleven_flash_v2`, 50%.
- v4: `agtvrsn_9801m7rsdfvhfszap43vvavg4j0y`, `eleven_v4_turbo`, 50%.
- Root prompt (6,283 words): `5ba78f2e39ead68579d682e3681d5ab9d2a16727000eff92f8f7c25e30059ffa`.
- Shared normalized body: `bd4588f41202f0168fdd38007c82ada311db937cbeb007341b881c586f6e14f1`.
- Workflow: `c450d7e8915cdcd0ad1c10d87c2a1b6ccc9e0c13af3531ab1ca0ade00bc11718`.

Release and independent readback evidence: `voice-ai-voicemail-repair-20261118/paired-r22/`
and `independent-final-verification.json` under the original task artifact root.
The reconciled r21 final checkpoint is 56 genuine current-phone calls (Flash31/v4 25),
including all 32 previously held candidates freshly verified against final receipts and
current phone/row/attempt, metrics, duplicate and local-window evidence. Two unaccepted
zero-duration failures and Sandra's corrected old-number call are excluded. Earlier
cohorts remain separate; these counts are not true-live or conversion counts.
Shannon row6975 stays R/do-not-call and Deidre row6954 remains exhausted; no redial,
message, historical-row rewrite or test call was authorized or performed. Configuration
and synthetic tests do not prove future organic delivery, silence or acoustic behavior.

## Approved Revision 21: Matched Screening Recovery And Recording Safeguards

Yoni approved the November 16 findings and separately approved the monitor pin update.
The paired publisher changed exactly three reviewed prompt leaves: root business policy,
embedded opening business policy plus its explicit screening-priority sentence, and short
listing recovery policy. Fresh r20 readback showed its root at r20 while its embedded prefix
still exactly matched r19; r21 repairs that exact pinned predecessor pair. A matching spoken
target name with nonverbal cues gets only the listing question after screening; an unnamed or
differently named new listener gets short identity plus listing. The full opener is not used
after screening. Preserve confirmed listing state and pending questions. Recordings, silence
commentary and unaddressed broadcasts do not establish human contact or contact consent.

- Cohort: `maya_uniform_lead_conversion_20261116_r21`.
- Boundary: `2026-11-17T02:03:30.687Z`.
- Policy: `maya-uniform-lead-conversion-20261116-r21`.
- Flash: `agtvrsn_9701m7kkxce6ee3te35kr712cz05`.
- v4: `agtvrsn_6901m7kkxe7mfmkbhybrfevv811s`.
- Root prompt (6,283 words, strictly below 6,300): `abe58dfc16e20b8d8a9405e676fce0d815e66b85f463af8957047121f9fb069b`.
- Shared normalized body: `eab65fcdab81eb4c43e9c03c092b0d4dbf4ab671955efc348883f506200cf29f`.
- Workflow: `f809401518b974f1c14c58eb620f3574d9e0cdf90e0a6a32f83faf7acef2c7b8`.

Exact plan/readback: `voice-approved-repairs-20261116/paired-r21/` under the original
voice task artifact root. Voices, models, tools, routing, edges, consent/ending gates,
waiting audio, platform/phone/WhatsApp/procedures, 50/50 allocation, dispatch and local
windows are unchanged. The shared backend also recognizes plural list-removal opt-outs,
preserves explicit callback timing after hesitation, and does not promote recorded silence
commentary or a sustained unaddressed financial broadcast to live contact. The original
callback email template and durable no-resend claims are unchanged. No call or message was
placed. Synthetic tests and exact readback are not organic adherence or acoustic proof.

Preserve r20's fresh November 16 checkpoint of 56 genuine calls (Flash28/v4 28), with two
unaccepted zero-duration failures excluded, separately. Caller-consented callback capture,
Yoni's owner-confirmed completed callback and interest, and provider-completed transfers
remain separate outcomes. No historical calls are admitted to r21.

## Approved Backend-Only Opening Measurement Repair, November 17

Yoni approved correcting the shared metrics detector after exact r21 final transcripts
for rows 6929, 6930 and 6905 showed answered listing questions while their metrics
reported `openingQuestionDelivered=false` and `hangupBeforeOpeningQuestion=true`.
The old service-first policy allowlist stopped at r14. The detector now recognizes the
uniform policy family without enumerating revisions, while still requiring the actual
complete assistant question in the live portion of the transcript. Interrupted questions,
recordings, screening speech and declared policy labels alone do not prove delivery.
The listing question remains distinct from the service explanation and needs question.

New logs add `openingMeasurementRevision: listing-opening-evidence-v1`; the handoff
schema and all consent, provider-identity and exact cohort-admission rules are unchanged.
Older r15-r21 opening/reason flags require final-transcript remeasurement before funnel
comparison. This release does not automatically rewrite historical Sheet artifacts.
Regression tests cover all published policy revisions, the current policy, a future
revision, the three incident transcripts, interrupted delivery and recorded/screened
speech. Wording recognition for an unknown version does not admit it to the comparison.

This is backend measurement only: r21's boundary, exact paired provider versions, hashes,
native 50/50 allocation, prompts, workflows, tools, audio, safeguards, local windows,
monitor schedule and notification settings are unchanged. Read-only receipt replay is
not a new call, acoustic proof, callback completion or transfer evidence.

## Approved Validator-Only Response Defaults, November 18

The exact r21 versions gained only two new neutral response shapes relative to their
pinned hashes. Removing these exact shapes on offline copies restored the original
r21 shared/workflow hashes and original protected-platform hash on both arms:

- An own direct `workflow.analysis_settings` non-array object with exactly the own
  keys `enabled=true`, `strict=false` and `ignore={}` (an empty non-array object).
- An own root `platform_settings.bi_reports` non-array object with exactly the own
  key `enabled=null`.

Yoni approved repairing the readback failure. Only these exact shapes are removed by
the GET-only normalizers. Absent fields stay absent; additional keys, nonempty ignore
objects, arrays, configured values, wrong types and nested/unrelated fields remain
visible and fail. Root prompt caching, node parent-frame/interruptions fields and
workflow frames were already present in the pinned r21 hashes and are NOT normalized.
The canonical verifier still performs exactly three GETs plus the separate shared-audio
GET. No provider setting, actual LLM behavior or r21 boundary changes with reconciliation.

The separately approved prospective AI-status and attempt-two recording repair uses a
guarded four-leaf paired release: root policy, embedded opening policy/listening suffix,
and both existing silent-recording entry conditions. The live contact/ending guards,
all edge orders, silent exit node, tools, voice/model/audio and protected settings stay
unchanged. A new cohort is declared only after both final provider readbacks.

## Approved Revision 20: Expected Target Pickup After Screening

Yoni approved the Lorna screening repair. When the expected target explicitly identifies
themself after an automated screener or hold, Maya asks only whether the property is their
listing. She does not repeat her name, company, screener response, or full introduction.
Unnamed and differently named new listeners retain the short identity-and-listing check.
The prompt-only paired release preserved workflow, tools, audio, models, platform settings,
phone bindings, WhatsApp settings, procedures, and the exact 50/50 allocation.

- Cohort: `maya_uniform_lead_conversion_20261113_r20`.
- Boundary: `2026-11-13T14:16:09.687Z`.
- Policy: `maya-uniform-lead-conversion-20261113-r20`.
- Flash: `agtvrsn_3801m7am801ne4qrqjbq6ceycgaz`.
- v4: `agtvrsn_4501m7am82greh08e9t1ztdjfk37`.
- Root prompt: `d09194078aa2a49ec6ab2e201b8725566c687a3bf83c08513406d67586e3bc30`.
- Shared normalized body: `bc2e1de7b133c0a91458c30a3b019aa8c53c9b8367c4e608a17cd4cb515b8fdb`.
- Workflow: `e41831433ac22e4c0fbcb4fb8d8cc03dd8723abb9f44526d3040f28bca8a74f3`.

Provider receipt: Render one-off job `job-dbrhmudg1s2s738hke60`. No calls were placed;
audio behavior was not re-auditioned because the release changed prompt text only.

## Approved r20 Validator-Only Workflow Version Default, November 16

Both exact r20 provider GET responses gained an own numeric `workflow.version: 1` without a
branch, version, prompt, workflow, allocation, or protected-setting release. Yoni approved
reconciling only that direct GET-response schema marker. The workflow normalizer deep-clones
the response and removes `version` only when the direct workflow is a non-array object, the
property is own, and its value is strictly numeric `1`. Absence stays absent. String `"1"`,
other numbers, null, booleans, arrays, objects, nested versions, edge versions, malformed
workflows, and every unrelated field remain visible and fail the pinned digest.

The executable verifier remains read-only and still performs exactly three provider GETs.
It requires the exact r20 agent, branches, versions, TTS models, canonical shared/workflow
hashes, protected settings, direct normalized-body equality, and complete native 50/50 split.
The separate waiting-audio GET remains independently pinned. This reconciliation makes no
provider write, call, prompt or voice change, cohort reset, or historical sample admission.
Earlier cohorts remain separate, and r20 retains its original boundary and review gates.

## Approved Revision 19: Confirmed State And Missing Handoff

Yoni approved the Janese, Tami and Glenn repairs and a monitor-only pin update. The paired
publisher changed exactly five leaves: root policy, embedded opening policy, short-listing
recovery policy, and the two entry conditions into short-listing recovery. After confirmed
listing ownership, a presence check resumes only the pending question, never identity.
The opening prefix now also carries the already-approved r18 contextual decline rule.
Complete the one live-now offer before consent; execute the availability tool rather than
substituting a spoken hold/connect promise. Recordings cannot authorize contact requests.
Backend-only safeguards capture a missing-tool opportunity as owner review, not callback
consent or a completed handoff, with a durable one-alert claim and uncertain-send holds.
Terminal voicemail review/rerecord menus and their canned completion stay recordings;
later substantive live speech still supersedes them. Historical corrections require fresh
identity, both exact receipts, protected-state guards and durable owning-field readback.

- Cohort: `maya_uniform_lead_conversion_20261111_r19`.
- Boundary: `2026-11-11T13:59:15.603Z`.
- Policy: `maya-uniform-lead-conversion-20261111-r19`.
- Flash: `agtvrsn_9001m75efm0vf0m8d9w2rwrr0jmj`.
- v4: `agtvrsn_8701m75efpr0eyyt42e4pfqka5xf`.
- Root prompt (6,277 words, strictly below 6,300): `1504f87b2f36ee90e7864c88b815650c3c724fff657c035c5763700fdcdf189a`.
- Shared normalized body: `645ee1f7c386d5a85e325bdf465536b933840ceebaee5ce22c9f03acf610e617`.
- Workflow: `07197f78c7c423b31bfcaebcc6139fa35c10f424bd5e1104e4d9ec814058bde3`.

Exact plan and final two-arm readback: `voice-three-call-repair-20261111/paired-r19/`
under the original voice task artifact root. Voices, TTS models, gpt-4.1, turn_v3, tools,
audio, phone/platform/WhatsApp/procedure fields, 50/50 allocation, windows and dispatch
controls remain unchanged. No calls were placed. Audio-assisted historical review is not
human audition or proof of future organic behavior. Preserve the r18 checkpoint of 148
genuine calls (Flash70/v4 78) separately; it is not a true-live or conversion count.

## Approved Revision 18: Contextual Decline Closeout

Yoni approved treating a listing confirmation paired with a clear decline, such as
"It is, but I'm good. Thank you," as confirmed target plus terminal service refusal.
Maya now says only "Understood. Thanks for letting me know." She does not promise to
take care of anything, re-pitch, or ask for Yoni, callback or transfer. The paired
prompt-only publisher preserved every non-prompt setting, the r17 no-voicemail workflow,
native 50/50 allocation, voices, tools, models and turn behavior. No test call was placed.

- Cohort: `maya_uniform_lead_conversion_20261105_r18`.
- Boundary: `2026-11-06T02:27:58.993Z`.
- Policy: `maya-uniform-lead-conversion-20261105-r18`.
- Flash: `agtvrsn_6701m6qay8vje668rjwm2n0zv6rw`.
- v4: `agtvrsn_1901m6qayb4gemes8s9gsppz4d7w`.
- Root prompt: `ddcaab684d7f2a4c62621318d0772fd093e49462ad877a39fbe0ac371d10ad58`.
- Shared normalized body: `f5c5efd3416f238a386f0e775af6580cd88a70252c66bd261eb7383ae017443e`.
- Workflow: `505039bfc7d39c957e1a8bc99a0415b0b7c527ff4c7f3e93fbf23323acb8637d`.

The provider receipt is in `elevenlabs-r18-prompt-release/` under the approval task.
Backend transcript classification independently maps the same evidence to
`answered_not_interested`; terminal IVR operator menus map to `agent_not_available`.
Configuration readback and synthetic tests are not organic audio proof.

## Approved Revision 17: Recorded No-Voicemail Instructions

Yoni approved fixing Jana row 6609's recorded no-voicemail handling without calling her again,
and separately approved the monitor pin update. A completed, clearly prerecorded greeting
explicitly prohibiting voicemail or requesting text INSTEAD OF voicemail routes silently to
the dedicated recording-only end node before speech or voicemail_detection. A faster-text
suggestion alongside an invitation to leave a message is not a prohibition. No recording creates
live opt-out, callback, information, SMS consent or handoff authority. A later actual live
interruption, question, consent, opt-out or takeover retains the existing live guarded paths.

The paired publisher changed exactly seven reviewed surfaces: root business policy, its embedded
opening prefix, one dedicated end node, two recording-only edges, and the corresponding two edge
orders. Existing contact/ending guards stay first, every other edge/order/tool/audio/voice/model
setting is protected, and both arms retain native 50/50. The unchanged voicemail message and all
non-voicemail business sections are protected. The root prompt is 6,299 words, still strictly
below the unchanged 6,300-word guard. No lead, paid test or synthetic phone call was placed.

- Cohort: `maya_uniform_lead_conversion_20261105_r17`.
- Boundary after final two-arm readback: `2026-11-06T01:57:48.117Z`.
- Policy: `maya-uniform-lead-conversion-20261105-r17`.
- Flash: `agtvrsn_7601m6q96zm5e1astf8q4314k3wt`.
- v4: `agtvrsn_1701m6q972srexdrxgcf1meegsmr`.
- Root prompt: `6bddb3c43b64d8763a0d37402b5ed455171ddbe5985343e41688d0efa7bca530`.
- Shared normalized body: `f424ed3d2e25e241e98ae76b8150b3f0b8cd0e424efba937f903f27305b93f35`.
- Workflow: `505039bfc7d39c957e1a8bc99a0415b0b7c527ff4c7f3e93fbf23323acb8637d`.

The shared backend recognizes this recording without crediting human contact or fabricating
delivery. Later live callbacks/opt-outs still supersede it; any voicemail actually delivered
remains delivery history even when it violated the preference. Jana's existing K=N, both real
attempts and cleared cadence are retained without a Sheet write or redial. R16's verified
66 genuine calls (Flash29/v4 37) remain a separate historical checkpoint, not true-live counts.
The inherited narrow validator-only response-default recipes remain unchanged.

Exact plan, seven-surface diff and final paired receipt are in
`voice-no-voicemail-repair-20261105/paired-release/` under the original voice task's artifact root.
Configuration/readback and synthetic tests are not organic no-message or acoustic proof.

## Approved Validator-Only Response Defaults, November 5

Both exact r16 GET responses gained `conversation_config.avatar: null` and the disabled
override-permission flag
`platform_settings.overrides.conversation_config_override.agent.prompt.reasoning_effort: false`.
Yoni approved reconciling only these exact response shapes and reverifying the 36 held calls.
Offline removal alone reproduced the original shared and protected-platform hashes on both arms.
This does not authorize changing any provider setting, actual LLM reasoning effort, or cohort.

The shared-body normalizer removes only an OWN `avatar` strictly equal to null from the
non-array root conversation_config object. Missing stays missing; configured avatars of any
other type, nested avatar fields and all other fields remain visible to the pinned digest.
The protected-platform normalizer deep-clones its input and traverses only OWN, non-array
object containers at overrides/conversation_config_override/agent/prompt. It removes only
an OWN reasoning_effort strictly equal to boolean false at that exact permission path.
Absent stays absent; true, null, numeric/string values, configured objects/arrays, malformed
containers, unrelated permissions and actual conversation_config.agent.prompt.reasoning_effort
are preserved. Every other protected platform/phone/WhatsApp/procedure field stays checked.

The executable verifier still performs exactly three GETs, with the shared-audio check one
separate GET. Input responses are not mutated. The unchanged r16 exact versions, root prompt,
shared/workflow hashes, native 50/50 split and original November 4 boundary remain authoritative.
No publisher, provider write, call, schedule/notification change or sample reset accompanies
this reconciliation. Earlier cohorts are never pooled. Receipt-level current-phone/attempt
verification remains required before admitting held calls; this is not a TTS winner review.

Evidence: `voice-r16-validator-reconciliation-20261105/` under the original voice task's
artifact root, alongside `voice-r16-review-20261105-evening/drift-diagnosis.json`.

## Approved Revision 16: Automated Message-Taker Closeout

Yoni approved the narrow Harrison-class fix for staged automated receptionists that offer to
take a message and callback number, restate it for confirmation, then confirm delivery and give
a farewell. Maya now supplies the message and return number once, says one brief goodbye after
the first completed farewell, and uses the authenticated guarded-ending path. The backend
classifies this completed staged flow as automated screening / agent unavailable, suppresses a
cold retry, and does not credit human gatekeeper contact. A live office admin asking an unscripted
property or service question remains a human gatekeeper; ordinary voicemail, hold and incomplete
screening do not use this exception.

The paired publisher changed exactly seven reviewed provider leaves: the embedded opening-listener
policy string and the six existing guarded-ending entry conditions. The root business prompt,
tools, voices, models, audio, transfer/callback consent, platform/phone/WhatsApp/procedure fields
and native 50/50 allocation are unchanged. Both final arms were independently read back and are
directly identical after removing only the TTS model. No real, metered or lead call was placed.

- Cohort: `maya_uniform_lead_conversion_20261104_r16`.
- Boundary: `2026-11-04T14:14:26.071Z`.
- Policy: `maya-uniform-lead-conversion-20261104-r16`.
- Flash: `agtvrsn_7101m6kejb9xf0xbye478mxq0ddp`.
- v4: `agtvrsn_0201m6kejettftj8rr5mprm8grg8`.
- Unchanged root prompt: `6af0fb3748e0ecf26070168d806551e1f99f83ae1ed7ec2cd4d7569a85b33344`.
- Shared normalized body: `0f92c5bc2095d56503e22bb94043d334fde64d9d7bcb84235c323ac8a8ddff4a`.
- Workflow: `f8861d6cbe3c95a51f05b8980b31c588788c88945847f5e02ffa720eedef4849`.

Release evidence is `work/voice-r16-provider/uniform-plan.json` and `uniform-receipt.json` in
the November 4 Lead Intelligence task. Synthetic tests and configuration readback prove the
guarded release shape, not organic adherence or conversion. R15 and all earlier samples remain
historical and separate.

## Shared Backend Ending And Gatekeeper Repair, November 3

Yoni approved fixing Harrison row6587's repeated goodbyes and row6549's office-responder
classification, without calling Harrison again. The detailed nested provider trace supersedes
the earlier top-level-tool-only diagnosis: reset and validation DID run, but the validator
returned pending_question_or_correction for the neutral office courtesy "Someone from ...
will get back to you if needed." Maya returned to the conversation and repeated closing speech.

The validator now disregards only that exact neutral conditional shape, and the closing
courtesy "If you need anything else, just call back" before a genuine farewell. An actual
goodbye/take-care closing remains required. Conditional callback requests, pending questions,
holds, revocations, quoted speech and recordings still deny ending. The authenticated
history, reset/validate chain and strict typed permission routing are unchanged. A stateless
decision replay of an already completed call cannot dial or hang up a phone.

Weak voicemail inference now uses actual caller speech rather than an assistant's own offer
to leave a message or a summary of that offer. Real mailbox/tool/menu evidence retains priority.
A brokerage pickup with punctuation or a transcribed stutter before "how can I help you"
can establish an office responder, not target-agent identity. Genuine callback, information,
opt-out, takeover and later live-agent evidence retain their existing priority.

The guarded verified_historical_gatekeeper reconciliation requires a formerly voicemail_reached
first attempt, existing exhausted K=N/cleared cold cadence, both genuine exact current-phone
receipts, fresh state hash and no protected or later conflicting preference. It changes ONLY
AH and AP with an audit; J, K, the second-call outcome, all real sent fields, preferences and
scheduling remain unchanged. No raw Sheet override or first/third call is authorized. Harrison's
K=N and exhausted cadence remain untouched; do not call him again.

This is a shared backend repair, not a provider/TTS release: all r15 prompts, opening/recovery
workflow, tools, audio, exact versions/hashes, native 50/50 split and original boundary above
remain unchanged. Record the backend deployment cutover separately in analysis; never attribute
this ending/classification change to TTS or reset the r15 sample. No publisher is invoked.

## Approved Revision 15: Prompt-Length Repair

The canonical business prompt is condensed from 6,539 to 6,286 whitespace-delimited words.
The strict less-than-6,300 guard is unchanged. Approved spoken answers, terminal decline,
recorded mailbox, consent, opt-out, callback, transfer, receipt and identity rules remain.
Redundant explanations are shortened; the root and opening-listener business copy are
published together. The opening suffix and every other protected setting are unchanged.
All 737 tests and the production build pass, including the previously failing length check.

- Cohort: `maya_uniform_lead_conversion_20261103_r15`.
- Boundary: `2026-11-03T13:26:42.725Z`, after final paired readback.
- Flash: `agtvrsn_7101m6gse6zefeqsa481y18yxjr4`.
- v4: `agtvrsn_9101m6gsebm7fzk85t478vmj1kzc`.
- Prompt: `6af0fb3748e0ecf26070168d806551e1f99f83ae1ed7ec2cd4d7569a85b33344`.
- Shared body: `e95c9034e9e7fd1a1e3cea4a681dc6c4e9f6692f5ccfc00ed00a1da37bc45f76`.
- Workflow: `a3d103de3083a9446599502bfda86311bd4bc7a4203180b7f2bf8380df5625ba`.

Both models retain native 50/50 traffic and all r14 operational controls. Earlier cohorts
remain historical; no real or metered test call was started. Model adherence and conversion
still require organic evidence. Evidence is `work/prompt-length-paired/comparison-receipt.json`
in the originating Lead Intelligence task. Publisher profile name `shared-business-prompt-r14`
identifies the guarded operation, not the resulting comparison cohort.

## Approved Revision 14: Effective Decline And Mailbox Policy

Yoni approved fixing Shanti's explicit negative needs-answer repitch and Carolyn's recorded
first-person callback greeting being treated as live future-contact intent. A clear "No, I've
already got it handled" is terminal service refusal, not permission for the self-handler pitch.
Recorded "Sorry I missed your call. I will call you back" wording creates no live preference.
Wait through an ambiguous greeting; a mailbox review/rerecord/send menu confirms voicemail.
Use the existing attempt-specific voicemail path, preserving later genuine live questions,
callbacks, opt-outs, takeover, and the second-attempt no-second-message rule.

The effective opening listener contained an older embedded business-policy copy. The guarded
`--repair-shared-business-prompt` paired publisher updates the root policy and that embedded
prefix together. It retains the exact opening-handoff/listener suffix and verifies hashes of
every other workflow field, edge, tool, transfer consent/audio setting, platform/phone/WhatsApp/
procedure field and the complete 50/50 allocation. It does not run the full workflow unifier.
The new boundary follows final paired readback, not the first sequential provider write.

- Cohort: `maya_uniform_lead_conversion_20261102_r14`.
- Boundary: `2026-11-03T02:27:07.813Z`.
- Policy: `maya-uniform-lead-conversion-20261102-r14`.
- Flash version: `agtvrsn_8401m6fkph5seyfrr5jbkkk6daq0` on the unchanged control branch.
- v4 version: `agtvrsn_8501m6fkpkemfrp8q394ewj6atks` on the unchanged test branch.
- Prompt: `6239974a473a3eb259521a561a122fc3e3067f62acd0d334c40d080e7ad992b6`.
- Shared normalized body: `c7178a98505262e4d1f236973f2a6bcda4acf2176f4cba64d603f825764a8874`.
- Normalized workflow: `62b89280ef2968ef5c5b20830c9b7521900a0800ed526d8c1348c25abf8fcaf0`.

Maya/Eryn, gpt-4.1, turn_v3, both TTS models, waiting audio, owner controls, four slots/two
parallel starts, 60-second polling/headroom, listing-local weekday windows, protected preferences,
same-phone identity, two-attempt cap and duplicate guards are unchanged. Shanti's correct K=R
and Carolyn's existing November 3 09:15 Pacific retry were not edited. No outreach or paid test
call was placed. Configuration/readback and synthetic tests are not proof of subsequent organic
behavior or a completed handoff. Winner gates remain 100 genuine calls and 15 verified true-live
conversations per arm; at 200 without that live sample report the sample limitation.

Evidence: `voice-reroutes-decline-voicemail-repair-20261102/paired-publisher/comparison-receipt.json`
in the originating task's artifact directory.

## Validator-Only Empty Edge Defaults, November 2

Both pinned r13 GET responses gained 38 direct `workflow.edges.<edge-id>.reroutes: []` fields.
Yoni approved removing ONLY that own empty-array property on non-array direct edge objects
within a non-array workflow/edges object. Absence stays absent. Nonempty arrays, null, strings,
numbers, booleans, objects, nested/unrelated reroutes and malformed/missing containers remain
visible. The canonical shared-body AND workflow digests use this same narrow normalizer; the
publisher imports it. Other new fields, native transfer phone numbers and operational settings
remain protected. The executable validator still makes exactly three GETs, with separate shared
audio verification requiring one additional GET; neither invokes a publisher.

This reconciliation independently reproduced original r13 shared/workflow digests on BOTH exact
versions before publishing r14. It did not reset r13, mutate provider configuration or establish
a new release. R14 above is a separately approved behavior release, not a normalization reset.

## Historical Revisions 12 And 13

R12's approved coverage/refusal/recorded-intent repair and r13's AI-question clarification are
historical, separately approved prompt releases. R13 was independently paired-readback verified
at `2026-10-30T16:10:53.784Z`: Flash `agtvrsn_5501m66s8047f78sqdq3ygth562e`, v4
`agtvrsn_8701m66s83hcerj9hs04tds0ca8s`; prompt
`cb02c3f101dedd98f05547624adc0296f2dcf26f8107a04d22ab566929c06345`, shared
`3864eeeea76eb9474670e700af5f01cbc71bec77fd1f36eb02aed25fab95877d`, workflow
`d6751b5e90009abc495aa96c5901fe29a49b37a6bddc2795e9231fda15851851`.
The previously reported stale r11 header was documentation lag, not an outage or unexplained
provider drift. Backend-only b2c67c21 and 3dd8761c did not reset r13.

Keep r11 final 14 (Flash 7/v4 7), r12 final 12 (6/6), and the November 2 receipt-verified r13
checkpoint of 48 (24/24; four unaccepted zero-duration failures excluded) separate. These are
genuine-call counts, not true-live sample counts or conversion wins. Preserve r3 final 66 (40/26)
and r4 final 25 (12/13), and all other earlier/unequal intervals separately. Never pool any of
them toward r14's gates. Provider receipt identity, not declared policy or current settings,
controls admission. The isolated owner audio-test agent remains excluded.

## Approved Revision 11: Transfer Waiting Audio

Yoni approved hold music and connection-stage audio testing without calling Nestor again. The
paired publisher's reviewed `holdAudio` profile sets `elevator1` / `always` on the three existing
native conference tools. It replaces only the old availability-tool bindings with one verified
shared clone, `tool_4101m64g0xqteevsgfwtpgxv4he6`. The original tool and all historical branch
versions remain unchanged. The clone retains its authenticated request, URL, schema, assignments,
descriptions and execution mode; only waiting sound/behavior, interruption settings and timeout
change. It allows interruptions so caller questions, cancellation, callback/email preferences,
opt-outs and takeover still outrank an old accepted result. Its 60-second webhook timeout covers
the existing 35-second owner-approval wait instead of expiring at the old 20-second limit.

No global business prompt, transfer destination, connection/consent conditions, terminal guard,
callback/info tool, voice, LLM, turn model, phone binding, platform/WhatsApp/procedure setting,
traffic split, cold window, headroom or duplicate/two-attempt rule changed.

- Cohort: `maya_uniform_lead_conversion_20261029_r11`.
- Boundary: `2026-10-29T18:51:46.460Z`, after exact two-arm and shared-tool readback.
- Flash: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_0901m64g1vjxfrqabsamjpzph4wk`.
- v4: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_5301m64g1z3kf1ssnxk5rwncswga`.
- Unchanged global prompt: `30b58348880ee991fc801601022c94a83f2c9751c90f94de0b20139afed7dcd9`.
- Shared normalized body: `aac44538ffbdd2353425a3aaaaf954f4bb8b6348bda99106ccc96489fc92e025`.
- Workflow: `302126b2cc13ddd3f7f1252b0b3773a365f28af8b591029495ab7a1afc149363`.
- Availability clone config: `6eb7797a911ea9dc3b2feb834932fa63f38f7121858f22476eb54a245f7fae63`.
- Unchanged historical availability tool: `tool_8801kptzeqqwen0tmr29ykzddem0`, config `5d3e8e93f147db8c03990b92e1a19e3ecfc36f00c7262dcbfca86ac23ea808f2`.

The canonical comparison verifier still performs exactly three GETs. The separately exported
`verifyLiveTransferAudio` performs one additional GET to verify the shared webhook resource and
its full digest without exposing authentication. Neither verifier places calls. A valid native
sound setting and synthetic tests are not acoustic proof of audio during SIP ringing, its cutover
on connection, or two-way speech. The earlier assertion that 404-300-9526 forwards to the
owner transfer handset was unverified; the return-call source only routes the public bot number
to that office number. Yoni supplied 404-300-9526 as the independently answerable test endpoint.
Do not call a lead, replay Nestor's request, create a same-phone loop, or report that test completed
from configuration alone. Preserve r10 and earlier samples separately, with unchanged review gates.

On October 29, the isolated owner-only test `conv_1501m64h0fbbe858pxaabzk8x1cq`
called 404-300-9526 and connected to the configured owner destination after explicit test consent.
Its final receipt reports `transfer_to_number_sip_success`; Yoni separately confirmed hearing
music and the two phones connecting. The isolated agent retained the live native conference/audio
settings but had no CRM tools or row identity. This verifies the native connection stage only,
not the production private approval webhook or a completed lead handoff. No cohort reset follows.

Evidence: `voice-hold-audio-repair-20261029/` in the originating task's artifact directory.

## Shared Backend Listing And Decline Safeguards, October 29

The owner approved restoring rows 6497/6495 from their stable-ID intake records and
reconciling row 6480's explicit refusal after an identity clarification. The backend now
rejects internal verification prose, URLs, email addresses and multiline data in listing
address inputs before queue selection, start-call processing and provider payload creation.
It never extracts an apparent address from a verification note or changes consent, cadence
or phone ownership to release a hold. Read-only in-window queue evaluation exposes the
listing-address review reason. Real source correction is still required.

A concise identity clarification does not consume the pending service question. A clear
"No, I'm okay" refusal in that bounded context, or directly answering the help question,
is a decline rather than a generic hangup. Different questions, affirmative agreement,
callbacks, deferred contact and opt-outs retain their existing priority. This shared
backend repair changes no provider prompt, TTS configuration, r11 version/hash, boundary,
split allocation or local calling window. All real call and preference history is retained.

## Approved Revision 10: Accepted Transfer Connection

Yoni approved fixing and deploying the failed transfer workflow after Nestor row 6478's call
`conv_4401m6473a9teb18qm7jmarvvtbs`. The owner availability call received press 1, then its
separate approval leg ended normally. The provider never connected the agent: every turn remained
in `opening_listener`, where `transfer_to_number` was disabled. A spoken hold announcement was
followed by a 45-second silence termination, not a successful transfer.

The reviewed `--repair-accepted-transfer` profile of `syncElevenLabsComparisonPrompts.mjs`
adds the same single-destination conference tool and consent-preserving connection instructions
to `opening_listener`, `main_conversation` and `patch_transfer` on both arms. It changes only
those tool leaves and appends a bounded transfer policy; all prior node instructions, terminal
guards, workflow edges, global business prompt, voice, LLM, turn model, tool IDs, phone bindings,
platform/WhatsApp/procedures and traffic allocation remain unchanged. The accepted backend result
explicitly returns control for one real phone action, not another yes or a spoken-only promise.
Pending/declined/failed approval, revocation, unanswered questions, changed callback/email preferences,
opt-outs and takeover remain blockers. A failed connection cannot cause another transfer or an
automatic callback. Callback capture still requires explicit current caller consent.

This preserves the existing two-leg telephony design: the availability call ends after acceptance,
and the actual connecting call rings the owner next. The private approval announcement now explains
that behavior. It is not a bridge into the already-ended approval leg. SIP conference transfers
do not support the provider's native Twilio-only warm-transfer announcement.

The first Flash write was not repeated after its readback added the provider's deprecated
`phone_number` copy of the same destination in each transfer rule. Exact offline comparison showed
only those three added copies; the builder now supplies each explicitly. A fresh reviewed plan
recognized Flash as already matching and updated only v4. No normalization exception was added.
The final complete two-arm readback and exact 50/50 allocation establish:

- Cohort: `maya_uniform_lead_conversion_20261029_r10`.
- Start: `2026-10-29T18:32:40.654Z`.
- Flash branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, final version `agtvrsn_7001m64ex5v3fvx8794e269sj033`.
- v4 branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, final version `agtvrsn_1201m64eyzthfc0r8kdcednrjpw4`.
- Unchanged global prompt SHA-256: `30b58348880ee991fc801601022c94a83f2c9751c90f94de0b20139afed7dcd9`.
- Shared normalized body SHA-256: `3fefda272c1a50aea0ed55b7aa7f4fdfd4a6ad0dd95e464eeb6d43144a2f9c40`.
- Workflow SHA-256: `ae244801611fb131092db3a8903b7b752b7394b563feef556b876e5361eeed33`.

All r9 and earlier calls remain separate. The original minimum 15 verified true-live conversations
per arm and 100/200 genuine-call review gates remain. This is an approved common workflow release,
not a TTS change or validator-only sample reset. No call, SMS, email, CRM rewrite, queue replay or
metered test was placed during this repair, and Nestor must not be redialed to test it. Provider
configuration and synthetic transport tests do not prove a completed real handoff; the next organic
caller-consented provider transfer and owner completion are still the live audio/connection proof.

Evidence: `voice-accepted-transfer-repair-20261029/` in the originating task's artifact directory.

## Approved Revision 9

Yoni approved the October 28 Lead Intelligence fixes. The shared prompt now treats "I already have a team" as terminal existing coverage: acknowledge once, record the service refusal, and close without another pitch, callback or transfer offer. The backend release separately gives final live target and gatekeeper turns precedence over earlier screening while retaining repeated menus and canned playback as automation.

The guarded prompt-only publisher reread both exact r8 versions, prompt hashes and 50/50 allocation, then changed only `conversation_config.agent.prompt.prompt`. It preserved and reread workflow, phone bindings, platform settings and every other provider setting. No real call or metered session was started.

- Cohort: `maya_uniform_lead_conversion_20261028_r9`.
- Start: `2026-10-29T01:11:30.360Z`, after final two-arm provider readback.
- Control: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_7201m62kcfnwf28tzhjppg5seej9`, Flash v2.
- Test: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_0301m62kcj00fn98azqm64hmer07`, v4 Turbo.
- Canonical prompt hash: `30b58348880ee991fc801601022c94a83f2c9751c90f94de0b20139afed7dcd9`.
- Shared normalized configuration hash: `916f2084eee9e63a91cf0e3940811d8fc0c09fe3ec7f8008a8925631d46de7ff`.
- Workflow hash: `31e9628299acf53fda9153f686a003bb1a25cf1a7c00a4bd9e89bcf9d2af0a35`.

Require the exact r9 branch/version pair, a matching final receipt, a genuine non-test positive duration, and a provider start at or after the r9 boundary. The 15 verified true-live conversations per arm minimum and preferred 100-genuine-call review restart at r9; all earlier cohorts remain historical.

## Approved Revision 8

Yoni approved the October 27 Lead Intelligence fixes. The shared prompt now treats a clear no to the exact needs question, including "No, I'm doing/handling everything," as a terminal service refusal: acknowledge once, record it, and use the guarded ending without another pitch, question, callback offer, transfer offer or Yoni offer. The backend release separately improves terminal voicemail, target/gatekeeper and no-assistant-turn diagnostics.

The guarded prompt-only publisher reread both exact r7 versions, prompt hashes and 50/50 allocation, then changed only `conversation_config.agent.prompt.prompt`. It preserved and reread workflow, phone bindings, platform settings and every other provider setting. No real call or metered session was started.

- Cohort: `maya_uniform_lead_conversion_20261027_r8`.
- Start: `2026-10-28T01:14:41.028Z`, after final two-arm provider readback.
- Control: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_1101m6015jj3e7r8xem6crdzbv08`, Flash v2.
- Test: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_8601m6015mjxf1f8m8gqqygf3n33`, v4 Turbo.
- Canonical prompt hash: `b4e68945fcec6952784d195235d80098502016dc523855d7292854142088038e`.
- Shared normalized configuration hash: `698e298abf335fc7a596a54f11634796c8fd5cf037ea934aefcd1ed495ab1a48`.
- Workflow hash: `31e9628299acf53fda9153f686a003bb1a25cf1a7c00a4bd9e89bcf9d2af0a35`.

Require the exact r8 branch/version pair, a matching final receipt, a genuine non-test positive duration, and a provider start at or after the r8 boundary. The 15 verified true-live conversations per arm minimum and preferred 100-genuine-call review restart at r8; all earlier cohorts remain historical.

## October 28 Validator Response Reconciliation (No Provider Release)

October 28 failed-initiation receipt repair: exact terminal zero-duration failures with explicit null
acceptance and no audio or transcript can persist their technical outcome, including invalid-number
and blocked-destination results. Phone, row, attempt, provider identity, start-time and fresh owning
state checks remain mandatory. Protected callback/opt-out/takeover state is receipt-only, not permission
to reschedule or overwrite K. Invalid destinations require contact review and no cold retry; they do
not create an unanswered-call N, a genuine call or a new TTS cohort. No provider setting is changed.

Yoni approved reconciling the provider's identical new `conversation_config.asr.keyterm_libraries: []`
response field on both exact r8 versions. Removing only that empty array offline reproduces the original
r8 shared hash `698e298abf335fc7a596a54f11634796c8fd5cf037ea934aefcd1ed495ab1a48` from the observed
`4b0aa3702e4b4ab425f6656736576c0c2d98f514bb360946d9e0805d10e153d8` body. The canonical normalizer now
removes only an own empty-array `keyterm_libraries` property from a non-array ASR object. Absent fields
stay absent; nonempty arrays, null, booleans, numbers, strings, objects, malformed/missing containers and
every other ASR field remain visible. Both arms must still directly match and pass the original pinned
versions, prompt/workflow/shared hashes, protected settings and complete 50/50 allocation. No provider
publisher, prompt change, schedule change or new r8 boundary accompanies this validator repair.

The same approved backend release recognizes truncated repetitions of an established office phone menu
as IVR rather than inventing a live pickup. Later substantive live responses and contact preferences
remain authoritative. An owner-reviewed generic first-call N/hangup correction requires a state hash,
the exact positive-duration accepted terminal receipt, an unresolved menu with no assistant speech or
voicemail tool, unchanged current-phone identity/attempt, no second start, and no protected preference
or recorded Mailshake enrollment. Ordinary delayed results cannot reopen nonblank K.

## Approved Revision 7

Yoni approved the October 22 Lead Intelligence fixes. The shared prompt now treats an explicit statement that another negotiator, attorney, specialist or provider handles the file as terminal existing coverage rather than self-handling, closing without another value pitch, Yoni offer, callback or transfer. Backend contact evidence now accepts a contextual `It is`, `That is`, `It's mine` or `That's mine` only when it immediately answers the exact listing question; the same words after timing, needs or property-status questions do not authenticate the target.

The guarded prompt-only publisher reread both exact r6 versions, prompt hashes and 50/50 allocation, then changed only `conversation_config.agent.prompt.prompt`. It preserved and reread workflow, phone bindings, platform settings and every other provider setting. The provider had added one identical neutral `built_in_tools.identity_challenge: null` field to both immutable r6 responses; the r7 canonical baseline preserves that null field. No real call or metered session was started.

- Cohort: `maya_uniform_lead_conversion_20261023_r7`.
- Start: `2026-10-23T12:27:33.399Z`, after final two-arm provider readback.
- Control: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_5901m5mbp1pafv1skkvbhzh4cqfn`, Flash v2.
- Test: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_4301m5mbp4jgfn5ayjenb7yjjtby`, v4 Turbo.
- Canonical prompt hash: `0ef6a6f8ca9008cd8a5d21732d1df829be3808e33de2d7d9ce5534818a873629`.
- Shared normalized configuration hash: `18d8a334dbb09f6f6c196d84dac6331c0a4a45882aea4f89c591d820197f90a8`.
- Workflow hash: `31e9628299acf53fda9153f686a003bb1a25cf1a7c00a4bd9e89bcf9d2af0a35`.

Require the exact r7 branch/version pair, a matching final receipt, a genuine non-test positive duration, and a provider start at or after the r7 boundary. The 15 verified true-live conversations per arm minimum and preferred 100-genuine-call review restart at r7; all earlier cohorts remain historical.

### Approved Identity-Tool Response Reconciliation, October 23

Yoni approved a validator-only repair for `conversation_config.agent.prompt.built_in_tools.identity_challenge: null`. Investigation of the then-pinned r6 responses reproduced the original `d2fee79aa371e5fec4e7b5426f5932139f39d2ca48b21a6fbd7d8ac3f0ed6770` digest by removing ONLY that new null property from the otherwise identical bodies (before removal: `b11ec29044f9add6b0cb38bb87386f764f75f27452cc795bbbb97c2f27c25f4b`). During validation, the separately approved r7 prompt release above established its own exact two-arm boundary and null-shaped canonical baseline. This repair preserves that approved r7 release rather than reverting its prompt or replacing its hash.

For the current r8 baseline, the canonical validator reconstructs `identity_challenge: null` ONLY when `built_in_tools` is a non-array object without that own property. An explicit null remains null. Configured objects, arrays, booleans, numbers, strings, malformed or missing containers and every other new tool/default remain visible and fail the pinned digest. Both absent and explicit-null responses must reproduce the r8 `698e298abf335fc7a596a54f11634796c8fd5cf037ea934aefcd1ed495ab1a48` hash. Exact r8 versions, workflow, protected settings and 50/50 allocation remain mandatory. The future approved publisher imports this same canonical recipe; it is not invoked by ordinary reviews. Tests cover null/omitted equality, input immutability, configured/invalid/other-tool rejection and exactly three GET-only verification requests. Preserve all earlier narrow normalization rules below.

## October 23 Backend Recovery Repair (No Provider Release)

October 23 follow-on transport/classification repair: terminal failed starts no longer cause an immediate provider redial or same-window replacement. Exact matching receipt reconciliation precedes a later normal guarded queue slot; a missing receipt stays held. Structured per-request terminal resolution markers allow proven failed historical starts to stop blocking the original two-business-day overdue fallback. Network-blocked and country-whitelist failures are destination-review holds, not voicemail or genuine calls; unplaced expiry still requires fresh complete provider history. No country whitelist, spending limit, calling window, concurrency, voice, prompt, branch, version or r7 boundary is changed. A contextual "Oh, no, thank you" after a clarified help offer is a decline, not a hangup. Meaningful human engagement followed by silence/connection loss goes to contact review without a new cold retry, invented callback or transfer consent. Any approved historical correction preserves exact sent timestamps and requires current identity/attempt/preference checks and owning-cell readback.

Yoni approved repairing Denise row 6355's missing final receipt/next-slot retry and Clarissa row 5985's contextual decline. The shared backend now polls post-call outcomes for up to 61 minutes instead of stopping at 3.5 minutes, and reconstructs pending final-outcome recovery from durable sent/attempt fields after a process restart. Recovery requires an exact terminal non-test outbound provider receipt, matching agent, row, normalized phone, attempt and bounded start time; it rereads current phone/attempt, contact preferences, same-phone duplicates and inbound quiet state before a guarded direct write and owning-cell readback. Recovery never dials, runs a recursive refill, fabricates sent history, or replaces a newer disposition. Missing/initiated receipts remain held rather than authorizing a replacement call; the prior direct unconnected-call redial is removed. Only the normal queue can dispatch a later eligible attempt through unchanged suppression, capacity and listing-local window guards.

An unresolved extension menu is unavailable, not a delivered voicemail merely because it says "leave a message." A context-bound "No, that's okay" immediately answering the completed lender-help question is a decline even if the provider subsequently reports failure. It is not an opt-out, callback or transfer; qualified follow-up questions remain distinct. Retry scheduling now uses fresh guarded direct readback before any relay can overwrite a protected caller preference or existing K decision. Concurrent fallback/webhook/recovery processing is single-flight per conversation. These are common backend repairs, not a TTS effect, prompt publication, new provider version or r7 cohort reset. The exact r7 pins, hashes and boundary above remain unchanged.

## Approved Revision 6

Yoni approved the October 19 Lead Intelligence voice fixes. The shared prompt now gives the exact fee answer: $5,000, buyer-paid at closing only if the deal closes, with no fee to the agent or seller; it then waits without adding a Yoni pitch. It never tells a caller to move because of background noise. Backend review now accepts provider `agent` as the assistant role for a bare no after the help question, recognizes named office gatekeepers without confusing the expected agent, and lets a later live human override an earlier automated screen or hold artifact.

The guarded prompt-only publisher reread both pinned r5 branches, verified exact versions, prompt hashes and native 50/50 traffic, and changed only `conversation_config.agent.prompt.prompt`. It then reread both branches and verified the same workflow, phone bindings, platform settings and protected provider configuration. No real call or metered session was started.

- Cohort: `maya_uniform_lead_conversion_20261019_r6`.
- Start: `2026-10-20T01:13:01.709Z`, after the final provider uniformity readback.
- Control: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_8701m5bdwq8af46r1rpnzmb04b4g`, Flash v2.
- Test: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_6801m5bdwvh2fnkb9hfycj82vzj0`, v4 Turbo.
- Canonical prompt hash: `31c94d5c1728936a8004c7cd749ed5c8c4b563ede6d65a908146555a4228a64b`.
- Shared normalized configuration hash: `d2fee79aa371e5fec4e7b5426f5932139f39d2ca48b21a6fbd7d8ac3f0ed6770`.
- Workflow hash: `31e9628299acf53fda9153f686a003bb1a25cf1a7c00a4bd9e89bcf9d2af0a35`.

Require the exact r6 branch/version pair, a matching final receipt, a genuine non-test positive duration, and a provider start at or after the r6 boundary. The 15 verified true-live conversations per arm minimum and preferred 100-genuine-call review restart at r6; all earlier cohorts remain historical.

### Approved Disabled-Noise Response Reconciliation, October 20

Yoni approved investigating and repairing the shared hash discrepancy while preserving the comparison and calling schedule. The two pinned r6 versions now return two additional `conversation_config.turn` fields: `noisy_environment_detection: false` and `noisy_environment_message: "Uhh ... sorry, I'm picking up some noise in the background. Could you move somewhere quieter?"`. These fields were absent from the saved provider baseline. Reconstructing r6 from that baseline with the exact approved r6 prompt reproduces the original `d2fee79aa371e5fec4e7b5426f5932139f39d2ca48b21a6fbd7d8ac3f0ed6770` hash. The live normalized body differs only by this exact pair; without reconciliation its hash is `12eb75b1db88bf9601a2e65f9d5d6e5aa576a94adf80cfc46a162d1fae21f3b1` on both arms.

The read-only validator removes BOTH fields only when both are own properties, detection is strictly boolean `false`, and the message exactly equals the string above. It leaves absent fields absent and never normalizes an enabled, partial, null, numeric, string-valued or customized configuration. All other fields, branch/version pins, prompt/workflow hashes, protected configuration and 50/50 traffic checks remain binding. This disables nothing in production: detection was already false. No provider publication, voice change, prompt change or cohort reset is needed. The stored default message is not evidence it was spoken; the approved prompt continues to prohibit telling a caller to move because of noise.

The comparison publisher now imports the SAME canonical body/digest functions as the read-only validator so future approved release plans cannot use a divergent hash recipe. Ordinary reviews must still never invoke a publisher. Preserve the original r6 boundary, versions, canonical hashes, accumulated sample, calling windows and next-slot retry policy. Live proof and the exact baseline comparison are retained under `voice-hash-reconciliation-20261020/` in the task's analysis artifacts.

## October 19 Queue Capacity Repair

Yoni subsequently approved increasing capacity to avoid carrying 40 Eastern agents past the October 20 morning window. The follow-on `capacity-refill-v2` release raises the shared queue cap from two to four in both local windows, allows at most two provider starts in flight, reserves unpersisted starts against capacity, and queues completion-triggered refills behind an active batch instead of discarding the refill. Failed workers stop new dispatches and all workers settle before the single-flight lock releases. New queue starts require a 60-second margin before the unchanged local end boundary. No subscription upgrade or provider prompt/settings change is part of this backend release. The live Telnyx outbound profile was enabled without an explicit concurrency cap; the live Maya provider agent had no per-agent cap. Official ElevenAgents pricing documented at least four concurrent calls on every current tier. The scoped API key could not read subscription billing and the internal billing page did not render, so do not describe the account's exact plan concurrency as independently verified.

Offline capacity replays use 40 unique eligible synthetic Eastern agents, 45-second initiation, 45-second conversations, 60-second final-receipt delay, the normal minute check plus post-call refills, and the unchanged 09:15-09:45 window. These are simulated load/queue tests, not live call proof or a conversion experiment. The backend deployment receipt and live `/experiment-status.queueDispatch` identify the exact capacity cutover; record the tested completion times in the deployment verification. Many longer live conversations, provider stalls or new arrivals can still exhaust a finite window. Never hang up on a conversation, exceed the cap, duplicate attempts or extend the window to satisfy a numerical target. The October 20 verification must report real dispatched attempts and any residual backlog.

The two-slot sequential replay started 24 of 40 before the cutoff. Four slots with two starts in flight started all 40 by 09:39:45; a separate replay with two five-minute conversations started all 40 by 09:41:30. These times describe initiation, not completion of every conversation. The batch, reservation, cancellation-on-error, headroom and replay tests passed with the full 568-test suite and the TypeScript build. No synthetic call reached a provider or real phone.

Yoni approved repairing missed-window queue throughput. The `capacity-refill-v1` backend release checks capacity every 60 seconds during supported listing-local weekday windows, uses the existing two-call concurrency cap in both morning and afternoon, and refills directly through the guarded backend after final call processing instead of treating an Apps Script acknowledgement as dispatch proof. Idle maintenance retains the configured interval. Each start rechecks current eligibility and the provider route still enforces the local window. Dry-run inspections cannot join a dispatching run or emit circuit alerts.

This is a shared scheduler change, not a prompt or TTS release. Both r5 provider versions, policies, tools, voice/LLM/turn settings and 50/50 allocation remain unchanged; do not reset or pool cohorts. Stratify reachability and local-window results before/after the exact live deployment of the commit containing this section, using Render's deployment receipt and `/experiment-status.queueDispatch.version`. Deployment or dry-run eligibility is not evidence that any particular agent was called. Jennifer row 6270's missed first attempt remains scheduled for October 20 at 09:15 Eastern, not misrepresented as a second attempt. Existing next-slot retry, campaign/suppression, historical freeze and uncertain-start protections remain in force. Two concurrent calls are still a capacity ceiling, not a guarantee that an unbounded backlog will fit in one window.

## Approved Revision 5

### Approved Read-Only Validator Repair, October 19

The provider GET response changed without a branch/version or prompt/workflow release. Both pinned r5 versions now return `tts.clone_strength: 0` instead of `tts.pvc_strength: 0`, omit the former empty `agent.subagents: []`, and return `agent.subagent_config: {agents: [], self_subagent: null}`. Yoni approved reconciling these exact neutral response shapes. Under the prior normalization the shared digest was `d02de83773de340c5a8e67250067e05e204342e0e0ac3faa9d6ee9fb8efb99b2`; the repaired validator reconstructs the original approved digest `2bc5c0ae40c7fa64283dd9e630b2d32401a2763e94f5bee015d3be56c672e563` on both arms. Keep the original r5 boundary, versions, workflow digest, sample and 50/50 allocation. This is not a cohort reset or a reason to republish an agent.

The canonical executable review validator is `src/scripts/verifyElevenLabsComparison.mjs`. Run it with `ELEVENLABS_API_KEY` already supplied securely in the environment. It makes three GETs only: both exact live branches and complete branch allocation. It never imports or invokes a publisher. It checks exact agent/branch/version, TTS model, both pinned hashes, direct normalized body equality, protected platform/phone/WhatsApp/procedure equality and the complete exact 50/50 allocation. Unknown versions fail even when their bodies look identical. Ordinary reviews must not run a publisher, accept a new digest or alter the cohort.

Normalization deep-clones only `{conversation_config, workflow}` and removes only the TTS model ID and expanded GET-only root prompt tool schemas. Remove `agent.subagent_config` only for the exact two-key non-array object with empty `agents` and null `self_subagent`. Reconstruct `tts.pvc_strength: 0` only when an own `clone_strength` property is numeric zero and there is no own `pvc_strength`; delete only that exact zero-valued alias. If both aliases exist, neither is removed. Do not fill in a missing strength field or normalize nonzero, null or string values. Restore `agent.subagents: []` only when that own property is absent; explicit null, other types or configured arrays remain visible. Preserve every other field and array ordering, recursively sort object keys and hash JSON with SHA-256. These rules are validated against pinned versions, not permission to ignore new provider fields.

Focused tests prove the exact old/new response shapes agree without mutation and that configured subagents, non-neutral/ambiguous strengths, prompts, tool IDs, voices/speeds, LLM/turn settings, workflow order, new fields, unknown versions and traffic/protected-setting differences fail closed. Calling windows, next-slot retries, scheduler capacity, provider voice configuration and all contact/receipt safeguards are unchanged.

Yoni approved the Lead Intelligence opening recovery refinement. After a skipped silence or placeholder, a new live "Go ahead" or "I'm listening" resumes the pending short listing check once; it does not repeat the full opener or restart an answered question. The release also preserves the shared current-call ending and authoritative terminal-outcome rules in the backend.

The guarded publisher reconciled a provider-added neutral `exit_slot: any` readback field after the first sequential branch write, refreshed both live branches, then completed and verified the two-arm release. Tools remained unchanged, native traffic remains 50/50, and no real call or metered session was initiated.

- Cohort: `maya_uniform_lead_conversion_20261017_r5`.
- Start: `2026-10-17T14:36:32.752Z`, after the final provider uniformity readback.
- Control: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_9501m554nxfaee2rps63c9zznh6k`, Flash v2.
- Test: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_1801m554p0e8edbshc6dkrjcf3rj`, v4 Turbo.
- Shared writable-body hash, excluding only TTS model and expanded GET-only root tool schemas: `2bc5c0ae40c7fa64283dd9e630b2d32401a2763e94f5bee015d3be56c672e563`.
- Workflow hash: `31e9628299acf53fda9153f686a003bb1a25cf1a7c00a4bd9e89bcf9d2af0a35`.

Require the exact r5 final branch and version, genuine non-test positive duration and provider start after the r5 boundary. The minimum 15 verified true-live conversations per arm and preferred 100-genuine-call review restart for r5. Previous cohorts remain historical controls only.

## Approved Revision 4

Yoni approved repairing the prompt mismatch and starting a clean comparison. The October 14 deferred-contact refinement had reached Flash only. The canonical updated prompt now also runs on v4: "I'll let you know when I'm ready" and "I'll let you know as soon as possible" mean caller-initiated contact, not owner callback consent. After recording that preference, do not restart the listing check, needs question, pitch or qualification. Existing consent and guarded-ending rules remain.

The coordinated prompt-only publisher verified both arms before and after applying the stale v4 prompt. Flash already matched the approved canonical prompt and was not rewritten. Voice settings, effective opening/recovery workflow, tools, LLM, turn model, platform settings, phone routing and native 50/50 traffic were preserved. No real call or metered session was initiated.

- Cohort: `maya_uniform_lead_conversion_20261016_r4`.
- Start: `2026-10-16T12:57:55.149Z`, after the final provider uniformity readback.
- Control: branch `agtbrch_1101kpkhs3b4eg5v0q8ppq4hayks`, version `agtvrsn_4601m4yhj7xsejw8wcm77xkcn08x`, Flash v2.
- Test: branch `agtbrch_8401m3n23qvbewvtr9kfzx7nw4gv`, version `agtvrsn_3401m52cmpgcecsbsfd89s046bsp`, v4 Turbo.
- Shared writable-body hash, excluding only TTS model and expanded GET-only root tool schemas: `7f8f349d8b4e16f3aa5263933707d2fe1f2fd464de88cfa9acdd37611d38cab4`.
- Workflow hash: `f2d992bbd8c2b0d082910bf13490ee8305a3080eee32a38b204aeef9f98a785b`.

Require exact final branch AND version, genuine non-test positive duration and provider start after this boundary. The 100-genuine-call preferred review and minimum 15 verified true-live conversations per arm restart for r4; at 200 calls without enough live conversations, report a reachability limitation, not a winner. Preserve the last verified uniform r3 checkpoint of 66 calls (Flash 40, v4 26) as historical evidence. Calls during the later unequal-prompt interval do not count toward either clean comparison.

Future prompt releases must use `src/scripts/syncElevenLabsComparisonPrompts.mjs` with reviewed versions/hashes, a saved dry-run plan and final two-arm verification. The single-arm prompt publisher now rejects updates when multiple branches carry live traffic. Never retry an ambiguous write without reconciling the live version and saved receipt. Provider updates are sequential, so no uniformity or new comparison boundary is claimed until both final readbacks and the unchanged 50/50 allocation are verified. The review automation remains read-only.

### Shared backend ending correction, October 16

Yoni approved repairing the shared ending validator without changing either provider arm. A bare "Cancel" during the listing conversation now permits the guarded current-call ending. If a callback, information request or transfer is in context, a bare cancellation remains ambiguous and cannot authorize a hangup; an explicit "Cancel this call" retains its current-call scope. List-removal wording now includes "caller list" as well as "call list" and "calling list". Recorded/quoted speech, hold, newer questions or revocations, authentication, and the permission-before-ending requirement remain guarded. A cancellation of this call does not create a future-contact opt-out.

The r4 provider boundary, pinned branch/version identities, prompt/workflow hashes and native 50/50 allocation remain unchanged. Record the shared backend deployment cutover separately when comparing ending and tool behavior before and after this repair; do not attribute that behavior change to either TTS model. The weekly review is pinned to r4 and must verify live configuration plus approval provenance before alleging drift from a stale r2 checkout.

## Approved Overdue Voice Fallback, October 19

Blank K rows with an unplaced scheduled first or retry attempt expire two Monday-Friday business days after the end of their original listing-local call window. Automatic no-start rescheduling cannot restart that clock. A missed Friday morning window expires Tuesday at 09:45 local. Native Sheets date serials retain their full timestamp in the verified spreadsheet timezone rather than using date-only display formatting.

The shared backend checks final provider history, fresh owning cells, duplicate-phone rows, inbound quiet protection, and existing suppression/human preferences before writing K=N, clearing AD/AE/AF and appending CODEX_VOICE_EXPIRED_TO_MAILSHAKE_V1 in AP. Existing K codes and real AG/AH/AN/AO history are preserved. Accepted/uncertain starts, pending results, callbacks, handoffs, information requests, opt-outs and unresolved identity/timezone evidence hold release. Incomplete provider evidence fails closed. A terminal expiry cannot be reopened by automatic no-start recovery or a delayed generic result. Pre-existing cohort eligibility limits remain unchanged.

Provider history warms in the background; fallback maintenance never places a call and must not delay unrelated guarded dispatch. This unblocks the existing Mailshake route; K=N is not proof of enrollment or email delivery. Track expired-to-Mailshake exits separately from actual calls in queue reviews. Both TTS arms retain the same approved r5 prompt, settings, versions, hashes and split; no prompt release or cohort reset accompanies this shared scheduling change. Record the backend deployment cutover separately for reachability and volume comparisons. SMS, Apps Script, Tasker and AutoRemote are unchanged.

## Approved Revision 3

Yoni approved the Lead Intelligence callback-direction and confirmed-state repair. Both provider arms now preserve an already-confirmed listing after a hearing problem and distinguish caller-initiated "Can I call you back?" from owner-directed "Can you call me back?" Prompt-only guarded writes preserved every protected provider setting and the 50/50 branch split.

Current control version: agtvrsn_7501m4ppqfkhfs28xarn71t6hw23.
Current test version: agtvrsn_7501m4ppqmhef29ttr75z3dbm6cq.
Current shared writable-body hash excluding only TTS model: e74c45f09142028e12f027334ae0a706b33fc984fed5016f2064c05ffcb0ac89.

Require the exact r3 final branch/version and provider start after the r3 boundary. The 15-true-live-conversations-per-arm and preferred 100-genuine-call gates restart for r3. Previous versions remain historical.

## Approved Revision 2

Yoni explicitly approved all three recommended refinements and requested immediate implementation:

- For a genuinely new listener after screening or hold who has not heard the identity: "Hi, Maya with Crisp Short Sales. Is [street address] your listing?" For the same listener repeating hello, retain only "Is [street address] your listing?" The main prompt, inherited opening-listener prompt and native recovery prompt use the same distinction; no full pitch is repeated.
- Live handoff offer: "Would you like me to see if Yoni, our short-sale specialist, can join this call now?" The human-only request path uses the same offer after "Totally fair." Explicit consent, current caller preferences and Yoni's acceptance remain required. No availability is implied.
- Cost answer: "Under our usual arrangement, there is no fee to you or the seller; the buyer pays a flat fee at closing. Yoni can confirm the terms for this file." Exact fees remain file-specific. Timing answer: "Timing depends on the lender and the file. Yoni can assess where this one stands." Do not present an unreviewed file as having a 60-to-90-day estimate.

Current control version: agtvrsn_6701m4gxgnk9esvs3rj67qxtzdnj.
Current test version: agtvrsn_2301m4gxgraheq7s7dvby2rmwbya.
Current shared writable-body hash excluding only TTS model: f9df6688ca48ec8f6fa1ef7316e883c4b94c5ace9e06b9c8e0788c9994bd31aa.

Require the exact r2 final branch/version and provider start after the r2 boundary. The same 15-true-live-conversations-per-arm and preferred 100-genuine-call gates apply to r2 only. Previous uniform versions are historical, not automatic members of this cohort. Playback/model adherence and conversion improvement remain unproven until genuine calls are reviewed.

## Original Uniform Release

Yoni authorized uniform prompts and workflows on October 9, 2026 and delegated the conversion-oriented prompt decision. Both provider arms were verified identical except for the TTS model at 2026-10-09T17:32:52.487Z (1:32:52 PM New York).

Flash v2 and v4 Turbo remain 50/50. Both use Eryn as Maya, gpt-4.1 and turn_v3. Scheduling, tools, phone routing and protected provider settings were retained. Finch/Finn remains retired.

## Shared Conversation

- Listen to the pickup, then identify Crisp and its purpose: "Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork. Is [street address] your listing?"
- After a fresh confirmation: "Would help with lender paperwork or calls be useful for this listing?"
- For a clear yes: "We help collect the documents and follow up with the lender, so you can stay focused on the sale."
- Answer any question first. Then offer once: "I can try to bring Yoni, our live short sale specialist, onto this call right now. Want me to try him?"
- Require explicit live-now consent and Yoni's acceptance before bridging. Later callbacks and information requests require their own consent. Respect rejection, email-only, wrong-listing corrections and self-initiated contact; never count those as live-transfer consent.

The canonical provider prompt is `elevenlabs-agent-prompt.md`. Both workflow listeners inherit that full policy. Both now have the short-listing recovery and callback-receipt wait states that the prompt references. Existing provider-verified ending guards remain, with guarded entry conditions extended to the new states and guard priority made explicit.

## Evidence And Gates

Control version: agtvrsn_7201m4gvk2q2fx3bm45pft78zhqz.
Test version: agtvrsn_3501m4gvk4hhf2gt2a26wbgw11e0.
Shared writable-body hash, excluding only TTS model: 8fab2d51d913c90ccc68d90a3223632bebd501a83ae08a140b801055d7fbd3f1.

Require a matching final provider receipt, exact branch/version, non-test positive-duration call and start after the new boundary. Earlier calls stay historical and do not count toward the clean comparison. An unknown or future version requires fresh review; the cohort is not silently extended. No winner before 15 verified true live-agent conversations per arm; prefer the dedicated review after 100 genuine calls. Compare lead quality and listing-local windows; separate screeners, gatekeepers, voicemail and no-answer. Primary outcome is verified positive handoffs per genuine call, with consent and completion evidence, not tool fires. Audio clarity and overlap still require playback. No outbound call, SMS or email was manually initiated for this release.

Provider writes are not atomic across branches. The first write stopped on provider-normalized edge ordering; its successful receipt was reconciled, the guarded ordering was made explicit, and both branches were then applied and read back exactly. Calls before the final shared boundary are excluded.
# V4 production number confirmation repair, November 27

Yoni approved a guarded fallback for repeated callback-number confirmation and correct interpretation of equivalent spoken digits. The backend validates the repeated exact readback and a response to the latest question before permitting the existing guarded exit; new questions, contact requests and hold retain priority. Provider branches were updated inactive Flash first, with native allocation unchanged at 0/100. Independent paired readback completed at 2026-11-27T18:20:45.246Z. V4 version `agtvrsn_6701m8f3t0dwffv95mh3hxvv474d`; Flash version `agtvrsn_5601m8f3sxpbf8k9kqe0dvgbz53z`. Shared hash `eccb0f1249860016420bb3af195c93984021291b8f665f70588c20edcead0815`, workflow hash `49026a1f9f84d9feac502538f62d8eec27aa9f37afc44d960936adbf56475478`. Preserve r28 and r29 receipt phases and exclude the ambiguous transition second. Configuration and synthetic tests do not establish organic behavior or audio delivery.
