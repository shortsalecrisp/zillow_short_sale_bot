# Maya information-email approval repair

**Status: local patch only. Do not deploy without separate approval.**

The configured Render webhook matched Apps Script deployment v278. Render logged two responses without an approval ID on December 21. In v278, the voice-token route validates the request then calls `requestInfoEmailApprovalForRow_`, which tries `getActiveSpreadsheet()` through `getSheet_` before creating anything. A bound web app cannot use that method. When the lookup throws, the broad catch sends the same request to the SMS-token handler, hiding the first failure from Render. The no-send test reproduces the lookup failure using the immutable v278 source; Render did not log the original Apps Script exception. The separate SMS deployment and current default-branch automatic-delivery helper are not the production voice approval path.

The new voice-only action opens the established voice workbook by ID, reads only the header and exact row, checks current phone and contact protections, and creates an owner approval only from a positive-duration, final provider conversation with a matching successful information tool receipt. It does not substitute a Sheet email for the confirmed recipient. Authenticated retries reuse the existing request record even across process restarts. The legacy SMS and legacy approval handlers are unchanged.

Review is a read-only GET; sending requires the owner link's explicit POST confirmation. The saved draft is rechecked against the same row before dispatch. The Apps Script lock protects request creation and confirmation. Notification, dispatch and terminal alert claims are saved before transport; uncertain acceptance is held rather than retried. An already sent approval returns only its receipt. A wholly unreachable endpoint or unavailable claim store cannot prove that an alert was sent; Render logs that condition and does not send a second alert by another path. Existing SMTP and owner routing are unchanged.

## No-send validation

From `crisp-voice-bot`, use the immutable, private v278 readback directory as `MAYA_V278_SOURCE`:

```sh
MAYA_V278_SOURCE=/path/to/private/v278 node --import tsx --test \
  tests/mayaInfoEmailAppsScript.test.mjs tests/infoEmailApprovalRequest.test.ts \
  tests/elevenLabsRequestResponse.test.ts tests/elevenLabsPostCall.test.ts tests/infoEmail.test.ts
npm run build
```

The fixture uses only fictional addresses, in-memory properties and mail transports. It proves one owner approval across duplicate requests, zero prospect sends on capture/review, one fake dispatch after confirmation, and one fake owner alert on a handled terminal failure. It exercises old, unauthenticated, canceled, changed and uncertain requests without real delivery or dialing. Do not commit any full Apps Script export: it can contain credentials.

## Future release gate

Confirm the exact Render service, active Apps Script deployment ID and immutable source again. Use `apps-script/prepare-maya-info-email-approval.mjs` to stage only the two exact entry-point insertions and the new file against the v278 readback in a private disposable directory; it refuses unknown baselines. Preserve all other deployed files, scopes, execution account, owner routes and both token checks. Never deploy the separate SMS version to repair voice.

For a separately authorized cutover, publish Apps Script first and independently read back its source and unchanged access settings. The new path fails closed until the owner-approved UTC `MAYA_INFO_APPROVAL_START_AT` is set at the planned prospective cutover. Then deploy the matching Render change. Missing provider start time and any pre-cutover call are excluded; do not replay older requests. Check exact approval state and production readback only within the owner-approved scope. If the new route is unhealthy, disable new approvals by clearing the cutover property and halt publication; leave pending/uncertain claims for reconciliation. Do not use the legacy information route as a delivery fallback or replay a historical request.
