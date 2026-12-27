import ast
import importlib
import json
import sys
import types
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _source_sms_template(name):
    # Extract constants without importing the live scheduler or SMS transport.
    for statement in ast.parse((ROOT / "bot_min.py").read_text()).body:
        if isinstance(statement, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in statement.targets
        ):
            return ast.literal_eval(statement.value)
    raise AssertionError(f"Missing template: {name}")


APPROVED_OPENER = json.loads((ROOT / "tests/fixtures/sms_approved_opener.json").read_text())["template"]


def test_final_opener_is_exact_and_followup_restores_previous_wording():
    assert _source_sms_template("SMS_TEMPLATE") == APPROVED_OPENER
    assert _source_sms_template("SMS_FU_TEMPLATE") == (
        "Hey, just wanted to follow up on my message from earlier. "
        "Let me know if I can help with anything\u2014happy to connect whenever works for you!"
    )


APPROVED_SPECIFIC_FEE_REPLY = json.loads(
    (ROOT / "tests/fixtures/sms_approved_opener.json").read_text()
)["first_fee_reply"]
GENERAL_FEE_REPLY = (
    "There's no cost to you or the seller, and I don't take anything from your commission. "
    "I charge a flat fee to the buyer at closing, only if the deal closes."
)
APPROVED_EXPERIENCE_REPLY = (
    "I've been handling short sales for over 15 years, and this is all I do: help agents and homeowners "
    "through the process. I'd be happy to talk through your listing and explain how I can help."
)
APPROVED_CLOSED_COUNT_ADMISSION = (
    "I don't have a verified closed count to quote, so I don't want to guess. "
    "I've handled short sales for over 15 years and can confirm the current figure."
)
APPROVED_BUYER_COST_REPLY = (
    "I understand the concern. The buyer-paid fee covers Crisp's short-sale processing, so there's no service fee "
    "to you or the seller. We disclose it up front so the buyer can consider it in their offer. Would a brief call help?"
)
APPROVED_FAILED_PROVIDER_REPLY = (
    "I understand why you'd be cautious after that. I handle the lender paperwork, calls, follow-up, and "
    "negotiations while you focus on the listing and your client. We can go through exactly what I'd handle "
    "and what I'd need from you before you decide. Would a brief call be helpful?"
)
APPROVED_EMAIL_ADDRESS_REQUEST = "Absolutely. What's the best email for an overview of what I handle and how the fee works?"
APPROVED_DIFFERENTIATION_REPLY = (
    "I focus exclusively on the lender-side short-sale work and keep you updated throughout the process. "
    "If that sounds useful, I'm happy to talk through your listing."
)


class FakeSendResult:
    def __init__(self, success=True, status_code=200, response_text="OK"):
        self.success = success
        self.status_code = status_code
        self.response_text = response_text
        self.exception_type = "" if success else "HTTPError"
        self.exception_message = "" if success else "gateway failed"


class FakeSender:
    def __init__(self, result):
        self.result = result
        self.calls = []
        self.force_resends = []

    def send_with_diagnostics(self, to, message, sms_type, row_idx=None, attempt=None):
        self.calls.append(
            {
                "to": to,
                "message": message,
                "sms_type": sms_type,
                "row_idx": row_idx,
                "attempt": attempt,
            }
        )
        return self.result


class FakeWorksheet:
    def __init__(self, rows=None):
        self.rows = rows or {}
        self.batch_updates = []
        self.appended_rows = []

    def row_values(self, row):
        return list(self.rows.get(row, []))

    def findall(self, text, in_column):
        return [types.SimpleNamespace(row=number) for number, row in self.rows.items()
                if len(row) >= in_column and str(row[in_column - 1]) == text]

    def batch_get(self, ranges):
        return [[self.row_values(int(region.split(":")[0][1:]))] for region in ranges]

    def batch_update(self, data, value_input_option=None):
        self.batch_updates.append(
            {"data": data, "value_input_option": value_input_option}
        )
        for item in data:
            rng = item["range"]
            value = item["values"][0][0]
            letters = "".join(ch for ch in rng if ch.isalpha())
            digits = "".join(ch for ch in rng if ch.isdigit())
            if not digits:
                continue
            row = int(digits)
            col = _col_to_index(letters)
            existing = self.rows.setdefault(row, [])
            while len(existing) < col:
                existing.append("")
            existing[col - 1] = value

    def update(self, range_name, values=None, **_kwargs):
        if not values:
            return None
        letters = "".join(ch for ch in str(range_name).split(":")[0] if ch.isalpha())
        digits = "".join(ch for ch in str(range_name).split(":")[0] if ch.isdigit())
        row = int(digits or "1")
        start_col = _col_to_index(letters or "A")
        existing = self.rows.setdefault(row, [])
        written = values[0]
        while len(existing) < start_col - 1:
            existing.append("")
        for offset, value in enumerate(written):
            col = start_col + offset
            while len(existing) < col:
                existing.append("")
            existing[col - 1] = value
        return None

    def append_row(self, row, **_kwargs):
        self.appended_rows.append(row)
        next_row = max(self.rows.keys(), default=0) + 1
        self.rows[next_row] = list(row)

    def delete_rows(self, start_index, end_index=None):
        end_index = end_index or start_index
        count = end_index - start_index + 1
        for row_idx in range(start_index, end_index + 1):
            self.rows.pop(row_idx, None)
        shifted = {}
        for row_idx, row in self.rows.items():
            shifted[row_idx - count if row_idx > end_index else row_idx] = row
        self.rows = shifted

    def get_all_values(self):
        if not self.rows:
            return [["zpid", "address", "source", "created_at", "status"]]
        max_row = max(self.rows.keys())
        return [list(self.rows.get(idx, [])) for idx in range(1, max_row + 1)]


class FakeWorkbook:
    def __init__(self, worksheets):
        self.worksheets = worksheets
        for sheet in worksheets.values():
            sheet.spreadsheet = self

    def worksheet(self, name):
        return self.worksheets[name]

    def add_worksheet(self, title, rows, cols):
        ws = FakeWorksheet()
        self.worksheets[title] = ws
        return ws


def _col_to_index(letters):
    value = 0
    for char in letters:
        value = value * 26 + (ord(char.upper()) - ord("A") + 1)
    return value


def _row(
    *,
    phone="555-212-2222",
    email="",
    sent="",
    init_ts="",
    verified="",
    first="Alex",
    address="123 Main",
    city="Orlando",
    state="FL",
    note="",
    stable_id="",
):
    values = [""] * 43
    values[0] = first
    values[2] = phone
    values[3] = email
    values[4] = address
    values[5] = city
    values[6] = state
    values[7] = sent
    values[22] = init_ts
    values[25] = note
    values[27] = stable_id
    values[42] = verified
    return values


CHATBOT_HEADERS = [
    "agent_name",
    "last_name",
    "phone",
    "email",
    "listing_address",
    "city",
    "state",
    "initial_text_sent",
    "followup_text_sent",
    "response_status",
    "mailshake_status",
    "last_outbound_text",
    "conversation_summary",
    "ai_state",
    "last_contact_time",
    "call_booking_status",
    "handoff_flag",
    "history_json",
    "auto_reply_count",
    "human_override",
    "last_message_id",
] + [f"extra_{idx}" for idx in range(21, 45)]
CHATBOT_HEADERS[37] = "callback_requested"
CHATBOT_HEADERS[38] = "callback_time"
CHATBOT_HEADERS[29] = "call_eligible"
CHATBOT_HEADERS[30] = "call_time_bucket"
CHATBOT_HEADERS[31] = "call_scheduled_for"
CHATBOT_HEADERS[43] = "last_inbound_text"
CHATBOT_HEADERS[44] = "last_inbound_at"

INITIAL_SMS_QUEUE_HEADERS = [
    "request_id",
    "submitted_at",
    "automation_id",
    "payload_json",
    "status",
    "claimed_at",
    "completed_at",
    "result_json",
    "error",
]


def _chatbot_row(
    *,
    first="Andi",
    last="Gamble",
    phone="954-235-7723",
    email="Andrea.gamble@lptrealty.com",
    address="2266 Red Gate Rd",
    status="N",
):
    values = [""] * len(CHATBOT_HEADERS)
    values[0] = first
    values[1] = last
    values[2] = phone
    values[3] = email
    values[4] = address
    values[5] = "Orlando"
    values[6] = "FL"
    values[10] = status
    values[17] = "[]"
    values[18] = "0"
    values[19] = "FALSE"
    return values


def _import_webhook_server(monkeypatch, *, sender_result):
    fake_sender = FakeSender(sender_result)
    sheet1 = FakeWorksheet(
        {
            1: CHATBOT_HEADERS,
            2: _chatbot_row(),
            3: _chatbot_row(
                first="Alex",
                last="Agent",
                phone="555-222-3333",
                address="123 Main St",
            ),
            12: _row(phone="555-212-2212", sent="", verified=""),
            13: _row(phone="555-212-2213", sent="x", init_ts="2026-05-22T08:00:00-04:00", verified="x"),
            14: _row(phone="555-212-2214", sent="x", verified=""),
            15: _row(phone="", sent="", verified=""),
            16: _row(phone="555-212-2216", sent="", init_ts="", verified="x"),
        }
    )
    workbook = FakeWorkbook(
        {
            "Sheet1": sheet1,
            "Replies": FakeWorksheet(),
            "sms_debug_log": FakeWorksheet(),
            "sms_pending_sends": FakeWorksheet(),
            "sms_send_guard": FakeWorksheet(),
            "PendingQueue": FakeWorksheet(),
            "Initial SMS Queue": FakeWorksheet({1: INITIAL_SMS_QUEUE_HEADERS}),
        }
    )

    monkeypatch.setenv("GSHEET_ID", "sheet-id")
    monkeypatch.setenv("GCP_SERVICE_ACCOUNT_JSON", json.dumps({}))
    monkeypatch.setenv("SMS_GATEWAY_API_KEY", "gateway-key")
    monkeypatch.setenv("CODEX_AUTOMATION_TOKEN", "secret-token")
    monkeypatch.setenv("DISABLE_APIFY_SCHEDULER", "true")
    monkeypatch.setenv("RENDER_APIFY_TRIGGER_DISABLED", "true")

    fake_bot_min = types.ModuleType("bot_min")
    fake_bot_min.INITIAL_SMS_END = 21
    fake_bot_min.TZ = ZoneInfo("America/New_York")
    fake_bot_min.WORK_START = 8
    fake_bot_min.WORK_END = 20
    fake_bot_min.SCHEDULER_TZ = ZoneInfo("America/New_York")
    fake_bot_min.SMS_TEMPLATE = _source_sms_template("SMS_TEMPLATE")
    fake_bot_min.SMS_FU_TEMPLATE = _source_sms_template("SMS_FU_TEMPLATE")
    fake_bot_min.append_seen_zpids = lambda *args, **kwargs: None
    fake_bot_min.dedupe_rows_by_zpid = lambda rows: rows
    fake_bot_min.fetch_contact_page = lambda *args, **kwargs: ("", "")
    fake_bot_min.load_seen_zpids = lambda: set()
    fake_bot_min.log_headless_status = lambda logger: None
    fake_bot_min.process_rows = lambda *args, **kwargs: None
    fake_bot_min.run_hourly_scheduler = lambda *args, **kwargs: None
    monkeypatch.setitem(sys.modules, "bot_min", fake_bot_min)

    fake_gspread = types.ModuleType("gspread")
    fake_gspread.WorksheetNotFound = KeyError
    fake_gspread.exceptions = types.SimpleNamespace(APIError=RuntimeError)
    fake_gspread.authorize = lambda _creds: types.SimpleNamespace(
        open_by_key=lambda _key: workbook
    )
    monkeypatch.setitem(sys.modules, "gspread", fake_gspread)

    fake_sms = types.ModuleType("sms_providers")
    fake_sms.get_sender = lambda _provider=None: fake_sender
    monkeypatch.setitem(sys.modules, "sms_providers", fake_sms)

    service_account = types.ModuleType("google.oauth2.service_account")
    service_account.Credentials = types.SimpleNamespace(
        from_service_account_info=lambda *_args, **_kwargs: object()
    )
    google_module = types.ModuleType("google")
    oauth2_module = types.ModuleType("google.oauth2")
    oauth2_module.service_account = service_account
    monkeypatch.setitem(sys.modules, "google", google_module)
    monkeypatch.setitem(sys.modules, "google.oauth2", oauth2_module)
    monkeypatch.setitem(sys.modules, "google.oauth2.service_account", service_account)

    sys.modules.pop("webhook_server", None)
    module = importlib.import_module("webhook_server")
    def fake_enqueue_initial_sms(*, row_idx, phone, message, mark_codex_verified, stable_id="", force_resend=False, listing_address=""):
        fake_sender.force_resends.append(force_resend)
        call = {
            "to": phone,
            "message": message,
            "sms_type": "initial",
            "row_idx": row_idx,
            "attempt": 1,
        }
        if stable_id:
            call["stable_id"] = stable_id
        fake_sender.calls.append(call)
        if not fake_sender.result.success:
            raise module.HTTPException(status_code=502, detail="tasker_outbox_enqueue_failed")
        return {
            "ok": True,
            "queued": True,
            "request_id": f"render-initial-{row_idx}",
            "message_id": f"initial-{row_idx}-test",
            "pending_row": 10 + row_idx,
        }
    module._enqueue_initial_sms_via_tasker_outbox = fake_enqueue_initial_sms
    def fake_enqueue_followup_sms(*, row_idx, phone, message, stable_id="", prospect_id="", recommendation_key=""):
        call = {
            "to": phone,
            "message": message,
            "sms_type": "followup_queued",
            "row_idx": row_idx,
            "attempt": 1,
        }
        if stable_id:
            call["stable_id"] = stable_id
        if prospect_id:
            call["prospect_id"] = prospect_id
            call["recommendation_key"] = recommendation_key
        fake_sender.calls.append(call)
        if not fake_sender.result.success:
            raise module.HTTPException(status_code=502, detail="tasker_outbox_enqueue_failed")
        return {
            "ok": True,
            "queued": True,
            "request_id": f"render-followup-{row_idx}",
            "message_id": f"followup-{row_idx}-test",
            "pending_row": 20 + (row_idx or 0),
        }
    module._enqueue_followup_sms_via_tasker_outbox = fake_enqueue_followup_sms
    return module, sheet1, fake_sender


def test_internal_initial_sms_requires_token(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        json={"row": 12, "phone": "555-212-2212"},
    )

    assert response.status_code == 403
    assert sender.calls == []


def test_targeted_followup_recovery_auth_bounds_lock_and_policy(monkeypatch):
    import threading
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    scheduler = sys.modules["bot_min"]
    scheduler._follow_up_pass_lock = threading.Lock()
    calls = []
    scheduler._follow_up_pass = lambda **kwargs: calls.append(kwargs)
    client = TestClient(module.app)
    route = "/internal/reconcile-followup-sms"
    assert client.post(route, json={"rows": [6413, 6414]}).status_code == 403
    headers = {"Authorization": "Bearer secret-token"}
    for rows in ([], [True], [1], [9000], list(range(2, 23))):
        assert client.post(route, headers=headers, json={"rows": rows}).status_code == 400
    scheduler._follow_up_pass_lock.acquire()
    assert client.post(route, headers=headers, json={"rows": [6413]}).status_code == 409
    scheduler._follow_up_pass_lock.release()
    response = client.post(route, headers=headers, json={"rows": [6413, 6414]})
    assert response.status_code == 200
    assert response.json()["sent"] is False
    assert calls == [{"only_rows": {6413, 6414}, "recipient_local_hours": True}]
    assert scheduler._follow_up_pass_lock.acquire(blocking=False)
    scheduler._follow_up_pass_lock.release()
    assert _sender.calls == []
    episode={'row':6413,'phone':'2125550100','stable_id':'listing','initial_sent_at':'2026-10-26T15:00:00Z'}
    response=client.post(route,headers=headers,json={'rows':[6413],'expected_episodes':[episode]})
    assert response.status_code==200
    assert calls[-1]['expected_episodes']=={6413:episode}
    for bad in ([],[{'row':6413}], [{**episode,'phone':'bad'}], [{**episode,'row':6414}]):
        assert client.post(route,headers=headers,json={'rows':[6413],'expected_episodes':bad}).status_code==400


def test_pinned_text_recovery_has_no_unpinned_or_video_fallback(monkeypatch):
    import threading
    module, _sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    scheduler = sys.modules["bot_min"]
    scheduler._follow_up_pass_lock = threading.Lock()
    calls = []
    scheduler._follow_up_pass = lambda **kwargs: calls.append(kwargs) or []
    client = TestClient(module.app)
    route = "/internal/reconcile-text-followup-sms"
    episode = {"row": 6587, "phone": "8573333210", "stable_id": "listing",
               "initial_sent_at": "2026-11-02T08:04:43.891-05:00"}
    payload = {"rows": [6587], "expected_episodes": [episode]}
    headers = {"Authorization": "Bearer secret-token"}
    assert client.post(route, json=payload).status_code == 403
    assert client.post(route, headers=headers, json={"rows": [6587]}).status_code == 400
    assert client.post(route, headers=headers, json={**payload, "expected_episodes": []}).status_code == 400
    assert client.post(route, headers=headers, json={**payload, "rows": [6587, 6587]}).status_code == 400
    scheduler._follow_up_pass_lock.acquire()
    assert client.post(route, headers=headers, json=payload).status_code == 409
    scheduler._follow_up_pass_lock.release()
    result = client.post(route, headers=headers, json=payload)
    assert result.status_code == 200 and result.json()["sent"] is False
    assert calls == [{"only_rows": {6587}, "recipient_local_hours": True,
                      "expected_episodes": {6587: episode}, "text_only": True}]
    assert sender.calls == []
    assert scheduler._follow_up_pass_lock.acquire(blocking=False)
    scheduler._follow_up_pass_lock.release()
    assert client.get("/internal/text-followup-policy").status_code == 403
    monkeypatch.setenv("ORDINARY_TEXT_FOLLOWUPS_ONLY", "true")
    for key in ("VIDEO_FOLLOWUP_ENABLED", "VIDEO_FOLLOWUP_GENERATION_ENABLED", "VIDEO_FOLLOWUP_LIVE_APPROVED"):
        monkeypatch.setenv(key, "false")
    proof = client.get("/internal/text-followup-policy", headers=headers).json()
    assert proof["ordinary_text_only"] is True
    assert proof["personalized_video_enabled"] is proof["video_generation_enabled"] is proof["video_live_approved"] is False
    assert proof["video_per_item_cents"] == 10
    monkeypatch.setenv("VIDEO_FOLLOWUP_INITIALS_AFTER", "2026-11-11T18:00:00Z")
    monkeypatch.setenv("VIDEO_FOLLOWUP_FUTURE_ONLY_AFTER", "2026-11-11T18:00:00Z")
    monkeypatch.setenv("VIDEO_FOLLOWUP_DAILY_CENTS", "300")
    monkeypatch.setenv("VIDEO_FOLLOWUP_MONTHLY_CENTS", "7500")
    proof = client.get("/internal/text-followup-policy", headers=headers).json()
    assert proof["video_initials_after"] == proof["video_future_only_after"] == "2026-11-11T18:00:00Z"
    assert (proof["video_daily_cents"], proof["video_monthly_cents"]) == ("300", "7500")


def test_owner_confirmed_text_recovery_is_authenticated_exact_and_never_sends_directly(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    row = [""] * 28
    row[2], row[27] = "7192105557", "313208960"
    sheet.rows[6513] = row
    module.TASKER_TRANSPORT_HEALTH_URL = "https://script.example.test/exec"
    module.SMS_CHATBOT_ALLOWED_TOKEN = "test-transport-token"
    calls = []
    result = {"ok": True, "requeued": True, "status": "queued"}

    def post(url, json, timeout):
        calls.append((url, json, timeout))
        return types.SimpleNamespace(status_code=200, json=lambda: result)

    monkeypatch.setattr(module.requests, "post", post)
    client = TestClient(module.app)
    route = "/internal/recover-owner-confirmed-followup"
    headers = {"Authorization": "Bearer secret-token"}
    body = {"row": 6513, "phone": "7192105557",
            "request_id": "scheduler-followup-video-" + "a" * 24,
            "owner_confirmation": {"confirmed_absent_on_handset": True, "stable_id": "313208960"}}
    assert client.post(route, json=body).status_code == 403
    for changes in ({"owner_confirmation": {}}, {"request_id": "guessed"}, {"row": 1}, {"row": True}, {"row": 6513.5}):
        assert client.post(route, headers=headers, json={**body, **changes}).status_code == 400
    sheet.rows[6513][2] = "7192105558"
    assert client.post(route, headers=headers, json=body).status_code == 409
    sheet.rows[6513][2] = "7192105557"
    assert calls == []
    response = client.post(route, headers=headers, json=body)
    assert response.status_code == 200 and response.json()["status"] == "queued"
    assert calls[0][1] == {"token": "test-transport-token", "action": "recover_uncertain_send",
                           "phone": body["phone"], "request_id": body["request_id"],
                           "owner_confirmation": body["owner_confirmation"]}
    assert calls[0][2] == 150
    result.update(ok=False, reason="Fresh opt-out")
    assert client.post(route, headers=headers, json=body).status_code == 409
    def timeout_post(*args, **kwargs):
        raise module.requests.Timeout("No acknowledgement")
    monkeypatch.setattr(module.requests, "post", timeout_post)
    response = client.post(route, headers=headers, json=body)
    assert response.status_code == 502
    assert response.json()["detail"].endswith("reconcile_before_retry")
    assert sender.calls == [] and sheet.batch_updates == []


def test_followup_review_is_authenticated_read_only_and_separate_from_send(monkeypatch):
    module, _sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    scheduler = sys.modules["bot_min"]
    calls = []
    scheduler.review_followup_delivery = lambda: calls.append('read') or {'complete':True,'sent':False,'items':[]}
    client=TestClient(module.app)
    assert client.get('/internal/review-followup-sms').status_code==403
    response=client.get('/internal/review-followup-sms',headers={'Authorization':'Bearer secret-token'})
    assert response.status_code==200 and response.json()['sent'] is False
    assert calls==['read'] and sender.calls==[]


def test_corrected_phone_review_is_authenticated_hash_guarded_and_read_back(monkeypatch):
    import threading
    from test_corrected_phone_contact import fixture, parse
    row, entries, payload = fixture()
    module, _sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    scheduler = sys.modules["bot_min"]
    class Request:
        def __init__(self, result): self.result = result
        def execute(self): return self.result
    class API:
        def __init__(self): self.writes = []
        def get(self, **kwargs):
            rng = kwargs["range"]
            if rng == "sms_pending_sends!A2:S": return Request({"values": entries})
            if rng == "sms_inbound_queue!A2:H": return Request({"values": []})
            return Request({"values": [list(row)]})
        def batchUpdate(self, **kwargs):
            for item in kwargs["body"]["data"]:
                self.writes.append(item)
                row[9 if "!J" in item["range"] else 25] = item["values"][0][0]
            return Request({})
    api = API()
    scheduler._follow_up_pass_lock = threading.Lock()
    scheduler.sheets_service = types.SimpleNamespace(spreadsheets=lambda: types.SimpleNamespace(values=lambda: api))
    scheduler.ws = types.SimpleNamespace(row_count=7000)
    scheduler.GSHEET_ID, scheduler.GSHEET_TAB = "test", "Sheet1"
    scheduler._parse_sheet_datetime = parse
    scheduler.check_reply = lambda *_: False
    scheduler._followup_has_recorded_conversation = lambda *_: False
    scheduler._followup_has_contact_hold = lambda *_: False
    scheduler.FU_HOURS, scheduler.FOLLOWUP_DUE_GRACE_MINUTES = 6, 0
    client = TestClient(module.app)
    route = "/internal/reconcile-corrected-phone-contact"
    body = {"row": 6411, **payload}
    assert client.post(route, json=body).status_code == 403
    headers = {"Authorization": "Bearer secret-token"}
    plan = client.post(route, headers=headers, json=body)
    assert plan.status_code == 200 and api.writes == []
    assert client.post(route, headers=headers, json={**body, "apply": True, "expectedStateHash": "stale"}).status_code == 409
    assert api.writes == []
    result = client.post(route, headers=headers, json={**body, "apply": True,
        "expectedStateHash": plan.json()["stateHash"], "expectedPlanHash": plan.json()["planHash"]})
    assert result.status_code == 200 and result.json()["durableReadback"] is True
    assert [item["range"] for item in api.writes] == ["Sheet1!J6411", "Sheet1!Z6411"]
    assert row[8] == "x" and row[23] == "2026-10-26T15:00:00Z"
    assert row[30] == "phone_identity_review_required" and sender.calls == []
    assert client.post(route, headers=headers, json=body).status_code == 409


def test_internal_initial_sms_queues_and_waits_for_tasker_receipt_before_marking_sheet(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True, status_code=200, response_text="OK"),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={
            "row": 12,
            "phone": "555-212-2212",
            "first": "Alex",
            "address": "123 Main",
            "mark_codex_verified": True,
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "queued"
    assert body["request_id"] == "render-initial-12"
    assert sender.calls == [
        {
            "to": "15552122212",
            "message": APPROVED_OPENER.format(first="Alex", address="123 Main"),
            "sms_type": "initial",
            "row_idx": 12,
            "attempt": 1,
        }
    ]
    assert sheet.rows[12][7] == ""
    assert sheet.rows[12][11] == ""
    assert sheet.rows[12][14] == ""
    assert sheet.rows[12][22] == ""
    assert sheet.rows[12][42] == ""


def test_internal_initial_sms_uses_street_only_payload_address(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    message = module._format_initial_message(
        {"first": "Alex", "address": "123 Main St, Honolulu, HI 96813"},
        _row(first="Alex", address="Fallback Address"),
    )

    assert message == APPROVED_OPENER.format(first="Alex", address="123 Main St")
    assert "Honolulu" not in message


def test_internal_initial_sms_does_not_mark_sheet_when_gateway_fails(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(
            success=False,
            status_code=200,
            response_text="unexpected",
        ),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 12, "phone": "555-212-2212"},
    )

    assert response.status_code == 502
    assert sender.calls
    assert sheet.rows[12][7] == ""
    assert sheet.rows[12][11] == ""
    assert sheet.rows[12][14] == ""
    assert sheet.rows[12][22] == ""
    assert sheet.rows[12][42] == ""


def test_internal_initial_sms_rejects_already_sent_without_force(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 14, "phone": "555-212-2214"},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "initial_sms_already_marked"
    assert sender.calls == []


@pytest.mark.parametrize("phone", ["702-000-0000", "511-902-6700", "214-748-3647"])
def test_internal_initial_sms_rejects_contact_extraction_artifacts(monkeypatch, phone):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True)
    )
    response = TestClient(module.app).post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 15, "phone": phone},
    )

    assert response.status_code == 400
    assert response.json()["detail"] == "invalid_phone"
    assert sender.calls == []


def test_internal_initial_sms_rejects_missing_row_phone(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 15, "phone": "555-212-2222"},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "row_phone_missing"
    assert sender.calls == []


def test_internal_initial_sms_rejects_row_phone_mismatch(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 12, "phone": "555-333-4444"},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "row_phone_mismatch"
    assert sender.calls == []


def test_internal_initial_sms_suppresses_active_crisp_file(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    monkeypatch.setattr(
        module,
        "_active_crisp_file_lookup",
        lambda _row: {
            "configured": True,
            "active_file": True,
            "match": {"file_id": "file_justin", "reference": "CRISP-6261"},
        },
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 12, "phone": "555-212-2212"},
    )

    assert response.status_code == 200
    assert response.json()["status"] == "active_crisp_file"
    assert sender.calls == []


def test_internal_initial_sms_force_resend_allows_already_sent_row(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={
            "row": 14,
            "phone": "555-212-2214",
            "force_resend": True,
            "mark_codex_verified": True,
        },
    )

    assert response.status_code == 200
    assert response.json()["status"] == "queued"
    assert sender.calls[0]["row_idx"] == 14
    assert sender.force_resends == [True]
    assert sheet.rows[14][7] == "x"
    assert sheet.rows[14][42] == ""


def test_force_resend_message_id_is_distinct_per_phone(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    message = APPROVED_OPENER.format(first="Alex", address="123 Main")
    old_phone = "15552122212"
    corrected_phone = "15552223333"

    original_id = module._initial_sms_message_id(12, message, old_phone, force_resend=False)
    assert original_id == module._initial_sms_message_id(
        12, message, corrected_phone, force_resend=False
    )
    corrected_id = module._initial_sms_message_id(
        12, message, corrected_phone, force_resend=True
    )
    assert corrected_id != original_id
    assert corrected_id != module._initial_sms_message_id(
        12, message, old_phone, force_resend=True
    )
    assert corrected_id == module._initial_sms_message_id(
        12, message, corrected_phone, force_resend=True
    )


def test_internal_initial_sms_returns_already_verified_without_sending(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 13, "phone": "555-212-2213"},
    )

    assert response.status_code == 200
    assert response.json()["status"] == "already_verified"
    assert sender.calls == []


def test_internal_initial_sms_rejects_legacy_artifact_rows(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[9503] = _row(
        phone="555-212-9503",
        first="Pilot",
        address="1948 W Amy Drive",
        stable_id="free-756ed1b86267dbac",
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 9503, "phone": "555-212-9503"},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "row_in_legacy_artifact_block"
    assert sender.calls == []


def test_internal_initial_sms_sends_when_verified_but_not_marked_sent(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)
    sheet.rows[16][27] = "zpid-2216"

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 16, "phone": "555-212-2216"},
    )

    assert response.status_code == 200
    assert response.json()["status"] == "queued"
    assert sender.calls[0]["row_idx"] == 16
    assert sender.calls[0]["stable_id"] == "zpid-2216"
    assert response.json()["stable_id"] == "zpid-2216"
    assert sheet.rows[16][7] == ""
    assert sheet.rows[16][22] == ""
    assert sheet.rows[16][42] == "x"


def test_internal_initial_sms_suppresses_duplicate_phone_elsewhere(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    prior = _row(
        phone="555-222-1717",
        sent="x",
        init_ts="2026-07-02T18:01:56-04:00",
        verified="x",
        first="Julia",
        address="116 Highland Ave",
    )
    prior[9] = "I do my own short sales."
    prior[10] = "R"
    sheet.rows[5] = prior
    sheet.rows[17] = _row(
        phone="555-222-1717",
        sent="",
        verified="",
        first="Julia",
        address="340 S 3rd Street #2",
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={
            "row": 17,
            "phone": "555-222-1717",
            "first": "Julia",
            "address": "340 S 3rd Street #2",
            "force_resend": True,
            "mark_codex_verified": True,
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "already_contacted_phone"
    assert body["existing_row"] == 5
    assert body["deleted_row"] == 17
    assert body["row_deleted"] is True
    assert sender.calls == []
    assert 17 not in sheet.rows


def test_internal_initial_sms_deletes_distinct_pilot_listing_with_duplicate_phone(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[5] = _row(
        phone="555-222-1717",
        email="agent@example.com",
        sent="x",
        init_ts="2026-07-02T18:01:56-04:00",
        verified="x",
        first="Julia",
        address="116 Highland Ave",
        city="Paterson",
        state="NJ",
        stable_id="12345678",
    )
    sheet.rows[17] = _row(
        phone="555-222-1717",
        email="agent@example.com",
        first="Julia",
        address="340 S 3rd Street #2",
        city="Paterson",
        state="NJ",
        stable_id="free-45bdcc53dd5c8ff3",
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 17, "phone": "555-222-1717", "force_resend": True},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "already_contacted_phone"
    assert body["existing_row"] == 5
    assert body["deleted_row"] == 17
    assert body["row_deleted"] is True
    assert sender.calls == []
    assert 17 not in sheet.rows


def test_internal_initial_sms_allows_explicit_prior_contact_reengagement(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[5] = _row(
        phone="555-222-1717",
        email="agent@example.com",
        sent="x",
        init_ts="2025-04-18T20:22:09-04:00",
        verified="x",
        first="Julia",
        address="116 Highland Ave",
    )
    sheet.rows[17] = _row(
        phone="555-222-1717",
        email="agent@example.com",
        first="Julia",
        address="340 S 3rd Street #2",
        stable_id="free-45bdcc53dd5c8ff3",
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={
            "row": 17,
            "phone": "555-222-1717",
            "force_resend": True,
            "allow_prior_contact_resend": True,
        },
    )

    assert response.status_code == 200
    assert response.json()["status"] == "queued"
    assert sender.calls[0]["row_idx"] == 17
    assert 5 in sheet.rows
    assert 17 in sheet.rows


def test_internal_initial_sms_still_deletes_same_pilot_listing_with_missing_suffix(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[5] = _row(
        phone="555-222-1717",
        email="agent@example.com",
        sent="x",
        init_ts="2026-07-02T18:01:56-04:00",
        verified="x",
        address="5056 Gandross Ln",
        city="Mount Dora",
        state="FL",
        stable_id="82413625",
    )
    sheet.rows[17] = _row(
        phone="555-222-1717",
        email="agent@example.com",
        address="5056 Gandross",
        city="Mount Dora",
        state="FL",
        stable_id="free-cf0f5d50945924df",
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 17, "phone": "555-222-1717", "force_resend": True},
    )

    assert response.status_code == 200
    assert response.json()["status"] == "already_contacted_phone"
    assert sender.calls == []
    assert 17 not in sheet.rows


def test_internal_initial_sms_deletes_later_duplicate_suppression_marker(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True, status_code=200, response_text="OK"),
    )
    later_duplicate = _row(
        phone="555-212-2212",
        sent="",
        init_ts="",
        verified="x",
        first="Alex",
        address="456 Later Duplicate",
    )
    later_duplicate[24] = "duplicate_phone_suppressed"
    later_duplicate[25] = (
        "2026-07-26T11:00:00-04:00: duplicate phone suppressed; "
        "same phone exists on Sheet1 row 12"
    )
    sheet.rows[17] = later_duplicate
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-initial-sms",
        headers={"authorization": "Bearer secret-token"},
        json={
            "row": 12,
            "phone": "555-212-2212",
            "first": "Alex",
            "address": "123 Main",
            "mark_codex_verified": True,
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "queued"
    assert body["deleted_duplicate_rows"] == [17]
    assert sender.calls[0]["row_idx"] == 12
    assert sheet.rows[12][7] == ""
    assert sheet.rows[12][42] == ""
    assert 17 not in sheet.rows


def test_initial_sms_queue_processes_pending_request_through_internal_send(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True, status_code=200, response_text="OK"),
    )
    queue = module._get_initial_sms_queue_ws()
    queue.rows[2] = [
        "lead-verifier-11-am-5971",
        "2026-10-02T15:31:00+00:00",
        "lead-verifier-11-am",
        json.dumps(
            {
                "row": 12,
                "phone": "555-212-2212",
                "first": "Alex",
                "address": "123 Main",
                "mark_codex_verified": True,
            },
            separators=(",", ":"),
        ),
        "pending",
        "",
        "",
        "",
        "",
    ]

    processed = module._process_initial_sms_queue(ignore_initial_hours=True)

    assert processed == 1
    assert sender.calls == [
        {
            "to": "15552122212",
            "message": APPROVED_OPENER.format(first="Alex", address="123 Main"),
            "sms_type": "initial",
            "row_idx": 12,
            "attempt": 1,
        }
    ]
    assert queue.rows[2][4] == "completed"
    result = json.loads(queue.rows[2][7])
    assert result["status"] == "queued"
    assert result["row"] == 12
    assert result["pending_row"] == 22
    assert queue.rows[2][8] == ""


def test_initial_sms_queue_marks_stale_pending_visible_without_dequeue(monkeypatch):
    monkeypatch.setenv("INITIAL_SMS_QUEUE_PENDING_ALERT_MINUTES", "5")
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    queue = module._get_initial_sms_queue_ws()
    queue.rows[2] = [
        "lead-verifier-2-pm-2026-10-07-row-6047-initial-sms",
        "2026-10-07T18:10:00+00:00",
        "lead-verifier-2-pm",
        json.dumps(
            {
                "row": 6047,
                "phone": "803-238-9572",
                "first": "Scarlett",
                "address": "318 Water Hickory Way",
                "mark_codex_verified": True,
                "force_resend": True,
            },
            separators=(",", ":"),
        ),
        "pending",
        "",
        "",
        "",
        "",
    ]

    alerted = module._mark_stale_initial_sms_queue_items(
        queue,
        now=datetime(2026, 10, 7, 18, 20, tzinfo=module.timezone.utc),
    )

    assert alerted == 1
    assert sender.calls == []
    assert queue.rows[2][4] == "pending"
    assert queue.rows[2][8].startswith("stale_pending_alerted:")
    assert "row=6047" in queue.rows[2][8]
    assert "phone=18032389572" in queue.rows[2][8]


def test_initial_sms_queue_records_failed_guard_without_sending(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    queue = module._get_initial_sms_queue_ws()
    queue.rows[2] = [
        "lead-verifier-11-am-bad-phone",
        "2026-10-02T15:31:00+00:00",
        "lead-verifier-11-am",
        json.dumps({"row": 12, "phone": "555-333-4444"}, separators=(",", ":")),
        "pending",
        "",
        "",
        "",
        "",
    ]

    processed = module._process_initial_sms_queue(ignore_initial_hours=True)

    assert processed == 1
    assert sender.calls == []
    assert queue.rows[2][4] == "failed"
    assert queue.rows[2][8] == "row_phone_mismatch"


def test_internal_followup_sms_requires_token(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-followup-sms",
        json={"phone": "555-212-2222", "message": "Custom follow-up"},
    )

    assert response.status_code == 403
    assert sender.calls == []


def test_internal_followup_sms_queues_outbox_without_marking_until_receipt(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True, status_code=200, response_text="OK"),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-followup-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"row": 12, "phone": "555-212-2212", "message": "Custom follow-up"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "queued"
    assert body["row"] == 12
    assert body["request_id"] == "render-followup-12"
    assert body["message_id"] == "followup-12-test"
    assert body["pending_row"] == 32
    assert body["outbound_persisted"] is False
    assert sender.calls == [
        {
            "to": "15552122212",
            "message": "Custom follow-up",
            "sms_type": "followup_queued",
            "row_idx": 12,
            "attempt": 1,
        }
    ]
    assert sheet.rows[12][7] == ""
    assert sheet.rows[12][8] == ""
    assert sheet.rows[12][11] == ""
    assert sheet.rows[12][14] == ""
    assert sheet.rows[12][22] == ""
    assert sheet.rows[12][42] == ""


def test_internal_followup_sms_for_form_lead_queues_outbox_without_gateway_send(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True, status_code=200, response_text="OK"),
    )
    client = TestClient(module.app)
    response = client.post(
        "/internal/send-followup-sms",
        headers={"authorization": "Bearer secret-token"},
        json={
            "prospect_id": "e1f3e796-ff41-4c8c-8991-da6ca179d988",
            "recommendation_key": "followup:v1:form-lead:1",
            "phone": "555-212-2212",
            "message": "Approved follow-up",
        },
    )

    assert response.status_code == 200
    assert response.json()["status"] == "queued"
    assert sender.calls == [{
        "to": "15552122212",
        "message": "Approved follow-up",
        "sms_type": "followup_queued",
        "row_idx": None,
        "attempt": 1,
        "prospect_id": "e1f3e796-ff41-4c8c-8991-da6ca179d988",
        "recommendation_key": "followup:v1:form-lead:1",
    }]


def test_internal_followup_sms_for_form_lead_requires_stable_identity(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)
    response = client.post(
        "/internal/send-followup-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"phone": "555-212-2212", "message": "Approved follow-up"},
    )
    assert response.status_code == 400
    assert sender.calls == []


def test_internal_crm_followup_status_reads_receipt_without_sending(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    seen = []
    class StatusResponse:
        status_code = 200
        def json(self):
            return {"ok": True, "status": "sent", "sent_at": "2026-09-30T13:00:00Z"}
    def fake_post(url, json, timeout):
        seen.append({"url": url, "body": json, "timeout": timeout})
        return StatusResponse()
    monkeypatch.setattr(module.requests, "post", fake_post)
    module.TASKER_TRANSPORT_HEALTH_URL = "https://script.example.test/exec"
    module.SMS_CHATBOT_ALLOWED_TOKEN = "test-transport-token"
    response = TestClient(module.app).post(
        "/internal/followup-sms-status",
        headers={"authorization": "Bearer secret-token"},
        json={"request_id": "render-crm-followup-0123456789abcdef01234567"},
    )
    assert response.status_code == 200
    assert response.json() == {"status": "sent", "sent_at": "2026-09-30T13:00:00Z", "error": ""}
    assert seen[0]["body"]["action"] == "get_crm_followup_sms_status"
    sheet_response = TestClient(module.app).post(
        "/internal/followup-sms-status",
        headers={"authorization": "Bearer secret-token"},
        json={"request_id": "render-followup-5890-e8df1acc217bc4f4"},
    )
    assert sheet_response.status_code == 200
    assert sheet_response.json()["status"] == "sent"
    assert sender.calls == []


def test_internal_followup_sms_rejects_empty_message(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/internal/send-followup-sms",
        headers={"authorization": "Bearer secret-token"},
        json={"phone": "555-212-2222", "message": "   "},
    )

    assert response.status_code == 400
    assert response.json()["detail"] == "empty_message"
    assert sender.calls == []


def test_sms_name_and_number_request_gets_public_contact_without_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Can you send me your name and number?",
            "message_id": "name-number-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is True
    assert body["reply_text"] == "My name is Yoni Kutler. You can call or text me at 404-300-9526 anytime."
    assert body["handoff_needed"] is False
    assert body["needs_review"] is False


def test_render_sms_personal_relevance_guard_uses_business_context(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    unknown = {"initial_text": "", "listing_address": "", "history_json": "[]"}
    assert module._sms_is_unrelated_personal(
        "Remember our basketball team back in school?", unknown,
    )
    assert module._sms_is_unrelated_personal("Loved an image", unknown)
    assert module._sms_is_unrelated_personal("Send me an email with more details", unknown)
    assert not module._sms_is_unrelated_personal("Can you help with this file?", unknown)
    assert not module._sms_is_unrelated_personal(
        "Great seeing you at the game. Can you help with my short sale?", unknown,
    )
    assert module._sms_is_unrelated_personal("Liked a photo of the listing", unknown)
    assert not module._sms_is_unrelated_personal(
        "Liked a photo of the listing. Can you help with the bank?", unknown,
    )
    with_reaction = {**unknown, "history_json": json.dumps([
        {"role": "agent", "text": "Liked a photo of the listing"},
    ])}
    assert module._sms_is_unrelated_personal("Sounds good", with_reaction)
    known = {**unknown, "listing_address": "123 Example Lane"}
    assert not module._sms_is_unrelated_personal("Send me an email with more details", known)
    campaign_only = {**unknown, "initial_text_sent": "I help with short sales."}
    assert not module._sms_is_unrelated_personal("Send me an email with more details", campaign_only)
    assert not module._sms_is_unrelated_personal("Our team would like to work with you", campaign_only)
    assert module._sms_is_present_service_interest("Our team would like to work with you")
    assert module._sms_is_unrelated_personal("Remember our team from the basketball season?", campaign_only)
    assert module._sms_is_unrelated_personal("Our team would like to work with you", unknown)
    prior_business = {**unknown, "history_json": json.dumps([
        {"role": "agent", "text": "I have a short sale question."},
    ])}
    assert not module._sms_is_unrelated_personal("Our team would like to work with you", prior_business)


def test_render_sms_personal_message_does_not_enter_sales_queue(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token", "action": "incoming_sms",
            "phone": "202-555-0100",
            "message": "Remember our basketball team back in school?",
            "message_id": "personal-synthetic-1",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is False
    assert body["handoff_needed"] is False
    assert body["reason"] == "Unrelated personal message; no sales action"
    assert sender.calls == []
    assert not any(row[CHATBOT_HEADERS.index("mailshake_status")] == "Y"
                   for row in sheet.rows.values() if len(row) == len(CHATBOT_HEADERS))


def test_render_sms_manual_takeover_image_reactions_do_not_alert(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][10] = "Y"
    client = TestClient(module.app)
    for index, message in enumerate(("Reacted to an image", "Liked a photo of the listing")):
        body = client.post("/sms-chatbot", data={
            "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
            "message": message, "message_id": f"image-reaction-{index}",
        }).json()
        assert body["reaction"] is True
        assert body["should_reply"] is False
        assert body["handoff_needed"] is False
    assert sender.calls == []
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][10] == "Y"

    mixed = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": "Reacted to an image. Can you call about the short sale?",
        "message_id": "image-reaction-question",
    }).json()
    assert mixed.get("reaction") is not True
    assert mixed["should_reply"] is False
    assert mixed["handoff_needed"] is True


def test_render_sms_legacy_unowned_personal_takeover_stays_silent(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][0] = ""
    sheet.rows[2][1] = ""
    sheet.rows[2][4] = ""
    sheet.rows[2][7] = ""
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][17] = json.dumps([
        {"role": "agent", "text": "Reminiscing our last World Series championship. Miss yall!"},
        {"role": "agent", "text": "Stop bitches! Guess I do not miss yall"},
    ])
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][10] = "R"
    client = TestClient(module.app)

    for index, message in enumerate((
        "Great times! Miss ya bitches.",
        "Laughed at Stop bitches! Guess I do not miss yall",
        "Sexy indeed!",
    )):
        body = client.post("/sms-chatbot", data={
            "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
            "message": message, "message_id": f"legacy-personal-{index}",
        }).json()
        assert body["reason"] == "Unrelated personal message; no sales action"
        assert body["should_reply"] is False
        assert body["handoff_needed"] is False

    assert sender.calls == []
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][10] == "R"


def test_render_sms_legacy_takeover_guard_preserves_business_and_opt_out(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][10] = "Y"
    client = TestClient(module.app)

    business = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": "Can you call about the short sale?", "message_id": "legacy-business-1",
    }).json()
    assert business["reason"] != "Unrelated personal message; no sales action"
    assert business["handoff_needed"] is True

    opt_out = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": "STOP", "message_id": "legacy-opt-out-1",
    }).json()
    assert opt_out["lead_status"] == "R"
    assert opt_out["reason"] == "Opt-out / stop request"


def test_render_sms_manual_takeover_text_reactions_do_not_alert(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][10] = "R"
    client = TestClient(module.app)
    for index, message in enumerate((
        "Reacted to Remember that old game? Good times!",
        "Reacted to Forget that game! Guess we grew up.",
        "Reacted with heart to That photo brought back memories.",
        "Reacted to Can you call about the listing?",
    )):
        body = client.post("/sms-chatbot", data={
            "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
            "message": message, "message_id": f"text-reaction-{index}",
        }).json()
        assert body["reaction"] is True
        assert body["should_reply"] is False
        assert body["handoff_needed"] is False
    assert sender.calls == []
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][10] == "R"

    mixed = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": 'Reacted to "Good to hear from you." Can you call about my short sale?',
        "message_id": "text-reaction-question",
    }).json()
    assert mixed.get("reaction") is not True
    assert mixed["handoff_needed"] is True
    comma_question = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": "Reacted to the photo, can you help with my listing?",
        "message_id": "text-reaction-comma-question",
    }).json()
    assert comma_question.get("reaction") is not True
    opt_out = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": 'Reacted to "Thanks for the update." STOP',
        "message_id": "text-reaction-stop",
    }).json()
    assert opt_out.get("reaction") is not True
    assert opt_out["lead_status"] == "R"


def test_sms_third_person_self_reference_fails_closed(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch, sender_result={"ok": True}
    )
    guarded = module._sms_enforce_first_person({
        "reply_text": "I'll have Yoni review your file.",
        "block_reply": False,
    })
    assert guarded["reply_text"] == ""
    assert guarded["block_reply"] is True
    assert guarded["handoff_needed"] is True
    assert guarded["handoff_type"] == "SPEAKER PERSPECTIVE REVIEW"
    assert module._sms_has_third_person_self_reference("My name is Yoni Kutler.") is False
    assert module._sms_has_third_person_self_reference("Email me at yoni@crispshortsales.com.") is False


def test_sms_name_and_number_rule_does_not_match_agent_sending_buyer_contact(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    assert module._sms_is_yoni_name_and_number_request(
        "I can send you the buyer's name and number tomorrow"
    ) is False


def test_sms_explicit_weekday_call_is_handed_off_and_persisted_as_scheduled(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)
    inbound = "Feel free to call me Monday. Today isn't a good day"

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "weekday-callback-1",
            "received_at": "2026-08-08T14:12:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert module._sms_is_scheduled_callback(inbound) is True
    assert module._sms_extract_scheduled_callback_reference(inbound) == "Monday"
    assert body["should_reply"] is False
    assert body["reply_text"] == ""
    assert body["handoff_needed"] is True
    assert body["call_booking_status"] == "scheduled_callback"
    assert body["callback_time"] == "Monday"
    assert sheet.rows[2][15] == "scheduled_callback"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][37] == "yes"
    assert sheet.rows[2][38] == "Monday"

    assert module._sms_is_scheduled_callback("Please don't call me Monday") is False
    assert module._sms_is_scheduled_callback("I have an open house Monday") is False
    assert module._sms_is_scheduled_callback("Call the lender Monday") is False
    assert module._sms_extract_scheduled_callback_reference("Not tomorrow, please call me Monday") == "Monday"


def test_sms_post_handoff_callback_update_persists_without_reply(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "interested_no_call"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][10] = "O"
    client = TestClient(module.app)
    inbound = "Afternoon on Monday would work better"

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "post-handoff-callback-update-1",
            "received_at": "2026-08-11T13:05:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is False
    assert body["handoff_needed"] is True
    assert body["reason"] == "Callback updated after human handoff"
    assert body["lead_status"] == "O"
    assert body["callback_updated"] is True
    assert body["alert_needed"] is True
    assert body["handoff_type"] == "CALLBACK UPDATE"
    assert sender.calls == []
    assert sheet.rows[2][10] == "O"
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][15] == "scheduled_callback"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][37] == "yes"
    assert sheet.rows[2][38] == "Monday Afternoon"


def test_sms_post_handoff_same_day_clock_callback_update_persists(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "interested_no_call"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][10] = "O"
    client = TestClient(module.app)
    inbound = "Probably around 3:00 today if that works"

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "post-handoff-sameday-clock-1",
            "received_at": "2026-09-08T10:25:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert module._sms_extract_same_day_callback_reference(inbound) == "Today Around 3:00"
    assert body["should_reply"] is False
    assert body["handoff_needed"] is True
    assert body["reason"] == "Callback updated after human handoff"
    assert body["lead_status"] == "O"
    assert body["callback_updated"] is True
    assert body["alert_needed"] is True
    assert body["handoff_type"] == "CALLBACK UPDATE"
    assert sender.calls == []
    assert sheet.rows[2][10] == "O"
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][15] == "scheduled_callback"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][37] == "yes"
    assert sheet.rows[2][38] == "Today Around 3:00"


def test_sms_declarative_callback_and_month_window_refinement_are_captured(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    first = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "We can talk sometime next week",
            "message_id": "declarative-callback-1",
        },
    )

    assert first.status_code == 200
    first_body = first.json()
    assert module._sms_is_scheduled_callback("We can talk sometime next week") is True
    assert module._sms_extract_scheduled_callback_reference("We can talk sometime next week") == "Next Week"
    assert first_body["should_reply"] is False
    assert first_body["call_booking_status"] == "scheduled_callback"
    assert first_body["callback_time"] == "Next Week"
    assert sheet.rows[2][37] == "yes"
    assert sheet.rows[2][38] == "Next Week"

    refinement = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Let's focus for the first week of September",
            "message_id": "declarative-callback-2",
        },
    )

    assert refinement.status_code == 200
    refinement_body = refinement.json()
    assert module._sms_extract_scheduled_callback_reference(
        "Let's focus for the first week of September"
    ) == "First Week Of September"
    assert refinement_body["should_reply"] is False
    assert refinement_body["callback_updated"] is True
    assert refinement_body["alert_needed"] is True
    assert refinement_body["handoff_type"] == "CALLBACK UPDATE"
    assert sheet.rows[2][38] == "First Week Of September"
    assert sender.calls == []


def test_sms_explicit_future_video_call_is_callback_but_third_party_meetings_are_not(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Lets connect via Zoom call next week",
            "message_id": "video-callback-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert module._sms_is_scheduled_callback("Lets connect via Zoom call next week") is True
    assert module._sms_extract_scheduled_callback_reference(
        "Lets connect via Zoom call next week"
    ) == "Next Week"
    assert body["should_reply"] is False
    assert body["call_booking_status"] == "scheduled_callback"
    assert body["callback_time"] == "Next Week"
    assert sheet.rows[2][37] == "yes"
    assert sheet.rows[2][38] == "Next Week"
    assert sender.calls == []

    for third_party_meeting in (
        "Lets connect with the lender via Zoom next week",
        "Lets meet with my client on video next week",
        "My client has a video meeting next week",
    ):
        assert module._sms_is_scheduled_callback(third_party_meeting) is False


def test_sms_post_handoff_repeated_callback_time_does_not_request_another_alert(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "scheduled_callback"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][38] = "Monday Afternoon"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Afternoon on Monday would work better",
            "message_id": "post-handoff-callback-repeat-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is False
    assert body["reason"] == "Callback timing repeated after human handoff"
    assert body["callback_updated"] is False
    assert body["alert_needed"] is False
    assert body["handoff_type"] == ""
    assert sender.calls == []


def test_sms_old_confirmed_closeout_replay_with_new_message_id_is_suppressed(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    inbound = "I have someone thank you"
    sheet.rows[2][9] = inbound
    sheet.rows[2][13] = "done"
    sheet.rows[2][17] = json.dumps(
        [
            {"role": "agent", "text": inbound, "ts": "2026-08-11T10:05:00-04:00"},
            {"role": "assistant", "text": "Understood - thanks for letting me know.", "ts": "2026-08-11T10:07:00-04:00"},
        ]
    )
    sheet.rows[2][20] = "first-message-id"
    sheet.rows[2][43] = "i have someone thank you"
    sheet.rows[2][44] = "2026-08-11T10:05:00-04:00"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "  I HAVE someone thank you  ",
            "message_id": "second-message-id",
            "received_at": "2026-08-12T10:18:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body.get("duplicate") is True
    assert body["should_reply"] is False
    assert sender.calls == []
    assert sheet.rows[2][20] == "first-message-id"
    assert sheet.rows[2][44] == "2026-08-11T10:05:00-04:00"


def test_sms_old_confirmed_not_short_sale_replay_with_new_message_id_is_suppressed(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    inbound = (
        "That was an input error and has been corrected - this is not a short sale - "
        "but appreciate your text."
    )
    sheet.rows[2][9] = inbound
    sheet.rows[2][13] = "done"
    sheet.rows[2][17] = json.dumps(
        [
            {"role": "agent", "text": inbound, "ts": "2026-08-14T17:14:00-04:00"},
            {
                "role": "assistant",
                "text": "Ahh, ok... thanks for letting me know. Good luck with your listing!",
                "ts": "2026-08-14T17:16:00-04:00",
            },
        ]
    )
    sheet.rows[2][20] = "randy-first-message-id"
    sheet.rows[2][43] = inbound

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "randy-replay-message-id",
            "received_at": "2026-08-15T08:07:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body.get("duplicate") is True
    assert body["should_reply"] is False
    assert sender.calls == []
    assert sheet.rows[2][20] == "randy-first-message-id"


def test_sms_unconfirmed_old_duplicate_is_reprocessed(monkeypatch):
    module, sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    inbound = "I have someone thank you"
    sheet.rows[2][9] = inbound
    sheet.rows[2][13] = "active"
    sheet.rows[2][17] = json.dumps(
        [{"role": "agent", "text": inbound, "ts": "2026-08-11T10:05:00-04:00"}]
    )
    sheet.rows[2][20] = "first-message-id"
    sheet.rows[2][43] = inbound
    sheet.rows[2][44] = "2026-08-11T10:05:00-04:00"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "second-message-id",
            "received_at": "2026-08-12T10:18:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body.get("duplicate") is not True
    assert sheet.rows[2][20] == "second-message-id"
    assert sheet.rows[2][44] == "2026-08-12T10:18:00-04:00"


def test_sms_callback_repeat_is_durably_suppressed(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    inbound = "Afternoon on Monday would work better"
    sheet.rows[2][9] = inbound
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "scheduled_callback"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][17] = json.dumps(
        [
            {"role": "agent", "text": inbound, "ts": "2026-08-11T10:05:00-04:00"},
            {"role": "assistant", "text": "Monday afternoon works.", "ts": "2026-08-11T10:06:00-04:00"},
        ]
    )
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][20] = "first-message-id"
    sheet.rows[2][38] = "Monday Afternoon"
    sheet.rows[2][43] = inbound.lower()
    sheet.rows[2][44] = "2026-08-11T10:05:00-04:00"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "second-message-id",
            "received_at": "2026-08-12T10:18:00-04:00",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body.get("duplicate") is True
    assert body["should_reply"] is False
    assert body["reason"] == "Durably handled inbound replay ignored"
    assert sender.calls == []
    assert sheet.rows[2][38] == "Monday Afternoon"
    assert sheet.rows[2][20] == "first-message-id"


def test_sms_new_callback_wording_remains_actionable(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    prior = "Afternoon on Monday would work better"
    row = {
        "last_inbound_text": prior,
        "ai_state": "handoff",
        "call_booking_status": "scheduled_callback",
        "callback_requested": "yes",
        "handoff_flag": "TRUE",
        "human_override": "TRUE",
        "history_json": json.dumps([{"role": "agent", "text": prior}]),
    }

    assert module._sms_is_durable_handled_duplicate(row, prior) is True
    assert module._sms_is_durable_handled_duplicate(row, "Monday at 3:00 PM would work better") is False


def test_sms_post_handoff_non_scheduling_context_alerts_owner_without_bot_reply(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "interested_no_call"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "I have an open house Monday",
            "message_id": "post-handoff-non-scheduling-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is False
    assert body["reason"] == "Substantive update received after human handoff"
    assert body["callback_updated"] is False
    assert body["alert_needed"] is True
    assert body["handoff_type"] == "HUMAN HANDOFF UPDATE"
    assert sheet.rows[2][37] == ""
    assert sheet.rows[2][38] == ""
    assert sender.calls == []


def test_sms_post_handoff_substantive_updates_request_one_owner_alert(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    row = {
        "human_override": "TRUE",
        "handoff_flag": "TRUE",
        "ai_state": "handoff",
        "mailshake_status": "Y",
    }

    for inbound in ["The company also wants our financials.", "Said the call was today."]:
        decision = module._sms_fast_decision(row, inbound)
        assert decision["block_reply"] is True
        assert decision["handoff_needed"] is True
        assert decision["alert_needed"] is True
        assert decision["handoff_type"] == "HUMAN HANDOFF UPDATE"

    courtesy = module._sms_fast_decision(row, "Thank you!")
    assert courtesy["handoff_needed"] is False
    assert courtesy["alert_needed"] is False


def test_sms_post_handoff_media_placeholder_preserves_state_and_routes_once(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "scheduled_callback"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][37] = "yes"
    sheet.rows[2][38] = "Monday at 3"
    client = TestClient(module.app)
    request = {
        "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
        "message": "Image", "message_id": "post-handoff-media-1",
    }
    response = client.post("/sms-chatbot", data=request)
    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is False
    assert body["alert_needed"] is True
    assert body["handoff_type"] == "HUMAN HANDOFF UPDATE"
    assert "review in Google Messages" in body["reason"]
    assert client.post("/sms-chatbot", data=request).json()["duplicate"] is True
    assert sheet.rows[2][15] == "scheduled_callback"
    assert sheet.rows[2][37:39] == ["yes", "Monday at 3"]
    assert sender.calls == []

    row = {"human_override": "TRUE", "listing_address": "123 Example Lane", "ai_state": "handoff"}
    for placeholder in [" VIDEO ", "Audio", "File"]:
        assert module._sms_fast_decision(row, placeholder)["alert_needed"] is True
    assert module._sms_fast_decision({**row, "listing_address": ""}, "Image")["alert_needed"] is False
    assert module._sms_fast_decision(
        {**row, "ai_state": "done", "mailshake_status": "R", "response_status": "STOP"}, "Image"
    )["alert_needed"] is False


def test_sms_automated_civic_and_unsubscribe_confirmations_are_suppressed(monkeypatch):
    module, _sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))

    assert module._sms_is_automated_promotional_sms(
        "Fair Fight: Check your voter registration at mvp.sos.ga.gov. Reply STOP to unsubscribe."
    ) is True
    assert module._sms_is_automated_promotional_sms(
        "You have successfully been unsubscribed. Reply START to resubscribe."
    ) is True
    assert module._sms_is_automated_promotional_sms(
        "I am registered to vote and have a short-sale listing question"
    ) is False
    assert module._sms_is_automated_promotional_sms(
        "Keisha needs one more push before Election Day. Can you chip in $1? https://example.org/donate"
    ) is True
    assert module._sms_is_automated_promotional_sms(
        "Ruth, Election Day is Nov 3. Confirm your voting record at https://didthey.vote -Did They Vote Stop to end"
    ) is True
    assert module._sms_is_automated_promotional_sms(
        "Vote for a stronger Georgia this November. Paid for by Powering Georgias Future IC STOP=END"
    ) is True
    assert module._sms_is_automated_promotional_sms(
        "The buyer pays the approved fee at closing for this short-sale listing. Paid for by buyer. STOP=END"
    ) is False
    commercial = "Hi Yoni, this is Alex with Acme Tree Service. We offer free estimates for trimming and removal. Call us today."
    assert module._sms_is_automated_promotional_sms(commercial) is True
    assert module._sms_is_automated_promotional_sms("Hi, this is Alex with Acme Tree Service.") is False
    assert module._sms_is_automated_promotional_sms("I need a tree service quote for my short-sale property.") is False

    client = TestClient(module.app)
    first = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+13074584077",
        "message": "Ruth, Election Day is Nov 3. See who voted: https://didthey.vote Stop to end",
        "message_id": "campaign-first",
    })
    followup = client.post("/sms-chatbot", data={
        "token": "secret-token", "action": "incoming_sms", "phone": "+13074584077",
        "message": "Thank you for your response. Have a good day.",
        "message_id": "campaign-followup",
    })
    assert first.json()["should_reply"] is False
    assert followup.json()["should_reply"] is False
    assert followup.json()["handoff_needed"] is False
    assert sender.calls == []


def test_sms_agent_promised_call_after_appointment_is_not_owner_callback(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Hey, I have an appointment at 10:30 and then I'll give you a call after."
    assert module._sms_is_self_initiated_deferred_contact(inbound) is True
    assert module._sms_is_scheduled_callback(inbound) is False
    decision = module._sms_fast_decision({}, inbound)
    assert decision.get("callback_requested", "") != "yes"
    assert decision.get("callback_time", "") == ""
    assert decision.get("handoff_needed", False) is False


def test_sms_courtesy_information_acknowledgment_is_not_a_contact_request(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Thank you for your information"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "courtesy-information-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert module._sms_is_courtesy_information_acknowledgment(inbound) is True
    assert module._sms_is_plain_contact_info_request(inbound) is False
    assert module._sms_is_plain_contact_info_request(
        "Please send me your contact information"
    ) is True
    assert body["should_reply"] is False
    assert body["reason"] == "Courtesy acknowledgment of information; no response needed"
    assert sheet.rows[2][10] == "N"
    assert sender.calls == []


def test_sms_terminal_rejection_closes_active_handoff_without_reply(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][10] = "Y"
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "scheduled_callback"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    sheet.rows[2][37] = "yes"
    sheet.rows[2][38] = "Tomorrow"
    inbound = (
        "I just don't think a buyer will go for this. "
        "They aren't going to pay extra for a short sale."
    )

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "terminal-rejection-after-handoff-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert module._sms_is_unmistakable_terminal_rejection(inbound) is True
    assert module._sms_is_unmistakable_terminal_rejection(
        "I don't think a buyer will pay extra. Can you explain the fee?"
    ) is False
    assert body["should_reply"] is False
    assert body["lead_status"] == "R"
    assert body["conversation_done"] is True
    assert body["handoff_needed"] is False
    assert body["reason"] == "Explicit rejection after human handoff; closed with no automated reply"
    assert sheet.rows[2][10] == "R"
    assert sheet.rows[2][13] == "done"
    assert sheet.rows[2][15] == "closed_no_interest"
    assert sheet.rows[2][16] == "FALSE"
    assert sheet.rows[2][19] == "FALSE"
    assert sheet.rows[2][37] == "no"
    assert sheet.rows[2][38] == ""
    assert sender.calls == []


def test_sms_reaction_to_latest_outbound_is_suppressed_before_processing(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    outbound = "Thanks for letting me know. Good luck with the listing!"
    sheet.rows[2][11] = outbound
    client = TestClient(module.app)

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": f"Liked “{outbound}”",
            "message_id": "reaction-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["reaction"] is True
    assert body["should_reply"] is False
    assert sheet.rows[2][17] == "[]"


def test_sms_reaction_matches_when_transport_drops_internal_apostrophe(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    outbound = "Ok, no problem. If anything changes, I'll be glad to help."
    inbound = "to “Ok, no problem. If anything changes, Ill be glad to help.”"

    assert module._sms_is_reaction_to_last_outbound(
        inbound,
        {"last_outbound_text": outbound},
    ) is True
    assert module._sms_is_reaction_to_last_outbound(
        "to schedule a call tomorrow",
        {"last_outbound_text": outbound},
    ) is False


def test_sms_standalone_flattened_reaction_ignores_transport_punctuation_loss(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    outbound = "Sure, I'll call you Wednesday around 1. Thanks!"
    row_obj = {
        "last_outbound_text": outbound,
        "human_override": "TRUE",
        "ai_state": "handoff",
        "handoff_flag": "TRUE",
        "call_booking_status": "scheduled_callback",
    }

    assert module._sms_is_reaction_to_last_outbound(
        "to Sure Ill call you Wednesday around 1 Thanks",
        row_obj,
    ) is True


def test_sms_delayed_reaction_fragment_matches_prior_bot_reply(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    prior_reply = (
        "I don't provide general transaction coordination. "
        "I handle the lender-side short-sale paperwork, calls, follow-up, "
        "and negotiations through approval."
    )
    sheet.rows[2][11] = "Ok, no problem. Please keep me in mind."
    sheet.rows[2][17] = json.dumps([{"role": "assistant", "text": prior_reply}])
    row_obj = {
        "last_outbound_text": sheet.rows[2][11],
        "history_json": sheet.rows[2][17],
    }

    assert module._sms_is_reaction_to_last_outbound(f"to {prior_reply}", row_obj) is True
    assert module._sms_is_reaction_to_last_outbound(
        f"to {prior_reply} Can you call me?", row_obj
    ) is False

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": f"to {prior_reply}",
            "message_id": "reaction-delayed-1",
        },
    )

    assert response.status_code == 200
    assert response.json()["reaction"] is True
    assert response.json()["should_reply"] is False
    assert sender.calls == []


def test_sms_coalesced_reaction_fragments_are_suppressed(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    outbound = "Thanks for letting me know. Good luck with the listing!"
    inbound = f"Liked “{outbound}” to “{outbound}”"

    assert module._sms_is_reaction_to_last_outbound(
        inbound,
        {"last_outbound_text": outbound},
    ) is True
    assert module._sms_is_reaction_to_last_outbound(
        f"Liked “{outbound}” to “Please call me”",
        {"last_outbound_text": outbound},
    ) is False

    sheet.rows[2][11] = outbound
    client = TestClient(module.app)
    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "reaction-coalesced-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["reaction"] is True
    assert body["should_reply"] is False
    assert sheet.rows[2][17] == "[]"


def test_sms_flattened_loved_courtesy_reaction_is_suppressed(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    outbound = "Thanks, I appreciate it. Feel free to reach out if a short sale comes up."
    inbound = f"Loved {outbound} thank you to {outbound}"
    assert module._sms_is_reaction_to_last_outbound(
        inbound,
        {"last_outbound_text": outbound},
    ) is True
    assert module._sms_is_reaction_to_last_outbound(
        f"Loved {outbound} thank you to Can you call me tomorrow?",
        {"last_outbound_text": outbound},
    ) is False


def test_sms_unquoted_doubled_liked_reaction_is_suppressed_without_hiding_novel_text(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    outbound = "Thank you for getting back to me. If you ever need short sale help, please keep me in mind."
    assert module._sms_is_reaction_to_last_outbound(
        f"Liked {outbound} to {outbound}",
        {"last_outbound_text": outbound},
    ) is True
    assert module._sms_is_reaction_to_last_outbound(
        f"Liked {outbound} to Can you call me tomorrow?",
        {"last_outbound_text": outbound},
    ) is False


def test_sms_self_duplicate_reaction_without_last_outbound_is_suppressed(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][11] = ""
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    inbound = "Loved Yes I can do that. Ill update the invite to Yes I can do that. Ill update the invite"
    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "reaction-self-duplicate-1",
        },
    )
    body = response.json()
    assert body["reaction"] is True
    assert body["should_reply"] is False
    assert module._sms_is_self_duplicate_reaction_artifact(inbound) is True
    assert module._sms_is_self_duplicate_reaction_artifact(
        "Loved Yes I can do that to Please call me tomorrow"
    ) is False
    assert sender.calls == []


def test_sms_post_opt_out_interest_alerts_once_without_reply_or_reopening(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][9] = "STOP"
    sheet.rows[2][10] = "R"
    sheet.rows[2][12] = "Opt-out / stop request"
    sheet.rows[2][13] = "done"
    sheet.rows[2][15] = "closed_no_interest"
    sheet.rows[2][16] = "FALSE"
    sheet.rows[2][19] = "TRUE"
    client = TestClient(module.app)
    first = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Shoot me the info and I'll review",
            "message_id": "post-opt-out-interest-1",
        },
    ).json()
    assert first["should_reply"] is False
    assert first["handoff_needed"] is True
    assert first["handoff_type"] == "POST-OPT-OUT RENEWED INTEREST"
    assert sheet.rows[2][10] == "R"
    assert sheet.rows[2][13] == "done"
    assert sheet.rows[2][15] == "closed_no_interest"
    assert sheet.rows[2][19] == "TRUE"
    second = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Please send the information",
            "message_id": "post-opt-out-interest-2",
        },
    ).json()
    assert second["should_reply"] is False
    assert second["handoff_needed"] is False
    assert sender.calls == []


def test_sms_post_opt_out_regulatory_notice_stays_silent_and_routes_compliance(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][29] = "yes"
    sheet.rows[2][30] = "voice_call_1_due"
    sheet.rows[2][31] = "2026-11-02T14:15:00Z"
    sheet.rows[2][37] = "yes"
    sheet.rows[2][38] = "Tomorrow"
    client = TestClient(module.app)

    stop = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "STOP",
            "message_id": "legal-stop-1",
        },
    ).json()
    assert stop["should_reply"] is False
    assert stop["lead_status"] == "R"
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][29] == ""
    assert sheet.rows[2][30] == ""
    assert sheet.rows[2][31] == ""
    assert sheet.rows[2][37] == "no"
    assert sheet.rows[2][38] == ""

    complaint = (
        "The unsolicited commercial communication has been identified as violating the "
        "Telephone Consumer Protection Act and has been reported to the FCC and FTC."
    )
    notice = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": complaint,
            "message_id": "legal-stop-2",
        },
    ).json()
    assert notice["should_reply"] is False
    assert notice["handoff_needed"] is True
    assert notice["handoff_type"] == "COMPLIANCE / LEGAL NOTICE"
    assert notice["lead_status"] == "R"
    assert sheet.rows[2][10] == "R"
    assert sheet.rows[2][12] == "Opt-out retained; regulatory/legal notice owner alert recorded"
    assert sheet.rows[2][13] == "done"
    assert sheet.rows[2][16] == "FALSE"
    assert sheet.rows[2][19] == "TRUE"
    assert sender.calls == []

    duplicate = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "This TCPA violation was reported to the FCC.",
            "message_id": "legal-stop-3",
        },
    ).json()
    assert duplicate["should_reply"] is False
    assert duplicate["handoff_needed"] is False
    assert duplicate["handoff_type"] == ""


@pytest.mark.parametrize(("message", "expected"), [
    ("can we talk at 430pm?", "4:30 pm"),
    ("Hi Yes, can you call me around 3.30?", "around 3:30"),
])
def test_sms_compact_same_day_callback_is_persisted_before_reply_cap(monkeypatch, message, expected):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][18] = "3"
    sheet.rows[2][29] = "yes"
    sheet.rows[2][30] = "voice_call_2_due"
    sheet.rows[2][31] = "2026-09-22T13:00:00Z"
    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": message,
            "message_id": "compact-callback-at-cap-1",
            "received_at": "2026-09-20T12:24:00-04:00",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["reason"] == "Scheduled callback timing captured before handoff"
    assert body["should_reply"] is False
    assert body["reply_text"] == ""
    assert body["handoff_needed"] is True
    assert body["call_booking_status"] == "scheduled_callback"
    assert body["callback_time"] == expected
    assert sheet.rows[2][37] == "yes"
    assert sheet.rows[2][38] == expected
    assert sheet.rows[2][29] == ""
    assert sheet.rows[2][30] == ""
    assert sheet.rows[2][31] == ""
    assert sender.calls == []
    assert module._sms_extract_same_day_callback_reference("can we talk at 1360pm?") == ""
    assert module._sms_is_scheduled_callback("can we talk at 1360pm?") is False
    assert module._sms_extract_same_day_callback_reference("call me at 9109653013") == ""
    assert module._sms_complete_callback_reference("Call me tomorrow after 3.30 PM Eastern") == "Tomorrow after 3:30 PM Eastern"
    for text in ("The fee is $3.30", "Call me about the $3.30 fee", "Call me about version 3.30.1", "Can you call me around 3.90?"):
        assert "3:30" not in module._sms_complete_callback_reference(text)
        assert "3:90" not in module._sms_complete_callback_reference(text)


def test_sms_compound_opt_outs_are_suppressed_without_false_positive(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    for inbound in [
        "Stop. Already have a company.",
        "Please remove my info",
        "Thanks for inquiring but I'm going to work this deal on my own. Stop",
    ]:
        decision = module._sms_fast_decision({}, inbound)
        assert decision["lead_status"] == "R"
        assert decision["conversation_done"] is True
        assert decision["block_reply"] is True
        assert decision["reply_text"] == ""

    assert module._sms_is_opt_out("Please stop by the office tomorrow") is False
    assert module._sms_is_opt_out("We need to stop foreclosure tomorrow") is False


def test_sms_client_consultation_stays_active_and_gets_acknowledgement(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "Let me chat with my client because I think it's best that somebody handled that "
        "on her behalf I will get back to you."
    )

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_client_consultation_interest(inbound) is True
    assert decision["lead_status"] == "Y"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["reply_text"] == module._sms_client_consultation_reply()
    assert module._sms_is_client_consultation_interest(
        "Let me ask my client, but no thanks, we already have someone"
    ) is False


def test_sms_timeline_question_gets_approved_60_to_90_day_reply(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, "How many days does lender approval take for short sales?")

    assert module._sms_is_short_sale_timeline_question("What is the minimum time to stop foreclosure?") is True
    assert decision["reply_text"] == module.SHORT_SALE_TIMELINE_REPLY
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["handoff_type"] == ""

    urgent = module._sms_fast_decision({}, "What is the minimum time to stop foreclosure?")
    assert urgent["reply_text"] == ""
    assert urgent["lead_status"] == "Y"
    assert urgent["handoff_needed"] is True
    assert urgent["block_reply"] is True
    assert urgent["handoff_type"] == "URGENT AUCTION REVIEW"
    assert urgent["callback_time"] == ""
    assert urgent["call_booking_status"] == "interested_no_call"
    assert urgent["clear_callback"] is True
    assert module._sms_should_reply(urgent, 0) is False
    assert module._sms_should_reply(urgent, 3) is False


def test_sms_mixed_timeline_and_unsupported_stats_still_hands_off(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    inbound = "What is your success rate and average closing timeline?"
    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_short_sale_timeline_question(inbound) is True
    assert module._sms_is_unsupported_performance_stats_question(inbound) is True
    assert decision["reply_text"] == ""
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True


def test_sms_fee_and_recent_closing_count_answer_known_facts_before_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    inbound = "What's the fee and who pays it? How many short sales have you closed in 6 months?"
    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_unsupported_performance_stats_question(inbound) is False
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is False
    assert decision["reply_text"] == f"{APPROVED_SPECIFIC_FEE_REPLY} {APPROVED_CLOSED_COUNT_ADMISSION}"
    assert decision["handoff_type"] == "STATS QUESTION"
    assert decision["send_reply_before_handoff"] is True
    assert decision["bypass_reply_cap"] is False
    assert decision["response_id"] == "fee_specific"
    assert "15 years" in decision["reply_text"]
    assert "confident I can get your deal closed" not in decision["reply_text"]
    assert module._sms_should_reply(decision, 2) is True
    assert module._sms_should_reply(decision, 3) is False


def test_sms_generic_how_it_works_and_fee_are_answered_together(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, "Hi how does it work ? Who pays you ?")

    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert "lender-side paperwork" in decision["reply_text"]
    assert "buyer" in decision["reply_text"].lower()
    assert APPROVED_SPECIFIC_FEE_REPLY in decision["reply_text"]
    assert decision["reason"] == "Answered a bounded two-question inbound message"


def test_sms_experience_questions_share_the_approved_response(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    for inbound in (
        "How long have you been doing short sales?",
        "What is your track record with short sales?",
    ):
        decision = module._sms_fast_decision({}, inbound)
        assert decision["reply_text"] == APPROVED_EXPERIENCE_REPLY
        assert decision["handoff_needed"] is False
        assert decision["block_reply"] is False
        assert decision["response_id"] == "experience"

    count = module._sms_fast_decision({}, "How many short sales have you closed?")
    assert count["reply_text"] == APPROVED_CLOSED_COUNT_ADMISSION
    assert count["handoff_needed"] is True
    assert count["block_reply"] is False
    assert count["handoff_type"] == "STATS QUESTION"
    assert count["send_reply_before_handoff"] is True
    assert count["response_id"] != "experience"
    assert "15 years" in count["reply_text"]
    assert module._sms_should_reply(count, 2) is True
    assert module._sms_should_reply(count, 3) is False

    anaphoric = module._sms_fast_decision({}, "Sounds interesting. How many have you done?")
    assert anaphoric["reply_text"] == APPROVED_CLOSED_COUNT_ADMISSION
    assert anaphoric["handoff_needed"] is True
    assert anaphoric["handoff_type"] == "STATS QUESTION"

    monkeypatch.setattr(module, "SMS_VERIFIED_CLOSED_COUNT", 247)
    configured = module._sms_fast_decision({}, "How many have you done?")
    assert configured["reply_text"] == "I've completed 247 short sales."
    assert configured["handoff_needed"] is False
    assert configured["handoff_type"] == ""


def test_sms_unanswered_substantive_question_fails_closed_to_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_ensure_question_disposition(
        module._sms_decision(lead_status="Y", block_reply=True),
        "Can you explain that part?",
    )

    assert decision["reply_text"] == ""
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True
    assert decision["handoff_type"] == "UNANSWERED QUESTION REVIEW"

    closed_decision = module._sms_ensure_question_disposition(
        module._sms_decision(lead_status="R", conversation_done=True, block_reply=True),
        "What do you charge?",
    )
    assert closed_decision["handoff_needed"] is True
    assert closed_decision["block_reply"] is True


def test_sms_existing_crisp_client_exits_marketing_for_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "I already have an active Crisp portal and am set up with Yoni."

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_existing_crisp_relationship(inbound) is True
    assert decision["lead_status"] == "R"
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True
    assert decision["reply_text"] == ""
    assert module._sms_is_existing_crisp_relationship(
        "I already have someone handling it"
    ) is False
    assert module._sms_is_existing_crisp_relationship(
        "What company are you with?"
    ) is False

    generic_current_help = (
        "Hi Yoni, thank you for following up! I currently have someone assisting me with the short sale process "
        "for this property, but I appreciate you reaching out. I'll definitely keep your information for future "
        "short sale opportunities."
    )
    generic_decision = module._sms_fast_decision({}, generic_current_help)
    assert module._sms_is_existing_crisp_relationship(generic_current_help) is False
    assert generic_decision["lead_status"] == "O"
    assert generic_decision["conversation_done"] is True
    assert generic_decision["handoff_needed"] is False
    assert generic_decision["block_reply"] is False
    assert generic_decision["reply_text"].startswith("Thanks, I appreciate it.")

    assert module._sms_is_existing_crisp_relationship(
        "Hi Yoni, I am currently working with you on this short sale."
    ) is True


def test_sms_current_listing_crisp_relationship_pauses_automation(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    for inbound in (
        "It’s me Yoni. We’re already working together on this one!",
        "Hi Yoni, I'm already working with you on this listing. Can you email me an update?",
        "We've been working with Crisp on this file. It's already under contract.",
    ):
        decision = module._sms_build_decision({}, inbound)
        assert decision["lead_status"] == "R"
        assert decision["handoff_type"] == "EXISTING CRISP CLIENT"
        assert decision["alert_needed"] is True
        assert decision["handoff_needed"] is True
        assert decision["block_reply"] is True
        assert decision["reply_text"] == ""

    for inbound in (
        "We're already working together with another negotiator on this listing.",
        "We're already working together on a different listing.",
        "We're already working together on this one?",
        "If we're already working together on this one, can you check?",
        "We're looking forward to working together on this listing.",
    ):
        assert not module._sms_is_current_listing_crisp_relationship(module._sms_rejection_text(inbound))

    opt_out = module._sms_fast_decision({}, "We're already working together on this one. Stop.")
    assert opt_out["reason"] == "Opt-out / stop request"
    assert opt_out["handoff_needed"] is False


def test_sms_not_short_sale_closeout_suppresses_same_topic_continuations(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "ai_state": "done",
        "mailshake_status": "R",
        "conversation_summary": "Not actually a short sale / changed listing",
    }

    for inbound in [
        "I have cloned the listing it must have carried over",
        "It's a probate.",
        "Thanks for bringing it to my attention",
    ]:
        decision = module._sms_fast_decision(row, inbound)
        assert decision["lead_status"] == "R"
        assert decision["conversation_done"] is True
        assert decision["block_reply"] is True
        assert decision["reply_text"] == ""

    assert module._sms_is_post_closeout_not_short_sale_continuation(
        "Can you help with probate?", row
    ) is False
    assert module._sms_is_post_closeout_not_short_sale_continuation(
        "Please send me your contact information", row
    ) is False


def test_sms_covered_but_relationship_open_closes_as_non_hot_without_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "conversation_summary": "Already represented / handled",
        "response_status": "I already have a negotiator",
        "history_json": json.dumps([{"role": "agent", "text": "I already have a negotiator"}]),
    }

    keep_info = module._sms_fast_decision(row, "Great to know. I'll keep your info")
    assert keep_info["lead_status"] == "O"
    assert keep_info["conversation_done"] is True
    assert keep_info["handoff_needed"] is False
    assert keep_info["block_reply"] is False

    apostrophe_stripped = module._sms_fast_decision(
        row,
        "Ill definitely keep your information for future short sale opportunities",
    )
    assert apostrophe_stripped["lead_status"] == "O"
    assert apostrophe_stripped["conversation_done"] is True
    assert apostrophe_stripped["handoff_needed"] is False

    common_typo = module._sms_fast_decision(
        {},
        "We are working with someone right now but I will keep you contact in case anything changes",
    )
    assert common_typo["lead_status"] == "O"
    assert common_typo["conversation_done"] is True
    assert common_typo["handoff_needed"] is False
    assert common_typo["call_booking_status"] == "warm_future_interest"

    brian_exact = module._sms_fast_decision(
        {},
        "Thank you for reaching out. I have an attorney that handles that for me now but I will hold on to your information in case something changes.",
    )
    assert brian_exact["lead_status"] == "O"
    assert brian_exact["conversation_done"] is True
    assert brian_exact["handoff_needed"] is False
    assert brian_exact["call_booking_status"] == "warm_future_interest"

    network_add = module._sms_fast_decision(
        row,
        "Sounds good! I'll add you to my network",
    )
    assert network_add["lead_status"] == "O"
    assert network_add["conversation_done"] is True
    assert network_add["handoff_needed"] is False
    assert network_add["call_booking_status"] == "warm_future_interest"
    assert network_add["reply_text"] == "Thanks, I appreciate it. Feel free to reach out if a short sale comes up."

    reciprocal = module._sms_fast_decision(
        row,
        "If you have clients looking for a great agent, keep me in mind as well!",
    )
    assert reciprocal["lead_status"] == "O"
    assert reciprocal["conversation_done"] is True
    assert reciprocal["handoff_needed"] is False
    assert reciprocal["reply_text"] == "Absolutely - thanks. I'll keep you in mind, too."

    assert module._sms_is_relationship_only_after_existing_coverage(
        "Can you call me about the next short sale?", row
    ) is False


def test_sms_historical_experience_does_not_close_undecided_current_file(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "So I've not decided which direction I'm gonna go on this. I have handled them on many "
        "occasions though that was during the great recession so I have not decided which direction "
        "but I'll keep your information"
    )
    decision = module._sms_fast_decision({}, inbound)
    assert module._sms_is_current_file_decision_undecided(inbound) is True
    assert decision["lead_status"] == "Y"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False
    assert "lender paperwork, follow-up, and negotiations on this file" in decision["reply_text"]
    assert "Would it help to see what I'd need to get started?" in decision["reply_text"]

    covered_text = (
        "I already have an attorney handling this file, but I haven't decided whether I should keep your information."
    )
    covered = module._sms_fast_decision({}, covered_text)
    assert module._sms_is_current_file_decision_undecided(covered_text) is False
    assert covered["lead_status"] == "O"
    assert covered["conversation_done"] is True


def test_sms_numbered_web_survey_is_suppressed_without_human_false_positive(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    automated = (
        "Hi, I am Eva with Web Surveys. We are polling GA residents. "
        "Can you answer a quick poll? 1) Yes 2) No (or QUIT)"
    )
    decision = module._sms_fast_decision({}, automated)
    assert module._sms_is_automated_promotional_sms(automated) is True
    assert decision["block_reply"] is True
    assert decision["handoff_needed"] is False
    assert decision["preserve_existing_state"] is True
    assert module._sms_is_automated_promotional_sms(
        "I am surveying the property. 1) Vacant 2) Occupied"
    ) is False


def test_sms_exact_final_courtesy_does_not_reopen_closed_conversation(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    assert module._sms_is_final_courtesy("Will do. Thanks for reaching out.") is True
    assert module._sms_is_final_courtesy("Will do, and thank you!") is True
    assert module._sms_is_final_courtesy("Thx!") is True
    assert module._sms_is_exact_thx_courtesy("Thx!") is True
    assert module._sms_is_exact_thx_courtesy("Thx, can you call me?") is False
    assert module._sms_is_substantive_followup("Will do. Thanks for reaching out.") is False
    assert module._sms_is_final_courtesy("Will do. Thanks for reaching out. Can you send your website?") is False
    assert module._sms_is_final_courtesy("Will do, and can you send the website?") is False


def test_sms_exact_thx_is_suppressed_without_takeover(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, "Thx!")
    assert decision["block_reply"] is True
    assert decision["handoff_needed"] is False
    assert decision["preserve_existing_state"] is True


def test_sms_untimed_explicit_callback_is_call_now_without_invented_time(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, "Hello can you call me at 9109653013")
    assert decision["reply_text"] == "Perfect, thanks."
    assert decision["handoff_needed"] is True
    assert decision["call_booking_status"] == "call_now"
    assert decision["callback_time"] == ""
    assert decision["handoff_type"] == "CALL REQUESTED"
    assert module._sms_is_untimed_explicit_callback("Can you call me tomorrow at 3 PM?") is False
    assert module._sms_is_untimed_explicit_callback("If I need help, can you call me?") is False
    assert module._sms_is_untimed_explicit_callback("I will call you") is False


@pytest.mark.parametrize(
    "inbound",
    [
        "I'm using Agent Equator. Bank never responds.",
        "Can you help on Equator?",
        "The lender is managing the short sale in Equator.",
    ],
)
def test_sms_equator_mentions_get_the_approved_portal_expertise_reply(monkeypatch, inbound):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, inbound)

    assert decision["reply_text"] == module.EQUATOR_PORTAL_REPLY
    assert decision["lead_status"] == "Y"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["bypass_reply_cap"] is True


def test_sms_ramona_equator_location_and_fee_questions_receive_one_complete_answer(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "Are you local to this area? I did pay somebody one last year to help with a short sale. "
        "They took 2% and they didn't do a thing. I did all the work, so not sure I can check out "
        "your company and how do you make your money. This system goes to Equator. You're welcome "
        "to tell me more."
    )

    decision = module._sms_fast_decision({}, inbound)

    assert decision["reply_text"] == " ".join([
        APPROVED_SPECIFIC_FEE_REPLY,
        "I'm based in Atlanta and work nationwide. The lender-side short sale work is handled remotely.",
        "https://www.crispshortsales.com. You can also find reviews from agents and homeowners on Google.",
        APPROVED_FAILED_PROVIDER_REPLY,
        "I'm familiar with Equator and can help manage the lender-side tasks and communication.",
    ])
    assert "based in Atlanta and work nationwide" in decision["reply_text"]
    assert "familiar with Equator" in decision["reply_text"]
    assert APPROVED_SPECIFIC_FEE_REPLY in decision["reply_text"]
    assert "www.crispshortsales.com" in decision["reply_text"]
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["bypass_reply_cap"] is True


def test_sms_compound_service_request_answers_all_safe_items_before_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "Can you send me your agent agreement/service agreement, your buyer-paid fee schedule, and an outline "
        "of exactly what your team handles from submission through approval/closing? I'd also like to know how "
        "you handle Equator files and foreclosure deadlines."
    )

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_compound_service_request(inbound) is True
    assert decision["reply_text"] == module._sms_compound_service_request_reply(inbound)
    assert "Equator" in decision["reply_text"]
    assert "buyer pays a flat fee" in decision["reply_text"]
    assert "agreement and fee schedule" in decision["reply_text"]
    assert "foreclosure deadline" in decision["reply_text"]
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is False
    assert decision["send_reply_before_handoff"] is True
    assert decision["bypass_reply_cap"] is True
    assert len(decision["reply_text"]) < 500


def test_sms_compound_compliance_request_identifies_yoni_boundary(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Can you send your service agreement, and are you licensed to do this in Florida?"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_compound_service_request(inbound) is True
    assert "send the current agreement" in decision["reply_text"]
    assert "answer the licensing or compliance question directly" in decision["reply_text"]
    assert decision["handoff_needed"] is True
    assert decision["send_reply_before_handoff"] is True


@pytest.mark.parametrize(
    "inbound",
    [
        "Why do you think this is a short sale?",
        "What made you think it was a short sale?",
        "Why was this marked as a short sale?",
        "What gave you the impression this is a short sale?",
        "Why do you think this is a short sale, and can you email me?",
        "What would make you think it would be a short sale? Maybe you know something I don't?",
        "What triggered you to reach out? I believe the only lien is about $150k.",
    ],
)
def test_sms_source_challenge_uses_brief_apology_and_closes(monkeypatch, inbound):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {"initial_text": "I noticed your listing may be a potential short sale."}

    decision = module._sms_fast_decision(row, inbound)

    assert decision["lead_status"] == "R"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["reply_text"] == "I'm sorry, I thought I saw it in the listing but I may have misread it."


def test_sms_source_challenge_without_stored_trigger_uses_same_apology(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, "What triggered you to reach out?")

    assert decision["reply_text"] == "I'm sorry, I thought I saw it in the listing but I may have misread it."
    assert decision["lead_status"] == "R"
    assert decision["conversation_done"] is True


def test_sms_future_buyer_recontact_closes_warm_without_takeover(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "So let you know when I eventually get a buyer?"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_future_buyer_recontact(inbound) is True
    assert decision["lead_status"] == "O"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["call_booking_status"] == "warm_future_interest"
    assert decision["reply_text"] == module._sms_future_buyer_recontact_reply()
    assert module._sms_is_future_buyer_recontact(
        "Let you know when I get a buyer; can you call me tomorrow?"
    ) is False


def test_sms_natural_tomorrow_callback_and_third_party_negative(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Let's set up a time to talk tomorrow. Let me know what time works best for you."

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_scheduled_callback(inbound) is True
    assert module._sms_extract_scheduled_callback_reference(inbound) == "Tomorrow"
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is False
    assert decision["reply_text"] == "Perfect, thanks."
    assert decision["call_booking_status"] == "scheduled_callback"
    assert decision["callback_time"] == "Tomorrow"
    assert module._sms_is_scheduled_callback("Let's talk to the lender tomorrow") is False


def test_sms_future_callback_outranks_unavailable_right_now(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Lets talk tomorrow im out right now with family"

    decision = module._sms_fast_decision({}, inbound, "9-26-26 18.55")

    assert module._sms_is_future_callback_while_unavailable_now(inbound) is True
    assert decision["call_booking_status"] == "scheduled_callback"
    assert decision["callback_time"] == "September 27, 2026"
    assert decision["handoff_needed"] is True
    assert decision["handoff_type"] == "SCHEDULED CALLBACK"
    assert decision["reply_text"] == "No problem. What time September 27, 2026 works best for a quick call?"
    assert module._sms_is_future_callback_while_unavailable_now("I'm free right now") is False
    assert module._sms_is_future_callback_while_unavailable_now("Call me now") is False


def test_sms_karla_future_day_and_lisa_compound_fee_regressions(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    callback = module._sms_fast_decision(
        {}, "I'm in class right now but tomorrow we can talk", "9-29-26 17.23"
    )
    assert callback["call_booking_status"] == "scheduled_callback"
    assert callback["callback_time"] == "September 30, 2026"

    fee = module._sms_question_priority_decision(
        {},
        "What is your flat buyer-paid fee, and is that the total fee regardless of how long the short-sale negotiation takes?",
    )
    assert APPROVED_SPECIFIC_FEE_REPLY in fee["reply_text"]
    assert "does not increase" in fee["reply_text"]
    assert "60-90 days" in fee["reply_text"]


def test_sms_call_interest_after_takeover_alerts_owner_without_bot_reply(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "ai_state": "done",
        "mailshake_status": "R",
        "call_booking_status": "closed_no_interest",
        "human_override": "TRUE",
    }
    inbound = "I would be interested to have a call to see how your services differ from theirs."

    decision = module._sms_fast_decision(row, inbound)

    assert module._sms_is_phone_call_interest(inbound) is True
    assert decision["lead_status"] == "R"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is True
    assert decision["alert_needed"] is True
    assert decision["block_reply"] is True
    assert decision["reason"] == "Substantive update received after human handoff"

    service_interest = module._sms_fast_decision(
        row,
        "I am interested in your services and would like to learn more.",
    )
    assert module._sms_is_present_service_interest(
        "I am interested in your services and would like to learn more."
    ) is True
    assert service_interest["handoff_needed"] is True
    assert service_interest["alert_needed"] is True
    assert service_interest["block_reply"] is True
    assert service_interest["reason"] == "Substantive update received after human handoff"
    assert module._sms_is_present_service_interest(
        "No thanks, but I will keep your information in mind for the future."
    ) is False


def test_sms_company_question_outranks_existing_coverage_closeout(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "I already have an attorney. What company are you so I can let my attorney know?"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_company_identity_question(inbound) is True
    assert module._sms_has_existing_coverage(inbound) is True
    assert decision["lead_status"] == "O"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["reply_text"].startswith("I'm with Crisp Short Sales.")
    assert decision["reason"] == "Answered company question before generic coverage language"


def test_sms_seller_buyer_representation_is_not_processor_coverage(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "Im handling both the Seller and Buyer side. You are more than welcome to submit offers. "
        "The sooner this sells the better."
    )
    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_seller_buyer_representation_only(inbound) is True
    assert module._sms_has_existing_coverage(inbound) is False
    assert decision["lead_status"] == "Y"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False
    assert "don't represent a buyer or submit offers" in decision["reply_text"]

    actual_coverage = "I represent the seller and buyer, and I already have a short sale negotiator handling the file."
    assert module._sms_is_seller_buyer_representation_only(actual_coverage) is False
    assert module._sms_has_existing_coverage(actual_coverage) is True
    assert module._sms_fast_decision({}, actual_coverage)["conversation_done"] is True


def test_sms_decline_or_not_short_sale_plus_question_is_warm_o(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    website = module._sms_fast_decision({}, "No thanks, but what is your website?")
    company = module._sms_fast_decision({}, "This is not a short sale; what company are you with?")
    email = module._sms_fast_decision({}, "Not interested, but email me information")

    for decision in (website, company):
        assert decision["lead_status"] == "O"
        assert decision["conversation_done"] is True
    assert email["lead_status"] == "O"
    assert email["conversation_done"] is False


def test_sms_rate_question_outranks_existing_coverage_closeout(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "We already have a negotiator. What's your rate?"

    decision = module._sms_fast_decision({}, inbound)

    assert decision["lead_status"] == "O"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert decision["response_id"] == "fee_specific"
    assert decision["reason"] == "Answered fee question before generic coverage language"


def test_sms_compound_coverage_decline_outranks_secondary_sales_remarks(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    for inbound in (
        "Already covered, but thanks bring me a buyer.",
        "I personally handle all my short sales and only charge 1% because I like control.",
    ):
        decision = module._sms_fast_decision({}, inbound)
        assert decision["conversation_done"] is True
        assert decision["handoff_needed"] is False
        assert decision["lead_status"] == "R"
        assert decision["reason"] == (
            "Explicit coverage or self-handling decline outranked secondary buyer, fee, or capability remarks"
        )
        assert "don't bring the buyer" not in decision["reply_text"].lower()
        assert "$5,000" not in decision["reply_text"]


def test_sms_direct_question_still_outranks_compound_coverage_decline(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    fee = module._sms_fast_decision({}, "We already have a negotiator. What's your rate?")
    buyer = module._sms_fast_decision({}, "Already covered. Can you bring the buyer?")

    assert fee["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert buyer["reply_text"] == module.SMS_BUYER_PROVISION_REPLY
    assert fee["reason"] != buyer["reason"]


def test_sms_equator_competence_decline_closes_without_repitch(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    message = "I've familiarized myself with Equator and am handling it pretty well. Thanks anyway."
    decision = module._sms_fast_decision({}, message)

    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["lead_status"] == "R"
    assert "familiar with Equator" not in decision["reply_text"]
    assert decision["reason"] == (
        "Explicit coverage or self-handling decline outranked secondary buyer, fee, or capability remarks"
    )


def test_sms_equator_self_handler_direct_question_remains_answerable(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    message = "I've familiarized myself with Equator and am handling it pretty well. What is your fee?"
    decision = module._sms_fast_decision({}, message)

    assert decision["conversation_done"] is False
    assert decision["reply_text"].startswith(APPROVED_SPECIFIC_FEE_REPLY)


def test_sms_differentiation_question_gets_deterministic_reply(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "How are you different from them with communication and documentation?"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_differentiation_question(inbound) is True
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is True
    assert decision["reply_text"] == APPROVED_DIFFERENTIATION_REPLY
    assert decision["alert_needed"] is True
    assert decision["handoff_type"] == "HOT LEAD - DIFFERENTIATION QUESTION"
    assert decision["reason"] == "Answered differentiation question before generic coverage language"
    assert decision["send_reply_before_handoff"] is True
    assert decision["bypass_reply_cap"] is False
    assert module._sms_should_reply(decision, 2) is True
    assert module._sms_should_reply(decision, 3) is False


def test_sms_attorney_comparison_typo_gets_boundary_answer_and_hot_lead_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Do you have a website ? What do you do different then attorney ?"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_differentiation_question(inbound) is True
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is True
    assert decision["alert_needed"] is True
    assert decision["handoff_type"] == "HOT LEAD - DIFFERENTIATION QUESTION"
    assert "https://www.crispshortsales.com" in decision["reply_text"]
    assert "I'm not an attorney and I don't provide legal advice" in decision["reply_text"]
    assert "lender-side short-sale paperwork, calls, follow-up, and negotiations" in decision["reply_text"]


def test_sms_existing_attorney_statement_is_not_a_differentiation_question(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    assert module._sms_is_differentiation_question("Seller has attorney") is False


def test_sms_testimonials_request_uses_reviews_reply_without_email_prompt(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Can you send testimonials?"

    decision = module._sms_fast_decision({}, inbound)

    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert "crispshortsales.com" in decision["reply_text"]
    assert "reviews" in decision["reply_text"].lower()
    assert "what is your email" not in decision["reply_text"].lower()
    assert decision["reason"] == "Answered website question before generic coverage language"


def test_sms_automated_alternate_number_notice_does_not_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "You've reached Redfin, but we actually use a different number for texting - (214) 427-8372. We'll send you a message from that number!"

    decision = module._sms_fast_decision({"mailshake_status": "R"}, inbound)

    assert module._sms_is_automated_routing_notice(inbound) is True
    assert decision["lead_status"] == "R"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is True
    assert decision["preserve_existing_state"] is True
    assert decision["reply_text"] == ""
    assert decision["reason"] == "Automated routing or alternate-number notice ignored"


def test_sms_structured_autoresponder_precedes_ai_human_check(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "Hello, this is a Beycome automated response. To respond, start your text with one of the "
        "KEYWORDS below: REF [number], MLS [number], DETAIL [full address], or ASK [your question]."
    )

    decision = module._sms_fast_decision({"mailshake_status": "R"}, inbound)

    assert module._sms_is_automated_routing_notice(inbound) is True
    assert decision["lead_status"] == "R"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is True
    assert decision["preserve_existing_state"] is True
    assert decision["reason"] == "Automated routing or alternate-number notice ignored"
    assert module._sms_is_automated_routing_notice("Is this an automated response?") is False
    assert module._sms_is_automated_routing_notice("Are you a bot or a real person?") is False
    human_question = module._sms_fast_decision({}, "Is this an automated response?")
    assert human_question["handoff_needed"] is True
    assert human_question["block_reply"] is True


def test_sms_automated_fundraising_loop_is_silent_and_does_not_create_lead(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    inbound = (
        ": 3 things just happened: A new poll showed us 4845 after a 6-point swing. "
        "I launched a Rapid Response Fund to get our response ads on the air immediately. "
        "You chipped in $1 to the Fund to save Georgia wait, you didnt yet! , ? $ ? "
        "txt.keishaforgovernor.com/p91973 Thank you, Keisha Stop2End"
    )
    before = {index: list(row) for index, row in sheet.rows.items()}
    for attempt in range(3):
        response = TestClient(module.app).post(
            "/sms-chatbot",
            data={"token": "secret-token", "action": "incoming_sms", "phone": "7706280547",
                  "message": inbound, "message_id": f"campaign-repeat-{attempt}"},
        )
        assert response.status_code == 200
        result = response.json()
        assert result["should_reply"] is False
        assert result["handoff_needed"] is False
        assert result["needs_review"] is False
    assert sheet.rows == before
    assert sender.calls == []
    assert not module._sms_is_automated_promotional_sms("Are you a bot or a real person?")
    assert not module._sms_is_automated_promotional_sms(
        "What is your short sale fee? I saw a campaign link with Stop2End"
    )


def test_sms_answered_repeated_question_handoffs_once_and_keeps_new_questions(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    question = "What is your fee?"
    sheet.rows[2][17] = json.dumps([
        {"role": "agent", "text": question},
        {"role": "assistant", "text": "The buyer pays my flat fee at closing.", "receipt_id": "confirmed"},
    ])
    client = TestClient(module.app)
    def ask(message, message_id):
        return client.post(
            "/sms-chatbot",
            data={"token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
                  "message": message, "message_id": message_id},
        ).json()

    first = ask(question, "answered-repeat-1")
    assert first["should_reply"] is False
    assert first["handoff_type"] == "REPEATED ANSWERED MESSAGE REVIEW"
    assert first["alert_needed"] is True
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][19] == "TRUE"
    second = ask(question, "answered-repeat-2")
    assert second["should_reply"] is False
    assert second["handoff_needed"] is False
    assert second.get("alert_needed", False) is False
    assert second["reason"] == "Repeated question already routed for manual review"
    novel = ask("Can you email me the fee details?", "answered-repeat-new-question")
    assert novel["should_reply"] is False
    assert novel["reason"] != "Repeated question already routed for manual review"
    assert sender.calls == []
    assert not module._sms_is_answered_repeated_inbound_question(
        {"history_json": json.dumps([{"role": "agent", "text": question}])}, question
    )


def test_sms_automated_alternate_number_notice_preserves_existing_handoff_state(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][10] = "Y"
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][15] = "interested_no_call"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][19] = "TRUE"
    inbound = "You've reached Redfin, but we actually use a different number for texting - (214) 427-8372. We'll send you a message from that number!"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "automated-routing-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is False
    assert body["handoff_needed"] is False
    assert body["alert_needed"] is False
    assert sender.calls == []
    assert sheet.rows[2][10] == "Y"
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][15] == "interested_no_call"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"


def test_sms_differentiation_reply_is_sent_before_new_hot_lead_handoff(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "How are you different from them with communication and documentation?"

    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": inbound,
            "message_id": "differentiation-alert-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["should_reply"] is True
    assert body["reply_text"] == APPROVED_DIFFERENTIATION_REPLY
    assert body["handoff_needed"] is True
    assert body["alert_needed"] is True
    assert body["handoff_type"] == "HOT LEAD - DIFFERENTIATION QUESTION"
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    assert sheet.rows[2][18] == "0"
    assert not any(entry["role"] == "assistant" for entry in json.loads(sheet.rows[2][17]))
    followup = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
            "message": "What is your fee?", "message_id": "differentiation-locked-followup",
        },
    ).json()
    assert followup["should_reply"] is False
    assert followup["reply_text"] == ""
    assert sheet.rows[2][19] == "TRUE"
    assert sender.calls == []


def test_sms_substantive_question_that_would_repeat_answer_routes_to_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    repeated = "There is no cost to you or the seller. We get paid by the buyer at closing, and charge a flat fee for our service."
    decision = module._sms_apply_repeat_guard(
        module._sms_decision(reply_text=repeated, lead_status="Y"),
        {"last_outbound_text": repeated},
        "How is the buyer going to pay if they are losing money?",
    )

    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True
    assert decision["reply_text"] == ""
    assert decision["reason"] == "Agent asked a new substantive question after a similar prior answer"


def test_sms_answered_question_plus_approved_no_offers_update_closes_without_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    prior_question = "Hello Yoni, We are handling the short sale ourselves. Are you an attorney?"
    prior_answer = (
        "No, I'm not an attorney and I don't provide legal advice. "
        "I handle the lender-side short-sale process and negotiations needed for approval."
    )
    row = {
        "last_outbound_text": prior_answer,
        "history_json": json.dumps(
            [
                {"role": "agent", "text": prior_question},
                {"role": "assistant", "text": prior_answer},
            ]
        ),
    }
    inbound = prior_question + " We have it approved already as a short sale- just no offers yet"

    decision = module._sms_apply_repeat_guard(
        module._sms_decision(reply_text=prior_answer, lead_status="R"),
        row,
        inbound,
    )

    assert decision["reply_text"] == ""
    assert decision["lead_status"] == "R"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is True
    assert decision["call_booking_status"] == "closed_no_interest"
    assert decision["reason"] == "Previously answered question repeated with an approved/no-offers update; closed without takeover"

    new_question = inbound + " Can you help me find a buyer?"
    guarded = module._sms_apply_repeat_guard(
        module._sms_decision(reply_text=prior_answer, lead_status="Y"),
        row,
        new_question,
    )
    assert guarded["handoff_needed"] is True
    assert guarded["block_reply"] is True

    unanswered = module._sms_apply_repeat_guard(
        module._sms_decision(reply_text=prior_answer, lead_status="Y"),
        {"last_outbound_text": prior_answer, "history_json": json.dumps([{"role": "agent", "text": prior_question}])},
        inbound,
    )
    assert unanswered["handoff_needed"] is True


def test_sms_relationship_only_disposition_persists_warm_closed_state(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][9] = "I already have a negotiator"
    sheet.rows[2][12] = "Already represented / handled"
    sheet.rows[2][13] = "done"
    sheet.rows[2][17] = json.dumps([{"role": "agent", "text": "I already have a negotiator"}])
    sheet.rows[2][19] = "FALSE"
    client = TestClient(module.app)

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Great to know. I'll keep your info",
            "message_id": "relationship-only-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["lead_status"] == "O"
    assert body["conversation_done"] is True
    assert body["handoff_needed"] is False
    assert body["should_reply"] is True
    assert sheet.rows[2][10] == "O"
    assert sheet.rows[2][13] == "done"
    assert sheet.rows[2][15] == "warm_future_interest"
    assert sheet.rows[2][16] == "FALSE"


def test_sms_chatbot_records_hot_handoff_without_apps_script_mail(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": (
                "Hi Yoni. I will call you about this today. "
                "I'm dealing with Shellpoint mtg but am beyond busy and can use the help."
            ),
            "received_at": "7-8-26 08.07",
            "message_id": "+19542357723-1783512429065",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["should_reply"] is False
    assert body["reply_text"] == ""
    assert body["handoff_needed"] is True
    assert body["lead_status"] == "Y"
    assert sheet.rows[2][9].startswith("Hi Yoni.")
    assert sheet.rows[2][10] == "Y"
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    assert "Shellpoint" in sheet.rows[2][17]


def test_sms_chatbot_reply_and_reply_sent_writeback(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "555-222-3333",
            "message": "How can you help?",
            "received_at": "2026-07-08 09:10",
            "message_id": "msg-help-1",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["should_reply"] is True
    assert body["should_reply_text"] == "true"
    assert body["reply_to_phone"] == "5552223333"
    assert "lender side of the short sale" in body["reply_text"]

    response = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "reply_sent",
            "phone": "555-222-3333",
            "reply_text": body["reply_text"],
            "sent_at": "2026-07-08T09:11:00-04:00",
            "request_id": "reply-request-1",
            "message_id": "msg-help-1",
            "lease_token": "lease-help-1",
        },
    )

    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert sheet.rows[3][11] == body["reply_text"]
    assert sheet.rows[3][18] == "1"
    assert "assistant" in sheet.rows[3][17]

    duplicate = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "reply_sent",
            "phone": "555-222-3333",
            "reply_text": body["reply_text"],
            "sent_at": "2026-07-08T09:11:04-04:00",
            "request_id": "reply-request-1",
            "message_id": "msg-help-1",
            "lease_token": "lease-help-1",
        },
    )
    assert duplicate.status_code == 200
    assert duplicate.json()["duplicate"] is True
    assert sheet.rows[3][18] == "1"
    assert json.loads(sheet.rows[3][17])[-1]["receipt_id"]


@pytest.mark.parametrize(
    "inbound",
    [
        "What's your buyers fee?",
        "What’s your buyer’s fee?",
    ],
)
def test_sms_contract_recognizes_stacked_buyer_fee_wording(monkeypatch, inbound):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, inbound)
    assert decision["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert decision["response_id"] == "fee_specific"
    assert decision["handoff_needed"] is False


def test_nov2_conversation_regressions(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    row = {"last_outbound_text": "Are you handling the lender side yourself, or do you already have help?"}
    assert "handling it yourself, or you already have help" in module._sms_fast_decision(row, "Thanks Yoni! I do!")["reply_text"]
    consideration = module._sms_fast_decision({}, "I'll have to check on it, I'm not sure if the listing agent has gotten someone yet")
    assert consideration["handoff_needed"] is False
    assert "let me know what the listing agent says" in consideration["reply_text"]
    fee = module._sms_fast_decision({}, "Why would the buyer pay that?")
    assert fee["reply_text"] == APPROVED_BUYER_COST_REPLY
    assert module._sms_fast_decision({}, "STOP")['block_reply'] is True


@pytest.mark.parametrize("inbound", ["No it's not", "No it isn't.", "It is not"])
def test_initial_opener_anaphoric_short_sale_correction_is_clarified(monkeypatch, inbound):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    opener = (
        "Hey Sarah, this is Yoni Kutler with Crisp Short Sales. "
        "I saw 123 Main St listed as a short sale. "
        "Are you handling the lender side yourself, or do you already have help?"
    )
    decision = module._sms_fast_decision({"last_outbound_text": opener}, inbound)
    assert decision["reply_text"] == "Do you mean the listing isn't a short sale?"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False


def test_anaphoric_short_sale_correction_guard_is_conservative(monkeypatch):
    module, _, _ = _import_webhook_server(monkeypatch, sender_result=FakeSendResult(success=True))
    opener = (
        "Hey Sarah, this is Yoni Kutler with Crisp Short Sales. "
        "I saw 123 Main St listed as a short sale. "
        "Are you handling the lender side yourself, or do you already have help?"
    )
    explicit = module._sms_fast_decision({"last_outbound_text": opener}, "It's not a short sale")
    assert "thanks for letting me know" in explicit["reply_text"].lower()
    assert explicit["conversation_done"] is True

    later = module._sms_fast_decision({"last_outbound_text": "Is that still correct?"}, "No it's not")
    assert later is None or later["reply_text"] != "Do you mean the listing isn't a short sale?"

    bare_no = module._sms_fast_decision({"last_outbound_text": opener}, "No")
    assert bare_no is None or bare_no["reply_text"] != "Do you mean the listing isn't a short sale?"


def test_sms_contract_fee_amount_is_first_and_delivered_history_controls_followup(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    first = module._sms_fast_decision({}, "What do you charge?")
    assert first["handoff_needed"] is False
    assert first["block_reply"] is False
    assert first["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert first["response_id"] == "fee_specific"

    row = {"history_json": json.dumps([{"role": "assistant", "text": first["reply_text"]}])}
    second = module._sms_fast_decision(row, "Right, but how much is the fee exactly?")
    assert second["handoff_needed"] is True
    assert second["block_reply"] is True
    assert second["reply_text"] == ""
    assert second["handoff_type"] == "FEE QUESTION FOLLOW-UP"

    row["history_json"] = json.dumps(
        [
            {"role": "assistant", "text": "Earlier delivered amount wording", "response_id": "fee_specific"},
        ]
    )
    by_id = module._sms_fast_decision(row, "How much is the fee?")
    assert by_id["handoff_type"] == "FEE QUESTION FOLLOW-UP"
    assert by_id["block_reply"] is True
    assert by_id["reply_text"] == ""

    third = module._sms_fast_decision(row, "Why is the fee that much?")
    assert third["handoff_needed"] is False
    assert third["block_reply"] is False
    assert third["reply_text"] == GENERAL_FEE_REPLY
    assert third["response_id"] == "fee_initial"

    concern = module._sms_fast_decision(row, "What if the buyer cannot afford that fee?")
    assert concern["reply_text"] == APPROVED_BUYER_COST_REPLY
    assert concern["response_id"] == "buyer_cost_concern"
    assert concern["handoff_needed"] is False
    assert concern["block_reply"] is False

    pending_only = {"history_json": json.dumps([{"role": "agent", "text": "What do you charge?"}])}
    pending_question = module._sms_fast_decision(pending_only, "Who pays you?")
    assert pending_question["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert pending_question["handoff_needed"] is False
    assert pending_question["response_id"] == "fee_specific"


def test_sms_exact_fee_after_reply_cap_alerts_owner_without_bot_reply(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    initial_fee = module._sms_fee_decision({})["reply_text"]
    sheet.rows[2][11] = initial_fee
    sheet.rows[2][12] = "Max Replies Reached"
    sheet.rows[2][13] = "handoff"
    sheet.rows[2][16] = "TRUE"
    sheet.rows[2][17] = json.dumps([{"role": "assistant", "text": initial_fee}])
    sheet.rows[2][18] = "3"
    sheet.rows[2][19] = "TRUE"

    body = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "How much do you charge the buyer at closing?",
            "message_id": "fee-recovery-1",
        },
    ).json()

    assert body["should_reply"] is False
    assert body["reply_text"] == ""
    assert body["handoff_needed"] is True
    assert body["alert_needed"] is True
    assert body["handoff_type"] == "HUMAN HANDOFF UPDATE"
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    assert sender.calls == []


def test_sms_exact_fee_under_manual_takeover_alerts_owner_without_bot_reply(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision(
        {
            "human_override": "TRUE",
            "handoff_flag": "TRUE",
            "ai_state": "handoff",
            "conversation_summary": "Manual reply sent; automation disabled for this conversation",
            "history_json": json.dumps([{
                "role": "assistant",
                "text": "There's no cost to you or the seller. I charge a flat fee to the buyer at closing.",
            }]),
        },
        "How much is the fee?",
    )

    assert decision["block_reply"] is True
    assert decision["handoff_needed"] is True
    assert decision["alert_needed"] is True
    assert decision["reason"] == "Substantive update received after human handoff"


def test_sms_already_approved_is_a_closeout_unless_it_contains_a_live_request(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    closeout = module._sms_fast_decision({}, "Thanks for the offer, we have a short sale approval.")
    question = module._sms_fast_decision({}, "We have short sale approval, but I need help with post-approval documents.")

    assert closeout["lead_status"] == "R"
    assert closeout["conversation_done"] is True
    assert closeout["handoff_needed"] is False
    assert closeout["call_booking_status"] == "closed_no_interest"
    assert question["conversation_done"] is False
    assert question["lead_status"] == "Y"


def test_sms_contract_fee_negotiation_hands_off_without_repeating_price(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, "My company charges $3,995. Can you match that fee?")
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True
    assert decision["handoff_type"] == "FEE NEGOTIATION"
    assert decision["reply_text"] == ""


def test_sms_contract_safe_three_part_question_gets_bounded_answer(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "I already have someone. What do you do, where are you located, and what is your fee?"
    decision = module._sms_fast_decision({}, inbound)
    assert decision["lead_status"] == "O"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert "Atlanta" in decision["reply_text"]
    assert "lender-side" in decision["reply_text"]
    assert decision["reply_text"] == (
        f"{APPROVED_SPECIFIC_FEE_REPLY} "
        "I handle the lender-side paperwork, calls, follow-up, and negotiations through approval. "
        "I'm based in Atlanta and work nationwide. The lender-side short sale work is handled remotely."
    )
    assert decision["conversation_done"] is True
    assert decision["response_id"] == "fee_specific"


def test_sms_contract_self_handler_who_wants_details_is_not_closed_out(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "I am handling that part myself, but could you explain some more details? I am interested in hearing."
    decision = module._sms_fast_decision({}, inbound)
    assert decision["lead_status"] == "Y"
    assert decision["conversation_done"] is False
    assert "lender side of the short sale" in decision["reply_text"]
    assert "Ok, no problem" not in decision["reply_text"]


def test_sms_contract_direct_question_after_closeout_gets_answered_as_future_opportunity(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "ai_state": "done",
        "mailshake_status": "R",
        "call_booking_status": "closed_no_interest",
    }
    decision = module._sms_fast_decision(row, "Actually, are you local and what company are you with?")
    assert decision["lead_status"] == "O"
    assert "Atlanta" in decision["reply_text"]
    assert "Crisp Short Sales" in decision["reply_text"]


def test_sms_contract_courtesy_after_closeout_never_reopens(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {"ai_state": "done", "mailshake_status": "R", "call_booking_status": "closed_no_interest"}
    decision = module._sms_fast_decision(row, "Thank you, I appreciate it")
    assert decision["block_reply"] is True
    assert decision["reply_text"] == ""
    assert decision["lead_status"] == "R"

    conjunction_courtesy = module._sms_fast_decision(row, "Will do, and thank you!")
    assert conjunction_courtesy["block_reply"] is True
    assert conjunction_courtesy["reply_text"] == ""
    assert conjunction_courtesy["handoff_needed"] is False
    assert conjunction_courtesy["preserve_existing_state"] is True
    assert conjunction_courtesy["lead_status"] == "R"

    substantive = module._sms_fast_decision(row, "Will do, and can you send the website?")
    assert substantive["block_reply"] is False

    personalized = module._sms_fast_decision(row, "Thanks Yoni!!")
    assert personalized["preserve_existing_state"] is True
    assert personalized["block_reply"] is True
    assert personalized["handoff_needed"] is False
    assert not module._sms_is_final_courtesy("Thanks Yoni, can you call tomorrow?")
    assert module._sms_is_opt_out("Thanks Yoni, please stop texting me")


@pytest.mark.parametrize("status,code,expected_fallback", [
    (404, "model_not_found", True),
    (404, "not_found", False),
    (429, "rate_limit_exceeded", False),
    (500, "model_not_found", False),
    (None, None, False),
])
def test_sms_openai_fallback_requires_definitive_model_rejection(monkeypatch, status, code, expected_fallback):
    module, _sheet, _sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    monkeypatch.setenv("OPENAI_API_KEY", "synthetic-token")
    requested = []

    def post(_url, *, json, **_kwargs):
        requested.append(json["model"])
        if len(requested) > 1:
            return types.SimpleNamespace(status_code=200, json=lambda: {"output_text": '{"reply_text":"Synthetic reply"}'})
        if status is None:
            raise module.requests.Timeout("synthetic timeout")
        return types.SimpleNamespace(status_code=status, text="synthetic error", json=lambda: {"error": {"code": code}})

    monkeypatch.setattr(module.requests, "post", post)
    result = module._sms_openai_decision({}, "Can you explain?")
    assert requested == (["gpt-5.4-mini", "gpt-4o-mini"] if expected_fallback else ["gpt-5.4-mini"])
    assert result["reply_text"] == ("Synthetic reply" if expected_fallback else "")
    assert result["handoff_needed"] is not expected_fallback


def test_sms_contract_answer_acknowledgment_preserves_closed_state_without_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "ai_state": "done",
        "mailshake_status": "R",
        "call_booking_status": "closed_no_interest",
        "last_outbound_text": "There's no cost to you or the seller.",
    }
    for inbound in ("I understand", "Makes sense"):
        decision = module._sms_fast_decision(row, inbound)
        assert decision["block_reply"] is True
        assert decision["reply_text"] == ""
        assert decision["handoff_needed"] is False
        assert decision["preserve_existing_state"] is True
        assert decision["lead_status"] == "R"

    substantive = module._sms_fast_decision(
        row,
        "I understand. Who collects all the documents needed for the short sale?",
    )
    assert substantive["block_reply"] is False
    assert substantive["handoff_needed"] is False
    assert "collect and organize" in substantive["reply_text"]


def test_sms_contract_document_collection_question_gets_direct_answer_then_one_call_invitation(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision(
        {},
        "Who collects all the documents needed for the Short?",
    )
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["reply_text"].startswith(
        "I help collect and organize the lender-required short-sale documents"
    )
    assert decision["reply_text"].count("quick call") == 1


def test_sms_speed_question_answers_delay_mechanism_and_preserves_guards(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    expected = (
        "I help reduce avoidable delays by organizing the lender's required documents and staying on top of follow-up. "
        "The lender still controls review timing. Where is this file getting held up?"
    )
    for inbound in (
        "How do you help speed it up?",
        "How can you speed up the process?",
        "Can you expedite the short sale?",
        "How do you get approvals faster?",
        "How would your team reduce delays?",
    ):
        decision = module._sms_build_decision({}, inbound)
        assert decision["reply_text"] == expected
        assert decision["lead_status"] == "Y"
        assert not decision["handoff_needed"]
        assert not decision["block_reply"]

    repeated = module._sms_build_decision(
        {"last_outbound_text": expected}, "How do you help speed it up?",
    )
    assert repeated["handoff_needed"] is True
    assert repeated["reply_text"] == ""
    overridden = module._sms_fast_decision(
        {"human_override": "TRUE", "mailshake_status": "Y"}, "How do you help speed it up?",
    )
    assert overridden["block_reply"] is True
    assert overridden["preserve_existing_state"] is True
    assert module._sms_fast_decision({}, "What's the timeline?")["reply_text"] == module.SHORT_SALE_TIMELINE_REPLY
    assert "takes that work off your plate" in module._sms_fast_decision({}, "What do you do?")["reply_text"].lower()
    source = module._sms_fast_decision({}, "Why did you think this was a short sale? How do you help speed it up?")
    assert source["lead_status"] == "R"
    assert source["reply_text"] == "I'm sorry, I thought I saw it in the listing but I may have misread it."


def test_sms_short_sale_process_question_uses_safe_answer_without_model(monkeypatch):
    module, _sheet, sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    def no_model(*args, **kwargs):
        raise AssertionError("Routine service explanation must not require AI")
    monkeypatch.setattr(module, "_sms_openai_decision", no_model)
    question = "Hello nice to hear from you. Can you explain me how do you work with short sales?"
    expected = (
        "I handle the lender side of the short sale, including the paperwork, calls, follow-up, "
        "and negotiations through approval. It takes that work off your plate so you can focus on the listing and client."
    )
    for text in (question, "How do you work with short sales?", "Can you explain how you work on a short sale?",
                 "How does your short-sale process work?", "Please explain your short sale process."):
        decision = module._sms_build_decision({}, text)
        assert decision["reply_text"] == expected
        assert decision["handoff_needed"] is False
        assert decision["block_reply"] is False
    compound = module._sms_build_decision({}, question + " How much is your fee?")
    assert "paperwork" in compound["reply_text"]
    assert "$5000" in compound["reply_text"] or "$5,000" in compound["reply_text"]
    assert compound["handoff_needed"] is False
    for extra in (" What is your success rate?", " Can you reduce your fee to $1000?"):
        held = module._sms_build_decision({}, question + extra)
        assert held["handoff_needed"] is True
        assert held["block_reply"] is True
    for fields in ({"human_override": "TRUE"}, {"handoff_flag": "TRUE", "ai_state": "handoff"}):
        assert module._sms_build_decision(fields, question)["block_reply"] is True
    assert module._sms_build_decision({}, question + " Stop texting me.")["block_reply"] is True
    for unrelated in ("How do you work?", "How do you work with software?", "Explain your tax process."):
        assert not module._sms_is_short_sale_process_explanation_question(unrelated)
    assert sender.calls == []


def test_sms_expedited_compound_fee_question_answers_both_parts(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch, sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "How much is the fee and would you be able to get things expedited? "
        "We don't have offers yet but he's hoping to be able to close by December 31st "
        "to use as a tax write off"
    )

    decision = module._sms_build_decision({}, inbound)

    assert APPROVED_SPECIFIC_FEE_REPLY in decision["reply_text"]
    assert "The lender still controls review timing." in decision["reply_text"]
    assert "Where is this file getting held up?" in decision["reply_text"]
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["reason"] == "Answered a bounded two-question inbound message"
    assert module._sms_is_speed_question("Would you be able to get things expediting?") is True
    assert module._sms_is_speed_question("We received an expedited title report.") is False


def test_sms_contract_present_help_and_call_requests_are_terminal_handoffs(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    for inbound in ("I need help", "Let's talk", "Call me after 12 tomorrow"):
        decision = module._sms_fast_decision({}, inbound)
        assert decision["lead_status"] == "Y"
        assert decision["handoff_needed"] is True
        assert decision["block_reply"] is False
        assert decision["reply_text"]


def test_sms_self_handling_with_contingent_future_help_is_relationship_closeout(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "I'm sorry I'm a little behind and catching up on my messages. I appreciate the offer for help. "
        "But I am also a short sell specialist and think that I can manage this one. However, if something "
        "happens and I need help, I will definitely reach out to you."
    )

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_relationship_only_after_existing_coverage(inbound, {}) is True
    assert decision["lead_status"] == "O"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["call_booking_status"] == "warm_future_interest"
    assert decision["reply_text"] == (
        "Understood - thanks for letting me know. If anything changes, I'm happy to help."
    )

    current_help = module._sms_fast_decision({}, "I can manage this file, but I need help now. Can you call me?")
    assert current_help["lead_status"] == "Y"
    assert current_help["handoff_needed"] is True


def test_sms_first_person_handling_without_myself_uses_self_handler_value_reply(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, "I'm handling it, thank you.")
    assert decision["reply_text"] == module.SMS_SELF_HANDLING_REPLY
    assert decision["response_id"] == "self_handling_value"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False


def test_sms_self_handler_requires_first_person_subject(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    self_handler = module._sms_fast_decision({}, "I do all the negotiating with the bank.")
    assert self_handler["response_id"] == "self_handling_value"
    assert self_handler["reply_text"] == module.SMS_SELF_HANDLING_REPLY
    assert self_handler["handoff_needed"] is False

    external_provider = module._sms_fast_decision({}, "I already have someone working with the lender.")
    assert external_provider["conversation_done"] is True
    assert external_provider["lead_status"] == "H"
    assert "outside short-sale help" in external_provider["reason"].lower()


def test_sms_contact_card_and_caller_initiated_call_do_not_require_takeover(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    contact = module._sms_fast_decision({}, "Can you send me your business card and contact number?")
    assert contact["response_id"] == "contact_card"
    assert contact["reply_text"] == module.YONI_CONTACT_CARD_REPLY
    assert "404-300-9526" in contact["reply_text"]
    assert "crispshortsales.com" in contact["reply_text"]
    assert contact["handoff_needed"] is False

    caller = module._sms_fast_decision({}, "Can I call you tomorrow to discuss this?")
    assert module._sms_is_caller_initiated_call_offer("Can I call you tomorrow to discuss this?") is True
    assert caller["response_id"] == "caller_initiated_call_offer"
    assert caller["handoff_needed"] is False
    assert caller["call_booking_status"] == "interested_no_call"
    assert "404-300-9526" in caller["reply_text"]


def test_sms_reinforcing_provider_decline_after_closeout_is_silent(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "mailshake_status": "H",
        "ai_state": "done",
        "call_booking_status": "closed_no_interest",
        "response_status": "I already have someone helping me.",
        "conversation_summary": "Agent already has help; closed out",
        "history_json": json.dumps([
            {"role": "agent", "text": "I already have someone helping me."},
            {"role": "assistant", "text": module.SMS_ALREADY_HAS_HELP_REPLY},
        ]),
    }
    decision = module._sms_fast_decision(
        row,
        "I've used him for a few hundred short sales and really like him. Thank you though.",
    )
    assert decision["block_reply"] is True
    assert decision["preserve_existing_state"] is True
    assert decision["reply_text"] == ""
    assert decision["lead_status"] == "H"
    assert decision["conversation_done"] is True

    reopened = module._sms_fast_decision(row, "What is your fee?")
    assert reopened["block_reply"] is False
    assert reopened["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY


def test_sms_first_person_lender_side_handling_is_self_handling(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, "I'm already handling the Lender side")
    assert decision["response_id"] == "self_handling_value"
    assert decision["reply_text"] == "Makes sense. Have you already submitted the package to the lender?"
    assert "already have help" not in decision["reply_text"]

    provider = module._sms_fast_decision({}, "We already have an attorney handling it.")
    assert provider["lead_status"] == "H"
    assert provider["conversation_done"] is True
    assert "already have help" in provider["reply_text"]


def test_sms_closeout_reinforcement_and_keep_posted_courtesy_are_silent(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    rejected_row = {
        "mailshake_status": "R",
        "ai_state": "done",
        "call_booking_status": "closed_no_interest",
        "response_status": "Not interested",
        "conversation_summary": "Explicit refusal or non-provider coverage; closed out",
        "last_outbound_text": module.SMS_STANDARD_CLOSEOUT_REPLY,
        "history_json": json.dumps([
            {"role": "agent", "text": "Not interested"},
            {"role": "assistant", "text": module.SMS_STANDARD_CLOSEOUT_REPLY, "receipt_id": "sent"},
        ]),
    }
    explanation = module._sms_fast_decision(
        rejected_row,
        "I have attorneys and short sale negotiators that we already use.",
    )
    assert explanation["block_reply"] is True
    assert explanation["preserve_existing_state"] is True
    assert explanation["reply_text"] == ""

    covered_row = {
        "mailshake_status": "O",
        "ai_state": "done",
        "call_booking_status": "closed_no_interest",
        "response_status": "We already have a short sale negotiator on our side.",
        "conversation_summary": "Current file already covered; relationship left open",
        "last_outbound_text": "Thanks, I appreciate it. Feel free to reach out if a short sale comes up.",
        "history_json": json.dumps([
            {"role": "agent", "text": "We already have a short sale negotiator on our side."},
            {"role": "assistant", "text": "Thanks, I appreciate it. Feel free to reach out if a short sale comes up.", "receipt_id": "sent"},
        ]),
    }
    courtesy = module._sms_fast_decision(
        covered_row,
        "You're welcome and I'll certainly keep you posted.",
    )
    assert courtesy["block_reply"] is True
    assert courtesy["preserve_existing_state"] is True
    assert courtesy["reply_text"] == ""

    vivian = module._sms_fast_decision(
        covered_row,
        "But i will keep your number just in case and for the future!",
    )
    assert vivian["block_reply"] is True
    assert vivian["preserve_existing_state"] is True
    assert vivian["reply_text"] == ""

    saved = module._sms_fast_decision(
        covered_row,
        "I'll save your contact for future listings.",
    )
    assert saved["block_reply"] is True
    assert saved["reply_text"] == ""

    reopened = module._sms_fast_decision(covered_row, "What is your fee?")
    assert reopened["block_reply"] is False
    assert reopened["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY

    question_with_courtesy = module._sms_fast_decision(
        covered_row,
        "I'll keep your number for the future. What is your fee?",
    )
    assert question_with_courtesy["block_reply"] is False
    assert question_with_courtesy["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY

    open_conversation = module._sms_fast_decision(
        {},
        "I'll keep your number just in case and for the future.",
    )
    assert open_conversation is None


def test_sms_contract_not_short_sale_and_source_question_use_distinct_closeouts(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    closeout = module._sms_fast_decision({}, "This is definitely not a short sale. It is new construction.")
    assert closeout["lead_status"] == "R"
    assert closeout["reply_text"] == "Ahh, ok... thanks for letting me know. Good luck with your listing!"

    source = module._sms_fast_decision({}, "Why did you think it was a short sale?")
    assert source["lead_status"] == "R"
    assert source["conversation_done"] is True
    assert source["reply_text"] == "I'm sorry, I thought I saw it in the listing but I may have misread it."


def test_sms_contract_recent_duplicate_is_suppressed_but_old_repeat_is_not(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    row = {
        "last_inbound_text": "same message",
        "last_inbound_at": "2026-08-20T10:00:00-04:00",
    }
    assert module._sms_is_recent_duplicate_inbound(row, "same message", "2026-08-20T10:03:00-04:00") is True
    assert module._sms_is_recent_duplicate_inbound(row, "same message", "2026-08-20T10:06:00-04:00") is False


def test_sms_contract_coalesced_complete_message_replay_is_durably_suppressed(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    coalesced = "I have someone already I have someone already I have someone already"
    row = {
        "last_inbound_text": coalesced,
        "response_status": coalesced,
        "ai_state": "done",
        "history_json": json.dumps(
            [
                {"role": "agent", "text": coalesced, "ts": "2026-08-21T11:51:00-04:00"},
                {"role": "assistant", "text": "Ok, no problem.", "ts": "2026-08-21T11:53:00-04:00"},
            ]
        ),
    }

    assert module._sms_canonicalize_repeated_complete_inbound_for_dedupe(coalesced) == "i have someone already"
    assert module._sms_is_durable_handled_duplicate(row, "I have someone already") is True
    assert module._sms_is_durable_handled_duplicate(row, "I have someone already, what is your fee?") is False


def test_sms_recent_handled_coalesced_suffix_replay_is_suppressed(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    full_burst = "Yes So far offers have been declined"
    row = {
        "last_inbound_text": full_burst,
        "last_inbound_at": "2026-11-10T19:05:00Z",
        "history_json": json.dumps([
            {"role": "agent", "text": full_burst, "ts": "2026-11-10T19:05:00Z"},
            {
                "role": "assistant",
                "text": "We can help with the lender process.",
                "receipt_id": "sent-1",
                "ts": "2026-11-10T19:05:30Z",
            },
        ]),
    }

    assert module._sms_is_recent_handled_coalesced_suffix_replay(
        row,
        "So far offers have been declined",
        "2026-11-10T19:08:00Z",
    ) is True
    assert module._sms_is_recent_handled_coalesced_suffix_replay(
        row,
        "What do you charge?",
        "2026-11-10T19:08:00Z",
    ) is False
    assert module._sms_is_recent_handled_coalesced_suffix_replay(
        row,
        "So far offers have been declined",
        "2026-11-10T19:11:00Z",
    ) is False


def test_sms_coalesced_suffix_without_sent_receipt_remains_eligible(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    full_burst = "Yes So far offers have been declined"
    row = {
        "last_inbound_text": full_burst,
        "last_inbound_at": "2026-11-10T19:05:00Z",
        "history_json": json.dumps([
            {"role": "agent", "text": full_burst, "ts": "2026-11-10T19:05:00Z"},
        ]),
    }

    assert module._sms_is_recent_handled_coalesced_suffix_replay(
        row,
        "So far offers have been declined",
        "2026-11-10T19:08:00Z",
    ) is False


def test_sms_closed_conversation_repeat_does_not_depend_on_response_status(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "They are already dealing with a bank thanks"
    row = {
        "last_inbound_text": inbound,
        "response_status": "Good luck with your listing",
        "ai_state": "done",
        "history_json": json.dumps(
            [
                {"role": "agent", "text": inbound, "ts": "2026-08-25T17:05:00-04:00"},
                {"role": "assistant", "text": "Ok, no problem.", "ts": "2026-08-25T17:07:00-04:00"},
            ]
        ),
    }

    assert module._sms_is_durable_handled_duplicate(row, inbound) is True
    assert module._sms_is_durable_handled_duplicate(row, "Can you explain your service?") is False


def test_sms_contract_offer_submission_clarifies_and_hands_off(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, "Submit your offer subject to inspection")

    assert module._sms_is_offer_submission_request("Submit your offer subject to inspection") is True
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is False
    assert decision["send_reply_before_handoff"] is True
    assert decision["handoff_type"] == "OFFER SUBMISSION REQUEST"
    assert "don't represent a buyer or submit offers" in decision["reply_text"]
    assert module._sms_should_reply(decision, 0) is True


def test_sms_contract_relative_callback_and_unscheduled_promise_guard(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    weekend = module._sms_fast_decision({}, "Lets talk after the weekend")
    unavailable = module._sms_fast_decision({}, "I will be out until Monday")
    guarded = module._sms_enforce_durable_followup_promise(
        module._sms_decision(reply_text="No problem, I'll check back Monday."),
        "I will be out until Monday",
    )

    assert module._sms_is_scheduled_callback("Lets talk after the weekend") is True
    assert module._sms_extract_scheduled_callback_reference("Lets talk after the weekend") == "After The Weekend"
    assert weekend["call_booking_status"] == "scheduled_callback"
    assert weekend["callback_time"] == "After The Weekend"
    assert weekend["handoff_needed"] is True
    assert module._sms_is_unavailable_until_callback_reference("I will be out until Monday") is True
    assert unavailable["call_booking_status"] == "interested_no_call"
    assert unavailable["reply_text"] == "No problem. What time Monday works best for a quick call?"
    assert guarded["call_booking_status"] == "interested_no_call"
    assert guarded["callback_time"] == ""
    assert guarded["reply_text"] == "No problem. What time Monday works best for a quick call?"


def test_sms_relative_duration_callback_resolves_from_inbound_timestamp(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "I wont have time. Can you call me in three weeks time?"
    received_at = "2026-09-09T10:33:00-04:00"
    row = {
        "human_override": "TRUE",
        "ai_state": "handoff",
        "handoff_flag": "TRUE",
        "call_booking_status": "interested_no_call",
        "mailshake_status": "Y",
    }

    decision = module._sms_fast_decision(row, inbound, received_at)

    assert module._sms_extract_scheduled_callback_reference(inbound) == "In Three Weeks Time"
    assert module._sms_extract_scheduled_callback_reference(inbound, received_at) == "September 30, 2026"
    assert module._sms_is_post_handoff_callback_update(row, inbound) is True
    assert decision["callback_time"] == "September 30, 2026"
    assert decision["call_booking_status"] == "scheduled_callback"
    assert decision["block_reply"] is True
    assert decision["handoff_needed"] is True


def test_sms_busy_self_initiated_followup_supplies_contact_without_takeover(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Im working right now in my other job I let you know in the afternoon"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_self_initiated_deferred_contact(inbound) is True
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert decision["alert_needed"] is False
    assert decision["send_reply_before_handoff"] is False
    assert decision["handoff_type"] == ""
    assert decision["call_booking_status"] == "interested_no_call"
    assert decision["callback_time"] == ""
    assert decision["reply_text"] == "Sounds good—I’ll be here when you’re ready."

    explicit = module._sms_fast_decision({}, "I'm busy; please call me tomorrow afternoon")
    assert module._sms_is_self_initiated_deferred_contact(
        "I'm busy; please call me tomorrow afternoon"
    ) is False
    assert explicit["call_booking_status"] == "scheduled_callback"
    assert explicit["callback_time"] == "Tomorrow Afternoon"


def test_sms_agent_will_call_gets_number_without_invented_callback(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    decision = module._sms_fast_decision({}, "I will call you")

    assert module._sms_is_self_initiated_deferred_contact("I will call you") is True
    assert decision["handoff_type"] == "DEFERRED HOT LEAD"
    assert decision["alert_needed"] is True
    assert decision["handoff_needed"] is False
    assert decision["call_booking_status"] == "interested_no_call"
    assert decision["callback_time"] == ""
    assert decision["reason"] == "Agent will initiate contact later; acknowledged without a callback question or owner takeover"
    assert decision["reply_text"] == "Sounds good—I’ll be here when you’re ready."

    immediate = module._sms_fast_decision({}, "I will call you now")
    assert module._sms_is_self_initiated_deferred_contact("I will call you now") is False
    assert immediate["handoff_type"] == "CALL REQUESTED"


def test_sms_unconditional_reach_out_promise_gets_terminal_ack_without_callback(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Thank you for your information. I'll reach out to you soon."

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_self_initiated_deferred_contact(inbound) is True
    assert decision["reply_text"] == "Sounds good—I’ll be here when you’re ready."
    assert decision["response_id"] == "self_initiated_contact_ack"
    assert decision["call_booking_status"] == "interested_no_call"
    assert decision["callback_time"] == ""
    assert decision["handoff_type"] == ""
    assert decision["handoff_needed"] is False
    assert decision["alert_needed"] is False


def test_sms_team_keisha_text_stop_to_quit_is_suppressed_without_link(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = (
        "Join #TeamKeisha tomorrow for a day of Get Out the Vote action, including phone banking. "
        "Tomorrow, October 17 | 11:00 AM - 3:00 PM. Text STOP to quit"
    )
    before = {index: list(row) for index, row in sheet.rows.items()}

    result = TestClient(module.app).post(
        "/sms-chatbot",
        data={"token": "secret-token", "action": "incoming_sms", "phone": "7703419929",
              "message": inbound, "message_id": "team-keisha-text-stop"},
    ).json()

    assert module._sms_is_automated_promotional_sms(inbound) is True
    assert result["should_reply"] is False
    assert result["handoff_needed"] is False
    assert result["needs_review"] is False
    assert sheet.rows == before
    assert sender.calls == []


def test_sms_offtopic_commercial_bot_sequence_is_suppressed_before_sheet_or_send(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    phone = "3128784883"
    messages = [
        "Hi Larry, this is Mike in Atlanta. Our crew is working in your area this week, free quotes on tree trimming",
        "Awesome, glad you're interested! Are you looking to get a tree trimmed or do you need a removal done?",
        "Sounds good on the trimming. How big is the tree roughly, small, medium, large? Or feel free to send a photo",
    ]
    before = {index: list(row) for index, row in sheet.rows.items()}

    for index, inbound in enumerate(messages, start=1):
        result = TestClient(module.app).post(
            "/sms-chatbot",
            data={"token": "secret-token", "action": "incoming_sms", "phone": phone,
                  "message": inbound, "message_id": f"tree-vendor-{index}"},
        ).json()
        assert result["should_reply"] is False
        assert result["handoff_needed"] is False
        assert result["needs_review"] is False

    assert module._sms_is_automated_promotional_sms(messages[0]) is True
    assert module._sms_is_automated_promotional_sms(
        "Our crew is working on the property. Can you help with the lender?"
    ) is False
    assert module._sms_is_automated_promotional_sms(
        "I own a tree trimming company and need help with a short-sale listing."
    ) is False
    assert sheet.rows == before
    assert sender.calls == []


def test_sms_contract_send_information_request_uses_email_workflow(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    ask = module._sms_fast_decision({}, "I already have help, but please send me more information about your services.")
    assert ask["lead_status"] == "O"
    assert ask["reply_text"] == APPROVED_EMAIL_ADDRESS_REQUEST
    assert ask["conversation_done"] is False
    assert ask["handoff_needed"] is False
    assert ask["block_reply"] is False
    assert ask["call_booking_status"] == "information_requested"
    assert ask["callback_time"] == ""
    assert ask["info_email_approval_required"] is False

    provided = module._sms_fast_decision({}, "Please email the info to agent@example.com")
    assert provided["reply_text"] == "Yes, I'll send it to agent@example.com now."
    assert provided["lead_status"] == "Y"
    assert provided["handoff_needed"] is False
    assert provided["block_reply"] is False
    assert provided["handoff_type"] == ""
    assert provided["call_booking_status"] == "information_requested"
    assert provided["callback_time"] == ""
    assert provided["info_email_to"] == "agent@example.com"
    assert provided["info_email_approval_required"] is False
    assert module._sms_should_reply(provided, 0) is True


def test_sms_contract_no_current_help_gets_conversational_service_explanation(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Hi there, actually I do not have anyone helping starting process"

    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_has_no_current_short_sale_help(inbound) is True
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert "lender paperwork, calls, follow-up, and negotiations through approval" in decision["reply_text"]
    assert decision["reply_text"].endswith("Would you like to go over everything briefly by phone?")
    assert module._sms_has_no_current_short_sale_help("I don't need help") is False
    assert module._sms_has_no_current_short_sale_help("I already have someone helping") is False


def test_sms_contract_title_company_confusion_gets_role_clarification(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision(
        {},
        "I already have a title company I'm working for if that's what you mean",
    )
    assert decision["lead_status"] == "Y"
    assert decision["conversation_done"] is False
    assert decision["handoff_needed"] is False
    assert "Crisp isn't a title company" in decision["reply_text"]
    assert "lender-side short-sale" in decision["reply_text"]


def test_sms_contract_title_company_doing_it_is_terminal_rejection(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    inbound = "Hi. I have a title company doing it thanks."
    decision = module._sms_fast_decision({}, inbound)

    assert module._sms_is_title_company_coverage_rejection(inbound) is True
    assert decision["lead_status"] == "H"
    assert decision["conversation_done"] is True
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["call_booking_status"] == "closed_no_interest"
    assert decision["reply_text"] == module.SMS_ALREADY_HAS_HELP_REPLY


def test_sms_contract_service_info_request_is_answered_before_email_followup(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision(
        {"email": "agent@example.com"},
        "We are working with a HUD Housing Counselor, but I will take more info on your services just in case",
    )
    assert decision["lead_status"] == "O"
    assert decision["conversation_done"] is True
    assert decision["reply_text"] == "Yes, I'll send it to agent@example.com now."
    assert decision["handoff_needed"] is False
    assert decision["block_reply"] is False
    assert decision["handoff_type"] == ""
    assert decision["call_booking_status"] == "information_requested"
    assert decision["callback_time"] == ""
    assert decision["info_email_to"] == "agent@example.com"
    assert decision["info_email_approval_required"] is False
    assert module._sms_should_reply(decision, 0) is True


def test_sms_contract_regulatory_license_question_hands_off_without_ai_reply(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision(
        {},
        "We are licensed debt adjusters, which is required by statute in New Hampshire. Are you licensed?",
    )
    assert decision["lead_status"] == "Y"
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True
    assert decision["reply_text"] == ""
    assert decision["handoff_type"] == "COMPLIANCE / LICENSING QUESTION"

    attorney = module._sms_fast_decision({}, "Are you licensed as an attorney?")
    assert attorney["handoff_needed"] is False
    assert "not an attorney" in attorney["reply_text"]


def test_sms_contract_historical_compound_regressions_route_correctly(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )

    future = module._sms_fast_decision(
        {},
        "I have these handled, but future short sales are stacking up and I am interested in what you have to say.",
    )
    assert future["lead_status"] in {"O", "Y"}
    assert "marked online" not in future["reply_text"]

    review = module._sms_fast_decision(
        {},
        "I am handling it myself, but I am willing to review what you offer.",
    )
    assert "crispshortsales.com" not in review["reply_text"]
    assert "lender" in review["reply_text"].lower()

    percentage = module._sms_fast_decision({}, "What percentage do you collect? My current company takes 1%.")
    assert percentage["handoff_type"] != "STATS QUESTION"
    assert "flat fee" in percentage["reply_text"].lower()


def test_sms_contract_existing_crisp_and_fee_stays_r_handoff(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, "We already work with Yoni at Crisp. What is your fee?")
    assert decision["lead_status"] == "R"
    assert decision["handoff_needed"] is True
    assert decision["block_reply"] is True
    assert decision["reply_text"] == ""


def test_sms_contract_fee_with_present_help_or_call_answers_then_freezes(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    for inbound, expected_callback in (
        ("Call me tomorrow at 10. What's your fee?", "Tomorrow at 10"),
        ("I am handling it myself but would love help getting it approved quicker. How much do you charge?", ""),
    ):
        decision = module._sms_fast_decision({}, inbound)
        assert decision["lead_status"] == "Y"
        assert decision["handoff_needed"] is True
        assert decision["block_reply"] is False
        assert decision["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
        assert decision["response_id"] == "fee_specific"
        assert decision["send_reply_before_handoff"] is True
        assert decision["bypass_reply_cap"] is False
        assert decision["callback_time"] == expected_callback
        assert decision["call_booking_status"] == ("scheduled_callback" if expected_callback else "")
        assert module._sms_should_reply(decision, 2) is True
        assert module._sms_should_reply(decision, 3) is False


def test_sms_contract_language_and_fee_compound_answers_both(monkeypatch):
    module, _sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    decision = module._sms_fast_decision({}, "Do you speak Spanish and what is your fee?")
    assert decision["handoff_needed"] is False
    assert "don't speak Spanish" in decision["reply_text"]
    assert decision["reply_text"] == (
        f"{APPROVED_SPECIFIC_FEE_REPLY} No, I'm sorry, I don't speak Spanish, but I'd still be happy to help in English."
    )
    assert decision["response_id"] == "fee_specific"
    assert decision["block_reply"] is False


def test_sms_contract_ordinary_closeout_does_not_block_later_question(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    client = TestClient(module.app)
    first = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "I already have help, thank you.",
            "message_id": "closeout-reopen-1",
        },
    ).json()
    assert first["lead_status"] == "H"
    assert sheet.rows[2][19] == "FALSE"

    second = client.post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Actually, what is your fee?",
            "message_id": "closeout-reopen-2",
        },
    ).json()
    assert second["should_reply"] is True
    assert second["lead_status"] == "O"
    assert second["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert second["response_id"] == "fee_specific"
    assert second["conversation_done"] is True
    assert second["handoff_needed"] is False
    assert sheet.rows[2][19] == "FALSE"


def test_sms_contract_first_fee_answer_after_closeout_bypasses_reply_cap_once(monkeypatch):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][10] = "O"
    sheet.rows[2][13] = "done"
    sheet.rows[2][16] = "FALSE"
    sheet.rows[2][17] = json.dumps(
        [
            {"role": "assistant", "text": "I help with the lender paperwork and negotiations."},
            {"role": "assistant", "text": "No, I'm not a real estate agent."},
            {"role": "assistant", "text": "Understood. Thanks for letting me know."},
        ]
    )
    sheet.rows[2][18] = "3"
    sheet.rows[2][19] = "FALSE"

    body = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "What's your fee for this service?",
            "message_id": "fee-after-closeout-1",
        },
    ).json()

    assert body["should_reply"] is True
    assert body["lead_status"] == "O"
    assert body["conversation_done"] is True
    assert body["handoff_needed"] is False
    assert body["reply_text"] == APPROVED_SPECIFIC_FEE_REPLY
    assert body["response_id"] == "fee_specific"
    assert sheet.rows[2][13] == "done"
    assert sheet.rows[2][16] == "FALSE"
    assert sheet.rows[2][19] == "FALSE"
    assert sheet.rows[2][18] == "3"

    receipt = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token", "action": "reply_sent", "phone": "+19542357723",
            "reply_text": body["reply_text"], "sent_at": "2026-09-12T16:00:00+00:00",
        },
    ).json()
    assert receipt["ok"] is True
    assert receipt["duplicate"] is False
    assert sheet.rows[2][18] == "4"
    assert json.loads(sheet.rows[2][17])[-1]["response_id"] == "fee_specific"
    repeated = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token", "action": "incoming_sms", "phone": "+19542357723",
            "message": "How much exactly?", "message_id": "fee-after-closeout-repeat",
        },
    ).json()
    assert repeated["should_reply"] is False
    assert repeated["reply_text"] == ""
    assert repeated["handoff_needed"] is True
    assert repeated["handoff_type"] == "FEE QUESTION FOLLOW-UP"
    assert sheet.rows[2][18] == "4"
    assert sender.calls == []


def test_sms_contract_manual_reply_is_terminal_takeover(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    response = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "manual_reply_sent",
            "request_id": "manual-receipt-1",
            "phone": "+19542357723",
            "reply_text": "I can call you this afternoon.",
            "sent_at": "2026-10-26T15:30:49+00:00",
        },
    )
    assert response.status_code == 200
    assert response.json()["manual_takeover"] is True
    assert sheet.rows[2][13] == "handoff"
    assert sheet.rows[2][16] == "TRUE"
    assert sheet.rows[2][19] == "TRUE"
    first = response.json()
    repeated = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "manual_reply_sent",
            "request_id": "manual-receipt-1",
            "phone": "+19542357723",
            "reply_text": "I can call you this afternoon.",
            "sent_at": "2026-10-26T15:30:49+00:00",
        },
    ).json()
    assert repeated["duplicate"] is True
    assert repeated["receipt_id"] == first["receipt_id"]
    matching = [entry for entry in json.loads(sheet.rows[2][17]) if entry.get("receipt_id") == first["receipt_id"]]
    assert len(matching) == 1
    assert matching[0]["manual"] is True


def test_sms_contract_reply_cap_always_hands_off_substantive_inbound(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][18] = "3"
    body = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "What is your fee?",
            "message_id": "cap-handoff-1",
        },
    ).json()
    assert body["should_reply"] is False
    assert body["handoff_needed"] is True
    assert body["handoff_type"] == "MAX REPLIES REACHED"
    assert sheet.rows[2][19] == "TRUE"


@pytest.mark.parametrize(
    ("message", "expected_status"),
    [
        ("No, thank you. Five thousand dollars is insane.", "R"),
        ("We have someone now, but I'll keep your information for the future.", "O"),
    ],
)
def test_sms_contract_reply_cap_preserves_terminal_negative_and_future_only_closeouts(
    monkeypatch, message, expected_status
):
    module, sheet, sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][18] = "3"

    body = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": message,
            "message_id": "cap-terminal-closeout-1",
        },
    ).json()

    assert body["should_reply"] is False
    assert body["lead_status"] == expected_status
    assert body["conversation_done"] is True
    assert body["handoff_needed"] is False
    assert sheet.rows[2][13] == "done"
    assert sheet.rows[2][16] == "FALSE"
    assert sheet.rows[2][19] == "FALSE"
    assert sender.calls == []


def test_sms_contract_equator_reply_bypasses_cap_without_takeover(monkeypatch):
    module, sheet, _sender = _import_webhook_server(
        monkeypatch,
        sender_result=FakeSendResult(success=True),
    )
    sheet.rows[2][18] = "3"

    body = TestClient(module.app).post(
        "/sms-chatbot",
        data={
            "token": "secret-token",
            "action": "incoming_sms",
            "phone": "+19542357723",
            "message": "Can you handle the file in Equator?",
            "message_id": "equator-cap-1",
        },
    ).json()

    assert body["should_reply"] is True
    assert body["reply_text"] == module.EQUATOR_PORTAL_REPLY
    assert body["lead_status"] == "Y"
    assert body["handoff_needed"] is False
    assert sheet.rows[2][13] == "active"
    assert sheet.rows[2][16] == "FALSE"
    assert sheet.rows[2][19] == "FALSE"


def test_sms_contract_source_contains_retry_and_truthfulness_guards():
    chatbot = (ROOT / "apps_script" / "sms_chatbot.js").read_text()
    outbox = (ROOT / "apps_script" / "sms_outbox.js").read_text()
    unified = (ROOT / "apps_script" / "zz_unified_post.js").read_text()
    assert "currentCount >= 3" in chatbot
    assert "SMS_CONVERSATION_LEASE_" in chatbot
    assert "You are not a chatbot. You are a real person texting." not in chatbot
    assert "never claim that a physical action" in chatbot
    assert "if (retryable) break;" in outbox
    register_pending = outbox.split("function registerPendingSmsSendV10_", 1)[1].split(
        "function claimPendingSmsSendV10_", 1
    )[0]
    assert "tryLock(3000)" in register_pending
    assert "SMS_PENDING_REGISTRATION_BUSY" in register_pending
    assert "saveSmsInboundDecisionSnapshotV10_" in outbox
    assert "waitLock(10000)" not in register_pending
    claim_pending = outbox.split("function claimPendingSmsSendV10_", 1)[1].split(
        "function markPendingSmsSendStartedV10_", 1
    )[0]
    assert "tryLock(3000)" in claim_pending
    assert "waitLock" not in claim_pending
    incoming_branch = unified.split('if (action === "incoming_sms")', 1)[1].split(
        'if (action === "reply_sent")', 1
    )[0]
    assert "enqueueIncomingSmsV10_(body, requestId)" in incoming_branch
    assert "handleIncomingSms_(body)" not in incoming_branch
    matched_branch = chatbot.split("if (ruleResult.matched)", 1)[1].split(
        "let decision = getAiDecision_", 1
    )[0]
    assert matched_branch.index("sendHandoffEmail_(") < matched_branch.index("updateRowFields_(sheet, row, updates)")
    assert "intent_contract_v3" in unified
    assert "function testSmsIntentContractV3_" in chatbot
    suppressor = unified.split("function shouldSuppressUnifiedDuplicateInbound_", 1)[1].split(
        "function markUnifiedInboundProcessed_", 1
    )[0]
    assert "cache.put" not in suppressor
