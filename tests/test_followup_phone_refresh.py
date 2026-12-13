import importlib.machinery
import os
import re
import sys
import types
from pathlib import Path
from datetime import datetime, timedelta

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ.setdefault("GOOGLE_API_KEY", "test")
os.environ.setdefault("GOOGLE_CX", "test")
os.environ.setdefault("GSHEET_ID", "test_sheet")
os.environ.setdefault("GCP_SERVICE_ACCOUNT_JSON", "{}")
os.environ.setdefault("SMS_GATEWAY_API_KEY", "dummy")


dummy_sheet = types.SimpleNamespace(col_values=lambda idx: [], row_count=2)
dummy_workbook = types.SimpleNamespace(sheet1=dummy_sheet, worksheet=lambda name: dummy_sheet)
dummy_client = types.SimpleNamespace(open_by_key=lambda key: dummy_workbook)

sys.modules["gspread"] = types.SimpleNamespace(authorize=lambda creds: dummy_client)

fake_openai = types.SimpleNamespace(__spec__=importlib.machinery.ModuleSpec("openai", None))
sys.modules["openai"] = fake_openai


class _DummyCreds:
    @staticmethod
    def from_service_account_info(info, scopes=None):
        return _DummyCreds()


discovery_module = types.ModuleType("googleapiclient.discovery")
discovery_module.build = lambda *args, **kwargs: object()

googleapiclient_module = types.ModuleType("googleapiclient")
googleapiclient_module.discovery = discovery_module
sys.modules["googleapiclient"] = googleapiclient_module
sys.modules["googleapiclient.discovery"] = discovery_module

service_account_module = types.ModuleType("google.oauth2.service_account")
service_account_module.Credentials = _DummyCreds

sys.modules.setdefault("google", types.ModuleType("google"))
oauth2_module = sys.modules.setdefault("google.oauth2", types.ModuleType("google.oauth2"))
setattr(oauth2_module, "service_account", service_account_module)
sys.modules["google.oauth2.service_account"] = service_account_module

import bot_min


class _FakeRequest:
    def __init__(self, payload):
        self._payload = payload

    def execute(self):
        return self._payload


class _FailingRequest:
    def __init__(self, exc):
        self._exc = exc

    def execute(self):
        raise self._exc


class _FakeValuesAPI:
    def __init__(self):
        self._ranges = []
        self._batch_updates = []

    def batchGet(self, spreadsheetId, ranges, majorDimension, valueRenderOption):
        self._ranges.extend(ranges)
        if majorDimension == "COLUMNS":
            return _FakeRequest(
                {
                    "valueRanges": [
                        {"values": [["2024-01-01T10:00:00-05:00"]]},
                        {"values": [[]]},
                    ]
                }
            )
        if majorDimension == "ROWS":
            row = [""] * bot_min.MIN_COLS
            row[bot_min.COL_FIRST] = "Sam"
            row[bot_min.COL_PHONE] = "5550001111"
            row[bot_min.COL_STREET] = "123 Main St"
            row[bot_min.COL_INIT_TS] = "2024-01-01T10:00:00-05:00"
            return _FakeRequest({"valueRanges": [{"values": [row]}]})
        raise AssertionError(f"Unexpected batchGet: {ranges}")

    def get(self, spreadsheetId, range, majorDimension, valueRenderOption):
        if range == "sms_pending_sends!A2:S":
            return _FakeRequest({"values": []})
        self._ranges.append(range)
        if range.endswith("!1:1"):
            return _FakeRequest({"values": [["agent_name", "last_name", "phone"]]})
        if range.endswith("!C2:C2"):
            return _FakeRequest({"values": [["5559998888"]]})
        raise AssertionError(f"Unexpected range: {range}")

    def batchGet(self, spreadsheetId, ranges, majorDimension, valueRenderOption):
        self._ranges.extend(ranges)
        init_col = bot_min._col_index_to_letter(bot_min.COL_INIT_TS)
        fu_flag_col = bot_min._col_index_to_letter(bot_min.COL_REPLY_FLAG)
        row_range = f"{bot_min.GSHEET_TAB}!A2:{bot_min.FOLLOWUP_READ_END_COL}2"

        if ranges == [
            f"{bot_min.GSHEET_TAB}!{init_col}2:{init_col}2",
            f"{bot_min.GSHEET_TAB}!{fu_flag_col}2:{fu_flag_col}2",
        ]:
            return _FakeRequest({
                "valueRanges": [
                    {"values": [["2024-01-01T10:00:00-05:00"]]},
                    {"values": [[""]]},
                ]
            })

        if ranges == [row_range]:
            row = [""] * bot_min.MIN_COLS
            row[bot_min.COL_FIRST] = "Sam"
            row[bot_min.COL_PHONE] = "5550001111"
            row[bot_min.COL_STREET] = "123 Main St"
            row[bot_min.COL_INIT_TS] = "2024-01-01T10:00:00-05:00"
            return _FakeRequest({"valueRanges": [{"values": [row]}]})

        raise AssertionError(f"Unexpected ranges: {ranges}")

    def batchUpdate(self, spreadsheetId, body):
        self._batch_updates.append(body)
        return _FakeRequest({"updated": True})


class _FakeSheetsService:
    def __init__(self):
        self.values_api = _FakeValuesAPI()

    def spreadsheets(self):
        return self

    def values(self):
        return self.values_api


def test_queue_timestamp_repair_writes_only_receipt_and_preserves_earlier_reply_cutoff(monkeypatch):
    import json
    row = [""] * 28
    row[0], row[2], row[4], row[7], row[22], row[27] = (
        "Taylor", "904-541-0180", "440 W 23rd Street", "x", "2026-10-25T08:01:21-04:00", "44486664")
    entry = [""] * 19
    entry[0], entry[1], entry[2], entry[3], entry[4] = (
        row[22], "sent", "scheduler-initial-6412-9df9ef38c2fc8954", "initial-6412-9df9ef38c2fc8954", "9045410180")
    entry[6] = "__initial_outreach__:" + json.dumps({"crm_row": 6412, "stable_id": row[27]})
    entry[8], entry[13], entry[14], entry[17] = row[22], "2026-10-25T08:02:21-04:00", "2026-10-25T08:02:30-04:00", 6412
    class API:
        def __init__(self): self.updates = []
        def get(self, **kwargs):
            return _FakeRequest({"values": [row if kwargs["range"].endswith(":AB6412") else [entry[14]]]})
        def batchUpdate(self, **kwargs):
            self.updates.extend(kwargs["body"]["data"])
            return _FakeRequest({})
    api = API()
    monkeypatch.setattr(bot_min, "sheets_service", types.SimpleNamespace(
        spreadsheets=lambda: types.SimpleNamespace(values=lambda: api)))
    old = bot_min._parse_sheet_datetime(row[22])
    assert bot_min._reconcile_queue_time_marker(6412, row, old, [entry]) == bot_min._parse_sheet_datetime(entry[14])
    assert [item["range"] for item in api.updates] == ["Sheet1!W6412", "Sheet1!Z6412"]
    assert "initial_sms_reply_cutoff=" + old.isoformat() in api.updates[1]["values"][0][0]


def test_followup_reply_lookup_uses_earlier_reconciled_cutoff(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_CONTACT_REASON] = "initial_sms_reply_cutoff=2026-07-24T10:59:00-04:00"
    seen = []
    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda phone, since: seen.append(since) or True)
    monkeypatch.setattr(bot_min, "mark_reply", lambda row: None)
    bot_min._follow_up_pass()
    assert seen == ["2026-07-24T10:59:00-04:00"]


def test_send_sms_followup_queues_tasker_outbox_before_direct_sender(monkeypatch):
    posts = []

    class _Response:
        status_code = 200
        text = ""

        def json(self):
            return {
                "ok": True,
                "queued": True,
                "request_id": "scheduler-followup-12-test",
                "message_id": "followup-12-test",
                "pending_row": 44,
            }

    def _fake_post(url, json, timeout):
        posts.append({"url": url, "json": json, "timeout": timeout})
        return _Response()

    class _NoDirectSender:
        def send_with_diagnostics(self, *_args, **_kwargs):
            raise AssertionError("follow-up should use the Tasker outbox before direct send")

    monkeypatch.setattr(bot_min, "SMS_ENABLE", True)
    monkeypatch.setattr(bot_min, "SMS_TEST_MODE", False)
    monkeypatch.setattr(bot_min, "TASKER_TRANSPORT_HEALTH_URL", "https://script.example/exec")
    monkeypatch.setattr(bot_min, "SMS_CHATBOT_ALLOWED_TOKEN", "token")
    monkeypatch.setattr(bot_min, "SMS_SENDER", _NoDirectSender())
    monkeypatch.setattr(bot_min.requests, "post", _fake_post)
    monkeypatch.setattr(
        bot_min,
        "mark_followup",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("follow-up should be marked only from Apps Script receipt")
        ),
    )

    bot_min.send_sms(
        phone="555-111-2222",
        first="Alex",
        address="123 Main",
        row_idx=12,
        follow_up=True,
        stable_id="zpid-12",
    )

    assert len(posts) == 1
    body = posts[0]["json"]
    assert posts[0]["timeout"] == 20
    assert body["action"] == "enqueue_followup_sms"
    assert body["row"] == 12
    assert body["crm_row"] == 12
    assert body["phone"] == "15551112222"
    assert body["stable_id"] == "zpid-12"
    assert body["message_id"].startswith("followup-12-")
    assert body["request_id"].startswith("scheduler-followup-12-")


def test_followup_enqueue_contention_retries_same_id_without_direct_send(monkeypatch):
    posts = []

    class _BusyResponse:
        status_code = 200
        text = ""

        def json(self):
            return {"ok": False, "queued": False, "retryable": True, "error": "outbox busy"}

    def _fake_post(_url, json, timeout):
        posts.append(json)
        return _BusyResponse()

    class _NoDirectSender:
        def send_with_diagnostics(self, *_args, **_kwargs):
            raise AssertionError("contention must not fall back to an unconfirmed direct send")

    monkeypatch.setattr(bot_min, "SMS_ENABLE", True)
    monkeypatch.setattr(bot_min, "SMS_TEST_MODE", False)
    monkeypatch.setattr(bot_min, "TASKER_TRANSPORT_HEALTH_URL", "https://script.example/exec")
    monkeypatch.setattr(bot_min, "SMS_CHATBOT_ALLOWED_TOKEN", "token")
    monkeypatch.setattr(bot_min, "SMS_SENDER", _NoDirectSender())
    monkeypatch.setattr(bot_min.requests, "post", _fake_post)
    monkeypatch.setattr(bot_min.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(
        bot_min, "mark_followup",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("no receipt, no sheet mark")),
    )

    bot_min.send_sms(phone="555-111-2222", first="Alex", address="123 Main", row_idx=12, follow_up=True)

    assert len(posts) == 2
    assert posts[0]["message_id"] == posts[1]["message_id"]
    assert posts[0]["request_id"] == posts[1]["request_id"]


def test_follow_up_uses_latest_sheet_phone(monkeypatch):
    fake_service = _FakeSheetsService()
    sent = {}

    monkeypatch.setattr(bot_min, "sheets_service", fake_service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)

    def _capture_send(phone, first, address, row_idx, follow_up=False, stable_id=""):
        sent["phone"] = phone
        sent["row_idx"] = row_idx
        sent["follow_up"] = follow_up

    monkeypatch.setattr(bot_min, "send_sms", _capture_send)

    bot_min._follow_up_pass()

    assert sent["phone"] == "5559998888"
    assert sent["row_idx"] == 2
    assert sent["follow_up"] is True


class _ConfiguredFollowupValuesAPI:
    def __init__(self, row, init_scan_value=None):
        self.row = row
        self.init_scan_value = (
            row[bot_min.COL_INIT_TS]
            if init_scan_value is None
            else init_scan_value
        )
        self.column_render_option = None
        self.row_ranges = []

    def batchGet(self, spreadsheetId, ranges, majorDimension, valueRenderOption):
        init_col = bot_min._col_index_to_letter(bot_min.COL_INIT_TS)
        fu_flag_col = bot_min._col_index_to_letter(bot_min.COL_REPLY_FLAG)
        row_range = f"{bot_min.GSHEET_TAB}!A2:{bot_min.FOLLOWUP_READ_END_COL}2"

        if ranges == [
            f"{bot_min.GSHEET_TAB}!{init_col}2:{init_col}2",
            f"{bot_min.GSHEET_TAB}!{fu_flag_col}2:{fu_flag_col}2",
        ]:
            self.column_render_option = valueRenderOption
            return _FakeRequest({
                "valueRanges": [
                    {"values": [[self.init_scan_value]]},
                    {"values": [[self.row[bot_min.COL_REPLY_FLAG]]]},
                ]
            })
        if ranges == [row_range]:
            self.row_ranges.extend(ranges)
            end_column = re.fullmatch(r"[^!]+!A2:([A-Z]+)2", row_range).group(1)
            width = 0
            for letter in end_column:
                width = width * 26 + ord(letter) - ord("A") + 1
            # Sheets cannot return AB when the caller only requested A:Z.
            return _FakeRequest({"valueRanges": [{"values": [self.row[:width]]}]})
        raise AssertionError(f"Unexpected ranges: {ranges}")

    def get(self, spreadsheetId, range, majorDimension, valueRenderOption):
        if range == "sms_pending_sends!A2:S":
            return _FakeRequest({"values": []})
        if range.endswith("!1:1"):
            return _FakeRequest({"values": [["agent_name", "last_name", "phone"]]})
        if range.endswith("!C2:C2"):
            return _FakeRequest({"values": [[self.row[bot_min.COL_PHONE]]]})
        raise AssertionError(f"Unexpected range: {range}")


class _ConfiguredFollowupSheetsService:
    def __init__(self, row, init_scan_value=None):
        self.values_api = _ConfiguredFollowupValuesAPI(row, init_scan_value)

    def spreadsheets(self):
        return self

    def values(self):
        return self.values_api


def _followup_test_row():
    row = [""] * bot_min.MIN_COLS
    row[bot_min.COL_FIRST] = "Sam"
    row[bot_min.COL_PHONE] = "5550001111"
    row[bot_min.COL_STREET] = "123 Main St"
    row[bot_min.COL_INIT_TS] = "2026-07-24T11:00:00-04:00"
    return row


def test_corrected_followup_uses_handset_identity_but_terminal_receipt_cadence(monkeypatch):
    import json
    from corrected_phone_contact import HOLD_NOTE, MARKER, prepare
    row = [""] * 45
    for i, value in {0: "Judy", 1: "Wang", 2: "214-500-7663", 4: "120 Piping Rock Dr",
                     5: "Fort Worth", 6: "TX", 7: "x", 8: "x", 9: HOLD_NOTE,
                     22: 46323.48573880787, 23: "2026-10-26T15:00:00Z",
                     27: "340857261", 30: "phone_identity_review_required"}.items():
        row[i] = value
    entries = []
    for phone, prefix, request, date in [
        ("2145007663", "__initial_outreach__:", "render-initial-2-98ffb61bfde011ac", "2026-10-28T15:39:33.402Z"),
        ("2193970173", "__scheduled_followup__:", "old-followup", row[23]),
    ]:
        e = [""] * 19
        e[0], e[1], e[2], e[3], e[4] = date, "sent", request, request, phone
        if phone == "2145007663":
            e[3] = request.removeprefix("render-")
        e[6] = prefix + json.dumps({"crm_row": 2, "stable_id": row[27]})
        e[13], e[14], e[17] = date, date, 2
        entries.append(e)
    entries[0][0], entries[0][13] = "2026-10-28T15:38:12.911Z", "2026-10-28T15:39:25.147Z"
    episode = prepare(2, row, [row], entries, {
        "formerPhone": "2193970173", "initialRequestId": entries[0][2],
        "formerFollowupRequestId": "old-followup"}, bot_min._parse_sheet_datetime)
    row[9] = ""; row[25] = MARKER + " " + json.dumps(episode)
    service = _ConfiguredFollowupSheetsService(row)
    original_get = service.values_api.get
    def get(**kwargs):
        if kwargs["range"] == "sms_pending_sends!A2:S":
            return _FakeRequest({"values": entries})
        if kwargs["range"] == "Sheet1!A2:AS2":
            return _FakeRequest({"values": [row]})
        return original_get(**kwargs)
    service.values_api.get = get
    sent, cadence = [], []
    monkeypatch.setenv("VIDEO_FOLLOWUP_ENABLED", "true")
    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda ts, *args, **kwargs:
                        cadence.append(ts) or bot_min.FU_HOURS)
    monkeypatch.setattr(bot_min, "send_sms", lambda **kwargs: sent.append(kwargs))
    bot_min._follow_up_pass()
    assert len(sent) == 1
    context = sent[0]["text_followup_context"]
    assert context["initial_sent_at"] == "2026-10-28T15:39:27.833Z"
    assert context["initial_receipt"]["sent_at"] == "2026-10-28T15:39:33.402Z"
    assert context["video_variant"] == "text"
    assert cadence and all(ts == bot_min._parse_sheet_datetime(entries[0][14]) for ts in cadence)
    assert row[22] == 46323.48573880787


def _video_followup_sheet_fixture(monkeypatch, *, elapsed_hours, already_followed_up=False):
    # These cases exercise eligibility inside a business window. Weekends and
    # off-hours must not prevent the tests from actually reaching those guards.
    class Weekday(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromisoformat("2026-10-30T16:00:00-04:00").astimezone(tz)

    monkeypatch.setattr(bot_min, "datetime", Weekday)
    row = _followup_test_row()
    row[bot_min.COL_INIT_TS] = "2026-10-13T15:18:24-04:00"
    row[bot_min.COL_ZPID] = "461997112"
    if already_followed_up:
        row[bot_min.COL_REPLY_FLAG] = "x"
        row[bot_min.COL_FU_TS] = "2026-10-14T10:01:00-04:00"
    service = _ConfiguredFollowupSheetsService(row)
    prepared, selected, posts = [], [], []
    fallback = bot_min.SMS_FU_TEMPLATE.format(address=row[bot_min.COL_STREET])
    video_message = "Hey Sam, here's a quick video. https://go.crispshortsales.com/v/" + "b" * 32

    def select(fallback_text, **context):
        selected.append(context)
        assert fallback_text == fallback
        return video_message, {
            **context, "followup_key": "a" * 64, "video_variant": "video",
            "video_job_id": "b" * 32, "message_id": "followup-video-" + "a" * 24,
            "video_speech_proof": {"accepted": True, "video_job_id": "b" * 32,
                                   "media_sha256": "c" * 64},
        }

    def post(url, json, timeout):
        assert url == "https://script.example.test/exec"
        assert json["action"] == "enqueue_followup_sms"
        posts.append(json)
        return types.SimpleNamespace(status_code=200, text="", json=lambda: {"ok": True, "queued": True})

    monkeypatch.setenv("VIDEO_FOLLOWUP_ENABLED", "true")
    monkeypatch.setitem(sys.modules, "video_followup", types.SimpleNamespace(
        prepare_for_followup=lambda **context: prepared.append(context),
        select_for_followup=select,
    ))
    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "SMS_ENABLE", True)
    monkeypatch.setattr(bot_min, "SMS_TEST_MODE", False)
    monkeypatch.setattr(bot_min, "TASKER_TRANSPORT_HEALTH_URL", "https://script.example.test/exec")
    monkeypatch.setattr(bot_min, "SMS_CHATBOT_ALLOWED_TOKEN", "unit-test-token")
    monkeypatch.setattr(bot_min.requests, "post", post)
    monkeypatch.setattr(bot_min, "check_reply", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *_args, **_kwargs: elapsed_hours)
    monkeypatch.setattr(bot_min, "_pace_followup_sms_batch", lambda _count: None)
    return types.SimpleNamespace(row=row, service=service, prepared=prepared, selected=selected,
                                 posts=posts, video_message=video_message)


def _text_only_review(monkeypatch, fixture, status="due_unsent", **overrides):
    fixture.row[bot_min.COL_STATE] = "NY"
    fixture.row[bot_min.COL_INIT_TS] = "2026-10-30T10:00:00-04:00"
    fixture.service.values_api.init_scan_value = fixture.row[bot_min.COL_INIT_TS]
    item = {"row": 2, "phone": re.sub(r"\D", "", fixture.row[bot_min.COL_PHONE])[-10:],
            "stable_id": fixture.row[bot_min.COL_ZPID],
            "initial_sent_at": fixture.row[bot_min.COL_INIT_TS],
            "status": status, "reason": "test_guard", "initial_contact_readback_verified": True,
            "current_initial_receipt": {"sent_at": "2026-10-30T14:00:01.000Z"}}
    item.update(overrides)
    monkeypatch.setenv("ORDINARY_TEXT_FOLLOWUPS_ONLY", "true")
    monkeypatch.setattr(bot_min, "review_followup_delivery", lambda: {"complete": True, "items": [item]})
    return item


@pytest.mark.parametrize("explicit", [True, False])
@pytest.mark.parametrize("prospective", [True, False])
def test_text_only_never_prepares_selects_or_audits_video(monkeypatch, explicit, prospective):
    import followup_comparison
    if prospective:
        monkeypatch.setattr(followup_comparison, "COMPARISON_START", "2026-10-30T12:00:00Z")
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=bot_min.FU_HOURS)
    reviewed = _text_only_review(monkeypatch, fixture)
    contexts = []
    marker_writes = []
    monkeypatch.setattr(bot_min, "mark_followup", lambda *args, **kwargs: marker_writes.append(args))
    def snapshot(**kwargs):
        contexts.append(kwargs)
        assert kwargs["initial_receipt"] == reviewed["current_initial_receipt"]
        return {**kwargs, "followup_key": "a" * 64,
                "message_id": "followup-video-" + "a" * 24}
    monkeypatch.setattr(sys.modules["video_followup"], "snapshot", snapshot, raising=False)
    bot_min._follow_up_pass(text_only=explicit)
    assert fixture.prepared == fixture.selected == []
    assert len(contexts) == len(fixture.posts) == 1
    body = fixture.posts[0]
    assert body["video_variant"] == "text" and body["video_job_id"] == ""
    expected = followup_comparison.render_text("Sam", "123 Main St") if prospective else bot_min.SMS_FU_TEMPLATE
    assert body["reply_text"] == expected
    assert "http" not in body["reply_text"] and "video_speech_proof" not in body
    assert marker_writes == []


@pytest.mark.parametrize("status", ["pending", "blocked", "sent", "deferred"])
def test_text_only_existing_or_ineligible_attempt_never_enqueues(monkeypatch, status):
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=bot_min.FU_HOURS)
    _text_only_review(monkeypatch, fixture, status)
    result = bot_min._follow_up_pass(only_rows={2}, text_only=True)
    assert result[0]["status"] == status
    assert fixture.prepared == fixture.selected == fixture.posts == []


@pytest.mark.parametrize("changed", [{"phone": "2125559999"}, {"stable_id": "other"},
                                     {"initial_sent_at": "2026-10-12T15:18:24-04:00"},
                                     {"initial_contact_readback_verified": False}])
def test_text_only_changed_or_unproved_episode_never_enqueues(monkeypatch, changed):
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=bot_min.FU_HOURS)
    _text_only_review(monkeypatch, fixture, **changed)
    result = bot_min._follow_up_pass(only_rows={2}, text_only=True)
    assert result[0]["status"] == "blocked"
    assert fixture.prepared == fixture.selected == fixture.posts == []


def test_text_only_incomplete_survey_fails_closed(monkeypatch):
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=bot_min.FU_HOURS)
    monkeypatch.setattr(bot_min, "review_followup_delivery", lambda: {"complete": False})
    assert bot_min._follow_up_pass(only_rows={2}, text_only=True) == [
        {"row": 2, "status": "blocked", "reason": "text_review_incomplete"}]
    assert fixture.prepared == fixture.selected == fixture.posts == []


def test_text_only_does_not_launch_historical_backlog(monkeypatch):
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=bot_min.FU_HOURS)
    _text_only_review(monkeypatch, fixture, current_initial_receipt={"sent_at": "2026-10-27T14:00:01Z"})
    result = bot_min._follow_up_pass(only_rows={2}, text_only=True)
    assert result[0]["reason"] == "historical_text_recovery_owner_review_required"
    assert fixture.prepared == fixture.selected == fixture.posts == []


def test_video_preparation_reads_stable_id_from_actual_requested_sheet_range(monkeypatch):
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=1)

    bot_min._follow_up_pass()

    assert len(fixture.prepared) == 1
    assert fixture.prepared[0]["stable_id"] == fixture.row[bot_min.COL_ZPID]
    assert fixture.prepared[0]["first_name"] == "Sam"
    assert fixture.service.values_api.row_ranges == [f"{bot_min.GSHEET_TAB}!A2:AB2"]
    assert fixture.selected == fixture.posts == []


def test_due_video_selection_and_enqueue_keep_requested_sheet_stable_id(monkeypatch):
    fixture = _video_followup_sheet_fixture(monkeypatch, elapsed_hours=bot_min.FU_HOURS)

    bot_min._follow_up_pass()

    assert fixture.prepared == []
    assert len(fixture.selected) == len(fixture.posts) == 1
    assert fixture.selected[0]["stable_id"] == fixture.row[bot_min.COL_ZPID]
    assert fixture.selected[0]["initial_sent_at"] == fixture.row[bot_min.COL_INIT_TS]
    body = fixture.posts[0]
    assert body["stable_id"] == body["zpid"] == fixture.row[bot_min.COL_ZPID]
    assert body["message"] == body["reply_text"] == fixture.video_message
    assert body["first_name"] == "Sam"
    assert body["message_id"] == "followup-video-" + "a" * 24
    assert body["request_id"] == "scheduler-" + body["message_id"]
    assert body["video_variant"] == "video"
    assert body["video_speech_proof"] == {"accepted": True, "video_job_id": "b" * 32,
                                          "media_sha256": "c" * 64}
    assert fixture.service.values_api.row_ranges == [f"{bot_min.GSHEET_TAB}!A2:AB2"]


@pytest.mark.parametrize("elapsed_hours", [1, 6])
def test_video_range_expansion_does_not_repeat_existing_followup(monkeypatch, elapsed_hours):
    fixture = _video_followup_sheet_fixture(
        monkeypatch, elapsed_hours=elapsed_hours, already_followed_up=True,
    )

    bot_min._follow_up_pass()

    assert fixture.prepared == fixture.selected == fixture.posts == []


def test_parse_sheet_datetime_accepts_native_sheet_serial():
    parsed = bot_min._parse_sheet_datetime(46254.759919143515)

    assert parsed is not None
    assert parsed.isoformat().startswith("2026-08-20T18:14:17")
    assert parsed.utcoffset() == timedelta(hours=-4)


def test_parse_sheet_datetime_accepts_google_formatted_value():
    parsed = bot_min._parse_sheet_datetime("8/20/2026 18:14:17")

    assert parsed is not None
    assert parsed.isoformat() == "2026-08-20T18:14:17-04:00"


def test_date_only_timestamp_requires_exact_sent_receipt(monkeypatch):
    sent_at = bot_min.SCHEDULER_TZ.localize(datetime(2026, 9, 30, 11, 27, 52))
    sent_serial = (sent_at.replace(tzinfo=None) - datetime(1899, 12, 30)).total_seconds() / 86400

    class ReceiptValuesAPI:
        def batchGet(self, spreadsheetId, ranges, majorDimension, valueRenderOption):
            assert valueRenderOption == "UNFORMATTED_VALUE"
            if ranges == ["Sheet1!C2", "Sheet1!W2"]:
                return _FakeRequest({"valueRanges": [
                    {"values": [["202-569-4246"]]},
                    {"values": [["9/30/2026"]]},
                ]})
            assert ranges == [
                "sms_pending_sends!B2:B", "sms_pending_sends!E2:E",
                "sms_pending_sends!G2:G", "sms_pending_sends!O2:O",
                "sms_pending_sends!R2:R",
            ]
            assert majorDimension == "COLUMNS"
            return _FakeRequest({"valueRanges": [
                {"values": [["sent", "sent", "queued", "sent"]]},
                {"values": [[9999999999, 2025694246, 2025694246, 2025694246]]},
                {"values": [["__initial_outreach__:{}"] * 4]},
                {"values": [[sent_serial, sent_serial, sent_serial, sent_serial + 1]]},
                {"values": [[2, 2, 2, 2]]},
            ]})

    monkeypatch.setattr(
        bot_min,
        "sheets_service",
        types.SimpleNamespace(spreadsheets=lambda: types.SimpleNamespace(
            values=lambda: ReceiptValuesAPI()
        )),
    )

    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 10, 2, 12, 0))
    recovered = bot_min._recover_initial_sent_at_from_receipts({2: "9/30/2026"}, now=now)

    assert recovered[2].isoformat() == "2026-09-30T11:27:52-04:00"
    assert bot_min._recover_initial_sent_at_from_receipts(
        {2: "9/30/2026"}, now=now + timedelta(days=8)
    ) == {}
    assert bot_min._recover_initial_sent_at_from_receipts({2: "invalid"}) == {}


def test_follow_up_recovers_date_only_timestamp_before_eligibility(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_INIT_TS] = "9/30/2026"
    service = _ConfiguredFollowupSheetsService(row)
    sent = []
    recovered_at = bot_min.SCHEDULER_TZ.localize(datetime(2026, 9, 30, 11, 27, 52))

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_recover_initial_sent_at_from_receipts", lambda rows: {2: recovered_at})
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(bot_min, "send_sms", lambda **kwargs: sent.append(kwargs))

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2


def test_follow_up_does_not_guess_time_without_receipt(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_INIT_TS] = "9/30/2026"
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_recover_initial_sent_at_from_receipts", lambda rows: {})
    monkeypatch.setattr(bot_min, "send_sms", lambda **kwargs: sent.append(kwargs))

    bot_min._follow_up_pass()

    assert sent == []


def test_follow_up_accepts_google_formatted_initial_timestamp(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_INIT_TS] = "8/20/2026 18:14:17"
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2
    assert sent[0]["follow_up"] is True


def test_follow_up_reads_native_timestamp_value_not_date_only_display(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_INIT_TS] = "8/20/2026"
    service = _ConfiguredFollowupSheetsService(
        row,
        init_scan_value=46254.759919143515,
    )
    sent = []
    reply_since = []

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(
        bot_min,
        "check_reply",
        lambda phone, since: reply_since.append(since) or False,
    )
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert service.values_api.column_render_option == "UNFORMATTED_VALUE"
    assert len(reply_since) == 1
    assert reply_since[0].startswith("2026-08-20T18:14:17.014")
    assert reply_since[0].endswith("-04:00")
    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2


@pytest.mark.parametrize("prior", ["2026-07-23T17:00:00-04:00", "7/23/2026"])
def test_follow_up_allows_stale_marker_and_nonresponse_call_note(monkeypatch, prior):
    row = _followup_test_row()
    row[bot_min.COL_REPLY_FLAG] = "x"
    row[bot_min.COL_FU_TS] = prior
    row[bot_min.COL_MANUAL_NOTE] = "No answer on first call"
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2
    assert sent[0]["follow_up"] is True


@pytest.mark.parametrize("prior", ["2026-07-24T18:00:00-04:00", "7/24/2026", "unrecognized"])
def test_follow_up_keeps_current_marker_as_duplicate_guard(monkeypatch, prior):
    row = _followup_test_row()
    row[bot_min.COL_REPLY_FLAG] = "x"
    row[bot_min.COL_FU_TS] = prior
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert sent == []


def test_follow_up_two_minute_grace_prevents_hour_boundary_slip(monkeypatch):
    row = _followup_test_row()
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "FOLLOWUP_DUE_GRACE_MINUTES", 2.0)
    monkeypatch.setattr(
        bot_min,
        "business_hours_elapsed",
        lambda *args, **kwargs: bot_min.FU_HOURS - (1.0 / 60.0),
    )
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2


def test_follow_up_still_blocks_genuine_manual_response(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_MANUAL_NOTE] = "I already have help, thanks"
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert sent == []


def test_follow_up_blocks_verifier_phone_conflict_hold(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_PHONE_CONF] = "phone_conflict_office_vs_direct_candidates"
    row[bot_min.COL_CONTACT_REASON] = "sol_exception: phone_conflict; no resend"
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert sent == []
    assert bot_min.FOLLOWUP_READ_END_COL == "AB"


def test_follow_up_allows_routine_verified_no_initial_resend_note(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_PHONE_CONF] = "verified_direct_mobile"
    row[bot_min.COL_CONTACT_REASON] = (
        "routine_verified: same-phone H/W already populated; no resend"
    )
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2


def test_follow_up_allows_resolved_phone_conflict(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_PHONE_CONF] = "verified_direct_mobile"
    row[bot_min.COL_CONTACT_REASON] = (
        "sol_exception_resolved: phone conflict resolved; corrected mobile"
    )
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2


def test_follow_up_allows_elevenlabs_quota_note(monkeypatch):
    row = _followup_test_row()
    row[bot_min.COL_MANUAL_NOTE] = "ElevenLabs quota exceeded - call not counted"
    sent = []

    monkeypatch.setattr(bot_min, "sheets_service", _ConfiguredFollowupSheetsService(row))
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)
    monkeypatch.setattr(bot_min, "business_hours_elapsed", lambda *args, **kwargs: bot_min.FU_HOURS)
    monkeypatch.setattr(
        bot_min,
        "send_sms",
        lambda **kwargs: sent.append(kwargs),
    )

    bot_min._follow_up_pass()

    assert len(sent) == 1
    assert sent[0]["row_idx"] == 2
    assert sent[0]["follow_up"] is True


def test_follow_up_batch_pacing_skips_first_send_and_spaces_later_sends(monkeypatch):
    sleeps = []
    monkeypatch.setattr(bot_min, "FOLLOWUP_SMS_PACING_SECONDS", 6.0)
    monkeypatch.setattr(bot_min.time, "sleep", lambda seconds: sleeps.append(seconds))

    bot_min._pace_followup_sms_batch(0)
    bot_min._pace_followup_sms_batch(1)
    bot_min._pace_followup_sms_batch(2)

    assert sleeps == [6.0, 6.0]


class _MailshakeValuesAPI:
    def __init__(self, rows):
        self.rows = rows
        self.batch_updates = []

    def batchGet(self, spreadsheetId, ranges, majorDimension, valueRenderOption):
        value_ranges = []
        for col_range in ranges:
            col = col_range.split("!")[1].split("2:")[0]
            values = []
            for row in self.rows:
                values.append(row.get(col, ""))
            value_ranges.append({"values": [values]})
        return _FakeRequest({"valueRanges": value_ranges})

    def batchUpdate(self, spreadsheetId, body):
        self.batch_updates.append(body)
        return _FakeRequest({"updated": True})


class _MailshakeSheetsService:
    def __init__(self, rows):
        self.values_api = _MailshakeValuesAPI(rows)

    def spreadsheets(self):
        return self

    def values(self):
        return self.values_api


def test_mailshake_release_marks_due_followup_after_two_hour_grace(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 2, 16, 0, 0))
    due_ts = (now - timedelta(hours=2, minutes=5)).isoformat()
    recent_ts = (now - timedelta(hours=1, minutes=59)).isoformat()
    service = _MailshakeSheetsService([
        {
            "I": "x",
            "C": "5550001111",
            "J": "",
            "K": "",
            "X": due_ts,
            "AG": due_ts,
            "AH": "answered_not_interested",
        },
        {"I": "x", "C": "5550002222", "J": "", "K": "", "X": recent_ts},
        {"I": "x", "C": "5550003333", "J": "", "K": "Y", "X": due_ts},
        {"I": "x", "C": "5550004444", "J": "manual", "K": "", "X": due_ts},
    ])

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=5))
    monkeypatch.setattr(bot_min, "_get_reply_records", lambda *args, **kwargs: [])
    bot_min._reply_records_cache["last_error"] = None
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)

    assert bot_min.release_due_followups_to_mailshake(now) == 1

    updates = service.values_api.batch_updates[0]["data"]
    assert updates == [{"range": f"{bot_min.GSHEET_TAB}!K2", "values": [["N"]]}]


def test_mailshake_release_waits_for_first_voice_call(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 2, 16, 0, 0))
    due_ts = (now - timedelta(hours=3)).isoformat()
    service = _MailshakeSheetsService([
        {"I": "x", "C": "5550001111", "J": "", "K": "", "X": due_ts},
    ])

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_get_reply_records", lambda *args, **kwargs: [])
    bot_min._reply_records_cache["last_error"] = None
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)

    assert bot_min.release_due_followups_to_mailshake(now) == 0
    assert service.values_api.batch_updates == []


def test_mailshake_release_waits_for_retryable_second_voice_call(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 2, 16, 0, 0))
    due_ts = (now - timedelta(hours=26)).isoformat()
    service = _MailshakeSheetsService([
        {
            "I": "x",
            "C": "5550001111",
            "J": "",
            "K": "",
            "X": due_ts,
            "AG": (now - timedelta(hours=20)).isoformat(),
            "AH": "voicemail_left",
        },
    ])

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_get_reply_records", lambda *args, **kwargs: [])
    bot_min._reply_records_cache["last_error"] = None
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)

    assert bot_min.release_due_followups_to_mailshake(now) == 0
    assert service.values_api.batch_updates == []


def test_mailshake_release_allows_completed_second_voice_call(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 2, 16, 0, 0))
    due_ts = (now - timedelta(hours=30)).isoformat()
    service = _MailshakeSheetsService([
        {
            "I": "x",
            "C": "5550001111",
            "J": "",
            "K": "",
            "X": due_ts,
            "AG": (now - timedelta(hours=25)).isoformat(),
            "AH": "agent_not_available",
            "AN": (now - timedelta(hours=1)).isoformat(),
            "AO": "no_response_second_attempt",
        },
    ])

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_get_reply_records", lambda *args, **kwargs: [])
    bot_min._reply_records_cache["last_error"] = None
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)

    assert bot_min.release_due_followups_to_mailshake(now) == 1
    assert service.values_api.batch_updates[0]["data"] == [
        {"range": f"{bot_min.GSHEET_TAB}!K2", "values": [["N"]]},
    ]


def test_mailshake_release_uses_bounded_voice_failsafe(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 5, 16, 0, 0))
    due_ts = (now - timedelta(hours=bot_min.MAILSHAKE_VOICE_MAX_WAIT_HOURS + 1)).isoformat()
    service = _MailshakeSheetsService([
        {"I": "x", "C": "5550001111", "J": "", "K": "", "X": due_ts},
    ])

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_get_reply_records", lambda *args, **kwargs: [])
    bot_min._reply_records_cache["last_error"] = None
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)

    assert bot_min.release_due_followups_to_mailshake(now) == 1
    assert service.values_api.batch_updates[0]["data"] == [
        {"range": f"{bot_min.GSHEET_TAB}!K2", "values": [["N"]]},
    ]


def test_mailshake_release_skips_rows_with_sms_reply(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 2, 16, 0, 0))
    due_ts = (now - timedelta(hours=3)).isoformat()
    service = _MailshakeSheetsService([
        {"I": "x", "C": "5550001111", "J": "", "K": "", "X": due_ts},
    ])
    replied = []

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_get_reply_records", lambda *args, **kwargs: [])
    bot_min._reply_records_cache["last_error"] = None
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: True)
    monkeypatch.setattr(bot_min, "mark_reply", lambda row_idx: replied.append(row_idx))

    assert bot_min.release_due_followups_to_mailshake(now) == 0
    assert replied == [2]
    assert service.values_api.batch_updates == []


def test_mailshake_release_skips_when_replies_sheet_cannot_be_read(monkeypatch):
    now = bot_min.SCHEDULER_TZ.localize(datetime(2026, 7, 2, 16, 0, 0))
    due_ts = (now - timedelta(hours=3)).isoformat()
    service = _MailshakeSheetsService([
        {"I": "x", "C": "5550001111", "J": "", "K": "", "X": due_ts},
    ])

    def _reply_scan_failed(*args, **kwargs):
        bot_min._reply_records_cache["last_error"] = "boom"
        return []

    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "ws", types.SimpleNamespace(row_count=2))
    monkeypatch.setattr(bot_min, "_get_reply_records", _reply_scan_failed)
    monkeypatch.setattr(bot_min, "check_reply", lambda *args, **kwargs: False)

    assert bot_min.release_due_followups_to_mailshake(now) == 0
    assert service.values_api.batch_updates == []
    bot_min._reply_records_cache["last_error"] = None


def test_resolve_timestamp_columns_rejects_reserved_and_colliding_columns():
    init_idx, fu_idx, warnings = bot_min._resolve_timestamp_columns(
        bot_min.COL_ZPID,
        bot_min.COL_ZPID,
    )
    assert init_idx == bot_min.DEFAULT_COL_INIT_TS
    assert fu_idx == bot_min.DEFAULT_COL_FU_TS
    assert warnings


def test_parse_configured_col_index_rejects_non_a1_labels():
    idx, warning = bot_min._parse_configured_col_index(
        "TIMESTAMP",
        default_index=bot_min.DEFAULT_COL_INIT_TS,
        env_key="GSHEET_INIT_TS_COL",
        max_index=bot_min.MAX_CONFIGURABLE_TIMESTAMP_COL,
    )
    assert idx == bot_min.DEFAULT_COL_INIT_TS
    assert warning


def test_mark_sent_retries_transient_sheet_failure(monkeypatch):
    class _RetryValuesAPI:
        def __init__(self):
            self.calls = []

        def batchUpdate(self, spreadsheetId, body):
            self.calls.append((spreadsheetId, body))
            if len(self.calls) == 1:
                return _FailingRequest(RuntimeError("temporary sheet error"))
            return _FakeRequest({})

    class _RetrySheetsService:
        def __init__(self):
            self.values_api = _RetryValuesAPI()

        def spreadsheets(self):
            return self

        def values(self):
            return self.values_api

    fake_service = _RetrySheetsService()
    sleeps = []
    monkeypatch.setattr(bot_min, "sheets_service", fake_service)
    monkeypatch.setattr(bot_min.time, "sleep", lambda secs: sleeps.append(secs))

    assert bot_min.mark_sent(42, "msg-123") is True
    assert len(fake_service.values_api.calls) == 2
    assert sleeps == [1]

    body = fake_service.values_api.calls[-1][1]
    assert body["data"][0]["range"] == "Sheet1!H42"
    assert body["data"][0]["values"] == [["x"]]
    assert body["data"][1]["range"] == "Sheet1!W42"
    assert body["data"][2]["range"] == "Sheet1!L42"
    assert body["data"][2]["values"] == [["msg-123"]]
    assert body["data"][3]["range"] == "Sheet1!O42"
    assert datetime.fromisoformat(body["data"][3]["values"][0][0]).tzinfo is not None


def test_send_markers_persist_confirmed_outbound_text(monkeypatch):
    fake_service = _FakeSheetsService()
    monkeypatch.setattr(bot_min, "sheets_service", fake_service)

    assert bot_min.mark_sent(42, "", "Initial outbound") is True
    initial_data = fake_service.values_api._batch_updates[-1]["data"]
    assert initial_data[2] == {
        "range": "Sheet1!L42",
        "values": [["Initial outbound"]],
    }
    assert initial_data[3]["range"] == "Sheet1!O42"

    assert bot_min.mark_followup(42, "Follow-up outbound") is True
    followup_data = fake_service.values_api._batch_updates[-1]["data"]
    assert followup_data[2] == {
        "range": "Sheet1!L42",
        "values": [["Follow-up outbound"]],
    }
    assert followup_data[3]["range"] == "Sheet1!O42"
