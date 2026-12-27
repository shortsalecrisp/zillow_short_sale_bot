"""Only in-memory fake CRM, transport, dates and synthetic test numbers."""
import ast
import hashlib
import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from fastapi.testclient import TestClient
import pytest

from test_internal_sms_endpoint import APPROVED_OPENER, FakeSendResult, _import_webhook_server, _source_sms_template
from opener_comparison import END, START, VERSION, FULL, MEDIUM, assigned_arm, in_window, render_opener, select_opener

PHONE = "2025550115"
FIXED = "2027-01-04T16:00:00.000Z"
BEFORE = "2026-12-28T04:59:59.999Z"
LAST = "2027-04-27T04:59:59.999Z"
URL = "/internal/send-initial-sms"
AUTH = {"Authorization": "Bearer secret-token"}
MEDIUM_EXAMPLE = (
    "Hi Taylor, this is Yoni Kutler with Crisp Short Sales about your listing on 100 Example Lane. "
    "I've specialized in short sales for almost 20 years. I can handle the paperwork, calls and coordination "
    "with the lender at no cost to you or the homeowner. Do you have some time for a quick call to go over your listing and what we do?"
)


def test_control_unchanged_and_trial_has_same_final_ask():
    assert FULL == APPROVED_OPENER == _source_sms_template("SMS_TEMPLATE")
    assert render_opener("medium", "Taylor", "100 Example Lane, Anywhere, TX") == MEDIUM_EXAMPLE
    assert FULL.split("Do you have")[-1] == MEDIUM.split("Do you have")[-1]
    assert (datetime.fromisoformat(END.replace("Z", "+00:00")) -
            datetime.fromisoformat(START.replace("Z", "+00:00"))).days == 120
    assert in_window(START) and in_window(LAST) and in_window("2026-12-28T00:00:00-05:00")
    for stamp in (BEFORE, END, None, "2027-01-31T12:00:00", "bogus"):
        assert not in_window(stamp)


def test_phone_hash_is_deterministic_and_independent_of_reminder():
    from followup_comparison import assigned_arm as reminder
    assert assigned_arm("+1 (202) 555-0115") == assigned_arm(PHONE) == "medium"
    assert assigned_arm("2025550110") == "full"
    assert len({(assigned_arm("20255501%02d" % i), reminder("20255501%02d" % i)) for i in range(100)}) == 4
    with pytest.raises(ValueError):
        assigned_arm("111")


def fixture(monkeypatch, phone=PHONE, at=FIXED):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    # Restore the real envelope builder that the shared harness replaced, while
    # keeping the fake workbook and replacing the HTTP client with an offline spy.
    source = Path(module.__file__).read_text()
    func = next(f for f in ast.parse(source).body if isinstance(f, ast.FunctionDef)
                and f.name == "_enqueue_initial_sms_via_tasker_outbox")
    exec(compile(ast.Module(body=[func], type_ignores=[]), "<transport>", "exec"), vars(module))
    spy = Mock(return_value=SimpleNamespace(status_code=200, json=lambda: {"ok": True}, text=""))
    monkeypatch.setattr(module, "TASKER_TRANSPORT_HEALTH_URL", "https://test.invalid")
    monkeypatch.setattr(module, "SMS_CHATBOT_ALLOWED_TOKEN", "fixture")
    monkeypatch.setattr(module, "_utcnow_iso", lambda: at)
    monkeypatch.setattr(module, "_active_crisp_file_lookup", lambda row: {"configured": True, "active_file": False})
    monkeypatch.setattr(module.requests, "post", spy)
    row = sheet.rows[12]
    row[0], row[2], row[4], row[27] = "Taylor", phone, "100 Example Lane", "listing-test"
    payload = dict(row=12, phone=phone, first=row[0], address=row[4], stable_id=row[27])
    return module, row, payload, spy


@pytest.mark.parametrize("phone,arm", [(PHONE, "medium"), ("2025550110", "full")])
def test_internal_endpoint_enrolls_only_after_regular_guards(monkeypatch, phone, arm):
    module, row, payload, spy = fixture(monkeypatch, phone)
    client = TestClient(module.app)
    assert client.post(URL, headers=AUTH, json={**payload, "phone":"2025550191"}).status_code == 409
    assert client.post(URL, headers=AUTH, json={**payload, "address":"1 Other Way"}).status_code == 409
    spy.assert_not_called()
    result = client.post(URL, headers=AUTH, json={**payload, "_opener_intake_at": BEFORE})
    assert result.status_code == 200 and result.json()["status"] == "queued"
    spy.assert_called_once()
    body = spy.call_args.kwargs["json"]
    assert body["opener_comparison"] == dict(version=VERSION, assigned_arm=arm, enrolled_at=FIXED)
    assert body["message"] == body["reply_text"] == render_opener(arm, row[0], row[4])
    assert body["message_id"] == "initial-12-" + hashlib.sha256(body["message"].encode()).hexdigest()[:16]
    assert body["request_id"] == "render-" + body["message_id"]
    assert not row[7] and not row[22]


@pytest.mark.parametrize("changes", [
    {"force_resend":True}, {"force":True}, {"allow_prior_contact_resend":True},
    {"initial_review":{"schema":"initial-review-v1"}}, {"message":"manual"},
    {"message_hash":"pinned"}, {"opener_comparison":{"assigned_arm":"medium"}},
    {"_opener_intake_at":BEFORE}, {"_opener_intake_at":END},
])
def test_no_override_of_legacy_or_pinned_intents(changes):
    payload = dict({"_opener_intake_at":FIXED}, **changes)
    row = [""] * 45
    row[27] = "listing-test"
    assert select_opener(payload, row, PHONE, "frozen") == ("frozen", None)


def test_no_test_manual_duplicate_corrected_or_owner_exception_enrollment():
    payload = {"_opener_intake_at":FIXED}
    row = [""] * 45
    row[27] = "listing-test"
    for extra in ({"owner_exception":True}, {"test_mode":True}):
        assert select_opener(payload, row, PHONE, "old", **extra) == ("old", None)
    for k, value in [(25, "CODEX_CORRECTED_PHONE_CONTACT_V1 {}"), (27,""), (7,"x"), (8,"x"), (10,"R"), (43,"STOP")]:
        changed = row[:]
        changed[k] = value
        assert select_opener(payload, changed, PHONE, "old") == ("old", None)


@pytest.mark.parametrize("source,admitted,enrolled", [
    ("listing-producer", START, True), ("lead-verifier-11-am", FIXED, True),
    ("listing-producer", BEFORE, False), ("listing-producer", END, False),
    ("manual", FIXED, False), ("initial-sms-recovery", FIXED, False),
])
def test_worker_uses_original_admission_even_after_trial_ends(monkeypatch, source, admitted, enrolled):
    module, row, payload, spy = fixture(monkeypatch, at=END)
    queue = module._get_initial_sms_queue_ws()
    if source == "listing-producer":
        payload["phone_policy"] = "named-agent-v1"
    payload["_opener_intake_at"] = FIXED
    queue.rows[2] = ["intent", admitted, source, json.dumps(payload), "pending", "", "", "", ""]
    assert module._process_initial_sms_queue(max_items=1) == 1
    assert queue.rows[2][4] == "completed"
    body = spy.call_args.kwargs["json"]
    assert ("opener_comparison" in body) is enrolled
    assert body["message"] == (MEDIUM_EXAMPLE if enrolled else render_opener("full", row[0], row[4]))


@pytest.mark.parametrize("admitted", [BEFORE, LAST])
def test_timeout_pins_original_admission_and_same_message_identity(monkeypatch, admitted):
    module, row, payload, spy = fixture(monkeypatch, at=admitted)
    spy.side_effect = TimeoutError()
    client = TestClient(module.app)
    assert client.post(URL, headers=AUTH, json=payload).status_code == 502
    queue = module._get_initial_sms_queue_ws()
    assert queue.rows[2][1] == admitted
    assert json.loads(queue.rows[2][3]) == payload
    original = spy.call_args.kwargs["json"]
    spy.side_effect = None
    monkeypatch.setattr(module, "_utcnow_iso", lambda: END if admitted == LAST else FIXED)
    record = {**dict(zip(module.INITIAL_SMS_QUEUE_HEADERS, queue.rows[2])), "_row_num":2}
    module._process_initial_sms_queue_item(queue, record)
    assert queue.rows[2][4] == "completed"
    assert spy.call_args.kwargs["json"] == original


def test_worker_holds_legacy_listing_intent_without_phone_review(monkeypatch):
    module, row, payload, spy = fixture(monkeypatch, at=END)
    queue = module._get_initial_sms_queue_ws()
    queue.rows[2] = ["intent", START, "listing-producer", json.dumps(payload), "pending", "", "", "", ""]
    assert module._process_initial_sms_queue(max_items=1) == 1
    assert queue.rows[2][4] == "failed"
    assert queue.rows[2][8] == "agent_phone_attribution_required"
    spy.assert_not_called()
