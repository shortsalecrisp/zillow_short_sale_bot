"""Synthetic captures only. No Google, SMS provider or network requests."""
import json
import sys
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import followup_scorecard_review as report
from test_agent_followup_comparison import capture, reply, END, PHONE
from test_followup_delivery_review import parse
from test_internal_sms_endpoint import FakeSendResult, _import_webhook_server


def service(*, race=False, old=True, bad_header=False, complete=True, capacity=200):
    survey, _ = capture()
    survey["complete"] = complete
    header = ["created_at","status","queue_id","","","phone","message"] + [""]*8 + ["disposition_reason"]
    if bad_header:
        header[2] = "wrong"
    class API:
        reads = 0
        def spreadsheets(self):
            return self
        def values(self):
            return self
        def get(self, **kw):
            if "fields" in kw:
                sheet = dict(title="sms_inbound_queue", gridProperties=dict(rowCount=capacity))
                return SimpleNamespace(execute=lambda: {"sheets":[{"properties":sheet}]})
            assert kw["range"] == "sms_inbound_queue!A1:P200" and kw["valueRenderOption"] == "UNFORMATTED_VALUE"
            self.reads += 1
            text = "Stop" if race and self.reads > 1 else "Yes, please"
            history = [["2026-10-09T12:00:00Z"]] if old else []
            data = [header, *history, reply(text,reason="Agent accepted a listing review by text without requesting a call")]
            return SimpleNamespace(execute=lambda: {"values":data})
    return SimpleNamespace(review_followup_delivery=lambda: survey, _parse_sheet_datetime=parse,
                           sheets_service=API(), GSHEET_ID="fixture")


@pytest.fixture
def during(monkeypatch):
    monkeypatch.setattr(report,"datetime",SimpleNamespace(now=lambda _:parse(END)))


def test_prelaunch_reads_nothing_and_no_claims(monkeypatch):
    monkeypatch.setattr(report,"datetime",SimpleNamespace(now=lambda _:parse("2026-12-12T12:00:00Z")))
    result = report.review_followup_comparison(SimpleNamespace())
    assert result["prelaunch"] and result["complete"] and result["sent"] is False
    for arm in result["by_assignment"].values():
        assert arm["verified_sends"] == 0 and arm["qualified_by_reviewer"] is None


def test_fallback_and_review_request_no_qualification_or_pii(during):
    result = report.review_followup_comparison(service())
    assert result["complete"] and result["sent"] is False and not result["prelaunch"]
    video = result["by_assignment"]["video"]
    assert video == result["by_message_sent"]["text"]
    assert video["mature"] == video["review_requests"] == video["video_fallbacks"] == 1
    assert result["qualified_7d"] is None
    for group in ("by_assignment","by_message_sent"):
        assert all(v["qualified_by_reviewer"] is None for v in result[group].values())
    for secret in (PHONE,"Yes, please","Example St","episode_key","message_id"):
        assert secret not in json.dumps(result)


@pytest.mark.parametrize("change", [
    {"race":True}, {"complete":False}, {"bad_header":True}, {"old":False}, {"capacity":50001}
])
def test_missing_or_unstable_source_never_yields_metrics(during,change):
    result = report.review_followup_comparison(service(**change))
    assert not result["complete"] and result["sent"] is False and "by_assignment" not in result


def test_authenticated_read_only_route(monkeypatch):
    module, sheet, sender = _import_webhook_server(monkeypatch, sender_result=FakeSendResult())
    client = TestClient(module.app)
    reads = []
    monkeypatch.setattr(report,"review_followup_comparison",lambda scheduler: reads.append(scheduler) or {"sent":False})
    url = "/internal/review-followup-comparison"
    headers = {"Authorization":"Bearer secret-token"}
    assert client.get(url).status_code == 403
    assert client.post(url,headers=headers).status_code == 405
    assert not reads
    assert client.get(url,headers=headers).json() == {"sent":False}
    assert reads == [sys.modules["bot_min"]] and not sender.calls and not sheet.batch_updates
