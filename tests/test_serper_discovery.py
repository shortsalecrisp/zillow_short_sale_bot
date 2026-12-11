from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import serper_discovery as serper
from scripts import free_short_sale_source_pilot as pilot


def test_cap_preserves_page_pairs_and_expires():
    remarks = pilot.SourceQuery("idx_broker_remarks", '{state} "short sale"', "w1")
    entries = [pilot.SearchPlanEntry(str(i), remarks, page) for i in range(50) for page in (1, 11)]
    plan = serper.select_supplement_entries(entries, date(2026, 12, 31))
    assert len(plan) == 24
    assert len({entry.state for entry in plan}) == 12
    assert [entry.result_start for entry in plan] == [1, 11] * 12
    week_states = {
        entry.state
        for day in range(7)
        for entry in serper.select_supplement_entries(entries, date(2026, 12, 31) - timedelta(days=day))
    }
    assert len(week_states) == 50
    assert not serper.select_supplement_entries(entries, date(2027, 1, 1))
    assert not serper.select_supplement_entries(entries[:1], date(2026, 12, 31))


def test_page_two_keeps_direct_links_during_resolver_cooldown():
    search = {
        "searchParameters": {"q": "test", "page": 2, "tbs": "qdr:w"},
        "organic": [
            {"link": "https://listing.example.com/direct", "position": 1},
            {"link": "https://google.com/url?q=https://listing.example.com/wrapped", "position": 2},
            {"link": "https://www.google.com/goto", "position": 3},
            {"link": "https://www.google.com/url?q=https://127.0.0.1/property", "position": 4},
        ],
    }
    supplement = serper.SerperSupplement("test-key")
    cooldown = serper.SerperDiscoveryError("HTTP 429", code=429, retry_after=70)
    with patch.object(serper, "post", side_effect=[search, cooldown, search]) as post:
        for _ in range(2):
            results = supplement.search("test", 10, date_restrict="w1", start_index=11)
            assert [r["url"] for r in results] == [
                "https://listing.example.com/direct", "https://listing.example.com/wrapped",
            ]
    assert [c.args[0] for c in post.call_args_list] == ["/search", "/resolve", "/search"]
    assert post.call_args_list[0].args[1]["page"] == 2
    assert supplement.metrics["unresolved_wrappers"] == 4


def test_only_pending_wrappers_retried():
    start = [
        {"link": "https://google.com/goto", "position": n, "title": str(n)} for n in (1, 2)
    ]
    supplement = serper.SerperSupplement("test-key")
    with patch.object(serper, "post", side_effect=[
        {"organic": [{"link": "https://listings.example.com/a", "position": 2}], "retryAfter": 1},
        {"organic": [{"link": "https://listings.example.com/b", "position": 1}]},
    ]) as post, patch.object(serper.time, "sleep"):
        assert [(row["link"], row["title"]) for row in supplement.resolve(start)] == [
            ("https://listings.example.com/b", "1"), ("https://listings.example.com/a", "2"),
        ]
        assert post.call_args.args[1]["organic"] == start[:1]


@pytest.mark.parametrize("code", [401, 402, 403, 429])
def test_account_error_stops_all_later_searches(code):
    s = serper.SerperSupplement("test-key")
    with patch.object(serper, "post", side_effect=serper.SerperDiscoveryError(f"HTTP {code}", code=code)) as post:
        for _ in range(2):
            with pytest.raises(serper.SerperDiscoveryError):
                s.search("same query", 10, date_restrict="w1", start_index=11)
        post.assert_called_once()


def test_unacknowledged_page_is_not_treated_as_empty_results():
    s = serper.SerperSupplement("test-key")
    with patch.object(serper, "post", return_value={"searchParameters": {"q": "same query"}}):
        with pytest.raises(serper.SerperDiscoveryError, match="page or date"):
            s.search("same query", 10, date_restrict="w1", start_index=11)


@pytest.mark.parametrize("scheduled, dry_run, expect_serper", [(True, False, True), (False, False, False),
                                                               (True, True, False)])
def test_pilot_supplement_runs_after_primary_and_cannot_degrade_primary_search_receipt(
    monkeypatch, scheduled, dry_run, expect_serper
):
    monkeypatch.setenv("SERPER_API_KEY", "test-key")
    args = SimpleNamespace(
        service_account="{}", spreadsheet_id="sheet-id", main_tab="Sheet1",
        pilot_tab="Lead Source Pilot", run_date="2026-12-11",
        audit_links_only=False, audit_phase="post_verifier", force_review_experiments=False,
        states=["TX"], results_per_query=10, sleep_seconds=0,
        include_rejected=False, dry_run=dry_run, promote_ready=False,
        promotion_daily_cap=10, promotion_dry_run=False, scheduled_run=scheduled,
        run_receipt_id="test-receipt", schedule_slot_id="source:2026-12-11" if scheduled else "",
    )
    remarks = pilot.SourceQuery("idx_broker_remarks", '"short sale" {state}', "w1")
    plan = [pilot.SearchPlanEntry("TX", remarks, n) for n in (1, 11)]
    events = []
    attempts = []
    link = "https://listings.example.com/property"

    def primary(*args, **kwargs):
        attempts.append("google")
        return "cse", []

    def supplemental(path, params, *args):
        attempts.append("serper")
        if params["page"] == 2:
            raise serper.SerperDiscoveryError("HTTP 429", code=429)
        return {"searchParameters": params, "organic": [{"link": link}]}

    patches = {
        "SERPER_SUPPLEMENT_ENABLED": dict(new=True),
        "load_service_account_info": dict(return_value={}),
        "sheets_client": dict(return_value="token"),
        "ensure_tab": {},
        "configured_search_plan": dict(return_value=plan),
        "get_values": dict(side_effect=[[[]], [pilot.PILOT_HEADERS]]),
        "claim_run_schedule_slot": dict(return_value=(True, "claimed", [])),
        "source_durability_audit_active": dict(return_value=False),
        "search_web": dict(side_effect=primary),
        "fetch_url": dict(return_value="<html>No listing address</html>"),
        "append_values": dict(side_effect=AssertionError("unverified listing must not write")),
        "persist_run_slot_terminal": dict(return_value=True),
        "run_direct_monitor": dict(return_value={"complete": True}),
        "log_event": dict(side_effect=lambda event, **details: events.append((event, details))),
    }
    from contextlib import ExitStack

    with ExitStack() as stack:
        mocks = {name: stack.enter_context(patch.object(pilot, name, **config)) for name, config in patches.items()}
        stack.enter_context(patch.object(serper, "post", side_effect=supplemental))
        pilot.run(args)
    assert attempts == ["google", "google"] + (["serper", "serper"] if expect_serper else [])
    done = next(details for event, details in events if event == "pilot_run_done")
    assert done["stats"]["searched"] == done["stats"]["search_succeeded"] == 2
    assert done["stats"]["search_failed"] == 0
    assert done["pipeline_complete"]
    if expect_serper:
        assert mocks["fetch_url"].call_args.kwargs["allow_headless"] is False
        assert next(d for e, d in events if e == "pilot_serper_supplement_done")["stop_reason"] == "HTTP 429"
