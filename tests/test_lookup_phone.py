import importlib.machinery
import json
import os
import sys
import types
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ.setdefault("GOOGLE_API_KEY", "test")
os.environ.setdefault("GOOGLE_CX", "test")
os.environ.setdefault("GSHEET_ID", "test_sheet")
os.environ.setdefault("GCP_SERVICE_ACCOUNT_JSON", "{}")
os.environ.setdefault("SMS_GATEWAY_API_KEY", "dummy")

dummy_sheet = types.SimpleNamespace(col_values=lambda idx: [])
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

import pytest

import bot_min

bot_min.jina_cached_search = lambda *args, **kwargs: []
bot_min.search_round_robin = lambda *args, **kwargs: []
bot_min._contact_enrichment = lambda *args, **kwargs: {}


def test_find_next_open_row_checks_identity_columns(monkeypatch):
    captured = {}

    class FakeRequest:
        def execute(self, *, num_retries):
            assert num_retries == 3
            return {
                "values": [
                    ["Existing", "Agent"],
                    ["", "", "404-316-9725"],
                    [],
                ]
            }

    class FakeValues:
        def get(self, **kwargs):
            captured.update(kwargs)
            return FakeRequest()

    class FakeSpreadsheets:
        def values(self):
            return FakeValues()

    class FakeSheetsService:
        def spreadsheets(self):
            return FakeSpreadsheets()

    monkeypatch.setattr(bot_min, "sheets_service", FakeSheetsService())

    assert bot_min._find_next_open_row(4733) == 4735
    assert captured == {
        "spreadsheetId": bot_min.GSHEET_ID,
        "range": f"{bot_min.GSHEET_TAB}!A4733:{bot_min.SHEET_LEAD_WRITE_END_COL}4932",
        "majorDimension": "ROWS",
    }


def test_find_next_open_row_uses_fewer_reads_over_an_occupied_block(monkeypatch):
    scanned_windows = []

    def get(*, range, **kwargs):
        scanned_windows.append(range)
        row_range = range.split("!A")[1]
        start, end = map(int, row_range.split(f":{bot_min.SHEET_LEAD_WRITE_END_COL}"))
        values = [["Occupied"]] * max(0, min(end + 1, 7633) - start)
        return types.SimpleNamespace(execute=lambda **kwargs: {"values": values})

    service = types.SimpleNamespace(
        spreadsheets=lambda: types.SimpleNamespace(
            values=lambda: types.SimpleNamespace(get=get),
        ),
    )
    monkeypatch.setattr(bot_min, "sheets_service", service)
    monkeypatch.setattr(bot_min, "GSHEET_ROW_SCAN_WINDOW", 200)

    assert bot_min._find_next_open_row(4776) == 7633
    assert len(scanned_windows) == 5


@pytest.mark.parametrize(
    ("updated_range", "expected_row"),
    [
        ("Sheet1!A4737:AQ4737", 4737),
        ("'Sheet1'!AQ9526", 9526),
        ("Sheet1!$A$4754:$AQ$4754", 4754),
    ],
)
def test_row_index_from_append_range_handles_full_and_single_cell_receipts(
    updated_range,
    expected_row,
):
    assert bot_min._row_index_from_append_range(updated_range) == expected_row


def test_row_index_from_append_range_rejects_multirow_receipt():
    with pytest.raises(RuntimeError, match="Expected one appended row"):
        bot_min._row_index_from_append_range("Sheet1!A4754:AQ4755")


def test_append_row_writes_exact_active_lead_row(monkeypatch):
    captured = {}
    row_values = [""] * bot_min.MIN_COLS
    row_values[bot_min.COL_STREET] = "123 Elm Street"
    row_values[bot_min.COL_CITY] = "Oakland"
    row_values[bot_min.COL_STATE] = "CA"
    row_values[bot_min.COL_ZPID] = "free-active-row-write"
    padded_values = list(row_values) + [""] * (
        bot_min.SHEET_LEAD_WRITE_COLS - len(row_values)
    )

    class FakeRequest:
        def __init__(self, response=None):
            self.response = response or {}

        def execute(self):
            return self.response

    class FakeValues:
        get_calls = 0

        def get(self, **kwargs):
            captured.setdefault("get", []).append(kwargs)
            FakeValues.get_calls += 1
            if FakeValues.get_calls == 1:
                return FakeRequest({"values": [[]]})
            return FakeRequest({"values": [padded_values]})

        def append(self, **kwargs):
            raise AssertionError("lead rows must use values.update, not values.append")

        def update(self, **kwargs):
            captured["update"] = kwargs
            return FakeRequest({"updatedRange": "Sheet1!A4737:AQ4737"})

    class FakeSpreadsheets:
        def values(self):
            return FakeValues()

    class FakeSheetsService:
        def spreadsheets(self):
            return FakeSpreadsheets()

    recorded_zpids = []
    monkeypatch.setattr(bot_min, "sheets_service", FakeSheetsService())

    def fake_find_next_open_row(start_row):
        assert start_row == 4733
        return 4737

    monkeypatch.setattr(bot_min, "_find_next_open_row", fake_find_next_open_row)
    monkeypatch.setattr(bot_min, "record_seen_zpid", recorded_zpids.append)
    monkeypatch.setattr(bot_min, "GSHEET_NEXT_ROW_HINT", 4733)
    monkeypatch.setattr(bot_min, "_next_row_hint", 4999)

    row_idx = bot_min.append_row(row_values)

    assert row_idx == 4737
    assert captured["get"] == [
        {
            "spreadsheetId": bot_min.GSHEET_ID,
            "range": f"{bot_min.GSHEET_TAB}!A4737:{bot_min.SHEET_LEAD_WRITE_END_COL}4737",
            "majorDimension": "ROWS",
        },
        {
            "spreadsheetId": bot_min.GSHEET_ID,
            "range": f"{bot_min.GSHEET_TAB}!A4737:{bot_min.SHEET_LEAD_WRITE_END_COL}4737",
            "majorDimension": "ROWS",
        }
    ]
    written_values = captured["update"]["body"]["values"][0]
    assert written_values[: len(row_values)] == row_values
    assert len(written_values) == bot_min.SHEET_LEAD_WRITE_COLS
    assert captured["update"] == {
        "spreadsheetId": bot_min.GSHEET_ID,
        "range": f"{bot_min.GSHEET_TAB}!A4737:{bot_min.SHEET_LEAD_WRITE_END_COL}4737",
        "valueInputOption": "RAW",
        "body": {"values": [written_values]},
    }
    assert bot_min._next_row_hint == 4738
    assert recorded_zpids == ["free-active-row-write"]


def test_append_row_retries_once_when_collision_has_no_surviving_owner(monkeypatch):
    expected = [""] * bot_min.SHEET_LEAD_WRITE_COLS
    expected[bot_min.COL_STREET] = "14653 S Astin Lane W #302"
    expected[bot_min.COL_CITY] = "Herriman"
    expected[bot_min.COL_STATE] = "UT"
    expected[bot_min.COL_ZPID] = "free-retry-owner"
    intruder = [""] * bot_min.SHEET_LEAD_WRITE_COLS
    intruder[bot_min.COL_STREET] = "1911 Neal Way"
    intruder[bot_min.COL_CITY] = "Santa Rosa"
    intruder[bot_min.COL_STATE] = "CA"
    intruder[bot_min.COL_ZPID] = "89575177"
    reads = iter([
        [],
        intruder,
        [],
        [],
        expected,
    ])
    updates = []

    class FakeRequest:
        def __init__(self, response=None):
            self.response = response or {}

        def execute(self):
            return self.response

    class FakeValues:
        def get(self, **_kwargs):
            return FakeRequest({"values": [next(reads)]})

        def update(self, **kwargs):
            updates.append(kwargs)
            return FakeRequest({"updatedRange": kwargs["range"]})

    class FakeSheetsService:
        def spreadsheets(self):
            return type("FakeSpreadsheets", (), {"values": lambda self: FakeValues()})()

    open_rows = iter([4971, 4972])
    recorded = []
    monkeypatch.setattr(bot_min, "sheets_service", FakeSheetsService())
    monkeypatch.setattr(bot_min, "_find_next_open_row", lambda _start: next(open_rows))
    monkeypatch.setattr(bot_min, "record_seen_zpid", recorded.append)
    monkeypatch.setattr(bot_min, "_next_row_hint", 4971)

    assert bot_min.append_row(expected) == 4972
    assert [request["range"] for request in updates] == [
        f"{bot_min.GSHEET_TAB}!A4971:{bot_min.SHEET_LEAD_WRITE_END_COL}4971",
        f"{bot_min.GSHEET_TAB}!A4972:{bot_min.SHEET_LEAD_WRITE_END_COL}4972",
    ]
    assert recorded == ["free-retry-owner"]


def test_append_row_holds_when_collision_has_surviving_owner(monkeypatch):
    expected = [""] * bot_min.SHEET_LEAD_WRITE_COLS
    expected[bot_min.COL_STREET] = "14653 S Astin Ln W #302"
    expected[bot_min.COL_CITY] = "Herriman"
    expected[bot_min.COL_STATE] = "UT"
    expected[bot_min.COL_ZPID] = "free-existing-owner"
    intruder = [""] * bot_min.SHEET_LEAD_WRITE_COLS
    intruder[bot_min.COL_STREET] = "1911 Neal Way"
    intruder[bot_min.COL_CITY] = "Santa Rosa"
    intruder[bot_min.COL_STATE] = "CA"
    intruder[bot_min.COL_ZPID] = "89575177"
    reads = iter([
        [[]],
        intruder,
        [[], expected],
    ])
    recorded = []

    class FakeRequest:
        def __init__(self, response=None):
            self.response = response or {}

        def execute(self):
            return self.response

    class FakeValues:
        def get(self, **_kwargs):
            return FakeRequest({"values": next(reads)})

        def update(self, **kwargs):
            return FakeRequest({"updatedRange": kwargs["range"]})

    class FakeSheetsService:
        def spreadsheets(self):
            return type("FakeSpreadsheets", (), {"values": lambda self: FakeValues()})()

    monkeypatch.setattr(bot_min, "sheets_service", FakeSheetsService())
    monkeypatch.setattr(bot_min, "_find_next_open_row", lambda _start: 4971)
    monkeypatch.setattr(bot_min, "record_seen_zpid", recorded.append)
    monkeypatch.setattr(bot_min, "_next_row_hint", 4971)

    with pytest.raises(bot_min.SheetRowOwnershipError, match="outreach held"):
        bot_min.append_row(expected)

    assert recorded == []


def test_lead_row_ownership_normalizes_address_suffixes():
    expected = [""] * bot_min.SHEET_LEAD_WRITE_COLS
    expected[bot_min.COL_STREET] = "14653 S Astin Lane W #302"
    expected[bot_min.COL_CITY] = "Herriman"
    expected[bot_min.COL_STATE] = "ut"
    expected[bot_min.COL_ZPID] = "free-normalized-owner"
    actual = list(expected)
    actual[bot_min.COL_STREET] = "14653 S. Astin Ln W, #302"
    actual[bot_min.COL_STATE] = "UT"

    assert bot_min._lead_row_owns_values(actual, expected)


def test_bot_min_normalizes_current_apify_listing_address_schema():
    row = {
        "zpid": "2057678947",
        "propertyUrl": "https://www.zillow.com/homedetails/2057678947_zpid/",
        "listingAddress": {
            "street": "22547 STORYBOOK CABIN WAY",
            "city": "Land O Lakes",
            "state": "FL",
            "zipCode": "34637",
            "full": "22547 STORYBOOK CABIN WAY, Land O Lakes, FL 34637",
        },
        "agent": {"name": "Ana Henriquez", "phoneNumber": "786-878-4474"},
        "broker": {"name": "KELLER WILLIAMS TAMPA PROPERTIES"},
        "description": "Virtually Staged. Short Sale. Welcome to spacious, modern living.",
        "listingStatus": "forSale",
    }

    bot_min._normalize_listing_payload_aliases(row)

    assert row["street"] == "22547 STORYBOOK CABIN WAY"
    assert row["city"] == "Land O Lakes"
    assert row["state"] == "FL"
    assert row["zip"] == "34637"
    assert row["agentName"] == "Ana Henriquez"
    assert row["brokerName"] == "KELLER WILLIAMS TAMPA PROPERTIES"
    assert row["listing_description"].startswith("Virtually Staged. Short Sale")


def test_bot_min_normalizes_apify_full_address_string_schema():
    row = {
        "zpid": "307883759",
        "address": "11516 SUNBURST MARBLE ROAD, Riverview, FL, 33579",
        "agentName": "Kevin Jacobs",
        "description": "Short sale. Buyer to verify all information.",
        "listingStatus": "FOR_SALE",
    }

    bot_min._normalize_listing_payload_aliases(row)

    assert row["street"] == "11516 SUNBURST MARBLE ROAD"
    assert row["city"] == "Riverview"
    assert row["state"] == "FL"
    assert row["zip"] == "33579"


@pytest.mark.parametrize("phone", ["702-000-0000", "511-902-6700", "214-748-3647"])
def test_search_and_rapid_phone_candidates_reject_extraction_artifacts(phone):
    assert not bot_min.fmt_phone(phone)
    assert not bot_min.valid_phone(phone)
    assert not bot_min._rapid_plausible_phone(phone)


def test_build_q_phone_prefers_locality_tokens():
    queries = bot_min.build_q_phone(
        "Antonio Flores",
        "TX",
        city="Seguin",
        postal_code="78155",
        brokerage="Flores Realty Group",
    )

    assert queries[0].startswith('"Antonio Flores" "Real Estate Agent" "Mobile" TX')
    assert any("Flores Realty Group" in q for q in queries)
    assert any("Seguin" in q for q in queries)


def test_initial_sms_window_blocks_new_outreach_after_8pm(monkeypatch):
    monkeypatch.setattr(bot_min, "WORK_START", 8)
    monkeypatch.setattr(bot_min, "WORK_END", 20)
    monkeypatch.setattr(bot_min, "INITIAL_SMS_END", 20)

    before_cutoff = bot_min.SCHEDULER_TZ.localize(
        datetime(2026, 4, 24, 19, 59)
    )
    after_cutoff = bot_min.SCHEDULER_TZ.localize(
        datetime(2026, 4, 24, 20, 0)
    )

    assert bot_min._within_initial_hours(before_cutoff)
    assert not bot_min._within_initial_hours(after_cutoff)
    assert not bot_min._within_work_hours(after_cutoff)


def test_realtor_office_label_cloudmersive_override(monkeypatch):
    """Ensure realtor.com style Office label stays when Cloudmersive marks mobile."""
    test_number = "555-867-5309"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {
                    "display_name": "Jane Agent",
                    "label": "Office:",
                    "phones": [
                        {"number": test_number},
                    ],
                }
            ]
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(
        bot_min,
        "_looks_direct",
        lambda number, agent, state, tries=2: number == test_number,
    )

    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()

    result = bot_min.lookup_phone(
        "Jane Agent",
        "CA",
        {"zpid": "12345", "contact_recipients": []},
    )

    assert result["number"] == test_number
    assert result["confidence"] in {"low", "high"}
    assert result["source"].startswith("rapid_contact")
    assert result["score"] >= bot_min.CONTACT_PHONE_LOW_CONF


def test_rapid_mobile_recovers_from_office_demote(monkeypatch):
    mobile_number = "555-321-9999"

    def fake_rapid_property(zpid):
        return {
            "listed_by": {
                "display_name": "Main Office",
                "label": "Office",
                "phones": [{"number": mobile_number}],
            }
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: None)

    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()

    result = bot_min.lookup_phone(
        "Pat Murray",
        "IL",
        {"zpid": "999", "contact_recipients": []},
    )

    assert result["number"] == mobile_number
    assert result["confidence"] in {"low", "high"}
    assert result["source"].startswith("rapid_listed_by")
    assert result["score"] >= bot_min.CONTACT_PHONE_LOW_CONF


def test_rapid_likely_mobile_kept(monkeypatch):
    rapid_number = "555-303-9090"
    cm_info = {
        "valid": True,
        "mobile": True,
        "mobile_verified": False,
        "type": "FixedLineOrMobile",
        "ambiguous_mobile": True,
    }

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {"contact_recipients": [{"phones": [{"number": rapid_number}]}]})
    monkeypatch.setattr(bot_min, "get_line_info", lambda phone: cm_info)

    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()
    bot_min._rapid_cache.clear()

    snapshot = bot_min._rapid_contact_snapshot("Jane Agent", {"zpid": "abc"})

    assert snapshot["selected_phone"] == rapid_number
    assert snapshot["phone_reason"] == "rapid_score_70_valid_non_mobile"


def test_rapid_candidate_not_dropped_on_invalid(monkeypatch):
    valid_number = "479-305-2241"
    invalid_number = "1563-118-1910"

    def fake_line_info(phone):
        if phone == valid_number:
            return {
                "valid": True,
                "mobile": False,
                "mobile_verified": False,
                "type": "FixedLineOrMobile",
                "ambiguous_mobile": True,
            }
        return {
            "valid": False,
            "mobile": False,
            "mobile_verified": False,
            "type": "Unknown",
            "ambiguous_mobile": False,
        }

    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    phone, reason = bot_min._rapid_select_phone(
        "Patricia Padilla",
        [
            {"value": valid_number},
            {"value": invalid_number},
        ],
    )

    assert phone == valid_number
    assert reason == "rapid_score_70_valid_non_mobile"


def test_rapid_fallback_used_when_search_empty(monkeypatch):
    rapid_numbers = ["555-111-2222", "555-333-4444"]
    called = {"search": False}

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {
                    "phones": [
                        {"number": rapid_numbers[0]},
                        {"number": rapid_numbers[1]},
                    ]
                }
            ]
        }

    def fake_build_q_phone(*args, **kwargs):
        called["search"] = True
        return []

    def fake_line_info(phone):
        return {
            "valid": True,
            "mobile": False,
            "mobile_verified": False,
            "type": "Unknown",
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", fake_build_q_phone)
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", "", ""))
    monkeypatch.setattr(bot_min, "_contact_enrichment", lambda *args, **kwargs: {})
    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()

    result = bot_min.lookup_phone(
        "Alex Agent",
        "CA",
        {"zpid": "111", "contact_recipients": []},
    )

    assert called["search"] is True
    assert result["number"] == rapid_numbers[0]
    assert result["source"] == "rapid_fallback"


def test_rapid_verified_mobile_short_circuits_search(monkeypatch):
    rapid_number = "555-222-9999"
    called = {"search": False}

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {"phones": [{"number": rapid_number}]},
            ]
        }

    def fake_build_q_phone(*args, **kwargs):
        called["search"] = True
        return []

    def fake_line_info(phone):
        return {
            "valid": True,
            "mobile": True,
            "mobile_verified": True,
            "type": "Mobile",
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", fake_build_q_phone)
    monkeypatch.setattr(bot_min, "_contact_enrichment", lambda *args, **kwargs: {})
    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()

    result = bot_min.lookup_phone(
        "Jamie Agent",
        "NV",
        {"zpid": "222", "contact_recipients": []},
    )

    assert called["search"] is False
    assert result["number"] == rapid_number
    assert result["source"].startswith("rapid")


def test_search_verified_mobile_beats_rapid_fallback(monkeypatch):
    rapid_number = "555-111-0000"
    search_number = "555-444-6666"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {"phones": [{"number": rapid_number}]},
            ]
        }

    def fake_line_info(phone):
        if phone == search_number:
            return {
                "valid": True,
                "mobile": True,
                "mobile_verified": True,
                "type": "Mobile",
            }
        return {
            "valid": True,
            "mobile": False,
            "mobile_verified": False,
            "type": "Unknown",
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(
        bot_min,
        "_contact_enrichment",
        lambda *args, **kwargs: {
            "best_phone": search_number,
            "best_phone_confidence": 90,
            "best_phone_source_url": "two_stage_cse",
        },
    )
    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()

    result = bot_min.lookup_phone(
        "Morgan Agent",
        "WA",
        {"zpid": "333", "contact_recipients": []},
    )

    assert result["number"] == search_number
    assert result["source"] == "two_stage_cse"


def test_lookup_phone_keeps_strong_search_number_over_rapid_fallback(monkeypatch):
    rapid_number = "555-111-0000"
    search_number = "555-444-6666"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {"phones": [{"number": rapid_number}]},
            ]
        }

    def fake_line_info(phone):
        if phone == search_number:
            return {
                "valid": True,
                "mobile": True,
                "mobile_verified": False,
                "type": "FixedLineOrMobile",
            }
        return {
            "valid": False,
            "mobile": False,
            "mobile_verified": False,
            "type": "Unknown",
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(
        bot_min,
        "_contact_enrichment",
        lambda *args, **kwargs: {
            "best_phone": search_number,
            "best_phone_confidence": 2.7,
            "best_phone_source_url": "agent_card_dom",
            "best_phone_evidence": "mobile direct",
        },
    )
    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()

    result = bot_min.lookup_phone(
        "Morgan Agent",
        "WA",
        {"zpid": "333", "contact_recipients": []},
    )

    assert result["number"] == search_number
    assert result["source"] == "agent_card_dom"


def test_lookup_phone_prefers_non_office_mobile(monkeypatch):
    office_number = "555-000-1111"
    mobile_number = "555-222-3333"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {
                    "display_name": "Jane Agent",
                    "label": "Cell",
                    "phones": [
                        {"number": mobile_number},
                    ],
                }
            ]
        }

    monkeypatch.setattr(
        bot_min,
        "rapid_property",
        fake_rapid_property,
    )
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))

    def fake_is_mobile(number):
        return number in {office_number, mobile_number}

    monkeypatch.setattr(bot_min, "is_mobile_number", fake_is_mobile)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()

    result = bot_min.lookup_phone(
        "Jane Agent",
        "CA",
        {
            "zpid": "12345",
            "contact_recipients": [
                {
                    "display_name": "Jane Agent",
                    "label": "Office",
                    "phones": [
                        {"number": office_number},
                    ],
                }
            ],
            "city": "Los Angeles",
            "state": "CA",
        },
    )

    assert result["number"] == mobile_number
    assert result["source"].startswith("rapid_contact")


def test_extract_struct_handles_malformed_markup():
    malformed = "<![9\x00oŜ\x003\x0fj>"
    phones, mails, meta, info = bot_min.extract_struct(malformed)

    assert phones == []
    assert mails == []
    assert meta == []
    assert info.get("tel") == []
    assert info.get("mailto") == []


def test_trusted_domain_office_number_demoted(monkeypatch):
    office_number = "555-111-2222"
    mobile_number = "555-333-4444"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query", "query2"])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])
    monkeypatch.setattr(
        bot_min,
        "google_items",
        lambda query: [
            {
                "link": "https://pavelmartynenko.com/contact",
            }
        ],
    )

    def fake_fetch(url):
        return "<html><body>Call us</body></html>", False

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)

    def fake_extract(page):
        return [], [], [], {"tel": [], "title": "Contact"}

    monkeypatch.setattr(bot_min, "extract_struct", fake_extract)

    def fake_proximity_scan(text, first, last):
        return {
            office_number: {"snippets": ["Office"], "score": 1.0, "office": True},
            mobile_number: {"snippets": ["Cell"], "score": 1.0, "office": False},
        }

    monkeypatch.setattr(bot_min, "proximity_scan", fake_proximity_scan)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()

    original_hints = bot_min.PROFILE_HINTS.copy()
    bot_min.PROFILE_HINTS = {"pavel martynenko|fl": ["https://pavelmartynenko.com/contact"]}
    try:
        result = bot_min.lookup_phone(
            "Pavel Martynenko",
            "FL",
            {"zpid": "1", "city": "Miami", "state": "FL"},
        )
    finally:
        bot_min.PROFILE_HINTS = original_hints

    assert result["number"] == mobile_number
    assert result["source"] == "agent_card_dom"


def test_cloudmersive_boost_applied_to_mobile(monkeypatch):
    mobile_number = "555-999-0000"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {
                    "display_name": "Main Office",
                    "label": "Cell",
                    "phones": [
                        {"number": mobile_number},
                    ],
                }
            ]
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))
    monkeypatch.setattr(bot_min, "_names_match", lambda *args, **kwargs: False)

    def fake_is_mobile(number):
        bot_min._line_type_verified[number] = True
        return True

    monkeypatch.setattr(bot_min, "is_mobile_number", fake_is_mobile)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Jane Agent",
        "CA",
        {"zpid": "12345", "contact_recipients": []},
    )

    expected = (
        bot_min.PHONE_SOURCE_BASE["rapid_contact"]
        - 0.7
        + bot_min.CLOUDMERSIVE_MOBILE_BOOST
    )
    assert result["number"] == mobile_number
    assert result["score"] >= bot_min.CONTACT_PHONE_LOW_CONF


def test_trusted_contact_pages_not_penalized(monkeypatch):
    mobile_number = "555-201-2020"

    def fake_rapid_property(zpid):
        return {}

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query", "query2"])

    monkeypatch.setattr(
        bot_min,
        "google_items",
        lambda query: [{"link": "https://trusted.test/contact"}],
    )

    def fake_fetch(url):
        return "<html><body>Jane Agent - CA <a href=\"tel:5551012020\">Call</a></body></html>", False

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])

    def fake_extract(page):
        return (
            [],
            [],
            [],
            {
                "tel": [{"phone": mobile_number, "context": "Call"}],
                "title": "Contact Us",
            },
        )

    monkeypatch.setattr(bot_min, "extract_struct", fake_extract)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    original_trusted = bot_min.TRUSTED_CONTACT_DOMAINS.copy()
    bot_min.TRUSTED_CONTACT_DOMAINS.add("trusted.test")

    bot_min.cache_p.clear()

    try:
        result = bot_min.lookup_phone(
            "Jane Agent",
            "CA",
            {"zpid": "abc", "city": "Los Angeles", "state": "CA"},
        )
    finally:
        bot_min.TRUSTED_CONTACT_DOMAINS = original_trusted

    assert result["number"] == mobile_number
    assert result["score"] >= bot_min.PHONE_SOURCE_BASE["agent_card_dom"]


def test_lookup_phone_rejects_invalid_cloudmersive_numbers(monkeypatch):
    bad_number = "040-135-5597"

    def fake_rapid_property(zpid):
        return {}

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])

    def fake_fetch(url):
        return f"<html><body>Jane Agent NY <a href=\"tel:{bad_number}\">Call</a></body></html>", False

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)

    def fake_extract(page):
        return (
            [],
            [],
            [],
            {"tel": [{"phone": bad_number, "context": "Office"}], "title": "Profile"},
        )

    monkeypatch.setattr(bot_min, "extract_struct", fake_extract)
    monkeypatch.setattr(bot_min, "get_line_info", lambda number: {"valid": False, "mobile": False, "country": "US"})
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()
    bot_min._line_info_cache.clear()

    result = bot_min.lookup_phone(
        "Jane Agent",
        "NY",
        {"zpid": "abc", "city": "Bronx", "state": "NY"},
    )

    assert result["number"] == ""
    assert result["score"] == 0.0


def test_cloudmersive_error_falls_back_to_local_validation(monkeypatch):
    phone = "216-403-9603"

    class DummyResp:
        status_code = 429

        def json(self):
            return {"Message": "Rate limit"}

    old_key = bot_min.CLOUDMERSIVE_KEY
    monkeypatch.setattr(bot_min, "CLOUDMERSIVE_KEY", "dummy")
    monkeypatch.setattr(bot_min.requests, "post", lambda *args, **kwargs: DummyResp())

    bot_min._line_info_cache.clear()

    try:
        info = bot_min.get_line_info(phone)
    finally:
        bot_min.CLOUDMERSIVE_KEY = old_key

    assert info["valid"] is True
    assert info["mobile"] is True
    assert info["country"] == "US"


def test_profile_hint_urls_are_used(monkeypatch):
    mobile_number = "555-303-4040"

    def fake_rapid_property(zpid):
        return {}

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])

    def fake_fetch(url):
        return "<html><body>Jane Agent - CA <a href=\"tel:5553034040\">Text</a></body></html>", False

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)

    def fake_extract(page):
        return (
            [],
            [],
            [],
            {
                "tel": [{"phone": mobile_number, "context": "Cell"}],
                "title": "Agent Profile",
            },
        )

    monkeypatch.setattr(bot_min, "extract_struct", fake_extract)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    original_hints = bot_min.PROFILE_HINTS.copy()
    bot_min.PROFILE_HINTS = {
        "jane agent|ca": ["https://hint.test/profile"],
    }

    original_trusted = bot_min.TRUSTED_CONTACT_DOMAINS.copy()
    bot_min.TRUSTED_CONTACT_DOMAINS.add("hint.test")
    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()

    try:
        result = bot_min.lookup_phone(
            "Jane Agent",
            "CA",
            {"zpid": "abc", "city": "Los Angeles", "state": "CA"},
        )
    finally:
        bot_min.PROFILE_HINTS = original_hints
        bot_min.TRUSTED_CONTACT_DOMAINS = original_trusted

    assert result["number"] == mobile_number


def test_lookup_phone_mismatched_rapid_uses_best_likely_candidate(monkeypatch):
    office_number = "972-704-9202"

    def fake_rapid_snapshot(agent, row_payload):
        return {
            "selected_phone": "",
            "rapid_candidates": [
                {
                    "phone": bot_min.fmt_phone(office_number),
                    "score": 1.1,
                    "score_reason": "rapid_score_direct_candidate",
                }
            ],
        }

    monkeypatch.setattr(bot_min, "_rapid_contact_normalized", fake_rapid_snapshot)
    monkeypatch.setattr(bot_min, "_contact_enrichment", lambda *args, **kwargs: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", False, ""))
    monkeypatch.setattr(
        bot_min,
        "get_line_info",
        lambda number: {
            "valid": True,
            "mobile": True,
            "mobile_verified": False,
            "country": "US",
            "type": "unknown",
        },
    )
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: False)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Faith Corbett",
        "NY",
        {"zpid": "30768362", "contact_recipients": []},
    )

    assert result["number"] == bot_min.fmt_phone(office_number)
    assert result["confidence"] == "low"
    assert result["reason"] == "rapid_score_direct_candidate"


def test_lookup_phone_continues_search_after_nonproductive_page(monkeypatch):
    office_number = "555-111-2222"
    mobile_number = "555-333-4444"

    def fake_rapid_property(zpid):
        return {}

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query", "query2"])

    google_results = [
        [],
        [
            {"link": "https://independent-broker.test/office"},
            {"link": "https://independent-broker.test/mobile"},
        ],
    ]

    monkeypatch.setattr(bot_min, "google_items", lambda query: google_results.pop(0))
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])
    monkeypatch.setattr(
        bot_min,
        "_contact_search_urls",
        lambda *args, **kwargs: (
            ["https://independent-broker.test/office", "https://independent-broker.test/mobile"],
            False,
            "ok",
        ),
    )

    calls = []

    def fake_fetch(url):
        calls.append(url)
        if url.endswith("/office"):
            page = """
            <html><body><h1>Jane Agent</h1><p>Meet our team.</p><p>Serving Seattle, WA.</p></body></html>
            """
            return page, "text/html"
        page = """
        <html><body><h1>Jane Agent</h1><p>Cell: (555) 333-4444</p><p>Based in Seattle, WA.</p></body></html>
        """
        return page, "text/html"

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: number == mobile_number)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Jane Agent",
        "WA",
        {"zpid": "12345", "contact_recipients": []},
    )

    assert calls == [
        "https://independent-broker.test/office",
        "https://independent-broker.test/mobile",
    ]
    assert result["number"] == mobile_number
    assert result["source"] == "agent_card_dom"


def test_lookup_phone_requires_location_cue(monkeypatch):
    wrong_number_raw = "(555) 101-2020"
    right_number_raw = "(555) 999-8888"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query"])
    monkeypatch.setattr(bot_min, "google_items", lambda query: [
        {"link": "https://wrong.example"},
        {"link": "https://right.example"},
    ])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])

    pages = {
        "https://wrong.example": (
            """
            <html><body>
            <h1>Lisa Dean</h1>
            <p>Serving Austin, TX buyers.</p>
            <p>Call {wrong}</p>
            </body></html>
            """.format(wrong=wrong_number_raw),
            "text/html",
        ),
        "https://right.example": (
            """
            <html><body>
            <h1>Lisa Dean</h1>
            <p>Tampa FL short sale specialist.</p>
            <p>Call {right}</p>
            <a href="tel:5559998888">Call Lisa Dean</a>
            </body></html>
            """.format(right=right_number_raw),
            "text/html",
        ),
    }

    fetched = []

    def fake_fetch(url):
        fetched.append(url)
        return pages[url]

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Lisa Dean",
        "FL",
        {"zpid": "1", "city": "Tampa", "state": "FL"},
    )

    assert fetched == ["https://wrong.example", "https://right.example"]
    assert result["number"] == bot_min.fmt_phone(right_number_raw)


def test_lookup_phone_unlabeled_number_with_full_name(monkeypatch):
    target_number = "708-407-4942"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query"])
    monkeypatch.setattr(bot_min, "google_items", lambda query: [{"link": "https://name-only.example"}])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])

    def fake_fetch(url):
        return (
            """
            <html><body>
            <h1>Ola Sanni</h1>
            <p>Ola Sanni 708-407-4942</p>
            <p>Serving Chicago, IL short sale owners.</p>
            </body></html>
            """,
            "text/html",
        )

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Ola Sanni",
        "IL",
        {"zpid": "1", "city": "Chicago", "state": "IL"},
    )

    assert result["number"] == target_number
    assert result["source"] == "agent_card_dom"


def test_lookup_phone_team_context_not_demoted(monkeypatch):
    office_number = "555-000-1111"
    mobile_number = "555-222-3333"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query"])
    monkeypatch.setattr(bot_min, "google_items", lambda query: [{"link": "https://team.example"}])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])

    def fake_fetch(url):
        return (
            """
            <html><body>
            <h1>Kristina Bartlett</h1>
            <p>Rachel Holland Team direct line: {mobile}</p>
            <p>Main Office: {office}</p>
            <p>Serving Spokane, WA homeowners.</p>
            </body></html>
            """.format(mobile=mobile_number, office=office_number),
            "text/html",
        )

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Kristina Bartlett",
        "WA",
        {"zpid": "1", "city": "Spokane", "state": "WA"},
    )

    assert result["number"] == mobile_number


def test_lookup_phone_penalizes_template_number(monkeypatch):
    template_number = "214-748-3641"
    direct_number = "352-725-7206"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query"])
    monkeypatch.setattr(bot_min, "google_items", lambda query: [{"link": "https://contact.example"}])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])

    def fake_fetch(url):
        return (
            """
            <html><body>
            <h1>Jon McCall</h1>
            <p>Hudson, FL short sale listings</p>
            <p>Office: {template}</p>
            <p>Cell: {direct}</p>
            <a href="tel:3527257206">Call Jon</a>
            </body></html>
            """.format(template=template_number, direct=direct_number),
            "text/html",
        )

    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(
        bot_min,
        "_looks_direct",
        lambda number, agent, state: number != template_number,
    )

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Jon McCall",
        "FL",
        {"zpid": "1", "city": "Hudson", "state": "FL"},
    )

    assert result["number"] == direct_number


def test_lookup_phone_uses_lower_mobile_override_threshold(monkeypatch):
    office_number = "555-555-0100"
    mobile_number = "555-777-8888"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {
                    "display_name": "Jane Agent",
                    "label": "Cell",
                    "phones": [
                        {"number": mobile_number},
                    ],
                }
            ]
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))

    def fake_is_mobile(number):
        return True

    monkeypatch.setattr(bot_min, "is_mobile_number", fake_is_mobile)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()

    payload = {
        "zpid": "12345",
        "contact_recipients": [
            {
                "display_name": "Jane Agent",
                "label": "Office",
                "phones": [
                    {"number": office_number},
                ],
            }
        ],
        "city": "Seattle",
        "state": "WA",
    }

    result = bot_min.lookup_phone("Jane Agent", "WA", payload)

    assert result["number"] == mobile_number
    assert result["source"].startswith("rapid_contact")


def test_lookup_phone_prefers_mobile_over_high_scoring_office(monkeypatch):
    office_number = "555-222-0101"
    mobile_number = "555-222-0202"

    def fake_rapid_property(zpid):
        return {
            "contact_recipients": [
                {
                    "display_name": "Jane Agent",
                    "label": "Cell",
                    "phones": [
                        {"number": mobile_number},
                    ],
                }
            ]
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))

    def fake_is_mobile(number):
        return number == mobile_number

    monkeypatch.setattr(bot_min, "is_mobile_number", fake_is_mobile)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()

    payload = {
        "zpid": "12345",
        "contact_recipients": [
            {
                "display_name": "Jane Agent",
                "label": "Office",
                "phones": [
                    {"number": office_number},
                ],
            }
        ],
        "city": "Seattle",
        "state": "WA",
    }

    result = bot_min.lookup_phone("Jane Agent", "WA", payload)

    assert result["number"] == mobile_number
    assert result["source"].startswith("rapid_contact")

def test_lookup_phone_allows_nickname_in_page_guard(monkeypatch):
    page_html = """
    <html>
        <body>
            <h1>Joshua "Josh" Sparber</h1>
            <p>Cell: (555) 010-0000</p>
            <p>Office: (555) 999-0000</p>
            <p>Serving Minneapolis, MN short sale clients.</p>
            <a href="tel:5550100000">Call Josh</a>
        </body>
    </html>
    """

    def fake_fetch(url):
        return page_html, "text/html"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: ["query"])
    monkeypatch.setattr(bot_min, "google_items", lambda query: [{"link": "https://example.com/profile"}])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])
    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: "010-0000" in number)

    bot_min.cache_p.clear()

    result = bot_min.lookup_phone(
        "Joshua M Sparber",
        "MN",
        {"zpid": "", "contact_recipients": [], "city": "Minneapolis", "state": "MN"},
    )

    assert result["number"] == "555-010-0000"
    assert result["source"] == "agent_card_dom"


def test_lookup_email_allows_first_name_variants(monkeypatch):
    page_html = """
    <html>
        <body>
            <div>Meet Mike Johnson, your trusted agent.</div>
            <p>Louisville, KY short sale specialist.</p>
            <a href="mailto:mike@homes.com">Email Mike Johnson</a>
        </body>
    </html>
    """

    def fake_fetch(url):
        return page_html, "text/html"

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(
        bot_min,
        "build_q_email",
        lambda agent, state, brokerage, domain_hint, mls_id, **kwargs: ["query"],
    )
    monkeypatch.setattr(bot_min, "google_items", lambda query: [{"link": "https://example.com/profile"}])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [fn(item) for item in iterable])
    monkeypatch.setattr(bot_min, "fetch_contact_page", fake_fetch)

    bot_min.cache_e.clear()

    original_hints = bot_min.PROFILE_HINTS.copy()
    bot_min.PROFILE_HINTS = {"michael johnson|ky": ["https://example.com/profile"]}
    try:
        result = bot_min.lookup_email(
            "Michael Johnson",
            "KY",
            {"zpid": "", "contact_recipients": [], "city": "Louisville", "state": "KY"},
        )
    finally:
        bot_min.PROFILE_HINTS = original_hints

    assert result["email"] == "mike@homes.com"
    assert result["source"] == "mailto"


def test_lookup_email_fallback_accepts_agent_match(monkeypatch):
    fake_email = "priscilla.perez-mcguire@remax.com"

    def fake_rapid_property(zpid):
        return {
            "listed_by": {
                "display_name": "Priscilla Perez-McGuire",
                "brokerageName": "RE/MAX Anchor Realty",
                "emails": [fake_email],
            }
        }

    monkeypatch.setattr(bot_min, "rapid_property", fake_rapid_property)
    monkeypatch.setattr(bot_min, "build_q_email", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))
    monkeypatch.setattr(bot_min, "CONTACT_EMAIL_MIN_SCORE", 2.5)

    bot_min.cache_e.clear()

    result = bot_min.lookup_email(
        "Priscilla Perez-McGuire",
        "FL",
        {"zpid": "12345", "contact_recipients": []},
    )

    assert result["email"] == fake_email
    assert result["confidence"] in {"low", "high"}
    assert result["source"] in {"rapid_listed_by", "rapid_email_authoritative"}


def test_lookup_phone_uses_override(monkeypatch):
    override_payload = {"jane agent|CA": {"phone": "555-201-2020"}}
    monkeypatch.setenv("CONTACT_OVERRIDE_JSON", json.dumps(override_payload))

    bot_min.cache_p.clear()
    bot_min.cache_e.clear()
    bot_min._contact_override_cache = {"raw": None, "map": {}}

    def fail(*args, **kwargs):
        raise AssertionError("should short-circuit before scraping")

    monkeypatch.setattr(bot_min, "rapid_property", fail)
    monkeypatch.setattr(bot_min, "_rapid_from_payload", lambda row: {})
    monkeypatch.setattr(bot_min, "build_q_phone", fail)
    monkeypatch.setattr(bot_min, "pmap", fail)

    result = bot_min.lookup_phone("Jane Agent", "CA", {"zpid": "12345"})

    assert result["number"] == "555-201-2020"
    assert result["confidence"] == "high"
    assert result["source"] == "override"


def test_process_rows_surfaces_override(monkeypatch):
    override_payload = {"jane agent|CA": {"phone": "555-444-3333", "email": "jane@example.com"}}
    monkeypatch.setenv("CONTACT_OVERRIDE_JSON", json.dumps(override_payload))

    bot_min.cache_p.clear()
    bot_min.cache_e.clear()
    bot_min._contact_override_cache = {"raw": None, "map": {}}

    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "phone_exists", lambda *_: False)

    def fail(*args, **kwargs):
        raise AssertionError("should short-circuit before scraping")

    monkeypatch.setattr(bot_min, "rapid_property", fail)
    monkeypatch.setattr(bot_min, "_rapid_from_payload", lambda row: {})
    monkeypatch.setattr(bot_min, "build_q_phone", fail)
    monkeypatch.setattr(bot_min, "build_q_email", fail)
    monkeypatch.setattr(bot_min, "google_items", fail)
    monkeypatch.setattr(bot_min, "pmap", fail)
    monkeypatch.setattr(bot_min, "_find_existing_phone_row", lambda *args, **kwargs: None)

    captured = {}
    scheduled = []

    def fake_append_row(row_vals):
        captured["row"] = row_vals
        return 42

    monkeypatch.setattr(bot_min, "append_row", fake_append_row)
    monkeypatch.setattr(
        bot_min,
        "schedule_initial_sms",
        lambda *args, **kwargs: scheduled.append((args, kwargs)),
    )

    bot_min.process_rows(
        [
            {
                "description": "short sale listing", 
                "agentName": "Jane Agent",
                "state": "CA",
                "street": "123 Elm St",
                "city": "Los Angeles",
                "zpid": "abc",
            }
        ]
    )

    assert captured["row"][bot_min.COL_PHONE] == "555-444-3333"
    assert captured["row"][bot_min.COL_EMAIL] == "jane@example.com"
    assert captured["row"][bot_min.COL_PHONE_CONF] == "high"
    assert captured["row"][bot_min.COL_EMAIL_CONF] == "high"
    assert scheduled == [(("555-444-3333", "Jane", "123 Elm St", 42, "abc"), {})]


def test_process_rows_holds_pilot_origin_sms_for_verifier(monkeypatch):
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(bot_min, "phone_exists", lambda *_: False)
    monkeypatch.setattr(bot_min, "_find_existing_phone_row", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        bot_min,
        "lookup_phone",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("pilot intake must not enrich")),
    )
    monkeypatch.setattr(
        bot_min,
        "lookup_email",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("pilot intake must not enrich")),
    )
    monkeypatch.setattr(bot_min, "_rapid_contact_normalized", lambda *args, **kwargs: {})
    appended = []
    monkeypatch.setattr(bot_min, "append_row", lambda row_vals: appended.append(row_vals) or 42)
    scheduled = []
    monkeypatch.setattr(bot_min, "schedule_initial_sms", lambda *args: scheduled.append(args))

    bot_min.process_rows(
        [
            {
                "description": "short sale listing",
                "agentName": "Jane Agent",
                "agentNameSource": "jsonld_bound_listing_agent",
                "agentEvidenceGroup": "123 elm street|ca",
                "agentSubjectKey": "jane agent",
                "listingIdentityGroup": "123 elm street|ca",
                "state": "CA",
                "street": "123 Elm St",
                "city": "Los Angeles",
                "zpid": "free-abc",
                "search_source": "free-source-pilot:idx_broker_remarks",
                "requiresVerifierReview": "true",
            }
        ],
        skip_dedupe=True,
    )

    assert len(appended) == 1
    assert appended[0][bot_min.COL_FIRST] == ""
    assert appended[0][bot_min.COL_PHONE] == ""
    assert appended[0][bot_min.COL_EMAIL] == ""
    assert scheduled == []
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()


def test_process_rows_pilot_bypasses_unverified_agent_dedupe_and_holds(monkeypatch):
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()
    bot_min.seen_agents.add("julia a hupp")
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(
        bot_min,
        "load_seen_contacts",
        lambda *args, **kwargs: (set(), set(bot_min.seen_agents)),
    )
    appended = []
    monkeypatch.setattr(bot_min, "append_row", lambda row: appended.append(row) or 44)
    monkeypatch.setattr(
        bot_min,
        "schedule_initial_sms",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("known agent must not text")),
    )

    outcomes = bot_min.process_rows(
        [
            {
                "description": "short sale listing",
                "agentName": "Julia Hupp",
                "state": "OH",
                "street": "502 Frebis Avenue",
                "city": "Columbus",
                "zpid": "free-julia-duplicate",
                "search_source": "free-source-pilot:idx_broker_remarks",
                "requiresVerifierReview": "true",
            }
        ],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"free-julia-duplicate": "completed_short_sale"}
    assert len(appended) == 1
    assert appended[0][bot_min.COL_FIRST] == ""
    assert appended[0][bot_min.COL_PHONE] == ""
    assert appended[0][bot_min.COL_EMAIL] == ""
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()


def test_process_rows_accepts_address_only_pilot_for_verifier(monkeypatch):
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(
        bot_min,
        "lookup_phone",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("address-only intake must not enrich")),
    )
    monkeypatch.setattr(
        bot_min,
        "lookup_email",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("address-only intake must not enrich")),
    )
    appended = []
    monkeypatch.setattr(bot_min, "append_row", lambda row_vals: appended.append(row_vals) or 43)
    monkeypatch.setattr(
        bot_min,
        "schedule_initial_sms",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("address-only intake must not text")),
    )

    outcomes = bot_min.process_rows(
        [
            {
                "description": "short sale listing",
                "state": "FL",
                "street": "6060 Condor Drive",
                "city": "Lakeland",
                "zpid": "free-address-only",
                "search_source": "free-source-pilot:idx_broker_remarks",
                "requiresVerifierReview": "true",
            }
        ],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"free-address-only": "completed_short_sale"}
    assert len(appended) == 1
    assert appended[0][bot_min.COL_FIRST] == ""
    assert appended[0][bot_min.COL_STREET] == "6060 Condor Drive"
    assert appended[0][bot_min.COL_PHONE] == ""
    assert appended[0][bot_min.COL_EMAIL] == ""


def test_process_rows_forces_pilot_hold_even_with_forged_contact_and_false_flag(monkeypatch):
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    appended = []
    scheduled = []
    monkeypatch.setattr(bot_min, "append_row", lambda row: appended.append(row) or 45)
    monkeypatch.setattr(bot_min, "schedule_initial_sms", lambda *args, **kwargs: scheduled.append(args))

    outcomes = bot_min.process_rows(
        [{
            "description": "short sale listing",
            "agentName": "Wrong Person",
            "phone": "404-555-1212",
            "email": "wrong@example.com",
            "state": "GA",
            "street": "123 Main Street",
            "city": "Atlanta",
            "zpid": "free-forged",
            "search_source": "free-source-pilot:idx_broker_remarks",
            "requiresVerifierReview": "false",
        }],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"free-forged": "completed_short_sale"}
    assert appended[0][bot_min.COL_FIRST] == ""
    assert appended[0][bot_min.COL_PHONE] == ""
    assert appended[0][bot_min.COL_EMAIL] == ""
    assert scheduled == []


def test_pilot_hold_detects_conflicting_source_aliases():
    assert bot_min._pilot_origin_requires_verifier_hold(
        {"search_source": "zillow", "source": "free-source-pilot:idx_broker_pages"}
    )
    assert bot_min._pilot_origin_requires_verifier_hold(
        {"search_source": "free-source-pilot:idx_broker_pages", "source": "zillow"}
    )


def test_process_rows_skips_undisclosed_address_variants(monkeypatch):
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(bot_min, "lookup_phone", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("no lookup")))
    monkeypatch.setattr(bot_min, "lookup_email", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("no lookup")))
    monkeypatch.setattr(bot_min, "append_row", lambda *_: (_ for _ in ()).throw(AssertionError("no append")))

    outcomes = bot_min.process_rows(
        [
            {
                "description": "short sale listing",
                "agentName": "Jane Agent",
                "state": "FL",
                "street": "Undisclosed Address",
                "city": "Miami",
                "zpid": "undisclosed-1",
            }
        ],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"undisclosed-1": "skipped_undisclosed_address"}
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()


def test_listing_text_uses_positive_special_listing_conditions():
    listing_text = bot_min._listing_text_from_payload(
        {
            "description": "Clean house with updated kitchen.",
            "resoFacts": {"specialListingConditions": "Short Sale,Standard"},
        }
    )

    assert "Short Sale,Standard" in listing_text
    assert bot_min.is_short_sale(bot_min._short_sale_text_from_payload(listing_text))


def test_listing_text_rejects_short_sale_no_special_listing_conditions():
    listing_text = bot_min._listing_text_from_payload(
        {
            "description": "Clean house with updated kitchen.",
            "resoFacts": {"specialListingConditions": "Short Sale No,Standard"},
        }
    )

    assert "Short Sale No,Standard" in listing_text
    assert not bot_min.is_short_sale(bot_min._short_sale_text_from_payload(listing_text))


def test_pilot_short_sale_allows_unrelated_rental_approval_but_never_appends(monkeypatch):
    appended = []
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "append_row", lambda row: appended.append(row) or 5293)

    outcomes = bot_min.process_rows(
        [{
            "zpid": "free-b06dac0f7c58f285",
            "street": "1167 E Telegraph St",
            "city": "Washington",
            "state": "UT",
            "homeStatus": "FOR_SALE",
            "source": "free-source-pilot:idx_broker_remarks",
            "search_source": "free-source-pilot:idx_broker_remarks",
            "description": (
                "Short sale, subject to 3rd party approval. Buyer to verify all. "
                "This unit is approved as one of the 4 units that can be rented."
            ),
        }],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"free-b06dac0f7c58f285": "verifier_held"}
    assert appended == []


def test_pilot_short_sale_still_rejects_approved_short_sale(monkeypatch):
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(
        bot_min,
        "append_row",
        lambda *_: (_ for _ in ()).throw(AssertionError("approved short sale must not append")),
    )

    outcomes = bot_min.process_rows(
        [{
            "zpid": "free-approved",
            "street": "100 Main St",
            "city": "Atlanta",
            "state": "GA",
            "homeStatus": "FOR_SALE",
            "source": "free-source-pilot:idx_broker_remarks",
            "search_source": "free-source-pilot:idx_broker_remarks",
            "description": "Approved short sale at list price.",
        }],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"free-approved": "completed_non_short_sale"}


def test_listing_payload_aliases_accept_curated_apify_fields():
    row = {
        "propertyId": "curated-300",
        "propertyUrl": "https://www.zillow.com/homedetails/curated-300_zpid/",
        "property": {
            "address": {
                "streetAddress": "300 Lake Dr",
                "city": "Traverse City",
                "state": "MI",
                "zipcode": "49684",
            },
            "publicRemarks": "Short sale subject to lender approval.",
            "status": "FOR_SALE",
        },
        "listedBy": [{"name": "Curated Agent"}],
    }

    bot_min._normalize_listing_payload_aliases(row)

    assert row["zpid"] == "curated-300"
    assert row["agentName"] == "Curated Agent"
    assert row["street"] == "300 Lake Dr"
    assert row["city"] == "Traverse City"
    assert row["state"] == "MI"
    assert row["zip"] == "49684"
    assert row["homeStatus"] == "FOR_SALE"
    assert bot_min.is_active_listing(row)
    assert bot_min.is_short_sale(bot_min._short_sale_text_from_payload(row["listingText"]))


def test_process_rows_skips_duplicate_enriched_phone_before_append(monkeypatch):
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(bot_min, "phone_exists", lambda phone: True)
    monkeypatch.setattr(bot_min, "_find_existing_phone_row", lambda *args, **kwargs: 12)
    monkeypatch.setattr(
        bot_min,
        "lookup_phone",
        lambda *args, **kwargs: {"number": "555-444-3333", "confidence": "high", "reason": ""},
    )
    monkeypatch.setattr(
        bot_min,
        "lookup_email",
        lambda *args, **kwargs: {"email": "jane@example.com", "confidence": "high", "reason": ""},
    )
    monkeypatch.setattr(bot_min, "_rapid_contact_normalized", lambda *args, **kwargs: {})
    monkeypatch.setattr(bot_min, "record_seen_zpid", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        bot_min,
        "append_row",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("duplicate should not append")),
    )
    monkeypatch.setattr(
        bot_min,
        "schedule_initial_sms",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("duplicate should not text")),
    )

    bot_min.process_rows(
        [
            {
                "description": "short sale listing",
                "agentName": "Jane Agent",
                "state": "CA",
                "street": "123 Elm St",
                "city": "Los Angeles",
                "zpid": "abc",
            }
        ],
        skip_dedupe=True,
    )


def test_process_rows_keeps_new_agent_when_duplicate_phone_is_shared_brokerage(monkeypatch):
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(bot_min, "phone_exists", lambda phone: True)
    monkeypatch.setattr(bot_min, "_find_existing_phone_row", lambda *args, **kwargs: 12)
    monkeypatch.setattr(bot_min, "_existing_phone_row_agent_matches", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        bot_min,
        "lookup_phone",
        lambda *args, **kwargs: {"number": "708-788-1900", "confidence": "low", "reason": "rapid_fallback"},
    )
    monkeypatch.setattr(
        bot_min,
        "lookup_email",
        lambda *args, **kwargs: {"email": "javier@example.com", "confidence": "high", "reason": ""},
    )
    monkeypatch.setattr(bot_min, "_rapid_contact_normalized", lambda *args, **kwargs: {"phones": []})
    appended = []
    monkeypatch.setattr(bot_min, "append_row", lambda row_vals: appended.append(row_vals) or 42)
    monkeypatch.setattr(
        bot_min,
        "schedule_initial_sms",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("shared brokerage phone must not text")),
    )

    outcomes = bot_min.process_rows(
        [
            {
                "description": "short sale subject to lender approval",
                "agentName": "Javier Alday",
                "state": "IL",
                "street": "2139 Cherry Ave",
                "city": "Hanover Park",
                "zpid": "3399611",
                "broker": {"name": "Realty of America", "phoneNumber": "708-788-1900"},
            }
        ],
        skip_dedupe=True,
        return_outcomes=True,
    )

    assert outcomes == {"3399611": "completed_short_sale"}
    assert len(appended) == 1
    assert appended[0][bot_min.COL_FIRST] == "Javier"
    assert appended[0][bot_min.COL_LAST] == "Alday"
    assert appended[0][bot_min.COL_PHONE] == ""
    assert appended[0][bot_min.COL_EMAIL] == "javier@example.com"
    assert appended[0][bot_min.COL_CONTACT_REASON] == "shared_brokerage_phone_duplicate"
    assert appended[0][bot_min.COL_ZPID] == "3399611"


def test_process_rows_deletes_raced_duplicate_before_text(monkeypatch):
    bot_min.seen_agents.clear()
    bot_min.seen_phones.clear()
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *args, **kwargs: (set(), set()))
    monkeypatch.setattr(bot_min, "phone_exists", lambda phone: False)
    monkeypatch.setattr(
        bot_min,
        "lookup_phone",
        lambda *args, **kwargs: {"number": "555-444-3333", "confidence": "high", "source": "override"},
    )
    monkeypatch.setattr(
        bot_min,
        "lookup_email",
        lambda *args, **kwargs: {"email": "jane@example.com", "confidence": "high", "reason": ""},
    )
    monkeypatch.setattr(bot_min, "_rapid_contact_normalized", lambda *args, **kwargs: {})

    def fake_find_existing_phone_row(phone, *, exclude_row_idx=None):
        return 41 if exclude_row_idx == 42 else None

    deleted = []
    monkeypatch.setattr(bot_min, "_find_existing_phone_row", fake_find_existing_phone_row)
    monkeypatch.setattr(bot_min, "append_row", lambda row_vals: 42)
    monkeypatch.setattr(bot_min, "delete_row", lambda row_idx: deleted.append(row_idx))
    monkeypatch.setattr(bot_min, "record_seen_zpid", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        bot_min,
        "schedule_initial_sms",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("raced duplicate should not text")),
    )

    bot_min.process_rows(
        [
            {
                "description": "short sale listing",
                "agentName": "Jane Agent",
                "state": "CA",
                "street": "123 Elm St",
                "city": "Los Angeles",
                "zpid": "abc",
            }
        ],
        skip_dedupe=True,
    )

    assert deleted == [42]


def test_portal_mobile_number_extracted(monkeypatch):
    portal_html = Path("tests/fixtures/portal_exprealty.html").read_text()

    monkeypatch.setattr(bot_min, "rapid_property", lambda zpid: {})
    monkeypatch.setattr(bot_min, "build_q_phone", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: (portal_html, "text/html"))
    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: True)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()

    original_hints = bot_min.PROFILE_HINTS.copy()
    bot_min.PROFILE_HINTS = {
        "sam stone|fl": ["https://www.exprealty.com/agent/sam-stone"],
    }

    try:
        result = bot_min.lookup_phone(
            "Sam Stone",
            "FL",
            {"zpid": "", "contact_recipients": [], "city": "Orlando", "state": "FL"},
        )
    finally:
        bot_min.PROFILE_HINTS = original_hints

    assert result["number"] == bot_min.fmt_phone("555-333-2222")
    assert result["source"] in {"jsonld_person", "portal_struct", "agent_card_dom"}


def test_contact_search_urls_skip_portals(monkeypatch):
    captured_queries = []
    captured_ddg_queries = []

    def fake_google_cse_search(query, limit=10, allowed_domains=None):
        captured_queries.append(query)
        return [
            {"link": "https://independent.example"},
            {"link": "https://www.zillow.com/profile"},
        ]

    def fake_duckduckgo_search(query, **kwargs):
        captured_ddg_queries.append(query)
        return [], False

    def fake_select_top_5_urls(raw_results, **kwargs):
        urls = [item["link"] for item in raw_results]
        filtered = [url for url in urls if "zillow" not in url]
        rejected = [(url, "portal") for url in urls if "zillow" in url]
        return filtered, rejected

    monkeypatch.setattr(bot_min, "google_cse_search", fake_google_cse_search)
    monkeypatch.setattr(bot_min, "duckduckgo_search", fake_duckduckgo_search)
    monkeypatch.setattr(bot_min, "select_top_5_urls", fake_select_top_5_urls)

    urls, search_empty, _ = bot_min._contact_search_urls(
        "Sam Stone",
        "FL",
        {"city": "Orlando", "state": "FL", "brokerage": "Bright Homes"},
        domain_hint="samstone.com",
        brokerage="Bright Homes",
        limit=3,
    )

    assert captured_queries
    assert captured_ddg_queries == ['"Sam Stone" realtor Orlando FL']
    assert urls == ["https://independent.example"]
    assert search_empty is False


def test_select_top5_relaxes_when_empty(monkeypatch):
    urls = [
        "https://example.com/about",
        "https://example.gov/agent",
    ]

    def fake_fetch_cached(url, ttl_days=7, **kwargs):
        return {
            "final_url": url,
            "http_status": 200,
            "extracted_text": "ok",
            "retry_needed": False,
        }

    monkeypatch.setattr(bot_min, "fetch_text_cached", fake_fetch_cached)

    filtered, rejected = bot_min.select_top_5_urls(urls, fetch_check=True, relaxed=False)

    assert any("example.com/about" in url for url in filtered)
    assert all("example.gov" not in url for url in filtered)
    assert any(reason == "gov_edu" for _, reason in rejected)


def test_search_unverified_low_conf_defaults_to_rapid_fallback(monkeypatch):
    rapid_number = "479-305-2241"
    search_number = "415-398-1127"

    monkeypatch.setattr(
        bot_min,
        "_rapid_contact_normalized",
        lambda *args, **kwargs: {
            "selected_phone": rapid_number,
            "rapid_candidates": [{"phone": rapid_number, "score": 70, "score_reason": "rapid_score_70_valid_non_mobile"}],
            "phone_reason": "rapid_score_70_valid_non_mobile",
            "phone_score": 70,
            "rapid_primary_phone": "",
        },
    )
    monkeypatch.setattr(
        bot_min,
        "_contact_enrichment",
        lambda *args, **kwargs: {
            "best_phone": search_number,
            "best_phone_confidence": 90,
            "best_phone_source_url": "two_stage_cse",
            "best_phone_evidence": "agent profile phone",
        },
    )

    def fake_line_info(phone):
        if phone == search_number:
            return {
                "valid": True,
                "mobile": False,
                "mobile_verified": False,
                "type": "Unknown",
            }
        return {
            "valid": True,
            "mobile": False,
            "mobile_verified": False,
            "type": "Unknown",
        }

    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()
    bot_min._rapid_cache.clear()

    result = bot_min.lookup_phone(
        "Taylor Agent",
        "AZ",
        {"zpid": "334", "contact_recipients": []},
    )

    assert result["number"] == rapid_number
    assert result["source"] == "rapid_fallback"


def test_search_same_page_email_phone_promoted_over_rapid_fallback(monkeypatch):
    rapid_number = "777-710-3066"
    search_number = "469-644-8558"

    monkeypatch.setattr(
        bot_min,
        "_rapid_contact_normalized",
        lambda *args, **kwargs: {
            "selected_phone": rapid_number,
            "rapid_candidates": [{"phone": rapid_number, "score": 60, "score_reason": "rapid_score_us_10_digit"}],
            "phone_reason": "rapid_score_us_10_digit",
            "phone_score": 60,
            "rapid_primary_phone": "",
        },
    )
    monkeypatch.setattr(
        bot_min,
        "_contact_enrichment",
        lambda *args, **kwargs: {
            "_two_stage_done": True,
            "_two_stage_candidates": 2,
            "best_phone": search_number,
            "best_phone_confidence": 72,
            "best_phone_source_url": "https://searchdallasareahomes.com/contact",
            "best_phone_evidence": "Contact Alvin Paulson",
            "best_email": "alvin@paulsonres.com",
            "best_email_source_url": "https://searchdallasareahomes.com/contact",
            "phone_email_cooccurrence": True,
            "phone_email_cooccurrence_score": 85,
        },
    )

    def fake_line_info(phone):
        if phone == search_number:
            return {
                "valid": True,
                "mobile": True,
                "mobile_verified": False,
                "type": "FixedLineOrMobile",
            }
        return {
            "valid": True,
            "mobile": False,
            "mobile_verified": False,
            "type": "Unknown",
        }

    monkeypatch.setattr(bot_min, "get_line_info", fake_line_info)

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()
    bot_min._rapid_cache.clear()

    result = bot_min.lookup_phone(
        "Alvin Paulson",
        "TX",
        {"zpid": "336", "contact_recipients": []},
    )

    assert result["number"] == search_number
    assert result["source"] == "https://searchdallasareahomes.com/contact"
    assert result["confidence"] == "high"


def test_search_listing_like_cooccurrence_not_promoted_over_rapid_fallback(monkeypatch):
    rapid_number = "777-710-3066"
    search_number = "469-644-8558"

    monkeypatch.setattr(
        bot_min,
        "_rapid_contact_normalized",
        lambda *args, **kwargs: {
            "selected_phone": rapid_number,
            "rapid_candidates": [{"phone": rapid_number, "score": 60, "score_reason": "rapid_score_us_10_digit"}],
            "phone_reason": "rapid_score_us_10_digit",
            "phone_score": 60,
            "rapid_primary_phone": "",
        },
    )
    monkeypatch.setattr(
        bot_min,
        "_contact_enrichment",
        lambda *args, **kwargs: {
            "_two_stage_done": True,
            "_two_stage_candidates": 2,
            "best_phone": search_number,
            "best_phone_confidence": 72,
            "best_phone_source_url": "https://portal.example/listing/123",
            "best_phone_evidence": "listing details contact",
            "best_email": "alvin@paulsonres.com",
            "best_email_source_url": "https://portal.example/listing/123",
            "phone_email_cooccurrence": True,
            "phone_email_cooccurrence_score": 45,
        },
    )

    monkeypatch.setattr(
        bot_min,
        "get_line_info",
        lambda *_args, **_kwargs: {
            "valid": True,
            "mobile": True,
            "mobile_verified": False,
            "type": "FixedLineOrMobile",
        },
    )

    bot_min.cache_p.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()
    bot_min._rapid_cache.clear()

    result = bot_min.lookup_phone(
        "Alvin Paulson",
        "TX",
        {"zpid": "337", "contact_recipients": []},
    )

    assert result["number"] == rapid_number
    assert result["source"] == "rapid_fallback"


def test_search_high_conf_direct_mobile_can_override_rapid_fallback(monkeypatch):
    rapid_number = "628-900-4477"
    search_number = "415-398-1127"

    monkeypatch.setattr(
        bot_min,
        "rapid_property",
        lambda zpid: {"contact_recipients": [{"phones": [{"number": rapid_number}]}]},
    )
    monkeypatch.setattr(bot_min, "build_q_phone", lambda name, state, **kwargs: [])
    monkeypatch.setattr(bot_min, "pmap", lambda fn, iterable: [])
    monkeypatch.setattr(bot_min, "google_items", lambda *args, **kwargs: [])
    monkeypatch.setattr(bot_min, "fetch_contact_page", lambda url: ("", ""))

    monkeypatch.setattr(bot_min, "is_mobile_number", lambda number: number == search_number)
    monkeypatch.setattr(bot_min, "_looks_direct", lambda *args, **kwargs: True)

    bot_min.cache_p.clear()
    bot_min._line_type_cache.clear()
    bot_min._line_type_verified.clear()
    bot_min._rapid_contact_cache.clear()
    bot_min._rapid_logged.clear()
    bot_min._rapid_cache.clear()

    result = bot_min.lookup_phone(
        "Taylor Agent",
        "AZ",
        {
            "zpid": "335",
            "contact_recipients": [
                {
                    "display_name": "Taylor Agent",
                    "label": "Cell",
                    "phones": [{"number": search_number}],
                }
            ],
        },
    )

    assert result["number"] == search_number
    assert result["source"].startswith("payload_contact")


DISCLAIMERS = (
    "NOT A BANK APPROVED PRICE",
    "Listing price is not an approved short-sale price.",
    "The list price is not a bank-approved price.",
    "The list price is not an approved short sale price.",
)


@pytest.mark.parametrize("disclaimer", DISCLAIMERS)
@pytest.mark.parametrize("pilot_origin", [False, True])
def test_main_filter_masks_only_negated_approval(disclaimer, pilot_origin):
    text = f"Short sale subject to lender approval. {disclaimer}"
    normalized = bot_min._short_sale_text_from_payload(text)
    assert bot_min.is_short_sale(text)
    assert bot_min._short_sale_exclusion_reason(normalized, pilot_origin=pilot_origin) is None


@pytest.mark.parametrize("pilot_origin", [False, True])
@pytest.mark.parametrize("extra, reason", (
    ("Revised bank approved price $275,000.", "approved"),
    ("This is an approved short sale.", "existing_rule"),
    ("This is not a short sale.", "existing_rule"),
    ("A negotiator is already assigned.", "negotiator"),
    ("The attorney is handling approval.", "attorney"),
))
def test_separate_exclusions_survive(extra, reason, pilot_origin):
    text = f"Short sale subject to lender approval. NOT A BANK APPROVED PRICE. {extra}"
    assert bot_min._short_sale_exclusion_reason(
        bot_min._short_sale_text_from_payload(text), pilot_origin=pilot_origin
    ) == reason


@pytest.mark.parametrize("pilot_origin, expected", (
    (False, "skipped_stale_listing"),
    (True, "verifier_held"),
))
def test_real_intake_reaches_normal_downstream_gates(monkeypatch, pilot_origin, expected):
    def unexpected_external_work(*args, **kwargs):
        pytest.fail("qualification fixture must not write or enrich contacts")

    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda: (set(), set()))
    monkeypatch.setattr(bot_min, "is_active_listing", lambda _: pilot_origin)
    monkeypatch.setattr(bot_min, "append_row", unexpected_external_work)
    monkeypatch.setattr(bot_min, "lookup_phone", unexpected_external_work)
    monkeypatch.setattr(bot_min, "lookup_email", unexpected_external_work)
    source = "free-source-pilot:idx_broker_remarks" if pilot_origin else "main"
    row = {
        "zpid": "fixture-unapproved-price",
        "street": "100 Example Drive",
        "city": "Orlando",
        "state": "FL",
        "zip": "32808",
        "source": source,
        "search_source": source,
        "description": "Short sale subject to lender approval. NOT A BANK APPROVED PRICE.",
    }
    assert bot_min.process_rows([row], skip_dedupe=True, return_outcomes=True) == {
        "fixture-unapproved-price": expected,
    }


def test_negative_price_phrase_is_not_positive_short_sale_evidence():
    assert not bot_min.is_short_sale("Listing price is not an approved short sale price.")


@pytest.mark.parametrize("number,source", [
    ("202-000-0000", "search_candidate"),
    ("511-902-6700", "rapid_fallback"),
    ("214-748-3647", "search_unverified"),
    ("202-555-0123", "rapid_fallback"),
    ("202-555-0123", "search_candidate"),
    ("202-555-0123", "rapid_contact_cloudmersive_mobile"),
])
def test_unattributed_phone_never_reaches_sheet_or_sender(monkeypatch, number, source):
    monkeypatch.setattr(bot_min, "seen_agents", set())
    monkeypatch.setattr(bot_min, "seen_phones", set())
    monkeypatch.setattr(bot_min, "is_short_sale", lambda *_: True)
    monkeypatch.setattr(bot_min, "is_active_listing", lambda *_: True)
    monkeypatch.setattr(bot_min, "load_seen_contacts", lambda *a, **kw: (set(), set()))
    monkeypatch.setattr(bot_min, "_find_existing_phone_row", lambda *a, **kw: None)
    monkeypatch.setattr(bot_min, "phone_exists", lambda *_: False)
    monkeypatch.setattr(bot_min, "lookup_email", lambda *_: {"email": "jane@example.com"})
    monkeypatch.setattr(bot_min, "lookup_phone", lambda *_: {
        "number": number, "source": source, "confidence": "high", "verified_mobile": True})
    monkeypatch.setattr(bot_min, "_rapid_contact_normalized", lambda *_: {
        "data": {"listingAgent": {"name": "Other Agent", "agentPhone": number}}})
    rows = []
    monkeypatch.setattr(bot_min, "append_row", lambda row: rows.append(row) or 42)
    monkeypatch.setattr(bot_min, "schedule_initial_sms", lambda *a: pytest.fail("unexpected send"))
    bot_min.process_rows([dict(description="short sale", agentName="Jane Agent", state="DC",
                               street="123 Elm St", city="Washington", zpid="test-123")], skip_dedupe=True)
    assert rows[0][bot_min.COL_PHONE] == ""
    assert rows[0][bot_min.COL_EMAIL] == "jane@example.com"
    assert rows[0][bot_min.COL_CONTACT_REASON] == "agent_phone_attribution_required"


def test_direct_agent_contact_requires_unique_non_office_number():
    info = dict(number="202-555-0123", confidence="high", source="search_candidate")
    listing = {"listingAgent": {"name": "Jane M Agent", "agentMobilePhone": "+1 202 555 0123"}}
    assert bot_min._listing_phone_attributed("Jane Agent", info, listing, {})
    assert not bot_min._listing_phone_attributed("Jane Agent", info, listing,
        {"data": {"listed_by": {"name": "Jane Agent", "agentPhone": "202-555-0124"}}})
    listing["officePhone"] = info["number"]
    assert not bot_min._listing_phone_attributed("Jane Agent", info, listing, {})


def test_phone_walk_never_truncates_long_ids_or_country_prefix():
    data = {"agentPhone": "+1 202 555 0123", "agentMobilePhone": "2025550124789"}
    phones, _, _ = bot_min._rapid_collect_contacts(data)
    assert [p["value"] for p in phones] == ["202-555-0123"]
    assert bot_min._secondary_collect_contacts(data)[0] == ["202-555-0123"]
