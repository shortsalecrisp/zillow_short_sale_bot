"""Read-only adapter for the seven-day second-text scorecard. Return aggregates only."""
from datetime import datetime, timedelta, timezone

from followup_comparison import COMPARISON_START, VERSION
from scripts.agent_followup_comparison import scorecard, timestamp


def review_followup_comparison(scheduler):
    now = datetime.now(timezone.utc)
    start = timestamp(COMPARISON_START)
    result = dict(schema="followup-comparison-review-v1", version=VERSION, sent=False,
                  starts_at=COMPARISON_START, prelaunch=now < start, complete=False,
                  manual_review_required=True, qualified_7d=None)
    if now < start:
        # No prospective receipt can exist yet. Do not read customer records.
        survey = dict(schema="followup-delivery-review-v1", complete=True, observed_at=now.isoformat(),
                      verified_sent=[], items=[])
        inbound = {"complete": True, "values": [], "from": (now - timedelta(seconds=1)).isoformat(),
                   "through": now.isoformat()}
    else:
        survey = scheduler.review_followup_delivery()
        if survey.get("complete") is not True or survey.get("schema") != "followup-delivery-review-v1":
            return dict(result, reason="incomplete_receipt_capture")
        api = scheduler.sheets_service.spreadsheets()
        book = scheduler.GSHEET_ID

        def capacity():
            sheets = api.get(spreadsheetId=book, fields="sheets(properties(title,gridProperties(rowCount)))").execute()
            return next((s["properties"]["gridProperties"]["rowCount"] for s in sheets["sheets"]
                         if s["properties"]["title"] == "sms_inbound_queue"), 0)

        limit = capacity()
        if not 2 <= limit <= 50000:
            return dict(result, reason="inbound_capacity_out_of_bounds")

        def read():
            return api.values().get(spreadsheetId=book, range=f"sms_inbound_queue!A1:P{limit}",
                                    majorDimension="ROWS", valueRenderOption="UNFORMATTED_VALUE").execute().get("values", [])

        data = read()
        expected = {0: "created_at", 1: "status", 2: "queue_id", 5: "phone", 6: "message", 15: "disposition_reason"}
        if not data or any(i >= len(data[0]) or data[0][i] != name for i, name in expected.items()):
            return dict(result, reason="inbound_header_mismatch")
        if data != read() or limit != capacity():
            return dict(result, reason="capture_changed_reread_required")
        rows, prior = [], False
        for row in data[1:]:
            if not row:
                continue
            # Ignore older records before parsing in-scope Sheets serials with
            # the scorecard's stricter daylight-saving ambiguity check.
            created = scheduler._parse_sheet_datetime(row[0])
            if not created or not created.tzinfo:
                return dict(result, reason="invalid_inbound_time")
            if created < start:
                prior = True
            else:
                rows.append(row)
        if not prior:
            return dict(result, reason="prior_history_required")
        inbound = {"complete": True, "values": rows, "from": COMPARISON_START, "through": survey["observed_at"]}

    try:
        counts = scorecard(survey, inbound)
    except (ValueError, TypeError, OverflowError, KeyError, AttributeError):
        return dict(result, reason="unverified_comparison_capture")
    for grouping in ("by_assignment", "by_message_sent"):
        for arm in counts[grouping].values():
            arm["qualified_by_reviewer"] = None
    result.update(counts)
    result["complete"] = True
    return result
