# webhook_server.py – receives listings from Apify, de-dupes, writes sheet & SMS,
#                     **and now records inbound SMS replies via a webhook**

import asyncio
from datetime import datetime, timedelta, timezone
import json
import hashlib
import logging
import os
import re
import signal
import subprocess
import sys
import time
import urllib.parse
import urllib.error
import threading
from typing import Any, Dict, List, Optional, Tuple

import requests
try:
    from bs4 import BeautifulSoup
except Exception:  # pragma: no cover - production dependency is declared
    BeautifulSoup = None
from fastapi import FastAPI, HTTPException, Request, Response
from starlette.requests import ClientDisconnect

import gspread
from google.oauth2.service_account import Credentials

from apify_fetcher import fetch_rows  # unchanged helper
from active_file_outreach_exception import (
    approved_active_file_outreach_exception,
    approved_exception_initial_window_open,
)
from listing_address import extract_address_fields, parse_full_address, missing_address_fields
from bot_min import (
    INITIAL_SMS_END,
    TZ,
    WORK_START,
    WORK_END,
    SCHEDULER_TZ,
    SMS_TEMPLATE,
    append_seen_zpids,
    dedupe_rows_by_zpid,
    fetch_contact_page,
    load_seen_zpids,
    log_headless_status,
    process_rows,
    run_hourly_scheduler,
)
from sheet_safety import (
    safe_source_reference,
    sanitize_external_links_for_sheet,
    sanitize_payload_for_sheet_json,
)
from sms_providers import get_sender
from sms_takeover import create_takeover_router
from verifier_cohort_audit import valid_phone as valid_nanp_phone
from video_followup import get_service as get_video_followup_service
from video_followup_player import create_video_followup_router
from video_followup_worker import start_worker as start_video_worker, stop_worker as stop_video_worker

# ──────────────────────────────────────────────────────────────────────
# Configuration & logging
# ──────────────────────────────────────────────────────────────────────
SMS_PROVIDER = os.getenv("SMS_PROVIDER", "android_gateway")
SMS_API_KEY = os.getenv("AUTOREMOTE_KEY") or os.getenv("SMS_GATEWAY_API_KEY") or os.getenv("SMS_API_KEY", "")
SMS_SENDER   = get_sender(SMS_PROVIDER)
DISABLE_APIFY_SCHEDULER = os.getenv("DISABLE_APIFY_SCHEDULER", "false").lower() == "true"
RENDER_APIFY_TRIGGER_DISABLED = (
    os.getenv("RENDER_APIFY_TRIGGER_DISABLED", "false").lower() == "true"
)
# Optional self-ping to keep Render (or other idle-suspending platforms) awake.
KEEPALIVE_URL = os.getenv("KEEPALIVE_URL")
KEEPALIVE_PERIOD_SECONDS = int(os.getenv("KEEPALIVE_PERIOD_SECONDS", "300"))
KEEPALIVE_TIMEOUT_SECONDS = float(os.getenv("KEEPALIVE_TIMEOUT_SECONDS", "8"))
ZILLOW_DIRECT_DETAIL_FALLBACK_ENABLED = (
    os.getenv("ZILLOW_DIRECT_DETAIL_FALLBACK_ENABLED", "true").strip().lower()
    not in {"0", "false", "no", "off"}
)
ZILLOW_DIRECT_DETAIL_TIMEOUT_SECONDS = float(os.getenv("ZILLOW_DIRECT_DETAIL_TIMEOUT_SECONDS", "15"))
ZILLOW_DIRECT_DETAIL_MAX_ROWS = max(0, int(os.getenv("ZILLOW_DIRECT_DETAIL_MAX_ROWS", "10")))
ZILLOW_DIRECT_DETAIL_SLEEP_SECONDS = max(0.0, float(os.getenv("ZILLOW_DIRECT_DETAIL_SLEEP_SECONDS", "0.25")))
ZILLOW_DIRECT_DETAIL_USER_AGENT = os.getenv(
    "ZILLOW_DIRECT_DETAIL_USER_AGENT",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
)
ZILLOW_DIRECT_DETAIL_PROXY_ENABLED = (
    os.getenv("ZILLOW_DIRECT_DETAIL_PROXY_ENABLED", "true").strip().lower()
    not in {"0", "false", "no", "off"}
)
ZILLOW_DIRECT_DETAIL_PROXY_GROUP = os.getenv("ZILLOW_DIRECT_DETAIL_PROXY_GROUP", "UNBLOCKER").strip()
ZILLOW_DIRECT_DETAIL_PROXY_VERIFY_TLS = (
    os.getenv("ZILLOW_DIRECT_DETAIL_PROXY_VERIFY_TLS", "false").strip().lower()
    not in {"0", "false", "no", "off"}
)
APIFY_PROXY_PASSWORD = os.getenv("APIFY_PROXY_PASSWORD", "").strip()

# Google Sheets / Replies tab
GSHEET_ID   = os.environ["GSHEET_ID"]
SC_JSON     = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
SCOPES      = ["https://www.googleapis.com/auth/spreadsheets"]

# Shared-secret token for inbound-SMS webhook (optional)
WEBHOOK_TOKEN = os.getenv("SMSM_WEBHOOK_TOKEN")  # e.g. "65-g84-jfy7t"
CODEX_AUTOMATION_TOKEN = os.getenv("CODEX_AUTOMATION_TOKEN", "").strip()
LEADS_SHEET_TAB = os.getenv("GSHEET_TAB", "Sheet1")
INITIAL_SMS_LEGACY_ARTIFACT_ROW_FLOOR = int(
    os.getenv("INITIAL_SMS_LEGACY_ARTIFACT_ROW_FLOOR", "9000")
)
SMS_CHATBOT_ALLOWED_TOKEN = (
    os.getenv("SMS_CHATBOT_ALLOWED_TOKEN")
    or os.getenv("GOOGLE_APPS_SCRIPT_TOKEN")
    or CODEX_AUTOMATION_TOKEN
).strip()
SMS_CHATBOT_DEBUG_TAB = os.getenv("SMS_CHATBOT_DEBUG_TAB", "sms_debug_log")
SMS_CHATBOT_SEND_GUARD_TAB = os.getenv("SMS_CHATBOT_SEND_GUARD_TAB", "sms_send_guard")
SMS_CHATBOT_REPLY_DELAY_SECONDS = int(os.getenv("SMS_CHATBOT_REPLY_DELAY_SECONDS", "30"))
TASKER_TRANSPORT_HEALTH_URL = os.getenv(
    "TASKER_TRANSPORT_HEALTH_URL",
    "https://script.google.com/macros/s/AKfycbxkazqXh3kku3L9dVG2DkTqSt4BEIEg0z4kalAHPTeeNShrtlG8ZK5nKew9iM7rRBWK/exec",
).strip()
SMS_CHATBOT_OPENAI_MODEL = "gpt-5.4-mini"
SMS_CHATBOT_OPENAI_FALLBACK_MODEL = "gpt-4o-mini"
SMS_CHATBOT_OPENAI_TIMEOUT_SECONDS = float(os.getenv("SMS_CHATBOT_OPENAI_TIMEOUT_SECONDS", "25"))
CRISP_SUPPORT_ACTIVE_FILE_URL = os.getenv(
    "CRISP_SUPPORT_ACTIVE_FILE_URL",
    "",
).strip()
CRISP_ACTIVE_FILE_LOOKUP_SECRET = os.getenv("CRISP_ACTIVE_FILE_LOOKUP_SECRET", "").strip()
CRISP_ACTIVE_FILE_LOOKUP_TIMEOUT_SECONDS = float(
    os.getenv("CRISP_ACTIVE_FILE_LOOKUP_TIMEOUT_SECONDS", "8")
)
INITIAL_SMS_RETRY_ATTEMPTS = max(1, int(os.getenv("SMS_RETRY_ATTEMPTS", "3")))
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)
logger = logging.getLogger("webhook_server")
for noisy_logger_name in (
    "urllib3",
    "requests.packages.urllib3",
    "googleapiclient.discovery",
    "googleapiclient.http",
    "google.auth.transport.requests",
):
    logging.getLogger(noisy_logger_name).setLevel(logging.WARNING)
if not SMS_API_KEY:
    logger.warning("SMS gateway API key missing; outbound SMS will be skipped")

# FastAPI app
app            = FastAPI()
app.include_router(create_takeover_router(TASKER_TRANSPORT_HEALTH_URL))
app.include_router(create_video_followup_router(lambda: get_video_followup_service().store))


@app.on_event("startup")
async def _start_video_preparation() -> None:
    start_video_worker()


@app.on_event("shutdown")
async def _stop_video_preparation() -> None:
    stop_video_worker()


def _recover_stale_queue_for_scheduled_window() -> int:
    """Recover interrupted claims without sending fresh pending work at startup."""
    return _requeue_stale_in_progress_items(startup=True)


@app.on_event("startup")
async def _log_headless_status() -> None:
    async def _warm_headless_browser() -> None:
        try:
            await asyncio.to_thread(log_headless_status, logger)
        except Exception:
            logger.exception("HEADLESS_STATUS background warmup failed")

    asyncio.create_task(_warm_headless_browser())


@app.on_event("startup")
async def _recover_pending_queue() -> None:
    async def _recover_in_background() -> None:
        try:
            requeued = await asyncio.to_thread(_recover_stale_queue_for_scheduled_window)
            logger.info(
                "queue: startup recovered stale count=%d; pending work waits for scheduled window",
                requeued,
            )
        except Exception:
            logger.exception("queue: startup recovery failed")

    asyncio.create_task(_recover_in_background())

# In-memory de-dupe cache of exported ZPIDs
EXPORTED_ZPIDS: set[str] = set()

_scheduler_thread: Optional[threading.Thread] = None
_scheduler_stop: Optional[threading.Event] = None
_scheduler_start_lock = threading.Lock()
_scheduler_started = False
_startup_followup_catchup_done = threading.Event()
_keepalive_thread: Optional[threading.Thread] = None
_keepalive_stop: Optional[threading.Event] = None
_free_source_pilot_scheduler_thread: Optional[threading.Thread] = None
_free_source_pilot_scheduler_stop: Optional[threading.Event] = None
_free_source_pilot_scheduler_start_lock = threading.Lock()
_free_source_pilot_audit_scheduler_thread: Optional[threading.Thread] = None
_free_source_pilot_audit_scheduler_stop: Optional[threading.Event] = None
_free_source_pilot_audit_scheduler_start_lock = threading.Lock()
_pilot_verifier_queue_thread: Optional[threading.Thread] = None
_pilot_verifier_queue_stop: Optional[threading.Event] = None
_pilot_verifier_queue_start_lock = threading.Lock()
_deferred_rows_lock = threading.Lock()
_deferred_rows: List[Dict[str, Any]] = []
_deferred_zpids: set[str] = set()
_queue_lock = threading.Lock()
_queue_worker_lock = threading.Lock()
_initial_sms_queue_lock = threading.Lock()
_initial_sms_queue_worker_lock = threading.Lock()
_state_search_worker_lock = threading.Lock()
_apify_backstop_worker_lock = threading.Lock()
_free_source_pilot_worker_lock = threading.Lock()
_free_source_pilot_audit_worker_lock = threading.Lock()
_apify_backstop_day_lock = threading.Lock()
_original_payload_signature_lock = threading.Lock()
_previous_original_upstream_dataset_id: Optional[str] = None
_previous_original_ordered_zpids: List[str] = []
APIFY_TOKEN = os.getenv("APIFY_API_TOKEN") or os.getenv("APIFY_TOKEN")
APIFY_MAIN_TASK_ID = (
    os.getenv("APIFY_TASK_MAIN")
    or os.getenv("APIFY_MAIN_TASK_ID")
    or os.getenv("APIFY_SEARCH_TASK_ID")
    or "GPBSVcMBIK6CyJzBm"
).strip()
APIFY_MAX_ITEMS = int(os.getenv("APIFY_MAX_ITEMS", "5"))
APIFY_FETCH_ATTEMPTS = int(os.getenv("APIFY_FETCH_ATTEMPTS", "6"))
APIFY_FETCH_BACKOFF_SECONDS = float(os.getenv("APIFY_FETCH_BACKOFF_SECONDS", "2.0"))
APIFY_FETCH_MAX_WAIT_SECONDS = float(os.getenv("APIFY_FETCH_MAX_WAIT_SECONDS", "300"))
APIFY_STATE_SEARCH_ENABLED = os.getenv("APIFY_STATE_SEARCH_ENABLED", "true").lower() == "true"
APIFY_STATE_SEARCH_LIMIT = int(os.getenv("APIFY_STATE_SEARCH_LIMIT", "5"))
APIFY_STATE_SEARCH_FETCH_LIMIT = int(os.getenv("APIFY_STATE_SEARCH_FETCH_LIMIT", "25"))
APIFY_STATE_SEARCH_FETCH_LIMIT_DEFAULTS = {}
APIFY_STATE_SEARCH_TIMEOUT_SECONDS = float(os.getenv("APIFY_STATE_SEARCH_TIMEOUT_SECONDS", "60"))
APIFY_STATE_SEARCH_BACKGROUND = os.getenv("APIFY_STATE_SEARCH_BACKGROUND", "true").lower() == "true"
APIFY_STATE_DETAIL_TASK_ID = os.getenv("APIFY_STATE_DETAIL_TASK_ID", "VI5izq8RGAL14zM75").strip()
APIFY_STATE_DETAIL_TIMEOUT_SECONDS = float(os.getenv("APIFY_STATE_DETAIL_TIMEOUT_SECONDS", "240"))
PENDING_QUEUE_TAB = os.getenv("PENDING_QUEUE_TAB", "PendingQueue")
PENDING_QUEUE_STALE_MINUTES = int(os.getenv("PENDING_QUEUE_STALE_MINUTES", "30"))
INITIAL_SMS_QUEUE_TAB = os.getenv("INITIAL_SMS_QUEUE_TAB", "Initial SMS Queue")
INITIAL_SMS_QUEUE_STALE_MINUTES = int(os.getenv("INITIAL_SMS_QUEUE_STALE_MINUTES", "15"))
INITIAL_SMS_QUEUE_PENDING_ALERT_MINUTES = int(os.getenv("INITIAL_SMS_QUEUE_PENDING_ALERT_MINUTES", "70"))
INITIAL_SMS_QUEUE_WORKER_ENABLED = (
    os.getenv("INITIAL_SMS_QUEUE_WORKER_ENABLED", "true").strip().lower()
    not in {"0", "false", "no", "off"}
)
SERVICE_ROLE = os.getenv("SERVICE_ROLE", "web")
SERVICE_REVISION = (
    os.getenv("RENDER_GIT_COMMIT")
    or os.getenv("RENDER_GIT_COMMIT_SHA")
    or os.getenv("SERVICE_REVISION")
    or "unknown"
).strip()
APIFY_BACKSTOP_ENABLED = os.getenv("APIFY_BACKSTOP_ENABLED", "true").lower() == "true"
APIFY_BACKSTOP_HOUR = int(os.getenv("APIFY_BACKSTOP_HOUR", "18"))
APIFY_BACKSTOP_MAIN_FETCH_LIMIT = int(os.getenv("APIFY_BACKSTOP_MAIN_FETCH_LIMIT", "100"))
APIFY_BACKSTOP_MAIN_LIMIT = int(os.getenv("APIFY_BACKSTOP_MAIN_LIMIT", "10"))
APIFY_BACKSTOP_STATE_FETCH_LIMIT = int(os.getenv("APIFY_BACKSTOP_STATE_FETCH_LIMIT", "50"))
APIFY_BACKSTOP_STATE_FETCH_LIMIT_DEFAULTS = {"AK": 50, "HI": 50}
APIFY_BACKSTOP_STATE_LIMIT = int(os.getenv("APIFY_BACKSTOP_STATE_LIMIT", "10"))
APIFY_BACKSTOP_LOCK_PATH = os.getenv("APIFY_BACKSTOP_LOCK_PATH", "/tmp/apify_coverage_backstop.txt")
FREE_SOURCE_PILOT_ENABLED = os.getenv("FREE_SOURCE_PILOT_ENABLED", "true").lower() == "true"
FREE_SOURCE_PILOT_TAB = os.getenv("FREE_SOURCE_PILOT_TAB", "Lead Source Pilot")
ALL_US_STATES = [
    "AL",
    "AK",
    "AZ",
    "AR",
    "CA",
    "CO",
    "CT",
    "DE",
    "FL",
    "GA",
    "HI",
    "ID",
    "IL",
    "IN",
    "IA",
    "KS",
    "KY",
    "LA",
    "ME",
    "MD",
    "MA",
    "MI",
    "MN",
    "MS",
    "MO",
    "MT",
    "NE",
    "NV",
    "NH",
    "NJ",
    "NM",
    "NY",
    "NC",
    "ND",
    "OH",
    "OK",
    "OR",
    "PA",
    "RI",
    "SC",
    "SD",
    "TN",
    "TX",
    "UT",
    "VT",
    "VA",
    "WA",
    "WV",
    "WI",
    "WY",
]
FREE_SOURCE_PILOT_EXCLUDED_STATES = {
    state.strip().upper()
    for state in os.getenv("FREE_SOURCE_PILOT_EXCLUDED_STATES", "").split(",")
    if state.strip()
}
FREE_SOURCE_PILOT_FORCE_ALL_STATES = os.getenv("FREE_SOURCE_PILOT_FORCE_ALL_STATES", "true").lower() == "true"
if FREE_SOURCE_PILOT_FORCE_ALL_STATES:
    FREE_SOURCE_PILOT_STATES = list(ALL_US_STATES)
else:
    FREE_SOURCE_PILOT_STATES = [
        state.strip().upper()
        for state in os.getenv("FREE_SOURCE_PILOT_STATES", ",".join(ALL_US_STATES)).split(",")
        if state.strip() and state.strip().upper() not in FREE_SOURCE_PILOT_EXCLUDED_STATES
    ]
FREE_SOURCE_PILOT_RESULTS_PER_QUERY = int(os.getenv("FREE_SOURCE_PILOT_RESULTS_PER_QUERY", "10"))
FREE_SOURCE_PILOT_SLEEP_SECONDS = float(os.getenv("FREE_SOURCE_PILOT_SLEEP_SECONDS", "1.0"))
FREE_SOURCE_PILOT_RUN_HOUR = int(os.getenv("FREE_SOURCE_PILOT_RUN_HOUR", "7"))
FREE_SOURCE_PILOT_RUN_MINUTE = int(os.getenv("FREE_SOURCE_PILOT_RUN_MINUTE", "0"))
FREE_SOURCE_PILOT_STARTUP_CATCHUP = os.getenv("FREE_SOURCE_PILOT_STARTUP_CATCHUP", "true").lower() == "true"
FREE_SOURCE_PILOT_STARTUP_CATCHUP_MAX_HOURS = int(
    os.getenv("FREE_SOURCE_PILOT_STARTUP_CATCHUP_MAX_HOURS", "6")
)
FREE_SOURCE_PILOT_AUDIT_STARTUP_CATCHUP_MAX_HOURS = int(
    os.getenv("FREE_SOURCE_PILOT_AUDIT_STARTUP_CATCHUP_MAX_HOURS", "30")
)
FREE_SOURCE_PILOT_STARTUP_CATCHUP_START_DATE = os.getenv(
    "FREE_SOURCE_PILOT_STARTUP_CATCHUP_START_DATE", "2026-08-21"
).strip()
FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR = int(
    os.getenv("FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR", "10")
)
FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE = int(
    os.getenv("FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE", "5")
)
FREE_SOURCE_PILOT_POST_SOURCE_AUDIT_GRACE_MINUTES = int(
    os.getenv("FREE_SOURCE_PILOT_POST_SOURCE_AUDIT_GRACE_MINUTES", "30")
)
PILOT_VERIFIER_QUEUE_ENABLED = (
    os.getenv("PILOT_VERIFIER_QUEUE_ENABLED", "true").strip().lower()
    not in {"0", "false", "no", "off"}
)
PILOT_VERIFIER_QUEUE_POLL_SECONDS = max(
    15,
    int(os.getenv("PILOT_VERIFIER_QUEUE_POLL_SECONDS", "60")),
)
PILOT_VERIFIER_QUEUE_BATCH_SIZE = max(
    1,
    min(100, int(os.getenv("PILOT_VERIFIER_QUEUE_BATCH_SIZE", "3"))),
)
_SENSITIVE_QUERY_PARAMS = {"token", "apikey", "api_key", "access_token", "authorization"}
_STATE_SEARCH_SOURCE_PRIORITY = {"ak": 0, "hi": 1}


def _redact_sensitive_url(url: str) -> str:
    if not isinstance(url, str) or not url:
        return url
    parsed = urllib.parse.urlsplit(url)
    if not parsed.query:
        return url
    query = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    redacted_query = []
    for key, value in query:
        if key.lower() in _SENSITIVE_QUERY_PARAMS:
            redacted_query.append((key, "[REDACTED]"))
        else:
            redacted_query.append((key, value))
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(redacted_query), parsed.fragment)
    )


def _format_request_exception(exc: requests.RequestException) -> str:
    message = str(exc)
    if message:
        return _redact_sensitive_url(message)
    req = getattr(exc, "request", None)
    if req is not None:
        req_url = getattr(req, "url", "")
        if req_url:
            return _redact_sensitive_url(req_url)
    return exc.__class__.__name__


def _task_enabled(task_id: Optional[str]) -> bool:
    return APIFY_STATE_SEARCH_ENABLED and bool(task_id)


def _state_search_fetch_limit(source: str) -> int:
    source_key = re.sub(r"[^A-Z0-9_]", "", str(source or "").upper())
    raw_value = os.getenv(f"APIFY_STATE_SEARCH_FETCH_LIMIT_{source_key}") if source_key else None
    if not raw_value:
        raw_value = os.getenv("APIFY_STATE_SEARCH_FETCH_LIMIT")
    if raw_value:
        try:
            return max(int(raw_value), 0)
        except ValueError:
            logger.warning("state-search: invalid fetch limit source=%s value=%s", source, raw_value)
    default_limit = APIFY_STATE_SEARCH_FETCH_LIMIT_DEFAULTS.get(source_key, APIFY_STATE_SEARCH_FETCH_LIMIT)
    return max(default_limit, 0)


def _backstop_state_fetch_limit(source: str) -> int:
    source_key = re.sub(r"[^A-Z0-9_]", "", str(source or "").upper())
    raw_value = os.getenv(f"APIFY_BACKSTOP_STATE_FETCH_LIMIT_{source_key}") if source_key else None
    if not raw_value:
        raw_value = os.getenv("APIFY_BACKSTOP_STATE_FETCH_LIMIT")
    if raw_value:
        try:
            return max(int(raw_value), 0)
        except ValueError:
            logger.warning("coverage-backstop: invalid fetch limit source=%s value=%s", source, raw_value)
    default_limit = APIFY_BACKSTOP_STATE_FETCH_LIMIT_DEFAULTS.get(
        source_key,
        APIFY_BACKSTOP_STATE_FETCH_LIMIT,
    )
    return max(default_limit, 0)


EXTRA_STATE_SEARCHES = [
    {"source": "ak", "task_id": os.getenv("APIFY_TASK_AK", "").strip(), "enabled": _task_enabled(os.getenv("APIFY_TASK_AK", "").strip())},
    {"source": "hi", "task_id": os.getenv("APIFY_TASK_HI", "").strip(), "enabled": _task_enabled(os.getenv("APIFY_TASK_HI", "").strip())},
]


def _prioritize_extra_state_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    indexed_rows = list(enumerate(rows))
    return [
        row
        for _, row in sorted(
            indexed_rows,
            key=lambda item: (
                _STATE_SEARCH_SOURCE_PRIORITY.get(
                    str(item[1].get("search_source") or item[1].get("source") or "").lower(),
                    99,
                ),
                item[0],
            ),
        )
    ]


def _run_state_detail_task_for_rows(
    rows: List[Dict[str, Any]],
    *,
    source: str = "state-search",
) -> List[Dict[str, Any]]:
    if not rows:
        return []
    if not APIFY_TOKEN:
        logger.warning("state-search: detail task skipped missing_apify_token")
        return []
    if not APIFY_STATE_DETAIL_TASK_ID:
        logger.warning("state-search: detail task skipped missing_task_id")
        return []

    selected_zpids: List[str] = []
    start_urls: List[Dict[str, str]] = []
    source_by_zpid: Dict[str, str] = {}
    seen_zpids: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        zpid = str(row.get("zpid", "")).strip()
        if not zpid or zpid in seen_zpids:
            continue
        detail_url = _extra_state_listing_url(row)
        selected_zpids.append(zpid)
        if detail_url:
            start_urls.append({"url": detail_url})
        source_by_zpid[zpid] = str(row.get("search_source") or source or "state-search")
        seen_zpids.add(zpid)

    if not selected_zpids:
        return rows

    url = f"https://api.apify.com/v2/actor-tasks/{APIFY_STATE_DETAIL_TASK_ID}/run-sync-get-dataset-items"
    params = {
        "token": APIFY_TOKEN,
        "limit": len(selected_zpids),
        "clean": "true",
        "format": "json",
    }
    payload = {
        "zpids": selected_zpids,
        "startUrls": start_urls,
        "propertyStatus": "FOR_SALE",
        "extractBuildingUnits": "disabled",
        "maxConcurrency": min(max(len(selected_zpids), 1), 10),
    }
    try:
        resp = requests.post(
            url,
            params=params,
            json=payload,
            timeout=APIFY_STATE_DETAIL_TIMEOUT_SECONDS,
        )
        resp.raise_for_status()
        items = resp.json()
        if not isinstance(items, list):
            logger.warning(
                "state-search: detail_task_id=%s invalid_payload_type=%s",
                APIFY_STATE_DETAIL_TASK_ID,
                type(items).__name__,
            )
            return []

        detail_by_zpid: Dict[str, Dict[str, Any]] = {}
        dropped = 0
        for item in items:
            if not isinstance(item, dict):
                dropped += 1
                continue
            item_zpid = str(item.get("zpid", "")).strip()
            source = source_by_zpid.get(item_zpid, str(item.get("search_source") or "state-search"))
            normalized, drop_reason = _normalize_extra_state_row(item, source)
            if normalized is None:
                dropped += 1
                logger.info("state-search: detail dropped reason=%s", drop_reason)
                continue
            zpid = str(normalized.get("zpid", "")).strip()
            if not zpid or zpid not in source_by_zpid:
                dropped += 1
                continue
            normalized["search_source"] = source_by_zpid[zpid]
            detail_by_zpid[zpid] = normalized

        enriched: List[Dict[str, Any]] = []
        matched = 0
        for row in rows:
            if not isinstance(row, dict):
                enriched.append(row)
                continue
            zpid = str(row.get("zpid", "")).strip()
            detail = detail_by_zpid.get(zpid)
            if not detail:
                enriched.append(row)
                continue
            merged = dict(row)
            merged.update(detail)
            if row.get("search_source"):
                merged["search_source"] = row.get("search_source")
            enriched.append(merged)
            matched += 1

        logger.info(
            "state-search: detail_task_id=%s requested=%d returned=%d matched=%d dropped=%d",
            APIFY_STATE_DETAIL_TASK_ID,
            len(selected_zpids),
            len(items),
            matched,
            dropped,
        )
        return enriched
    except requests.Timeout:
        logger.warning("state-search: detail_task_id=%s timeout", APIFY_STATE_DETAIL_TASK_ID)
    except requests.RequestException as exc:
        logger.warning(
            "state-search: detail_task_id=%s request_error=%s",
            APIFY_STATE_DETAIL_TASK_ID,
            _format_request_exception(exc),
        )
    except ValueError:
        logger.warning("state-search: detail_task_id=%s invalid_json", APIFY_STATE_DETAIL_TASK_ID)
    return []


def _absolute_zillow_url(value: Any) -> str:
    url = _text_fragment(value)
    if not url:
        return ""
    if url.startswith("//"):
        url = f"https:{url}"
    elif url.startswith("/"):
        url = urllib.parse.urljoin("https://www.zillow.com", url)
    parsed = urllib.parse.urlparse(url)
    host = parsed.netloc.lower()
    if host == "zillow.com" or host.endswith(".zillow.com"):
        return url
    return ""


def _looks_like_zillow_page_property(value: Dict[str, Any]) -> bool:
    if not isinstance(value, dict):
        return False
    if not value.get("zpid"):
        return False
    return any(
        key in value
        for key in (
            "description",
            "attributionInfo",
            "contactFormRenderData",
            "streetAddress",
            "address",
            "homeStatus",
        )
    )


def _collect_zillow_page_property_candidates(value: Any, candidates: List[Dict[str, Any]], *, depth: int = 0) -> None:
    if depth > 8 or len(candidates) >= 50:
        return
    if isinstance(value, dict):
        property_value = value.get("property")
        if isinstance(property_value, dict) and _looks_like_zillow_page_property(property_value):
            candidates.append(property_value)
        if _looks_like_zillow_page_property(value):
            candidates.append(value)
        for child in value.values():
            if isinstance(child, (dict, list)):
                _collect_zillow_page_property_candidates(child, candidates, depth=depth + 1)
    elif isinstance(value, list):
        for child in value[:100]:
            if isinstance(child, (dict, list)):
                _collect_zillow_page_property_candidates(child, candidates, depth=depth + 1)


def _zillow_page_property_score(candidate: Dict[str, Any], zpid: str) -> int:
    score = 0
    candidate_zpid = str(candidate.get("zpid") or "").strip()
    if zpid and candidate_zpid == zpid:
        score += 100
    if extract_description(candidate):
        score += 20
    if _extract_agent_name(candidate):
        score += 10
    if _format_listing_address(candidate):
        score += 10
    if candidate.get("homeStatus") or candidate.get("listingStatus"):
        score += 5
    return score


def _extract_zillow_page_property(page_html: str, *, zpid: str = "") -> Dict[str, Any]:
    if not page_html or not BeautifulSoup:
        return {}
    try:
        soup = BeautifulSoup(page_html, "html.parser")
    except Exception:
        return {}

    candidates: List[Dict[str, Any]] = []
    script = soup.find("script", id="__NEXT_DATA__")
    if script:
        script_text = script.string or script.get_text() or ""
        try:
            next_data = json.loads(script_text)
        except Exception:
            next_data = {}
        if isinstance(next_data, dict):
            _collect_zillow_page_property_candidates(next_data, candidates)
            component_props = (
                ((next_data.get("props") or {}).get("pageProps") or {}).get("componentProps")
                if isinstance(next_data.get("props"), dict)
                else None
            )
            cache_raw = component_props.get("gdpClientCache") if isinstance(component_props, dict) else None
            if isinstance(cache_raw, str) and cache_raw.strip():
                try:
                    cache_data = json.loads(cache_raw)
                    _collect_zillow_page_property_candidates(cache_data, candidates)
                except Exception:
                    pass
            elif isinstance(cache_raw, dict):
                _collect_zillow_page_property_candidates(cache_raw, candidates)

    if not candidates:
        fallback: Dict[str, Any] = {}
        description_node = soup.select_one('[data-testid="description"] article')
        if description_node:
            description = _text_fragment(description_node.get_text(" ", strip=True))
            if description:
                fallback["description"] = description
        for script_node in soup.find_all("script", {"type": "application/ld+json"}):
            try:
                ld_data = json.loads(script_node.string or "")
            except Exception:
                continue
            nodes = ld_data if isinstance(ld_data, list) else [ld_data]
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                offers = node.get("offers") if isinstance(node.get("offers"), dict) else {}
                offered = offers.get("itemOffered") if isinstance(offers.get("itemOffered"), dict) else {}
                address = offered.get("address") if isinstance(offered, dict) else None
                if isinstance(address, dict):
                    fallback["address"] = {
                        "streetAddress": address.get("streetAddress"),
                        "city": address.get("addressLocality"),
                        "state": address.get("addressRegion"),
                        "zipcode": address.get("postalCode"),
                    }
        if fallback:
            if zpid:
                fallback["zpid"] = zpid
            return fallback
        return {}

    unique: Dict[str, Dict[str, Any]] = {}
    for candidate in candidates:
        candidate_zpid = str(candidate.get("zpid") or "").strip()
        key = candidate_zpid or str(id(candidate))
        existing = unique.get(key)
        if not existing or _zillow_page_property_score(candidate, zpid) > _zillow_page_property_score(existing, zpid):
            unique[key] = candidate
    ranked = sorted(unique.values(), key=lambda item: _zillow_page_property_score(item, zpid), reverse=True)
    if not ranked:
        return {}
    best = ranked[0]
    if zpid and str(best.get("zpid") or "").strip() not in {"", zpid}:
        return {}
    return best


def _merge_zillow_page_property(row: Dict[str, Any], property_data: Dict[str, Any], *, url: str, source: str) -> Dict[str, Any]:
    candidate = dict(row)
    candidate.update(property_data)
    candidate.setdefault("detailUrl", url)
    candidate.setdefault("propertyUrl", url)
    candidate["search_source"] = str(row.get("search_source") or source or "zillow-page-fallback")

    address = property_data.get("address")
    if isinstance(address, dict):
        candidate.setdefault("listingAddress", address)

    attribution = property_data.get("attributionInfo") if isinstance(property_data.get("attributionInfo"), dict) else {}
    agent_name = _text_fragment(attribution.get("agentName") or attribution.get("listingAgentName"))
    agent_phone = _text_fragment(
        attribution.get("agentPhoneNumber")
        or attribution.get("agentPhone")
        or attribution.get("phoneNumber")
        or attribution.get("phone")
    )
    agent_email = _text_fragment(attribution.get("agentEmail") or attribution.get("email"))
    if agent_name:
        candidate.setdefault("agentName", agent_name)
    if agent_phone:
        candidate.setdefault("agentPhoneNumber", agent_phone)
        candidate.setdefault("phoneNumber", agent_phone)
    if agent_email:
        candidate.setdefault("agentEmail", agent_email)
    if agent_name or agent_phone or agent_email:
        recipient: Dict[str, Any] = {
            "display_name": agent_name or candidate.get("agentName") or "",
            "name": agent_name or candidate.get("agentName") or "",
            "title": "Zillow attribution",
        }
        if agent_phone:
            recipient["phones"] = [{"number": agent_phone, "label": "zillow_attribution"}]
        if agent_email:
            recipient["emails"] = [{"email": agent_email, "label": "zillow_attribution"}]
        candidate.setdefault("contact_recipients", [recipient])

    normalized = _normalize_apify_row(candidate)
    if isinstance(normalized.get("address"), dict) and not normalized.get("street"):
        for key, value in _extract_address_fields(normalized).items():
            if value:
                normalized[key] = value
    return normalized


_APIFY_PROXY_PASSWORD_CACHE: Optional[str] = None


def _get_apify_proxy_password() -> str:
    global _APIFY_PROXY_PASSWORD_CACHE
    if APIFY_PROXY_PASSWORD:
        return APIFY_PROXY_PASSWORD
    if _APIFY_PROXY_PASSWORD_CACHE is not None:
        return _APIFY_PROXY_PASSWORD_CACHE
    if not APIFY_TOKEN:
        _APIFY_PROXY_PASSWORD_CACHE = ""
        return ""
    try:
        resp = requests.get(
            "https://api.apify.com/v2/users/me",
            params={"token": APIFY_TOKEN},
            timeout=10,
        )
        resp.raise_for_status()
        data = resp.json().get("data", {})
        proxy = data.get("proxy") if isinstance(data, dict) else {}
        password = proxy.get("password") if isinstance(proxy, dict) else ""
        _APIFY_PROXY_PASSWORD_CACHE = _text_fragment(password)
    except Exception as exc:
        logger.warning(
            "zillow-page-fallback: failed to load Apify proxy password err=%s",
            _format_request_exception(exc) if isinstance(exc, requests.RequestException) else str(exc)[:200],
        )
        _APIFY_PROXY_PASSWORD_CACHE = ""
    return _APIFY_PROXY_PASSWORD_CACHE or ""


def _apify_zillow_proxy_url() -> str:
    if not ZILLOW_DIRECT_DETAIL_PROXY_ENABLED:
        return ""
    password = _get_apify_proxy_password()
    if not password:
        return ""
    username = f"groups-{ZILLOW_DIRECT_DETAIL_PROXY_GROUP}" if ZILLOW_DIRECT_DETAIL_PROXY_GROUP else "auto"
    return "http://%s:%s@proxy.apify.com:8000" % (
        urllib.parse.quote(username, safe=",-"),
        urllib.parse.quote(password, safe=""),
    )


def _redact_proxy_secret(message: str) -> str:
    password = APIFY_PROXY_PASSWORD or _APIFY_PROXY_PASSWORD_CACHE or ""
    if password:
        message = message.replace(password, "[REDACTED_PROXY_PASSWORD]")
    if APIFY_TOKEN:
        message = message.replace(APIFY_TOKEN, "[REDACTED_APIFY_TOKEN]")
    return message


def _fetch_zillow_page_html(detail_url: str, *, source: str, zpid: str, use_proxy: bool) -> tuple[str, str]:
    request_kwargs: Dict[str, Any] = {
        "headers": {
            "User-Agent": ZILLOW_DIRECT_DETAIL_USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        },
        "timeout": ZILLOW_DIRECT_DETAIL_TIMEOUT_SECONDS,
    }
    if use_proxy:
        proxy_url = _apify_zillow_proxy_url()
        if not proxy_url:
            return "", "proxy_unavailable"
        request_kwargs["proxies"] = {"http": proxy_url, "https": proxy_url}
        request_kwargs["verify"] = ZILLOW_DIRECT_DETAIL_PROXY_VERIFY_TLS
        if not ZILLOW_DIRECT_DETAIL_PROXY_VERIFY_TLS:
            try:
                requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]
            except Exception:
                pass

    try:
        resp = requests.get(detail_url, **request_kwargs)
        if resp.status_code == 403:
            return "", "blocked_403_proxy" if use_proxy else "blocked_403_direct"
        resp.raise_for_status()
        return resp.text or "", "ok_proxy" if use_proxy else "ok_direct"
    except Exception as exc:
        mode = "proxy" if use_proxy else "direct"
        logger.warning(
            "zillow-page-fallback: fetch failed mode=%s source=%s zpid=%s err=%s",
            mode,
            source,
            zpid,
            _redact_proxy_secret(
                _format_request_exception(exc) if isinstance(exc, requests.RequestException) else str(exc)[:200]
            ),
        )
        return "", f"error_{mode}"


def _enrich_rows_with_zillow_page(rows: List[Dict[str, Any]], *, source: str, repair_address: bool = False) -> List[Dict[str, Any]]:
    if not rows or not ZILLOW_DIRECT_DETAIL_FALLBACK_ENABLED or not BeautifulSoup:
        return rows

    enriched_rows: List[Dict[str, Any]] = []
    attempted = 0
    matched = 0
    skipped = 0
    failed = 0
    proxied = 0
    for row in rows:
        if not isinstance(row, dict) or (_row_has_listing_text(row) and not (repair_address and missing_address_fields(row))):
            enriched_rows.append(row)
            continue
        if attempted >= ZILLOW_DIRECT_DETAIL_MAX_ROWS:
            skipped += 1
            enriched_rows.append(row)
            continue
        detail_url = _absolute_zillow_url(_extra_state_listing_url(row))
        if not detail_url and repair_address and str(row.get("zpid", "")).isdigit():
            detail_url = f"https://www.zillow.com/homedetails/{row['zpid']}_zpid/"
        if not detail_url:
            skipped += 1
            enriched_rows.append(row)
            continue

        attempted += 1
        zpid = str(row.get("zpid") or "").strip()
        property_data: Dict[str, Any] = {}
        last_reason = ""
        for use_proxy in (False, True):
            page_html, reason = _fetch_zillow_page_html(
                detail_url,
                source=source,
                zpid=zpid,
                use_proxy=use_proxy,
            )
            last_reason = reason
            if use_proxy and page_html:
                proxied += 1
            if not page_html:
                if use_proxy or reason not in {"blocked_403_direct", "error_direct"}:
                    continue
                continue
            property_data = _extract_zillow_page_property(page_html, zpid=zpid)
            if property_data:
                break
            last_reason = f"no_property_data_{'proxy' if use_proxy else 'direct'}"
            if use_proxy:
                break

        if not property_data:
            failed += 1
            logger.warning(
                "zillow-page-fallback: no property data source=%s zpid=%s reason=%s",
                source,
                zpid,
                last_reason,
            )
            enriched_rows.append(row)
            continue

        enriched = _merge_zillow_page_property(row, property_data, url=detail_url, source=source)
        if _row_has_listing_text(enriched):
            matched += 1
            enriched_rows.append(enriched)
        else:
            failed += 1
            enriched_rows.append(row)

        if ZILLOW_DIRECT_DETAIL_SLEEP_SECONDS and attempted < ZILLOW_DIRECT_DETAIL_MAX_ROWS:
            time.sleep(ZILLOW_DIRECT_DETAIL_SLEEP_SECONDS)

    if attempted or skipped or failed:
        log = logger.info if matched else logger.warning
        log(
            "zillow-page-fallback: source=%s attempted=%d matched=%d failed=%d skipped=%d proxied=%d",
            source,
            attempted,
            matched,
            failed,
            skipped,
            proxied,
        )
    return enriched_rows


def _enrich_rows_with_detail_task(
    rows: List[Dict[str, Any]],
    *,
    source: str,
) -> List[Dict[str, Any]]:
    if not rows:
        return []
    rows = _enrich_rows_with_zillow_page(rows, source=source)
    missing_detail = [
        row
        for row in rows
        if isinstance(row, dict) and not _row_has_detail_marker(row)
    ]
    if not missing_detail:
        return rows

    logger.info(
        "apify-hook: detail enrichment requested source=%s missing_detail=%d total=%d",
        source,
        len(missing_detail),
        len(rows),
    )
    enriched_rows = _run_state_detail_task_for_rows(missing_detail, source=source)
    if enriched_rows:
        return _merge_rows_by_zpid(rows, enriched_rows)

    logger.warning(
        "apify-hook: detail enrichment returned no rows source=%s missing_detail=%d; retaining originals for hold/retry",
        source,
        len(missing_detail),
    )
    return rows


def _filter_rows_missing_listing_text_before_queue(
    rows: List[Dict[str, Any]],
    *,
    source: str,
) -> List[Dict[str, Any]]:
    ready_rows: List[Dict[str, Any]] = []
    held_zpids: List[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        if _row_has_listing_text(row):
            ready_rows.append(row)
            continue
        zpid = str(row.get("zpid", "")).strip()
        if zpid:
            held_zpids.append(zpid)

    held_count = len(rows) - len(ready_rows)
    if held_count:
        logger.warning(
            "%s: holding %d rows missing listing text; not enqueued zpids=%s",
            source,
            held_count,
            held_zpids,
        )
    return ready_rows


def _run_apify_search_task_sync_dataset_items(
    task_id: str,
    source: str,
    *,
    fetch_limit: int,
    log_prefix: str,
) -> List[Dict[str, Any]]:
    if not APIFY_TOKEN:
        logger.warning("%s: source=%s task_id=%s skipped missing_apify_token", log_prefix, source, task_id)
        return []
    limit = max(fetch_limit, 0)
    if limit <= 0:
        logger.info("%s: source=%s task_id=%s skipped limit=%s", log_prefix, source, task_id, fetch_limit)
        return []

    url = f"https://api.apify.com/v2/actor-tasks/{task_id}/run-sync-get-dataset-items"
    params = {
        "token": APIFY_TOKEN,
        "limit": limit,
        "maxItems": limit,
        "desc": "true",
        "clean": "true",
    }
    try:
        resp = requests.get(url, params=params, timeout=APIFY_STATE_SEARCH_TIMEOUT_SECONDS)
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, list):
            logger.warning(
                "%s: source=%s task_id=%s invalid_payload_type=%s",
                log_prefix,
                source,
                task_id,
                type(payload).__name__,
            )
            return []
        raw_rows = [item for item in payload[:limit] if isinstance(item, dict)]
        prepared = _prepare_extra_state_rows(raw_rows, source, log_prefix=log_prefix)
        logger.info(
            "%s: source=%s task_id=%s search_only_prepared=%d",
            log_prefix,
            source,
            task_id,
            len(prepared["rows"]),
        )
        return prepared["rows"]
    except requests.Timeout:
        logger.warning("%s: source=%s task_id=%s timeout", log_prefix, source, task_id)
    except requests.RequestException as exc:
        logger.warning(
            "%s: source=%s task_id=%s request_error=%s",
            log_prefix,
            source,
            task_id,
            _format_request_exception(exc),
        )
    except ValueError:
        logger.warning("%s: source=%s task_id=%s invalid_json", log_prefix, source, task_id)
    return []


def _run_state_task_sync_dataset_items(task_id: str, source: str) -> List[Dict[str, Any]]:
    selection_limit = max(APIFY_STATE_SEARCH_LIMIT, 0)
    if selection_limit <= 0:
        logger.info("state-search: source=%s task_id=%s skipped limit=%s", source, task_id, APIFY_STATE_SEARCH_LIMIT)
        return []
    limit = max(_state_search_fetch_limit(source), selection_limit)
    return _run_apify_search_task_sync_dataset_items(
        task_id,
        source,
        fetch_limit=limit,
        log_prefix="state-search",
    )


def _fetch_extra_state_rows() -> List[Dict[str, Any]]:
    if not APIFY_STATE_SEARCH_ENABLED:
        return []
    collected: List[Dict[str, Any]] = []
    for cfg in EXTRA_STATE_SEARCHES:
        source = cfg["source"]
        task_id = cfg["task_id"]
        enabled = bool(cfg.get("enabled"))
        if not enabled:
            if task_id:
                logger.info("state-search: source=%s task_id=%s disabled", source, task_id)
            continue
        rows = _run_state_task_sync_dataset_items(task_id, source)
        collected.extend(rows)
    return collected


def _enqueue_extra_state_rows(payload: Dict[str, Any]) -> int:
    extra_state_rows = _fetch_extra_state_rows()
    logger.info(
        "state-search: fetch_once invoked enabled=%s fetched=%d",
        APIFY_STATE_SEARCH_ENABLED,
        len(extra_state_rows),
    )
    if not extra_state_rows:
        return 0

    extra_state_rows = _prioritize_extra_state_rows(extra_state_rows)
    extra_selection = _select_unseen_rows(
        extra_state_rows,
        _pending_queue_state_skip_zpids(),
        _extract_hard_skip_zpids(payload),
        max_rows=max(APIFY_STATE_SEARCH_LIMIT, 0),
    )
    logger.info(
        "state-search: unseen_filter received=%d hard_skipped=%d already_seen=%d invalid=%d kept=%d",
        extra_selection["received"],
        extra_selection["hard_skipped"],
        extra_selection["already_seen"],
        extra_selection.get("invalid_rows", 0),
        extra_selection["selected"],
    )
    if not extra_selection["rows"]:
        return 0
    logger.info("state-search: selected_for_detail=%d", len(extra_selection["rows"]))
    detail_rows = _enrich_rows_with_detail_task(extra_selection["rows"], source="state-search")
    detail_rows = _filter_rows_missing_listing_text_before_queue(
        detail_rows,
        source="state-search",
    )
    extra_enqueued = _enqueue_pending_rows(detail_rows, source="state-search")
    logger.info("state-search: enqueued_extra=%d", extra_enqueued)
    return extra_enqueued


def _fetch_apify_backstop_main_rows() -> List[Dict[str, Any]]:
    if not APIFY_MAIN_TASK_ID:
        logger.info("coverage-backstop: main skipped missing_task_id")
        return []
    if APIFY_BACKSTOP_MAIN_FETCH_LIMIT <= 0:
        logger.info("coverage-backstop: main skipped fetch_limit=%s", APIFY_BACKSTOP_MAIN_FETCH_LIMIT)
        return []
    return _run_apify_search_task_sync_dataset_items(
        APIFY_MAIN_TASK_ID,
        "main",
        fetch_limit=max(APIFY_BACKSTOP_MAIN_FETCH_LIMIT, APIFY_BACKSTOP_MAIN_LIMIT),
        log_prefix="coverage-backstop",
    )


def _fetch_apify_backstop_state_rows() -> List[Dict[str, Any]]:
    if not APIFY_STATE_SEARCH_ENABLED:
        return []
    collected: List[Dict[str, Any]] = []
    for cfg in EXTRA_STATE_SEARCHES:
        source = cfg["source"]
        task_id = cfg["task_id"]
        enabled = bool(cfg.get("enabled"))
        if not enabled:
            if task_id:
                logger.info("coverage-backstop: source=%s task_id=%s disabled", source, task_id)
            continue
        fetch_limit = _backstop_state_fetch_limit(source)
        if fetch_limit <= 0:
            logger.info("coverage-backstop: source=%s task_id=%s skipped fetch_limit=%s", source, task_id, fetch_limit)
            continue
        rows = _run_apify_search_task_sync_dataset_items(
            task_id,
            source,
            fetch_limit=max(fetch_limit, APIFY_BACKSTOP_STATE_LIMIT),
            log_prefix="coverage-backstop",
        )
        collected.extend(rows)
    return _prioritize_extra_state_rows(collected)


def _coverage_backstop_skip_zpids() -> set[str]:
    skip: set[str] = set()
    try:
        skip.update(load_seen_zpids())
    except Exception:
        logger.warning("coverage-backstop: failed to load seen zpids", exc_info=True)
    skip.update(_pending_queue_state_skip_zpids())
    return skip


def _enqueue_apify_backstop_rows(
    rows: List[Dict[str, Any]],
    *,
    source: str,
    max_rows: int,
) -> int:
    if max_rows <= 0:
        logger.info("coverage-backstop: source=%s skipped limit=%s", source, max_rows)
        return 0
    selection = _select_unseen_rows(
        rows,
        _coverage_backstop_skip_zpids(),
        set(),
        max_rows=max(max_rows, 0),
    )
    logger.info(
        "coverage-backstop: source=%s unseen_filter received=%d hard_skipped=%d already_seen=%d invalid=%d kept=%d",
        source,
        selection["received"],
        selection["hard_skipped"],
        selection["already_seen"],
        selection.get("invalid_rows", 0),
        selection["selected"],
    )
    if not selection["rows"]:
        return 0
    logger.info("coverage-backstop: source=%s selected_for_detail=%d", source, len(selection["rows"]))
    detail_rows = _enrich_rows_with_detail_task(selection["rows"], source=source)
    detail_rows = _filter_rows_missing_listing_text_before_queue(
        detail_rows,
        source=source,
    )
    enqueued = _enqueue_pending_rows(detail_rows, source=source)
    logger.info("coverage-backstop: source=%s enqueued=%d", source, enqueued)
    return enqueued


def _enqueue_apify_coverage_backstop() -> int:
    if not APIFY_BACKSTOP_ENABLED:
        logger.info("coverage-backstop: skipped disabled")
        return 0
    main_rows = _fetch_apify_backstop_main_rows()
    main_enqueued = _enqueue_apify_backstop_rows(
        main_rows,
        source="coverage-backstop-main",
        max_rows=max(APIFY_BACKSTOP_MAIN_LIMIT, 0),
    )
    state_rows = _fetch_apify_backstop_state_rows()
    state_enqueued = _enqueue_apify_backstop_rows(
        state_rows,
        source="coverage-backstop-state",
        max_rows=max(APIFY_BACKSTOP_STATE_LIMIT, 0),
    )
    total = main_enqueued + state_enqueued
    logger.info(
        "coverage-backstop: enqueued_total=%d main=%d state=%d",
        total,
        main_enqueued,
        state_enqueued,
    )
    return total


def _apify_backstop_due(run_time: datetime) -> bool:
    if not APIFY_BACKSTOP_ENABLED:
        return False
    if not APIFY_TOKEN:
        return False
    local_dt = run_time.astimezone(SCHEDULER_TZ)
    return local_dt.hour == APIFY_BACKSTOP_HOUR


def _apify_backstop_day_key(run_time: datetime) -> str:
    return run_time.astimezone(SCHEDULER_TZ).strftime("%Y-%m-%d")


def _acquire_apify_backstop_day(run_time: datetime) -> bool:
    day_key = _apify_backstop_day_key(run_time)
    lock_file = f"{APIFY_BACKSTOP_LOCK_PATH}.{day_key}"
    with _apify_backstop_day_lock:
        try:
            parent = os.path.dirname(lock_file)
            if parent:
                os.makedirs(parent, exist_ok=True)
            fd = os.open(lock_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            logger.info("coverage-backstop: skipped already_ran day=%s", day_key)
            return False
        except Exception:
            logger.warning("coverage-backstop: failed to acquire day lock day=%s", day_key, exc_info=True)
            return False
        try:
            os.close(fd)
        except Exception:
            logger.debug("coverage-backstop: failed to close day lock fd", exc_info=True)
    return True


def _start_apify_coverage_backstop(run_time: Optional[datetime] = None) -> None:
    run_time = run_time or datetime.now(tz=SCHEDULER_TZ)
    if not _apify_backstop_due(run_time):
        return
    if not _apify_backstop_worker_lock.acquire(blocking=False):
        logger.info("coverage-backstop: worker already running; skipped duplicate trigger")
        return
    if not _acquire_apify_backstop_day(run_time):
        _apify_backstop_worker_lock.release()
        return

    def _runner() -> None:
        try:
            enqueued = _enqueue_apify_coverage_backstop()
            if enqueued and _within_initial_hours(datetime.now(tz=SCHEDULER_TZ)):
                processed = _process_pending_queue()
                logger.info("coverage-backstop: processed count=%d", processed)
        except Exception:
            logger.exception("coverage-backstop: worker failed")
        finally:
            _apify_backstop_worker_lock.release()

    threading.Thread(target=_runner, name="apify-coverage-backstop", daemon=True).start()
    logger.info("coverage-backstop: background worker started")


def _process_apify_coverage_backstop_callback(run_time: datetime) -> None:
    _start_apify_coverage_backstop(run_time)


def _free_source_pilot_due(run_time: datetime) -> bool:
    if not FREE_SOURCE_PILOT_ENABLED:
        return False
    local_dt = run_time.astimezone(SCHEDULER_TZ)
    return local_dt.hour == FREE_SOURCE_PILOT_RUN_HOUR and local_dt.minute == FREE_SOURCE_PILOT_RUN_MINUTE


def _next_free_source_pilot_run(now: datetime) -> datetime:
    now = now.astimezone(SCHEDULER_TZ)
    candidate = now.replace(
        hour=FREE_SOURCE_PILOT_RUN_HOUR,
        minute=FREE_SOURCE_PILOT_RUN_MINUTE,
        second=0,
        microsecond=0,
    )
    if now <= candidate:
        return candidate
    return candidate + timedelta(days=1)


def _free_source_pilot_run_receipt_id(run_time: datetime, mode: str = "source") -> str:
    local_time = run_time.astimezone(SCHEDULER_TZ)
    return hashlib.sha256(
        f"free-source-pilot|{mode}|{local_time.isoformat()}|{os.getpid()}|{time.time_ns()}".encode("utf-8")
    ).hexdigest()[:16]


def _log_free_source_pilot_wrapper_terminal(
    *, run_time: datetime, run_receipt_id: str, status: str, returncode: int | None = None, error: str = ""
) -> None:
    logger.info(
        "free-source-pilot: wrapper %s",
        json.dumps(
            {
                "event": "pilot_scheduler_terminal",
                "run_receipt_id": run_receipt_id,
                "run_date": run_time.astimezone(SCHEDULER_TZ).date().isoformat(),
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "status": status,
                "returncode": returncode,
                "error": error[:500],
            },
            sort_keys=True,
        ),
    )


def _terminate_pilot_process_group(process: subprocess.Popen, grace_seconds: float = 10.0) -> None:
    process_group_id = process.pid
    try:
        os.killpg(process_group_id, signal.SIGTERM)
    except ProcessLookupError:
        pass
    deadline = time.monotonic() + grace_seconds
    group_alive = True
    while time.monotonic() < deadline:
        try:
            os.killpg(process_group_id, 0)
        except ProcessLookupError:
            group_alive = False
            break
        time.sleep(0.1)
    try:
        if group_alive:
            os.killpg(process_group_id, signal.SIGKILL)
    except ProcessLookupError:
        pass
    if process.poll() is None:
        process.wait(timeout=5)
    else:
        process.wait()


def _bounded_startup_catchup_slot(
    now: datetime,
    hour: int,
    minute: int,
    *,
    max_hours: Optional[int] = None,
    allow_previous_day: bool = False,
) -> Optional[datetime]:
    local_now = now.astimezone(SCHEDULER_TZ)
    slot = local_now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if allow_previous_day and local_now < slot:
        slot -= timedelta(days=1)
    if FREE_SOURCE_PILOT_STARTUP_CATCHUP_START_DATE:
        start_date = datetime.strptime(
            FREE_SOURCE_PILOT_STARTUP_CATCHUP_START_DATE, "%Y-%m-%d"
        ).date()
        if slot.date() < start_date:
            return None
    catchup_hours = (
        FREE_SOURCE_PILOT_STARTUP_CATCHUP_MAX_HOURS
        if max_hours is None
        else max_hours
    )
    if slot <= local_now <= slot + timedelta(hours=catchup_hours):
        return slot
    return None


def _start_free_source_pilot_startup_catchup() -> None:
    if not FREE_SOURCE_PILOT_STARTUP_CATCHUP:
        logger.info("free-source-pilot: startup catch-up disabled")
        return
    run_time = _bounded_startup_catchup_slot(
        datetime.now(tz=SCHEDULER_TZ),
        FREE_SOURCE_PILOT_RUN_HOUR,
        FREE_SOURCE_PILOT_RUN_MINUTE,
    )
    if run_time is None:
        logger.info("free-source-pilot: startup catch-up skipped outside bounded window")
        return
    logger.info("free-source-pilot: startup catch-up triggering run_time=%s", run_time.isoformat())
    _process_free_source_pilot_callback(run_time)


def _start_free_source_pilot_audit_startup_catchup() -> None:
    if not FREE_SOURCE_PILOT_STARTUP_CATCHUP:
        logger.info("free-source-pilot-audit: startup catch-up disabled")
        return
    run_times = _bounded_audit_startup_catchup_slots(datetime.now(tz=SCHEDULER_TZ))
    if not run_times:
        logger.info("free-source-pilot-audit: startup catch-up skipped outside bounded window")
        return

    def _run_slots() -> None:
        for run_time in run_times:
            logger.info(
                "free-source-pilot-audit: startup catch-up triggering run_time=%s",
                run_time.isoformat(),
            )
            completed = threading.Event()
            _process_free_source_pilot_post_verifier_audit(
                run_time,
                completion_event=completed,
            )
            if not completed.wait(timeout=6 * 60):
                logger.warning(
                    "free-source-pilot-audit: startup catch-up timed out waiting for slot=%s",
                    run_time.isoformat(),
                )
        local_now = datetime.now(tz=SCHEDULER_TZ)
        today_slot = local_now.replace(
            hour=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR,
            minute=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE,
            second=0,
            microsecond=0,
        )
        if today_slot in run_times:
            _schedule_post_source_audit(today_slot)

    threading.Thread(
        target=_run_slots,
        name="free-source-pilot-audit-startup-catchup",
        daemon=True,
    ).start()


def _bounded_audit_startup_catchup_slots(now: datetime) -> list[datetime]:
    local_now = now.astimezone(SCHEDULER_TZ)
    today_slot = local_now.replace(
        hour=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR,
        minute=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE,
        second=0,
        microsecond=0,
    )
    candidates = [today_slot - timedelta(days=1), today_slot]
    start_date = (
        datetime.strptime(FREE_SOURCE_PILOT_STARTUP_CATCHUP_START_DATE, "%Y-%m-%d").date()
        if FREE_SOURCE_PILOT_STARTUP_CATCHUP_START_DATE
        else None
    )
    return [
        slot
        for slot in candidates
        if slot <= local_now
        and local_now <= slot + timedelta(hours=FREE_SOURCE_PILOT_AUDIT_STARTUP_CATCHUP_MAX_HOURS)
        and (start_date is None or slot.date() >= start_date)
    ]


def _audit_slot_after_late_source_completion(
    run_time: datetime,
    now: Optional[datetime] = None,
) -> Optional[datetime]:
    local_run = run_time.astimezone(SCHEDULER_TZ)
    local_now = (now or datetime.now(tz=SCHEDULER_TZ)).astimezone(SCHEDULER_TZ)
    audit_slot = local_run.replace(
        hour=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR,
        minute=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE,
        second=0,
        microsecond=0,
    )
    if local_now.date() == local_run.date():
        return audit_slot
    return None


def _post_source_audit_delay_seconds(
    audit_slot: datetime,
    now: Optional[datetime] = None,
) -> float:
    local_now = (now or datetime.now(tz=SCHEDULER_TZ)).astimezone(SCHEDULER_TZ)
    seconds_until_slot = max((audit_slot - local_now).total_seconds(), 0)
    return max(
        seconds_until_slot,
        max(FREE_SOURCE_PILOT_POST_SOURCE_AUDIT_GRACE_MINUTES, 0) * 60,
    )


def _schedule_post_source_audit(audit_slot: datetime) -> None:
    delay_seconds = _post_source_audit_delay_seconds(audit_slot)
    timer = threading.Timer(
        delay_seconds,
        _process_free_source_pilot_post_verifier_audit,
        args=(audit_slot,),
    )
    timer.daemon = True
    timer.start()


def _run_free_source_pilot(run_time: datetime) -> None:
    if not _free_source_pilot_due(run_time):
        logger.info("free-source-pilot: skipped outside scheduled window run_time=%s", run_time.isoformat())
        return
    run_receipt_id = _free_source_pilot_run_receipt_id(run_time)
    schedule_slot_id = f"source:{run_time.astimezone(SCHEDULER_TZ).date().isoformat()}"
    if not FREE_SOURCE_PILOT_STATES:
        logger.info("free-source-pilot: skipped no states configured")
        _log_free_source_pilot_wrapper_terminal(
            run_time=run_time,
            run_receipt_id=run_receipt_id,
            status="skipped_no_states",
        )
        return
    if not _free_source_pilot_worker_lock.acquire(blocking=False):
        logger.info("free-source-pilot: skipped overlapping run")
        _log_free_source_pilot_wrapper_terminal(
            run_time=run_time,
            run_receipt_id=run_receipt_id,
            status="skipped_overlap",
        )
        return

    script_path = os.path.join(os.path.dirname(__file__), "scripts", "free_short_sale_source_pilot.py")
    cmd = [
        sys.executable,
        script_path,
        "--spreadsheet-id",
        GSHEET_ID,
        "--main-tab",
        LEADS_SHEET_TAB,
        "--pilot-tab",
        FREE_SOURCE_PILOT_TAB,
        "--states",
        *FREE_SOURCE_PILOT_STATES,
        "--results-per-query",
        str(FREE_SOURCE_PILOT_RESULTS_PER_QUERY),
        "--sleep-seconds",
        str(FREE_SOURCE_PILOT_SLEEP_SECONDS),
        "--run-date",
        run_time.astimezone(SCHEDULER_TZ).date().isoformat(),
        "--scheduled-run",
        "--run-receipt-id",
        run_receipt_id,
        "--schedule-slot-id",
        schedule_slot_id,
    ]
    process = None
    try:
        logger.info(
            "free-source-pilot: starting run_time=%s states=%s results_per_query=%s tab=%s",
            run_time.isoformat(),
            ",".join(FREE_SOURCE_PILOT_STATES),
            FREE_SOURCE_PILOT_RESULTS_PER_QUERY,
            FREE_SOURCE_PILOT_TAB,
        )
        process = subprocess.Popen(
            cmd,
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        stdout_thread = threading.Thread(
            target=_log_subprocess_lines,
            args=(process.stdout, logging.INFO, "free-source-pilot: stdout "),
            name="free-source-pilot-stdout",
            daemon=True,
        )
        stderr_thread = threading.Thread(
            target=_log_subprocess_lines,
            args=(process.stderr, logging.WARNING, "free-source-pilot: stderr "),
            name="free-source-pilot-stderr",
            daemon=True,
        )
        stdout_thread.start()
        stderr_thread.start()
        returncode = process.wait(timeout=50 * 60)
        stdout_thread.join(timeout=5)
        stderr_thread.join(timeout=5)
        if returncode:
            logger.error("free-source-pilot: failed returncode=%s", returncode)
            _log_free_source_pilot_wrapper_terminal(
                run_time=run_time,
                run_receipt_id=run_receipt_id,
                status="failed_nonzero",
                returncode=returncode,
            )
            return
        logger.info("free-source-pilot: completed returncode=%s", returncode)
        _log_free_source_pilot_wrapper_terminal(
            run_time=run_time,
            run_receipt_id=run_receipt_id,
            status="process_exited_zero_child_receipt_required",
            returncode=returncode,
        )
        late_audit_slot = _audit_slot_after_late_source_completion(run_time)
        if late_audit_slot is not None:
            _schedule_post_source_audit(late_audit_slot)
    except subprocess.TimeoutExpired as exc:
        cleanup_error = ""
        try:
            if process is not None:
                _terminate_pilot_process_group(process)
        except Exception as cleanup_exc:
            cleanup_error = f"; cleanup_error={type(cleanup_exc).__name__}: {cleanup_exc}"
            logger.exception("free-source-pilot: timeout cleanup failed")
        if "stdout_thread" in locals():
            stdout_thread.join(timeout=5)
        if "stderr_thread" in locals():
            stderr_thread.join(timeout=5)
        logger.error("free-source-pilot: timed out after %.0fs", exc.timeout)
        _log_free_source_pilot_wrapper_terminal(
            run_time=run_time,
            run_receipt_id=run_receipt_id,
            status="failed_timeout",
            error=f"timeout after {exc.timeout:.0f}s{cleanup_error}",
        )
    except Exception as exc:
        logger.exception("free-source-pilot: crashed")
        _log_free_source_pilot_wrapper_terminal(
            run_time=run_time,
            run_receipt_id=run_receipt_id,
            status="failed_spawn_or_wrapper",
            error=str(exc),
        )
    finally:
        _free_source_pilot_worker_lock.release()


def _log_subprocess_lines(pipe: Any, level: int, prefix: str) -> None:
    if pipe is None:
        return
    try:
        for line in iter(pipe.readline, ""):
            cleaned = line.rstrip()
            if cleaned:
                logger.log(level, "%s%s", prefix, cleaned)
    finally:
        try:
            pipe.close()
        except Exception:
            pass


def _process_free_source_pilot_callback(run_time: datetime) -> None:
    threading.Thread(
        target=_run_free_source_pilot,
        args=(run_time,),
        name="free-source-pilot",
        daemon=True,
    ).start()


def _free_source_pilot_post_verifier_audit_due(run_time: datetime) -> bool:
    local_dt = run_time.astimezone(SCHEDULER_TZ)
    return (
        FREE_SOURCE_PILOT_ENABLED
        and local_dt.hour == FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR
        and local_dt.minute == FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE
    )


def _next_free_source_pilot_post_verifier_audit(now: datetime) -> datetime:
    now = now.astimezone(SCHEDULER_TZ)
    candidate = now.replace(
        hour=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR,
        minute=FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE,
        second=0,
        microsecond=0,
    )
    if now <= candidate:
        return candidate
    return candidate + timedelta(days=1)


def _process_free_source_pilot_post_verifier_audit(
    run_time: datetime,
    *,
    completion_event: Optional[threading.Event] = None,
) -> None:
    if not _free_source_pilot_post_verifier_audit_due(run_time):
        if completion_event is not None:
            completion_event.set()
        return
    if completion_event is not None:
        acquired = _free_source_pilot_audit_worker_lock.acquire(timeout=6 * 60)
    else:
        acquired = _free_source_pilot_audit_worker_lock.acquire(blocking=False)
    if not acquired:
        logger.info("free-source-pilot-audit: skipped overlapping run")
        if completion_event is not None:
            completion_event.set()
        return

    def _runner() -> None:
        run_receipt_id = _free_source_pilot_run_receipt_id(run_time, mode="post_verifier_audit")
        schedule_slot_id = f"post_verifier_audit:{run_time.astimezone(SCHEDULER_TZ).date().isoformat()}"
        process = None
        try:
            script_path = os.path.join(os.path.dirname(__file__), "scripts", "free_short_sale_source_pilot.py")
            cmd = [
                sys.executable,
                script_path,
                "--spreadsheet-id",
                GSHEET_ID,
                "--main-tab",
                LEADS_SHEET_TAB,
                "--pilot-tab",
                FREE_SOURCE_PILOT_TAB,
                "--run-date",
                run_time.astimezone(SCHEDULER_TZ).date().isoformat(),
                "--scheduled-run",
                "--audit-links-only",
                "--audit-phase",
                "post_verifier",
                "--run-receipt-id",
                run_receipt_id,
                "--schedule-slot-id",
                schedule_slot_id,
            ]
            process = subprocess.Popen(
                cmd,
                cwd=os.path.dirname(__file__),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            stdout, stderr = process.communicate(timeout=5 * 60)
            for line in stdout.splitlines():
                if line.strip():
                    logger.info("free-source-pilot-audit: stdout %s", line.strip())
            for line in stderr.splitlines():
                if line.strip():
                    logger.warning("free-source-pilot-audit: stderr %s", line.strip())
            if process.returncode:
                logger.error("free-source-pilot-audit: failed returncode=%s", process.returncode)
                _log_free_source_pilot_wrapper_terminal(
                    run_time=run_time,
                    run_receipt_id=run_receipt_id,
                    status="audit_failed_nonzero",
                    returncode=process.returncode,
                )
            else:
                logger.info("free-source-pilot-audit: completed returncode=0")
                _log_free_source_pilot_wrapper_terminal(
                    run_time=run_time,
                    run_receipt_id=run_receipt_id,
                    status="audit_process_exited_zero_child_receipt_required",
                    returncode=0,
                )
        except subprocess.TimeoutExpired:
            cleanup_error = ""
            try:
                if process is not None:
                    _terminate_pilot_process_group(process)
            except Exception as cleanup_exc:
                cleanup_error = f"; cleanup_error={type(cleanup_exc).__name__}: {cleanup_exc}"
                logger.exception("free-source-pilot-audit: timeout cleanup failed")
            logger.error("free-source-pilot-audit: timed out after 300s")
            _log_free_source_pilot_wrapper_terminal(
                run_time=run_time,
                run_receipt_id=run_receipt_id,
                status="audit_failed_timeout",
                error=f"timeout after 300s{cleanup_error}",
            )
        except Exception as exc:
            logger.exception("free-source-pilot-audit: crashed")
            _log_free_source_pilot_wrapper_terminal(
                run_time=run_time,
                run_receipt_id=run_receipt_id,
                status="audit_failed_spawn_or_wrapper",
                error=str(exc),
            )
        finally:
            _free_source_pilot_audit_worker_lock.release()
            if completion_event is not None:
                completion_event.set()

    threading.Thread(target=_runner, name="free-source-pilot-audit", daemon=True).start()


def _ensure_free_source_pilot_audit_scheduler_thread() -> None:
    global _free_source_pilot_audit_scheduler_thread, _free_source_pilot_audit_scheduler_stop
    if not FREE_SOURCE_PILOT_ENABLED:
        logger.info("free-source-pilot-audit: daily scheduler disabled")
        return
    with _free_source_pilot_audit_scheduler_start_lock:
        if (
            _free_source_pilot_audit_scheduler_thread
            and _free_source_pilot_audit_scheduler_thread.is_alive()
        ):
            logger.info("free-source-pilot-audit: daily scheduler already started")
            return
        stop_event = threading.Event()
        _free_source_pilot_audit_scheduler_stop = stop_event

        def _loop() -> None:
            logger.info(
                "free-source-pilot-audit: daily scheduler thread starting run_time=%02d:%02d",
                FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_HOUR,
                FREE_SOURCE_PILOT_POST_VERIFIER_AUDIT_MINUTE,
            )
            while not stop_event.is_set():
                now = datetime.now(tz=SCHEDULER_TZ)
                next_run = _next_free_source_pilot_post_verifier_audit(now)
                sleep_secs = max(0, (next_run - now).total_seconds())
                logger.info(
                    "free-source-pilot-audit: daily scheduler sleeping %.2fs until %s",
                    sleep_secs,
                    next_run.isoformat(),
                )
                if stop_event.wait(timeout=sleep_secs):
                    break
                logger.info(
                    "free-source-pilot-audit: daily scheduler wake run_time=%s",
                    next_run.isoformat(),
                )
                _process_free_source_pilot_post_verifier_audit(next_run)
            logger.info("free-source-pilot-audit: daily scheduler thread stopped")

        _free_source_pilot_audit_scheduler_thread = threading.Thread(
            target=_loop,
            name="free-source-pilot-audit-scheduler",
            daemon=True,
        )
        _free_source_pilot_audit_scheduler_thread.start()


def _ensure_free_source_pilot_scheduler_thread() -> None:
    global _free_source_pilot_scheduler_thread, _free_source_pilot_scheduler_stop
    if not FREE_SOURCE_PILOT_ENABLED:
        logger.info("free-source-pilot: daily scheduler disabled")
        return
    with _free_source_pilot_scheduler_start_lock:
        if _free_source_pilot_scheduler_thread and _free_source_pilot_scheduler_thread.is_alive():
            logger.info("free-source-pilot: daily scheduler already started")
            return
        stop_event = threading.Event()
        _free_source_pilot_scheduler_stop = stop_event

        def _loop() -> None:
            logger.info(
                "free-source-pilot: daily scheduler thread starting states_count=%s all_states=%s run_time=%02d:%02d",
                len(FREE_SOURCE_PILOT_STATES),
                len(FREE_SOURCE_PILOT_STATES) == len(ALL_US_STATES),
                FREE_SOURCE_PILOT_RUN_HOUR,
                FREE_SOURCE_PILOT_RUN_MINUTE,
            )
            while not stop_event.is_set():
                now = datetime.now(tz=SCHEDULER_TZ)
                next_run = _next_free_source_pilot_run(now)
                sleep_secs = max(0, (next_run - now).total_seconds())
                logger.info(
                    "free-source-pilot: daily scheduler sleeping %.2fs until %s",
                    sleep_secs,
                    next_run.isoformat(),
                )
                if stop_event.wait(timeout=sleep_secs):
                    break
                logger.info("free-source-pilot: daily scheduler wake run_time=%s", next_run.isoformat())
                _process_free_source_pilot_callback(next_run)
            logger.info("free-source-pilot: daily scheduler thread stopped")

        _free_source_pilot_scheduler_thread = threading.Thread(
            target=_loop,
            name="free-source-pilot-scheduler",
            daemon=True,
        )
        _free_source_pilot_scheduler_thread.start()


def _process_pilot_verifier_queue_once() -> Dict[str, int]:
    """Drain verifier contract requests inside Render; this path never sends SMS."""
    from pilot_verifier_queue import process_pending
    from scripts.free_short_sale_source_pilot import sheets_client

    stats = process_pending(
        sheets_client(SC_JSON),
        GSHEET_ID,
        limit=PILOT_VERIFIER_QUEUE_BATCH_SIZE,
    )
    logger.info("pilot-verifier-queue: poll stats=%s", json.dumps(stats, sort_keys=True))
    return stats


def _ensure_pilot_verifier_queue_thread() -> None:
    global _pilot_verifier_queue_thread, _pilot_verifier_queue_stop
    if not PILOT_VERIFIER_QUEUE_ENABLED:
        logger.info("pilot-verifier-queue: disabled")
        return
    with _pilot_verifier_queue_start_lock:
        if _pilot_verifier_queue_thread and _pilot_verifier_queue_thread.is_alive():
            logger.info("pilot-verifier-queue: worker already started")
            return
        stop_event = threading.Event()
        _pilot_verifier_queue_stop = stop_event

        def _loop() -> None:
            logger.info(
                "pilot-verifier-queue: worker starting poll_seconds=%d batch_size=%d",
                PILOT_VERIFIER_QUEUE_POLL_SECONDS,
                PILOT_VERIFIER_QUEUE_BATCH_SIZE,
            )
            while not stop_event.is_set():
                try:
                    _process_pilot_verifier_queue_once()
                except Exception:
                    logger.exception("pilot-verifier-queue: poll failed")
                if stop_event.wait(timeout=PILOT_VERIFIER_QUEUE_POLL_SECONDS):
                    break
            logger.info("pilot-verifier-queue: worker stopped")

        _pilot_verifier_queue_thread = threading.Thread(
            target=_loop,
            name="pilot-verifier-queue",
            daemon=True,
        )
        _pilot_verifier_queue_thread.start()


def _start_extra_state_rows(payload: Dict[str, Any]) -> None:
    if not APIFY_STATE_SEARCH_BACKGROUND:
        _enqueue_extra_state_rows(payload)
        return

    if not _state_search_worker_lock.acquire(blocking=False):
        logger.info("state-search: background worker already running; skipped duplicate trigger")
        return

    payload_copy = dict(payload) if isinstance(payload, dict) else {}

    def _runner() -> None:
        try:
            enqueued = _enqueue_extra_state_rows(payload_copy)
            if enqueued and _within_initial_hours(datetime.now(tz=SCHEDULER_TZ)):
                processed = _process_pending_queue()
                logger.info("state-search: background processed count=%d", processed)
        except Exception:
            logger.exception("state-search: background worker failed")
        finally:
            _state_search_worker_lock.release()

    threading.Thread(target=_runner, name="state-search-worker", daemon=True).start()
    logger.info("state-search: background worker started")


def _should_run_immediately() -> bool:
    # Due rows are idempotently recovered by the next scheduled hourly pass.
    # A process start must not create an unscheduled outbound messaging pass.
    run_on_startup = os.getenv("FOLLOWUP_RUN_ON_STARTUP", "false").strip().lower()
    if run_on_startup not in {"0", "false", "no", "off"}:
        return True
    return os.getenv("SCHEDULER_RUN_IMMEDIATELY", "false").lower() == "true"


def _within_initial_hours(slot: datetime) -> bool:
    slot = slot.astimezone(SCHEDULER_TZ)
    return WORK_START <= slot.hour < INITIAL_SMS_END


def _next_initial_window(slot: datetime) -> datetime:
    slot = slot.astimezone(SCHEDULER_TZ)
    if slot.hour < WORK_START:
        return slot.replace(hour=WORK_START, minute=0, second=0, microsecond=0)
    if slot.hour >= INITIAL_SMS_END:
        next_day = slot + timedelta(days=1)
        return next_day.replace(hour=WORK_START, minute=0, second=0, microsecond=0)
    return slot


def _defer_rows(rows: List[Dict[str, Any]]) -> int:
    accepted = 0
    with _deferred_rows_lock:
        for row in rows:
            if not isinstance(row, dict):
                continue
            zpid = str(row.get("zpid", "")).strip()
            if zpid and zpid in _deferred_zpids:
                continue
            if zpid:
                _deferred_zpids.add(zpid)
            _deferred_rows.append(row)
            accepted += 1
    return accepted


def _drain_deferred_rows() -> List[Dict[str, Any]]:
    with _deferred_rows_lock:
        if not _deferred_rows:
            return []
        rows = list(_deferred_rows)
        _deferred_rows.clear()
        _deferred_zpids.clear()
    return rows


def _process_deferred_rows(run_time: datetime) -> None:
    if not _within_initial_hours(run_time):
        next_window = _next_initial_window(run_time)
        logger.info(
            "Deferred initial rows still outside work hours; next window at %s",
            next_window.isoformat(),
        )
        return
    rows = _drain_deferred_rows()
    if not rows:
        logger.info("No deferred initial rows to process")
        return
    logger.info("Processing %d deferred initial rows", len(rows))
    _process_incoming_rows(
        rows,
        source="deferred_scheduler",
        skip_seen_dedupe=False,
        skip_seen_append=False,
        allow_deferred_drain=False,
    )


def _process_pending_rows_callback(run_time: datetime) -> None:
    if not _within_initial_hours(run_time):
        return
    processed = _process_pending_queue()
    if processed:
        logger.info("queue: scheduler processed count=%d", processed)


def _process_initial_sms_queue_callback(run_time: datetime) -> None:
    if not INITIAL_SMS_QUEUE_WORKER_ENABLED:
        return
    if not _within_initial_hours(run_time):
        _alert_stale_initial_sms_queue_items()
        return
    processed = _process_initial_sms_queue()
    if processed:
        logger.info("initial-sms-queue: scheduler processed count=%d", processed)


def _ensure_scheduler_thread(
    hourly_callbacks: Optional[List] = None,
    *,
    initial_callbacks: bool = True,
) -> None:
    global _scheduler_thread, _scheduler_stop, _scheduler_started
    with _scheduler_start_lock:
        if _scheduler_started:
            logger.info("scheduler already started")
            return
        if _scheduler_thread and _scheduler_thread.is_alive():
            _scheduler_started = True
            logger.info("scheduler already started")
            return

        _scheduler_stop = threading.Event()
        run_immediately = _should_run_immediately()
        if run_immediately:
            _startup_followup_catchup_done.clear()
        else:
            _startup_followup_catchup_done.set()

        def _runner() -> None:
            logger.info("Background hourly scheduler thread starting")
            while not _scheduler_stop.is_set():
                try:
                    run_hourly_scheduler(
                        stop_event=_scheduler_stop,
                        hourly_callbacks=hourly_callbacks,
                        run_immediately=run_immediately,
                        initial_callbacks=initial_callbacks,
                        initial_run_complete_event=_startup_followup_catchup_done,
                    )
                    break
                except Exception:
                    logger.exception(
                        "Background scheduler crashed; restarting in 30 seconds"
                    )
                    if _scheduler_stop.wait(30):
                        break
            logger.info("Background hourly scheduler thread stopped")

        _scheduler_thread = threading.Thread(
            target=_runner,
            name="hourly-scheduler",
            daemon=True,
        )
        _scheduler_thread.start()
        _scheduler_started = True


def _ensure_keepalive_thread() -> None:
    """Periodically hit KEEPALIVE_URL so the platform sees traffic and stays warm."""

    global _keepalive_thread, _keepalive_stop
    if not KEEPALIVE_URL:
        return
    if _keepalive_thread and _keepalive_thread.is_alive():
        return

    _keepalive_stop = threading.Event()

    def _runner() -> None:
        logger.info(
            "Keepalive pinger enabled for %s (every %ss)",
            KEEPALIVE_URL,
            KEEPALIVE_PERIOD_SECONDS,
        )
        while not _keepalive_stop.wait(KEEPALIVE_PERIOD_SECONDS):
            try:
                resp = requests.get(
                    KEEPALIVE_URL,
                    timeout=KEEPALIVE_TIMEOUT_SECONDS,
                )
                logger.debug(
                    "Keepalive ping %s -> %s",
                    KEEPALIVE_URL,
                    resp.status_code,
                )
            except Exception:
                logger.warning("Keepalive ping failed", exc_info=True)
        logger.info("Keepalive pinger stopped")

    _keepalive_thread = threading.Thread(
        target=_runner,
        name="keepalive-pinger",
        daemon=True,
    )
    _keepalive_thread.start()


APIFY_TEXT_KEYS = (
    "description",
    "listing_description",
    "listingDescription",
    "homeDescription",
    "marketingDescription",
    "openai_summary",
    "remarks",
    "publicRemarks",
    "brokerRemarks",
    "agentRemarks",
    "listingRemarks",
    "shortSaleDescription",
    "whatsSpecial",
    "whatsSpecialText",
    "specialListingConditions",
    "specialConditions",
    "listingText",
)

APIFY_TEXT_PATHS = (
    ("hdpData", "homeInfo", "description"),
    ("hdpData", "homeInfo", "listingDescription"),
    ("hdpData", "homeInfo", "homeDescription"),
    ("hdpData", "homeInfo", "whatsSpecialText"),
    ("hdpData", "homeInfo", "whatsSpecial"),
    ("property", "description"),
    ("property", "listingDescription"),
    ("property", "homeDescription"),
    ("property", "remarks"),
    ("property", "publicRemarks"),
    ("property", "listingRemarks"),
    ("property", "specialListingConditions"),
    ("property", "resoFacts", "specialListingConditions"),
    ("listing", "description"),
    ("listing", "remarks"),
    ("listing", "publicRemarks"),
    ("listing", "listingRemarks"),
    ("listing", "specialListingConditions"),
    ("home", "description"),
    ("home", "remarks"),
)

APIFY_AGENT_KEYS = (
    "agentName",
    "agent_name",
    "listingAgentName",
    "listing_agent_name",
    "primaryAgentName",
    "agent",
    "listingAgent",
)

APIFY_AGENT_PATHS = (
    ("attributionInfo", "agentName"),
    ("attributionInfo", "listingAgentName"),
    ("contactFormRenderData", "agentName"),
    ("listingAgent", "name"),
    ("listingAgent", "fullName"),
    ("listingAgent", "displayName"),
    ("listing_agent", "name"),
    ("agent", "name"),
    ("agent", "fullName"),
    ("agent", "displayName"),
    ("postingContact", "name"),
    ("listedBy", "name"),
    ("listed_by", "name"),
    ("property", "agentName"),
    ("listing", "agentName"),
    ("listing", "listingAgent", "name"),
)

APIFY_AGENT_LIST_KEYS = (
    "listedBy",
    "listed_by",
    "listingAgents",
    "agents",
    "listing_agents",
)

APIFY_BROKER_KEYS = (
    "brokerName",
    "brokerageName",
    "brokerage",
    "broker",
)

APIFY_BROKER_PATHS = (
    ("broker", "name"),
    ("listingProvider", "name"),
    ("attributionInfo", "brokerName"),
    ("attributionInfo", "brokerageName"),
    ("property", "brokerName"),
    ("property", "brokerageName"),
    ("listing", "brokerName"),
    ("listing", "brokerageName"),
)


APIFY_URL_KEYS = (
    "detailUrl",
    "detailURL",
    "propertyUrl",
    "propertyURL",
    "listingUrl",
    "listingURL",
    "zillowUrl",
    "zillowURL",
    "hdpUrl",
    "hdpURL",
    "url",
    "href",
)

APIFY_URL_PATHS = (
    ("property", "detailUrl"),
    ("property", "propertyUrl"),
    ("property", "url"),
    ("listing", "detailUrl"),
    ("listing", "listingUrl"),
    ("listing", "url"),
    ("home", "detailUrl"),
    ("home", "url"),
    ("hdpData", "homeInfo", "detailUrl"),
)

APIFY_STATUS_KEYS = (
    "homeStatus",
    "status",
    "listingStatus",
    "home_status",
    "propertyStatus",
    "listing_status",
)

APIFY_STATUS_PATHS = (
    ("hdpData", "homeInfo", "homeStatus"),
    ("hdpData", "homeInfo", "listingStatus"),
    ("property", "homeStatus"),
    ("property", "status"),
    ("property", "listingStatus"),
    ("listing", "status"),
    ("listing", "listingStatus"),
    ("home", "homeStatus"),
    ("home", "status"),
)


def _path_value(row: Dict[str, Any], path: Tuple[str, ...]) -> Any:
    current: Any = row
    for key in path:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def _text_fragment(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return re.sub(r"\s+", " ", value).strip()
    if isinstance(value, (int, float)):
        return str(value).strip()
    if isinstance(value, (list, tuple, set)):
        parts = [_text_fragment(item) for item in value]
        return " ".join(part for part in parts if part).strip()
    if isinstance(value, dict):
        for key in ("text", "description", "remarks", "summary", "value", "name"):
            text = _text_fragment(value.get(key))
            if text:
                return text
    return ""


def _first_text(row: Dict[str, Any], keys: Tuple[str, ...], paths: Tuple[Tuple[str, ...], ...] = ()) -> str:
    for key in keys:
        text = _text_fragment(row.get(key))
        if text:
            return text
    for path in paths:
        text = _text_fragment(_path_value(row, path))
        if text:
            return text
    return ""


def extract_description(row: Dict[str, Any]) -> str:
    if not isinstance(row, dict):
        return ""
    return _first_text(row, APIFY_TEXT_KEYS, APIFY_TEXT_PATHS)


def _extract_agent_name(row: Dict[str, Any]) -> str:
    agent_name = _first_text(row, APIFY_AGENT_KEYS, APIFY_AGENT_PATHS)
    if agent_name:
        return agent_name

    for key in APIFY_AGENT_LIST_KEYS:
        value = row.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
        candidates = value if isinstance(value, list) else [value]
        for candidate in candidates:
            if not isinstance(candidate, dict):
                continue
            text = _first_text(
                candidate,
                ("name", "agentName", "fullName", "displayName"),
                (("agent", "name"), ("listingAgent", "name")),
            )
            if text:
                return text
    return ""


def _extract_broker_name(row: Dict[str, Any]) -> str:
    return _first_text(row, APIFY_BROKER_KEYS, APIFY_BROKER_PATHS)


def _address_field(address: Dict[str, Any], keys: Tuple[str, ...]) -> str:
    for key in keys:
        text = _text_fragment(address.get(key))
        if text:
            return text
    return ""


def _parse_full_address_string(value: Any) -> Dict[str, str]:
    return parse_full_address(value)


def _extract_address_fields(row: Dict[str, Any]) -> Dict[str, str]:
    fields = extract_address_fields(row)
    if fields.get("street"):
        fields["address"] = fields["street"]
    return fields


def _extract_listing_url(row: Dict[str, Any]) -> str:
    return _first_text(row, APIFY_URL_KEYS, APIFY_URL_PATHS)


def _extract_listing_status(row: Dict[str, Any]) -> str:
    return _first_text(row, APIFY_STATUS_KEYS, APIFY_STATUS_PATHS)


def _normalize_apify_row(row: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(row, dict):
        return row
    normalized = dict(row)

    zpid_value = row.get("zpid") or row.get("propertyId") or row.get("property_id")
    if not zpid_value:
        for path in (
            ("property", "zpid"),
            ("property", "propertyId"),
            ("listing", "zpid"),
            ("listing", "propertyId"),
            ("home", "zpid"),
            ("hdpData", "homeInfo", "zpid"),
        ):
            zpid_value = _path_value(row, path)
            if zpid_value:
                break
    if zpid_value:
        normalized["zpid"] = str(zpid_value).strip()

    agent_name = _extract_agent_name(row)
    if agent_name:
        normalized["agentName"] = agent_name

    broker_name = _extract_broker_name(row)
    if broker_name:
        normalized.setdefault("brokerName", broker_name)
        normalized.setdefault("brokerageName", broker_name)

    for key, value in _extract_address_fields(row).items():
        if value:
            if key != "address" or not normalized.get(key):
                normalized[key] = value

    detail_url = _extract_listing_url(row)
    if detail_url:
        normalized["detailUrl"] = detail_url
        normalized.setdefault("propertyUrl", detail_url)

    status = _extract_listing_status(row)
    if status:
        normalized.setdefault("homeStatus", status)
        normalized.setdefault("listingStatus", status)

    listing_text = extract_description(row)
    if listing_text:
        normalized.setdefault("listingText", listing_text)
        if not normalized.get("listing_description"):
            normalized["listing_description"] = listing_text
        normalized.setdefault(
            "listingTextHash",
            hashlib.sha256(listing_text.encode("utf-8")).hexdigest(),
        )
    elif not normalized.get("listing_description"):
        normalized["listing_description"] = ""

    return normalized


def _row_has_listing_text(row: Dict[str, Any]) -> bool:
    if not isinstance(row, dict):
        return False
    return bool(extract_description(row))


def _row_has_detail_marker(row: Dict[str, Any]) -> bool:
    if not isinstance(row, dict):
        return False
    if _row_has_listing_text(row):
        return True
    return bool(
        row.get("detailScrapedAt")
        or row.get("detail_scraped_at")
        or row.get("detailScrapeAt")
    )


def _prefer_detail_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    preferred: Dict[str, Dict[str, Any]] = {}
    extras: List[Dict[str, Any]] = []
    for row in rows:
        zpid = str(row.get("zpid", "")).strip() if isinstance(row, dict) else ""
        if not zpid:
            extras.append(row)
            continue
        existing = preferred.get(zpid)
        if not existing:
            preferred[zpid] = row
            continue
        if _row_has_detail_marker(existing):
            continue
        if _row_has_detail_marker(row):
            preferred[zpid] = row
    return list(preferred.values()) + extras


def _row_has_expected_fields(row: Dict[str, Any]) -> bool:
    if not isinstance(row, dict):
        return False
    address = row.get("address") or row.get("street")
    if isinstance(address, str) and address.strip():
        return True
    if isinstance(address, dict):
        for key in ("street", "streetAddress", "streetAddress1", "city", "state", "zip", "zipcode"):
            value = address.get(key)
            if isinstance(value, str) and value.strip():
                return True
    agent_name = row.get("agentName")
    if isinstance(agent_name, str) and agent_name.strip():
        return True
    for container_key in ("listingAgent", "agent"):
        agent = row.get(container_key)
        if isinstance(agent, dict):
            name = agent.get("name")
            if isinstance(name, str) and name.strip():
                return True
    if _row_has_listing_text(row):
        return True
    return False


def _log_apify_schema_health(rows: List[Dict[str, Any]], context: str) -> None:
    if not rows:
        return
    total = len(rows)
    missing_text = sum(1 for row in rows if isinstance(row, dict) and not _row_has_listing_text(row))
    missing_agent = sum(1 for row in rows if isinstance(row, dict) and not _extract_agent_name(row))
    missing_address = sum(
        1
        for row in rows
        if isinstance(row, dict) and not (_format_listing_address(row) or row.get("address") or row.get("street"))
    )
    missing_status = sum(1 for row in rows if isinstance(row, dict) and not _extract_listing_status(row))
    missing_city = sum(1 for row in rows if "city" in missing_address_fields(row))
    missing_state = sum(1 for row in rows if "state" in missing_address_fields(row))
    sample_keys: List[str] = []
    for row in rows:
        if isinstance(row, dict):
            sample_keys = sorted(str(key) for key in row.keys())[:30]
            break
    level = logger.warning if (missing_text or missing_agent or missing_address or missing_city or missing_state) else logger.info
    level(
        "APIFY_SCHEMA_HEALTH context=%s total=%d missing_text=%d missing_agent=%d missing_address=%d missing_status=%d missing_city=%d missing_state=%d sample_keys=%s",
        context,
        total,
        missing_text,
        missing_agent,
        missing_address,
        missing_status,
        missing_city,
        missing_state,
        sample_keys,
    )


def _apify_run_source(run_id: Optional[str]) -> str:
    return "apify"


def _merge_rows_by_zpid(primary: List[Dict[str, Any]], secondary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    merged: List[Dict[str, Any]] = []
    seen: dict[str, int] = {}
    for row in primary + secondary:
        if not isinstance(row, dict):
            merged.append(row)
            continue
        zpid = str(row.get("zpid", "")).strip()
        if zpid:
            existing_index = seen.get(zpid)
            if existing_index is None:
                seen[zpid] = len(merged)
                merged.append(row)
                continue
            existing = merged[existing_index]
            if not _row_has_detail_marker(existing) and _row_has_detail_marker(row):
                merged[existing_index] = row
            continue
        merged.append(row)
    return merged


def _format_listing_address(row: Dict[str, Any]) -> str:
    address = row.get("address") or row.get("street") or row.get("listingAddress")
    if isinstance(address, str):
        return address.strip()
    if isinstance(address, dict):
        parts: List[str] = []
        street = (
            address.get("streetAddress")
            or address.get("streetAddress1")
            or address.get("street")
            or address.get("addressLine1")
        )
        if isinstance(street, str) and street.strip():
            parts.append(street.strip())
        city = address.get("city")
        state = address.get("state")
        zipcode = address.get("zip") or address.get("zipcode") or address.get("zipCode")
        locality = ", ".join(part.strip() for part in [city, state] if isinstance(part, str) and part.strip())
        if locality:
            parts.append(locality)
        if isinstance(zipcode, str) and zipcode.strip():
            parts.append(zipcode.strip())
        return ", ".join(parts)
    return ""


def _street_only_address(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    text = value.strip()
    if not text:
        return ""
    return parse_full_address(text).get("street") or text


def _format_sms_listing_address(row: Dict[str, Any]) -> str:
    street = _street_only_address(row.get("street"))
    if street:
        return street

    address = row.get("address") or row.get("listingAddress")
    if isinstance(address, dict):
        for key in ("streetAddress", "streetAddress1", "street", "addressLine1"):
            street = _street_only_address(address.get(key))
            if street:
                return street
        return ""

    return _street_only_address(address)


def _extract_hard_skip_zpids(payload: Dict[str, Any]) -> set[str]:
    candidates: List[Any] = []
    for key in ("hard_skip", "hardSkip", "hard_skip_zpids", "hardSkipZpids"):
        value = payload.get(key)
        if isinstance(value, list):
            candidates.extend(value)
        elif isinstance(value, str):
            candidates.append(value)
    return {str(val).strip() for val in candidates if str(val).strip()}


def _select_unseen_rows(
    received_rows: List[Dict[str, Any]],
    seen_set: set[str],
    hard_skip: set[str],
    *,
    max_rows: Optional[int] = None,
) -> Dict[str, Any]:
    selected_rows: List[Dict[str, Any]] = []
    selected_zpids: List[str] = []
    selected_addresses: List[str] = []
    hard_skipped = 0
    already_seen = 0
    invalid_rows = 0
    selected_zpid_set: set[str] = set()

    for row in received_rows:
        if not isinstance(row, dict):
            invalid_rows += 1
            continue
        zpid = str(row.get("zpid", "")).strip()
        if zpid and zpid in hard_skip:
            hard_skipped += 1
            continue
        if zpid and zpid in seen_set:
            already_seen += 1
            continue
        if zpid and zpid in selected_zpid_set:
            continue
        if max_rows is not None and len(selected_rows) >= max_rows:
            continue

        selected_rows.append(row)
        if zpid:
            selected_zpid_set.add(zpid)
            selected_zpids.append(zpid)
        selected_addresses.append(_format_listing_address(row))

    return {
        "rows": selected_rows,
        "received": len(received_rows),
        "hard_skipped": hard_skipped,
        "already_seen": already_seen,
        "invalid_rows": invalid_rows,
        "selected": len(selected_rows),
        "selected_zpids": selected_zpids,
        "selected_addresses": [addr for addr in selected_addresses if addr],
    }


_ZPID_IN_URL_RE = re.compile(r"/(\d+)_zpid", re.IGNORECASE)


def _extra_state_listing_url(row: Dict[str, Any]) -> str:
    return _extract_listing_url(row)


def _normalize_extra_state_row(row: Dict[str, Any], source: str) -> tuple[Optional[Dict[str, Any]], Optional[str]]:
    if not isinstance(row, dict):
        return None, "invalid_type"
    if row.get("error"):
        return None, "error_field"

    candidate = dict(row)
    candidate["search_source"] = source

    detail_url = _extra_state_listing_url(candidate)
    if detail_url:
        candidate["detailUrl"] = detail_url
        candidate.setdefault("propertyUrl", detail_url)

    zpid_val = candidate.get("zpid")
    if not zpid_val:
        for path in (("property", "zpid"), ("listing", "zpid"), ("home", "zpid")):
            current: Any = candidate
            for key in path:
                if not isinstance(current, dict):
                    current = None
                    break
                current = current.get(key)
            if current:
                zpid_val = current
                break
    if not zpid_val and detail_url:
        match = _ZPID_IN_URL_RE.search(detail_url)
        if match:
            zpid_val = match.group(1)
    if zpid_val:
        candidate["zpid"] = str(zpid_val).strip()

    listing_text = extract_description(candidate)
    if listing_text:
        candidate.setdefault("listingText", listing_text)
        candidate.setdefault("description", listing_text)
        candidate["listing_description"] = listing_text

    normalized = _normalize_apify_row(candidate)
    has_zpid = bool(str(normalized.get("zpid", "")).strip())
    has_url = bool(_extra_state_listing_url(normalized))
    if not has_zpid and not has_url:
        return None, "missing_zpid_and_url"

    if not _row_has_expected_fields(normalized) and not (has_zpid and has_url):
        return None, "not_valid_candidate"

    return normalized, None


def _select_payload_listings(payload: Dict[str, Any]) -> Dict[str, Any]:
    received_rows = payload.get("listings")
    if not isinstance(received_rows, list):
        return {"rows": [], "received": 0, "hard_skipped": 0, "already_seen": 0, "invalid_rows": 0, "selected": 0}
    normalized_rows = [
        _normalize_apify_row(row) if isinstance(row, dict) else row
        for row in received_rows
    ]
    seen_set = load_seen_zpids()
    hard_skip = _extract_hard_skip_zpids(payload)
    return _select_unseen_rows(normalized_rows, seen_set, hard_skip, max_rows=5)


def _prepare_extra_state_rows(
    raw_rows: List[Dict[str, Any]],
    source: str,
    *,
    log_prefix: str = "state-search",
) -> Dict[str, Any]:
    fetched = len(raw_rows)
    kept: List[Dict[str, Any]] = []
    dropped_error = 0
    dropped_missing_id_url = 0
    dropped_invalid = 0

    for row in raw_rows:
        normalized, drop_reason = _normalize_extra_state_row(row, source)
        if normalized:
            kept.append(normalized)
            continue
        if drop_reason == "error_field":
            dropped_error += 1
        elif drop_reason == "missing_zpid_and_url":
            dropped_missing_id_url += 1
        else:
            dropped_invalid += 1

    logger.info(
        "%s: source=%s fetched=%d dropped_error=%d dropped_missing_id_url=%d dropped_invalid=%d normalized_kept=%d",
        log_prefix,
        source,
        fetched,
        dropped_error,
        dropped_missing_id_url,
        dropped_invalid,
        len(kept),
    )
    return {
        "rows": kept,
        "fetched": fetched,
        "dropped_error": dropped_error,
        "dropped_missing_id_url": dropped_missing_id_url,
        "dropped_invalid": dropped_invalid,
    }



def _process_incoming_rows(
    rows: List[Dict[str, Any]],
    *,
    source: str = "",
    skip_seen_dedupe: bool = False,
    skip_seen_append: bool = False,
    allow_deferred_drain: bool = True,
    skip_enqueue: bool = False,
    require_listing_text_before_seen: bool = False,
) -> Dict[str, Any]:
    normalized_rows = [_normalize_apify_row(row) if isinstance(row, dict) else row for row in rows]
    normalized_rows = _prefer_detail_rows(normalized_rows)
    _log_apify_schema_health(
        [row for row in normalized_rows if isinstance(row, dict)],
        source or "incoming",
    )
    if skip_seen_dedupe:
        fresh_rows = normalized_rows
    else:
        fresh_rows = dedupe_rows_by_zpid(normalized_rows, logger, append_seen=False)
    if not fresh_rows:
        logger.info("apify-hook: no fresh rows to process (all zpids already seen)")
        return {"status": "no new rows"}

    db_filtered: List[Dict[str, Any]] = []
    for r in fresh_rows:
        zpid = r.get("zpid")
        if zpid in EXPORTED_ZPIDS:
            continue
        db_filtered.append(r)

    if not db_filtered:
        logger.info("apify-hook: no fresh rows to process (all zpids already seen)")
        return {"status": "no new rows"}

    rows_missing_text: List[Dict[str, Any]] = []
    for row in db_filtered:
        if not _row_has_listing_text(row):
            rows_missing_text.append(row)
            logger.warning(
                "apify-hook: listing text missing for zpid=%s keys=%s",
                row.get("zpid"),
                list(row.keys()),
            )
    if rows_missing_text:
        if require_listing_text_before_seen:
            held_zpids = [
                str(row.get("zpid", "")).strip()
                for row in rows_missing_text
                if str(row.get("zpid", "")).strip()
            ]
            held_ids = set(held_zpids)
            db_filtered = [
                row
                for row in db_filtered
                if str(row.get("zpid", "")).strip() not in held_ids and _row_has_listing_text(row)
            ]
            logger.warning(
                "apify-hook: holding %d rows missing listing text; not enqueued and not marked seen zpids=%s",
                len(rows_missing_text),
                held_zpids,
            )
            if not db_filtered:
                return {
                    "status": "held_missing_listing_text",
                    "rows": 0,
                    "held_missing_text": len(rows_missing_text),
                }
        else:
            logger.warning(
                "apify-hook: %d rows missing listing text; continuing to allow RapidAPI enrichment",
                len(rows_missing_text),
            )

    if APIFY_MAX_ITEMS:
        original_count = len(db_filtered)
        db_filtered = _select_recent_rows(db_filtered, APIFY_MAX_ITEMS)
        logger.info(
            "apify-hook: selecting up to %d unseen listings (from %d)",
            len(db_filtered),
            original_count,
        )
        if not db_filtered:
            logger.info("apify-hook: no unseen rows to process after filter")
            return {"status": "no new rows"}

    if not skip_enqueue:
        try:
            _enqueue_pending_rows(db_filtered, source=source)
        except Exception as exc:
            raise QueuePersistenceError("pending queue write failed") from exc

    now = datetime.now(tz=SCHEDULER_TZ)
    if allow_deferred_drain and _within_initial_hours(now):
        deferred_rows = _drain_deferred_rows()
        if deferred_rows:
            logger.info(
                "Draining %d deferred initial rows on webhook",
                len(deferred_rows),
            )
            _process_incoming_rows(
                deferred_rows,
                source="deferred_drain",
                skip_seen_dedupe=False,
                skip_seen_append=False,
                allow_deferred_drain=False,
                skip_enqueue=False,
                require_listing_text_before_seen=False,
            )
    if not _within_initial_hours(now):
        deferred = _defer_rows(db_filtered)
        next_window = _next_initial_window(now)
        logger.info(
            "Initial processing outside work hours; deferred=%d next_window=%s now=%s",
            deferred,
            next_window.isoformat(),
            now.isoformat(),
        )
        return {"status": "deferred", "rows": deferred}

    if not skip_seen_append:
        append_seen_zpids(
            [
                str(row.get("zpid")).strip()
                for row in db_filtered
                if str(row.get("zpid", "")).strip()
            ]
        )

    logger.debug("Sample fields on first fresh row: %s", list(db_filtered[0].keys())[:15])
    processed = _process_pending_queue()
    return {"status": "processed", "rows": len(db_filtered), "processed": processed}


def _get_apify_run_status(run_id: str) -> Optional[str]:
    if not APIFY_TOKEN:
        return None
    url = f"https://api.apify.com/v2/actor-runs/{run_id}"
    try:
        resp = requests.get(url, params={"token": APIFY_TOKEN}, timeout=15)
        resp.raise_for_status()
        data = resp.json()
    except requests.RequestException:
        logger.debug("Failed to fetch Apify run status for %s", run_id, exc_info=True)
        return None
    except ValueError:
        return None
    status = data.get("data", {}).get("status")
    return status


def _job_message(job: Dict[str, Any]) -> str:
    raw_message = str(job.get("message") or "").strip()
    if raw_message:
        return raw_message
    first = str(job.get("first") or "").strip()
    address = _street_only_address(job.get("street")) or _street_only_address(job.get("address"))
    if first or address:
        return SMS_TEMPLATE.format(first=first, address=address).strip()
    return ""


@app.on_event("startup")
async def _start_scheduler() -> None:
    if RENDER_APIFY_TRIGGER_DISABLED:
        logger.info("RENDER_APIFY_TRIGGER_DISABLED=true")
        logger.info(
            "Apify trigger disabled; new listings will not be fetched unless another source provides them."
        )
    else:
        logger.info("RENDER_APIFY_TRIGGER_DISABLED=false")
        logger.info("Apify trigger enabled; new listings will be fetched via Apify.")
    _ensure_pilot_verifier_queue_thread()
    if DISABLE_APIFY_SCHEDULER:
        logger.info("DISABLE_APIFY_SCHEDULER enabled; skipping scheduler thread")
        return
    hourly_callbacks = [
        _process_deferred_rows,
        _process_pending_rows_callback,
        _process_initial_sms_queue_callback,
        _process_apify_coverage_backstop_callback,
    ]
    logger.info(
        "scheduler: registered hourly callbacks=%s",
        ",".join(getattr(callback, "__name__", str(callback)) for callback in hourly_callbacks),
    )
    _ensure_scheduler_thread(
        hourly_callbacks=hourly_callbacks,
        initial_callbacks=False,
    )
    _ensure_free_source_pilot_scheduler_thread()
    _ensure_free_source_pilot_audit_scheduler_thread()
    _start_free_source_pilot_startup_catchup()
    _start_free_source_pilot_audit_startup_catchup()
    _ensure_keepalive_thread()


@app.on_event("shutdown")
async def _stop_scheduler() -> None:
    global _scheduler_thread, _scheduler_stop, _scheduler_started
    if _scheduler_stop:
        _scheduler_stop.set()
    _startup_followup_catchup_done.set()
    if _scheduler_thread and _scheduler_thread.is_alive():
        _scheduler_thread.join(timeout=10)
    with _scheduler_start_lock:
        _scheduler_started = False
        _scheduler_thread = None
        _scheduler_stop = None
    global _free_source_pilot_scheduler_thread, _free_source_pilot_scheduler_stop
    if _free_source_pilot_scheduler_stop:
        _free_source_pilot_scheduler_stop.set()
    if _free_source_pilot_scheduler_thread and _free_source_pilot_scheduler_thread.is_alive():
        _free_source_pilot_scheduler_thread.join(timeout=5)
    with _free_source_pilot_scheduler_start_lock:
        _free_source_pilot_scheduler_thread = None
        _free_source_pilot_scheduler_stop = None
    global _free_source_pilot_audit_scheduler_thread, _free_source_pilot_audit_scheduler_stop
    if _free_source_pilot_audit_scheduler_stop:
        _free_source_pilot_audit_scheduler_stop.set()
    if (
        _free_source_pilot_audit_scheduler_thread
        and _free_source_pilot_audit_scheduler_thread.is_alive()
    ):
        _free_source_pilot_audit_scheduler_thread.join(timeout=5)
    with _free_source_pilot_audit_scheduler_start_lock:
        _free_source_pilot_audit_scheduler_thread = None
        _free_source_pilot_audit_scheduler_stop = None
    global _pilot_verifier_queue_thread, _pilot_verifier_queue_stop
    if _pilot_verifier_queue_stop:
        _pilot_verifier_queue_stop.set()
    if _pilot_verifier_queue_thread and _pilot_verifier_queue_thread.is_alive():
        _pilot_verifier_queue_thread.join(timeout=5)
    with _pilot_verifier_queue_start_lock:
        _pilot_verifier_queue_thread = None
        _pilot_verifier_queue_stop = None
    global _keepalive_thread, _keepalive_stop
    if _keepalive_stop:
        _keepalive_stop.set()
    if _keepalive_thread and _keepalive_thread.is_alive():
        _keepalive_thread.join(timeout=5)

# ──────────────────────────────────────────────────────────────────────
# Google Sheets helpers
# ──────────────────────────────────────────────────────────────────────
creds         = Credentials.from_service_account_info(SC_JSON, scopes=SCOPES)
gclient       = gspread.authorize(creds)
_GSHEET_RETRY_STATUS = {429, 500, 503}


def _should_retry_gspread_error(exc: Exception) -> bool:
    if isinstance(exc, gspread.exceptions.APIError):
        status = getattr(exc.response, "status_code", None)
        return status in _GSHEET_RETRY_STATUS
    return False


def _retry_gspread_call(label: str, func):
    delay = 1.0
    for attempt in range(1, 4):
        try:
            return func()
        except Exception as exc:
            if attempt >= 3 or not _should_retry_gspread_error(exc):
                raise
            logger.warning(
                "Google Sheets %s failed (%s); retrying in %.1fs (attempt %s/3)",
                label,
                exc,
                delay,
                attempt,
            )
            time.sleep(delay)
            delay *= 2


class _InitialSMSPreflightReadQuota(HTTPException):
    """A known read-only quota failure before any initial-SMS mutation."""


def _initial_sms_preflight_read(label: str, read):
    try:
        return read()
    except gspread.exceptions.APIError as exc:
        if getattr(exc.response, "status_code", None) != 429:
            raise
        raise _InitialSMSPreflightReadQuota(
            status_code=429, detail=f"initial_preflight_sheets_read_quota:{label}",
        ) from exc


def get_replies_ws():
    """Ensure a 'Replies' sheet exists and return the worksheet handle."""
    try:
        workbook = _retry_gspread_call(
            "open workbook",
            lambda: gclient.open_by_key(GSHEET_ID),
        )
        return _retry_gspread_call(
            "open Replies worksheet",
            lambda: workbook.worksheet("Replies"),
        )
    except gspread.WorksheetNotFound:
        workbook = _retry_gspread_call(
            "open workbook",
            lambda: gclient.open_by_key(GSHEET_ID),
        )
        ws = _retry_gspread_call(
            "create Replies worksheet",
            lambda: workbook.add_worksheet(title="Replies", rows="1000", cols="3"),
        )
        ws.append_row(["phone", "time_received", "message"])
        return ws

REPLIES_WS = get_replies_ws()

QUEUE_HEADERS = [
    "zpid",
    "address",
    "source",
    "created_at",
    "status",
    "claimed_at",
    "processed_at",
    "result",
    "error",
    "listing_json",
]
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
GOOGLE_SHEETS_MAX_CELL_CHARS = 50_000
QUEUE_CELL_SAFE_LIMIT = GOOGLE_SHEETS_MAX_CELL_CHARS - 100
QUEUE_REQUIRED_PAYLOAD_KEYS = ("zpid", "source")
QUEUE_OPTIONAL_PAYLOAD_TRIM_ORDER = (
    "listing_description",
    "description",
    "listingText",
    "address",
    "street",
    "agentName",
    "url",
    "propertyUrl",
    "detailUrl",
)
FINAL_QUEUE_STATUSES = {
    "completed_short_sale",
    "completed_non_short_sale",
    "skipped_seen",
}


class QueuePersistenceError(Exception):
    """The webhook cannot acknowledge rows that were not durably queued."""
TERMINAL_QUEUE_RESULTS = {
    "skipped_auction_com",
    "skipped_already_contacted_agent",
    "skipped_agent_team",
    "skipped_stale_listing",
    "skipped_undisclosed_address",
}


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso_timestamp(value: str) -> Optional[datetime]:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _queue_row_values(record: Dict[str, Any]) -> List[str]:
    values: List[str] = []
    for col in QUEUE_HEADERS:
        raw_value = sanitize_external_links_for_sheet(record.get(col, "") or "")
        if len(raw_value) > QUEUE_CELL_SAFE_LIMIT:
            trimmed = raw_value[:QUEUE_CELL_SAFE_LIMIT]
            logger.warning(
                "queue: truncated column=%s chars=%d->%d",
                col,
                len(raw_value),
                len(trimmed),
            )
            values.append(trimmed)
            continue
        values.append(raw_value)
    return values


def _extract_special_listing_conditions(row: Dict[str, Any]) -> str:
    if not isinstance(row, dict):
        return ""
    paths = (
        ("specialListingConditions",),
        ("specialConditions",),
        ("resoFacts", "specialListingConditions"),
        ("resoFacts", "specialConditions"),
        ("property", "specialListingConditions"),
        ("property", "resoFacts", "specialListingConditions"),
        ("listing", "specialListingConditions"),
    )
    parts: List[str] = []
    for path in paths:
        current: Any = row
        for key in path:
            if not isinstance(current, dict):
                current = None
                break
            current = current.get(key)
        if isinstance(current, str) and current.strip():
            parts.append(current.strip())
        elif isinstance(current, list):
            parts.extend(str(item).strip() for item in current if str(item).strip())
    seen: set[str] = set()
    deduped: List[str] = []
    for part in parts:
        normalized = re.sub(r"\s+", " ", part).strip()
        if normalized and normalized not in seen:
            seen.add(normalized)
            deduped.append(normalized)
    return "; ".join(deduped)


def _compact_queue_resume_payload(row: Dict[str, Any], source: str) -> Dict[str, Any]:
    row = _normalize_apify_row(row)
    zpid = str(row.get("zpid", "")).strip()
    listing_text = extract_description(row)
    special_conditions = _extract_special_listing_conditions(row)
    if special_conditions and special_conditions not in listing_text:
        listing_text = " ".join(part for part in (listing_text, special_conditions) if part)
    sms_address = _format_sms_listing_address(row)
    full_address = _format_listing_address(row)
    attribution = row.get("attributionInfo") if isinstance(row.get("attributionInfo"), dict) else {}
    broker_name = (
        row.get("brokerName")
        or row.get("brokerageName")
        or row.get("brokerage")
        or attribution.get("brokerName")
        or attribution.get("brokerageName")
        or ""
    )
    detail_url = (
        str(_extra_state_listing_url(row) or "").strip()
        or str(row.get("detailUrl") or row.get("detailURL") or "").strip()
        or str(row.get("propertyUrl") or row.get("propertyURL") or "").strip()
    )
    payload: Dict[str, Any] = {
        "zpid": zpid,
        "address": sms_address or full_address,
        "street": sms_address,
        "city": str(row.get("city") or "").strip(),
        "state": str(row.get("state") or "").strip(),
        "zip": str(row.get("zip") or row.get("zipcode") or "").strip(),
        "source": source,
        "search_source": str(row.get("search_source") or source or "").strip(),
        "agentName": str(row.get("agentName") or "").strip(),
        "brokerName": str(broker_name or "").strip(),
        "brokerageName": str(broker_name or "").strip(),
        "sourceReference": safe_source_reference(detail_url),
        "homeStatus": str(
            row.get("homeStatus")
            or row.get("status")
            or row.get("listingStatus")
            or row.get("home_status")
            or ""
        ).strip(),
        "detailScrapedAt": str(
            row.get("detailScrapedAt")
            or row.get("detail_scraped_at")
            or row.get("detailScrapeAt")
            or ""
        ).strip(),
        "specialListingConditions": special_conditions,
        "listing_description": listing_text,
        "description": listing_text,
        "listingText": listing_text,
    }
    if full_address and full_address != payload.get("address"):
        payload["full_address"] = full_address
    return {k: v for k, v in payload.items() if str(v or "").strip()}


def _serialize_queue_payload(payload: Dict[str, Any], zpid: str) -> str:
    compact_payload = sanitize_payload_for_sheet_json(dict(payload))
    serialized = json.dumps(compact_payload, separators=(",", ":"), ensure_ascii=False)
    if len(serialized) <= QUEUE_CELL_SAFE_LIMIT:
        return serialized

    for key in QUEUE_OPTIONAL_PAYLOAD_TRIM_ORDER:
        value = compact_payload.get(key)
        if not isinstance(value, str) or not value:
            continue
        new_value = value[:4_000].rstrip()
        if len(new_value) < len(value):
            compact_payload[key] = new_value
            logger.warning(
                "queue: truncated payload field zpid=%s field=%s chars=%d->%d",
                zpid,
                key,
                len(value),
                len(new_value),
            )
        serialized = json.dumps(compact_payload, separators=(",", ":"), ensure_ascii=False)
        if len(serialized) <= QUEUE_CELL_SAFE_LIMIT:
            return serialized

    for key in QUEUE_OPTIONAL_PAYLOAD_TRIM_ORDER:
        if key in compact_payload:
            compact_payload.pop(key, None)
            logger.warning("queue: dropped payload field zpid=%s field=%s to fit sheet cell", zpid, key)
            serialized = json.dumps(compact_payload, separators=(",", ":"), ensure_ascii=False)
            if len(serialized) <= QUEUE_CELL_SAFE_LIMIT:
                return serialized

    minimal_payload: Dict[str, str] = {}
    for key in QUEUE_REQUIRED_PAYLOAD_KEYS:
        value = str(compact_payload.get(key, "") or "").strip()
        if not value:
            continue
        if len(value) > 1_000:
            clipped = value[:1_000]
            logger.warning(
                "queue: truncated required payload field zpid=%s field=%s chars=%d->%d",
                zpid,
                key,
                len(value),
                len(clipped),
            )
            value = clipped
        minimal_payload[key] = value
    return json.dumps(minimal_payload, separators=(",", ":"), ensure_ascii=False)


def _pending_queue_state_skip_zpids() -> set[str]:
    skip_statuses = FINAL_QUEUE_STATUSES | {"pending", "in_progress", "address_pending", "address_review", "review_required"}
    with _queue_lock:
        records = _load_pending_queue_records(PENDING_QUEUE_WS)
    skip: set[str] = set()
    for rec in records:
        zpid = str(rec.get("zpid", "")).strip()
        status = str(rec.get("status", "")).strip()
        if zpid and status in skip_statuses:
            skip.add(zpid)
    return skip


def get_pending_queue_ws():
    try:
        workbook = _retry_gspread_call("open workbook", lambda: gclient.open_by_key(GSHEET_ID))
        ws = _retry_gspread_call(
            "open pending queue worksheet",
            lambda: workbook.worksheet(PENDING_QUEUE_TAB),
        )
    except gspread.WorksheetNotFound:
        workbook = _retry_gspread_call("open workbook", lambda: gclient.open_by_key(GSHEET_ID))
        ws = _retry_gspread_call(
            "create pending queue worksheet",
            lambda: workbook.add_worksheet(title=PENDING_QUEUE_TAB, rows="2000", cols=str(len(QUEUE_HEADERS))),
        )
        _retry_gspread_call("seed pending queue header", lambda: ws.append_row(QUEUE_HEADERS))
        return ws

    values = _retry_gspread_call("read pending queue header", lambda: ws.row_values(1))
    if values[: len(QUEUE_HEADERS)] != QUEUE_HEADERS:
        end_col = chr(ord("A") + len(QUEUE_HEADERS) - 1)
        _retry_gspread_call(
            "repair pending queue header",
            lambda: ws.update(f"A1:{end_col}1", [QUEUE_HEADERS], value_input_option="RAW"),
        )
    return ws


PENDING_QUEUE_WS = get_pending_queue_ws()


def _load_pending_queue_records(ws) -> List[Dict[str, Any]]:
    values = _retry_gspread_call("read pending queue rows", ws.get_all_values)
    if not values:
        return []
    header = list(values[0])
    if len(header) < len(QUEUE_HEADERS):
        header += QUEUE_HEADERS[len(header):]
    records: List[Dict[str, Any]] = []
    for row_num, row_vals in enumerate(values[1:], start=2):
        row = list(row_vals)
        if len(row) < len(header):
            row += [""] * (len(header) - len(row))
        record = {header[idx]: row[idx] for idx in range(len(header))}
        record["_row_num"] = row_num
        records.append(record)
    return records


def _update_pending_queue_row(ws, row_num: int, record: Dict[str, Any]) -> None:
    end_col = chr(ord("A") + len(QUEUE_HEADERS) - 1)
    values = _queue_row_values(record)
    _retry_gspread_call(
        "update pending queue row",
        lambda: ws.update(f"A{row_num}:{end_col}{row_num}", [values], value_input_option="RAW"),
    )


def _enqueue_pending_rows(rows: List[Dict[str, Any]], source: str) -> int:
    now_iso = _utcnow_iso()
    enqueued = 0
    enqueued_zpids: List[str] = []
    with _queue_lock:
        ws = PENDING_QUEUE_WS
        records = _load_pending_queue_records(ws)
        by_zpid: Dict[str, Dict[str, Any]] = {}
        for rec in records:
            zpid = str(rec.get("zpid", "")).strip()
            if zpid:
                current_status = str(rec.get("status", "")).strip()
                existing = by_zpid.get(zpid)
                if not existing:
                    by_zpid[zpid] = rec
                    continue
                existing_status = str(existing.get("status", "")).strip()
                if existing_status in FINAL_QUEUE_STATUSES:
                    continue
                if current_status in FINAL_QUEUE_STATUSES:
                    by_zpid[zpid] = rec
                    continue
                if current_status in {"pending", "in_progress"} and existing_status == "failed":
                    by_zpid[zpid] = rec

        for row in rows:
            zpid = str(row.get("zpid", "")).strip()
            if not zpid:
                continue
            existing = by_zpid.get(zpid)
            if existing:
                status = str(existing.get("status", "")).strip()
                if status in FINAL_QUEUE_STATUSES:
                    logger.info("queue: skipped duplicate completed zpid=%s", zpid)
                    continue
                if status == "failed" and existing.get("_row_num"):
                    address = _format_sms_listing_address(row) or _format_listing_address(row)
                    source_value = str(row.get("source") or source or "").strip()
                    existing.update(
                        {
                            "address": address,
                            "source": source_value,
                            "created_at": now_iso,
                            "status": "pending",
                            "claimed_at": "",
                            "processed_at": "",
                            "result": "",
                            "error": "",
                            "listing_json": _serialize_queue_payload(
                                _compact_queue_resume_payload(row, source_value),
                                zpid,
                            ),
                        }
                    )
                    _update_pending_queue_row(ws, int(existing["_row_num"]), existing)
                    enqueued += 1
                    enqueued_zpids.append(zpid)
                    by_zpid[zpid] = existing
                    continue
                continue

            address = _format_sms_listing_address(row) or _format_listing_address(row)
            source_value = str(row.get("source") or source or "").strip()
            payload_dict = _compact_queue_resume_payload(row, source_value)
            payload = _serialize_queue_payload(payload_dict, zpid)
            append_vals = _queue_row_values(
                {
                    "zpid": zpid,
                    "address": address,
                    "source": source_value,
                    "created_at": now_iso,
                    "status": "pending",
                    "claimed_at": "",
                    "processed_at": "",
                    "result": "",
                    "error": "",
                    "listing_json": payload,
                }
            )
            _retry_gspread_call("append pending queue row", lambda vals=append_vals: ws.append_row(vals))
            enqueued += 1
            enqueued_zpids.append(zpid)
            by_zpid[zpid] = {"zpid": zpid, "status": "pending"}

    logger.info("queue: enqueued count=%d zpids=%s source=%s", enqueued, enqueued_zpids, source)
    return enqueued


def _requeue_stale_in_progress_items(*, startup: bool = False) -> int:
    stale_cutoff = datetime.now(timezone.utc) - timedelta(minutes=max(PENDING_QUEUE_STALE_MINUTES, 1))
    requeued = 0
    with _queue_lock:
        ws = PENDING_QUEUE_WS
        records = _load_pending_queue_records(ws)
        for rec in records:
            status = str(rec.get("status", "")).strip()
            if status != "in_progress":
                continue
            claimed_at = _parse_iso_timestamp(str(rec.get("claimed_at", "")))
            if not claimed_at or claimed_at > stale_cutoff:
                continue
            # A crashed worker may have sent outreach before it could acknowledge
            # completion. Never replay such a claim without checking its effects.
            rec["status"] = "review_required"
            rec["error"] = "stale_claim_requires_reconciliation"
            _update_pending_queue_row(ws, int(rec["_row_num"]), rec)
            requeued += 1
            logger.warning("queue: stale claim requires review zpid=%s", str(rec.get("zpid", "")).strip())
    if startup and requeued == 0:
        logger.info("queue: startup recovery found no stale in_progress items")
    return requeued


def _claim_next_pending_item() -> Optional[Dict[str, Any]]:
    with _queue_lock:
        ws = PENDING_QUEUE_WS
        records = _load_pending_queue_records(ws)
        for rec in sorted(records, key=lambda rec: rec.get("status") != "pending"):
            status = str(rec.get("status", "")).strip()
            if status == "address_pending":
                last_attempt = _parse_iso_timestamp(str(rec.get("processed_at", "")))
                if last_attempt and datetime.now(timezone.utc) - last_attempt < timedelta(hours=24):
                    continue
            elif status != "pending":
                continue
            zpid = str(rec.get("zpid", "")).strip()
            if not zpid:
                continue
            rec["status"] = "in_progress"
            rec["claimed_at"] = _utcnow_iso()
            rec["error"] = ""
            _update_pending_queue_row(ws, int(rec["_row_num"]), rec)
            logger.info("queue: claimed zpid=%s", zpid)
            return rec
    return None


def _complete_queue_item(item: Dict[str, Any], status: str, result: str = "", error: str = "") -> None:
    row_num = int(item["_row_num"])
    item["status"] = status
    item["processed_at"] = _utcnow_iso()
    item["result"] = result
    item["error"] = error
    with _queue_lock:
        _update_pending_queue_row(PENDING_QUEUE_WS, row_num, item)
    logger.info("queue: completed zpid=%s result=%s", str(item.get("zpid", "")).strip(), status)


def _process_claimed_queue_item(item: Dict[str, Any]) -> None:
    zpid = str(item.get("zpid", "")).strip()
    listing_payload = str(item.get("listing_json", "")).strip()
    try:
        if listing_payload:
            row = json.loads(listing_payload)
            if not isinstance(row, dict):
                row = {}
        else:
            row = {}
    except ValueError:
        row = {}

    if not row:
        row = {
            "zpid": zpid,
            "address": item.get("address", ""),
            "source": item.get("source", ""),
        }
    if zpid and "zpid" not in row:
        row["zpid"] = zpid
    row = _normalize_apify_row(row)

    if not _row_has_listing_text(row):
        logger.warning(
            "queue: missing listing text zpid=%s source=%s; marking failed for retry",
            zpid,
            item.get("source", ""),
        )
        _complete_queue_item(item, "failed", error="missing_listing_text")
        return

    try:
        outcomes = process_rows([row], skip_dedupe=True, return_outcomes=True) or {}
        result_status = outcomes.get(zpid)
        if result_status == "address_pending":
            attempts = int(row.get("_address_lookup_attempts") or 0)
            if attempts < 3:
                attempts += 1
                repaired = _enrich_rows_with_zillow_page([row], source="address-retry", repair_address=True)
                row = _normalize_apify_row(repaired[0])
                row["_address_lookup_attempts"] = attempts
                item["listing_json"] = _serialize_queue_payload(row, zpid)
                if not missing_address_fields(row):
                    outcomes = process_rows([row], skip_dedupe=True, return_outcomes=True) or {}
                    result_status = outcomes.get(zpid)
            if result_status == "address_pending":
                status = "address_review" if attempts >= 3 else "address_pending"
                logger.warning("LISTING_ADDRESS_RETRY zpid=%s attempts=%s status=%s missing=%s", zpid, attempts, status, missing_address_fields(row))
                _complete_queue_item(item, status, error="missing_listing_address:" + ",".join(missing_address_fields(row)))
                return
        if result_status in {"completed_short_sale", "completed_non_short_sale"} and zpid:
            EXPORTED_ZPIDS.add(zpid)
        if result_status not in {"completed_short_sale", "completed_non_short_sale"}:
            if result_status in TERMINAL_QUEUE_RESULTS:
                _complete_queue_item(item, "completed_non_short_sale", result=result_status)
                return
            logger.warning(
                "queue: non-terminal outcome zpid=%s result=%s; marking failed",
                zpid,
                result_status or "missing_outcome",
            )
            _complete_queue_item(item, "failed", error=result_status or "missing_outcome")
            return
        _complete_queue_item(item, result_status)
    except Exception as exc:
        logger.exception("queue: failed zpid=%s", zpid)
        _complete_queue_item(item, "failed", error=str(exc))


def _process_pending_queue(*, startup: bool = False) -> int:
    processed = 0
    if not _queue_worker_lock.acquire(blocking=False):
        return 0
    try:
        if startup:
            _requeue_stale_in_progress_items(startup=True)
        while True:
            claimed = _claim_next_pending_item()
            if not claimed:
                break
            _process_claimed_queue_item(claimed)
            processed += 1
    finally:
        _queue_worker_lock.release()
    return processed


def _initial_sms_queue_row_values(record: Dict[str, Any]) -> List[str]:
    values: List[str] = []
    for col in INITIAL_SMS_QUEUE_HEADERS:
        raw_value = sanitize_external_links_for_sheet(record.get(col, "") or "")
        if len(raw_value) > QUEUE_CELL_SAFE_LIMIT:
            raw_value = raw_value[:QUEUE_CELL_SAFE_LIMIT]
        values.append(raw_value)
    return values


def _get_initial_sms_queue_ws():
    workbook = _retry_gspread_call("open workbook", lambda: gclient.open_by_key(GSHEET_ID))
    try:
        ws = _retry_gspread_call(
            "open initial SMS queue worksheet",
            lambda: workbook.worksheet(INITIAL_SMS_QUEUE_TAB),
        )
    except gspread.WorksheetNotFound:
        ws = _retry_gspread_call(
            "create initial SMS queue worksheet",
            lambda: workbook.add_worksheet(
                title=INITIAL_SMS_QUEUE_TAB,
                rows="2000",
                cols=str(len(INITIAL_SMS_QUEUE_HEADERS)),
            ),
        )
        _retry_gspread_call(
            "seed initial SMS queue header",
            lambda: ws.append_row(INITIAL_SMS_QUEUE_HEADERS),
        )
        return ws

    values = _retry_gspread_call(
        "read initial SMS queue header",
        lambda: ws.row_values(1),
    )
    if values[: len(INITIAL_SMS_QUEUE_HEADERS)] != INITIAL_SMS_QUEUE_HEADERS:
        _retry_gspread_call(
            "repair initial SMS queue header",
            lambda: ws.update(
                f"A1:{_sms_column_letter(len(INITIAL_SMS_QUEUE_HEADERS))}1",
                [INITIAL_SMS_QUEUE_HEADERS],
                value_input_option="RAW",
            ),
        )
    return ws


def _load_initial_sms_queue_records(ws) -> List[Dict[str, Any]]:
    values = _retry_gspread_call("read initial SMS queue rows", ws.get_all_values)
    if not values:
        return []
    header = list(values[0])
    if len(header) < len(INITIAL_SMS_QUEUE_HEADERS):
        header += INITIAL_SMS_QUEUE_HEADERS[len(header):]
    records: List[Dict[str, Any]] = []
    for row_num, row_vals in enumerate(values[1:], start=2):
        row = list(row_vals)
        if len(row) < len(header):
            row += [""] * (len(header) - len(row))
        record = {header[idx]: row[idx] for idx in range(len(header))}
        record["_row_num"] = row_num
        records.append(record)
    return records


def _update_initial_sms_queue_row(ws, row_num: int, record: Dict[str, Any]) -> None:
    values = _initial_sms_queue_row_values(record)
    _retry_gspread_call(
        "update initial SMS queue row",
        lambda: ws.update(
            f"A{row_num}:{_sms_column_letter(len(INITIAL_SMS_QUEUE_HEADERS))}{row_num}",
            [values],
            value_input_option="RAW",
        ),
    )


def _initial_sms_queue_payload_summary(record: Dict[str, Any]) -> Tuple[str, str]:
    raw_payload = str(record.get("payload_json", "") or "").strip()
    try:
        payload = json.loads(raw_payload)
    except ValueError:
        return "", ""
    if not isinstance(payload, dict):
        return "", ""
    row = str(payload.get("row") or "").strip()
    phone = _digits_only(str(payload.get("phone") or ""))
    return row, phone


def _mark_stale_initial_sms_queue_items(ws, *, now: Optional[datetime] = None) -> int:
    alert_minutes = max(INITIAL_SMS_QUEUE_PENDING_ALERT_MINUTES, 0)
    if alert_minutes <= 0:
        return 0
    observed_at = now or datetime.now(timezone.utc)
    cutoff = observed_at - timedelta(minutes=alert_minutes)
    alerted = 0
    with _initial_sms_queue_lock:
        records = _load_initial_sms_queue_records(ws)
        for rec in records:
            status = str(rec.get("status", "")).strip().lower()
            if status not in {"pending", "claimed"}:
                continue
            submitted_at = _parse_iso_timestamp(str(rec.get("submitted_at", "")))
            claimed_at = _parse_iso_timestamp(str(rec.get("claimed_at", "")))
            anchor = claimed_at if status == "claimed" and claimed_at else submitted_at
            if not anchor or anchor > cutoff:
                continue
            existing_error = str(rec.get("error", "") or "")
            if existing_error.startswith("stale_pending_alerted:"):
                continue
            row, phone = _initial_sms_queue_payload_summary(rec)
            rec["error"] = (
                f"stale_pending_alerted:{observed_at.isoformat()}:"
                f"pending_after_processor_window row={row or 'unknown'} phone={phone or 'unknown'}"
            )[:2000]
            _update_initial_sms_queue_row(ws, int(rec["_row_num"]), rec)
            alerted += 1
            logger.warning(
                "initial-sms-queue: stale %s request_id=%s row=%s phone=%s submitted_at=%s claimed_at=%s",
                status,
                str(rec.get("request_id", "")).strip(),
                row or "<unknown>",
                phone or "<unknown>",
                str(rec.get("submitted_at", "")).strip() or "<blank>",
                str(rec.get("claimed_at", "")).strip() or "<blank>",
            )
    return alerted


def _alert_stale_initial_sms_queue_items() -> int:
    try:
        ws = _get_initial_sms_queue_ws()
        alerted = _mark_stale_initial_sms_queue_items(ws)
        if alerted:
            logger.warning("initial-sms-queue: stale pending alert count=%d", alerted)
        return alerted
    except Exception:
        logger.exception("initial-sms-queue: stale pending alert scan failed")
        return 0


def _claim_next_initial_sms_queue_item(ws) -> Optional[Dict[str, Any]]:
    stale_cutoff = datetime.now(timezone.utc) - timedelta(minutes=max(INITIAL_SMS_QUEUE_STALE_MINUTES, 1))
    with _initial_sms_queue_lock:
        records = _load_initial_sms_queue_records(ws)
        for rec in records:
            status = str(rec.get("status", "")).strip().lower()
            if status == "claimed":
                claimed_at = _parse_iso_timestamp(str(rec.get("claimed_at", "")))
                if claimed_at and claimed_at > stale_cutoff:
                    continue
            elif status == "pending":
                retry_at = _parse_iso_timestamp(str(rec.get("claimed_at", "")))
                if retry_at and retry_at > datetime.now(timezone.utc):
                    continue
            else:
                continue
            request_id = str(rec.get("request_id", "")).strip()
            if not request_id:
                continue
            rec["status"] = "claimed"
            rec["claimed_at"] = _utcnow_iso()
            rec["completed_at"] = ""
            rec["result_json"] = ""
            rec["error"] = ""
            _update_initial_sms_queue_row(ws, int(rec["_row_num"]), rec)
            logger.info("initial-sms-queue: claimed request_id=%s", request_id)
            return rec
    return None


def _complete_initial_sms_queue_item(
    ws,
    item: Dict[str, Any],
    *,
    status: str,
    result: Optional[Dict[str, Any]] = None,
    error: str = "",
) -> None:
    item["status"] = status
    item["completed_at"] = _utcnow_iso()
    item["result_json"] = json.dumps(result or {}, separators=(",", ":"), ensure_ascii=False)
    item["error"] = str(error or "")[:2000]
    with _initial_sms_queue_lock:
        _update_initial_sms_queue_row(ws, int(item["_row_num"]), item)
    logger.info(
        "initial-sms-queue: completed request_id=%s status=%s",
        str(item.get("request_id", "")).strip(),
        status,
    )


def _process_initial_sms_queue_item(ws, item: Dict[str, Any]) -> None:
    request_id = str(item.get("request_id", "")).strip()
    raw_payload = str(item.get("payload_json", "")).strip()
    try:
        payload = json.loads(raw_payload)
    except ValueError as exc:
        _complete_initial_sms_queue_item(ws, item, status="failed", error=f"invalid_payload_json:{exc}")
        return
    if not isinstance(payload, dict):
        _complete_initial_sms_queue_item(ws, item, status="failed", error="invalid_payload_json:not_object")
        return
    # Recover the original admission, never the latest worker lease time. A
    # queue payload cannot nominate its own test arm or enrollment timestamp.
    payload.pop("_opener_intake_at", None)
    source = str(item.get("automation_id") or "")
    if source == "listing-producer" and payload.pop("phone_policy", None) != "named-agent-v1":
        _complete_initial_sms_queue_item(ws, item, status="failed", error="agent_phone_attribution_required")
        return
    if source in {"listing-producer", "production-initial-recovery"} or source.startswith("lead-verifier"):
        payload["_opener_intake_at"] = item.get("submitted_at")
    payload.setdefault("mark_codex_verified", True)
    try:
        if payload.get("initial_review"):
            result = _send_initial_sms_from_payload(payload, queue_request_id=request_id)
        else:
            result = _send_initial_sms_from_payload(payload)
    except HTTPException as exc:
        detail = exc.detail
        error = detail if isinstance(detail, str) else json.dumps(detail, separators=(",", ":"), ensure_ascii=False)
        from initial_sms_recovery import retryable_error
        if retryable_error(exc.status_code, detail):
            prefix = ("retryable_preflight_read:" if isinstance(exc, _InitialSMSPreflightReadQuota)
                      else "retryable_enqueue_reconcile:")
            item.update(status="pending", completed_at="", result_json="",
                        claimed_at=(datetime.now(timezone.utc) + timedelta(minutes=2)).isoformat(),
                        error=prefix + error[:1800])
            with _initial_sms_queue_lock:
                _update_initial_sms_queue_row(ws, int(item["_row_num"]), item)
            return
        _complete_initial_sms_queue_item(ws, item, status="failed", error=error)
        return
    except Exception as exc:
        logger.exception("initial-sms-queue: failed request_id=%s", request_id)
        _complete_initial_sms_queue_item(ws, item, status="failed", error=str(exc))
        return
    if result.get("status") == "reconcile_only":
        _complete_initial_sms_queue_item(ws, item, status="uncertain", result=result,
                                        error="existing_outbox_request_requires_reconciliation")
    else:
        _complete_initial_sms_queue_item(ws, item, status="completed", result=result)


def _process_initial_sms_queue(*, max_items: int = 20, ignore_initial_hours: bool = False) -> int:
    # Enqueue throughout the day; the handset's existing recipient-local
    # 08:00–20:00 guard owns delivery. Eastern time must not starve Pacific jobs.
    if not _initial_sms_queue_worker_lock.acquire(blocking=False):
        return 0
    processed = 0
    try:
        ws = _get_initial_sms_queue_ws()
        while processed < max(1, max_items):
            item = _claim_next_initial_sms_queue_item(ws)
            if not item:
                break
            _process_initial_sms_queue_item(ws, item)
            processed += 1
        _mark_stale_initial_sms_queue_items(ws)
    finally:
        _initial_sms_queue_worker_lock.release()
    return processed


def _digits_only(num: str) -> str:
    """Keep digits, prefix 1 if US local (10 digits)."""
    digits = re.sub(r"\D", "", num or "")
    if len(digits) == 10:
        digits = "1" + digits
    return digits


BAD_AREA = {
    "800",
    "888",
    "877",
    "866",
    "855",
    "844",
    "833",
}  # reject toll-free & 1xx after leading '1' stripped

def fmt_phone(raw: str) -> str:
    """Return 123-456-7890 or '' if invalid/toll-free/1xx."""
    digits = re.sub(r"\D", "", raw)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10:
        return ""
    if digits[:3] in BAD_AREA or digits[:3].startswith("1"):
        return ""
    return f"{digits[:3]}-{digits[3:6]}-{digits[6:]}"


def send_sms(phone: str, message: str, sms_type: str = "initial") -> None:
    """Send an SMS using the configured provider."""
    if not SMS_API_KEY:
        logger.warning("SMS gateway API key missing; skipping SMS send to %s", phone)
        return
    digits = _digits_only(phone)
    if not digits:
        logger.warning("Bad phone number '%s' – skipping SMS send", phone)
        return
    try:
        SMS_SENDER.send(digits, message, sms_type=sms_type)
        if sms_type == "followup":
            logger.info("TASKER_SEND_FOLLOWUP to %s", digits)
        else:
            logger.info("TASKER_SEND_INITIAL to %s", digits)
    except Exception as exc:
        logger.exception("SMS send failed: %s", exc)


def _row_value(row: List[str], index: int) -> str:
    if index < len(row):
        return str(row[index] or "").strip()
    return ""


def _get_leads_ws():
    workbook = _retry_gspread_call("open workbook", lambda: gclient.open_by_key(GSHEET_ID))
    return _retry_gspread_call(
        "open leads worksheet",
        lambda: workbook.worksheet(LEADS_SHEET_TAB),
    )


def _auth_internal_request(request: Request) -> None:
    if not CODEX_AUTOMATION_TOKEN:
        raise HTTPException(status_code=503, detail="automation_token_not_configured")
    auth = request.headers.get("authorization", "")
    header_token = request.headers.get("x-codex-automation-token", "")
    expected_auth = f"Bearer {CODEX_AUTOMATION_TOKEN}"
    if auth == expected_auth or header_token == CODEX_AUTOMATION_TOKEN:
        return
    raise HTTPException(status_code=403, detail="bad token")


def _format_initial_message(payload: Dict[str, Any], row: List[str]) -> str:
    first = str(payload.get("first") or _row_value(row, 0)).strip()
    address = (
        _street_only_address(payload.get("street"))
        or _street_only_address(payload.get("address"))
        or _street_only_address(_row_value(row, 4))
    )
    return SMS_TEMPLATE.format(first=first, address=address).strip()


def _mark_initial_sms_sent(
    ws,
    *,
    row_idx: int,
    message: str,
    mark_codex_verified: bool,
) -> str:
    ts = datetime.now(tz=TZ).isoformat()
    updates = [
        {"range": f"H{row_idx}", "values": [["x"]]},
        {"range": f"W{row_idx}", "values": [[ts]]},
        {"range": f"L{row_idx}", "values": [[message]]},
        {"range": f"O{row_idx}", "values": [[ts]]},
    ]
    if mark_codex_verified:
        updates.append({"range": f"AQ{row_idx}", "values": [["x"]]})
    _retry_gspread_call(
        "mark internal initial SMS",
        lambda: ws.batch_update(updates, value_input_option="RAW"),
    )
    return ts


def _initial_sms_message_id(row_idx: int, message: str, phone: str, *, force_resend: bool) -> str:
    identity = f"{message}|{phone}" if force_resend else message
    message_hash = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    return f"initial-{row_idx}-{message_hash}"


def _enqueue_initial_sms_via_tasker_outbox(
    *,
    row_idx: int,
    phone: str,
    message: str,
    mark_codex_verified: bool,
    stable_id: str = "",
    force_resend: bool = False,
    listing_address: str = "",
    opener_comparison: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    if not TASKER_TRANSPORT_HEALTH_URL or not SMS_CHATBOT_ALLOWED_TOKEN:
        raise HTTPException(status_code=503, detail="tasker_outbox_not_configured")
    message_id = _initial_sms_message_id(row_idx, message, phone, force_resend=force_resend)
    stable_id = str(stable_id or "").strip()
    try:
        response = requests.post(
            TASKER_TRANSPORT_HEALTH_URL,
            json={
                "token": SMS_CHATBOT_ALLOWED_TOKEN,
                "action": "enqueue_initial_sms",
                "row": row_idx,
                "crm_row": row_idx,
                "phone": phone,
                "message": message,
                "reply_text": message,
                "message_id": message_id,
                "request_id": f"render-{message_id}",
                "stable_id": stable_id,
                "zpid": stable_id,
                "mark_codex_verified": mark_codex_verified,
                "listing_address": listing_address,
                **({"opener_comparison": opener_comparison} if opener_comparison else {}),
            },
            timeout=20,
        )
        payload = response.json() if response.status_code == 200 else {}
    except Exception as exc:
        logger.exception("INITIAL_SMS_OUTBOX_ENQUEUE_FAILED row=%s phone=%s stable_id=%s", row_idx, phone, stable_id)
        raise HTTPException(status_code=502, detail=f"tasker_outbox_enqueue_failed:{type(exc).__name__}")
    if response.status_code != 200 or payload.get("ok") is not True:
        raise HTTPException(
            status_code=502,
            detail={
                "status": "tasker_outbox_enqueue_failed",
                "http_status": response.status_code,
                "response": payload or response.text[:500],
            },
        )
    return payload


def _enqueue_followup_sms_via_tasker_outbox(
    *,
    row_idx: Optional[int],
    phone: str,
    message: str,
    stable_id: str = "",
    prospect_id: str = "",
    recommendation_key: str = "",
) -> Dict[str, Any]:
    if not TASKER_TRANSPORT_HEALTH_URL or not SMS_CHATBOT_ALLOWED_TOKEN:
        raise HTTPException(status_code=503, detail="tasker_outbox_not_configured")
    message_hash = hashlib.sha256(message.encode("utf-8")).hexdigest()[:16]
    if row_idx is None:
        if not re.fullmatch(r"[0-9a-fA-F-]{36}", prospect_id) or not recommendation_key:
            raise HTTPException(status_code=400, detail="crm_followup_identity_required")
        identity_hash = hashlib.sha256(
            f"{prospect_id}:{recommendation_key}:{message_hash}".encode("utf-8")
        ).hexdigest()[:24]
        message_id = f"crm-followup-{identity_hash}"
    else:
        message_id = f"followup-{row_idx}-{message_hash}"
    stable_id = str(stable_id or "").strip()
    try:
        response = requests.post(
            TASKER_TRANSPORT_HEALTH_URL,
            json={
                "token": SMS_CHATBOT_ALLOWED_TOKEN,
                "action": "enqueue_followup_sms",
                **({"row": row_idx, "crm_row": row_idx} if row_idx is not None else {
                    "crm_prospect_id": prospect_id,
                }),
                "phone": phone,
                "message": message,
                "reply_text": message,
                "message_id": message_id,
                "request_id": f"render-{message_id}",
                "stable_id": stable_id,
                "zpid": stable_id,
            },
            timeout=20,
        )
        payload = response.json() if response.status_code == 200 else {}
    except Exception as exc:
        logger.exception("FOLLOWUP_SMS_OUTBOX_ENQUEUE_FAILED row=%s phone=%s stable_id=%s", row_idx, phone, stable_id)
        raise HTTPException(status_code=502, detail=f"tasker_outbox_enqueue_failed:{type(exc).__name__}")
    if response.status_code != 200 or payload.get("ok") is not True:
        raise HTTPException(
            status_code=502,
            detail={
                "status": "tasker_outbox_enqueue_failed",
                "http_status": response.status_code,
                "response": payload or response.text[:500],
            },
        )
    return payload


def _row_is_duplicate_phone_suppression(row: List[str]) -> bool:
    return _row_value(row, 24).lower() == "duplicate_phone_suppressed" or (
        "duplicate phone suppressed" in _row_value(row, 25).lower()
    )


def _row_has_prior_contact_context(row: List[str]) -> bool:
    if any(
        _row_value(row, idx)
        for idx in (
            7,   # H: initial_text_sent
            9,   # J: response_status
            10,  # K: mailshake_status
            11,  # L: last outbound/message id
            12,  # M: conversation_summary
            13,  # N: ai_state
            22,  # W: initial send timestamp
        )
    ):
        return True
    return _row_value(row, 42).lower() == "x" and not _row_is_duplicate_phone_suppression(row)


def _find_duplicate_phone_row(
    ws,
    *,
    phone_digits: str,
    row_idx: int,
) -> Optional[Dict[str, Any]]:
    rows = _initial_sms_preflight_read(
        "duplicate_phone_guard",
        lambda: _retry_gspread_call("read leads for duplicate phone guard", ws.get_all_values),
    )
    for existing_idx, existing_row in enumerate(rows, start=1):
        if existing_idx < 2 or existing_idx == row_idx:
            continue
        existing_phone = fmt_phone(_row_value(existing_row, 2))
        if not existing_phone or _digits_only(existing_phone) != phone_digits:
            continue
        has_contact_context = _row_has_prior_contact_context(existing_row)
        if existing_idx < row_idx and (
            has_contact_context or not _row_is_duplicate_phone_suppression(existing_row)
        ):
            return {
                "row": existing_idx,
                "values": existing_row,
                "has_contact_context": has_contact_context,
            }
        if existing_idx > row_idx and has_contact_context:
            return {
                "row": existing_idx,
                "values": existing_row,
                "has_contact_context": has_contact_context,
            }
    return None


def _delete_initial_sms_duplicate_row(
    ws,
    *,
    row_idx: int,
    duplicate: Dict[str, Any],
) -> str:
    ts = datetime.now(tz=TZ).isoformat()
    duplicate_row = int(duplicate.get("row") or 0)
    duplicate_values = duplicate.get("values") or []
    duplicate_agent = _row_value(duplicate_values, 0)
    duplicate_status = _row_value(duplicate_values, 10)
    duplicate_response = _row_value(duplicate_values, 9)
    _retry_gspread_call(
        "delete duplicate initial SMS row",
        lambda: ws.delete_rows(row_idx),
    )
    logger.info(
        "DELETE_INITIAL_SMS_DUPLICATE_ROW row=%s existing_row=%s existing_agent=%s existing_status=%s existing_response=%s deleted_at=%s",
        row_idx,
        duplicate_row,
        duplicate_agent or "<blank>",
        duplicate_status or "<blank>",
        duplicate_response or "<blank>",
        ts,
    )
    return ts


def _delete_later_duplicate_phone_suppression_rows(
    ws,
    *,
    phone_digits: str,
    row_idx: int,
) -> List[int]:
    rows = _initial_sms_preflight_read(
        "duplicate_suppression_scan",
        lambda: _retry_gspread_call("read leads for duplicate suppression cleanup", ws.get_all_values),
    )
    rows_to_delete: List[int] = []
    for existing_idx, existing_row in enumerate(rows, start=1):
        if existing_idx <= row_idx or existing_idx < 2:
            continue
        existing_phone = fmt_phone(_row_value(existing_row, 2))
        if not existing_phone or _digits_only(existing_phone) != phone_digits:
            continue
        if _row_is_duplicate_phone_suppression(existing_row):
            rows_to_delete.append(existing_idx)

    for delete_idx in sorted(rows_to_delete, reverse=True):
        _retry_gspread_call(
            "delete later duplicate phone suppression row",
            lambda delete_idx=delete_idx: ws.delete_rows(delete_idx),
        )
        logger.info(
            "DELETE_LATER_DUPLICATE_PHONE_SUPPRESSION_ROW owner_row=%s deleted_row=%s phone=%s",
            row_idx,
            delete_idx,
            phone_digits,
        )
    return rows_to_delete


def _active_crisp_file_lookup(row: List[str]) -> Dict[str, Any]:
    if not CRISP_SUPPORT_ACTIVE_FILE_URL or not CRISP_ACTIVE_FILE_LOOKUP_SECRET:
        return {"configured": False, "active_file": False}

    payload = {
        "firstName": _row_value(row, 0),
        "lastName": _row_value(row, 1),
        "phone": _row_value(row, 2),
        "email": _row_value(row, 3),
        "propertyAddress": _row_value(row, 4),
        "propertyCity": _row_value(row, 5),
        "propertyState": _row_value(row, 6),
    }
    try:
        response = requests.post(
            CRISP_SUPPORT_ACTIVE_FILE_URL,
            json=payload,
            headers={"Authorization": f"Bearer {CRISP_ACTIVE_FILE_LOOKUP_SECRET}"},
            timeout=CRISP_ACTIVE_FILE_LOOKUP_TIMEOUT_SECONDS,
        )
        data = response.json() if response.status_code == 200 else {}
    except Exception as exc:
        logger.warning(
            "ACTIVE_CRISP_FILE_LOOKUP_FAILED phone=%s address=%s error=%s",
            _digits_only(payload["phone"]),
            payload["propertyAddress"],
            type(exc).__name__,
        )
        return {"configured": True, "active_file": False, "unavailable": True}

    if response.status_code != 200 or not isinstance(data, dict):
        logger.warning(
            "ACTIVE_CRISP_FILE_LOOKUP_BAD_RESPONSE phone=%s status=%s",
            _digits_only(payload["phone"]),
            response.status_code,
        )
        return {"configured": True, "active_file": False, "unavailable": True}

    result = {
        "configured": True,
        "active_file": data.get("activeFile") is True,
        "match": data.get("match") if isinstance(data.get("match"), dict) else {},
    }
    exception_id = approved_active_file_outreach_exception(row, result)
    if exception_id:
        # The match API returns its first match. Independently retain the
        # subject-property guard so the other-file exception cannot conceal a
        # newly opened Crisp file for this listing.
        property_payload = {**payload, "firstName": "", "lastName": "", "phone": "", "email": ""}
        try:
            property_response = requests.post(
                CRISP_SUPPORT_ACTIVE_FILE_URL, json=property_payload,
                headers={"Authorization": f"Bearer {CRISP_ACTIVE_FILE_LOOKUP_SECRET}"},
                timeout=CRISP_ACTIVE_FILE_LOOKUP_TIMEOUT_SECONDS,
            )
            property_data = property_response.json()
            if (property_response.status_code != 200 or not isinstance(property_data, dict)
                    or not isinstance(property_data.get("activeFile"), bool)):
                raise ValueError("invalid_property_match_result")
        except Exception as exc:
            logger.warning("ACTIVE_CRISP_FILE_EXCEPTION_PROPERTY_CHECK_FAILED error=%s", type(exc).__name__)
            return {"configured": True, "active_file": True, "unavailable": True, "match": result["match"]}
        if property_data["activeFile"]:
            return {"configured": True, "active_file": True,
                    "match": property_data.get("match") or {}}
        # Retain the real relationship; exempt only its sales suppression for
        # this exact, owner-approved listing episode.
        result["owner_exception_id"] = exception_id
        logger.info(
            "ACTIVE_CRISP_FILE_OWNER_EXCEPTION_APPLIED exception_id=%s stable_id=%s file_id=%s",
            exception_id, _row_value(row, 27), result["match"].get("fileId"),
        )
    return result


def _active_crisp_file_lookup_for_row_obj(row_obj: Dict[str, str]) -> Dict[str, Any]:
    row = [""] * 28
    row[0] = str(row_obj.get("agent_name") or "")
    row[1] = str(row_obj.get("last_name") or "")
    row[2] = str(row_obj.get("phone") or "")
    row[3] = str(row_obj.get("email") or "")
    row[4] = str(row_obj.get("listing_address") or "")
    row[5] = str(row_obj.get("city") or "")
    row[6] = str(row_obj.get("state") or "")
    row[27] = str(row_obj.get("created-at") or "")
    return _active_crisp_file_lookup(row)


def _high_row_initial_admission(payload, row_idx, ws, row):
    from verifier_initial_review import validate_high_row_admission
    from verifier_closeout import FROZEN_WORKBOOK
    if GSHEET_ID != FROZEN_WORKBOOK or ws.title != "Sheet1":
        raise HTTPException(status_code=409, detail="row_in_legacy_artifact_block")
    if any(payload.get(key) for key in ("force", "force_resend", "allow_prior_contact_resend", "allow_legacy_artifact_row")):
        raise HTTPException(status_code=409, detail="high_row_override_forbidden")
    stable = str(payload.get("stable_id") or "").strip()
    if not stable or not payload.get("initial_review"):
        raise HTTPException(status_code=409, detail="row_in_legacy_artifact_block")
    cell = _initial_sms_preflight_read("high_row_stable_identity",
        lambda: _retry_gspread_call("read immutable listing identity",
            lambda: ws.acell(f"AB{row_idx}", value_render_option="FORMULA").value))
    try:
        validate_high_row_admission(payload.get("initial_review"), row, row_idx, stable, str(cell or ""),
            datetime.now(timezone.utc))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if _format_initial_message(payload, row) != _format_initial_message({}, row):
        raise HTTPException(status_code=409, detail="high_row_standard_initial_required")


def _high_row_existing_request(row_idx, stable, phone, queue_request_id):
    from verifier_cohort_audit import digits
    target = digits(phone)
    pending = _initial_sms_preflight_read("high_row_outbox",
        lambda: _load_pending_queue_records(PENDING_QUEUE_WS))
    for entry in pending:
        message_id = str(entry.get("message_id") or "")
        if digits(entry.get("phone")) == target or (
            re.fullmatch(rf"(?:scheduler-|render-)?initial-{row_idx}-.+", message_id)
            and str(entry.get("crm_row")) == str(row_idx)
        ):
            return str(entry.get("request_id") or "outbox_identity_unresolved")
    queue = _initial_sms_preflight_read("high_row_initial_queue", lambda: _load_initial_sms_queue_records(
        gclient.open_by_key(GSHEET_ID).worksheet(INITIAL_SMS_QUEUE_TAB)))
    for entry in queue:
        if str(entry.get("request_id")) == queue_request_id:
            continue  # The normal worker may reconcile its own durable intent.
        try:
            saved = json.loads(entry.get("payload_json") or "{}")
        except (TypeError, ValueError):
            return "invalid_existing_queue_evidence"
        if not isinstance(saved, dict):
            return "invalid_existing_queue_evidence"
        if (digits(saved.get("phone")) == target or str(saved.get("stable_id")) == stable
                or str(saved.get("row")) == str(row_idx)):
            if (entry.get("status") == "failed" and (entry.get("result_json") or "{}") == "{}"
                    and entry.get("error") in {"row_stable_id_mismatch", "row_in_legacy_artifact_block"}):
                continue  # A documented pre-enqueue rejection has no handset attempt to replace.
            return str(entry.get("request_id") or "queue_identity_unresolved")
    return None


def _send_initial_sms_from_payload(payload: Dict[str, Any], *, queue_request_id=None) -> Dict[str, Any]:
    try:
        row_idx = int(payload.get("row"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="invalid_row")
    if row_idx < 2:
        raise HTTPException(status_code=400, detail="invalid_row")
    high_row = row_idx >= (INITIAL_SMS_LEGACY_ARTIFACT_ROW_FLOOR or 9000)
    if high_row and not payload.get("initial_review"):
        raise HTTPException(status_code=409, detail="row_in_legacy_artifact_block")

    phone = fmt_phone(str(payload.get("phone") or ""))
    if not valid_nanp_phone(phone):
        raise HTTPException(status_code=400, detail="invalid_phone")
    digits = _digits_only(phone)

    ws = _initial_sms_preflight_read("open_leads", _get_leads_ws)
    row = _initial_sms_preflight_read(
        "leads_row", lambda: _retry_gspread_call("read leads row", lambda: ws.row_values(row_idx)),
    )
    if not row:
        raise HTTPException(status_code=404, detail="row_not_found")

    force_resend = bool(payload.get("force_resend") or payload.get("force"))
    allow_prior_contact_resend = bool(payload.get("allow_prior_contact_resend"))
    mark_codex_verified = payload.get("mark_codex_verified", True) is not False
    initial_marked = _row_value(row, 7).lower() == "x"
    initial_ts = _row_value(row, 22).strip()
    current_phone = fmt_phone(_row_value(row, 2))
    if not current_phone:
        raise HTTPException(status_code=409, detail="row_phone_missing")
    if _digits_only(current_phone) != digits:
        raise HTTPException(status_code=409, detail="row_phone_mismatch")
    if payload.get("stable_id") and str(payload["stable_id"]) != _row_value(row, 27):
        raise HTTPException(status_code=409, detail="row_stable_id_mismatch")
    if high_row:
        _high_row_initial_admission(payload, row_idx, ws, row)
        existing_request = _high_row_existing_request(row_idx, str(payload["stable_id"]), digits, queue_request_id)
        if existing_request:
            return {"status": "reconcile_only", "row": row_idx, "request_id": existing_request}
    if _row_value(row, 42).lower() == "x" and initial_marked and initial_ts and not force_resend:
        return {"status": "already_verified", "row": row_idx}

    active_file = _active_crisp_file_lookup(row)
    if high_row and not active_file.get("configured"):
        raise HTTPException(status_code=503, detail="active_file_lookup_unavailable")
    if active_file.get("unavailable"):
        raise HTTPException(status_code=503, detail="active_file_lookup_unavailable")
    if active_file.get("owner_exception_id"):
        if force_resend or allow_prior_contact_resend:
            raise HTTPException(status_code=409, detail="owner_exception_does_not_authorize_resend")
        if not approved_exception_initial_window_open():
            raise HTTPException(status_code=409, detail="recipient_outside_local_hours")
        payload_stable = str(payload.get("stable_id") or payload.get("zpid") or payload.get("listing_id") or "").strip()
        if ((payload_stable and payload_stable != _row_value(row, 27))
                or _format_initial_message(payload, row) != _format_initial_message({}, row)):
            raise HTTPException(status_code=409, detail="owner_exception_payload_identity_mismatch")
    if active_file.get("active_file") and not active_file.get("owner_exception_id"):
        match = active_file.get("match") or {}
        logger.info(
            "INTERNAL_INITIAL_SMS_ACTIVE_FILE_SUPPRESSED row=%s phone=%s file_id=%s",
            row_idx,
            digits,
            str(match.get("fileId") or "<redacted>"),
        )
        return {
            "status": "active_crisp_file",
            "row": row_idx,
            "phone": digits,
            "codex_verified": False,
            "active_file": True,
        }

    duplicate = _find_duplicate_phone_row(ws, phone_digits=digits, row_idx=row_idx)
    if high_row and duplicate:
        raise HTTPException(status_code=409, detail="high_row_duplicate_phone_review")
    if duplicate and not (force_resend and allow_prior_contact_resend):
        deleted_at = _delete_initial_sms_duplicate_row(
            ws,
            row_idx=row_idx,
            duplicate=duplicate,
        )
        logger.info(
            "INTERNAL_INITIAL_SMS_DUPLICATE_PHONE_DELETED row=%s phone=%s existing_row=%s existing_status=%s",
            row_idx,
            digits,
            duplicate["row"],
            _row_value(duplicate.get("values") or [], 10) or "<blank>",
        )
        return {
            "status": "already_contacted_phone",
            "row": row_idx,
            "phone": digits,
            "existing_row": duplicate["row"],
            "deleted_row": row_idx,
            "deleted_at": deleted_at,
            "row_deleted": True,
            "codex_verified": False,
        }
    if duplicate:
        logger.warning(
            "INTERNAL_INITIAL_SMS_PRIOR_CONTACT_RESEND_APPROVED row=%s phone=%s existing_row=%s",
            row_idx,
            digits,
            duplicate["row"],
        )

    deleted_later_suppression_rows = [] if high_row else _delete_later_duplicate_phone_suppression_rows(
        ws,
        phone_digits=digits,
        row_idx=row_idx,
    )

    if initial_marked and not force_resend:
        raise HTTPException(status_code=409, detail="initial_sms_already_marked")

    message = _format_initial_message(payload, row)
    if not message:
        raise HTTPException(status_code=400, detail="empty_message")
    stable_id = str(
        payload.get("stable_id")
        or payload.get("zpid")
        or payload.get("listing_id")
        or _row_value(row, 27)
        or ""
    ).strip()
    if high_row:
        from zoneinfo import ZoneInfo
        zone = ZoneInfo(payload["initial_review"]["timezone"]["time_zone"])
        if not 8 <= datetime.now(zone).hour < 20:
            raise HTTPException(status_code=409, detail="recipient_outside_local_hours")

    from opener_comparison import select_opener
    try:
        message, comparison = select_opener(
            payload, row, digits, message, owner_exception=bool(active_file.get("owner_exception_id")),
            test_mode=os.getenv("SMS_TEST_MODE", "false").lower() == "true",
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail="initial_opener_personalization_mismatch") from exc
    queued = _enqueue_initial_sms_via_tasker_outbox(
        row_idx=row_idx,
        phone=digits,
        message=message,
        mark_codex_verified=mark_codex_verified,
        stable_id=stable_id,
        force_resend=force_resend,
        listing_address=_row_value(row, 4),
        **({"opener_comparison": comparison} if comparison else {}),
    )
    logger.info(
        "INTERNAL_INITIAL_SMS_QUEUED row=%s phone=%s stable_id=%s request_id=%s message_id=%s codex_verified=%s",
        row_idx,
        digits,
        stable_id or "<blank>",
        queued.get("request_id"),
        queued.get("message_id"),
        mark_codex_verified,
    )
    return {
        "status": "queued",
        "row": row_idx,
        "phone": digits,
        "request_id": queued.get("request_id"),
        "message_id": queued.get("message_id"),
        "stable_id": stable_id,
        "pending_row": queued.get("pending_row"),
        "duplicate": bool(queued.get("duplicate")),
        "codex_verified": mark_codex_verified,
        "deleted_duplicate_rows": deleted_later_suppression_rows,
    }


def _is_standard_followup_message(message: str) -> bool:
    from bot_min import SMS_FU_TEMPLATE
    from followup_comparison import TEXT

    def normalized(value: str) -> str:
        value = value.translate(str.maketrans({"\u2013": "-", "\u2014": "-"}))
        value = re.sub(r"\s*-\s*", "-", value)
        return re.sub(r"\s+", " ", value).strip().casefold()

    reminder = normalized(message)
    review = re.escape(normalized(TEXT)).replace(re.escape("{first}"), ".{1,64}").replace(
        re.escape("{street}"), ".{1,160}")
    return reminder == normalized(SMS_FU_TEMPLATE) or bool(re.fullmatch(review, reminder))


def _defer_standard_followup(row_idx: int, phone: str) -> Dict[str, Any]:
    import bot_min as scheduler

    if (
        DISABLE_APIFY_SCHEDULER
        or not _scheduler_started
        or _scheduler_thread is None
        or not _scheduler_thread.is_alive()
        or _scheduler_stop is None
        or _scheduler_stop.is_set()
        or not scheduler.SMS_ENABLE
        or scheduler.SMS_TEST_MODE
        or not scheduler.TASKER_TRANSPORT_HEALTH_URL
        or not scheduler.SMS_CHATBOT_ALLOWED_TOKEN
        or not TASKER_TRANSPORT_HEALTH_URL
        or not SMS_CHATBOT_ALLOWED_TOKEN
    ):
        raise HTTPException(status_code=503, detail="scheduled_followup_unavailable")

    # This is not a new work item. Only the normal hourly pass may evaluate
    # timing, current-episode eligibility and the frozen video/text variant.
    logger.info("INTERNAL_STANDARD_FOLLOWUP_DEFERRED row=%s", row_idx)
    return {
        "status": "deferred_to_scheduled_video_followup",
        "row": row_idx,
        "phone": phone,
        "queued": False,
        "sent": False,
        "outbound_persisted": False,
        "eligibility_evaluated": False,
        "reason": "Standard reminders remain under the normal scheduled follow-up policy; this request queued nothing.",
    }


def _send_followup_sms_from_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    phone = fmt_phone(str(payload.get("phone") or ""))
    if not phone:
        raise HTTPException(status_code=400, detail="invalid_phone")
    digits = _digits_only(phone)

    message = str(payload.get("message") or "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="empty_message")
    if len(message) > 1600:
        raise HTTPException(status_code=400, detail="message_too_long")
    standard_reminder = _is_standard_followup_message(message)

    row_idx = None
    if payload.get("row") not in (None, ""):
        try:
            row_idx = int(payload.get("row"))
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="invalid_row")
        if row_idx < 2:
            raise HTTPException(status_code=400, detail="invalid_row")

    if standard_reminder and row_idx is None:
        raise HTTPException(status_code=400, detail="standard_followup_requires_sheet_row")

    if row_idx is not None:
        ws = _get_leads_ws()
        row = _retry_gspread_call("read follow-up leads row", lambda: ws.row_values(row_idx))
        current_phone = fmt_phone(_row_value(row, 2))
        if not current_phone:
            raise HTTPException(status_code=409, detail="row_phone_missing")
        if _digits_only(current_phone) != digits:
            raise HTTPException(status_code=409, detail="row_phone_mismatch")
        if standard_reminder:
            return _defer_standard_followup(row_idx, digits)
        stable_id = str(
            payload.get("stable_id")
            or payload.get("zpid")
            or payload.get("listing_id")
            or _row_value(row, 27)
            or ""
        ).strip()
        prospect_id = ""
        recommendation_key = ""
    else:
        prospect_id = str(payload.get("prospect_id") or "").strip()
        recommendation_key = str(payload.get("recommendation_key") or "").strip()
        if not re.fullmatch(
            r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}",
            prospect_id,
        ) or not (1 <= len(recommendation_key) <= 240):
            raise HTTPException(status_code=400, detail="crm_followup_identity_required")
        stable_id = ""

    queued = _enqueue_followup_sms_via_tasker_outbox(
        row_idx=row_idx,
        phone=digits,
        message=message,
        stable_id=stable_id,
        prospect_id=prospect_id,
        recommendation_key=recommendation_key,
    )
    logger.info(
        "INTERNAL_FOLLOWUP_SMS_QUEUED row=%s prospect_id=%s phone=%s request_id=%s message_id=%s pending_row=%s",
        row_idx,
        prospect_id or "<sheet-row>",
        digits,
        queued.get("request_id"),
        queued.get("message_id"),
        queued.get("pending_row"),
    )
    return {
        "status": "sent" if queued.get("status") == "sent" else "queued",
        "row": row_idx,
        "phone": digits,
        "request_id": queued.get("request_id"),
        "message_id": queued.get("message_id"),
        "pending_row": queued.get("pending_row"),
        "duplicate": bool(queued.get("duplicate")),
        "outbound_persisted": False,
    }


def _recover_owner_confirmed_followup(payload: Dict[str, Any]) -> Dict[str, Any]:
    confirmation = payload.get("owner_confirmation")
    if not isinstance(confirmation, dict) or confirmation.get("confirmed_absent_on_handset") is not True:
        raise HTTPException(status_code=400, detail="explicit_owner_confirmation_required")
    phone = re.sub(r"\D", "", fmt_phone(str(payload.get("phone") or "")))
    request_id = str(payload.get("request_id") or "")
    if not re.fullmatch(r"scheduler-followup-video-[0-9a-f]{24}", request_id):
        raise HTTPException(status_code=400, detail="exact_followup_request_required")
    row_idx = payload.get("row")
    if type(row_idx) is not int or not 2 <= row_idx < 9000 or len(phone) != 10:
        raise HTTPException(status_code=400, detail="invalid_recovery_identity")
    ws = _get_leads_ws()
    row = _retry_gspread_call("read owner recovery row", lambda: ws.row_values(row_idx))
    if (re.sub(r"\D", "", fmt_phone(_row_value(row, 2))) != phone
            or str(_row_value(row, 27)).strip() != str(confirmation.get("stable_id") or "")):
        raise HTTPException(status_code=409, detail="owner_recovery_identity_changed")
    if not TASKER_TRANSPORT_HEALTH_URL or not SMS_CHATBOT_ALLOWED_TOKEN:
        raise HTTPException(status_code=503, detail="tasker_outbox_not_configured")
    try:
        response = requests.post(TASKER_TRANSPORT_HEALTH_URL, json={
            "token": SMS_CHATBOT_ALLOWED_TOKEN, "action": "recover_uncertain_send",
            "phone": phone, "request_id": request_id, "owner_confirmation": confirmation,
        }, timeout=150)
        result = response.json() if response.status_code == 200 else {}
    except (requests.RequestException, ValueError):
        raise HTTPException(status_code=502, detail="owner_recovery_response_unavailable_reconcile_before_retry")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="owner_recovery_response_unavailable_reconcile_before_retry")
    if result.get("ok") is not True:
        raise HTTPException(status_code=409, detail=str(result.get("reason") or result.get("error") or "owner_recovery_blocked"))
    return result


def _get_crm_followup_sms_status(request_id: str) -> Dict[str, Any]:
    if not (
        re.fullmatch(r"render-crm-followup-[0-9a-f]{24}", request_id)
        or re.fullmatch(r"render-followup-[0-9]+-[0-9a-f]{16}", request_id)
    ):
        raise HTTPException(status_code=400, detail="invalid_request_id")
    if not TASKER_TRANSPORT_HEALTH_URL or not SMS_CHATBOT_ALLOWED_TOKEN:
        raise HTTPException(status_code=503, detail="tasker_outbox_not_configured")
    try:
        response = requests.post(
            TASKER_TRANSPORT_HEALTH_URL,
            json={
                "token": SMS_CHATBOT_ALLOWED_TOKEN,
                "action": "get_crm_followup_sms_status",
                "request_id": request_id,
            },
            timeout=20,
        )
        result = response.json() if response.status_code == 200 else {}
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"sms_status_lookup_failed:{type(exc).__name__}")
    if response.status_code != 200 or result.get("ok") is not True:
        raise HTTPException(status_code=502, detail="sms_status_lookup_failed")
    return {
        "status": result.get("status") or "unknown",
        "sent_at": result.get("sent_at"),
        "error": result.get("error") or "",
    }


SMS_DEBUG_HEADERS = [
    "logged_at",
    "stage",
    "request_id",
    "phone",
    "message",
    "should_reply",
    "reply_text",
    "reason",
    "lead_status",
    "details_json",
]
SMS_SEND_GUARD_HEADERS = [
    "created_at",
    "status",
    "phone",
    "raw_phone",
    "reply_text",
    "message_id",
    "request_id",
    "inbound_message",
    "sent_at",
    "reported_phone",
    "result",
    "note",
]


def _sms_normalize_whitespace(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip()


def _sms_has_third_person_self_reference(value: Any) -> bool:
    text = str(value or "")
    text = re.sub(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\bmy name is Yoni Kutler\b", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\bthis is Yoni Kutler with Crisp Short Sales\b", "", text, flags=re.IGNORECASE)
    return bool(re.search(r"\bYoni\b", text, flags=re.IGNORECASE))


def _sms_enforce_first_person(decision: Dict[str, Any]) -> Dict[str, Any]:
    guarded = dict(decision)
    if not _sms_has_third_person_self_reference(guarded.get("reply_text")):
        return guarded
    guarded.update({
        "reply_text": "",
        "block_reply": True,
        "handoff_needed": True,
        "needs_review": True,
        "alert_needed": True,
        "send_reply_before_handoff": False,
        "conversation_done": False,
        "handoff_type": "SPEAKER PERSPECTIVE REVIEW",
        "reason": "Third-person self-reference blocked; manual review required",
    })
    return guarded


YONI_PUBLIC_CONTACT_REPLY = "My name is Yoni Kutler. You can call or text me at 404-300-9526 anytime."
SMS_AVAILABLE_NOW_REPLY = "Thanks.  Let me finish up what i was doing and will call you shortly."
LEGACY_YONI_PUBLIC_CONTACT_REPLY = "Yoni Kutler - 404-300-9526. You can call or text anytime."
YONI_CONTACT_CARD_REPLY = (
    "My name is Yoni Kutler. Call or text me at 404-300-9526, email yoni@crispshortsales.com, "
    "or visit https://www.crispshortsales.com."
)
SMS_LEGACY_SELF_HANDLING_REPLY = (
    "That makes sense. You keep the listing and client relationship; I can take the lender paperwork, calls, "
    "and follow-up off your plate. There's no fee to you or the seller and no commission split; the buyer "
    "pays my fee at closing. Would a brief call to see if that helps on this file be worthwhile?"
)
SMS_SELF_HANDLING_REPLY = "Makes sense. Have you already submitted the package to the lender?"
SMS_FILE_DISCOVERY = {
    "self_handling_value": SMS_SELF_HANDLING_REPLY,
    "file_discovery_offer": "Have you started working with the lender already?",
    "file_discovery_experience": "Are you running into any issues with this particular lender?",
    "file_discovery_obstacle": "What's been holding things up with the lender?",
    "file_discovery_approval": "How long has the lender had the complete package?",
}
SMS_SPECIFIC_FEE_REPLY = (
    "You and the seller pay nothing, and your commission stays yours. The key is disclosing the fee up front "
    "so buyers can factor it into their offer. It’s a flat $5,000 paid by the buyer at closing, only if the sale closes."
)
SMS_BUYER_COST_CONCERN_REPLY = (
    "I understand the concern. The buyer-paid fee covers Crisp's short-sale processing, so there's no service fee "
    "to you or the seller. We disclose it up front so the buyer can consider it in their offer. Would a brief call help?"
)
SMS_BUYER_FEE_DISCLOSURE_REPLY = (
    "You'll want to disclose the fee to the buyer up front in the listing, so they can take that extra cost "
    "into account when deciding their offer price."
)
SMS_FAILED_PROVIDER_REPLY = (
    "I understand why you'd be cautious after that. I handle the lender paperwork, calls, follow-up, and "
    "negotiations while you focus on the listing and your client. We can go through exactly what I'd handle "
    "and what I'd need from you before you decide. Would a brief call be helpful?"
)
SMS_EXPERIENCE_REPLY = (
    "I've been handling short sales for over 15 years, and this is all I do: help agents and homeowners "
    "through the process. I'd be happy to talk through your listing and explain how I can help."
)
SMS_CLOSED_COUNT_REPLY = (
    "I don't have a verified closed count to quote, so I don't want to guess. "
    "I've handled short sales for over 15 years and can confirm the current figure."
)
SMS_VERIFIED_CLOSED_COUNT = (
    int(os.getenv("SMS_VERIFIED_CLOSED_COUNT", "0"))
    if os.getenv("SMS_VERIFIED_CLOSED_COUNT", "0").isdigit()
    else 0
)
SMS_EMAIL_ADDRESS_REQUEST_REPLY = "Absolutely. What's the best email for an overview of what I handle and how the fee works?"
SMS_BUYER_PROVISION_REPLY = (
    "No, I don't bring the buyer. I specialize in short-sale processing, handling the lender paperwork, "
    "calls, follow-up, and negotiations so you can focus on your client and the listing."
)
SMS_SERVICE_SCOPE_REPLY = (
    "Sorry for the mix-up. I specialize in short-sale processing, managing the lender paperwork, calls, "
    "follow-up, and negotiations. I don't conduct appraisals, arrange property access, or schedule showings."
)
SMS_STANDARD_CLOSEOUT_REPLY = (
    "Ok, no problem. If anything ever changes in the future and you're looking for some additional help "
    "with these files, please just keep me in mind. Thanks!"
)
SMS_ALREADY_HAS_HELP_REPLY = (
    "Totally understand. Glad you already have help on it. If anything changes or the file stalls, "
    "please keep me in mind. I'm happy to be backup."
)
SMS_LISTING_STATUS_UPDATE_REPLY = "Got it. I hope the contract goes smoothly."
EQUATOR_PORTAL_REPLY = (
    "I'm familiar with Equator and can help manage the lender-side tasks and communication."
)


def _sms_equator_fee_and_location_reply(value: Any) -> str:
    text = _sms_normalize_whitespace(value).lower()
    location = (
        "I'm based in Atlanta and work nationwide. "
        if re.search(r"\b(?:are you local|local to|where are you located|where are you based|based in)\b", text)
        else ""
    )
    return (
        f"Thanks for explaining. {location}I'm very familiar with Equator, and I handle the lender-side paperwork, "
        "calls, follow-up, negotiations, and portal communication so you aren't left doing the work. "
        "There's no cost to you or the seller, and I don't take anything from your commission. I charge a flat "
        "fee to the buyer at closing, only if the deal closes. You can check us out at "
        "www.crispshortsales.com, and I'm happy to answer any questions."
    )


SHORT_SALE_TIMELINE_REPLY = (
    "The short sale process generally takes 60-90 days to complete from the point we submit the full short sale "
    "package and offer and all docs until the lender reviews the offer and gives us a decision."
)


def _sms_compound_service_request_flags(value: Any) -> Dict[str, bool]:
    text = _sms_normalize_whitespace(value).lower()
    return {
        "agreement": bool(re.search(r"\b(?:agent|service)?\s*agreement\b", text)),
        "fee_schedule": bool(re.search(r"\b(?:buyer[- ]paid\s+)?fee\s+schedule\b", text)),
        "scope": bool(re.search(
            r"\b(?:outline|explain|describe)\b.{0,80}\b(?:what|everything|services?|team)\b.{0,80}\b(?:handle|handles|handled)\b"
            r"|\bexactly\s+what\b.{0,60}\b(?:handle|handles|handled)\b"
            r"|\bfrom\s+submission\s+through\s+(?:approval|closing)\b",
            text,
        )),
        "equator": bool(re.search(r"\bequator\b", text)),
        "deadline": bool(re.search(r"\bforeclosure\b.{0,50}\b(?:deadline|deadlines|date|dates|sale)\b", text)),
        "compliance": _sms_is_compliance_or_licensing_question(text),
    }


def _sms_is_compound_service_request(value: Any) -> bool:
    return sum(_sms_compound_service_request_flags(value).values()) >= 2


def _sms_compound_service_request_reply(value: Any) -> str:
    flags = _sms_compound_service_request_flags(value)
    parts: List[str] = []
    if flags["scope"]:
        parts.append(
            "I handle document collection, package submission, lender follow-up, negotiations, and coordination "
            "through approval and closing."
        )
    if flags["equator"]:
        parts.append("I also handle Equator tasks and communication.")
    if flags["fee_schedule"]:
        parts.append(
            "There is no fee to you or the seller; the buyer pays a flat fee at closing only if the deal closes."
        )

    actions: List[str] = []
    requested_documents: List[str] = []
    if flags["agreement"]:
        requested_documents.append("agreement")
    if flags["fee_schedule"]:
        requested_documents.append("fee schedule")
    if requested_documents:
        actions.append("send the current " + " and ".join(requested_documents))
    if flags["deadline"]:
        actions.append("review any foreclosure deadline before anyone promises timing or a postponement")
    if flags["compliance"]:
        actions.append("answer the licensing or compliance question directly")
    if actions:
        parts.append("I need to " + "; ".join(actions) + ".")
        parts.append("I've flagged those items for my review.")
    return " ".join(parts)


def _sms_source_challenge_reply(_row_obj: Dict[str, str]) -> str:
    return "I'm sorry, I thought I saw it in the listing but I may have misread it."


def _sms_is_short_sale_source_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False

    anaphoric_phrases = (
        "what would make you think it was",
        "what would make you think it would be",
        "what made you think it was",
        "what makes you think it is",
        "what gave you that idea",
        "what gave you that impression",
        "why would you think it was",
        "why did you think it was",
        "why do you think it was",
        "why do you believe it is",
    )
    if any(phrase in text for phrase in anaphoric_phrases):
        return True
    if (
        re.search(r"\b(?:what|which)\b.{0,40}\btrigger(?:ed|s)?\b.{0,60}\breach out\b", text)
        or re.search(r"\b(?:why|what made)\b.{0,40}\breach out\b", text)
    ):
        return True
    if "short sale" not in text:
        return False

    direct_phrases = (
        "why did you think",
        "why do you think",
        "why would you think",
        "why did you say",
        "why do you say",
        "why was it",
        "why is it",
        "where did you see",
        "where do you see",
        "where was it",
        "what made you think",
        "what makes you think",
        "what gave you the idea",
        "what gave you the impression",
        "why do you believe",
        "why is this marked",
        "why was this marked",
        "why is this listed",
        "why was this listed",
    )
    return any(phrase in text for phrase in direct_phrases)


def _sms_is_short_sale_timeline_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    patterns = [
        r"\b(?:timeline|timeframe|turnaround time)\b",
        r"\bhow\s+(?:long|fast|soon|much\s+time)\b.{0,90}\b(?:short sale|process|bank|lender|foreclosure|approval|approved|approve|decision|review|close|closing|take|takes)\b",
        r"\b(?:average|typical|minimum|maximum)\b.{0,90}\b(?:time|timeline|days|weeks|months|approval|decision|review|close|closing|process)\b",
        r"\bhow\s+(?:long|soon)\b.{0,90}\b(?:stop|postpone|delay)\b.{0,40}\bforeclosure\b",
        r"\b(?:time|days|weeks|months)\b.{0,50}\b(?:until|before|to|get)\b.{0,50}\b(?:lender|approval|approved|decision|review|close|closing)\b",
        r"\bhow\s+many\s+(?:days|weeks|months)\b.{0,90}\b(?:short sale|process|bank|lender|approval|decision|review|close|closing|take|takes)\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_unsupported_performance_stats_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    patterns = [
        r"\b(?:success|approval|approved|close|closing|conversion)\s+rate\b",
        r"\bwhat\s+(?:percent|percentage)\b.{0,60}\b(?:success|approval|approved|close|closing|conversion|deals?|files?)\b",
        r"\b(?:your|the)\s+(?:stats?|statistics)\b",
        r"\b(?:what(?:['’]?s| is| are)|how\s+(?:are|do))\b.{0,40}\b(?:your|the)\s+(?:performance\s+|success\s+|approval\s+|closing\s+)?numbers\b",
        r"\bhow\s+often\b.{0,80}\b(?:approve|approved|approval|close|closing|success|successful)\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_experience_reply(value: Any) -> str:
    return SMS_EXPERIENCE_REPLY


def _sms_response_id_for_text(value: Any) -> str:
    text = _sms_normalize_whitespace(value).lower()
    known_replies = {
        **SMS_FILE_DISCOVERY,
        "available_now_ack": SMS_AVAILABLE_NOW_REPLY,
        "contact_card": YONI_CONTACT_CARD_REPLY,
        "fee_specific": SMS_SPECIFIC_FEE_REPLY,
        "buyer_cost_concern": SMS_BUYER_COST_CONCERN_REPLY,
        "buyer_fee_disclosure": SMS_BUYER_FEE_DISCLOSURE_REPLY,
        "failed_provider": SMS_FAILED_PROVIDER_REPLY,
        "experience": SMS_EXPERIENCE_REPLY,
    }
    for response_id, reply in known_replies.items():
        if text == _sms_normalize_whitespace(reply).lower():
            return response_id
    if text == SMS_LEGACY_SELF_HANDLING_REPLY.lower():
        return "self_handling_value"
    if _sms_is_specific_fee_reply(text):
        return "fee_specific"
    if _sms_is_initial_fee_reply(text):
        return "fee_initial"
    if (
        "i help a lot of agents in the same situation" in text
        and ("off your plate" in text or "lender side" in text)
    ):
        return "self_handling_value"
    return ""


def _sms_has_delivered_response(row_obj: Dict[str, str], response_id: str) -> bool:
    # Pending reply text is not a receipt. Legacy assistant history remains readable.
    for entry in _sms_history_array(row_obj.get("history_json")):
        if not isinstance(entry, dict) or str(entry.get("role") or "").lower() != "assistant":
            continue
        if entry.get("response_id") == response_id:
            return True
        if not entry.get("response_id") and _sms_response_id_for_text(entry.get("text")) == response_id:
            return True
    return _sms_response_id_for_text(row_obj.get("last_outbound_text")) == response_id


def _sms_rejection_text(value: Any) -> str:
    text = _sms_normalize_whitespace(value).lower().replace("\u2019", "'")
    return re.sub(
        r"\b(?:i(?:'m| am)?\s+)?(?:not|never)\s+(?:saying|said|claiming)\s+(?:that\s+)?"
        r"(?:i(?:'m| am)\s+)?(?:not interested|uninterested)\b",
        " open to information ",
        text,
    )


def _sms_is_fee_amount_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.search(
        r"\b(?:how much|dollar amount|exact (?:fee|cost|price)|what do you charge|what would you charge)\b"
        r"|\bhow much (?:does|do|will|would|should|must) (?:the )?(?:buyer|seller|agent|we|i|they) (?:need to |have to )?pay\b"
        r"|\b(?:what(?:['’]s| is| are)|how much is)\s+(?:(?:the|your|a|my|service)\s+)?"
        r"(?:buyer(?:s|['’]s)?\s+)?"
        r"(?:flat\s+)?(?:buyer[- ]paid\s+)?(?:fee|fees|cost|costs|charge|charges|price|pricing|rate)\b"
        r"|\bwhat does (?:it|this|that|your service) cost\b"
        r"|^(?:cost|price|pricing|fee|fees)[?!.]*$"
        r"|\b(?:cual|cul|cuanto|que)\b.{0,40}\b(?:tarifa|costo|costaria|cobra|cobran|precio)\b",
        text,
    ))


def _sms_is_buyer_cost_concern(value: Any) -> bool:
    text = _sms_rejection_text(value)
    if re.search(r"\bbuyers?\b.{0,35}\b(?:don't|do not|can't|cannot)\s+have\s+(?:that|this)\s+much\b", text):
        return True
    return bool(
        re.search(r"\bbuyer(?:s|'s)?\b", text)
        and re.search(r"\b(?:fee|cost|pays?|paying|offer|price|afford|cash|financ(?:e|ing))\b", text)
        and re.search(
            r"\b(?:concern|worried|worry|hesitant|reluctant|issue|problem|refus\w*|won't|will not|wouldn't|"
            r"would not|can't|cannot|couldn't|could not|don't think|do not think|what if|how|why|"
            r"lower|reduce|factor|affect|deter|discourage|willing|scare|account|confused)\b",
            text,
        )
    )


def _sms_is_failed_provider_experience(value: Any) -> bool:
    text = _sms_rejection_text(value)
    return bool(
        re.search(r"\b(?:processor|negotiator|company|provider|specialist)\b", text)
        and re.search(r"\b(?:last|prior|previous|past|before|used|hired|had|tried)\b", text)
        and re.search(
            r"\b(?:fail\w*|didn't|did not|never|no (?:help|updates|communication)|left me|left us|"
            r"burned|bad|terrible|awful|disappoint\w*|fell apart|doing all|did all)\b",
            text,
        )
    )


def _sms_is_exact_closed_count_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.search(
        r"\b(?:how many|number of|exact count|closed count)\b(?!\s+(?:years|days|weeks|months)\b).{0,100}"
        r"\b(?:short sales?|deals?|files?|transactions?|closings?)\b"
        r"|\bhow many\b(?!\s+(?:years|days|weeks|months)\b).{0,70}\b(?:closed|completed)\b"
        r"|\bhow many\b.{0,20}\b(?:have|has|had|did|do)\s+(?:you|yoni|crisp|your team|the company)"
        r"\s+(?:done|handled|closed|completed)\b",
        text,
    ))


def _sms_is_information_delivery_request(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.search(
        r"\b(?:email|e-mail)\s+(?:me|us|your|the|an?|it|to)\b"
        r"|\bshoot me an email\b"
        r"|\b(?:send|share)\s+(?:me|us)?\s*(?:your|some|more|an?|the)?\s*"
        r"(?:info(?:rmation)?|overview|details|brochure)\b"
        r"|\binfo(?:rmation)?\s+(?:on|about)\s+(?:your\s+)?services?\b",
        text,
    ))


def _sms_is_conditional_call(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.search(
        r"\b(?:before|until)\b.{0,90}\b(?:call|talk|speak|chat)\b"
        r"|\bif\b[^.!?;]{0,120}\b(?:might|may|would|could|consider|open to)\b[^.!?;]{0,60}\b(?:call|talk|speak|chat)\b"
        r"|\b(?:might|maybe|consider(?:ing)?)\b.{0,60}\b(?:call|talk|speak|chat)\b",
        text,
    ))


def _sms_is_urgent_sale_review(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(
        re.search(r"\b(?:auction|foreclosure|sheriff(?:'s)? sale|trustee(?:'s)? sale)\b", text)
        and re.search(
            r"\b(?:today|tomorrow|deadline|scheduled|date|stop|postpone|delay|hold|save|cancel|"
            r"minimum|soon|this week|next week|monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b"
            r"|\b\d{1,2}(?::\d{2})?\s*(?:am|pm)\b|\b\d{1,2}[/-]\d{1,2}\b",
            text,
        )
    )


def _sms_normalize_reaction_text(value: Any) -> str:
    text = re.sub(r"[\u2009\u200a\u200b\u200c\u200d\u2060\ufeff]", " ", str(value or ""))
    return _sms_normalize_whitespace(text).strip(" \t\r\n\"'“”‘’").lower()


def _sms_normalize_reaction_comparison_text(value: Any) -> str:
    normalized = re.sub(r"['‘’]", "", _sms_normalize_reaction_text(value))
    return _sms_normalize_whitespace(re.sub(r"[.,!?;:]+", " ", normalized))


def _sms_extract_reaction_target(value: Any) -> str:
    text = _sms_normalize_whitespace(
        re.sub(r"[\u2009\u200a\u200b\u200c\u200d\u2060\ufeff]", " ", str(value or ""))
    )
    if not text:
        return ""
    coalesced = _sms_extract_coalesced_reaction_targets(text)
    if coalesced:
        first, second = coalesced
        first_compare = _sms_normalize_reaction_comparison_text(first)
        second_compare = _sms_normalize_reaction_comparison_text(second)
        if first_compare and first_compare == second_compare:
            return first
    match = re.match(
        r"^(liked|loved|emphasized|disliked|laughed at|questioned)\s+[\"“]?(.+?)[\"”]?$",
        text,
        re.IGNORECASE,
    )
    if match:
        return _sms_normalize_reaction_text(match.group(2))
    match = re.match(r"^to\s+[\"“]?(.+?)[\"”]?$", text, re.IGNORECASE)
    return _sms_normalize_reaction_text(match.group(1)) if match else ""


def _sms_extract_coalesced_reaction_targets(value: Any) -> tuple[str, str] | None:
    text = _sms_normalize_whitespace(
        re.sub(r"[\u2009\u200a\u200b\u200c\u200d\u2060\ufeff]", " ", str(value or ""))
    )
    match = re.match(
        r"^(liked|loved|emphasized|disliked|laughed at|questioned)\s+[\"“](.+?)[\"”]\s+to\s+[\"“](.+?)[\"”]$",
        text,
        re.IGNORECASE,
    ) or re.match(
        r"^(liked|loved|emphasized|disliked|laughed at|questioned)\s+(.+)\s+(?:thank you|thanks?)\s+to\s+(.+)$",
        text,
        re.IGNORECASE,
    )
    if match:
        return (
            _sms_normalize_reaction_text(match.group(2)),
            _sms_normalize_reaction_text(match.group(3)),
        )
    return None


def _sms_is_reaction_to_last_outbound(inbound_text: Any, row_obj: Dict[str, str]) -> bool:
    target = _sms_extract_reaction_target(inbound_text)
    target = _sms_normalize_reaction_comparison_text(target)
    last_outbound = _sms_normalize_reaction_comparison_text(row_obj.get("last_outbound_text"))
    if target and target == last_outbound:
        return True
    if target and any(
        isinstance(entry, dict)
        and entry.get("role") == "assistant"
        and _sms_normalize_reaction_comparison_text(entry.get("text")) == target
        for entry in _sms_history_array(row_obj.get("history_json"))
    ):
        return True
    raw = _sms_normalize_whitespace(
        re.sub(r"[\u2009\u200a\u200b\u200c\u200d\u2060\ufeff]", " ", str(inbound_text or ""))
    )
    flattened = re.match(
        r"^(liked|loved|emphasized|disliked|laughed at|questioned)\s+(.+)$",
        raw,
        re.IGNORECASE,
    )
    if not flattened:
        return False
    payload = _sms_normalize_reaction_comparison_text(flattened.group(2))
    repeated = re.sub(r"[\W_]", "", payload)
    assistant_texts = [last_outbound] + [
        _sms_normalize_reaction_comparison_text(entry.get("text"))
        for entry in _sms_history_array(row_obj.get("history_json"))
        if isinstance(entry, dict) and entry.get("role") == "assistant"
    ]
    for outbound in assistant_texts:
        key = re.sub(r"[\W_]", "", outbound)
        if len(key) >= 20 and repeated == f"{key}to{key}":
            return True
    return False


def _sms_is_self_directed_followup_courtesy(text: str) -> bool:
    return bool(re.fullmatch(
        r"(?:(?:thanks|thank you)(?: for (?:reaching|reading) out)?[,.! ]+)?"
        r"(?:i'll|i will|we'll|we will) (?:be sure to )?follow up[.! ]*",
        _sms_normalize_whitespace(text).lower().replace("’", "'").replace("‘", "'"),
    ))


def _sms_extract_reaction_suffix(text: str) -> str:
    match = re.match(r"^(?:liked|loved|emphasized|disliked|laughed at|questioned)\s+(.+)$", text, re.I)
    if not match:
        return ""
    payload = match.group(1)
    for separator in re.finditer(r"\s+to\s+", payload, re.I):
        first = payload[:separator.start()]
        rest = payload[separator.end():]
        if len(first) < 20 or len(first.split()) < 4 or not rest.lower().startswith(first.lower()):
            continue
        tail = rest[len(first):]
        if re.search(r'[.!?]["”]?$', first) and re.match(r"\s+\S", tail):
            return tail.strip()
    return ""


def _sms_is_image_reaction_only(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.fullmatch(
        r"(?:(?:liked|loved|laughed at|emphasized|disliked|questioned)\s+|"
        r"reacted(?:\s+with\s+.{1,12})?\s+to\s+)"
        r"(?:an? |the |your )?(?:image|photo|picture|video)"
        r"(?:\s+of\s+(?:the|your|my)\s+(?:listing|property|home|house))?[.!\s]*",
        text,
    ))


def _sms_is_text_reaction_only(value: Any) -> bool:
    text = _sms_normalize_whitespace(value)
    if not re.match(r"^reacted(?:\s+with\s+.{1,12})?\s+to\s+\S", text, re.IGNORECASE):
        return False
    # A transport reaction can quote arbitrary earlier text. Preserve an
    # independent request or opt-out appended after that quoted target.
    return not bool(re.search(
        r'(?:[.!?,;:\u2014-]\s+|["”]\s+|\s+and\s+)(?:can|could|would|will|please|send|tell|what|how|when|where|'
        r'is|are|do|does|i\s+(?:want|need|have)|stop\b|unsubscribe\b|opt\s+out\b)\b',
        text, re.IGNORECASE,
    ))


def _sms_has_business_inbound_context(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(
        re.search(
            r"\b(?:short[ -]?sales?|lender|foreclosure|listing|realtor|real estate|"
            r"property|homeowner|seller|buyer|mortgage|crisp short sales|fee|commission|"
            r"attorney|negotiator|processor|bank|paperwork|offer|approval)\b",
            text,
        )
        or re.search(r"\b(?:can|could|would|will) you (?:help|handle|process|negotiate)\b.{0,60}\b(?:file|deal|sale)\b", text)
        or re.search(r"\b(?:need|want|looking for) help\b.{0,40}\b(?:file|deal|sale)\b", text)
    )


def _sms_is_unrelated_personal(value: Any, row_obj: Dict[str, str]) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if _sms_is_image_reaction_only(text):
        return True
    if _sms_has_business_inbound_context(text):
        return False
    campaign_context = bool(
        row_obj.get("initial_text_sent") or row_obj.get("initial_text")
        or row_obj.get("listing_address")
    ) or any(
        entry.get("role") == "agent"
        and not _sms_is_image_reaction_only(entry.get("text"))
        and _sms_has_business_inbound_context(entry.get("text"))
        for entry in _sms_history_array(row_obj.get("history_json"))
        if isinstance(entry, dict)
    )
    # "Our team" may mean the agent's brokerage in an established campaign.
    if campaign_context and re.search(
        r"\b(?:would like|want|interested|ready|looking)\s+to\s+work\s+with\s+you\b",
        text,
    ):
        return False
    personal_topic = re.search(
        r"\b(?:game|team|season|playoffs?|football|basketball|baseball|soccer|coach|"
        r"teammates?|school|college|graduation|family|vacation|birthday|wedding|"
        r"kids?|children|photo|picture|image)\b", text,
    )
    personal_framing = re.search(
        r"\b(?:remember|miss|back (?:in|when)|those days|good times|"
        r"we (?:played|went|were)|you (?:played|were|looked)|our (?:team|school|family))\b",
        text,
    )
    if personal_topic and personal_framing:
        return True
    return not campaign_context


def _sms_is_self_duplicate_reaction_artifact(value: Any) -> bool:
    raw = _sms_normalize_whitespace(
        re.sub(r"[\u2009\u200a\u200b\u200c\u200d\u2060\ufeff]", " ", str(value or ""))
    )
    match = re.match(
        r"^(liked|loved|emphasized|disliked|laughed at|questioned)\s+(.+)$",
        raw,
        re.IGNORECASE,
    )
    if not match:
        return False
    payload = _sms_normalize_reaction_comparison_text(match.group(2))
    for separator in re.finditer(r"\s+to\s+", payload):
        first = payload[:separator.start()].strip()
        second = payload[separator.end():].strip()
        if len(first) >= 12 and len(first.split()) >= 3 and first == second:
            return True
    return False


def _sms_is_yoni_name_and_number_request(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    patterns = [
        r"\b(?:can|could|would|will)\s+(?:you|u)\s+(?:please\s+)?(?:send|give|text|share)\s+(?:me|us)\s+(?:your|ur)\s+name\b.*\b(?:phone|cell|mobile|number)\b",
        r"\b(?:send|give|text|share)\s+(?:me|us)\s+(?:your|ur)\s+name\b.*\b(?:phone|cell|mobile|number)\b",
        r"\b(?:can|could|may)\s+i\s+(?:get|have)\s+(?:your|ur)\s+name\b.*\b(?:phone|cell|mobile|number)\b",
        r"\bwhat(?:'s| is)\s+(?:your|ur)\s+name\b.*\b(?:phone|cell|mobile|number)\b",
        r"\b(?:your|ur)\s+name\s+and\s+(?:phone\s+)?number\s*\??$",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_final_courtesy(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    text = re.sub(r"[\s.!?\U0001F000-\U0001FAFF\u2600-\u27bf]+$", "", text)
    text = re.sub(r"[^a-z0-9\s]", " ", text)
    text = _sms_normalize_whitespace(text)
    return text in {
        "thx",
        "thanks",
        "thanks yoni",
        "thank you",
        "thank you yoni",
        "thankyou",
        "ok",
        "okay",
        "got it",
        "will do",
        "will do thank you",
        "will do thanks",
        "will do and thank you",
        "will do and thanks",
        "will do thanks for reaching out",
        "sounds good",
        "sounds good thank you",
        "sounds good thanks",
        "appreciate it",
        "thank you so much",
        "thanks so much",
        "ok thank you",
        "okay thank you",
        "thank you i appreciate it",
        "thanks i appreciate it",
        "thank you appreciate it",
        "i understand",
        "understood",
        "makes sense",
        "that makes sense",
    }


def _sms_is_exact_thx_courtesy(value: Any) -> bool:
    return bool(re.fullmatch(r"\s*thx[\s.!?]*", str(value or ""), re.IGNORECASE))


def _sms_is_substantive_followup(value: Any) -> bool:
    raw = _sms_normalize_whitespace(value)
    if not raw or _sms_is_final_courtesy(raw):
        return False
    if "?" in raw:
        return True
    return bool(
        re.search(
            r"^(?:who|what|when|where|why|how|can|could|would|do|does|did|is|are|am|will|should|may)\b"
            r"|\b(?:send|share|email|text)\b.*\b(?:business\s+card|contact\s+card|contact\s+info|information|website|link)\b"
            r"|\b(?:business\s+card|contact\s+card)\b",
            raw.lower(),
        )
    )


def _sms_has_direct_question(value: Any) -> bool:
    raw = _sms_normalize_whitespace(value)
    if not raw:
        return False
    if "?" in raw:
        return True
    return bool(re.search(
        r"^(?:who|what|when|where|why|how|can|could|would|do|does|did|is|are|am|will|should|may)\b"
        r"|\b(?:who|what|when|where|why|how)\s+(?:is|are|do|does|did|can|could|would|will|should)\b"
        r"|\b(?:can|could|would|will|do|does|did|are|is)\s+you\b",
        raw.lower(),
    ))


def _sms_is_closed_not_short_sale(row_obj: Dict[str, str]) -> bool:
    if str(row_obj.get("ai_state") or "").lower() != "done":
        return False
    summary = _sms_normalize_whitespace(row_obj.get("conversation_summary") or "").lower()
    return bool(re.search(r"\bnot (?:actually )?a short sale\b|\bchanged listing\b", summary))


def _sms_is_post_closeout_not_short_sale_continuation(value: Any, row_obj: Dict[str, str]) -> bool:
    if not _sms_is_closed_not_short_sale(row_obj) or _sms_is_substantive_followup(value):
        return False
    text = _sms_normalize_whitespace(value).lower()
    if not text or re.search(r"\b(?:help|call|talk|meet|send|share|email|text|website|link|fee|cost|service|work with)\b", text):
        return False
    patterns = [
        r"\b(?:clone|cloned|copy|copied|duplicate|duplicated|carry|carried)\b.{0,60}\b(?:listing|over|forward|data|field|fields)\b",
        r"\b(?:listing|data|field|fields)\b.{0,60}\b(?:clone|cloned|copy|copied|duplicate|duplicated|carry|carried)\b",
        r"\b(?:typo|mistake|error|incorrect|wrong|syndicat|imported|carried over)\b",
        r"\b(?:it(?:'s| is)|this is|the listing is)\s+(?:a\s+)?(?:probate|estate sale|foreclosure)\b",
        r"\b(?:thanks|thank you)\b.{0,60}\b(?:attention|heads up|letting me know|bringing)\b",
    ]
    return _sms_is_final_courtesy(text) or bool(re.search(r"\bnot (?:actually )?a short sale\b", text)) or any(
        re.search(pattern, text) for pattern in patterns
    )


def _sms_has_previously_covered_context(row_obj: Dict[str, str]) -> bool:
    parts = [
        str(row_obj.get("response_status") or ""),
        str(row_obj.get("conversation_summary") or ""),
    ]
    parts.extend(
        str(entry.get("text") or "")
        for entry in _sms_history_array(row_obj.get("history_json"))
        if isinstance(entry, dict) and entry.get("role") == "agent"
    )
    combined = _sms_normalize_whitespace(" ".join(part for part in parts if part)).lower()
    return bool(
        re.search(
            r"\b(?:already (?:have|has|working with|represented)|have (?:an? |my |our )?(?:negotiator|processor|attorney|lawyer|team|someone|help)|handled|handling (?:it|this|the file)|covered)\b"
            r"|\balready represented\b|\balready handled\b",
            combined,
        )
    )


def _sms_is_current_file_decision_undecided(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    explicit_current_coverage = bool(
        re.search(r"\b(?:already|currently)\s+(?:have|has|working\s+with|represented\s+by)\b", text)
        or re.search(
            r"\b(?:have|has)\s+(?:an?\s+|my\s+|our\s+)?(?:negotiator|processor|attorney|lawyer|team|someone|somebody|help)\b",
            text,
        )
        or re.search(
            r"\b(?:i|we)(?:['\u2019]?m|\s+am|['\u2019]?re|\s+are)\s+(?:currently\s+)?(?:handling|working\s+on)\s+(?:it|this|the\s+file|the\s+short\s+sale)\b",
            text,
        )
        or re.search(r"\b(?:have|has)\s+(?:this|the)\s+(?:one|file|short\s+sale)\s+handled\b", text)
    )
    if explicit_current_coverage:
        return False
    undecided = bool(
        re.search(
            r"\b(?:i|we)\s+(?:have\s+not|haven['\u2019]?t|had\s+not|hadn['\u2019]?t|still\s+have\s+not|still\s+haven['\u2019]?t|not\s+yet)\s+decided\b",
            text,
        )
        or re.search(
            r"\b(?:i|we)(?:['\u2019]?m|\s+am|['\u2019]?re|\s+are)\s+still\s+(?:deciding|considering)\b",
            text,
        )
    )
    current_decision = bool(
        re.search(r"\b(?:which|what)\s+direction\b", text)
        or re.search(r"\bwhat\s+(?:i|we)\s+(?:am|are|should|will|would)\s+(?:going\s+to\s+)?do\b", text)
        or re.search(r"\bhow\s+(?:i|we)\s+(?:am|are|should|will|would)\s+(?:going\s+to\s+)?handle\b", text)
        or re.search(
            r"\bwhether\s+(?:i|we)\s+should\s+(?:handle|manage|proceed|move\s+forward|seek\s+help|get\s+help|use\s+help|work\s+with)\b",
            text,
        )
    )
    return undecided and current_decision


def _sms_current_file_undecided_reply() -> str:
    return (
        "Understood. Crisp can handle the lender paperwork, follow-up, and negotiations on this file "
        "while you keep the listing and client relationship. Would it help to see what I'd need to get started?"
    )


def _sms_is_relationship_only_after_existing_coverage(value: Any, row_obj: Dict[str, str]) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    current_coverage = bool(
        re.search(
            r"\b(?:already (?:have|has|working with|represented)|have (?:an? |my |our )?(?:negotiator|processor|attorney|lawyer|team|someone|help)|handled|handling (?:it|this|the file)|covered)\b"
            r"|\b(?:currently|already)\s+have\s+(?:someone|somebody|a\s+person|a\s+company|a\s+team)\s+(?:helping|assisting|handling|working\s+on)\b"
            r"|\b(?:i|we)(?:['\u2019]?m|\s+am|['\u2019]?re|\s+are)\s+(?:currently\s+)?working\s+with\s+(?:someone|somebody|a\s+person|a\s+company|a\s+team)\b",
            text,
        )
    )
    self_handling_current_file = bool(
        re.search(
            r"\b(?:i|we)(?:['\u2019]?m|\s+am|['\u2019]?re|\s+are)\s+(?:also\s+)?(?:a\s+)?short[- ]sale\s+(?:specialist|negotiator|processor)\b"
            r"|\b(?:i|we)\s+(?:think\s+(?:that\s+)?)?(?:i|we)?\s*(?:can|could)\s+(?:manage|handle)\s+(?:this|the)\s+(?:one|file|short\s+sale)\b",
            text,
        )
    )
    if not text or _sms_is_substantive_followup(text) or (
        not _sms_has_previously_covered_context(row_obj)
        and not current_coverage
        and not self_handling_current_file
    ):
        return False
    patterns = [
        r"\b(?:i|we)(?:['\u2019]?ll| will)\s+(?:keep|save|hold(?:\s+on\s+to|\s+onto))\s+(?:your|ur|you)\s+(?:info|information|contact|number|details)\b",
        r"\b(?:i|we)(?:['\u2019]?ll| will)\s+add\s+(?:you|your\s+(?:info|information|contact|number|details))\s+to\s+(?:my|our)\s+network\b",
        r"\b(?:keep|save|hold(?:\s+on\s+to|\s+onto))\s+(?:your|ur|you)\s+(?:info|information|contact|number|details)\b",
        r"\bkeep\s+(?:me|us)\s+in\s+mind\b",
        r"\bfeel free to\s+(?:keep|save)\s+(?:my|our)\s+(?:info|information|contact|number|details)\b",
    ]
    contingent_future_help = bool(
        re.search(
            r"\bif\b.{0,80}\b(?:something|anything|circumstances?|things?)\b.{0,50}\b(?:happens?|changes?|comes?\s+up)\b"
            r"|\bif\b.{0,80}\b(?:need|want|could\s+use)\b.{0,30}\bhelp\b",
            text,
        )
        and re.search(
            r"\b(?:i|we)(?:['\u2019]?ll|\s+will)\s+(?:definitely\s+)?(?:reach\s+out(?:\s+to\s+you)?|contact\s+you|get\s+back\s+to\s+you|let\s+you\s+know)\b",
            text,
        )
    )
    present_request = bool(
        re.search(r"\b(?:please|can|could|would|will)\s+you\s+(?:help|call|contact|text|email)\b", text)
        or re.search(r"\b(?:need|want|could\s+use)\b.{0,30}\bhelp\b.{0,20}\b(?:now|today|currently|right\s+now)\b", text)
    )
    return any(re.search(pattern, text) for pattern in patterns) or (
        self_handling_current_file and contingent_future_help and not present_request
    )


def _sms_relationship_only_reply(value: Any) -> str:
    text = _sms_normalize_whitespace(value).lower()
    if re.search(r"\b(?:manage|handle)\s+(?:this|the)\s+(?:one|file|short\s+sale)\b", text):
        return "Understood - thanks for letting me know. If anything changes, I'm happy to help."
    if re.search(r"\bkeep\s+(?:me|us)\s+in\s+mind\b", text):
        return "Absolutely - thanks. I'll keep you in mind, too."
    return "Thanks, I appreciate it. Feel free to reach out if a short sale comes up."


def _sms_is_future_buyer_recontact(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or _sms_is_scheduled_callback(text):
        return False
    recontact = re.search(
        r"\b(?:let\s+(?:you|u)\s+know|reach\s+out(?:\s+to\s+(?:you|u))?|contact\s+(?:you|u)|"
        r"get\s+back\s+to\s+(?:you|u)|circle\s+back(?:\s+with\s+(?:you|u))?)\b",
        text,
    )
    future_buyer = re.search(
        r"\b(?:when|once|after|if)\b.{0,60}\b(?:get|got|have|find|found|secure|secured|receive|received)\b"
        r".{0,30}\b(?:a\s+)?buyer\b",
        text,
    )
    present_request = re.search(
        r"\b(?:call|talk|speak|chat|meet|email|send|text)\b.{0,40}\b(?:now|today|tomorrow|this\s+week|next\s+week|"
        r"at\s+\d|after\s+\d|before\s+\d)\b",
        text,
    )
    rejection = re.search(r"\b(?:no\s+thanks?|not\s+interested|do\s+not|don't|dont)\b", text)
    return bool(recontact and future_buyer and not present_request and not rejection)


def _sms_future_buyer_recontact_reply() -> str:
    return "Yes, absolutely. Once you have a buyer, reach out and I can help with the lender side and paperwork."


def _sms_is_future_negotiation_interest(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    openness = re.search(
        r"\b(?:open[- ]?minded|open to|interested|would like|i['’]?d like|would love|i['’]?d love|"
        r"would consider|what you have to say)\b",
        text,
    )
    future = re.search(r"\b(?:future|going forward|down the road|later|next one|stacking up)\b", text)
    service = re.search(
        r"\b(?:negotiations?|short sales?|distressed propert(?:y|ies)|foreclosures?|bank side|lender|"
        r"fees?|charge|pricing|information|info|process(?:es)?)\b",
        text,
    )
    return bool(openness and future and service)


def _sms_future_negotiation_reply(value: Any) -> str:
    text = _sms_normalize_whitespace(value).lower()
    if _sms_is_fee_question(text):
        return "Absolutely. There's no fee to you or the seller; the buyer pays a flat fee at closing only if the deal closes."
    return (
        "Absolutely. I handle the lender paperwork, calls, follow-up, and negotiations through approval. "
        "If you want to compare notes on a future file, I'd be happy to talk."
    )


def _sms_normalize_phone(phone: Any) -> str:
    digits = re.sub(r"\D", "", str(phone or ""))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits


def _sms_column_letter(index: int) -> str:
    letters = ""
    while index > 0:
        index, remainder = divmod(index - 1, 26)
        letters = chr(65 + remainder) + letters
    return letters


def _sms_json(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=True, separators=(",", ":"))
    except Exception:
        return json.dumps({"repr": repr(value)}, ensure_ascii=True)


def _sms_truncate(value: Any, limit: int) -> str:
    text = str(value or "")
    return text[:limit]


def _sms_mask_sensitive(value: Any) -> Any:
    if isinstance(value, dict):
        masked: Dict[str, Any] = {}
        for key, item in value.items():
            if re.search(r"token|key|secret|password|authorization", str(key), re.I):
                masked[key] = "[redacted]"
            else:
                masked[key] = _sms_mask_sensitive(item)
        return masked
    if isinstance(value, list):
        return [_sms_mask_sensitive(item) for item in value]
    return value


def _sms_get_workbook():
    return _retry_gspread_call("open workbook", lambda: gclient.open_by_key(GSHEET_ID))


def _sms_get_or_create_ws(title: str, headers: List[str], rows: str = "1000", cols: str = "12"):
    workbook = _sms_get_workbook()
    try:
        ws = _retry_gspread_call(
            f"open {title} worksheet",
            lambda: workbook.worksheet(title),
        )
    except gspread.WorksheetNotFound:
        ws = _retry_gspread_call(
            f"create {title} worksheet",
            lambda: workbook.add_worksheet(title=title, rows=rows, cols=cols),
        )

    existing = _retry_gspread_call(
        f"read {title} headers",
        lambda: ws.get_all_values(),
    )
    if not existing:
        _retry_gspread_call(
            f"write {title} headers",
            lambda: ws.update(
                f"A1:{_sms_column_letter(len(headers))}1",
                [headers],
                value_input_option="RAW",
            ),
        )
    return ws


def _sms_append_debug(stage: str, details: Optional[Dict[str, Any]] = None) -> None:
    try:
        from sms_diagnostics import emit_sms_diagnostic
        emit_sms_diagnostic(logger, stage, details)
    except Exception:
        logger.error("SMS_DIAGNOSTIC_UNAVAILABLE")


def _sms_read_leads_sheet() -> Tuple[Any, List[str], List[List[str]]]:
    ws = _get_leads_ws()
    rows = _retry_gspread_call("read leads rows", lambda: ws.get_all_values())
    if not rows or not rows[0]:
        raise HTTPException(status_code=500, detail="leads_sheet_missing_headers")
    return ws, [str(header or "").strip() for header in rows[0]], rows


def _sms_header_index(headers: List[str]) -> Dict[str, int]:
    return {name: idx for idx, name in enumerate(headers) if name}


def _sms_row_to_obj(headers: List[str], row: List[str]) -> Dict[str, str]:
    return {
        header: str(row[idx] or "") if idx < len(row) else ""
        for idx, header in enumerate(headers)
        if header
    }


def _sms_update_row_fields(ws, row_idx: int, headers: List[str], updates: Dict[str, Any]) -> None:
    index = _sms_header_index(headers)
    batch = []
    for header, value in updates.items():
        col_idx = index.get(header)
        if col_idx is None:
            continue
        batch.append(
            {
                "range": f"{_sms_column_letter(col_idx + 1)}{row_idx}",
                "values": [[sanitize_external_links_for_sheet(value)]],
            }
        )
    if batch:
        _retry_gspread_call(
            "update sms chatbot row",
            lambda: ws.batch_update(batch, value_input_option="RAW"),
        )


def _sms_find_or_create_row_by_phone(ws, headers: List[str], rows: List[List[str]], phone_raw: str) -> Tuple[int, Dict[str, str]]:
    normalized = _sms_normalize_phone(phone_raw)
    if not normalized:
        raise HTTPException(status_code=400, detail="invalid_phone")

    phone_col = _sms_header_index(headers).get("phone")
    if phone_col is None:
        raise HTTPException(status_code=500, detail="phone_header_missing")

    for row_idx, row in enumerate(rows[1:], start=2):
        if _sms_normalize_phone(row[phone_col] if phone_col < len(row) else "") == normalized:
            return row_idx, _sms_row_to_obj(headers, row)

    row_idx = len(rows) + 1
    blank = [""] * len(headers)
    _retry_gspread_call("append sms chatbot row", lambda: ws.append_row(blank, value_input_option="RAW"))
    updates = {
        "phone": phone_raw,
        "mailshake_status": "N",
        "auto_reply_count": "0",
        "human_override": "FALSE",
        "history_json": "[]",
    }
    _sms_update_row_fields(ws, row_idx, headers, updates)
    obj = {header: "" for header in headers if header}
    obj.update(updates)
    return row_idx, obj


def _sms_history_array(value: Any) -> List[Dict[str, Any]]:
    try:
        parsed = json.loads(str(value or "[]"))
        return parsed if isinstance(parsed, list) else []
    except Exception:
        return []


def _sms_normalize_handled_inbound_text(value: Any) -> str:
    return _sms_normalize_whitespace(value).lower()


def _sms_canonicalize_repeated_complete_inbound_for_dedupe(value: Any) -> str:
    normalized = _sms_normalize_handled_inbound_text(value)
    tokens = normalized.split()
    if len(tokens) < 6:
        return normalized
    for unit_length in range(3, (len(tokens) // 2) + 1):
        if len(tokens) % unit_length:
            continue
        base = tokens[:unit_length]
        if all(token == base[index % unit_length] for index, token in enumerate(tokens)):
            return " ".join(base)
    return normalized


def _sms_history_has_confirmed_reply_after_inbound(row_obj: Dict[str, str], inbound_text: str) -> bool:
    current_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    if not current_text:
        return False

    history = _sms_history_array(row_obj.get("history_json"))
    for index in range(len(history) - 1, -1, -1):
        entry = history[index] if isinstance(history[index], dict) else {}
        if str(entry.get("role") or "").lower() != "agent":
            continue
        if _sms_canonicalize_repeated_complete_inbound_for_dedupe(entry.get("text")) != current_text:
            continue
        return any(
            isinstance(later, dict)
            and str(later.get("role") or "").lower() == "assistant"
            and bool(later.get("receipt_id"))
            and bool(_sms_normalize_whitespace(later.get("text")))
            for later in history[index + 1 :]
        )
    return False


def _sms_is_intentional_no_reply_disposition(row_obj: Dict[str, str], inbound_text: str) -> bool:
    ai_state = str(row_obj.get("ai_state") or "").lower()
    handoff_flag = str(row_obj.get("handoff_flag") or "").upper() == "TRUE"
    human_override = str(row_obj.get("human_override") or "").upper() == "TRUE"
    return bool(
        ai_state == "handoff"
        or handoff_flag
        or (human_override and ai_state != "done")
        or _sms_is_opt_out(inbound_text)
        or _sms_is_final_courtesy(inbound_text)
    )


def _sms_history_has_exact_agent_inbound(row_obj: Dict[str, str], inbound_text: str) -> bool:
    current_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    if not current_text:
        return False
    return any(
        isinstance(entry, dict)
        and str(entry.get("role") or "").lower() == "agent"
        and _sms_canonicalize_repeated_complete_inbound_for_dedupe(entry.get("text")) == current_text
        for entry in _sms_history_array(row_obj.get("history_json"))
    )


def _sms_is_durably_handled_scheduling_replay(row_obj: Dict[str, str], inbound_text: str) -> bool:
    if not (_sms_is_scheduled_callback(inbound_text) or _sms_is_post_handoff_callback_update(row_obj, inbound_text)):
        return False
    callback_requested = str(row_obj.get("callback_requested") or "").lower() == "yes"
    scheduled_callback = str(row_obj.get("call_booking_status") or "").lower() == "scheduled_callback"
    return bool(
        (callback_requested or scheduled_callback)
        and _sms_history_has_exact_agent_inbound(row_obj, inbound_text)
    )


def _sms_is_durable_handled_duplicate(row_obj: Dict[str, str], inbound_text: str) -> bool:
    prior_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(row_obj.get("last_inbound_text"))
    current_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    if not prior_text or prior_text != current_text:
        return False
    if _sms_is_scheduled_callback(inbound_text) or _sms_is_post_handoff_callback_update(row_obj, inbound_text):
        return _sms_is_durably_handled_scheduling_replay(row_obj, inbound_text)
    if _sms_history_has_confirmed_reply_after_inbound(row_obj, inbound_text) or (
        _sms_history_has_exact_agent_inbound(row_obj, inbound_text)
        and _sms_is_intentional_no_reply_disposition(row_obj, inbound_text)
    ):
        return True
    if (
        "?" in str(inbound_text or "")
        or _sms_is_substantive_followup(inbound_text)
        or _sms_is_fee_question(inbound_text)
        or _sms_is_present_service_interest(inbound_text)
        or _sms_is_phone_call_interest(inbound_text)
    ):
        return False
    if str(row_obj.get("ai_state") or "").lower() == "done":
        return True
    if _sms_canonicalize_repeated_complete_inbound_for_dedupe(row_obj.get("response_status")) != current_text:
        return False
    return _sms_history_has_confirmed_reply_after_inbound(row_obj, inbound_text) or _sms_is_intentional_no_reply_disposition(
        row_obj, inbound_text
    )


def _sms_parse_inbound_timestamp(value: Any) -> Optional[datetime]:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        parsed = None
        for date_format in ("%m-%d-%y %H.%M", "%m/%d/%y %H.%M", "%m-%d-%Y %H.%M", "%m/%d/%Y %H.%M"):
            try:
                parsed = datetime.strptime(text, date_format)
                break
            except ValueError:
                continue
        if parsed is None:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _sms_is_recent_duplicate_inbound(row_obj: Dict[str, str], inbound_text: str, received_at: str) -> bool:
    prior_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(row_obj.get("last_inbound_text"))
    current_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    if not prior_text or prior_text != current_text:
        return False
    if _sms_is_substantive_followup(inbound_text) or _sms_is_fee_question(inbound_text):
        return False
    prior_at = _sms_parse_inbound_timestamp(row_obj.get("last_inbound_at") or row_obj.get("last_contact_time"))
    current_at = _sms_parse_inbound_timestamp(received_at)
    if not prior_at or not current_at:
        return False
    return abs((current_at - prior_at).total_seconds()) <= 5 * 60


def _sms_is_recent_handled_coalesced_suffix_replay(
    row_obj: Dict[str, str], inbound_text: str, received_at: str
) -> bool:
    prior_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(row_obj.get("last_inbound_text"))
    current_text = _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    if (
        not prior_text
        or not current_text
        or prior_text == current_text
        or _sms_is_opt_out(inbound_text)
    ):
        return False

    prior_tokens = prior_text.split()
    current_tokens = current_text.split()
    if len(current_tokens) < 3 or len(prior_tokens) <= len(current_tokens):
        return False
    if prior_tokens[-len(current_tokens) :] != current_tokens:
        return False

    prior_at = _sms_parse_inbound_timestamp(row_obj.get("last_inbound_at") or row_obj.get("last_contact_time"))
    current_at = _sms_parse_inbound_timestamp(received_at)
    if not prior_at or not current_at or abs((current_at - prior_at).total_seconds()) > 5 * 60:
        return False

    return _sms_history_has_confirmed_reply_after_inbound(row_obj, prior_text)


def _sms_is_answered_repeated_inbound_question(row_obj: Dict[str, str], inbound_text: str) -> bool:
    if (
        not _sms_is_substantive_followup(inbound_text)
        or _sms_is_scheduled_callback(inbound_text)
        or _sms_is_post_handoff_callback_update(row_obj, inbound_text)
    ):
        return False
    current = _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    if not current:
        return False
    history = _sms_history_array(row_obj.get("history_json"))
    for index, entry in enumerate(history[:-1]):
        if not isinstance(entry, dict) or str(entry.get("role") or "").lower() != "agent":
            continue
        if _sms_canonicalize_repeated_complete_inbound_for_dedupe(entry.get("text")) != current:
            continue
        for later in history[index + 1 :]:
            if not isinstance(later, dict):
                continue
            role = str(later.get("role") or "").lower()
            if role == "agent":
                break
            if role == "assistant" and later.get("receipt_id") and _sms_normalize_whitespace(later.get("text")):
                return True
    return False


def _sms_is_already_reviewed_repeated_question(row_obj: Dict[str, str], inbound_text: str) -> bool:
    return (
        str(row_obj.get("conversation_summary") or "") == "Repeated answered message awaiting manual review"
        and _sms_canonicalize_repeated_complete_inbound_for_dedupe(row_obj.get("response_status"))
        == _sms_canonicalize_repeated_complete_inbound_for_dedupe(inbound_text)
    )


def _sms_append_history(ws, row_idx: int, headers: List[str], row_obj: Dict[str, str], entry: Dict[str, Any]) -> List[Dict[str, Any]]:
    history = _sms_history_array(row_obj.get("history_json"))
    history.append(entry)
    _sms_update_row_fields(ws, row_idx, headers, {"history_json": _sms_json(history)})
    row_obj["history_json"] = _sms_json(history)
    return history


def _sms_count(row_obj: Dict[str, str]) -> int:
    try:
        return int(float(str(row_obj.get("auto_reply_count") or "0").strip()))
    except ValueError:
        return 0


def _sms_decision(
    *,
    reply_text: str = "",
    lead_status: str = "Y",
    conversation_done: bool = False,
    handoff_needed: bool = False,
    needs_review: bool = False,
    block_reply: bool = False,
    reason: str = "",
    call_booking_status: str = "",
    callback_time: str = "",
    handoff_type: str = "",
    alert_needed: bool = False,
    callback_updated: bool = False,
    clear_callback: bool = False,
    preserve_existing_state: bool = False,
    preserve_reply_formatting: bool = False,
    send_reply_before_handoff: bool = False,
    bypass_reply_cap: bool = False,
    response_id: str = "",
    info_email_to: str = "",
    info_email_approval_required: bool = False,
) -> Dict[str, Any]:
    normalized_status = lead_status if lead_status in {"R", "Y", "O", "H"} else "Y"
    if preserve_existing_state and lead_status == "G":
        normalized_status = "G"
    return {
        "reply_text": reply_text,
        "lead_status": normalized_status,
        "conversation_done": conversation_done,
        "handoff_needed": handoff_needed or needs_review or (alert_needed and response_id != "self_initiated_contact_ack"),
        "needs_review": needs_review,
        "block_reply": block_reply,
        "reason": reason,
        "call_booking_status": call_booking_status,
        "callback_time": callback_time,
        "handoff_type": handoff_type,
        "alert_needed": alert_needed,
        "callback_updated": callback_updated,
        "clear_callback": clear_callback,
        "preserve_existing_state": preserve_existing_state,
        "preserve_reply_formatting": preserve_reply_formatting,
        "send_reply_before_handoff": send_reply_before_handoff,
        "bypass_reply_cap": bypass_reply_cap,
        "response_id": response_id,
        "info_email_to": info_email_to,
        "info_email_approval_required": info_email_approval_required,
    }


def _sms_is_terminal_closeout_decision(decision: Dict[str, Any]) -> bool:
    return bool(
        decision.get("conversation_done")
        and decision.get("lead_status") in {"R", "O", "H"}
        and not decision.get("handoff_needed")
        and not decision.get("needs_review")
        and not decision.get("alert_needed")
    )


def _sms_is_automated_routing_notice(text: str) -> bool:
    t = _sms_normalize_whitespace(text).lower()
    if not t:
        return False
    patterns = [
        r"\byour message was sent to\b.*\b(?:agent|broker|realtor|representative)\b",
        r"\b(?:we|i)\s+(?:sent|passed|forwarded|routed)\s+(?:your|this|the)\s+message\s+(?:to|along)\b",
        r"\bmessage\s+(?:sent|forwarded|routed)\s+to\s+(?:a\s+)?(?:redfin\s+)?(?:premier\s+)?agent\b",
        r"\b(?:please\s+)?(?:call|text|contact)\s+\d{3}[-.\s]?\d{3}[-.\s]?\d{4}\s+instead\b",
        r"\bautomated\s+(?:message|notice|notification)\b.*\b(?:agent|broker|routing|forward)\b",
        r"\bredfin\b.*\b(?:premier\s+agent|passed\s+this\s+message|message\s+was\s+sent)\b",
        r"\byou(?:'|’)ve reached\b.*\b(?:different|another|alternate) number (?:for|to) text(?:ing)?\b.*\bwe(?:'|’)ll send you (?:a )?message from that number\b",
        r"\bthis inbox is not monitored\b.*\b(?:call|select|press|option|voicemail|email)\b",
    ]
    return any(re.search(pattern, t) for pattern in patterns) or _sms_is_structured_automated_response(t)


def _sms_is_automated_promotional_sms(text: str) -> bool:
    t = _sms_normalize_whitespace(text).lower()
    if not t or re.search(
        r"\b(?:short[ -]?sale|lender|listing|property|seller|buyer|agent|realtor|real estate)\b", t
    ):
        return False
    subscription_confirmation = re.search(
        r"\b(?:you(?:'|’)ve|you have|you are|you(?:'|’)re)\s+(?:now\s+)?(?:been\s+)?"
        r"(?:successfully\s+)?unsubscribed\b|\byou will no longer receive (?:text|sms|mobile) messages\b|"
        r"\breply\s+start\s+to\s+(?:resubscribe|re-?subscribe|receive messages again)\b",
        t,
    )
    if subscription_confirmation:
        return True
    has_link = re.search(r"\b(?:https?://|www\.|[a-z0-9-]+(?:\.[a-z0-9-]+)+/(?:[a-z0-9/?=&%-]+))", t)
    has_campaign_appeal = re.search(
        r"\b(?:donat(?:e|ion|ions)|fundrais(?:e|ing|er)|rapid response fund|campaign|poll|vote|voting|"
        r"voter registration|register(?:ed)? to vote|volunteer|chipped in|election|ballot)\b",
        t,
    )
    has_bulk_footer = re.search(
        r"\b(?:stop\s*2\s*end|(?:reply\s+)?stop\s+to\s+(?:end|unsubscribe|cancel|opt\s*out))\b", t
    )
    has_text_stop_to_quit_footer = re.search(r"\btext\s+stop\s+to\s+quit\b", t)
    has_sponsored_campaign_footer = re.search(r"\bpaid\s+for\s+by\b", t) and re.search(
        r"\bstop\s*=\s*(?:end|quit)\b", t
    )
    has_known_civic_automation = re.search(
        r"\b(?:fair fight|peachvote(?:\.com)?|didthey\.vote|mvp\.sos\.ga\.gov|voter registration portal)\b",
        t,
    )
    has_small_donation_ask = re.search(
        r"(?:\$\s*(?:1|5|10|15|20|25|50)\b|\b(?:chip in|anything you can spare|small donation|just one dollar)\b)",
        t,
    )
    has_survey_identity = re.search(r"\b(?:web\s+)?surveys?\b", t) and re.search(
        r"\b(?:i\s+am|i['\u2019]?m|this\s+is|we\s+are|we['\u2019]?re|with)\b", t
    )
    has_poll_invitation = re.search(r"\b(?:poll(?:ing)?|survey(?:ing)?)\b", t) and re.search(
        r"\b(?:can|could|would|will)\s+you\b|\banswer\s+(?:a|this|our)\b", t
    )
    has_numbered_choices = re.search(r"\b1\s*[).:\-]?\s*[a-z][\s\S]{0,100}\b2\s*[).:\-]?\s*[a-z]", t)
    has_commercial_service = re.search(
        r"\b(?:tree(?:s)?\s+(?:service|care|removal|trim(?:ming|med)?)|landscap(?:e|ing)|lawn\s+care|"
        r"pressure\s+washing|power\s+washing|pest\s+control|roofing|hvac|plumbing|cleaning\s+service)\b",
        t,
    )
    has_commercial_identity = re.search(
        r"\b(?:this\s+is\s+[a-z][a-z.'-]*(?:\s+in\s+[a-z][a-z.'-]*)?|our\s+(?:crew|team|technicians?)|"
        r"we(?:'|’)re\s+(?:working|servicing)|we\s+are\s+(?:working|servicing)|"
        r"from\s+[a-z][a-z0-9&.' -]*|with\s+[a-z][a-z0-9&.' -]*)\b",
        t,
    )
    has_commercial_pitch = re.search(
        r"\b(?:free\s+(?:quotes?|estimates?)|estimates?|quotes?|schedule|book|call\s+us|"
        r"text\s+us|special|offer|service(?:s)?\s+(?:available|for))\b",
        t,
    )
    return bool(
        has_sponsored_campaign_footer
        or (has_campaign_appeal and has_text_stop_to_quit_footer)
        or (has_campaign_appeal and has_link and (has_bulk_footer or has_small_donation_ask))
        or (has_known_civic_automation and (has_link or has_bulk_footer or has_campaign_appeal))
        or (has_survey_identity and has_poll_invitation and has_numbered_choices)
        or (has_commercial_service and has_commercial_identity and has_commercial_pitch)
    )


_sms_automated_promotional_senders: Dict[str, float] = {}


def _sms_is_automated_promotional_followup(text: str) -> bool:
    normalized = _sms_normalize_whitespace(text).lower()
    return bool(re.fullmatch(
        r"(?:thank you|thanks) for (?:your )?(?:response|support|participation)[.! ]*"
        r"(?:have (?:a )?(?:good|great|nice) day[.! ]*)?",
        normalized,
    ))


def _sms_is_offtopic_commercial_followup(text: str) -> bool:
    t = _sms_normalize_whitespace(text).lower()
    if not t or re.search(
        r"\b(?:short[ -]?sale|lender|listing|property|seller|buyer|agent|realtor|real estate)\b", t
    ):
        return False
    has_service_term = re.search(
        r"\b(?:tree(?:s)?|trim(?:ming|med)?|removal|roof(?:ing)?|solar|pressure washing|"
        r"power washing|landscap(?:e|ing)|lawn care|pest control|hvac|plumb(?:er|ing)|"
        r"cleaning service|gutter)\b",
        t,
    )
    has_followup_ask = re.search(
        r"\b(?:are you looking|do you need|would you like|want us to|can we|how big|"
        r"small,?\s+medium,?\s+large|send (?:us )?a photo|stop by|quote|estimate)\b",
        t,
    )
    return bool(has_service_term and has_followup_ask)


def _sms_remember_automated_promotional_sender(phone: str) -> None:
    normalized = _sms_normalize_phone(phone)
    if normalized:
        _sms_automated_promotional_senders[normalized] = datetime.now(timezone.utc).timestamp()


def _sms_is_recent_automated_promotional_sender(phone: str) -> bool:
    normalized = _sms_normalize_phone(phone)
    marked_at = _sms_automated_promotional_senders.get(normalized, 0.0)
    recent = bool(marked_at and datetime.now(timezone.utc).timestamp() - marked_at <= 7 * 24 * 60 * 60)
    if marked_at and not recent:
        _sms_automated_promotional_senders.pop(normalized, None)
    return recent


def _sms_is_substantive_post_handoff_update(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if (
        not text
        or _sms_is_final_courtesy(text)
        or _sms_is_courtesy_information_acknowledgment(text)
        or _sms_is_unmistakable_terminal_rejection(text)
    ):
        return False
    words = re.findall(r"[a-z0-9@.'+-]+", text)
    return "?" in text or len(words) >= 3 or len(text) >= 18


def _sms_is_structured_automated_response(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    declares_automated_response = re.search(
        r"\b(?:this|it)\s+is\s+(?:(?:an?|the)\s+)?(?:[a-z0-9&.'-]+\s+){0,3}automated\s+response\b",
        text,
    )
    gives_routing_instructions = re.search(
        r"\b(?:to\s+(?:respond|reply)|reply\s+with|start\s+(?:your|the)\s+(?:text|message)\s+with|keywords?)\b",
        text,
    )
    return bool(declares_automated_response and gives_routing_instructions)


def _sms_is_differentiation_question(text: str) -> bool:
    t = _sms_normalize_whitespace(text).lower()
    if not t or not re.search(r"\b(?:how|what|why|different|differs?|compare|compares?|communication|documentation|updates?)\b", t):
        return False
    difference = re.search(r"\b(?:how|what|why)\b.{0,80}\b(?:different|differs?|better|compare|compares?)\b", t) or re.search(
        r"\b(?:different|differs?|better)\b.{0,80}\b(?:than|then|from|with)\b",
        t,
    )
    attorney_comparison = re.search(
        r"\b(?:different|differs?|better|compare|compares?)\b.{0,80}\b(?:than|then|from|with)\b.{0,40}\b(?:attorney|lawyer|law firm)\b",
        t,
    ) or re.search(
        r"\b(?:how|what|why)\b.{0,80}\b(?:different|differs?|better|compare|compares?)\b.{0,80}\b(?:attorney|lawyer|law firm)\b",
        t,
    )
    communication = re.search(r"\b(?:communication|communicat(?:e|ion|ing)|documentation|documents?|paperwork|updates?)\b", t)
    existing_help = _sms_has_existing_coverage(t) or re.search(r"\b(?:theirs?|them|their|my current|our current)\b", t)
    return bool(attorney_comparison or (difference and existing_help) or (difference and communication) or (communication and existing_help))


def _sms_differentiation_question_reply(text: str) -> str:
    t = _sms_normalize_whitespace(text).lower()
    if re.search(r"\b(?:attorney|lawyer|law firm)\b", t):
        return (
            "I'm not an attorney and I don't provide legal advice. I focus on the lender-side short-sale paperwork, "
            "calls, follow-up, and negotiations through approval, and keep you updated throughout the process."
        )
    return (
        "I focus exclusively on the lender-side short-sale work and keep you updated throughout the process. "
        "If that sounds useful, I'm happy to talk through your listing."
    )


def _sms_extract_openai_text(payload: Dict[str, Any]) -> str:
    if isinstance(payload.get("output_text"), str):
        return payload["output_text"]
    for item in payload.get("output", []) or []:
        for content in item.get("content", []) or []:
            text = content.get("text")
            if isinstance(text, str):
                return text
    raise ValueError("Could not extract OpenAI output text")


def _sms_openai_decision(row_obj: Dict[str, str], inbound_text: str) -> Dict[str, Any]:
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not api_key:
        return _sms_decision(
            handoff_needed=True,
            block_reply=True,
            reason="OpenAI API key missing; manual follow-up needed",
        )

    history = _sms_history_array(row_obj.get("history_json"))[-8:]
    system_prompt = (
        "You write short SMS replies as Yoni from Crisp Short Sales. "
        "If the agent asks for a call now, asks whether this is AI/a bot, gives a callback window, "
        "asks for unsupported performance stats, or needs personal handling, set handoff_needed true, block_reply true, and leave reply_text empty. "
        f"For a short-sale timeline question, reply exactly: {SHORT_SALE_TIMELINE_REPLY} "
        "If the same message also asks for a success rate or other unsupported performance statistic, hand it off instead. "
        "A future-only promise to reconnect after securing a buyer is warm future interest, not an existing-client takeover. "
        "If answering a new substantive question would repeat the prior answer, hand it off instead of suppressing the question. "
        "Do not treat a different fee or buyer-cost question as a repetition of the fee amount. "
        f"For the first fee, cost or payment question, answer: {SMS_SPECIFIC_FEE_REPLY} "
        f"For experience, answer: {SMS_EXPERIENCE_REPLY} "
        "Never invent a closed count, success rate, guarantee, buyer acceptance, or owner availability. "
        "A negated refusal such as 'not saying I am not interested' is not a rejection. "
        "Conditional calls or requests to email first are not call consent. "
        "Never claim to have buyers. Document collection and process explanations are allowed. "
        "SERVICE BOUNDARY: Offer short-sale processing only: lender paperwork, calls, follow-up, and negotiations. "
        "You are not a buyer, buyer's agent, appraiser, inspector, showing agent, contractor, or property-access coordinator. "
        "Never ask for lockbox codes, arrange seller access, propose property-visit times, or schedule/reschedule "
        "showings, inspections or appraisal visits, even if an earlier bot reply did so. "
        f"Correct a mistaken role or request for those services with: {SMS_SERVICE_SCOPE_REPLY} "
        f"For buyer requests, answer: {SMS_BUYER_PROVISION_REPLY} "
        "'Reschedule', 'either time works', or 'choose another day' in a property-access thread refers to that visit, "
        "not a phone callback. General lender valuation, appraisal paperwork, processing and cost questions remain in scope. "
        "Genuine requests to discuss our service by phone keep the normal call workflow. "
        "Never claim to market, advertise, promote, or sell the property, manage MLS marketing, "
        "or have a private investor network or targeted buyer outreach. The agent handles property marketing. "
        "How to market, present, explain, or disclose our fee is a buyer-fee disclosure question, not property marketing. "
        "'How would you market that' immediately after a fee answer refers to that fee. "
        f"For that question, answer: {SMS_BUYER_FEE_DISCLOSURE_REPLY} "
        "Do not offer unsolicited materials, or claim email is sent or will be sent without a durable approval request. "
        "Use lead_status H when the agent already has another negotiator, processor, attorney, title company, "
        "company, team, named person, or other outside help on the current file, even when they also politely decline. "
        "Use R for a plain rejection, opt-out, not-a-short-sale correction, or self-handling without outside help. "
        "Keep any reply under 500 characters and casual."
    )
    user_payload = {
        "agent_context": {
            "agent_name": row_obj.get("agent_name", ""),
            "last_name": row_obj.get("last_name", ""),
            "phone": row_obj.get("phone", ""),
            "email": row_obj.get("email", ""),
            "listing_address": row_obj.get("listing_address", ""),
            "city": row_obj.get("city", ""),
            "state": row_obj.get("state", ""),
            "response_status": row_obj.get("response_status", ""),
            "mailshake_status": row_obj.get("mailshake_status", "N"),
        },
        "conversation_history": history,
        "latest_inbound_message": inbound_text,
    }
    request_body = {
        "input": [
            {"role": "system", "content": [{"type": "input_text", "text": system_prompt}]},
            {"role": "user", "content": [{"type": "input_text", "text": _sms_json(user_payload)}]},
        ],
        "text": {
            "format": {
                "type": "json_schema",
                "name": "sms_agent_response",
                "strict": True,
                "schema": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "reply_text": {"type": "string"},
                        "lead_status": {"type": "string", "enum": ["R", "Y", "G", "N", "O", "H"]},
                        "conversation_done": {"type": "boolean"},
                        "handoff_needed": {"type": "boolean"},
                        "needs_review": {"type": "boolean"},
                        "block_reply": {"type": "boolean"},
                        "reason": {"type": "string"},
                    },
                    "required": [
                        "reply_text",
                        "lead_status",
                        "conversation_done",
                        "handoff_needed",
                        "needs_review",
                        "block_reply",
                        "reason",
                    ],
                },
            }
        },
    }
    try:
        for model in (SMS_CHATBOT_OPENAI_MODEL, SMS_CHATBOT_OPENAI_FALLBACK_MODEL):
            response = requests.post(
                "https://api.openai.com/v1/responses",
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                json={**request_body, "model": model},
                timeout=SMS_CHATBOT_OPENAI_TIMEOUT_SECONDS,
            )
            if model != SMS_CHATBOT_OPENAI_MODEL or response.status_code != 404:
                break
            try:
                model_missing = response.json()["error"]["code"] == "model_not_found"
            except (ValueError, KeyError, TypeError):
                model_missing = False
            if not model_missing:
                break
            logger.warning("sms-chatbot: primary model unavailable; using approved fallback")
        if response.status_code < 200 or response.status_code >= 300:
            raise RuntimeError(f"OpenAI API error {response.status_code}: {response.text[:500]}")
        parsed = response.json()
        decision = json.loads(_sms_extract_openai_text(parsed))
        return _sms_decision(
            reply_text=str(decision.get("reply_text") or ""),
            lead_status=str(decision.get("lead_status") or "Y"),
            conversation_done=bool(decision.get("conversation_done")),
            handoff_needed=bool(decision.get("handoff_needed")),
            needs_review=bool(decision.get("needs_review")),
            block_reply=bool(decision.get("block_reply")),
            reason=str(decision.get("reason") or ""),
        )
    except Exception as exc:
        logger.exception("sms-chatbot: OpenAI decision failed")
        return _sms_decision(
            handoff_needed=True,
            block_reply=True,
            reason=f"OpenAI decision failed; manual follow-up needed: {exc}",
        )


def _sms_is_opt_out(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if re.fullmatch(
        r'^reacted(?:\s+with\s+.{1,12})?\s+to\s+.+(?:[.!?,;:\u2014-]\s+|["”]\s+|\s+and\s+)(?:stop|unsubscribe|opt\s+out)[.!?]*',
        text,
    ):
        return True
    patterns = [
        r"^stop[.!?]*$",
        r"^no\s+(?:stop|unsubscribe|opt\s+out)[.!?]*$",
        r"^stop(?:\s*[.!?,;:\u2014-]+\s*|\s+(?!by\b|in\b|at\b|over\b|to\b)).+",
        r"[.!?,;:\u2014-]\s+(?:stop|unsubscribe|opt\s+out)[.!?]*$",
        r"^unsubscribe[.!?]*$",
        r"\b(?:stop|quit|end)\s+(?:texting|messaging|contacting|sms)\b",
        r"\b(?:don't|dont|do not)\s+(?:text|message|contact|sms)\b",
        r"\bremove (?:me|my (?:info|information)|this (?:info|information))\b",
        r"\btake me off\b",
        r"\bopt\s*out\b",
        r"\bwrong number\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_regulatory_legal_notice(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    names_law_or_regulator = re.search(
        r"\b(?:tcpa|telephone consumer protection act|can[\s-]*spam(?: act)?|fcc|ftc|"
        r"federal communications commission|federal trade commission|attorney general)\b",
        text,
    )
    enforcement_claim = re.search(
        r"\b(?:violat(?:e|ed|es|ing|ion)|reported?|complaint|filed?|lawsuit|sue|suing|"
        r"legal action|cease and desist|regulator|regulatory)\b",
        text,
    )
    return bool(names_law_or_regulator and enforcement_claim)


def _sms_is_prior_opt_out_conversation(row_obj: Dict[str, str]) -> bool:
    summary = _sms_normalize_whitespace(row_obj.get("conversation_summary") or "").lower()
    response_status = _sms_normalize_whitespace(row_obj.get("response_status") or "")
    return (
        str(row_obj.get("mailshake_status") or "").upper() == "R"
        and str(row_obj.get("human_override") or "").upper() == "TRUE"
        and ("opt-out" in summary or "stop request" in summary or _sms_is_opt_out(response_status))
    )


def _sms_has_post_opt_out_legal_notice_alert(row_obj: Dict[str, str]) -> bool:
    return "regulatory/legal notice owner alert recorded" in _sms_normalize_whitespace(
        row_obj.get("conversation_summary") or ""
    ).lower()


def _sms_is_clear_post_opt_out_interest(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return (
        _sms_is_information_delivery_request(value)
        or bool(re.search(
            r"\b(?:shoot|send|share|text|email)\s+(?:me|us)\s+(?:the\s+|some\s+|more\s+|your\s+)?(?:info|information|details)\b",
            text,
        ))
        or _sms_is_phone_call_interest(value)
        or _sms_is_present_service_interest(value)
        or _sms_is_scheduled_callback(value)
        or bool(re.search(
            r"\b(?:need|want|would like|could use)\b.{0,50}\b(?:help|assistance)\b",
            text,
        ))
    )


def _sms_has_post_opt_out_interest_alert(row_obj: Dict[str, str]) -> bool:
    return "post-opt-out renewed interest owner alert recorded" in _sms_normalize_whitespace(
        row_obj.get("conversation_summary") or ""
    ).lower()


def _sms_is_client_consultation_interest(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    client_discussion = any(
        re.search(pattern, text)
        for pattern in [
            r"\blet me (?:chat|talk|speak|check|discuss) with (?:my|our|the) client\b",
            r"\b(?:i|we)(?:['\u2019]ll| will) (?:chat|talk|speak|check|discuss) with (?:my|our|the) client\b",
            r"\b(?:run|bring) (?:this|it) (?:past|by) (?:my|our|the) client\b",
        ]
    )
    present_interest = any(
        re.search(pattern, text)
        for pattern in [
            r"\b(?:think|believe|feel)\b.{0,80}\b(?:best|better|helpful)\b.{0,80}\b(?:someone|somebody|you|yoni)\b.{0,80}\b(?:handle|help|assist)\b",
            r"\b(?:think|believe|feel)\b.{0,80}\b(?:someone|somebody|you|yoni)\b.{0,80}\b(?:should|could|can|needs? to|would)\b.{0,40}\b(?:handle|help|assist)\b",
            r"\b(?:need|want|would like|could use)\b.{0,40}\bhelp\b",
        ]
    )
    followup_intent = any(
        re.search(pattern, text)
        for pattern in [
            r"\b(?:i|we)(?:['\u2019]ll| will) get back to you\b",
            r"\b(?:i|we)(?:['\u2019]ll| will) let you know\b",
            r"\b(?:i|we)(?:['\u2019]ll| will) follow up with you\b",
            r"\b(?:circle back|follow up) with you\b",
        ]
    )
    explicit_rejection = any(
        re.search(pattern, text)
        for pattern in [
            r"\bno thanks?\b",
            r"\bnot interested\b",
            r"\b(?:do not|don't|dont) (?:think (?:i|we) )?need (?:any )?(?:help|assistance)\b",
            r"\balready have\b.{0,40}\b(?:someone|somebody|help|negotiator|processor|attorney|title company)\b",
        ]
    )
    return client_discussion and (present_interest or followup_intent) and not explicit_rejection


def _sms_client_consultation_reply() -> str:
    return (
        "That makes sense. I handle the lender paperwork, calls, follow-up, and negotiations through approval, "
        "with no fee to you or the seller. I'm happy to speak with either of you whenever you're ready."
    )


def _sms_extract_scheduled_callback_reference(value: Any, reference_at: Any = None) -> str:
    text = _sms_normalize_whitespace(value)
    text = re.sub(r"\bnot\s+tomorrow\b", " ", text, flags=re.IGNORECASE)
    match = re.search(
        r"\bin\s+(?:a|an|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|\d{1,2})\s+(?:days?|weeks?)(?:['\u2019]?\s+time)?\b"
        r"|\bafter\s+(?:the\s+)?weekend\b"
        r"|\btomorrow\b"
        r"|\bnext\s+week\b"
        r"|\b(?:first|second|third|fourth|last)\s+week\s+(?:of|in)\s+"
        r"(?:january|february|march|april|may|june|july|august|september|october|november|december)\b"
        r"|\b(?:(?:this|next|coming)\s+)?(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b"
        r"|\b(?:january|february|march|april|may|june|july|august|september|october|november|december)\s+"
        r"\d{1,2}(?:st|nd|rd|th)?(?:,\s*\d{4})?\b"
        r"|\b\d{1,2}[/-]\d{1,2}(?:[/-]\d{2,4})?\b",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return ""
    reference = match.group(0)
    relative_match = re.fullmatch(
        r"in\s+(a|an|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|\d{1,2})\s+(days?|weeks?)(?:['\u2019]?\s+time)?",
        reference,
        flags=re.IGNORECASE,
    )
    if relative_match and reference_at is not None:
        parsed = _sms_parse_inbound_timestamp(reference_at)
        if parsed:
            number_words = {
                "a": 1, "an": 1, "one": 1, "two": 2, "three": 3, "four": 4,
                "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9,
                "ten": 10, "eleven": 11, "twelve": 12,
            }
            raw_count = relative_match.group(1).lower()
            count = number_words.get(raw_count, int(raw_count) if raw_count.isdigit() else 0)
            days = count * (7 if relative_match.group(2).lower().startswith("week") else 1)
            due = parsed + timedelta(days=days)
            return f"{due.strftime('%B')} {due.day}, {due.year}"
    qualifier_match = re.search(
        rf"(?:\b(?:morning|afternoon|evening)\b\s+(?:on\s+)?)?{re.escape(reference)}(?:\s+\b(?:morning|afternoon|evening)\b)?",
        text,
        flags=re.IGNORECASE,
    )
    if qualifier_match:
        reference = qualifier_match.group(0)
        before_match = re.match(
            r"\b(morning|afternoon|evening)\b\s+(?:on\s+)?(.+)$",
            reference,
            flags=re.IGNORECASE,
        )
        if before_match:
            reference = f"{before_match.group(2)} {before_match.group(1)}"
    return reference.title()


def _sms_normalize_dotted_callback_clock(text: str) -> str:
    if not re.search(r"\b(?:call|phone|ring|talk|speak|chat|reschedule)\b", text, re.IGNORECASE):
        return text
    return re.sub(
        r"(\b(?:at|after|before|around|about|approximately|by|till|until)\s+)"
        r"(0?[1-9]|1[0-2])\.([0-5]\d)(?![\d%]|\.\d|\s*(?:percent\b|dollars?\b))",
        r"\1\2:\3",
        text,
        flags=re.IGNORECASE,
    )


def _sms_extract_same_day_callback_reference(value: Any) -> str:
    text = _sms_normalize_dotted_callback_clock(_sms_normalize_whitespace(value))
    lower = text.lower()
    if not lower:
        return ""
    if not re.search(
        r"\b(?:call|text|contact|reach out|follow up|get in touch|connect|talk|speak|chat|"
        r"works?|work|fine|ok|okay|available|free|today|this afternoon|this morning|tonight)\b",
        lower,
    ):
        return ""
    match = re.search(
        r"\b(?P<prefix>around|about|approximately|at|after|before|by)?\s*"
        r"(?P<time>(?:\d{3,4}\s*(?:a\.?m\.?|p\.?m\.?|am|pm|a|p))|"
        r"(?:\d{1,2}(?::\d{2})?\s*(?:a\.?m\.?|p\.?m\.?|am|pm|a|p)?))\b"
        r"(?:\s*(?P<suffix>today|this afternoon|this morning|tonight))?",
        lower,
    )
    if not match:
        return ""
    raw_time = _sms_normalize_whitespace(match.group("time"))
    if not raw_time:
        return ""
    compact_candidate = bool(re.fullmatch(
        r"\d{3,4}\s*(?:a\.?m\.?|p\.?m\.?|am|pm|a|p)",
        raw_time,
        flags=re.IGNORECASE,
    ))
    raw_time = _sms_normalize_callback_clock(raw_time) if compact_candidate else raw_time
    if not raw_time:
        return ""
    prefix = _sms_normalize_whitespace(match.group("prefix") or "")
    suffix = _sms_normalize_whitespace(match.group("suffix") or "")
    pieces = []
    if suffix:
        pieces.append(suffix)
    if prefix and prefix != "at":
        pieces.append(prefix)
    pieces.append(raw_time)
    return _sms_normalize_whitespace(" ".join(pieces)).title()


def _sms_normalize_callback_clock(value: Any) -> str:
    raw = _sms_normalize_whitespace(value).lower().replace(".", "")
    match = re.fullmatch(r"(\d{1,4})(?::(\d{2}))?\s*([ap])m?", raw)
    if not match:
        return ""
    hour_digits = match.group(1)
    minutes = match.group(2) or ""
    if not match.group(2) and len(hour_digits) >= 3:
        minutes = hour_digits[-2:]
        hour_digits = hour_digits[:-2]
    hour = int(hour_digits)
    minute = int(minutes or "0")
    if not 1 <= hour <= 12 or not 0 <= minute <= 59:
        return ""
    minute_text = f":{minute:02d}" if minutes else ""
    return f"{hour}{minute_text} {match.group(3).lower()}m"


def _sms_complete_callback_reference(value: Any, reference_at: Any = None) -> str:
    text = _sms_normalize_dotted_callback_clock(_sms_normalize_whitespace(value))
    date = _sms_extract_scheduled_callback_reference(text, reference_at)
    time = re.search(
        r"\b(?:(?:at|after|before|around|about)\s+)?"
        r"(?:(?:\d{3,4}|\d{1,2}(?::\d{2})?)\s*(?:a\.?m\.?|p\.?m\.?)|noon|midnight)\b"
        r"|\b(?:at|after|before|around|about)\s+\d{1,2}(?::\d{2})?\b(?![/-])",
        text,
        re.IGNORECASE,
    )
    zone = re.search(
        r"\b(?:ET|EST|EDT|CT|CST|CDT|MT|MST|MDT|PT|PST|PDT|UTC|GMT|"
        r"Eastern|Central|Mountain|Pacific)(?:\s+(?:Standard|Daylight))?(?:\s+Time)?\b",
        text,
        re.IGNORECASE,
    )
    same_day = re.search(r"\b(?:today|this afternoon|this morning|tonight)\b", text, re.IGNORECASE)
    pieces = [date or (same_day.group(0).title() if same_day else "")]
    if time:
        clock_text = time.group(0)
        qualifier_match = re.match(r"^(at|after|before|around|about)\s+", clock_text, flags=re.IGNORECASE)
        clock_body = re.sub(r"^(?:at|after|before|around|about)\s+", "", clock_text, flags=re.IGNORECASE)
        compact_candidate = bool(re.fullmatch(
            r"\d{3,4}\s*(?:a\.?m\.?|p\.?m\.?)",
            clock_body,
            flags=re.IGNORECASE,
        ))
        compact_clock = (
            _sms_normalize_callback_clock(clock_body)
            if compact_candidate
            else ""
        )
        if compact_candidate:
            qualifier = qualifier_match.group(1) if qualifier_match else ""
            clock_text = (
                f"{qualifier} {compact_clock}"
                if compact_clock and qualifier and qualifier.lower() != "at"
                else compact_clock
            )
        if clock_text:
            if not date and same_day and not re.search(r"[ap]\.?m", clock_text, re.IGNORECASE):
                clock_text = clock_text.title()
            pieces.append(clock_text)
    if zone and (date or time):
        pieces.append(zone.group(0))
    return _sms_normalize_whitespace(" ".join(pieces))


def _sms_is_unavailable_until_callback_reference(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or not _sms_extract_scheduled_callback_reference(text) or _sms_is_scheduled_callback(text):
        return False
    return bool(
        re.search(
            r"\b(?:i(?:['’]?m|\s+am)|we(?:['’]?re|\s+are)|i(?:['’]?ll|\s+will)\s+be|"
            r"we(?:['’]?ll|\s+will)\s+be)\s+(?:out(?:\s+of\s+(?:the\s+)?office)?|away|unavailable)\s+until\b",
            text,
        )
        or re.search(r"\b(?:i|we)\s+(?:won['’]?t|will\s+not)\s+be\s+(?:back|available)\s+until\b", text)
    )


def _sms_is_self_initiated_deferred_contact(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text:
        return False
    currently_unavailable = bool(
        re.search(
            r"\b(?:i(?:['’]?m|\s+am)\s+)?(?:working|busy)(?:\s+right\s+now)?\b"
            r"|\b(?:at|in)\s+(?:my|the)\s+(?:other\s+)?job\b"
            r"|\b(?:on\s+the\s+clock|at\s+work)\b",
            text,
        )
    )
    self_initiated_followup = bool(
        re.search(
            r"\b(?:i|we)(?:['’]?ll|\s+will)?\s+(?:let\s+you\s+know|message\s+you|text\s+you|"
            r"reach\s+out(?:\s+to\s+you)?|contact\s+you|get\s+back\s+to\s+you)\b",
            text,
        )
    )
    promised_self_initiated_followup = bool(
        re.search(
            r"\b(?:i|we)(?:['’]?ll|\s+will)\s+(?:let\s+you\s+know|message\s+you|text\s+you|"
            r"reach\s+out\s+to\s+you|contact\s+you|get\s+back\s+to\s+you)\b",
            text,
        )
        and not re.search(
            r"\b(?:if|unless)\b.{0,50}\b(?:need|want|could use|would like)\b.{0,30}\b(?:help|assistance|services?)\b",
            text,
        )
        and not _sms_is_present_service_interest(text)
    )
    self_initiated_call = bool(
        re.search(
            r"\b(?:i|we)(?:['’]?ll|\s+will)\s+(?:(?:call|phone|ring)\s+you|give\s+you\s+a\s+call)\b",
            text,
        )
        and not re.search(r"\b(?:now|right\s+now|immediately|in\s+(?:a|one)\s+(?:minute|second))\b", text)
        and not re.search(r"\b(?:can\s+use|could\s+use|need|would\s+like)\b.{0,30}\bhelp\b", text)
        and not _sms_is_present_service_interest(text)
    )
    explicit_inbound_callback = bool(
        re.search(r"\b(?:call|text|contact)\s+me\b", text)
        or re.search(r"\b(?:can|could|would|will)\s+you\s+(?:call|text|contact)\b", text)
    )
    return (
        (currently_unavailable and self_initiated_followup)
        or promised_self_initiated_followup
        or self_initiated_call
    ) and not explicit_inbound_callback


def _sms_is_future_callback_while_unavailable_now(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or not _sms_is_scheduled_callback(text):
        return False
    return bool(
        re.search(
            r"\b(?:i(?:['’]?m|\s+am)\s+)?(?:out|away|busy|unavailable)(?:\s+\w+){0,3}\s+(?:right\s+)?now\b",
            text,
        )
        or re.search(
            r"\b(?:i(?:['’]?m|\s+am)\s+)?in\s+(?:class|a\s+class|a\s+meeting|meetings)(?:\s+\w+){0,3}\s+(?:right\s+)?now\b",
            text,
        )
        or re.search(
            r"\b(?:i|we)\s+(?:can(?:not|'?t)|won['’]?t)\s+(?:talk|speak|chat|call)\s+(?:right\s+)?now\b",
            text,
        )
    )


def _sms_resolve_future_callback_reference(value: Any, reference_at: Any = None) -> str:
    reference = _sms_extract_scheduled_callback_reference(value, reference_at)
    if reference.lower() != "tomorrow":
        return _sms_complete_callback_reference(value, reference_at) or reference
    parsed = _sms_parse_inbound_timestamp(reference_at)
    if not parsed:
        return reference
    due = parsed + timedelta(days=1)
    return f"{due.strftime('%B')} {due.day}, {due.year}"


def _sms_available_now_window(row: Dict[str, str], text: str, received_at: Any) -> bool:
    """Mirror the narrow Apps Script priority event for the alternate Tasker endpoint."""
    value = _sms_normalize_whitespace(text).lower().replace("’", "'").rstrip(".!?")
    value = re.sub(r"^(?:yes|sure|ok|okay|yeah|yep)[,!. ]+", "", value)
    value = re.sub(r"[, ]+(?:thanks|please|thank you)$", "", value)
    direct = re.fullmatch(
        r"(?:(?:(?:can|could|would|will) you|you can|feel free to) )?(?:please )?"
        r"(?:(?:call|phone|ring)(?: me)?|give me a call) (?:right )?now"
        r"|(?:i can|we can|can we|let's) (?:talk|speak|chat) (?:right )?now", value,
    )
    span = re.fullmatch(
        r"(?:(?:(?:i'?m|i am) )?(?:free|available)(?: (?:right )?now)? for (?:the )?(?:next )?"
        r"|i have (?:the next )?)([1-9]\d?) (?:minutes?|mins?)(?: (?:right now|now|to talk|for a call))?", value,
    )
    if not direct:
        if not span and not re.fullmatch(
            r"(?:(?:i'?m|i am) )?(?:free|available)(?: (?:to talk|for a call))? (?:right )?now(?: (?:to talk|for a call))?"
            r"|(?:right )?now(?: works(?: for me)?| is good(?: for me)?)?", value,
        ):
            return False
        if (not re.search(r"\b(?:call|talk|speak|chat)\b", row.get("last_outbound_text", ""), re.I)
                and row.get("callback_requested", "").lower() != "yes"):
            return False
    if (not all(str(row.get(key) or "").strip() for key in ("last_message_id", "agent_name", "listing_address"))
            or len(_sms_normalize_phone(row.get("phone"))) != 10
            or _sms_is_closed_marketing_conversation(row) or _sms_is_prior_opt_out_conversation(row)
            or re.search(r"\b(?:do not call|don['’]?t call|email only|text only|opt[- ]?out)\b",
                         f"{row.get('response_status', '')} {row.get('conversation_summary', '')}", re.I)):
        return False
    # Require the original handset timestamp. Never give a replay a new window.
    stamp = str(received_at or "").strip()
    try:
        if re.fullmatch(r"\d{10}(?:\d{3})?", stamp):
            start = int(stamp) / (1000 if len(stamp) == 13 else 1)
        elif re.fullmatch(r"\d{1,2}-\d{1,2}-\d{2} \d{1,2}\.\d{2}", stamp):
            from zoneinfo import ZoneInfo
            start = datetime.strptime(stamp, "%m-%d-%y %H.%M").replace(tzinfo=ZoneInfo("America/New_York")).timestamp()
        else:
            dt = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                return False
            start = dt.timestamp()
    except (ValueError, OverflowError):
        return False
    now = time.time()
    return start <= now and now + SMS_CHATBOT_REPLY_DELAY_SECONDS < start + 60 * (int(span[1]) if span else 10)


def _sms_is_untimed_explicit_callback(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if (
        not text
        or _sms_is_conditional_call(text)
        or _sms_extract_scheduled_callback_reference(text)
        or _sms_extract_same_day_callback_reference(text)
    ):
        return False
    if re.search(r"\bif\b.{0,90}\b(?:need|want|decide|choose|consider)\b.{0,60}\b(?:call|phone)\s+me\b", text):
        return False
    return bool(
        re.search(r"\b(?:please\s+)?(?:call|phone)\s+me\b", text)
        or re.search(r"\b(?:can|could|would|will)\s+you\s+(?:please\s+)?(?:call|phone)\s+me\b", text)
    )


def _sms_is_offer_submission_request(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(
        re.search(r"\b(?:please\s+)?submit\s+(?:an?|the|my|our|your)\s+offer\b", text)
        or re.search(r"\b(?:can|could|will|would)\s+you\s+submit\s+(?:an?|the|my|our|your)\s+offer\b", text)
        or re.search(r"\bsubmit\s+(?:it|this)\s+to\s+(?:the\s+)?(?:seller|listing agent|agent)\b", text)
    )


def _sms_normalized_callback_time(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip()).lower()


def _sms_is_callback_update_timing(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or not (
        _sms_extract_scheduled_callback_reference(text)
        or _sms_extract_same_day_callback_reference(text)
    ):
        return False
    return bool(
        re.search(r"\b(?:would|will|works?|work)\s+(?:be\s+)?(?:better|best|good|fine|ok|okay)\b", text)
        or re.search(r"\b(?:if\s+that\s+works|that\s+works|works\s+for\s+me|works\s+on\s+my\s+end)\b", text)
        or re.search(r"\b(?:push|move|reschedule|switch|change)\b.{0,40}\b(?:to|into|for|on)\b", text)
        or re.search(r"\b(?:focus|aim|target)\b.{0,40}\b(?:for|on)\b", text)
        or re.search(r"\b(?:better|best|good|fine|ok|okay)\b.{0,20}\b(?:on|for)\b", text)
    )


def _sms_is_post_handoff_callback_update(row_obj: Dict[str, str], inbound_text: str) -> bool:
    if _sms_is_property_logistics_request(inbound_text, row_obj):
        return False
    if str(row_obj.get("human_override") or "").upper() != "TRUE":
        return False
    if (
        _sms_is_information_delivery_request(inbound_text)
        or _sms_is_conditional_call(inbound_text)
        or _sms_is_urgent_sale_review(inbound_text)
        or _sms_is_unmistakable_terminal_rejection(inbound_text)
    ):
        return False
    if not (_sms_is_scheduled_callback(inbound_text) or _sms_is_callback_update_timing(inbound_text)):
        return False
    current_state = str(row_obj.get("ai_state") or "").lower()
    current_handoff = str(row_obj.get("handoff_flag") or "").upper() == "TRUE"
    current_booking = str(row_obj.get("call_booking_status") or "").lower()
    return current_state == "handoff" or current_handoff or current_booking in {"scheduled_callback", "interested_no_call"}


def _sms_is_scheduled_callback(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    compact_clock = re.search(r"\b\d{3,4}\s*(?:am|pm)\b", text, flags=re.IGNORECASE)
    if (
        not text
        or (compact_clock and not _sms_normalize_callback_clock(compact_clock.group(0)))
        or _sms_is_conditional_call(text)
        or _sms_is_information_delivery_request(text)
        or _sms_is_self_initiated_deferred_contact(text)
        or not _sms_complete_callback_reference(text)
    ):
        return False
    if re.search(
        r"\b(?:do not|don't|dont)\s+(?:call|text|contact|reach out|follow up|get in touch|connect)\b",
        text,
    ) or re.search(
        r"\bnot\s+(?:(?:this|next|coming)\s+)?(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b",
        text,
    ) or re.search(
        r"\b(?:talk|speak|chat)\s+(?:with|to)\s+(?:(?:the|a|my|our)\s+)?(?:lender|bank|client|seller|buyer)\b",
        text,
    ) or re.search(
        r"\b(?:connect|meet)\s+(?:with|to)\s+(?:(?:the|a|my|our)\s+)?(?:lender|bank|client|seller|buyer)\b",
        text,
    ):
        return False

    # A timestamp by itself, or a reference to when our prior text arrived,
    # is not callback consent. Require explicit spoken-call intent before a
    # date/time can create owner handoff state.
    patterns = [
        r"\b(?:call|phone|ring)\s+me\b",
        r"\b(?:feel free to|please|can you|could you|would you|you can)\s+(?:call|phone|ring)\b",
        r"\b(?:i['’]?ll|i will|we['’]?ll|we will)\s+(?:call|phone|ring)\s+you\b",
        r"\b(?:let['’]?s|lets|can\s+we|could\s+we|would\s+you|can\s+you)\s+(?:set\s+up\s+(?:a\s+)?time\s+to\s+)?(?:talk|speak|chat)\b",
        r"\b(?:i|we)\s+can\s+(?:talk|speak|chat)\b",
        r"\b(?:i['’]?m|i am|we['’]?re|we are)\s+up for (?:a )?(?:call|chat)\b",
        r"\bset\s+up\s+(?:a\s+)?time\s+(?:for\s+us\s+)?to\s+(?:talk|speak|chat)\b",
        r"\b(?:let['’]?s|lets|can\s+we|could\s+we|we\s+can)\s+(?:connect|meet)\s+"
        r"(?:via|on|by)\s+(?:a\s+)?(?:zoom|video)(?:\s+(?:call|meeting))?\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_plain_contact_info_request(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or _sms_is_courtesy_information_acknowledgment(text):
        return False
    patterns = [
        r"\b(?:send|share|give|text)\b.{0,40}\b(?:me|us)\b.{0,20}\b(?:your|ur)\s+(?:contact\s+)?(?:info|information|details|phone|number|email)\b",
        r"\b(?:send|share|give|text)\b.{0,20}\b(?:your|ur)\s+(?:contact\s+)?(?:info|information|details|phone|number|email)\b",
        r"\b(?:can|could|may)\s+i\s+(?:get|have)\b.{0,20}\b(?:your|ur)\s+(?:contact\s+)?(?:info|information|details|phone|number|email)\b",
        r"\bhow\s+(?:can|do)\s+i\s+(?:reach|contact)\s+(?:you|u)\b",
        r"\b(?:your|ur)\s+(?:contact\s+)?(?:info|information|details)\s*\?\s*$",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_caller_initiated_call_offer(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or _sms_is_conditional_call(text):
        return False
    return bool(
        re.search(
            r"\b(?:can|could|may|should)\s+i\s+(?:call|phone|ring|text)\s+(?:you|u)\b"
            r"|\b(?:is|would)\s+it\s+(?:ok|okay|alright|all right)\s+if\s+i\s+"
            r"(?:call|phone|ring|text)\s+(?:you|u)\b",
            text,
        )
    )


def _sms_is_courtesy_information_acknowledgment(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(
        re.search(
            r"^(?:thank(?:s|\s+you)?|i\s+appreciate\s+you)\s+(?:for\s+)?(?:your|the)\s+(?:contact\s+)?(?:info|information|details)[.!]*$",
            text,
        )
    )


def _sms_is_current_listing_crisp_relationship(text: str) -> bool:
    # In a listing thread, first-person "working together on this one" includes the recipient.
    return bool(re.search(
        r"(?:^|[.!;,]\s+)(?:(?:hi|hey) yoni,?\s+)?"
        r"(?:we(?:'re| are| have been|'ve been)|i(?:'m| am| have been|'ve been))\s+"
        r"(?:(?:already|currently)\s+)?working\s+"
        r"(?:together(?:\s+with\s+(?:you|yoni|crisp(?: short sales?)?))?"
        r"|with\s+(?:you|yoni|crisp(?: short sales?)?))\s+on\s+"
        r"(?:this|the same)(?:\s+(?:one|listing|file|property|deal|short[- ]sale))?"
        r"(?=\s*(?:[.!;,]|$))",
        text,
    ))


def _sms_is_existing_crisp_relationship(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    patterns = [
        r"\b(?:i|we)(?:['\u2019]m| am|['\u2019]re| are)?\s+(?:already|currently)\s+(?:work(?:ing)?|set\s*up|signed\s*up|registered)\s+with\s+(?:you|yoni|crisp(?: short sales?)?|kristina|lexi)\b",
        r"\b(?:i|we)(?:['\u2019]m| am|['\u2019]re| are)?\s+(?:already|currently)?\s*work(?:ing)?\s+with\s+(?:kristina|lexi)(?:\s+and\s+(?:kristina|lexi))?\b",
        r"\b(?:i|we)\s+(?:already\s+)?(?:have|use)\s+(?:an?\s+)?(?:active|existing)?\s*crisp(?: short sales?)?\s+(?:portal|account)\b",
        r"\b(?:already|currently)\s+(?:an?\s+)?crisp(?: short sales?)?\s+(?:client|customer)\b",
        r"\b(?:already|currently)\s+(?:an?\s+)?(?:client|customer)\s+(?:of|with)\s+crisp(?: short sales?)?\b",
        r"\b(?:i|we)\s+(?:already|currently)?\s*(?:have|use)\s+(?:yoni|crisp(?: short sales?)?)\s+(?:handling|helping|assisting|working\s+on)\b",
        r"\b(?:included|copied|looped)\s+(?:you|yoni)\s+(?:in|on)\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_open_call_time_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or re.search(
        r"\b(?:do not|don['’]?t|dont)\s+(?:call|talk|speak|chat|connect)\b", text
    ):
        return False
    return bool(
        re.search(
            r"\bwhen\s+(?:is|would be)\s+(?:a\s+)?(?:good|best|convenient)\s+time"
            r"(?:\s+(?:today|tomorrow))?\s+to\s+(?:talk|speak|chat|call|connect)\b",
            text,
        )
        or re.search(
            r"\bwhat\s+time(?:\s+(?:today|tomorrow))?\s+(?:would\s+)?(?:work|works|be\s+(?:good|best|convenient))\b"
            r".{0,40}\b(?:talk|speak|chat|call|connect)\b",
            text,
        )
    )


def _sms_is_phone_call_interest(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if _sms_is_open_call_time_question(text):
        return True
    if _sms_is_conditional_call(text) or _sms_is_information_delivery_request(text):
        return False
    patterns = [
        r"\binterested\b.*\bcall\b",
        r"\bhop\w*\s+on\s+a\s+call\b",
        r"\bwould like to\b.*\bcall\b",
        r"\bwant to\b.*\bcall\b",
        r"\bopen to\b.*\bcall\b",
        r"\bwilling to\b.*\bcall\b",
        r"\blearn more\b.*\bcall\b",
        r"\btalk\b.*\bphone\b",
        r"\bchat\b.*\bphone\b",
        r"\bcall me\b",
        r"\bgive me a call\b",
        r"\bcan we talk\b",
        r"\blet'?s talk\b",
        r"\bquick call\b",
        r"\bplease call me\b",
        r"\bcan you call me\b",
        r"\bcould you call me\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_present_service_interest(value: Any) -> bool:
    text = _sms_rejection_text(value)
    if not text or re.search(r"\b(?:not interested|no thanks?|do not|don't|dont)\b", text):
        return False
    if re.search(r"\b(?:in the future|someday|if i need|if we need|keep (?:you|your|the) (?:in mind|info|information))\b", text):
        return False
    if re.search(
        r"\b(?:would love|want|need|could use)\s+(?:some\s+)?help\b"
        r"|\b(?:interested|open)\s+(?:in|to)\s+(?:what you have to say|a conversation|getting more details|more details|hearing more|learning more)\b",
        text,
    ):
        return True
    if re.search(
        r"\b(?:our|my) team\s+(?:would like|wants?|is interested|is ready)\s+to\s+work\s+with\s+you\b",
        text,
    ):
        return True
    interest = re.search(
        r"\b(?:i(?:['’]?m| am)?|we(?:['’]?re| are)?)\s+(?:am\s+|are\s+)?"
        r"(?:interested|open to|ready to|would like|want|need|could use)\b",
        text,
    )
    service = re.search(
        r"\b(?:your services?|crisp(?: short sales?)?|short sale help|help with (?:this|the|my|our) "
        r"(?:file|listing|short sale)|work with you|learn more|more details|get(?:ting)? more details|"
        r"see how you (?:can|could) help)\b",
        text,
    )
    return bool(interest and service)


def _sms_is_unmistakable_terminal_rejection(value: Any) -> bool:
    text = _sms_rejection_text(value)
    if (
        not text
        or "?" in text
        or _sms_is_scheduled_callback(text)
        or _sms_is_phone_call_interest(text)
        or _sms_is_present_service_interest(text)
        or re.search(r"\b(?:i|we)\s+(?:need|want|would love|could use|can use)\s+(?:some\s+)?help\b", text)
    ):
        return False
    patterns = [
        r"\bno\s*,?\s*thank(?:s|\s+you)?\b",
        r"\bnot interested\b",
        r"\b(?:i|we)\s+(?:do not|don['’]?t|dont)\s+need\s+(?:any\s+)?(?:help|assistance)\b",
        r"\b(?:we(?:'|’)re|we are)\s+all set\b",
        r"\bwe\s+(?:have|got)\s+it\s+covered\b",
        r"\bno\s+(?:buyer|buyers)\s+(?:will|would)\s+(?:go for|accept|agree to|pay)\b",
        r"\b(?:i\s+just\s+)?(?:do not|don['’]?t|dont)\s+think\s+(?:a|the|any)?\s*buyer\s+(?:will|would)\s+(?:go for|accept|agree to|pay)\b",
        r"\b(?:they|a buyer|the buyer|buyers?)\s+(?:aren['’]?t|are not|won['’]?t|will not|isn['’]?t|is not)\s+(?:going to\s+)?(?:pay|go for|accept|agree to)\b",
        r"\b(?:this|that)\s+(?:won['’]?t|will not|isn['’]?t|is not)\s+(?:going to\s+)?work\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_categorical_buyer_fee_rejection(value: Any) -> bool:
    text = _sms_rejection_text(value)
    if (
        not text
        or "?" in text
        or _sms_is_scheduled_callback(text)
        or _sms_is_phone_call_interest(text)
        or _sms_is_present_service_interest(text)
        or re.search(r"\b(?:i|we)\s+(?:need|want|would love|could use|can use)\s+(?:some\s+)?help\b", text)
    ):
        return False
    patterns = [
        r"\bno\s+(?:buyer|buyers)\s+(?:will|would)\s+(?:go for|accept|agree to|pay)\b",
        r"\b(?:i\s+just\s+)?(?:do not|don['’]?t|dont)\s+think\s+(?:a|the|any)?\s*buyer\s+(?:will|would)\s+(?:go for|accept|agree to|pay)\b",
        r"\b(?:they|a buyer|the buyer|buyers?)\s+(?:aren['’]?t|are not|won['’]?t|will not|isn['’]?t|is not)\s+(?:going to\s+)?(?:pay|go for|accept|agree to)\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_company_identity_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    patterns = [
        r"\bwho are you with\b",
        r"\bwhat company\b",
        r"\bwho do you work with\b",
        r"\bwho do you work for\b",
        r"\bare you a mtg broker\b",
        r"\bare you a mortgage broker\b",
        r"\bwith what company\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_is_closed_marketing_conversation(row_obj: Dict[str, str]) -> bool:
    if (
        str(row_obj.get("ai_state") or "").lower() == "active"
        and str(row_obj.get("conversation_summary") or "").startswith(
            "Agent is handling the short sale themselves; gave one"
        )
    ):
        return False
    return (
        str(row_obj.get("ai_state") or "").lower() == "done"
        or str(row_obj.get("call_booking_status") or "").lower() == "closed_no_interest"
        or str(row_obj.get("mailshake_status") or "").upper() in {"R", "H"}
    )


def _sms_is_reinforcing_decline_after_closeout(value: Any, row_obj: Dict[str, str]) -> bool:
    if not _sms_is_closed_marketing_conversation(row_obj):
        return False
    text = _sms_normalize_whitespace(value).lower()
    if (
        not text
        or _sms_is_opt_out(text)
        or _sms_is_substantive_followup(text)
        or _sms_is_fee_question(text)
        or _sms_is_information_delivery_request(text)
        or _sms_is_present_service_interest(text)
        or _sms_is_phone_call_interest(text)
        or _sms_is_client_consultation_interest(text)
        or _sms_is_future_buyer_recontact(text)
        or _sms_is_future_negotiation_interest(text)
    ):
        return False
    last_outbound = str(row_obj.get("last_outbound_text") or "")
    if (
        str(row_obj.get("call_booking_status") or "").lower() == "closed_no_interest"
        and re.fullmatch(
            r"(?:(?:i|we)(?:['’]m)? (?:most )?(?:definitely|certainly|absolutely) will"
            r"|(?:i|we)['’]ll (?:most )?(?:definitely|certainly|absolutely))[.! ]*",
            text,
        )
        and last_outbound
        and any(
            isinstance(entry, dict) and entry.get("role") == "assistant"
            and entry.get("text") == last_outbound and entry.get("receipt_id")
            for entry in _sms_history_array(row_obj.get("history_json"))
        )
    ):
        return True
    return bool(
        _sms_has_existing_coverage(text)
        or _sms_has_decline_or_not_short_sale_clause(text)
        or re.search(r"\b(?:i|we)(?:['’]?ll| will)?\s*(?:certainly|definitely)?\s*keep (?:you|u) posted\b", text)
        or (
            re.search(
                r"\b(?:i|we)(?:['’]?ll| will)?\s*(?:keep|save|hold onto|hang onto)\s+"
                r"(?:your|the|this)\s+(?:number|contact|info|information|details)\b",
                text,
            )
            and re.search(
                r"\b(?:just in case|(?:in|for) the future|for future\b|later on|"
                r"if (?:a |another |any )?(?:short sale|file|listing|deal|need|opportunity)\b.{0,35}\b(?:comes?|arises?|happens?|up))",
                text,
            )
        )
        or re.search(
            r"\b(?:attorneys?|lawyers?|short[- ]sale negotiators?|processors?|teams?|companies?)\b.{0,80}"
            r"\b(?:that\s+)?(?:i|we)\s+(?:already\s+)?(?:use|work\s+with|have)\b",
            text,
        )
        or re.search(
            r"\b(?:i|we)(?:['’]?ve| have)\s+(?:used|worked\s+with)\b.{0,70}\b(?:him|her|them|that\s+(?:team|company|person)|this\s+(?:team|company|person))\b"
            r"|\b(?:used|worked\s+with)\b.{0,50}\b(?:for\s+)?(?:a\s+few|several|many|dozens?|hundreds?|\d+)\b.{0,30}\bshort\s+sales?\b",
            text,
        )
    )


def _sms_is_seller_buyer_representation_only(value: Any) -> bool:
    text = _sms_rejection_text(value)
    both_sides = bool(
        re.search(
            r"\b(?:handling|representing|working|acting)\b.{0,55}\b(?:both\s+)?(?:the\s+)?seller(?:'s)?(?:\s+side)?\b"
            r".{0,30}\b(?:and|&)\b.{0,30}\b(?:the\s+)?buyer(?:'s)?(?:\s+side)?\b",
            text,
        )
        or re.search(
            r"\b(?:handling|representing|working|acting)\b.{0,55}\b(?:both\s+)?(?:the\s+)?buyer(?:'s)?(?:\s+side)?\b"
            r".{0,30}\b(?:and|&)\b.{0,30}\b(?:the\s+)?seller(?:'s)?(?:\s+side)?\b",
            text,
        )
    )
    actual_processor_coverage = re.search(
        r"\b(?:attorney|lawyer|negotiator|processor|short sale specialist|short sale company|someone helping|team handling)\b",
        text,
    )
    return both_sides and not actual_processor_coverage


def _sms_seller_buyer_representation_decision() -> Dict[str, Any]:
    return _sms_decision(
        reply_text=(
            "Got it. I don't represent a buyer or submit offers. I handle the lender-side short-sale paperwork, "
            "follow-up, and negotiations for the listing side. Would that help on this file?"
        ),
        lead_status="Y",
        reason="Distinguished seller and buyer representation from lender-side processor coverage",
    )


def _sms_has_existing_coverage(value: Any) -> bool:
    text = _sms_rejection_text(value)
    if _sms_is_failed_provider_experience(text) or _sms_is_seller_buyer_representation_only(text):
        return False
    return bool(
        re.search(
            r"\b(?:already have|already working with|currently have|have)\b.{0,45}"
            r"\b(?:help|someone|somebody|negotiator|processor|attorney|lawyer|company|team|representation|housing counselor|counselor)\b"
            r"|\b(?:my|our|the)\s+(?:attorney|lawyer|negotiator|housing counselor)\b"
            r"|\b(?:i|we|seller|owner|borrower)\b.{0,30}\b(?:retained|hired|engaged|using|working with)\b"
            r".{0,40}\b(?:attorney|lawyer|negotiator|processor|specialist|company|team|housing counselor)\b"
            r"|\b(?:i|we)\s+have\s+one\s+already\b"
            r"|\b(?:i|we)\s+(?:already\s+)?have\s+[a-z][a-z0-9&.'-]*(?:\s+[a-z][a-z0-9&.'-]*){0,3}\s+"
            r"(?:doing|handling|working\s+on|helping\s+with)\s+(?:it|this|that|the\s+file|the\s+short\s+sale|the\s+process)\b"
            r"|\b(?:handled|covered|under contract)\b",
            text,
        )
    )


def _sms_has_outside_help(value: Any) -> bool:
    text = _sms_rejection_text(value)
    if _sms_is_failed_provider_experience(text) or _sms_is_seller_buyer_representation_only(text):
        return False
    return bool(
        re.search(
            r"\b(?:already have|already working with|currently have|have)\b.{0,45}"
            r"\b(?:help|someone|somebody|negotiator|processor|attorney|lawyer|company|team|representation|housing counselor|counselor)\b"
            r"|\b(?:my|our|the)\s+(?:attorney|lawyer|negotiator|housing counselor)\b"
            r"|\b(?:i|we|seller|owner|borrower)\b.{0,30}\b(?:retained|hired|engaged|using|working with)\b"
            r".{0,40}\b(?:attorney|lawyer|negotiator|processor|specialist|company|team|housing counselor)\b"
            r"|\b(?:i|we)\s+have\s+one\s+already\b"
            r"|\b(?:i|we)\s+(?:already\s+)?have\s+[a-z][a-z0-9&.'-]*(?:\s+[a-z][a-z0-9&.'-]*){0,3}\s+"
            r"(?:doing|handling|working\s+on|helping\s+with)\s+(?:it|this|that|the\s+file|the\s+short\s+sale|the\s+process)\b",
            text,
        )
    )


def _sms_provider_aware_closeout_reply(value: Any) -> str:
    if not _sms_has_decline_or_not_short_sale_clause(value) and (
        _sms_has_existing_coverage(value) or _sms_is_title_company_coverage_rejection(value)
    ):
        return SMS_ALREADY_HAS_HELP_REPLY
    return SMS_STANDARD_CLOSEOUT_REPLY


def _sms_is_listing_status_update(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if (
        not text
        or "?" in text
        or _sms_is_fee_question(text)
        or _sms_is_phone_call_interest(text)
        or _sms_is_present_service_interest(text)
        or _sms_is_scheduled_callback(text)
        or bool(re.search(r"\b(?:need|want|could use|would like)\b.{0,35}\b(?:help|assistance)\b", text))
    ):
        return False
    contract_status = bool(
        re.search(r"\b(?:going|goes|went|is|it's|already)\s+under\s+contract\b", text)
        or re.search(r"\b(?:got|has|have)\s+(?:a\s+)?(?:signed|executed)\s+contract\b", text)
    )
    mls_status = bool(
        re.search(r"\b(?:change|update|correct|mark)\b.{0,45}\b(?:status|mls)\b", text)
        or re.search(r"\bmls\b.{0,45}\b(?:status|pending|under contract)\b", text)
    )
    return contract_status or (mls_status and bool(re.search(r"\b(?:contract|pending|status)\b", text)))


def _sms_is_explicit_voice_message_request(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    voice_artifact = bool(re.search(
        r"\b(?:voice\s*(?:text|note|message|memo)|audio\s*(?:text|note|message|memo)|recorded\s+(?:note|message))\b",
        text,
    ))
    request = bool(
        re.search(r"\b(?:can|could|would|will)\s+you\b.{0,35}\b(?:send|record|leave|text)\b", text)
        or re.search(r"\b(?:please\s+)?(?:send|record|leave|text)\b.{0,35}\b(?:me|us)\b", text)
        or re.search(r"\b(?:i|we)\s+(?:want|would like|need)\b.{0,35}\b(?:voice|audio|recorded)\b", text)
    )
    return voice_artifact and request


def _sms_is_first_file_credit_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.search(
        r"\$\s*1,?000\b"
        r"|\bfirst[- ]file\b.{0,40}\b(?:credit|bonus|incentive)\b"
        r"|\b(?:who|can i|can we|pay|paid|receive|gets?|apply|applied|split)\b.{0,60}\b(?:credit|referral fee|referral payment|bonus|incentive)\b"
        r"|\b(?:credit|referral fee|referral payment|bonus|incentive)\b.{0,60}\b(?:who|agent|broker|seller|buyer|pay|paid|gets?|apply|applied|split|legal|lawful)\b",
        text,
    ))


def _sms_is_title_company_role_confusion(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if "title company" not in text:
        return False
    if re.search(r"\b(?:no thanks?|not interested|do not|don't|dont)\b", text):
        return False
    return bool(
        re.search(
            r"\b(?:already have|have|use|using|work with|working with|working for)\b.{0,50}\btitle company\b"
            r"|\btitle company\b.{0,50}\b(?:if that(?:'s| is) what you mean|is that what you mean|do you mean)\b",
            text,
        )
    )


def _sms_is_title_company_coverage_rejection(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if "title company" not in text or "?" in text:
        return False
    if re.search(r"\b(?:if that(?:'s| is) what you mean|is that what you mean|do you mean)\b", text):
        return False
    return bool(
        re.search(
            r"\b(?:have|use|using|with)\s+(?:a|my|our|the)?\s*title company\b.{0,45}"
            r"\b(?:doing|handling|taking care of|working on)\s+(?:it|this|that|the file|the short sale|the process)\b"
            r"|\btitle company\b.{0,45}\b(?:is\s+)?(?:doing|handling|taking care of|working on)\s+"
            r"(?:it|this|that|the file|the short sale|the process)\b",
            text,
        )
    )


def _sms_title_company_clarification_reply() -> str:
    return (
        "Thanks for clarifying. Crisp isn't a title company. I handle the lender-side short-sale paperwork, calls, "
        "and negotiations through approval, while your title company handles title and closing. "
        "Would that kind of help be useful on this file?"
    )


def _sms_is_compliance_or_licensing_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or _sms_is_company_identity_question(text):
        return False
    if re.search(r"\b(?:attorney|lawyer|legal advice|law firm)\b", text):
        return False
    patterns = [
        r"\bdebt adjust(?:er|or|ment|ing)\b",
        r"\bbanking commission\b",
        r"\b(?:statute|statutory|regulat(?:ion|ory)|compliance)\b",
        r"\b(?:are|r) (?:you|u) licensed\b",
        r"\bdo (?:you|u) (?:have|hold|need) (?:an? )?licen[cs]e\b",
        r"\blicensed (?:in|to operate in|to work in)\b",
        r"\bwhat (?:licen[cs]e|permit|authorization)\b",
    ]
    return any(re.search(pattern, text) for pattern in patterns)


def _sms_has_service_info_request_context(row_obj: Dict[str, str], inbound_text: str) -> bool:
    parts = [inbound_text, row_obj.get("response_status")]
    parts.extend(
        str(entry.get("text") or "")
        for entry in _sms_history_array(row_obj.get("history_json"))
        if isinstance(entry, dict) and str(entry.get("role") or "").lower() == "agent"
    )
    combined = _sms_normalize_whitespace(" ".join(str(part or "") for part in parts)).lower()
    return bool(
        re.search(
            r"\b(?:more\s+)?info(?:rmation)?\s+(?:on|about)\s+(?:your\s+)?services?\b"
            r"|\b(?:what|how)\b.{0,35}\b(?:services?|help|handle|offer)\b",
            combined,
        )
    )


def _sms_service_info_email_acknowledgement(has_email: bool = True, email: str = "") -> str:
    if not has_email or not email:
        return SMS_EMAIL_ADDRESS_REQUEST_REPLY
    return f"Yes, I'll send it to {email} now."


def _sms_send_requested_info_email(row: int, phone: str, email: str, request_id: str) -> None:
    response = requests.post(TASKER_TRANSPORT_HEALTH_URL, json={
        "token": SMS_CHATBOT_ALLOWED_TOKEN, "action": "request_info_email_approval",
        "row": row, "phone": phone, "email": email, "request_id": request_id,
    }, timeout=45)
    response.raise_for_status()
    result = response.json()
    if not result.get("ok") or not result.get("sent_at"):
        raise RuntimeError("Information email send receipt unavailable")


def _sms_has_no_current_short_sale_help(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if not text or re.search(r"\b(?:do not|don['’]?t|dont)\s+need\s+help\b", text):
        return False
    if re.search(r"\b(?:already|currently)\s+(?:have|using|working with)\s+(?:help|someone|anyone|a company|a negotiator)\b", text):
        return False
    return bool(
        re.search(r"\b(?:i|we)\s+(?:do not|don['’]?t|dont)\s+have\s+(?:any\s+)?(?:help|anyone|anybody|someone)\s+(?:helping|handling|working)?\b", text)
        or re.search(r"\b(?:no one|nobody)\s+(?:is\s+)?(?:helping|handling|working)(?:\s+with\s+me)?\b", text)
        or re.search(r"\b(?:i|we)\s+have\s+no\s+(?:help|one|one helping|one handling)\b", text)
    )


def _sms_has_decline_or_not_short_sale_clause(value: Any) -> bool:
    text = _sms_rejection_text(value)
    return bool(
        re.search(
            r"\b(?:no thanks?|not interested|don['’]?t need|do not need|dont need|"
            r"i(?:'|’)m good|we(?:'|’)re good|we are good)\b"
            r"|\b(?:not a short sale|no short sale|isn['’]?t a short sale|"
            r"wasn['’]?t meant to be (?:a )?short sale)\b",
            text,
        )
    )


def _sms_has_self_handling_statement(value: Any) -> bool:
    text = _sms_rejection_text(value).replace("my self", "myself")
    return bool(
        re.search(
            r"\b(?:i(?:\s+am|['’]?m)|we(?:\s+are|['’]?re))\s+"
            r"(?:already\s+|currently\s+)?handling\s+(?:the\s+)?(?:bank|lender)\s+side\b",
            text,
        )
        or re.search(
            r"\b(?:i\s+am|i['’]?m)\s+(?:currently\s+)?handling\s+(?:it|this|that|the\s+file|the\s+listing|the\s+short\s+sale)\b",
            text,
        )
        or re.search(
            r"\bi['’]?ve\b[^.!?]{0,100}\b(?:and\s+)?am\s+(?:currently\s+)?handling\s+"
            r"(?:it|this|that|the\s+file|the\s+listing|the\s+short\s+sale)\b",
            text,
        )
        or re.search(r"\b(?:handling|handle) (?:that part |it |this |the (?:bank|lender) side )?(?:myself|ourselves)\b", text)
        or re.search(r"\b(?:doing|do) (?:it |this )?(?:myself|ourselves)\b", text)
        or re.search(r"\b(?:handle|handling) (?:short sales?|these files) (?:myself|ourselves)\b", text)
        or re.search(r"\b(?:i|we)\s+(?:personally\s+)?(?:handle|manage)\s+(?:all\s+)?(?:my|our|the)?\s*short[- ]sales?\b", text)
        or re.search(r"\b(?:trying|attempting) to handle it\b", text)
        or re.search(
            r"\b(?:i(?:\s+am|['’]?m)?|we(?:\s+are|['’]?re)?)\s+"
            r"(?:currently\s+)?(?:communicating|working|dealing|talking) "
            r"(?:directly )?with (?:the )?(?:bank|lender)\b",
            text,
        )
        or re.search(
            r"\b(?:i|we)\s+(?:personally\s+)?(?:do|handle|manage)\s+"
            r"(?:all\s+(?:the\s+)?|the\s+)?(?:bank|lender|short[- ]sale\s+)?negotiat(?:e|ing|ions?)\b",
            text,
        )
    )


def _sms_is_self_handling_opportunity(value: Any) -> bool:
    text = _sms_rejection_text(value).replace("my self", "myself")
    self_handling = _sms_has_self_handling_statement(text)
    clear_rejection = bool(
        re.search(r"\b(?:no thanks?|not interested|don['’]?t need|do not need|dont need)\b", text)
        or re.search(r"\b(?:thanks?|thank you) for (?:the|your) offer\b", text)
        or re.search(r"\b(?:i am|i['’]?m|we are|we['’]?re) good\b", text)
    )
    substantive = bool(
        _sms_is_fee_question(text)
        or _sms_is_present_service_interest(text)
        or re.search(r"\b(?:interested|open to|might need|may need|could use|want help|call me|talk tomorrow|set up a time)\b", text)
        or "?" in text
    )
    return self_handling and not clear_rejection and not substantive and "not a short sale" not in text


def _sms_compound_coverage_decline_precedence_decision(value: Any) -> Optional[Dict[str, Any]]:
    """Close explicit coverage/self-handling before secondary sales remarks."""
    text = _sms_rejection_text(value).replace("my self", "myself")
    if (
        not text
        or _sms_has_direct_question(text)
        or _sms_is_information_delivery_request(text)
        or _sms_is_present_service_interest(text)
        or re.search(r"\b(?:willing|open|interested)\s+to\s+(?:review|hear|learn)\b", text)
    ):
        return None
    covered = _sms_has_existing_coverage(text)
    self_handled = _sms_has_self_handling_statement(text)
    declined = _sms_has_decline_or_not_short_sale_clause(text) or bool(
        re.search(r"\b(?:thanks?|thank you) anyway\b", text)
    )
    platform_mention = bool(re.search(r"\b(?:equator|short[- ]sale portal|lender portal)\b", text))
    competence_statement = bool(re.search(
        r"\b(?:handling|managing|doing)\s+(?:it|this|the file|the listing|the short sale)\s+"
        r"(?:pretty\s+)?(?:well|fine)\b|\bfamiliarized myself with\b|\bcomfortable (?:using|with)\b",
        text,
    ))
    secondary_sales_remark = bool(re.search(
        r"\b(?:buyers?|bring|find|provide|supply|send|offers?|fee|cost|price|pricing|rate|charge|commission|"
        r"service|services|capability|capabilities)\b",
        text,
    ))
    covered_or_declined_secondary = bool(re.search(r"\b(?:paperwork|negotiat(?:e|ing|ion|ions))\b", text))
    if not (
        (self_handled and secondary_sales_remark)
        or (self_handled and declined and (platform_mention or competence_statement))
        or ((covered or declined) and (secondary_sales_remark or covered_or_declined_secondary))
    ):
        return None
    outside_help = _sms_has_outside_help(text) or _sms_is_title_company_coverage_rejection(text)
    return _sms_decision(
        reply_text=_sms_provider_aware_closeout_reply(text),
        lead_status="H" if outside_help else "R",
        conversation_done=True,
        handoff_needed=False,
        call_booking_status="closed_no_interest",
        clear_callback=True,
        reason="Explicit coverage or self-handling decline outranked secondary buyer, fee, or capability remarks",
    )


def _sms_company_identity_reply(covered: bool = False) -> str:
    if covered:
        return "My company is Crisp Short Sales. Thanks for letting me know you already have help, and good luck with the file."
    return "I'm with Crisp Short Sales. I handle lender-side short-sale processing and negotiations for agents and homeowners."


def _sms_is_fee_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(
        _sms_is_fee_amount_question(text)
        or re.search(r"\b(?:fee|costs?|expenses?|paid|payment|compensat\w*|commission|charge|pricing|price|percentage)\b", text)
        or re.search(r"\b(?:what(?:'s| is)|how much is)\s+(?:your|the)\s+rate\b", text)
        or re.search(r"\b(?:how do you get paid|how are you paid|who pays you|how do you make (?:your )?money)\b", text)
        or re.search(r"\b(?:does|do|will)\s+(?:i|we|you|(?:the\s+)?(?:seller|agent|buyer))\s+pay\b", text)
        or re.search(r"\b(?:tarifa|cuanto cobras|cuanto cuesta|como te pagan|quien paga)\b", text)
    )


def _sms_is_buyer_fee_disclosure_question(value: Any, last_outbound: Any) -> bool:
    text = _sms_rejection_text(value)
    action = (
        re.search(r"\b(?:market(?:ed|ing)?|advertis(?:e|ed|ing)|present(?:ed|ing)?|disclos(?:e|ed|ing|ure)|communicate|word(?:ed|ing)?|position|sell)\b", text)
        or (re.search(r"\bexplain(?:ed|ing)?\b", text) and re.search(r"\b(?:how|buyers?|listing)\b", text))
        or (re.search(r"\b(?:mention(?:ed)?|show(?:n)?|include(?:d)?|put|list(?:ed)?)\b", text)
            and re.search(r"\b(?:buyers?|listing|mls|remarks|offer|up front|upfront)\b", text))
    )
    question = re.search(r"\b(?:how|where|what|should|can|could|would|need to know)\b|\?", text)
    if not action or not question:
        return False
    # An elliptical fee question needs immediate fee context, not old history.
    if re.search(r"\b(?:market|advertise|promote|sell)\s+(?:(?:my|our|the|this|your|her|his|a)\s+)?(?:property|listing|home|house)\b", text):
        return False
    if re.search(r"\b(?:fees?|costs?|charges?|compensation|surcharge)\b|\$\s*5,?000\b", text):
        return True
    previous = _sms_rejection_text(last_outbound)
    return bool(
        re.search(r"\b(?:that|this|it)\b", text)
        and re.search(r"\bbuyer\b", previous)
        and re.search(r"\b(?:fee|cost|charge|paid|pays)\b", previous)
    )


def _sms_is_buyer_fee_wording_request(value: Any) -> bool:
    text = _sms_rejection_text(value)
    asks_for_words = bool(re.search(
        r"\b(?:what (?:verbiage|wording|language)|how should (?:i|we) word|"
        r"what should (?:i|we) (?:put|say|write)|send (?:me|us) (?:the )?(?:verbiage|wording|language))\b",
        text,
    ))
    fee_context = bool(re.search(
        r"\b(?:fees?|costs?|charges?|listing|mls|agent remarks?|contract|purchase contract|offer)\b",
        text,
    ))
    return asks_for_words and fee_context


def _sms_buyer_fee_wording_decision() -> Dict[str, Any]:
    return _sms_decision(
        reply_text=(
            "My fee is $5,000, paid by the buyer at closing only if the deal closes. "
            "I'll have Yoni provide the exact contract or listing wording after I review the details."
        ),
        lead_status="Y",
        handoff_needed=True,
        alert_needed=True,
        send_reply_before_handoff=True,
        handoff_type="FEE DISCLOSURE WORDING REVIEW",
        call_booking_status="interested_no_call",
        reason="Answered supported fee facts and routed exact contract or listing wording to Yoni",
    )


def _sms_is_referral_company_info_request(value: Any) -> bool:
    text = _sms_rejection_text(value)
    referral_context = bool(re.search(
        r"\b(?:colleague|coworker|co-worker|friend|another agent|someone|somebody|referr?al|refer)\b",
        text,
    ))
    company_info_request = bool(
        re.search(
            r"\b(?:send|share|text|give)\b.{0,50}\b(?:company (?:info|information|details)|"
            r"information about (?:your|the) company|website|link|details)\b",
            text,
        )
        or re.search(
            r"\b(?:company (?:info|information|details)|information about (?:your|the) company|website|link)\b"
            r".{0,50}\b(?:send|share|text|give)\b",
            text,
        )
    )
    seeking_help = bool(re.search(
        r"\b(?:looking|searching|needs?|wants?)\b.{0,50}\b(?:short sale|short sales|help|processor|negotiator|company)\b",
        text,
    ))
    return referral_context and company_info_request and seeking_help


def _sms_referral_company_info_decision() -> Dict[str, Any]:
    return _sms_decision(
        reply_text=(
            f"{_sms_company_identity_reply()} https://www.crispshortsales.com\n"
            "You can also find reviews from agents and homeowners on Google."
        ),
        lead_status="Y",
        handoff_needed=True,
        alert_needed=True,
        send_reply_before_handoff=True,
        handoff_type="REFERRAL / COMPANY INFO",
        call_booking_status="interested_no_call",
        reason="Answered a referral company-information request and routed the opportunity to Yoni",
    )


def _sms_is_spanish_language_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(
        re.search(r"\b(?:spanish|espanol|español|espaol)\b", text)
        or re.search(r"\b(?:hablas|habla|hablo)\s+(?:spanish|espanol|español|espaol)\b", text)
    )


def _sms_is_fee_negotiation(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if (
        _sms_is_buyer_cost_concern(text)
        and re.search(r"\b(?:lower|reduce)\b.{0,25}\boffer\b", text)
        and not re.search(r"\b(?:can|could|would|will) you\b.{0,40}\b(?:lower|reduce|discount)\b", text)
    ):
        return False
    mentions_price = bool(re.search(r"\b(?:fee|price|pricing|rate|charge|cost|\$\s*\d|\d{3,5})\b", text))
    asks_concession = bool(
        re.search(r"\b(?:match|beat|lower|reduce|discount|negotiate|counter|concession)\b", text)
        or re.search(r"\b(?:would|will|can|could)\s+you\s+(?:do|charge|take|accept)\b.{0,30}\$?\s*\d", text)
        or re.search(r"\bi\s+(?:made|am making)\s+you\s+an?\s+offer\b", text)
    )
    return mentions_price and asks_concession


def _sms_is_initial_fee_reply(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    compact = re.sub(r"[^a-z0-9]", "", text)
    return "flat fee" in text and "buyer" in text and "closing" in text and "5000" not in compact


def _sms_is_specific_fee_reply(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    if _sms_normalize_whitespace(SMS_SPECIFIC_FEE_REPLY).lower() in text:
        return True
    # Older delivered replies used "closes" without "closing".
    if "i charge a flat fee of $5000 to the buyer, paid only if/when the deal closes." in text:
        return True
    # The initial introduction may contain a 5000 street/unit number, not a fee.
    if "this is yoni kutler with crisp short sales" in text and "are you handling" in text:
        return False
    compact = re.sub(r"[^a-z0-9]", "", text)
    return "5000" in compact and "buyer" in text and "closing" in text


def _sms_fee_decision(row_obj: Dict[str, str], inbound_text: str = "") -> Dict[str, Any]:
    specific_delivered = _sms_has_delivered_response(row_obj, "fee_specific")
    initial_delivered = _sms_has_delivered_response(row_obj, "fee_initial")
    asks_amount = _sms_is_fee_amount_question(inbound_text)
    if _sms_is_buyer_cost_concern(inbound_text) and not asks_amount:
        return _sms_decision(
            reply_text=SMS_BUYER_COST_CONCERN_REPLY,
            response_id="buyer_cost_concern",
            reason="Answered a distinct buyer-cost concern without assuming buyer acceptance",
        )
    if specific_delivered and (asks_amount or not inbound_text):
        return _sms_decision(
            lead_status="Y",
            handoff_needed=True,
            block_reply=True,
            handoff_type="FEE QUESTION FOLLOW-UP",
            reason="Agent repeated the amount question after the delivered $5,000 answer",
        )
    if asks_amount or (initial_delivered and not specific_delivered):
        return _sms_decision(
            reply_text=SMS_SPECIFIC_FEE_REPLY,
            response_id="fee_specific",
            lead_status="Y",
            bypass_reply_cap=initial_delivered and not specific_delivered,
            reason="Answered the explicit amount question with the $5,000 buyer-paid fee",
        )
    first_fee_answer = not specific_delivered and not initial_delivered
    return _sms_decision(
        reply_text=SMS_SPECIFIC_FEE_REPLY if first_fee_answer else (
            "There's no cost to you or the seller, and I don't take anything from your commission. "
            "I charge a flat fee to the buyer at closing, only if the deal closes."
        ),
        response_id="fee_specific" if first_fee_answer else "fee_initial",
        lead_status="Y",
        reason="Explained who pays without treating a different payment question as a repeat",
    )


def _sms_should_bypass_reply_cap_for_first_fee_answer_after_closeout(
    fee_decision: Dict[str, Any], lead_status: str, conversation_done: bool
) -> bool:
    return bool(
        not fee_decision.get("handoff_needed")
        and lead_status == "O"
        and conversation_done
        and (
            _sms_is_initial_fee_reply(fee_decision.get("reply_text"))
            or _sms_is_specific_fee_reply(fee_decision.get("reply_text"))
        )
    )


def _sms_automated_handoff_fee_recovery(row_obj: Dict[str, str], inbound_text: str) -> Optional[Dict[str, Any]]:
    if str(row_obj.get("human_override") or "").upper() != "TRUE":
        return None
    summary = _sms_normalize_whitespace(row_obj.get("conversation_summary") or "").lower()
    if "max replies reached" not in summary and "fee question follow-up" not in summary:
        return None
    if not _sms_is_fee_question(inbound_text) or _sms_is_unmistakable_terminal_rejection(inbound_text):
        return None
    decision = _sms_fee_decision(row_obj)
    return decision if _sms_is_specific_fee_reply(decision.get("reply_text")) else None


def _sms_is_already_approved_closeout(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    has_approval = bool(
        re.search(r"\b(?:i|we)(?:\s+already)?\s+have(?:\s+(?:a|an|the))?\s+(?:short[- ]sale\s+)?approval\b", text)
        or re.search(r"\b(?:short[- ]sale|file|deal)\s+(?:is\s+)?already\s+approved\b", text)
    )
    if not has_approval:
        return False
    return not (
        "?" in text
        or re.search(r"\bbut\b", text)
        or _sms_is_fee_question(text)
        or re.search(r"\b(?:need|want|would like|could use)\s+(?:some\s+)?help\b|\bcan you help\b", text)
        or _sms_is_phone_call_interest(text)
        or _sms_is_present_service_interest(text)
        or _sms_is_scheduled_callback(text)
    )


def _sms_is_speed_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return bool(re.search(
        r"\b(?:how|can|could|do|will|would)\b.{0,50}\b(?:you|crisp|your (?:service|team))\b.{0,60}"
        r"\b(?:speed (?:it|this|that|things|the process) up|speed up|expedit(?:e|ed|ing)|faster|reduce (?:the )?(?:wait|delays?))\b",
        text,
    ))


def _sms_speed_question_reply() -> str:
    return (
        "I help reduce avoidable delays by organizing the lender's required documents and staying on top of follow-up. "
        "The lender still controls review timing. Where is this file getting held up?"
    )


def _sms_is_buyer_provision_question(value: Any) -> bool:
    text = _sms_normalize_whitespace(value).lower()
    return any(re.search(pattern, text) for pattern in [
        r"\b(?:you|u)\s+(?:have|bring|provide|find|supply|bringing|providing|finding|supplying)\s+(?:(?:me|us)\s+)?(?:(?:the|a|any|some|cash|qualified|interested|potential)\s+)*buyers?\b",
        r"\b(?:bring|send|find)\s+(?:me|us)\s+(?:(?:a|some|any|cash|qualified)\s+)*buyers?\b",
        r"\b(?:are\s+you|you(?:'re|\s+are))\s+(?:bringing|providing|finding|supplying)\s+(?:(?:the|a|any|some)\s+)*buyers?\b",
    ])


def _sms_property_scope_signal_text(value: Any) -> str:
    # Paperwork and lender-portal access are processing tasks, not physical visits.
    text = _sms_normalize_whitespace(value).lower().replace("\u2018", "'").replace("\u2019", "'")
    text = re.sub(r"\b(?:appraisal|valuation|inspection)\s+(?:paperwork|documents?|reports?|rebuttals?|appeals?|disputes?|reviews?|process|fees?|costs?)\b", "lender documentation", text)
    text = re.sub(r"\b(?:equator|lender|bank|portal|account)(?:\s+portal)?\s+access(?:\s+codes?)?\b", "lender portal", text)
    return re.sub(r"\baccess(?:\s+codes?)?\s+(?:to|for)\s+(?:the\s+)?(?:equator|lender|bank|portal|account)\b", "lender portal", text)


def _sms_is_direct_property_logistics_request(value: Any) -> bool:
    text = _sms_property_scope_signal_text(value)
    return any(re.search(pattern, text) for pattern in [
        r"\b(?:lock\s*box|key\s*safe|supra|showing\s*time|gate code|access code)\b",
        r"\b(?:let|letting)\s+(?:you|u)\s+in\b",
        r"\b(?:access|entry|keys?)\s+(?:to|for|at)\s+(?:(?:the|this|my|our|your)\s+)?(?:home|house|property|listing)\b",
        r"\b(?:are you|is this|you(?:'re| are))\s+(?:the|an?)\s+(?:appraiser|inspector|showing agent|buyer(?:'s)? agent)\b",
        r"\b(?:your|our)\s+(?:showings?|viewings?|inspections?|appraisals?|property visits?)\b",
        r"\b(?:you|u)\b.{0,45}\b(?:conduct|perform|do|doing|complete|completing|schedule|reschedule|arrange|book)\b.{0,30}\b(?:appraisals?|inspections?|showings?|viewings?|property visits?)\b",
        r"^(?:please\s+)?(?:schedule|reschedule|arrange|book|confirm|cancel)\s+(?:(?:the|a|an|your|our)\s+)?(?:appraisal|inspection|showing|viewing|property visit)\b",
        r"\b(?:you|u)\b.{0,40}\b(?:come|coming|arrive|stop by|meet|show|see|view|visit)\b.{0,30}\b(?:house|home|property|listing)\b",
        r"\b(?:can|will|are)\s+you\b.{0,25}\b(?:come|coming|stop)\s+(?:by|out|over)\b",
        r"\b(?:the\s+)?(?:seller|owner)\b.{0,30}\bmeet\s+you\b(?!\s+(?:by|on|over)\s+(?:the\s+)?phone)",
        r"\byou\b.{0,30}\b(?:appraising|inspecting)\b",
    ])


def _sms_is_property_logistics_request(value: Any, row_obj: Dict[str, str]) -> bool:
    text = _sms_normalize_whitespace(value).lower().replace("\u2018", "'").replace("\u2019", "'")
    if _sms_is_direct_property_logistics_request(text):
        return True
    # Vague follow-ups inherit the property topic, not consent to a phone call.
    reset_topic = r"\b(?:call|phone|talk|speak|fee|cost|paperwork|processing|lender|bank)\b"
    if re.search(reset_topic, text):
        return False
    if not re.search(
        r"\b(?:reschedule|another (?:day|time)|either time|choose|pick|works?|available|not home|aren't home|mustn't be home|"
        r"not responding|aren't responding|tomorrow|monday|tuesday|wednesday|thursday|friday|saturday|sunday|\d{1,2}(?::\d{2})?\s*(?:am|pm))\b", text,
    ):
        return False
    for entry in reversed(_sms_history_array(row_obj.get("history_json"))[-8:]):
        if not isinstance(entry, dict) or str(entry.get("role") or "").lower() != "agent":
            continue
        previous = _sms_normalize_whitespace(entry.get("text")).lower()
        if previous == text:
            continue
        if _sms_is_direct_property_logistics_request(previous):
            return True
        if re.search(reset_topic, previous):
            return False
    outbound = str(row_obj.get("last_outbound_text") or "")
    return outbound == SMS_SERVICE_SCOPE_REPLY or _sms_is_unsupported_property_service_promise(outbound)


def _sms_service_scope_decision(row_obj: Dict[str, str]) -> Dict[str, Any]:
    return _sms_decision(
        reply_text=SMS_SERVICE_SCOPE_REPLY,
        lead_status=str(row_obj.get("mailshake_status") or "Y"),
        preserve_existing_state=True,
        reason="Clarified short-sale-only service scope; no appraisal, property access or showing appointment",
    )


def _sms_is_unsupported_property_service_promise(value: Any) -> bool:
    text = _sms_property_scope_signal_text(value)
    return any(re.search(pattern, text) for pattern in [
        r"\b(?:i|we)(?:'ll| will| can| could| would| am able to)?\s+(?:also\s+)?(?:have|bring|find|supply|send|provide)\s+(?:(?:you|a|the|some|any|cash|qualified)\s+)*buyers?\b",
        r"\b(?:i|we)(?:'ll| will| can| could| would)?\s+(?:also\s+)?(?:handle|conduct|perform|do|schedule|reschedule|arrange|book|confirm|attend)\b[^.!?]{0,90}\b(?:appraisals?|inspections?|showings?|viewings?|property (?:access|visits?)|access|lock\s*box)\b",
        r"\b(?:want me to|let me|happy to)\b[^.!?]{0,100}\b(?:access|lock\s*box|showings?|viewings?|appraisals?|inspections?|property visits?)\b",
        r"\b(?:i|we)(?:'ll| will| can| could| would| am| are|'m|'re)?\s+(?:come|coming|arrive|stop by|meet you|show you)\b[^.!?]{0,60}\b(?:house|home|property|listing)\b",
        r"\b(?:i'm|i am|we are|we're)\s+(?:the|an?|your)\s+(?:appraiser|inspector|buyer(?:'s)? agent)\b",
        r"\b(?:showing|viewing|property visit|appraisal appointment)\s+(?:is|has been)\s+(?:booked|confirmed|scheduled)\b",
        r"\b(?:what(?:'s| is)|send me|give me|need|have)\b[^.!?]{0,30}\b(?:lock\s*box|gate)\s+code\b",
    ])


def _sms_enforce_service_scope(decision: Dict[str, Any], row_obj: Dict[str, str]) -> Dict[str, Any]:
    if not _sms_is_unsupported_property_service_promise(decision.get("reply_text")):
        return decision
    if decision.get("block_reply") or decision.get("handoff_needed") or decision.get("needs_review"):
        return {
            **decision, "reply_text": "", "call_booking_status": "", "callback_time": "",
            "callback_requested": "", "preserve_existing_state": True,
            "reason": "Unsupported property-service promise blocked; existing reply restrictions preserved",
        }
    return _sms_service_scope_decision(row_obj)


def _sms_is_short_sale_process_explanation_question(text: str) -> bool:
    text = _sms_normalize_whitespace(str(text or "").lower())
    return bool(re.search(
        r"\bhow\s+(?:(?:do|can|would|will)\s+)?you\s+(?:work|help|assist)\s+(?:with|on)\s+"
        r"(?:(?:a|the|our|my|this|your)\s+)?short[- ]sales?\b"
        r"|\bhow\s+does\s+(?:(?:your|the|this|a)\s+)?short[- ]sale\s+(?:process|service)\s+work\b"
        r"|\b(?:explain|describe|walk me through)\s+(?:(?:your|the|this|a)\s+)?short[- ]sale\s+(?:process|service)\b",
        text,
    ))


def _sms_question_priority_decision(
    row_obj: Dict[str, str], inbound_text: str, received_at: Any = None
) -> Optional[Dict[str, Any]]:
    text = _sms_rejection_text(inbound_text)
    if _sms_is_buyer_fee_wording_request(text):
        return _sms_buyer_fee_wording_decision()
    if _sms_is_referral_company_info_request(text):
        return _sms_referral_company_info_decision()
    if _sms_is_short_sale_source_question(text):
        return _sms_decision(
            reply_text=_sms_source_challenge_reply(row_obj),
            lead_status="R", conversation_done=True,
            reason="Agent challenged the short-sale premise; apologized and closed out",
        )
    if _sms_is_existing_crisp_relationship(text):
        return _sms_decision(
            lead_status="R", handoff_needed=True, block_reply=True,
            handoff_type="EXISTING CRISP CLIENT",
            reason="Existing Crisp/Yoni relationship; exit marketing and route to Yoni",
        )

    covered = (
        _sms_has_existing_coverage(text)
        or _sms_has_decline_or_not_short_sale_clause(text)
        or _sms_is_closed_marketing_conversation(row_obj)
    )
    provided_email = re.search(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", inbound_text, re.IGNORECASE)
    if _sms_is_information_delivery_request(text) or provided_email:
        target_email = provided_email.group(0) if provided_email else ""
        if not re.fullmatch(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", target_email, re.IGNORECASE):
            target_email = ""
        if not target_email:
            return _sms_decision(
                reply_text=SMS_EMAIL_ADDRESS_REQUEST_REPLY,
                lead_status="O" if covered else "Y",
                call_booking_status="information_requested",
                clear_callback=True,
                reason="Agent requested information by email; collecting the address without call consent",
            )
        # Delivery is performed through the same durable Apps Script sender before
        # this acknowledgement can enter the SMS outbox.
        return _sms_decision(
            reply_text=_sms_service_info_email_acknowledgement(True, target_email),
            lead_status="O" if covered else "Y",
            conversation_done=covered,
            call_booking_status="information_requested",
            clear_callback=True,
            info_email_to=target_email,
            info_email_approval_required=False,
            reason="Information requested by email; send before acknowledging",
        )

    if _sms_is_unsupported_performance_stats_question(text) and not _sms_is_exact_closed_count_question(text):
        return _sms_decision(
            handoff_needed=True, block_reply=True, handoff_type="STATS QUESTION",
            reason="Agent asked for unsupported performance stats; manual follow-up needed",
        )
    if _sms_is_fee_negotiation(text):
        return _sms_decision(
            handoff_needed=True, block_reply=True, handoff_type="FEE NEGOTIATION",
            reason="Agent proposed or requested a pricing concession",
        )

    open_call_time = _sms_is_open_call_time_question(text)
    requests_call = _sms_is_phone_call_interest(text) or _sms_is_scheduled_callback(text)
    if (
        re.search(r"\b(?:fha|hud)\b", text)
        and (_sms_is_fee_question(text) or re.search(r"\bhow you get paid\b", text))
        and (requests_call or open_call_time)
    ):
        reply = ("I'm with Crisp Short Sales. My standard fee is a flat $5,000, "
                 "paid by the buyer at closing only if the sale closes.")
        if re.search(r"\b(?:website|reviews|testimonials?)\b", text):
            reply += " My website is https://www.crispshortsales.com."
        reply += " I can review the FHA/HUD requirements for this file with you on the call."
        if open_call_time:
            reply += " I'd be happy to talk. What time works best for you?"
        callback = "" if open_call_time else _sms_complete_callback_reference(inbound_text, received_at)
        return _sms_decision(
            reply_text=reply, lead_status="Y", handoff_needed=True, send_reply_before_handoff=True,
            handoff_type="HOT LEAD - FEE AND CALL INTEREST", response_id="fee_specific",
            call_booking_status="scheduled_callback" if callback else "interested_no_call",
            callback_time=callback, clear_callback=open_call_time,
            reason="Answered standard fee and routed file-specific loan requirements",
        )

    buyer_concern = _sms_is_buyer_cost_concern(text)
    fee_disclosure = _sms_is_buyer_fee_disclosure_question(text, row_obj.get("last_outbound_text"))
    flags = {
        "speed": _sms_is_speed_question(text),
        "fee": _sms_is_fee_question(text) and (not (buyer_concern or fee_disclosure) or _sms_is_fee_amount_question(text)),
        "documents": bool(re.search(
            r"\bwho\s+(?:collects?|gathers?|gets?|organizes?|handles?)\b.{0,80}\b(?:documents?|docs?|paperwork|package)\b"
            r"|\b(?:do|will|would|can|could)\s+you\s+(?:collect|gather|get|organize|handle)\b.{0,80}\b(?:documents?|docs?|paperwork|package)\b"
            r"|\bwho\s+is\s+responsible\s+for\b.{0,80}\b(?:documents?|docs?|paperwork|package)\b", text,
        )),
        "help": _sms_is_short_sale_process_explanation_question(text) or _sms_compound_service_request_flags(text)["scope"] or bool(re.search(
            r"\b(?:how do you help|how can you help|what do you do|what exactly do you do|what do you handle|"
            r"how does (?:this|that|it) work|what does (?:this|that|the service|your service) look like|"
            r"what are you offering|what kind of help|what (?:are|is) your services?|explain (?:some )?more details?|"
            r"willing to (?:review|hear) what you (?:have to offer|offer|do))\b", text,
        )),
        "local": bool(re.search(
            r"\b(?:are you local|where are you located|where r u located|where are you based|based in|local to)\b"
            r"|\b(?:do|can|could|will|would)\s+(?:you|u)\s+(?:(?:also|still)\s+)?(?:service|serve|cover|work in)\s+(?:the state of\s+)?(?:alabama|alaska|arizona|arkansas|california|colorado|connecticut|delaware|florida|georgia|hawaii|idaho|illinois|indiana|iowa|kansas|kentucky|louisiana|maine|maryland|massachusetts|michigan|minnesota|mississippi|missouri|montana|nebraska|nevada|new hampshire|new jersey|new mexico|new york|north carolina|north dakota|ohio|oklahoma|oregon|pennsylvania|rhode island|south carolina|south dakota|tennessee|texas|utah|vermont|virginia|washington|west virginia|wisconsin|wyoming|district of columbia|dc|al|ak|az|ar|ca|co|ct|de|fl|ga|hi|id|il|in|ia|ks|ky|la|me|md|ma|mi|mn|ms|mo|mt|ne|nv|nh|nj|nm|ny|nc|nd|oh|ok|or|pa|ri|sc|sd|tn|tx|ut|vt|va|wa|wv|wi|wy|nationwide|all states)\b", text,
        )),
        "company": _sms_is_company_identity_question(text),
        "website": bool(re.search(r"\b(?:website|brochure|flyer|flier|one[- ]?pager|reviews|testimonials?|check out your company)\b", text)),
        "contact_card": bool(re.search(r"\b(?:business card|contact card|vcard)\b", text)),
        "contact_info": _sms_is_plain_contact_info_request(text) and not bool(
            re.search(r"\b(?:business card|contact card|vcard)\b", text)
        ),
        "experience": bool(re.search(
            r"\b(?:how long|how many years|experience|track record)\b.{0,80}\b(?:short sales?|doing this|handled|business|been doing)\b"
            r"|\b(?:what(?:'s| is) )?your track record\b", text,
        )),
        "closed_count": _sms_is_exact_closed_count_question(text),
        "timeline": _sms_is_short_sale_timeline_question(text),
        "number": bool(re.search(r"\b(?:best|good|right)\s+number\b|\b(?:call|reach|text)\s+you\s+(?:at|on)\s+this\s+number\b", text)),
        "credential": bool(re.search(r"\b(?:are you|you are|r u)\s+(?:licensed\s+as\s+)?(?:an?\s+)?(?:attorney|lawyer)\b|\bdo you provide legal advice\b", text)),
        "negotiator": bool(re.search(r"\b(?:are you|so you are|so a|r u)\s+(?:an?\s+)?(?:short sale\s+)?negotiator\b", text)),
        "language": _sms_is_spanish_language_question(text),
        "different": _sms_is_differentiation_question(text),
        "buyer_provision": _sms_is_buyer_provision_question(text),
        "buyer_concern": buyer_concern and not fee_disclosure,
        "fee_disclosure": fee_disclosure,
        "failed_provider": _sms_is_failed_provider_experience(text),
        "equator": bool(re.search(r"\bequator\b", text)),
    }
    if flags["speed"] or flags["documents"]:
        flags["help"] = False
    matched = [name for name, enabled in flags.items() if enabled]
    if not matched:
        return None
    interested = _sms_is_present_service_interest(text)
    status = "O" if covered and not interested else "Y"
    open_call_time_question = _sms_is_open_call_time_question(text)
    requests_call = _sms_is_phone_call_interest(text) or _sms_is_scheduled_callback(text)
    call_now = bool(re.search(r"\b(?:free|available)\s+(?:right\s+)?now\b|\bcall me\s+(?:right\s+)?now\b", text)) and not _sms_is_conditional_call(text)
    fee_decision = _sms_fee_decision(row_obj, inbound_text) if flags["fee"] else None
    if fee_decision and fee_decision.get("handoff_needed"):
        return fee_decision

    replies = {
        "speed": _sms_speed_question_reply(),
        "documents": "I help collect and organize the lender-required short-sale documents, submit the package, and handle the lender follow-up. If you want, I can walk you through the document checklist on a quick call.",
        "help": "I handle the lender side of the short sale, including the paperwork, calls, follow-up, and negotiations through approval. It takes that work off your plate so you can focus on the listing and client.",
        "local": "I'm based in Atlanta and work nationwide. The lender-side short sale work is handled remotely.",
        "company": _sms_company_identity_reply(),
        "website": "https://www.crispshortsales.com. You can also find reviews from agents and homeowners on Google.",
        "contact_card": YONI_CONTACT_CARD_REPLY,
        "contact_info": (
            "My name is Yoni Kutler. You can call or text me at 404-300-9526, "
            "or email me at yoni@crispshortsales.com."
        ),
        "experience": SMS_EXPERIENCE_REPLY,
        "closed_count": (
            f"I've completed {SMS_VERIFIED_CLOSED_COUNT} short sales."
            if SMS_VERIFIED_CLOSED_COUNT > 0 else SMS_CLOSED_COUNT_REPLY
        ),
        "timeline": SHORT_SALE_TIMELINE_REPLY,
        "number": "Yes, this number is great - call or text anytime. Thanks!",
        "credential": "No, I'm not an attorney. I handle short-sale processing and lender negotiations; I don't provide legal advice.",
        "negotiator": "Yes, in essence. I handle the short-sale process and lender negotiations. Happy to answer any questions on a quick call.",
        "language": "No, I'm sorry, I don't speak Spanish, but I'd still be happy to help in English.",
        "different": _sms_differentiation_question_reply(text),
        "buyer_provision": SMS_BUYER_PROVISION_REPLY,
        "buyer_concern": SMS_BUYER_COST_CONCERN_REPLY,
        "fee_disclosure": SMS_BUYER_FEE_DISCLOSURE_REPLY,
        "failed_provider": SMS_FAILED_PROVIDER_REPLY,
        "equator": EQUATOR_PORTAL_REPLY,
        "fee": str((fee_decision or {}).get("reply_text") or ""),
    }
    if len(matched) > 1:
        replies["company"] = "I'm with Crisp Short Sales."
        replies["help"] = "I handle the lender-side paperwork, calls, follow-up, and negotiations through approval."
        replies["documents"] = "I help collect and organize the lender-required short-sale documents, submit the package, and handle the lender follow-up."
        if flags["experience"] and flags["closed_count"]:
            replies["experience"] = SMS_EXPERIENCE_REPLY.split(" I'd be happy")[0]
    answers = [
        replies[key] for key in matched
        if key != "closed_count" and not (flags["closed_count"] and key == "experience") and replies.get(key)
    ]
    if flags["fee"] and flags["timeline"] and _sms_is_fee_amount_question(inbound_text):
        fee_index = next((index for index, answer in enumerate(answers) if answer == replies["fee"]), -1)
        if fee_index >= 0:
            answers.insert(fee_index + 1, "The fee does not increase if the short-sale negotiation takes longer.")
    if flags["closed_count"]:
        answers.append(replies["closed_count"])
    if open_call_time_question:
        answers.append("I'd be happy to talk. What time works best for you?")
    unverified_closed_count = flags["closed_count"] and SMS_VERIFIED_CLOSED_COUNT <= 0
    handoff = unverified_closed_count or requests_call or call_now or flags["different"] or (flags["fee"] and interested)
    callback = (
        _sms_complete_callback_reference(inbound_text, received_at)
        if requests_call and not open_call_time_question else ""
    )
    result = _sms_decision(
        reply_text=" ".join(answers),
        lead_status="Y" if requests_call or call_now or flags["different"] else status,
        conversation_done=status == "O" and not handoff,
        handoff_needed=handoff,
        send_reply_before_handoff=handoff,
        alert_needed=flags["different"],
        handoff_type=("STATS QUESTION" if unverified_closed_count else (
            "SCHEDULED CALLBACK" if callback else (
                "HOT LEAD - DIFFERENTIATION QUESTION" if flags["different"] else (
                    "HOT LEAD - FEE AND CALL INTEREST" if flags["fee"] else "CALL REQUESTED"
                )
            )
        )) if handoff else "",
        call_booking_status=("scheduled_callback" if callback else (
            "call_now" if call_now else ("interested_no_call" if open_call_time_question else "")
        )),
        callback_time=callback,
        clear_callback=open_call_time_question,
        bypass_reply_cap=not handoff and (
            bool(fee_decision and fee_decision.get("bypass_reply_cap"))
            or (flags["equator"] and status == "Y")
            or bool(fee_decision and not _sms_has_delivered_response(row_obj, "fee_initial")
                    and not _sms_has_delivered_response(row_obj, "fee_specific")
                    and _sms_should_bypass_reply_cap_for_first_fee_answer_after_closeout(
                fee_decision, status, status == "O",
            ))
        ),
        response_id=_sms_response_id_for_text(" ".join(answers)),
        reason=("Answered exact closed count from verified configuration" if SMS_VERIFIED_CLOSED_COUNT > 0
                else "Answered supported questions; unverified closed count needs confirmation") if flags["closed_count"]
        else (f"Answered a bounded {'two' if len(matched) == 2 else 'multi'}-question inbound message" if len(matched) > 1
              else f"Answered {'differentiation' if matched[0] == 'different' else matched[0]} question before generic coverage language"),
    )
    return result


def _sms_file_discovery_decision(row_obj: Dict[str, str], text: str) -> Optional[Dict[str, Any]]:
    """One question per thread. Only a sent prompt can give a short answer its meaning."""
    if _sms_is_prior_opt_out_conversation(row_obj):
        return None
    last = _sms_normalize_whitespace(row_obj.get("last_outbound_text")).lower()
    prior = next((key for key, question in SMS_FILE_DISCOVERY.items() if last == question.lower()), "")
    review = last.endswith("would a quick review be helpful?")
    t = text.replace("’", "'").strip(" .!")
    positive = re.fullmatch(r"(?:yes|yeah|yep|sure|absolutely|please do|that would be (?:great|helpful)|ok(?:ay)?)(?:[, ]+(?:please|please do|thanks|thank you|it would|that would be (?:great|helpful)))?", t)
    if review and re.fullmatch(r"(?:(?:yes|sure|ok(?:ay)?)[, ]+)?(?:please )?(?:take a look|review it)(?:[, ]+please)?|sounds good(?: to me)?|yes[, ]+i would", t):
        positive = True
    if ((review or prior) and _sms_is_closed_marketing_conversation(row_obj)
            and (positive or t in {"no", "nope", "not yet"})):
        return _sms_decision(lead_status=str(row_obj.get("mailshake_status") or "R"),
                             block_reply=True, preserve_existing_state=True, reason="Closed file, no automated action")
    if review and re.fullmatch(r"no|nope|no[, ]+(?:thanks|thank you)", t):
        return _sms_decision(
            reply_text=SMS_STANDARD_CLOSEOUT_REPLY, lead_status="R", conversation_done=True, clear_callback=True,
            call_booking_status="closed_no_interest", reason="Agent declined listing review",
        )
    if review and positive:
        return _sms_decision(
            handoff_needed=True, block_reply=True, alert_needed=True,
            handoff_type="LISTING REVIEW REQUEST", call_booking_status="interested_no_call",
            reason="Agent accepted a listing review by text without requesting a call",
        )
    if prior and (positive or re.fullmatch(r"no|nope|not yet|(?:yes[, ]+)?(?:the )?(?:lender|bank) has it|(?:no[, ]+)?(?:i|we) have not|(?:yes[, ]+)?(?:i|we) (?:have|did)|(?:no[, ]+)?(?:(?:i|we) (?:haven't|didn't)|not yet)", t)):
        if prior == "file_discovery_experience" and positive:
            return _sms_decision(
                handoff_needed=True, block_reply=True, alert_needed=True,
                handoff_type="LENDER ISSUE", call_booking_status="interested_no_call",
                reason="Agent confirmed a lender issue without requesting a call",
            )
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True, preserve_existing_state=True,
            reason="Factual answer to a file question, no call or additional selling requested",
        )
    if "?" in text or _sms_has_direct_question(text) or _sms_is_fee_question(t) or _sms_is_phone_call_interest(t):
        return None

    # Match the entire status, so a decline, provider or second request can't be lost.
    kind = ""
    if re.fullmatch(r"(?:(?:i|we) (?:don't|do not) have (?:an? )?|(?:i|we) have no |no )offers?(?: yet)?", t):
        kind = "file_discovery_offer"
    elif re.fullmatch(r"(?:i|we)(?:'ve| have) (?:done|handled|closed) (?:a lot of|many|several|plenty of|\d+) short[- ]sales(?: before)?", t):
        kind = "file_discovery_experience"
    elif re.fullmatch(r"(?:(?:i'm|i am|we're|we are) (?:having trouble getting anywhere|not getting anywhere|stuck)(?: with (?:the )?(?:lender|bank))?|(?:i|we) can(?:not|'t) (?:get anywhere|get (?:the )?(?:bank|lender) to respond))", t):
        kind = "file_discovery_obstacle"
    elif re.fullmatch(r"(?:(?:i'm|i am|we're|we are) )?(?:still |just )?waiting (?:on|for) (?:the )?(?:(?:bank|lender|short[- ]sale) )?approval", t):
        kind = "file_discovery_approval"

    if prior and not _sms_is_closed_marketing_conversation(row_obj) and not _sms_is_scheduled_callback(t) and (kind or re.search(
        r"\b(?:days?|weeks?|months?|delays?|stuck|losing|lost|denied|rejected|missing|valuation|appraisal|lien|resubmit|unresponsive|won't respond|not responding|no response|can't reach)\b", t
    )) and not (_sms_is_self_handling_opportunity(t) or _sms_has_existing_coverage(t)
                or _sms_is_information_delivery_request(t) or _sms_is_present_service_interest(t)
                or _sms_is_urgent_sale_review(t) or _sms_is_unmistakable_terminal_rejection(t)):
        return _sms_decision(
            handoff_needed=True, block_reply=True, alert_needed=True,
            handoff_type="LISTING FILE DETAIL", call_booking_status="interested_no_call",
            reason="Agent supplied current file context after a discovery question without requesting a call",
        )
    if not kind:
        return None
    already_answered = {
        "file_discovery_offer": r"\b(?:submitted|submitting|sent in|contacted|(?:working|spoke|talking|in touch) with (?:the )?(?:lender|bank))\b",
        "file_discovery_experience": r"\b(?:no (?:issues?|problems?)|unresponsive|valuation|lost (?:the )?paperwork|not responding)\b",
        "file_discovery_obstacle": r"\b(?:unresponsive|appraisal|valuation|lost (?:the )?paperwork|no response|not responding|rejected)\b",
        "file_discovery_approval": r"\b(?:days?|weeks?|months?|since)\b",
    }
    known = any(re.search(already_answered[kind], str(item.get("text") or "").lower())
                or _sms_has_outside_help(item.get("text")) for item in _sms_history_array(row_obj.get("history_json"))
                if isinstance(item, dict) and item.get("role") == "agent")
    if known or _sms_is_closed_marketing_conversation(row_obj) or any(
        _sms_has_delivered_response(row_obj, key) for key in SMS_FILE_DISCOVERY
    ):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True, preserve_existing_state=True,
            reason="Closed or previously qualified file, no repeat discovery question",
        )
    return _sms_decision(reply_text=SMS_FILE_DISCOVERY[kind], response_id=kind,
                         reason="Asked one question about the current listing: " + kind)


def _sms_fast_decision(
    row_obj: Dict[str, str], inbound_text: str, received_at: Any = None, *, available_now: bool = False
) -> Optional[Dict[str, Any]]:
    t = _sms_rejection_text(inbound_text)

    if _sms_is_buyer_fee_wording_request(t):
        return _sms_buyer_fee_wording_decision()
    if _sms_is_referral_company_info_request(t):
        return _sms_referral_company_info_decision()

    if re.search(r"\berror\s+invalid\s+number\b", t) and "valid 10 digit" in t:
        return _sms_decision(reason="Carrier invalid-number notice ignored", block_reply=True)

    if _sms_is_courtesy_information_acknowledgment(t):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True,
            preserve_existing_state=True,
            reason="Courtesy acknowledgment of information; no response needed",
        )

    if _sms_is_exact_thx_courtesy(t):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True,
            preserve_existing_state=True,
            reason="Exact Thx courtesy acknowledgment; no response or handoff needed",
        )

    if _sms_is_reinforcing_decline_after_closeout(t, row_obj):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "R"),
            conversation_done=True,
            block_reply=True,
            preserve_existing_state=True,
            reason="Reinforcing decline after an existing closeout; no duplicate reply needed",
        )

    if _sms_is_automated_routing_notice(t):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True,
            preserve_existing_state=True,
            reason="Automated routing or alternate-number notice ignored",
        )

    if _sms_is_opt_out(t):
        return _sms_decision(
            lead_status="R",
            conversation_done=True,
            block_reply=True,
            clear_callback=True,
            reason="Opt-out / stop request",
        )

    if _sms_is_explicit_voice_message_request(t):
        return _sms_decision(
            lead_status="Y",
            handoff_needed=True,
            alert_needed=True,
            block_reply=True,
            handoff_type="VOICE MESSAGE REQUEST",
            call_booking_status="interested_no_call",
            reason=(
                "Agent explicitly requested a voice text, voice note, or audio message; "
                "no automated text or call was inferred"
            ),
        )

    if _sms_is_listing_status_update(t) and not _sms_is_current_listing_crisp_relationship(t):
        return _sms_decision(
            reply_text=SMS_LISTING_STATUS_UPDATE_REPLY,
            lead_status="R",
            conversation_done=True,
            call_booking_status="closed_no_interest",
            clear_callback=True,
            reason=(
                "Acknowledged an under-contract or MLS status update without inferring "
                "existing short-sale help"
            ),
        )

    last_outbound = _sms_normalize_whitespace(row_obj.get("last_outbound_text")).lower()
    if (
        re.fullmatch(r"(?:no[, ]+)?(?:it is not|it isn't|it's not)[.! ]*", t)
        and re.search(r"\blisted as a short sale\b", last_outbound)
        and re.search(
            r"\bare you handling the lender side yourself,? or do you already have help\??",
            last_outbound,
        )
    ):
        return _sms_decision(
            reply_text="Do you mean the listing isn't a short sale?",
            lead_status="Y",
            conversation_done=False,
            handoff_needed=False,
            reason="Clarified anaphoric correction to the initial short-sale listing assertion",
        )
    if (re.fullmatch(r"(?:thanks[ ,!]+(?:yoni[ ,!]+)?)?(?:yes|yeah|yep|i do)[.! ]*", t)
            and re.search(r"are you handling the lender side yourself,? or do you already have help\??", last_outbound)):
        return _sms_decision(reply_text="Do you mean you're handling it yourself, or you already have help?",
                             reason="Clarified ambiguous affirmative to either-or coverage question")
    if (re.search(r"\b(?:i(?:'ll| will)|i have to|i need to) (?:have to |need to )?check\b", t)
            and re.search(r"\blisting agent\b", t) and re.search(r"\b(?:someone|somebody|help|gotten)\b", t)
            and "?" not in t and not re.search(r"\b(?:call me|call you|talk|stop|urgent)\b", t)):
        return _sms_decision(reply_text="Thanks. Please let me know what the listing agent says.",
                             reason="Acknowledged tentative check without takeover")

    if re.search(r"\breply\s+stop\s+to\s+(end|unsubscribe|cancel|opt out)\b", t):
        return _sms_decision(
            reply_text="STOP",
            lead_status="R",
            conversation_done=True,
            reason="Automated STOP instruction / non-agent responder",
        )

    if _sms_is_automated_promotional_sms(t):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "N"),
            block_reply=True,
            preserve_existing_state=True,
            reason="High-confidence automated promotion ignored",
        )

    if _sms_is_seller_buyer_representation_only(t):
        return _sms_seller_buyer_representation_decision()

    if _sms_is_answered_repeated_inbound_question(row_obj, inbound_text):
        if (
            str(row_obj.get("human_override") or "").upper() == "TRUE"
            or str(row_obj.get("handoff_flag") or "").upper() == "TRUE"
            or str(row_obj.get("ai_state") or "").lower() == "handoff"
        ):
            return _sms_decision(
                lead_status=str(row_obj.get("mailshake_status") or "Y"),
                block_reply=True,
                preserve_existing_state=True,
                reason="Repeated question already routed for manual review",
            )
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            handoff_needed=True,
            alert_needed=True,
            block_reply=True,
            handoff_type="REPEATED ANSWERED MESSAGE REVIEW",
            reason="Answered question repeated without new information; manual review alerted once",
        )

    if _sms_is_post_closeout_not_short_sale_continuation(t, row_obj):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "R"),
            conversation_done=True,
            block_reply=True,
            reason="Same-topic continuation after not-short-sale closeout; no additional reply needed",
        )

    if _sms_is_post_handoff_callback_update(row_obj, t):
        callback_time = _sms_complete_callback_reference(inbound_text, received_at)
        existing_callback_time = _sms_normalized_callback_time(row_obj.get("callback_time"))
        callback_changed = existing_callback_time != _sms_normalized_callback_time(callback_time)
        reason = "Callback updated after human handoff"
        if not callback_changed:
            reason = "Callback timing repeated after human handoff"
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            handoff_needed=True,
            block_reply=True,
            reason=reason,
            call_booking_status="scheduled_callback",
            callback_time=callback_time,
            handoff_type="CALLBACK UPDATE" if callback_changed else "",
            alert_needed=callback_changed,
            callback_updated=callback_changed,
        )

    if (
        str(row_obj.get("human_override") or "").upper() == "TRUE"
        and (
            str(row_obj.get("ai_state") or "").lower() == "handoff"
            or str(row_obj.get("handoff_flag") or "").upper() == "TRUE"
        )
        and _sms_is_unmistakable_terminal_rejection(t)
    ):
        return _sms_decision(
            lead_status="R",
            conversation_done=True,
            block_reply=True,
            reason="Explicit rejection after human handoff; closed with no automated reply",
            call_booking_status="closed_no_interest",
            clear_callback=True,
        )

    # A new safe answer may precede a handoff, but a later fee question must
    # never reopen an existing owner takeover, including a reply-cap handoff.
    if (
        str(row_obj.get("human_override") or "").upper() == "TRUE"
        or str(row_obj.get("handoff_flag") or "").upper() == "TRUE"
        or str(row_obj.get("ai_state") or "").lower() == "handoff"
    ):
        media_handoff_update = (
            _sms_normalize_whitespace(inbound_text).lower() in {"image", "video", "audio", "file"}
            and str(row_obj.get("ai_state") or "").lower() != "done"
            and not _sms_is_prior_opt_out_conversation(row_obj)
            and not _sms_is_unrelated_personal(inbound_text, row_obj)
        )
        if media_handoff_update or _sms_is_substantive_post_handoff_update(t):
            return _sms_decision(
                lead_status=str(row_obj.get("mailshake_status") or "Y"),
                handoff_needed=True,
                alert_needed=True,
                block_reply=True,
                preserve_existing_state=True,
                handoff_type="HUMAN HANDOFF UPDATE",
                reason=(
                    "Media placeholder received after human handoff; review in Google Messages"
                    if media_handoff_update else "Substantive update received after human handoff"
                ),
            )
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True,
            preserve_existing_state=True,
            reason="Human override enabled - inbound recorded only",
        )

    if _sms_is_current_listing_crisp_relationship(t):
        return _sms_decision(
            lead_status="R", handoff_needed=True, alert_needed=True, block_reply=True,
            handoff_type="EXISTING CRISP CLIENT",
            reason="Agent says Crisp/Yoni is already working with them on this listing",
        )

    if _sms_is_categorical_buyer_fee_rejection(t):
        return _sms_decision(
            reply_text=SMS_STANDARD_CLOSEOUT_REPLY,
            lead_status="R",
            conversation_done=True,
            handoff_needed=False,
            call_booking_status="closed_no_interest",
            clear_callback=True,
            reason="Categorical buyer-fee rejection closed before reply-cap escalation",
        )

    compound_decline = _sms_compound_coverage_decline_precedence_decision(t)
    if compound_decline is not None:
        return compound_decline

    existing_coverage = _sms_has_existing_coverage(t)
    outside_help = _sms_has_outside_help(t) or _sms_is_title_company_coverage_rejection(t)
    terminal_statement = (
        _sms_has_decline_or_not_short_sale_clause(t)
        or existing_coverage
    )
    if (
        terminal_statement
        and not (_sms_is_self_initiated_deferred_contact(t) and not _sms_is_unmistakable_terminal_rejection(t))
        and not _sms_is_substantive_followup(t)
        and not _sms_is_fee_question(t)
        and not _sms_is_information_delivery_request(t)
        and not _sms_is_present_service_interest(t)
        and not _sms_is_phone_call_interest(t)
        and not _sms_is_client_consultation_interest(t)
        and not _sms_is_title_company_role_confusion(t)
        and not _sms_has_no_current_short_sale_help(t)
        and not _sms_is_future_negotiation_interest(t)
        and not _sms_is_relationship_only_after_existing_coverage(t, row_obj)
        and not _sms_is_self_handling_opportunity(t)
    ):
        not_short_sale = bool(re.search(r"\b(?:not a short sale|no short sale|isn't a short sale)\b", t))
        return _sms_decision(
            reply_text="Ahh, ok... thanks for letting me know. Good luck with your listing!" if not_short_sale else _sms_provider_aware_closeout_reply(t),
            lead_status="H" if outside_help and not not_short_sale else "R",
            conversation_done=True, clear_callback=True,
            reason=(
                "Agent already has outside short-sale help; marked H for marketing follow-up"
                if outside_help and not not_short_sale
                else "Agent declined before a portal keyword"
            ),
            call_booking_status="closed_no_interest",
        )

    if _sms_is_first_file_credit_question(t):
        return _sms_decision(
            lead_status="Y", handoff_needed=True, block_reply=True,
            handoff_type="FIRST-FILE CREDIT REVIEW",
            reason="Agent asked about a first-file credit or referral compensation; terms require personal review",
        )

    if _sms_is_urgent_sale_review(t):
        return _sms_decision(
            lead_status="Y", handoff_needed=True, block_reply=True,
            handoff_type="URGENT AUCTION REVIEW", clear_callback=True,
            call_booking_status="interested_no_call",
            reason="Auction or foreclosure deadline needs file-specific review; the deadline is not call consent",
        )

    if re.search(r"\b(?:ai|bot|automated|real person|actually your phone)\b", t):
        return _sms_decision(
            handoff_needed=True, block_reply=True,
            reason="Agent asked whether this is AI/a bot; manual follow-up needed",
        )

    compound_flags = _sms_compound_service_request_flags(t)
    if _sms_is_compound_service_request(t) and any(
        compound_flags[key] for key in ("agreement", "fee_schedule", "deadline", "compliance")
    ):
        return _sms_decision(
            reply_text=_sms_compound_service_request_reply(t),
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            handoff_type="COMPOUND SERVICE DOCUMENTS / DEADLINE REVIEW",
            reason="Answered each safe compound service question and routed documents or deadline review to Yoni",
            call_booking_status="interested_no_call",
            send_reply_before_handoff=True,
            bypass_reply_cap=True,
        )

    if _sms_is_compliance_or_licensing_question(t):
        return _sms_decision(
            lead_status="Y",
            handoff_needed=True,
            block_reply=True,
            handoff_type="COMPLIANCE / LICENSING QUESTION",
            reason="Agent asked a licensing, statutory, or regulatory compliance question; manual review required",
        )

    if _sms_is_title_company_coverage_rejection(t):
        return _sms_decision(
            reply_text=_sms_provider_aware_closeout_reply(t),
            lead_status="H",
            conversation_done=True,
            handoff_needed=False,
            block_reply=False,
            reason="Agent said a title company is already handling the current short sale",
            call_booking_status="closed_no_interest",
        )

    if _sms_is_title_company_role_confusion(t):
        return _sms_decision(
            reply_text=_sms_title_company_clarification_reply(),
            lead_status="Y",
            reason="Clarified that Crisp's lender-side role is separate from the title company",
        )

    discovery = _sms_file_discovery_decision(row_obj, t)
    if discovery is not None:
        return discovery

    if _sms_is_property_logistics_request(t, row_obj):
        return _sms_service_scope_decision(row_obj)

    if re.fullmatch(
        r"(?:out of curiosity[, ]+)?(?:(?:(?:do|would|will|are) you (?:get paid|be paid|be compensated)|are you compensated) "
        r"(?:by|through|from) (?:the |a )?(?:bank|lender)|(?:does|would|will) (?:the |a )?(?:bank|lender) "
        r"(?:pay|compensate) you)[?.! ]*", t,
    ):
        return _sms_decision(
            reply_text=("No—the bank does not compensate me. My fee is a flat $5,000 paid by the buyer at closing "
                        "only if the deal closes. There is no fee to you or the seller, and I do not take anything "
                        "from your commission."),
            response_id="fee_specific", lead_status="Y", reason="Answered a narrow bank-compensation question directly",
        )
    priority_question = _sms_question_priority_decision(row_obj, inbound_text, received_at)
    if priority_question is not None:
        return priority_question

    if _sms_is_conditional_call(t):
        return _sms_decision(
            lead_status="Y", block_reply=True, clear_callback=True,
            call_booking_status="interested_no_call",
            reason="Conditional call discussion is not a callback request",
        )

    if _sms_has_no_current_short_sale_help(t):
        return _sms_decision(
            reply_text=(
                "Absolutely, I'd be happy to help. I can handle the lender paperwork, calls, follow-up, "
                "and negotiations through approval, so you can focus on your client and the listing. "
                "Would you like to go over everything briefly by phone?"
            ),
            lead_status="Y",
            reason="Agent said no one is currently helping with the short-sale process",
            call_booking_status="interested_no_call",
        )

    if _sms_is_closed_marketing_conversation(row_obj) and _sms_is_final_courtesy(t):
        return _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "R"),
            conversation_done=True,
            block_reply=True,
            preserve_existing_state=True,
            reason="Courtesy acknowledgment after closeout; no further reply needed",
        )

    if (_sms_is_phone_call_interest(t) or _sms_is_present_service_interest(t)) and _sms_is_closed_marketing_conversation(row_obj):
        call_interest = _sms_is_phone_call_interest(t)
        return _sms_decision(
            lead_status="Y",
            handoff_needed=True,
            block_reply=True,
            reason=(
                "Agent expressed phone-call interest after a prior closeout"
                if call_interest
                else "Agent expressed present service interest after a prior closeout"
            ),
            call_booking_status="interested_no_call",
            handoff_type="CALL REQUESTED" if call_interest else "RENEWED INTEREST",
            alert_needed=True,
        )

    if _sms_is_company_identity_question(t) and (
        _sms_has_existing_coverage(t) or _sms_is_closed_marketing_conversation(row_obj)
    ):
        return _sms_decision(
            reply_text=_sms_company_identity_reply(covered=True),
            lead_status="R",
            conversation_done=True,
            reason="Answered company identity directly while preserving prior closeout",
            call_booking_status="closed_no_interest",
        )

    if str(row_obj.get("human_override") or "").upper() == "TRUE":
        return _sms_decision(block_reply=True, reason="Human override enabled - inbound recorded only")

    if _sms_is_short_sale_timeline_question(t) and not _sms_is_unsupported_performance_stats_question(t):
        return _sms_decision(
            reply_text=SHORT_SALE_TIMELINE_REPLY,
            lead_status="Y",
            reason="Answered approved short-sale timeline question",
        )

    if _sms_is_unsupported_performance_stats_question(t):
        return _sms_decision(
            lead_status="Y",
            handoff_needed=True,
            block_reply=True,
            reason="Agent asked for unsupported performance stats; manual follow-up needed",
        )

    if _sms_is_existing_crisp_relationship(t):
        return _sms_decision(
            lead_status="R",
            handoff_needed=True,
            block_reply=True,
            handoff_type="EXISTING CRISP CLIENT",
            reason="Existing Crisp/Yoni relationship; exit marketing and route to Yoni",
        )

    if _sms_is_client_consultation_interest(t):
        return _sms_decision(
            reply_text=_sms_client_consultation_reply(),
            lead_status="Y",
            reason="Agent will discuss short-sale help with their client and get back to Yoni",
        )

    if _sms_is_current_file_decision_undecided(t):
        return _sms_decision(
            reply_text=_sms_current_file_undecided_reply(),
            lead_status="Y",
            conversation_done=False,
            handoff_needed=False,
            reason="Current-file direction remains undecided; answered with one concise value statement",
        )

    if _sms_is_future_buyer_recontact(t):
        return _sms_decision(
            reply_text=_sms_future_buyer_recontact_reply(),
            lead_status="O",
            conversation_done=True,
            reason="Agent will reconnect after securing a buyer; warm future interest closed without takeover",
            call_booking_status="warm_future_interest",
        )

    if _sms_is_future_negotiation_interest(t):
        return _sms_decision(
            reply_text=_sms_future_negotiation_reply(t),
            lead_status="O",
            conversation_done=True,
            reason="Agent expressed interest in future short-sale negotiation support",
            call_booking_status="warm_future_interest",
        )

    if _sms_is_relationship_only_after_existing_coverage(t, row_obj):
        return _sms_decision(
            reply_text=_sms_relationship_only_reply(t),
            lead_status="O",
            conversation_done=True,
            reason="Current file already covered; relationship left open without sales follow-up",
            call_booking_status="warm_future_interest",
        )

    if _sms_is_yoni_name_and_number_request(t):
        return _sms_decision(
            reply_text=YONI_PUBLIC_CONTACT_REPLY,
            lead_status="Y",
            reason="Agent asked for Yoni's name and phone number",
        )

    if (
        _sms_normalize_whitespace(row_obj.get("last_outbound_text"))
        in {YONI_PUBLIC_CONTACT_REPLY, LEGACY_YONI_PUBLIC_CONTACT_REPLY}
        and _sms_is_final_courtesy(t)
    ):
        return _sms_decision(
            lead_status="Y",
            block_reply=True,
            reason="Contact details acknowledged; no further reply needed",
        )

    if re.search(r"\b(ai|bot|automated|real person|actually your phone)\b", t):
        return _sms_decision(
            handoff_needed=True,
            block_reply=True,
            reason="Agent asked whether this is AI/a bot; manual follow-up needed",
        )

    if _sms_is_future_callback_while_unavailable_now(t):
        callback_reference = _sms_resolve_future_callback_reference(inbound_text, received_at)
        return _sms_decision(
            reply_text=f"No problem. What time {callback_reference} works best for a quick call?",
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            reason="Future callback request outranked an unavailable-right-now phrase",
            call_booking_status="scheduled_callback",
            callback_time=callback_reference,
            handoff_type="SCHEDULED CALLBACK",
            send_reply_before_handoff=True,
        )

    if _sms_is_caller_initiated_call_offer(t):
        return _sms_decision(
            reply_text="Absolutely. You can call or text me at 404-300-9526 when you're ready.",
            response_id="caller_initiated_call_offer",
            lead_status="Y",
            handoff_needed=False,
            alert_needed=False,
            call_booking_status="interested_no_call",
            reason="Agent offered to initiate the call; contact details supplied without owner callback",
        )

    if _sms_is_self_initiated_deferred_contact(t):
        call_promise = bool(re.search(r"\b(?:i|we)(?:['’]?ll|\s+will)\s+(?:(?:call|phone|ring)\s+you|give\s+you\s+a\s+call)\b", t))
        return _sms_decision(
            reply_text="Sounds good—I’ll be here when you’re ready.",
            response_id="self_initiated_contact_ack",
            lead_status="Y",
            handoff_needed=False,
            alert_needed=call_promise,
            call_booking_status="interested_no_call",
            handoff_type="DEFERRED HOT LEAD" if call_promise else "",
            reason="Agent will initiate contact later; acknowledged without a callback question or owner takeover",
        )

    if available_now:
        active_call = any(
            str(row_obj.get(field, "")).strip().lower() in {
                "queued", "in_progress", "calling", "connected", "live_transfer", "transfer_pending",
            }
            for field in ("call_eligible", "call_booking_status", "voice_call_1_result", "voice_call_2_result")
        )
        return _sms_decision(
            reply_text="" if active_call else SMS_AVAILABLE_NOW_REPLY,
            lead_status="Y", handoff_needed=True, alert_needed=True, block_reply=active_call,
            reason="Agent explicitly available now; immediate callback handed off",
            call_booking_status="call_now", handoff_type="CALL NOW", send_reply_before_handoff=True,
        )

    if _sms_is_untimed_explicit_callback(t):
        return _sms_decision(
            reply_text="Perfect, thanks.",
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            reason="Agent explicitly requested an untimed callback; acknowledged and handed off",
            call_booking_status="call_now",
            handoff_type="CALL REQUESTED",
            send_reply_before_handoff=True,
        )

    if _sms_is_unavailable_until_callback_reference(t):
        callback_reference = _sms_extract_scheduled_callback_reference(t, received_at)
        return _sms_decision(
            reply_text=f"No problem. What time {callback_reference} works best for a quick call?",
            lead_status="Y",
            call_booking_status="interested_no_call",
            reason=(
                "Agent is unavailable until a future day; asked for a time instead of promising an unscheduled follow-up"
            ),
        )

    if _sms_is_scheduled_callback(t):
        return _sms_decision(
            reply_text="Perfect, thanks.",
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            reason="Scheduled callback timing captured before handoff",
            call_booking_status="scheduled_callback",
            callback_time=_sms_complete_callback_reference(inbound_text, received_at),
            handoff_type="SCHEDULED CALLBACK",
        )

    if _sms_is_present_service_interest(t) and not _sms_is_phone_call_interest(t):
        return _sms_decision(
            reply_text="Absolutely, I'd love to help. Are you free for a quick call now, or would later today be better?",
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            reason="Agent expressed present interest in Crisp's services",
            handoff_type="RENEWED INTEREST",
            alert_needed=True,
        )

    if re.search(r"\b(i('| wi)?ll|i will|gonna|going to)\s+(call|phone|ring)\b", t) or _sms_is_phone_call_interest(t):
        return _sms_decision(
            reply_text="Sounds good. Are you free now, or would later today be better?",
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            reason="Agent requested or promised a phone call; manual follow-up needed",
            handoff_type="CALL REQUESTED",
            alert_needed=True,
        )

    if re.search(r"\b(?:i|we)?\s*(?:can use|need|would like|interested in|could use)\b.*\b(help|short sale|shellpoint|lender)\b", t):
        return _sms_decision(
            reply_text="Absolutely, I'd love to help. Are you free for a quick call now, or would later today be better?",
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            reason="Agent said they need help; manual follow-up needed",
            handoff_type="HOT LEAD - DIRECT HELP REQUEST",
        )

    if re.search(r"\b(website|brochure|flyer|flier|one[- ]?pager|reviews|testimonials?)\b", t):
        return _sms_decision(
            reply_text=(
                "https://www.crispshortsales.com\n"
                "You can also look me up on Google and I have all kinds of reviews from past agents and homeowners that I have worked with."
            ),
            lead_status="Y",
            reason="Agent asked for website, brochure, flyer, reviews, or testimonials",
        )

    if _sms_is_differentiation_question(t):
        return _sms_decision(
            reply_text=_sms_differentiation_question_reply(t),
            lead_status="Y",
            alert_needed=True,
            handoff_type="HOT LEAD - DIFFERENTIATION QUESTION",
            preserve_reply_formatting=True,
            reason="Answered differentiation and communication question; hot-lead alert requested",
        )

    if re.search(r"\b(how do you help|how can you help|what do you do|how does (?:this|that|it) work|what kind of help)\b", t):
        return _sms_decision(
            reply_text=(
                "I handle the lender side of the short sale, including the paperwork, calls, follow-up, and negotiations through approval. "
                "It takes that work off your plate so you can focus on the listing and client."
            ),
            lead_status="Y",
            reason="Agent asked how Crisp helps",
        )

    if re.search(r"\b(fee|cost|paid|compensat|commission|charge|pricing|price)\b", t) or re.search(
        r"\b(?:what(?:'s| is)|how much is)\s+(?:your|the)\s+rate\b",
        t,
    ):
        return _sms_decision(
            reply_text=(
                "There is no cost to you or the seller. We get paid by the buyer at closing, and charge a flat fee for our service. "
                "As long as it is disclosed up front in the listing, buyers can account for it in their offer."
            ),
            lead_status="Y",
            reason="Agent asked about fee or compensation",
        )

    if _sms_is_company_identity_question(t):
        return _sms_decision(
            reply_text=_sms_company_identity_reply(),
            lead_status="Y",
            reason="Asked who Yoni is with / whether he is a mortgage broker",
        )

    if re.search(r"\b(?:not a short sale|no short sale|isn['’]?t a short sale|wasn['’]?t meant to be (?:a )?short sale)\b", t):
        return _sms_decision(
            reply_text="Ahh, ok... thanks for letting me know. Good luck with your listing!",
            lead_status="R",
            conversation_done=True,
            reason="Agent said the listing is not a short sale",
        )

    if _sms_is_self_handling_opportunity(t):
        if _sms_has_outside_help(t):
            return _sms_decision(
                reply_text=SMS_ALREADY_HAS_HELP_REPLY, lead_status="H", conversation_done=True,
                call_booking_status="closed_no_interest", clear_callback=True,
                reason="Existing outside help takes precedence over a discovery question",
            )
        if any(_sms_has_delivered_response(row_obj, key) for key in SMS_FILE_DISCOVERY):
            return _sms_decision(
                reply_text=SMS_STANDARD_CLOSEOUT_REPLY,
                lead_status="R", conversation_done=True, clear_callback=True,
                call_booking_status="closed_no_interest",
                reason="Self-handling value response was already delivered; no repeated sales push",
            )
        history = _sms_history_array(row_obj.get("history_json"))
        known = " ".join([t] + [str(item.get("text") or "").lower() for item in history
                                 if isinstance(item, dict) and item.get("role") == "agent"])
        if (_sms_is_closed_marketing_conversation(row_obj)
                or re.search(r"\b(?:submitted|submitting|sent in|approved|waiting (?:on|for) approval|under review|all set|covered|no need)\b", known)
                or any(_sms_has_outside_help(item.get("text")) for item in history
                       if isinstance(item, dict) and item.get("role") == "agent")):
            return _sms_decision(
                lead_status="R", conversation_done=True, block_reply=True, clear_callback=True,
                call_booking_status="closed_no_interest",
                reason="Self-handled file with known status or prior closure, no additional question",
            )
        return _sms_decision(
            reply_text=SMS_SELF_HANDLING_REPLY,
            response_id="self_handling_value",
            lead_status="R",
            call_booking_status="closed_no_interest",
            reason="Agent is handling the short sale themselves; gave one package status question",
        )

    if _sms_is_already_approved_closeout(t):
        return _sms_decision(
            reply_text="Understood, thanks for letting me know. If anything changes, feel free to reach out.",
            lead_status="R",
            conversation_done=True,
            reason="Agent said the short sale is already approved; closed without human takeover",
            call_booking_status="closed_no_interest",
        )

    existing_coverage = _sms_has_existing_coverage(t)
    outside_help = _sms_has_outside_help(t) or _sms_is_title_company_coverage_rejection(t)
    if existing_coverage or re.search(
        r"\b(already have help|have help|we handle|handling (it|this)|not interested|no thank)\b"
        r"|\bno\s*,?\s*thank(?:s|\s+you)?\b"
        r"|\b(?:i|we)\s+(?:currently|already)\s+have\s+(?:someone|somebody|a\s+person|a\s+company|a\s+team)\s+(?:helping|assisting|handling|working\s+on)\b",
        t,
    ):
        return _sms_decision(
            reply_text=_sms_provider_aware_closeout_reply(t),
            lead_status="H" if outside_help else "R",
            conversation_done=True,
            reason=(
                "Agent already has outside short-sale help; marked H for marketing follow-up"
                if outside_help
                else "Agent declined or says this is not a short sale"
            ),
        )

    if re.search(r"\b(local|where are you located|where r u located|based)\b", t):
        return _sms_decision(
            reply_text="I'm based in Atlanta and work nationwide. The lender-side short sale work is handled remotely.",
            lead_status="Y",
            reason="Agent asked whether Yoni is local",
        )

    if _sms_is_offer_submission_request(t):
        return _sms_decision(
            reply_text=(
                "I don't represent a buyer or submit offers. I handle the lender-side short-sale work for the listing agent."
            ),
            lead_status="Y",
            handoff_needed=True,
            block_reply=False,
            handoff_type="OFFER SUBMISSION REQUEST",
            send_reply_before_handoff=True,
            reason="Clarified Crisp's role and routed the actionable offer-submission request to Yoni",
        )

    if re.search(r"\b(buyer|buyers|offer|submit an offer|have an offer)\b", t):
        return _sms_decision(
            reply_text=(
                "I don't represent a buyer. I help the listing side process the short sale with the homeowner's lender so the file can get approved and closed."
            ),
            lead_status="Y",
            reason="Agent asked about buyers or offers",
        )

    return None


def _sms_normalize_loop_guard_text(value: Any) -> str:
    text = str(value or "").lower()
    text = re.sub(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", " email ", text, flags=re.IGNORECASE)
    text = re.sub(r"\b\d{10,}\b", " phone ", text)
    text = re.sub(r"\b\d{3}[-.)\s]*\d{3}[-.\s]*\d{4}\b", " phone ", text)
    text = re.sub(r"[^a-z0-9\s]", " ", text)
    text = re.sub(r"\b(?:the|a|an|to|for|of|and|or|it|this|that|now|just|really|very)\b", " ", text)
    return _sms_normalize_whitespace(text)


def _sms_is_potential_repeat_reply(reply_text: Any, last_outbound_text: Any) -> bool:
    current = _sms_normalize_loop_guard_text(reply_text)
    previous = _sms_normalize_loop_guard_text(last_outbound_text)
    if not current or not previous:
        return False
    if current == previous:
        return True
    if len(current) >= 40 and (current in previous or previous in current):
        return True
    current_tokens = current.split()
    previous_tokens = previous.split()
    if len(current_tokens) < 6 or len(previous_tokens) < 6:
        return False
    previous_set = set(previous_tokens)
    overlap = sum(1 for token in current_tokens if token in previous_set)
    return overlap / max(len(current_tokens), len(previous_tokens)) >= 0.72


def _sms_apply_repeat_guard(
    decision: Dict[str, Any], row_obj: Dict[str, str], inbound_text: str
) -> Dict[str, Any]:
    if (
        decision.get("bypass_reply_cap")
        or decision.get("block_reply")
        or not _sms_normalize_whitespace(decision.get("reply_text") or "")
    ):
        return decision
    current_id = decision.get("response_id") or _sms_response_id_for_text(decision.get("reply_text"))
    previous_id = _sms_response_id_for_text(row_obj.get("last_outbound_text"))
    if current_id in {"fee_initial", "fee_specific", "buyer_cost_concern"} and current_id != previous_id:
        return decision
    if not _sms_is_potential_repeat_reply(decision.get("reply_text"), row_obj.get("last_outbound_text")):
        return decision
    if _sms_is_previously_answered_question_with_approved_no_offers_update(
        row_obj,
        inbound_text,
        row_obj.get("last_outbound_text"),
    ):
        return _sms_decision(
            lead_status="R",
            conversation_done=True,
            block_reply=True,
            call_booking_status="closed_no_interest",
            reason="Previously answered question repeated with an approved/no-offers update; closed without takeover",
        )
    if not _sms_is_substantive_followup(inbound_text):
        return decision
    return _sms_decision(
        lead_status="Y",
        handoff_needed=True,
        block_reply=True,
        reason="Agent asked a new substantive question after a similar prior answer",
    )


def _sms_normalize_history_novelty_text(value: Any) -> str:
    text = re.sub(r"[^a-z0-9\s]", " ", str(value or "").lower())
    return _sms_normalize_whitespace(text)


def _sms_is_approved_no_offers_status_update(value: Any) -> bool:
    raw = str(value or "")
    text = _sms_normalize_history_novelty_text(raw)
    if not text or "?" in raw:
        return False
    approved = bool(
        re.search(r"\b(?:i|we)\s+have\s+(?:it|the\s+(?:file|short\s+sale))\s+approved\b", text)
        or re.search(r"\b(?:short\s+sale|file|deal)\s+(?:is\s+)?(?:already\s+)?approved\b", text)
    )
    no_offers = bool(
        re.search(r"\b(?:just\s+)?no\s+(?:buyer\s+)?offers?\b", text)
        or re.search(r"\b(?:do\s+not|don\s+t|dont)\s+have\s+(?:any\s+)?offers?\b", text)
    )
    requests_action = bool(
        re.search(r"\b(?:can|could|would|will)\s+you\b", text)
        or re.search(r"\b(?:help|call|text|email|send|explain|tell|need|want|interested|open\s+to)\b", text)
    )
    return approved and no_offers and not requests_action


def _sms_is_previously_answered_question_with_approved_no_offers_update(
    row_obj: Dict[str, str],
    inbound_text: Any,
    last_outbound_text: Any,
) -> bool:
    current = _sms_normalize_history_novelty_text(inbound_text)
    last_outbound = _sms_normalize_whitespace(last_outbound_text)
    if not current or not last_outbound:
        return False

    history = _sms_history_array(row_obj.get("history_json"))
    for index, raw_entry in enumerate(history):
        entry = raw_entry if isinstance(raw_entry, dict) else {}
        if str(entry.get("role") or "").lower() != "agent":
            continue
        prior = _sms_normalize_history_novelty_text(entry.get("text"))
        if not prior or not current.startswith(prior + " "):
            continue
        residual = current[len(prior) :].strip()
        if not _sms_is_approved_no_offers_status_update(residual):
            continue
        for later_raw in history[index + 1 :]:
            later = later_raw if isinstance(later_raw, dict) else {}
            role = str(later.get("role") or "").lower()
            if role == "agent":
                break
            if role == "assistant" and _sms_is_potential_repeat_reply(later.get("text"), last_outbound):
                return True
    return False


def _sms_build_decision(
    row_obj: Dict[str, str], inbound_text: str, received_at: Any = None, *, available_now: bool = False
) -> Dict[str, Any]:
    fast = _sms_fast_decision(row_obj, inbound_text, received_at, available_now=available_now)
    decision = fast if fast is not None else _sms_openai_decision(row_obj, inbound_text)
    decision = _sms_enforce_service_scope(decision, row_obj)
    decision = _sms_sanitize_unsolicited_material_promise(decision, inbound_text)
    decision = _sms_enforce_durable_followup_promise(decision, inbound_text)
    decision = _sms_ensure_question_disposition(decision, inbound_text)
    return _sms_apply_repeat_guard(decision, row_obj, inbound_text)


def _sms_ensure_question_disposition(decision: Dict[str, Any], inbound_text: str) -> Dict[str, Any]:
    """Never silently consume a substantive question."""
    guarded = dict(decision)
    if guarded.get("preserve_existing_state") or _sms_is_opt_out(inbound_text):
        return guarded
    if not _sms_is_substantive_followup(inbound_text):
        return guarded
    if _sms_normalize_whitespace(guarded.get("reply_text") or ""):
        return guarded
    if guarded.get("handoff_needed") or guarded.get("needs_review") or guarded.get("alert_needed"):
        return guarded
    return _sms_decision(
        lead_status=str(guarded.get("lead_status") or "Y"),
        handoff_needed=True,
        block_reply=True,
        handoff_type="UNANSWERED QUESTION REVIEW",
        reason="Substantive agent question had no safe automated answer; manual follow-up needed",
    )


def _sms_sanitize_unsolicited_material_promise(decision: Dict[str, Any], inbound_text: str) -> Dict[str, Any]:
    guarded = dict(decision)
    if _sms_is_information_delivery_request(inbound_text):
        return guarded
    reply = _sms_normalize_whitespace(guarded.get("reply_text"))
    if not re.search(
        r"\b(?:i|we)(?:['’]ll|\s+will|\s+can)\s+(?:send|email|text|share)\b[^.!?]{0,100}"
        r"\b(?:documents?|docs?|paperwork|checklist|package|materials?|overview|information|brochure|details)\b",
        reply, re.IGNORECASE,
    ):
        return guarded
    guarded["reply_text"] = (
        "I handle the lender-side paperwork, calls, follow-up, and negotiations through approval. "
        "Would a brief call be helpful?"
    )
    guarded["response_id"] = ""
    return guarded


def _sms_enforce_durable_followup_promise(decision: Dict[str, Any], inbound_text: str) -> Dict[str, Any]:
    guarded = dict(decision)
    reply = _sms_normalize_whitespace(guarded.get("reply_text") or "")
    if not re.search(
        r"\b(?:i|we)(?:['’]?ll|\s+will)\s+(?:check\s+back|follow\s+up|reach\s+out|call|text|contact)\b",
        reply,
        flags=re.IGNORECASE,
    ):
        return guarded
    if str(guarded.get("call_booking_status") or "").lower() == "scheduled_callback" and guarded.get("callback_time"):
        return guarded

    reference = _sms_extract_scheduled_callback_reference(inbound_text) or _sms_extract_scheduled_callback_reference(reply)
    guarded["reply_text"] = (
        f"No problem. What time {reference} works best for a quick call?"
        if reference
        else "No problem. What day and time works best for a quick call?"
    )
    guarded["call_booking_status"] = "interested_no_call"
    guarded["callback_time"] = ""
    guarded["reason"] = "Replaced an unscheduled bot follow-up promise with a request for durable callback timing"
    return guarded


def _sms_should_reply(decision: Dict[str, Any], auto_reply_count: int) -> bool:
    if auto_reply_count >= 3 and not decision.get("bypass_reply_cap"):
        return False
    terminal_handoff = decision.get("handoff_needed") or decision.get("needs_review") or (decision.get("alert_needed") and decision.get("response_id") != "self_initiated_contact_ack")
    if terminal_handoff and not decision.get("send_reply_before_handoff"):
        return False
    if decision.get("block_reply"):
        return False
    return bool(_sms_normalize_whitespace(decision.get("reply_text") or ""))


def _sms_normalize_tasker_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(payload)
    out["reply_text"] = str(out.get("reply_text") or "")
    out["reason"] = str(out.get("reason") or "")
    out["delay_seconds"] = str(out.get("delay_seconds") or SMS_CHATBOT_REPLY_DELAY_SECONDS)
    out["should_reply_text"] = "true" if out.get("should_reply") is True else "false"
    out["handoff_needed_text"] = "true" if out.get("handoff_needed") is True else "false"
    return out


def _sms_register_pending_reply(
    phone_raw: str,
    reply_text: str,
    request_id: str,
    message_id: str,
    inbound_message: str,
) -> None:
    phone = _sms_normalize_phone(phone_raw)
    if not phone or not reply_text:
        return
    ws = _sms_get_or_create_ws(
        SMS_CHATBOT_SEND_GUARD_TAB,
        SMS_SEND_GUARD_HEADERS,
        rows="1000",
        cols=str(len(SMS_SEND_GUARD_HEADERS)),
    )
    row = [
        datetime.now(timezone.utc).isoformat(),
        "pending",
        phone,
        phone_raw,
        reply_text,
        message_id,
        request_id,
        _sms_normalize_whitespace(inbound_message),
        "",
        "",
        "",
        "",
    ]
    _retry_gspread_call(f"append {SMS_CHATBOT_SEND_GUARD_TAB}", lambda: ws.append_row(row))


def _sms_find_pending_guard(phone_raw: str, reply_text: str) -> Tuple[Optional[int], str]:
    phone = _sms_normalize_phone(phone_raw)
    normalized_reply = _sms_normalize_whitespace(reply_text).lower()
    ws = _sms_get_or_create_ws(
        SMS_CHATBOT_SEND_GUARD_TAB,
        SMS_SEND_GUARD_HEADERS,
        rows="1000",
        cols=str(len(SMS_SEND_GUARD_HEADERS)),
    )
    rows = _retry_gspread_call("read sms send guard", lambda: ws.get_all_values())
    for row_idx in range(len(rows), 1, -1):
        row = rows[row_idx - 1]
        status = row[1] if len(row) > 1 else ""
        row_phone = row[2] if len(row) > 2 else ""
        row_reply = row[4] if len(row) > 4 else ""
        if status == "pending" and row_phone == phone and _sms_normalize_whitespace(row_reply).lower() == normalized_reply:
            return row_idx, row[6] if len(row) > 6 else ""
    return None, ""


def _sms_mark_guard_sent(row_idx: Optional[int], phone_raw: str, sent_at: str, result: str, note: str) -> None:
    if not row_idx:
        return
    ws = _sms_get_or_create_ws(
        SMS_CHATBOT_SEND_GUARD_TAB,
        SMS_SEND_GUARD_HEADERS,
        rows="1000",
        cols=str(len(SMS_SEND_GUARD_HEADERS)),
    )
    updates = [
        {"range": f"B{row_idx}", "values": [["sent"]]},
        {"range": f"I{row_idx}", "values": [[sent_at]]},
        {"range": f"J{row_idx}", "values": [[_sms_normalize_phone(phone_raw)]]},
        {"range": f"K{row_idx}", "values": [[result]]},
        {"range": f"L{row_idx}", "values": [[note]]},
    ]
    _retry_gspread_call("mark sms send guard", lambda: ws.batch_update(updates, value_input_option="RAW"))


def _sms_handle_reply_sent(body: Dict[str, Any], request_id: str) -> Dict[str, Any]:
    phone_raw = str(body.get("phone") or "").strip()
    reply_text = _sms_normalize_whitespace(body.get("reply_text") or body.get("message") or "")
    sent_at = str(body.get("sent_at") or datetime.now(timezone.utc).isoformat())
    if not _sms_normalize_phone(phone_raw) or not reply_text:
        return {"ok": False, "error": "Missing phone or reply text", "should_reply": False}

    guard_row, guard_request_id = _sms_find_pending_guard(phone_raw, reply_text)
    ws, headers, rows = _sms_read_leads_sheet()
    row_idx, row_obj = _sms_find_or_create_row_by_phone(ws, headers, rows, phone_raw)
    transport_identity = [
        str(body.get("request_id") or body.get("sms_request_id") or ""),
        str(body.get("message_id") or ""),
        str(body.get("lease_token") or ""),
    ]
    receipt_parts = (
        transport_identity + [_sms_normalize_phone(phone_raw), reply_text]
        if all(transport_identity)
        else [_sms_normalize_phone(phone_raw), reply_text, sent_at]
    )
    receipt_material = "|".join(receipt_parts)
    receipt_id = hashlib.sha256(receipt_material.encode("utf-8")).hexdigest()[:32]
    history = _sms_history_array(row_obj.get("history_json"))
    already_applied = any(str(entry.get("receipt_id") or "") == receipt_id for entry in history)
    if not already_applied:
        history.append(
            {
                "role": "assistant",
                "text": reply_text,
                "ts": sent_at,
                "receipt_id": receipt_id,
                "response_id": _sms_response_id_for_text(reply_text),
            }
        )
        values = list(rows[row_idx - 1]) if row_idx - 1 < len(rows) else [""] * len(headers)
        if len(values) < len(headers):
            values.extend([""] * (len(headers) - len(values)))
        index = _sms_header_index(headers)
        values[index["history_json"]] = _sms_json(history[-20:])
        values[index["last_outbound_text"]] = reply_text
        values[index["last_contact_time"]] = sent_at
        values[index["auto_reply_count"]] = str(_sms_count(row_obj) + 1)
        values = [sanitize_external_links_for_sheet(value) for value in values]
        _retry_gspread_call(
            "apply idempotent sms reply receipt",
            lambda: ws.update(
                f"A{row_idx}:{_sms_column_letter(len(headers))}{row_idx}",
                [values],
                value_input_option="RAW",
            ),
        )
    guard_mode = "matched" if guard_row else "no_pending_fallback"
    _sms_mark_guard_sent(guard_row, phone_raw, sent_at, "ok", "Matched pending bot reply" if guard_row else "No pending guard found")
    result = {
        "ok": True,
        "duplicate": already_applied,
        "receipt_id": receipt_id,
        "guard": guard_mode,
        "guard_request_id": guard_request_id,
        "should_reply": False,
    }
    _sms_append_debug(
        "reply_sent_result",
        {"request_id": request_id, "phone": phone_raw, "reply_text": reply_text, "result": result},
    )
    return result


def _sms_handle_manual_reply_sent(body: Dict[str, Any], request_id: str) -> Dict[str, Any]:
    phone_raw = str(body.get("phone") or "").strip()
    reply_text = _sms_normalize_whitespace(body.get("reply_text") or body.get("message") or "")
    sent_at = str(body.get("sent_at") or datetime.now(timezone.utc).isoformat())
    if not _sms_normalize_phone(phone_raw) or not reply_text:
        return {"ok": False, "error": "Missing phone or reply text", "should_reply": False}

    ws, headers, rows = _sms_read_leads_sheet()
    row_idx, row_obj = _sms_find_or_create_row_by_phone(ws, headers, rows, phone_raw)
    receipt_material = "|".join([
        str(body.get("request_id") or body.get("sms_request_id") or request_id),
        str(body.get("message_id") or ""),
        _sms_normalize_phone(phone_raw),
        reply_text,
        sent_at,
    ])
    receipt_id = hashlib.sha256(receipt_material.encode("utf-8")).hexdigest()[:32]
    history = _sms_history_array(row_obj.get("history_json"))
    already_applied = any(str(entry.get("receipt_id") or "") == receipt_id for entry in history)
    if not already_applied:
        history.append({
            "role": "assistant", "text": reply_text, "ts": sent_at,
            "receipt_id": receipt_id,
            "response_id": _sms_response_id_for_text(reply_text),
            "manual": True,
        })
        _sms_update_row_fields(ws, row_idx, headers, {"history_json": _sms_json(history[-20:])})
    _sms_update_row_fields(
        ws,
        row_idx,
        headers,
        {
            "last_outbound_text": reply_text,
            "last_contact_time": sent_at,
            "ai_state": "handoff",
            "handoff_flag": "TRUE",
            "human_override": "TRUE",
            "conversation_summary": "Manual reply sent; automation disabled for this conversation",
        },
    )
    result = {"ok": True, "manual_takeover": True, "row": row_idx, "should_reply": False,
              "receipt_id": receipt_id, "duplicate": already_applied}
    _sms_append_debug(
        "manual_reply_sent_result",
        {"request_id": request_id, "phone": phone_raw, "reply_text": reply_text, "result": result},
    )
    return result


def _sms_is_unsettled_exact_reply(
    entry: List[str], phone: str, crm_row: int, inbound_text: str,
) -> bool:
    return (
        len(entry) >= 18 and entry[1] in {"send_started", "uncertain"}
        and _sms_normalize_phone(entry[4]) == phone and str(entry[17]) == str(crm_row)
        and bool(entry[16]) and _sms_normalize_whitespace(entry[6]) == inbound_text
    )


def _sms_has_unsettled_exact_reply(ws: Any, raw_phone: str, crm_row: int, inbound_text: str) -> bool:
    phone = _sms_normalize_phone(raw_phone)
    if not phone or not crm_row:
        return False
    workbook = ws.spreadsheet
    pending = _retry_gspread_call("open pending SMS receipts", lambda: workbook.worksheet("sms_pending_sends"))
    matches = _retry_gspread_call("locate pending SMS receipts", lambda: pending.findall(phone, in_column=5))
    if not matches:
        return False
    ranges = [f"A{cell.row}:S{cell.row}" for cell in matches]
    entries = _retry_gspread_call("read matching SMS receipts", lambda: pending.batch_get(ranges))
    return any(_sms_is_unsettled_exact_reply(record, phone, crm_row, inbound_text)
               for group in entries for record in group)


def _sms_handle_incoming(body: Dict[str, Any], request_id: str) -> Dict[str, Any]:
    phone_raw = str(body.get("phone") or body.get("p") or "").strip()
    transport_text = _sms_normalize_whitespace(body.get("message") or "")
    inbound_text = _sms_extract_reaction_suffix(transport_text) or transport_text
    message_id = str(body.get("message_id") or "")
    received_at = str(body.get("received_at") or datetime.now(timezone.utc).isoformat())
    if not phone_raw or not inbound_text:
        return {"ok": False, "error": "Missing phone or message", "should_reply": False}

    direct_automated_promotion = _sms_is_automated_promotional_sms(inbound_text)
    if direct_automated_promotion:
        _sms_remember_automated_promotional_sender(phone_raw)
    if direct_automated_promotion or (
        _sms_is_recent_automated_promotional_sender(phone_raw)
        and (
            _sms_is_automated_promotional_followup(inbound_text)
            or _sms_is_offtopic_commercial_followup(inbound_text)
        )
    ):
        _sms_append_debug(
            "incoming_sms_automated_promotion_ignored",
            {"request_id": request_id, "phone": phone_raw, "message_id": message_id,
             "reason": "High-confidence automated promotion; no reply or owner alert"},
        )
        return _sms_normalize_tasker_payload({
            "ok": True, "should_reply": False, "reply_text": "", "block_reply": True,
            "handoff_needed": False, "needs_review": False,
            "reason": "High-confidence automated promotion ignored",
        })

    ws, headers, rows = _sms_read_leads_sheet()
    row_idx, row_obj = _sms_find_or_create_row_by_phone(ws, headers, rows, phone_raw)

    if not _sms_is_opt_out(inbound_text) and _sms_has_unsettled_exact_reply(ws, phone_raw, row_idx, transport_text):
        return _sms_normalize_tasker_payload({
            "ok": True, "duplicate": True, "should_reply": False, "block_reply": True,
            "handoff_needed": False, "needs_review": False,
            "reason": "Exact inbound replay held while original reply delivery is unresolved",
        })

    if (_sms_is_reaction_to_last_outbound(inbound_text, row_obj)
            or _sms_is_self_duplicate_reaction_artifact(inbound_text)
            or _sms_is_image_reaction_only(inbound_text)
            or _sms_is_text_reaction_only(inbound_text)):
        result = _sms_normalize_tasker_payload(
            {
                "ok": True,
                "reaction": True,
                "should_reply": False,
                "handoff_needed": False,
                "needs_review": False,
                "reason": "Reaction-only artifact ignored",
            }
        )
        _sms_append_debug(
            "incoming_sms_reaction_suppressed",
            {
                "request_id": request_id,
                "phone": phone_raw,
                "message": inbound_text,
                "reason": result["reason"],
            },
        )
        return result

    if _sms_is_self_directed_followup_courtesy(inbound_text):
        return _sms_normalize_tasker_payload({
            "ok": True, "should_reply": False, "block_reply": True,
            "handoff_needed": False, "needs_review": False,
            "reason": "Agent said they will follow up; no scheduling reply needed",
        })

    if message_id and str(row_obj.get("last_message_id") or "").strip() == message_id:
        return _sms_normalize_tasker_payload(
            {"ok": True, "duplicate": True, "should_reply": False, "reason": "Duplicate message_id ignored"}
        )

    if _sms_is_recent_handled_coalesced_suffix_replay(row_obj, inbound_text, received_at):
        result = _sms_normalize_tasker_payload(
            {
                "ok": True,
                "duplicate": True,
                "should_reply": False,
                "reason": "Recent handled coalesced suffix replay ignored",
            }
        )
        _sms_append_debug(
            "incoming_sms_coalesced_suffix_suppressed",
            {"request_id": request_id, "phone": phone_raw, "message": inbound_text, "reason": result["reason"]},
        )
        return result

    if _sms_is_recent_duplicate_inbound(row_obj, inbound_text, received_at):
        result = _sms_normalize_tasker_payload(
            {
                "ok": True,
                "duplicate": True,
                "should_reply": False,
                "reason": "Recent duplicate inbound text ignored",
            }
        )
        _sms_append_debug(
            "incoming_sms_duplicate_suppressed",
            {"request_id": request_id, "phone": phone_raw, "message": inbound_text, "reason": result["reason"]},
        )
        return result

    if _sms_is_already_reviewed_repeated_question(row_obj, inbound_text):
        result = _sms_normalize_tasker_payload({
            "ok": True, "should_reply": False, "reply_text": "", "block_reply": True,
            "handoff_needed": False, "needs_review": False,
            "reason": "Repeated question already routed for manual review",
        })
        _sms_append_debug(
            "incoming_sms_answered_repeat_suppressed",
            {"request_id": request_id, "phone": phone_raw, "message_id": message_id,
             "reason": result["reason"]},
        )
        return result

    if _sms_is_durable_handled_duplicate(row_obj, inbound_text):
        result = _sms_normalize_tasker_payload(
            {
                "ok": True,
                "duplicate": True,
                "should_reply": False,
                "reason": "Durably handled inbound replay ignored",
            }
        )
        _sms_append_debug(
            "incoming_sms_duplicate_suppressed",
            {"request_id": request_id, "phone": phone_raw, "message": inbound_text, "reason": result["reason"]},
        )
        return result

    _sms_update_row_fields(
        ws,
        row_idx,
        headers,
        {
            "last_inbound_text": _sms_normalize_handled_inbound_text(inbound_text),
            "last_inbound_at": received_at,
            "last_contact_time": received_at,
            "last_message_id": message_id,
        },
    )
    row_obj.update(
        {
            "last_inbound_text": _sms_normalize_handled_inbound_text(inbound_text),
            "last_inbound_at": received_at,
            "last_contact_time": received_at,
            "last_message_id": message_id,
        }
    )
    _sms_append_history(ws, row_idx, headers, row_obj, {"role": "agent", "text": inbound_text, "ts": received_at})

    if _sms_is_prior_opt_out_conversation(row_obj) and _sms_is_regulatory_legal_notice(inbound_text):
        already_alerted = _sms_has_post_opt_out_legal_notice_alert(row_obj)
        _sms_update_row_fields(
            ws,
            row_idx,
            headers,
            {
                "response_status": inbound_text,
                "mailshake_status": "R",
                "conversation_summary": "Opt-out retained; regulatory/legal notice owner alert recorded",
                "ai_state": "done",
                "call_booking_status": "closed_no_interest",
                "call_eligible": "",
                "call_time_bucket": "",
                "call_scheduled_for": "",
                "callback_requested": "no",
                "callback_time": "",
                "handoff_flag": "FALSE",
                "human_override": "TRUE",
            },
        )
        return _sms_normalize_tasker_payload({
            "ok": True,
            "should_reply": False,
            "reply_text": "",
            "lead_status": "R",
            "conversation_done": True,
            "handoff_needed": not already_alerted,
            "needs_review": False,
            "alert_needed": not already_alerted,
            "handoff_type": "" if already_alerted else "COMPLIANCE / LEGAL NOTICE",
            "reason": (
                "Opt-out retained; regulatory/legal notice owner alert already recorded"
                if already_alerted
                else "Opt-out retained; regulatory/legal notice owner alert recorded"
            ),
            "row": row_idx,
        })

    if _sms_is_prior_opt_out_conversation(row_obj) and _sms_is_clear_post_opt_out_interest(inbound_text):
        already_alerted = _sms_has_post_opt_out_interest_alert(row_obj)
        if not already_alerted:
            _sms_update_row_fields(
                ws,
                row_idx,
                headers,
                {
                    "response_status": inbound_text,
                    "conversation_summary": "Opt-out retained; post-opt-out renewed interest owner alert recorded",
                },
            )
        return _sms_normalize_tasker_payload({
            "ok": True,
            "should_reply": False,
            "reply_text": "",
            "lead_status": "R",
            "conversation_done": True,
            "handoff_needed": not already_alerted,
            "needs_review": False,
            "alert_needed": not already_alerted,
            "handoff_type": "" if already_alerted else "POST-OPT-OUT RENEWED INTEREST",
            "reason": (
                "Opt-out retained; renewed-interest owner alert already recorded"
                if already_alerted
                else "Opt-out retained; renewed-interest owner alert recorded"
            ),
            "row": row_idx,
        })

    automated_stop_instruction = bool(re.search(
        r"\breply\s+stop\s+to\s+(?:end|unsubscribe|cancel|opt out)\b",
        inbound_text, re.IGNORECASE,
    ))
    # A legacy takeover flag must not turn an unowned personal thread into an
    # owner alert. Mapped campaign rows and explicit service/callback context
    # remain eligible through _sms_is_unrelated_personal().
    if (not _sms_is_opt_out(inbound_text) and not automated_stop_instruction
            and not _sms_is_post_handoff_callback_update(row_obj, inbound_text)
            and _sms_is_unrelated_personal(inbound_text, row_obj)):
        _sms_append_debug(
            "incoming_sms_unrelated_personal_suppressed",
            {"request_id": request_id, "phone": phone_raw, "message_id": message_id,
             "reason": "No short-sale context in personal inbound"},
        )
        return _sms_normalize_tasker_payload({
            "ok": True, "should_reply": False, "reply_text": "", "block_reply": True,
            "handoff_needed": False, "needs_review": False,
            "reason": "Unrelated personal message; no sales action", "row": row_idx,
        })

    if not _sms_is_opt_out(inbound_text):
        active_file = _active_crisp_file_lookup_for_row_obj(row_obj)
        if active_file.get("unavailable"):
            decision = _sms_decision(
                lead_status="Y",
                handoff_needed=True,
                block_reply=True,
                handoff_type="ACTIVE FILE LOOKUP UNAVAILABLE",
                reason="Active Crisp file lookup unavailable; automated sales response paused for owner review",
            )
        elif active_file.get("active_file") and not active_file.get("owner_exception_id"):
            decision = _sms_decision(
                lead_status="R",
                handoff_needed=True,
                block_reply=True,
                handoff_type="EXISTING CRISP FILE SUPPORT",
                reason="Active Crisp file matched; sales automation suppressed and routed to file support",
            )
        else:
            decision = None
        if decision:
            updates = {
                "response_status": inbound_text,
                "mailshake_status": decision["lead_status"],
                "conversation_summary": decision["reason"],
                "ai_state": "handoff",
                "call_booking_status": "existing_crisp_file" if active_file.get("active_file") else "interested_no_call",
                "handoff_flag": "TRUE",
                "human_override": "TRUE",
            }
            _sms_update_row_fields(ws, row_idx, headers, updates)
            return _sms_normalize_tasker_payload({
                "ok": True,
                "should_reply": False,
                "reply_text": "",
                "lead_status": decision["lead_status"],
                "conversation_done": False,
                "handoff_needed": True,
                "needs_review": False,
                "reason": decision["reason"],
                "call_booking_status": updates["call_booking_status"],
                "alert_needed": False,
                "handoff_type": decision["handoff_type"],
                "row": row_idx,
            })

    auto_count = _sms_count(row_obj)
    available_now = _sms_available_now_window(row_obj, inbound_text, body.get("received_at"))
    if available_now:
        phone_col = headers.index("phone")
        phone = _sms_normalize_phone(phone_raw)
        available_now = sum(1 for row in rows[1:] if len(row) > phone_col and
                            _sms_normalize_phone(row[phone_col]) == phone) == 1
    classified_decision = _sms_build_decision(row_obj, inbound_text, received_at, available_now=available_now)
    terminal_locked = (
        str(row_obj.get("human_override") or "").upper() == "TRUE"
        or str(row_obj.get("handoff_flag") or "").upper() == "TRUE"
        or str(row_obj.get("ai_state") or "").lower() == "handoff"
    )
    if terminal_locked:
        decision = classified_decision
    elif (
        _sms_is_opt_out(inbound_text)
        or re.search(r"\breply\s+stop\s+to\s+(?:end|unsubscribe|cancel|opt out)\b", inbound_text, re.IGNORECASE)
        or _sms_is_automated_routing_notice(inbound_text)
        or _sms_is_post_handoff_callback_update(row_obj, inbound_text)
    ):
        decision = classified_decision
    elif auto_count >= 3 and _sms_is_final_courtesy(inbound_text):
        decision = _sms_decision(
            lead_status=str(row_obj.get("mailshake_status") or "Y"),
            block_reply=True,
            preserve_existing_state=True,
            reason="Courtesy acknowledgment at reply cap; no further reply needed",
        )
    elif (
        auto_count >= 3
        and not classified_decision.get("bypass_reply_cap")
        and not _sms_is_terminal_closeout_decision(classified_decision)
        and not (
            classified_decision.get("handoff_needed")
            or classified_decision.get("needs_review")
            or classified_decision.get("alert_needed")
        )
    ):
        decision = _sms_decision(
            lead_status="Y",
            handoff_needed=True,
            block_reply=True,
            handoff_type="MAX REPLIES REACHED",
            reason="Max auto replies reached; manual follow-up needed",
        )
    else:
        decision = classified_decision
    if decision.get("info_email_to") and not decision.get("handoff_needed") and not decision.get("block_reply"):
        try:
            _sms_send_requested_info_email(row_idx, phone_raw, decision["info_email_to"], message_id or request_id)
        except Exception:
            logger.exception("sms-chatbot: requested information email needs receipt review")
            decision = _sms_decision(
                handoff_needed=True, block_reply=True, handoff_type="INFO EMAIL DELIVERY REVIEW",
                reason="Requested information email delivery needs review; no success acknowledgement sent",
            )
    decision = _sms_enforce_first_person(decision)
    should_reply = _sms_should_reply(decision, auto_count)
    if should_reply and decision.get("preserve_reply_formatting"):
        reply_text = str(decision.get("reply_text") or "").strip()
    else:
        reply_text = _sms_normalize_whitespace(decision.get("reply_text") or "") if should_reply else ""
    lead_status = str(decision.get("lead_status") or "Y")
    if lead_status not in {"R", "Y", "O", "H"}:
        lead_status = "Y"
    conversation_done = bool(decision.get("conversation_done"))
    handoff_needed = bool(decision.get("handoff_needed"))
    needs_review = bool(decision.get("needs_review"))
    reason = str(decision.get("reason") or "")

    preserve_existing_state = bool(decision.get("preserve_existing_state"))
    terminal_handoff = handoff_needed or needs_review or (bool(decision.get("alert_needed")) and decision.get("response_id") != "self_initiated_contact_ack")
    updates = {} if preserve_existing_state else {
        "response_status": inbound_text,
        "mailshake_status": lead_status,
        "conversation_summary": (
            "Repeated answered message awaiting manual review"
            if decision.get("handoff_type") == "REPEATED ANSWERED MESSAGE REVIEW"
            else reason
        ),
        "ai_state": "handoff" if terminal_handoff else ("done" if conversation_done else "active"),
        "call_booking_status": str(decision.get("call_booking_status") or "") or (
            "closed_no_interest"
            if conversation_done and lead_status in {"R", "H"}
            else ("warm_future_interest" if conversation_done and lead_status == "O" else "interested_no_call")
        ),
        "handoff_flag": "TRUE" if terminal_handoff else "FALSE",
        "human_override": "TRUE" if terminal_handoff else "FALSE",
    }
    if not preserve_existing_state and _sms_is_opt_out(inbound_text):
        updates["call_eligible"] = ""
        updates["call_time_bucket"] = ""
        updates["call_scheduled_for"] = ""
        updates["human_override"] = "TRUE"
    callback_time = str(decision.get("callback_time") or "")
    if not preserve_existing_state and updates["call_booking_status"] in {"scheduled_callback", "call_now"}:
        updates["callback_requested"] = "yes"
        updates["callback_time"] = callback_time if updates["call_booking_status"] == "scheduled_callback" else ""
    if not preserve_existing_state and updates["call_booking_status"] == "scheduled_callback":
        updates["call_eligible"] = ""
        updates["call_time_bucket"] = ""
        updates["call_scheduled_for"] = ""
    if not preserve_existing_state and decision.get("clear_callback"):
        updates["callback_requested"] = "no"
        updates["callback_time"] = ""
    if not preserve_existing_state and decision.get("info_email_to"):
        updates["email"] = str(decision["info_email_to"])
    if updates:
        _sms_update_row_fields(ws, row_idx, headers, updates)

    result = _sms_normalize_tasker_payload(
        {
            "ok": True,
            "should_reply": should_reply,
            "reply_text": reply_text,
            "reply_to_phone": _sms_normalize_phone(phone_raw) if should_reply else "",
            "lead_status": lead_status,
            "conversation_done": conversation_done,
            "handoff_needed": handoff_needed,
            "needs_review": needs_review,
            "reason": reason,
            "call_booking_status": str(row_obj.get("call_booking_status") or "") if preserve_existing_state else updates["call_booking_status"],
            "callback_time": callback_time,
            "callback_updated": bool(decision.get("callback_updated")),
            "alert_needed": bool(decision.get("alert_needed")),
            "handoff_type": str(decision.get("handoff_type") or ""),
            "response_id": str(decision.get("response_id") or _sms_response_id_for_text(reply_text)) if should_reply else "",
            "info_email_to": str(decision.get("info_email_to") or ""),
            "info_email_approval_required": bool(decision.get("info_email_approval_required")),
            "row": row_idx,
        }
    )
    if should_reply:
        _sms_register_pending_reply(phone_raw, reply_text, request_id, message_id, inbound_text)

    _sms_append_debug(
        "incoming_sms_result",
        {
            "request_id": request_id,
            "phone": phone_raw,
            "message": inbound_text,
            "should_reply": result["should_reply_text"],
            "reply_text": reply_text,
            "reason": reason,
            "lead_status": lead_status,
        },
    )
    return result


def _sms_validate_token(body: Dict[str, Any], request: Optional[Request] = None) -> None:
    supplied = str(body.get("token") or "").strip()
    header_token = request.headers.get("x-crisp-token", "").strip() if request else ""
    if not SMS_CHATBOT_ALLOWED_TOKEN or supplied == SMS_CHATBOT_ALLOWED_TOKEN or header_token == SMS_CHATBOT_ALLOWED_TOKEN:
        return
    raise HTTPException(status_code=403, detail="bad token")


async def _sms_parse_request_body(request: Request) -> Dict[str, Any]:
    content_type = request.headers.get("content-type", "").lower()
    raw = await request.body()
    if "application/json" in content_type:
        try:
            parsed = json.loads(raw.decode("utf-8") if raw else "{}")
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="invalid_json")
        if not isinstance(parsed, dict):
            raise HTTPException(status_code=400, detail="invalid_payload")
        return parsed
    parsed_qs = urllib.parse.parse_qs(raw.decode("utf-8", errors="replace"), keep_blank_values=True)
    return {key: values[-1] if values else "" for key, values in parsed_qs.items()}


def _sms_handle_action(body: Dict[str, Any], request_id: str, request: Optional[Request] = None) -> Dict[str, Any]:
    _sms_validate_token(body, request)
    action = str(body.get("action") or "incoming_sms").lower()
    if action in {"incoming_sms", "inbound_watchdog", "reconcile_inbound"}:
        return _sms_handle_incoming(body, request_id)
    if action == "reply_sent":
        return _sms_handle_reply_sent(body, request_id)
    if action == "manual_reply_sent":
        return _sms_handle_manual_reply_sent(body, request_id)
    return {"ok": False, "error": "Unknown action", "should_reply": False}


@app.post("/sms-chatbot")
async def sms_chatbot(request: Request):
    """Service-account-backed inbound SMS chatbot endpoint for Tasker/Android."""
    request_id = hashlib.sha1(f"{time.time()}:{id(request)}".encode()).hexdigest()[:16]
    body = await _sms_parse_request_body(request)
    _sms_append_debug(
        "backend_doPost_start",
        {
            "request_id": request_id,
            "phone": body.get("phone") or body.get("p") or "",
            "message": body.get("message") or "",
            "body": _sms_mask_sensitive(body),
        },
    )
    try:
        return _sms_handle_action(body, request_id, request)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("sms-chatbot: request failed")
        _sms_append_debug(
            "backend_doPost_error",
            {"request_id": request_id, "error": str(exc), "body": _sms_mask_sensitive(body)},
        )
        return {"ok": False, "error": str(exc), "should_reply": False}


@app.get("/sms-chatbot")
async def sms_chatbot_get(request: Request):
    """GET-compatible fallback for Tasker configurations that cannot POST."""
    request_id = hashlib.sha1(f"{time.time()}:{id(request)}".encode()).hexdigest()[:16]
    body = dict(request.query_params)
    _sms_append_debug(
        "backend_doGet_start",
        {
            "request_id": request_id,
            "phone": body.get("phone") or body.get("p") or "",
            "message": body.get("message") or "",
            "body": _sms_mask_sensitive(body),
        },
    )
    try:
        return _sms_handle_action(body, request_id, request)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("sms-chatbot: GET request failed")
        _sms_append_debug(
            "backend_doGet_error",
            {"request_id": request_id, "error": str(exc), "body": _sms_mask_sensitive(body)},
        )
        return {"ok": False, "error": str(exc), "should_reply": False}


@app.post("/internal/verifier-closeout")
async def internal_verifier_closeout(request: Request):
    """Native initial/final cohort proof; never sends or changes Sheet1."""
    _auth_internal_request(request)
    payload = await request.json()
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")
    def execute():
        from verifier_closeout import handle
        from scripts.free_short_sale_source_pilot import sheets_client
        return handle(sheets_client(SC_JSON), GSHEET_ID, payload)
    try:
        return await asyncio.to_thread(execute)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except urllib.error.HTTPError as exc:
        if exc.code in (429, 500, 502, 503, 504):
            raise HTTPException(status_code=503, detail='native_proof_read_unavailable_retry_after_60_seconds') from exc
        raise


@app.post("/internal/pilot-verifier-contract")
async def internal_pilot_verifier_contract(request: Request):
    """Shared Pilot-only owner writes/receipts; this route cannot send outreach."""
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid_json")
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")

    def execute():
        from pilot_verifier_contract import handle
        from scripts.free_short_sale_source_pilot import sheets_client
        return handle(sheets_client(SC_JSON), GSHEET_ID, payload)

    try:
        return await asyncio.to_thread(execute)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except urllib.error.HTTPError as exc:
        if exc.code in (429, 500, 502, 503, 504):
            raise HTTPException(status_code=503, detail='native_proof_read_unavailable_retry_after_60_seconds') from exc
        raise


@app.post("/internal/pilot-verifier-queue/process")
async def internal_pilot_verifier_queue_process(request: Request):
    """Authenticated immediate drain; the background worker remains authoritative."""
    _auth_internal_request(request)
    try:
        stats = await asyncio.to_thread(_process_pilot_verifier_queue_once)
        return {"ok": True, "stats": stats, "sends": 0}
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/internal/pilot-verifier-queue/status")
async def internal_pilot_verifier_queue_status(request: Request):
    _auth_internal_request(request)
    from pilot_verifier_queue import status_snapshot

    return {
        "ok": True,
        "enabled": PILOT_VERIFIER_QUEUE_ENABLED,
        "worker_alive": bool(
            _pilot_verifier_queue_thread and _pilot_verifier_queue_thread.is_alive()
        ),
        "queue": status_snapshot(),
        "sends": 0,
    }


@app.post("/internal/send-initial-sms")
async def internal_send_initial_sms(request: Request):
    """Send an initial SMS from the production bot using Render-side credentials."""
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid_json")
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")

    intake = _utcnow_iso()
    payload.pop("_opener_intake_at", None)
    try:
        return await asyncio.to_thread(_send_initial_sms_from_payload, {**payload, "_opener_intake_at": intake})
    except _InitialSMSPreflightReadQuota:
        # No mutation was attempted and the current row identity may be unreadable.
        # Surface the quota error without trying to create an unverified intent.
        raise
    except HTTPException as exc:
        from initial_sms_recovery import persist, retryable_error
        if retryable_error(exc.status_code, exc.detail):
            # A 502 may already have committed an outbox row. Persist the same
            # request for the existing guarded, idempotent enqueue to reconcile.
            # Never manufacture a second message or reset a phone-side lease.
            row = await asyncio.to_thread(_get_leads_ws().row_values, int(payload['row']))
            pinned = dict(payload)
            pinned['stable_id'] = _row_value(row, 27)
            queue = await asyncio.to_thread(_get_initial_sms_queue_ws)
            with _initial_sms_queue_lock:
                intent = persist(queue, pinned, 'production-initial-recovery',
                                 (datetime.now(timezone.utc) + timedelta(minutes=2)).isoformat(), submitted_at=intake)
            logger.warning('INITIAL_SMS_DURABLE_RETRY request_id=%s row=%s', intent, payload['row'])
        raise


@app.get("/internal/initial-sms-admission")
async def internal_initial_sms_admission_policy(request: Request):
    """Read-only release evidence for initial SMS guards."""
    from bot_min import _listing_phone_attributed
    unbound = {"number": "202-555-0143", "source": "rapid_fallback", "confidence": "low"}
    _auth_internal_request(request)
    return {"ok": True, "service_revision": SERVICE_REVISION,
            "producer_phone_policy": "named-agent-v1",
            "rejects_unbound_fallback": not _listing_phone_attributed("Example Agent", unbound, {}, {}),
            "rejects_invalid_phones": not any(map(valid_nanp_phone, ("2020000000", "5115550143", "2147483647"))),
            "floor": INITIAL_SMS_LEGACY_ARTIFACT_ROW_FLOOR or 9000,
            "proof": "initial-review-v1", "same_intent_only": True,
            "recipient_local_hours": "08:00-20:00", "writes": 0, "sends": 0}


@app.post("/internal/process-initial-sms-queue")
async def internal_process_initial_sms_queue(request: Request):
    """Drain verifier fallback rows from the Sheet-backed initial SMS queue."""
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    if payload is None:
        payload = {}
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")
    max_items = int(payload.get("max_items") or 20)
    ignore_initial_hours = bool(payload.get("ignore_initial_hours"))
    processed = await asyncio.to_thread(
        _process_initial_sms_queue,
        max_items=max_items,
        ignore_initial_hours=ignore_initial_hours,
    )
    return {"status": "processed", "processed": processed}


@app.post("/internal/send-followup-sms")
async def internal_send_followup_sms(request: Request):
    """Defer standard reminders; queue genuinely custom owner follow-ups."""
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid_json")
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")

    result = await asyncio.to_thread(_send_followup_sms_from_payload, payload)
    if result.get("status") == "deferred_to_scheduled_video_followup":
        return Response(content=json.dumps(result), status_code=202, media_type="application/json")
    return result


@app.post("/internal/followup-sms-status")
async def internal_followup_sms_status(request: Request):
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid_json")
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")
    return await asyncio.to_thread(_get_crm_followup_sms_status, str(payload.get("request_id") or ""))


@app.post("/internal/recover-owner-confirmed-followup")
async def internal_recover_owner_confirmed_followup(request: Request):
    """Exact owner-confirmed message recovery; never generates or retries media."""
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid_json")
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid_payload")
    return await asyncio.to_thread(_recover_owner_confirmed_followup, payload)


@app.get("/internal/review-opener-sms")
async def internal_review_opener_sms(request: Request):
    """Aggregate opener outcomes only. Never invoke sends or eligibility evaluation."""
    _auth_internal_request(request)
    import bot_min as scheduler
    from opener_delivery_review import review_opener_delivery
    return await asyncio.to_thread(review_opener_delivery, scheduler)


@app.get("/internal/review-followup-comparison")
async def internal_review_followup_comparison(request: Request):
    """Aggregate seven-day outcomes. No send, reconciliation or eligibility checks."""
    _auth_internal_request(request)
    import bot_min as scheduler
    from followup_scorecard_review import review_followup_comparison
    return await asyncio.to_thread(review_followup_comparison, scheduler)


@app.get("/internal/review-followup-sms")
async def internal_review_followup_sms(request: Request):
    """Read-only overdue inventory; does not evaluate a send or invoke media."""
    _auth_internal_request(request)
    import bot_min as scheduler
    return await asyncio.to_thread(scheduler.review_followup_delivery)


@app.post("/internal/reconcile-followup-sms")
async def internal_reconcile_followup_sms(request: Request):
    """Evaluate a bounded recovery cohort through the unchanged scheduler policy."""
    return await _evaluate_followup_recovery(request)


@app.post("/internal/reconcile-text-followup-sms")
async def internal_reconcile_text_followup_sms(request: Request):
    """Receipt-pinned ordinary text only; never select, prepare or retry media."""
    return await _evaluate_followup_recovery(request, text_only=True)


@app.get("/internal/text-followup-policy")
async def internal_text_followup_policy(request: Request):
    """Non-secret runtime proof of the deployed text-only safety configuration."""
    _auth_internal_request(request)
    return {"ordinary_text_only": os.getenv("ORDINARY_TEXT_FOLLOWUPS_ONLY", "false").lower() == "true",
            "personalized_video_enabled": os.getenv("VIDEO_FOLLOWUP_ENABLED", "false").lower() == "true",
            "video_generation_enabled": os.getenv("VIDEO_FOLLOWUP_GENERATION_ENABLED", "false").lower() == "true",
            "video_live_approved": os.getenv("VIDEO_FOLLOWUP_LIVE_APPROVED", "false").lower() == "true",
            "video_initials_after": os.getenv("VIDEO_FOLLOWUP_INITIALS_AFTER", ""),
            "video_future_only_after": os.getenv("VIDEO_FOLLOWUP_FUTURE_ONLY_AFTER", ""),
            "video_daily_cents": os.getenv("VIDEO_FOLLOWUP_DAILY_CENTS", "300"),
            "video_monthly_cents": os.getenv("VIDEO_FOLLOWUP_MONTHLY_CENTS", "7500"),
            "video_per_item_cents": 10,
            "recovery_requires_pinned_episode": True, "sent": False}


@app.get("/internal/video-followup-diagnostics")
async def internal_video_followup_diagnostics(request: Request):
    """Exact stored-job diagnostics; never process media, contact providers or send."""
    _auth_internal_request(request)
    from video_followup_diagnostics import snapshot, validate_keys
    try:
        keys = validate_keys(request.query_params.get("keys"))
    except ValueError:
        raise HTTPException(status_code=400, detail="bounded_exact_job_keys_required")
    try:
        result = await asyncio.to_thread(snapshot, keys)
        return Response(content=json.dumps(result), media_type="application/json",
                        headers={"Cache-Control": "no-store"})
    except Exception as exc:
        logger.warning("VIDEO_DIAGNOSTICS_UNAVAILABLE error_type=%s", type(exc).__name__)
        raise HTTPException(status_code=503, detail="stored_video_diagnostics_unavailable")


async def _evaluate_followup_recovery(request: Request, *, text_only=False):
    _auth_internal_request(request)
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid_json")
    rows = payload.get("rows") if isinstance(payload, dict) else None
    if (not isinstance(rows, list) or not 1 <= len(rows) <= 20
            or any(type(row) is not int or not 2 <= row < 9000 for row in rows)):
        raise HTTPException(status_code=400, detail="bounded_rows_required")
    episodes = payload.get("expected_episodes")
    if text_only and episodes is None:
        raise HTTPException(status_code=400, detail="exact_expected_episodes_required")
    if episodes is not None:
        if (not isinstance(episodes, list) or len(episodes) != len(rows)
                or any(not isinstance(e, dict) or set(e) != {"row", "phone", "stable_id", "initial_sent_at"}
                       or type(e["row"]) is not int or e["row"] not in rows
                       or not re.fullmatch(r"[0-9]{10}", str(e["phone"]))
                       or not isinstance(e["stable_id"], str) or not e["stable_id"]
                       or not isinstance(e["initial_sent_at"], str) or not e["initial_sent_at"]
                       for e in episodes)
                or len({e["row"] for e in episodes}) != len(rows)):
            raise HTTPException(status_code=400, detail="exact_expected_episodes_required")

    def evaluate():
        import bot_min as scheduler
        if not scheduler._follow_up_pass_lock.acquire(blocking=False):
            raise HTTPException(status_code=409, detail="followup_pass_active")
        try:
            options = {"expected_episodes": {e["row"]:e for e in episodes}} if episodes is not None else {}
            if text_only:
                options["text_only"] = True
            outcomes = scheduler._follow_up_pass(only_rows=set(rows), recipient_local_hours=True, **options)
        finally:
            scheduler._follow_up_pass_lock.release()
        return {"status": "evaluated", "rows": rows, "outcomes": outcomes or [], "sent": False,
                "reason": "Read exact outbox receipts; evaluation is not delivery proof."}

    return await asyncio.to_thread(evaluate)


@app.post("/internal/reconcile-corrected-phone-contact")
async def internal_reconcile_corrected_phone_contact(request: Request):
    """Review/apply a receipt-backed episode; never send or release voice here."""
    _auth_internal_request(request)
    payload = await request.json()
    if not isinstance(payload, dict) or type(payload.get("row")) is not int or not 2 <= payload["row"] < 9000:
        raise HTTPException(status_code=400, detail="bounded_row_required")

    def reconcile():
        import bot_min as scheduler
        from corrected_phone_contact import MARKER, prepare, state_hash
        if not scheduler._follow_up_pass_lock.acquire(blocking=False):
            raise HTTPException(status_code=409, detail="followup_pass_active")
        try:
            api = scheduler.sheets_service.spreadsheets().values()
            number = payload["row"]
            def read():
                response = api.get(spreadsheetId=scheduler.GSHEET_ID,
                    range=f"{scheduler.GSHEET_TAB}!A{number}:AS{number}",
                    valueRenderOption="UNFORMATTED_VALUE").execute().get("values", [])
                return (response[0] if response else []) + [""] * max(0, 45 - len(response[0] if response else []))
            row = read()
            fleet = api.get(spreadsheetId=scheduler.GSHEET_ID,
                range=f"{scheduler.GSHEET_TAB}!A2:AS{scheduler.ws.row_count}",
                valueRenderOption="UNFORMATTED_VALUE").execute().get("values", [])
            entries = api.get(spreadsheetId=scheduler.GSHEET_ID, range="sms_pending_sends!A2:S",
                valueRenderOption="UNFORMATTED_VALUE").execute().get("values", [])
            try:
                episode = prepare(number, row, fleet, entries, payload, scheduler._parse_sheet_datetime)
                inbound = api.get(spreadsheetId=scheduler.GSHEET_ID, range="sms_inbound_queue!A2:H",
                    valueRenderOption="UNFORMATTED_VALUE").execute().get("values", [])
                from corrected_phone_contact import digits
                if any(len(e) > 5 and digits(e[5]) == episode["phone"] for e in inbound):
                    raise ValueError("Current-phone inbound queue requires review")
                if scheduler.check_reply(row[2], episode["initialReceipt"]["created_at"]):
                    raise ValueError("Current-phone reply requires review")
                if scheduler._followup_has_recorded_conversation(row) or scheduler._followup_has_contact_hold(row):
                    raise ValueError("Contact/conversation hold remains")
            except (ValueError, TypeError, KeyError) as exc:
                raise HTTPException(status_code=409, detail=str(exc))
            digest = state_hash(row)
            plan_hash = state_hash([episode])
            result = {"status": "reviewed", "stateHash": digest, "planHash": plan_hash, "episode": episode,
                      "followupHours": scheduler.FU_HOURS, "graceMinutes": scheduler.FOLLOWUP_DUE_GRACE_MINUTES,
                      "sends": 0, "voiceReleased": False}
            if payload.get("apply") is not True:
                return result
            if (payload.get("expectedStateHash") != digest or payload.get("expectedPlanHash") != plan_hash
                    or state_hash(read()) != digest):
                raise HTTPException(status_code=409, detail="owning_state_changed")
            updated = list(row)
            updated[9] = ""
            updated[25] = str(row[25]) + "\n" + MARKER + " " + json.dumps(episode, separators=(",", ":"))
            api.batchUpdate(spreadsheetId=scheduler.GSHEET_ID, body={"valueInputOption": "RAW", "data": [
                {"range": f"{scheduler.GSHEET_TAB}!J{number}", "values": [[updated[9]]]},
                {"range": f"{scheduler.GSHEET_TAB}!Z{number}", "values": [[updated[25]]]},
            ]}).execute()
            if state_hash(read()) != state_hash(updated):
                raise HTTPException(status_code=409, detail="durable_readback_failed_reconcile_before_retry")
            return {**result, "status": "reconciled", "durableReadback": True}
        finally:
            scheduler._follow_up_pass_lock.release()

    return await asyncio.to_thread(reconcile)


_RELATIVE_TIME_RE = re.compile(
    r"(?P<count>\d+)\s*(?P<unit>minute|min|hour|hr|day|week|month|year)s?",
    re.IGNORECASE,
)


def _parse_relative_time(text: str) -> Optional[datetime]:
    matches = list(_RELATIVE_TIME_RE.finditer(text or ""))
    if not matches:
        return None
    now = datetime.utcnow()
    total = timedelta()
    for match in matches:
        count = int(match.group("count"))
        unit = match.group("unit").lower()
        if unit in {"minute", "min"}:
            total += timedelta(minutes=count)
        elif unit in {"hour", "hr"}:
            total += timedelta(hours=count)
        elif unit == "day":
            total += timedelta(days=count)
        elif unit == "week":
            total += timedelta(weeks=count)
        elif unit == "month":
            total += timedelta(days=30 * count)
        elif unit == "year":
            total += timedelta(days=365 * count)
    return now - total if total else None


def _parse_listing_timestamp(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        ts = float(value)
        if ts > 1e12:
            ts /= 1000.0
        try:
            return datetime.utcfromtimestamp(ts)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if re.fullmatch(r"-?\d+(\.\d+)?", raw):
            try:
                ts = float(raw)
            except ValueError:
                return None
            if ts > 1e12:
                ts /= 1000.0
            try:
                return datetime.utcfromtimestamp(ts)
            except (OverflowError, OSError, ValueError):
                return None
        relative = _parse_relative_time(raw)
        if relative:
            return relative
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo:
            return parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed
    return None


def _extract_listing_timestamp(row: Dict[str, Any]) -> Optional[datetime]:
    for key in (
        "datePosted",
        "listedDate",
        "listingDate",
        "datePostedString",
        "timeOnZillowTimestamp",
        "timeOnZillow",
    ):
        if key in row:
            ts = _parse_listing_timestamp(row.get(key))
            if ts:
                return ts
    hdp_info = row.get("hdpData") or {}
    if isinstance(hdp_info, dict):
        home_info = hdp_info.get("homeInfo") or {}
        if isinstance(home_info, dict):
            for key in ("datePosted", "timeOnZillow", "timeOnZillowTimestamp"):
                ts = _parse_listing_timestamp(home_info.get(key))
                if ts:
                    return ts
    return None


def _select_recent_rows(rows: List[Dict[str, Any]], limit: int) -> List[Dict[str, Any]]:
    if limit <= 0 or len(rows) <= limit:
        return rows
    annotated: List[tuple] = []
    for idx, row in enumerate(rows):
        ts = _extract_listing_timestamp(row)
        annotated.append((ts, idx, row))
    if not any(ts for ts, _, _ in annotated):
        return rows[:limit]
    annotated.sort(
        key=lambda item: (
            item[0] is None,
            -(item[0].timestamp()) if item[0] else 0,
            item[1],
        )
    )
    return [row for _, _, row in annotated[:limit]]


# ──────────────────────────────────────────────────────────────────────
# Health check & export utilities
# ──────────────────────────────────────────────────────────────────────
@app.get("/")
def root():
    return {"status": "ok"}


@app.head("/")
def root_head():
    return Response(status_code=200)


# ──────────────────────────────────────────────────────────────────────
# Webhook – receives new listings from Apify
# ──────────────────────────────────────────────────────────────────────
@app.post("/apify-hook")
async def apify_hook(request: Request):
    """
    Accepts:
      • {"listings": [...]} – direct POST of listings (preferred)
      • {"items": [...]} or {"data": [...]} – alternate list payloads
      • {"datasetId": "..."} – fetch rows from that dataset (legacy webhooks)
    """
    try:
        body = await request.body()
    except ClientDisconnect:
        logger.info("apify-hook: client disconnected while reading body")
        return Response(status_code=200)
    payload: Any = {}
    if body:
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            content_type = request.headers.get("content-type", "")
            if "application/x-www-form-urlencoded" in content_type:
                parsed = urllib.parse.parse_qs(body.decode("utf-8", errors="ignore"))
                payload = {
                    key: values[0] if len(values) == 1 else values
                    for key, values in parsed.items()
                }
            else:
                payload = {}
    if payload == {}:
        dataset_qs = request.query_params.get("datasetId") or request.query_params.get(
            "dataset_id"
        )
        if not dataset_qs:
            logger.info(
                "apify-hook: empty payload (ignored). content_type=%s content_length=%s",
                request.headers.get("content-type"),
                request.headers.get("content-length"),
            )
            return {"status": "ignored", "reason": "empty payload"}
        logger.info(
            "apify-hook: empty payload but datasetId provided via query params: %s",
            dataset_qs,
        )
    if isinstance(payload, dict):
        logger.debug("Incoming webhook payload keys=%s", list(payload.keys()))
    elif isinstance(payload, list):
        logger.debug("Incoming webhook payload list length=%s", len(payload))

    dataset_id = None
    rows: Optional[List[Dict[str, Any]]] = None
    run_id = None
    row_source = "none"
    query_params = request.query_params

    payload_listings = None
    if isinstance(payload, list):
        rows = payload
        row_source = "payload_list"
    elif isinstance(payload, dict):
        dataset_id = (
            payload.get("datasetId")
            or payload.get("dataset_id")
            or payload.get("datasetID")
            or payload.get("defaultDatasetId")
            or payload.get("upstreamDatasetId")
        )
        if isinstance(payload.get("items"), list):
            rows = payload.get("items")
            row_source = "payload.items"
        elif isinstance(payload.get("data"), list):
            rows = payload.get("data")
            row_source = "payload.data"
        elif isinstance(payload.get("listings"), list):
            rows = payload.get("listings")
            row_source = "payload.listings"
            payload_listings = rows

        run_id = payload.get("actorRunId") or payload.get("runId")
        resource = payload.get("resource")
        event_data = payload.get("eventData") if isinstance(payload.get("eventData"), dict) else None
        data_payload = payload.get("data") if isinstance(payload.get("data"), dict) else None
        if event_data and not resource:
            resource = event_data.get("resource")
        if data_payload and not resource:
            resource = data_payload.get("resource")
        if isinstance(resource, dict):
            dataset_id = dataset_id or resource.get("datasetId") or resource.get("defaultDatasetId")
            run_id = resource.get("id") or resource.get("runId") or run_id
        if not dataset_id and event_data:
            dataset_id = event_data.get("datasetId")
        if not dataset_id and data_payload:
            dataset_id = data_payload.get("datasetId")
        if event_data and not run_id:
            run_id = event_data.get("id") or event_data.get("runId")
        if data_payload and not run_id:
            run_id = data_payload.get("id") or data_payload.get("runId")

        if rows is None and event_data:
            if isinstance(event_data.get("items"), list):
                rows = event_data.get("items")
                row_source = "eventData.items"
            elif isinstance(event_data.get("item"), dict):
                rows = [event_data.get("item")]
                row_source = "eventData.item"
        if rows is None and data_payload:
            if isinstance(data_payload.get("items"), list):
                rows = data_payload.get("items")
                row_source = "data.items"
            elif isinstance(data_payload.get("item"), dict):
                rows = [data_payload.get("item")]
                row_source = "data.item"
            elif isinstance(data_payload.get("listings"), list):
                rows = data_payload.get("listings")
                row_source = "data.listings"

    dataset_id = dataset_id or query_params.get("datasetId") or query_params.get("dataset_id")
    if run_id:
        logger.info("apify-hook: run source=%s run_id=%s", _apify_run_source(run_id), run_id)
    if not dataset_id:
        if rows is not None:
            logger.info("apify-hook: processing %d rows included in webhook payload", len(rows))
        else:
            payload_keys = list(payload.keys()) if isinstance(payload, dict) else []
            logger.info(
                "apify-hook: ping received without datasetId or listings. Keys=%s",
                payload_keys,
            )
            return {"status": "ignored", "reason": "missing datasetId"}

    if payload_listings is not None:
        upstream_dataset_id = payload.get("upstreamDatasetId") if isinstance(payload, dict) else None
        if upstream_dataset_id is None:
            upstream_dataset_id = dataset_id
        total_scraped = payload.get("totalScraped") if isinstance(payload, dict) else None
        total_new = payload.get("totalNew") if isinstance(payload, dict) else None
        ordered_zpids = [
            str(row.get("zpid", "")).strip()
            for row in payload_listings
            if isinstance(row, dict)
        ]
        ordered_addresses = [
            _format_listing_address(row)
            for row in payload_listings
            if isinstance(row, dict)
        ]
        logger.info(
            "ORIGINAL_PAYLOAD_META upstreamDatasetId=%s totalScraped=%s totalNew=%s listingCount=%s",
            upstream_dataset_id,
            total_scraped,
            total_new,
            len(payload_listings),
        )
        logger.info("ORIGINAL_PAYLOAD_ZPIDS %s", ordered_zpids)
        logger.info("ORIGINAL_PAYLOAD_ADDRESSES %s", ordered_addresses)
        global _previous_original_upstream_dataset_id, _previous_original_ordered_zpids
        with _original_payload_signature_lock:
            prev_upstream_dataset_id = _previous_original_upstream_dataset_id
            prev_zpids = list(_previous_original_ordered_zpids)
            identical_to_previous = (
                upstream_dataset_id == prev_upstream_dataset_id and ordered_zpids == prev_zpids
            )
            _previous_original_upstream_dataset_id = upstream_dataset_id
            _previous_original_ordered_zpids = list(ordered_zpids)
        logger.info(
            "ORIGINAL_PAYLOAD_REPEAT_CHECK identical=%s previousUpstreamDatasetId=%s previousZpids=%s",
            identical_to_previous,
            prev_upstream_dataset_id,
            prev_zpids,
        )

        selection = await asyncio.to_thread(_select_payload_listings, payload)
        logger.info(
            "apify-hook: selection received=%s hard_skipped=%s already_seen=%s invalid=%s selected=%s",
            selection["received"],
            selection["hard_skipped"],
            selection["already_seen"],
            selection.get("invalid_rows", 0),
            selection["selected"],
        )
        if selection.get("selected_zpids"):
            logger.info("apify-hook: selected zpids=%s", selection["selected_zpids"])
        if selection.get("selected_addresses"):
            logger.info("apify-hook: selected addresses=%s", selection["selected_addresses"])
        row_source = "payload.listings"
        rows = await asyncio.to_thread(_enrich_rows_with_detail_task, selection["rows"], source=row_source)
        _start_extra_state_rows(payload)
        _start_apify_coverage_backstop(datetime.now(tz=SCHEDULER_TZ))

    if rows is not None:
        normalized_rows: List[Dict[str, Any]] = []
        for row in rows:
            if isinstance(row, dict):
                normalized_rows.append(_normalize_apify_row(row))
            else:
                normalized_rows.append(row)
        rows = normalized_rows
        detail_count = sum(1 for row in rows if _row_has_detail_marker(row))
        if detail_count == len(rows):
            logger.info("DETAIL_ENRICHED_PAYLOAD count=%d", detail_count)
        else:
            logger.warning(
                "DETAIL_ENRICHED_MISSING missing=%d total=%d",
                len(rows) - detail_count,
                len(rows),
            )

        if payload_listings is None:
            zpid_only_count = sum(1 for row in rows if not _row_has_expected_fields(row))
            if zpid_only_count == len(rows):
                logger.warning(
                    "apify-hook: zpid-only payload received (rows=%d); %s",
                    len(rows),
                    "fetching dataset instead" if dataset_id else "rejecting payload",
                )
                if dataset_id:
                    rows = None
                    row_source = "none"
                else:
                    return {"status": "rejected", "reason": "zpid-only payload"}
            elif zpid_only_count:
                logger.warning(
                    "apify-hook: dropping %d rows missing address/agent/description fields",
                    zpid_only_count,
                )
                rows = [row for row in rows if _row_has_expected_fields(row)]
                if not rows and dataset_id:
                    rows = None
                    row_source = "none"
                elif not rows:
                    return {"status": "rejected", "reason": "missing required fields"}
    if dataset_id and rows is not None and payload_listings is None:
        try:
            fetched_rows = await asyncio.to_thread(fetch_rows, dataset_id)
        except Exception:
            logger.exception("Failed to fetch dataset items for datasetId=%s", dataset_id)
            fetched_rows = []
        if fetched_rows:
            if rows:
                rows = _merge_rows_by_zpid(rows, fetched_rows)
                row_source = f"{row_source}+dataset_fetch"
            else:
                rows = fetched_rows
                row_source = "dataset_fetch"
            logger.info(
                "apify-hook: fetched %d rows from dataset %s (merged with payload)",
                len(fetched_rows),
                dataset_id,
            )
    if rows is None:
        fetch_attempts = max(APIFY_FETCH_ATTEMPTS, 1)
        rows = []
        row_source = "dataset_fetch"
        deadline = datetime.utcnow() + timedelta(seconds=APIFY_FETCH_MAX_WAIT_SECONDS)
        attempt = 0
        last_status: Optional[str] = None
        while attempt < fetch_attempts and datetime.utcnow() <= deadline:
            attempt += 1
            try:
                rows = await asyncio.to_thread(fetch_rows, dataset_id)
            except Exception:
                logger.exception("Failed to fetch dataset items for datasetId=%s", dataset_id)
                return {"status": "error", "reason": "fetch_rows_failed"}
            if rows:
                break
            if run_id:
                last_status = await asyncio.to_thread(_get_apify_run_status, run_id)
                if last_status in {"SUCCEEDED", "FAILED", "ABORTED", "TIMED-OUT"}:
                    logger.info(
                        "apify-hook: run %s finished with status %s; dataset still empty",
                        run_id,
                        last_status,
                    )
                    break
            logger.debug(
                "apify-hook: dataset %s returned 0 rows on attempt %d/%d",
                dataset_id,
                attempt,
                fetch_attempts,
            )
            if attempt < fetch_attempts:
                await asyncio.sleep(APIFY_FETCH_BACKOFF_SECONDS * attempt)
        if rows:
            logger.info("apify-hook: fetched %d rows from dataset %s", len(rows), dataset_id)
        else:
            logger.info("apify-hook: dataset %s empty after retries", dataset_id)

    if payload_listings is None:
        logger.debug("state-search: skipped extra fetch for non-primary webhook event source=%s", row_source)

    if rows:
        if row_source == "none":
            row_source = "payload"
        logger.info("apify-hook: row source=%s count=%d", row_source, len(rows))

    if not rows:
        logger.info("apify-hook: 0 listings received; no Apify retries scheduled")
        return {"status": "no rows"}

    # The synchronous pipeline persists each selected row before returning. Run
    # it off the event loop so Sheets and outreach cannot block health checks.
    try:
        return await asyncio.to_thread(
            _process_incoming_rows, rows,
            source=row_source,
            skip_seen_dedupe=payload_listings is not None,
            skip_seen_append=False,
            skip_enqueue=False,
            require_listing_text_before_seen=payload_listings is not None,
        )
    except QueuePersistenceError as exc:
        logger.exception("apify-hook: pending queue persistence failed")
        raise HTTPException(status_code=503, detail="pending queue unavailable; retry webhook") from exc


# ──────────────────────────────────────────────────────────────────────
# NEW: Inbound-SMS webhook – records replies to Google Sheets
# ──────────────────────────────────────────────────────────────────────
@app.post("/sms-reply")
async def sms_reply(request: Request):
    """
    SMSMobileAPI (Android Gateway) will POST JSON like:
        {
          "number":  "+15558675309",
          "message": "Sure, let's talk!",
          "guid":    "...",
          "time_received": "2025-06-26 01:23:45"
        }

    If SMSM_WEBHOOK_TOKEN is configured, the webhook URL must include
    ?token=<WEBHOOK_TOKEN>.  If the env var is unset, the endpoint accepts
    requests without a token (useful for local dev / legacy deploys).
    """
    token = request.query_params.get("token")
    if WEBHOOK_TOKEN:
        if token != WEBHOOK_TOKEN:
            raise HTTPException(status_code=403, detail="bad token")
    elif token:
        logger.info("Ignoring unused token query param while token auth disabled")

    data = await request.json()
    phone_raw = data.get("number") or data.get("phone") or ""
    msg       = sanitize_external_links_for_sheet(data.get("message", ""))
    ts        = data.get("time_received") or datetime.utcnow().isoformat(timespec="seconds")

    phone = fmt_phone(phone_raw)
    if not phone:
        logger.warning("Ignored inbound with unusable phone: %s", phone_raw)
        return {"status": "ignored"}

    try:
        REPLIES_WS.append_row([phone, ts, msg])
        logger.info("Recorded reply from %s", phone)
    except Exception as exc:
        logger.exception("Sheet append error: %s", exc)
        raise HTTPException(status_code=500, detail="sheet error")

    return {"status": "ok"}


@app.get("/healthz")
def healthz():
    from pilot_verifier_queue import status_snapshot

    queue = status_snapshot()
    return {
        "status": "ok",
        "service_role": SERVICE_ROLE,
        "service_revision": SERVICE_REVISION,
        "initial_sms_queue_worker_enabled": INITIAL_SMS_QUEUE_WORKER_ENABLED,
        "apify_scheduler_enabled": not DISABLE_APIFY_SCHEDULER,
        "pilot_verifier_queue": {
            "enabled": PILOT_VERIFIER_QUEUE_ENABLED,
            "worker_alive": bool(
                _pilot_verifier_queue_thread and _pilot_verifier_queue_thread.is_alive()
            ),
            "last_poll_at": queue.get("last_poll_at", ""),
            "last_success_at": queue.get("last_success_at", ""),
            "last_stats": queue.get("last_stats", {}),
            "healthy": not bool(queue.get("last_error")),
        },
    }
