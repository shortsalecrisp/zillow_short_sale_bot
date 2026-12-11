"""Bounded, optional Serper listing discovery for the scheduled Pilot."""

from collections import Counter
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
import ipaddress
import json
import re
import time
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


SEARCH_CAP = 24
# Inclusive January 1 cutoff: this is not the permanent provider migration.
SUPPLEMENT_END = date(2027, 1, 1)
WRAPPER_HOSTS = {"google.com", "www.google.com", "consent.google.com"}
WRAPPER_PATHS = {"/url", "/goto", "/sorry/index"}
ACCOUNT_ERRORS = {401, 402, 403, 429}


class SerperDiscoveryError(RuntimeError):
    def __init__(self, reason, *, code=None, retry_after=0):
        super().__init__(reason)
        self.code = code
        self.retry_after = retry_after


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def post(path, body, key, timeout):
    req = Request(
        "https://google.serper.dev" + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "X-API-KEY": key},
    )
    try:
        with build_opener(NoRedirects()).open(req, timeout=timeout) as response:
            payload = json.loads(response.read(1024 * 1024))
    except HTTPError as exc:
        code = exc.code
        hint = exc.headers.get("Retry-After", "") if exc.headers else ""
        exc.close()
        retry_after = 0
        if hint:
            try:
                retry_after = max(0, int(hint) if hint.isascii() and hint.isdecimal() else
                                  (parsedate_to_datetime(hint) - datetime.now(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                pass
        raise SerperDiscoveryError(f"HTTP {code}", code=code, retry_after=retry_after) from None
    except (OSError, HTTPException):
        raise SerperDiscoveryError("transport failure") from None
    except ValueError:
        raise SerperDiscoveryError("invalid JSON response") from None
    if not isinstance(payload, dict) or payload.get("error"):
        raise SerperDiscoveryError("invalid response structure")
    return payload


def organic(payload):
    rows = payload.get("organic", [])
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise SerperDiscoveryError("invalid organic results")
    return rows


def parsed_url(link):
    if not isinstance(link, str):
        return None
    try:
        parsed = urlsplit(link)
        if (parsed.scheme in {"http", "https"} and parsed.hostname
                and parsed.username is None and parsed.password is None
                and parsed.port in {None, 443 if parsed.scheme == "https" else 80}):
            return parsed
    except ValueError:
        pass
    return None


def is_wrapper(parsed):
    return parsed and parsed.hostname in WRAPPER_HOSTS and parsed.path in WRAPPER_PATHS


def public_listing_url(parsed):
    if not parsed:
        return False
    host = parsed.hostname.rstrip(".")
    if ("." not in host or host == "google.com" or host.endswith(".google.com")
            or host.endswith((".localhost", ".local", ".internal", ".test"))):
        return False
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return True
    return False


def select_supplement_entries(entries, run_date):
    if run_date >= SUPPLEMENT_END:
        return []
    by_state = {}
    for entry in entries:
        if entry.source_query.source == "idx_broker_remarks" and entry.result_start in {1, 11}:
            by_state.setdefault(entry.state, {})[entry.result_start] = entry
    pairs = [by_state[state] for state in sorted(by_state) if set(by_state[state]) == {1, 11}]
    n = min(len(pairs), SEARCH_CAP // 2)
    if not n:
        return []
    # Spread each morning across the existing rotation. Keep both pages for each selected state.
    rotation = run_date.toordinal() % len(pairs)
    chosen = [pairs[(rotation + (2 * i + 1) * len(pairs) // (2 * n)) % len(pairs)] for i in range(n)]
    return [pages[start] for pages in chosen for start in (1, 11)]


class SerperSupplement:
    def __init__(self, key, *, seconds=480):
        self.key = key
        self.deadline = time.monotonic() + seconds
        self.halted = ""
        self.resolver_disabled = False
        self.resolver_cooldown = 0
        self.metrics = Counter()

    def remaining(self):
        return max(0, self.deadline - time.monotonic())

    def search(self, query, limit, *, date_restrict, start_index):
        if self.halted or self.remaining() < 2 or self.metrics["search_calls"] >= SEARCH_CAP:
            raise SerperDiscoveryError("supplement stopped")
        if start_index not in {1, 11}:
            raise SerperDiscoveryError("unsupported page")
        page = (start_index - 1) // 10 + 1
        params = {"q": query, "gl": "us", "hl": "en", "page": page}
        if date_restrict:
            match = re.fullmatch(r"([dwmy])([1-9]\d*)", date_restrict)
            if not match:
                raise SerperDiscoveryError("unsupported date filter")
            unit, n = match.groups()
            params["tbs"] = "qdr:" + unit + ("" if n == "1" else n)
        self.metrics["search_calls"] += 1
        started = time.monotonic()
        try:
            data = post("/search", params, self.key, min(15, self.remaining()))
        except SerperDiscoveryError as exc:
            if exc.code in ACCOUNT_ERRORS:
                self.halted = str(exc)
            raise
        finally:
            self.metrics["search_seconds"] += time.monotonic() - started
        echo = data.get("searchParameters")
        if (not isinstance(echo, dict) or echo.get("q") != query
                or (page == 2 and echo.get("page") != page)
                or ("tbs" in params and echo.get("tbs") != params["tbs"])):
            self.halted = "query, page or date filter not acknowledged"
            raise SerperDiscoveryError(self.halted)
        rows = organic(data)[:min(10, max(0, limit))]
        seen = set()
        results = []
        for row in self.resolve(rows):
            link = row.get("link")
            if public_listing_url(parsed_url(link)) and link not in seen:
                seen.add(link)
                results.append({
                    "url": link,
                    **{field: row[field] if isinstance(row.get(field), str) else ""
                       for field in ("title", "snippet")},
                })
        self.metrics["search_success"] += 1
        return results

    def resolve(self, rows):
        best = rows[:]
        pending = {}
        for i, row in enumerate(rows):
            parsed = parsed_url(row.get("link"))
            if not is_wrapper(parsed):
                continue
            self.metrics["redirect_wrappers"] += 1
            fields = parse_qs(parsed.query, keep_blank_values=True)
            targets = fields.get("q", []) + fields.get("url", [])
            if (parsed.path in {"/goto", "/url"} and len(targets) == 1
                    and public_listing_url(target := parsed_url(targets[0]))
                    and target.scheme == "https"):
                best[i] = {**row, "link": targets[0]}
                self.metrics["redirect_explicit_recovered"] += 1
            else:
                pending[i] = row
        if pending:
            self.resolve_pending(best, pending)
        self.metrics["unresolved_wrappers"] += len(pending)
        return best

    def resolve_pending(self, best, pending):
        if self.resolver_disabled or time.monotonic() < self.resolver_cooldown:
            return
        deadline = min(self.deadline, time.monotonic() + 35)
        for attempt in range(2):
            remaining = deadline - time.monotonic()
            if remaining < 2 or self.metrics["resolver_calls"] >= 2 * SEARCH_CAP:
                return
            self.metrics["resolver_calls"] += 1
            started = time.monotonic()
            try:
                response = post("/resolve", {"organic": list(pending.values())}, self.key, remaining)
                returned = organic(response)
                positions = [row.get("position") for row in pending.values()]
                actual = [row.get("position") for row in returned]
                if (all(type(p) is int for p in positions + actual)
                        and len(set(positions)) == len(positions)
                        and len(set(actual)) == len(actual) and set(actual) <= set(positions)):
                    keyed = dict(zip(actual, returned))
                    matches = [(i, keyed[p]) for i, p in zip(pending, positions) if p in keyed]
                elif len(positions) == len(actual) and all(p is None for p in positions + actual):
                    matches = list(zip(pending, returned))
                else:
                    raise SerperDiscoveryError("ambiguous resolver response")
            except SerperDiscoveryError as exc:
                self.metrics["resolver_errors"] += 1
                if exc.code in {401, 402, 403}:
                    self.resolver_disabled = True
                    if exc.code == 402:
                        self.halted = str(exc)
                elif exc.code == 429 or (exc.code and exc.code >= 500) or str(exc) == "transport failure":
                    self.resolver_cooldown = time.monotonic() + max(60, exc.retry_after)
                return
            finally:
                self.metrics["resolver_seconds"] += time.monotonic() - started
            for i, row in matches:
                if public_listing_url(parsed_url(row.get("link"))):
                    best[i] = {**pending.pop(i), "link": row["link"]}
                    self.metrics["redirect_api_recovered"] += 1
            retry = response.get("retryAfter")
            if (attempt or not pending or type(retry) not in {int, float} or not 0 < retry <= 10
                    or time.monotonic() + retry + 2 >= deadline):
                return
            time.sleep(retry)
