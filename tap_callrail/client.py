"""REST client handling, including CallRailStream base class."""

from __future__ import annotations

import decimal
import json
import re
import sys
import typing as t
from datetime import date, datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlparse

from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.helpers.jsonpath import extract_jsonpath
from singer_sdk.pagination import BaseAPIPaginator
from singer_sdk.streams import RESTStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    import requests
    from singer_sdk.helpers.types import Context


TAP_NAME = "tap-callrail"
API_BASE = "https://api.callrail.com/v3"
PER_PAGE = 250
DEFAULT_LOOKBACK_DAYS = 30
# CallRail keeps calls and form submissions for 25 months; asking for older ones is an error.
RETENTION_DAYS = 25 * 30
# What a REQUEST FAILED line may carry from the API's error body: a short code-like word, never
# the message (which can repeat what was sent).
_ERROR_CODE = re.compile(r"^[A-Za-z_][A-Za-z0-9_ ]{0,79}$")


def parse_datetime(value: t.Any) -> datetime | None:
    """A config or API date(-time) as an aware datetime (UTC when it has no zone)."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def request_failure(
    response: requests.Response,
    *,
    stream: str,
    account_id: str | None = None,
    window: tuple[t.Any, t.Any] | None = None,
) -> dict[str, t.Any]:
    """The fields of one REQUEST FAILED line: which request failed and what the API returned.

    Only fixed shapes: the tap, stream, account id, HTTP status, the window and a short error
    code. Never the key, the URL's query or the error message.
    """
    out: dict[str, t.Any] = {"tap": TAP_NAME, "stream": stream, "status": response.status_code}
    if account_id:
        out["account_id"] = str(account_id)
    if window and window[0]:
        out["start_date"] = str(window[0])
        if window[1]:
            out["end_date"] = str(window[1])
    try:
        body = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    if isinstance(error, str) and _ERROR_CODE.match(error) and len(error.split()) <= 4:
        out["error"] = error
    return out


class CallRailOffsetPaginator(BaseAPIPaginator[int]):
    """Offset pagination (page, total_pages) as CallRail's list endpoints return it."""

    def __init__(self, payload_getter: t.Callable[[requests.Response], dict]) -> None:
        super().__init__(start_value=1)
        self._payload_getter = payload_getter

    @staticmethod
    def _int(value: t.Any) -> int | None:
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float, decimal.Decimal)):
            return int(value)
        if isinstance(value, str) and value.strip().isdigit():
            return int(value.strip())
        return None

    @override
    def get_next(self, response: requests.Response) -> int | None:
        payload = self._payload_getter(response)
        if not isinstance(payload, dict):
            return None
        page = self._int(payload.get("page")) or self.current_value
        total_pages = self._int(payload.get("total_pages"))
        if total_pages is None or page >= total_pages:
            return None
        return page + 1


class CallRailRelativePaginator(BaseAPIPaginator[t.Optional[str]]):
    """Relative pagination (calls): follow next_page while has_next_page."""

    def __init__(self, payload_getter: t.Callable[[requests.Response], dict]) -> None:
        super().__init__(start_value=None)
        self._payload_getter = payload_getter

    @override
    def get_next(self, response: requests.Response) -> str | None:
        payload = self._payload_getter(response)
        if not isinstance(payload, dict) or not payload.get("has_next_page"):
            return None
        next_page = payload.get("next_page")
        return next_page if isinstance(next_page, str) and next_page else None


class CallRailStream(RESTStream):
    """CallRail stream class."""

    url_base = API_BASE
    records_jsonpath = "$[*]"
    # 429s: CallRail limits each account to 1,000 requests an hour; wait them out for a while.
    backoff_max_tries = 8

    @override
    def backoff_wait_generator(self) -> t.Generator[float, None, None]:
        def waits() -> t.Generator[float, None, None]:
            wait = 5.0
            while True:
                yield min(wait, 300.0)
                wait *= 2

        return waits()

    @override
    @property
    def http_headers(self) -> dict:
        headers = {
            "Authorization": f'Token token="{self.config.get("api_key", "")}"',
            "Request-From": TAP_NAME,
        }
        user_agent = self.config.get("user_agent")
        if user_agent:
            headers["User-Agent"] = str(user_agent)
        return headers

    @override
    def get_new_paginator(self) -> BaseAPIPaginator | None:
        return CallRailOffsetPaginator(payload_getter=self._payload)

    @override
    def get_url_params(self, context: Context | None, next_page_token: t.Any | None) -> dict[str, t.Any]:
        params: dict[str, t.Any] = {"per_page": PER_PAGE}
        if next_page_token:
            params["page"] = next_page_token
        return params

    @staticmethod
    def _payload(response: requests.Response) -> dict:
        """The response's JSON, decoded once (numbers kept exact)."""
        cached = getattr(response, "_callrail_payload", None)
        if cached is None:
            cached = response.json(parse_float=decimal.Decimal)
            response._callrail_payload = cached  # type: ignore[attr-defined]  # noqa: SLF001
        return cached

    @override
    def parse_response(self, response: requests.Response) -> t.Iterable[dict]:
        yield from extract_jsonpath(self.records_jsonpath, input=self._payload(response))

    @override
    def validate_response(self, response: requests.Response) -> None:
        """Raise for a failed response, after logging one REQUEST FAILED line about it."""
        try:
            super().validate_response(response)
        except (FatalAPIError, RetriableAPIError):
            context = getattr(self, "_current_context", None) or {}
            detail = request_failure(
                response,
                stream=self.name,
                account_id=context.get("account_id") if isinstance(context, dict) else None,
                window=getattr(self, "_window", None),
            )
            # One line, no traceback: the runner reads the last REQUEST FAILED line.
            self.logger.error("REQUEST FAILED %s", json.dumps(detail, sort_keys=True))  # noqa: TRY400
            raise

    @override
    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        self._current_context = context
        yield from super().get_records(context)

    @override
    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        """Every child row carries the account it came from (CallRail's numeric id, as text)."""
        if context and context.get("account_id") is not None:
            row["account_id"] = str(context["account_id"])
        return row


class CallRailIncrementalStream(CallRailStream):
    """A child stream of dated records (calls, form submissions), pulled from the bookmark less
    lookback_days (later edits: tags, lead status, value, notes) to end_date."""

    replication_key: str = ""

    def window(self, context: Context | None) -> tuple[datetime, datetime | None]:
        """The (start, end) asked for: config start_date, or the bookmark less the lookback,
        never older than CallRail keeps; end_date when set."""
        now = datetime.now(timezone.utc)
        start = parse_datetime(self.config.get("start_date")) or (now - timedelta(days=DEFAULT_LOOKBACK_DAYS))
        # During a sync the SDK has the partition's starting value; otherwise the saved bookmark.
        bookmark = self.get_starting_replication_key_value(context) or self.get_context_state(context).get(
            "replication_key_value"
        )
        bookmarked = parse_datetime(bookmark) if bookmark else None
        lookback = self.config.get("lookback_days")
        lookback = DEFAULT_LOOKBACK_DAYS if lookback is None else int(lookback)
        if bookmarked is not None:
            start = max(start, bookmarked - timedelta(days=lookback))
        start = max(start, now - timedelta(days=RETENTION_DAYS))
        end = parse_datetime(self.config.get("end_date"))
        return start.replace(microsecond=0), end

    def days(self, context: Context | None) -> tuple[str, str | None]:
        """The whole days (wall dates, as `date` counts them) this pass delivers: the window's first
        day through end_date's day (inclusive), or through now. The loader replaces each account's
        rows from the first `date` it gets to the last, so the first and last day must be whole."""
        start, end = self.window(context)
        return start.date().isoformat(), end.date().isoformat() if end else None

    def window_params(self, context: Context | None, *, first_page: bool = True) -> dict[str, t.Any]:
        """start_date/end_date for the partition, worked out on its first page and kept for the
        rest, so every page of one account asks for the same window.

        CallRail reads a start/end moment, while a company's day starts at its own midnight
        (UTC-12 to UTC+14). So the request starts a day before the first day and ends two days
        after the last, and in_days() drops what falls outside: every delivered day is whole."""
        if first_page or getattr(self, "_window", None) is None:
            first_day, last_day = self.days(context)
            self._days = (first_day, last_day)
            request_start = utc_midnight(date.fromisoformat(first_day) - timedelta(days=1))
            request_end = utc_midnight(date.fromisoformat(last_day) + timedelta(days=2)) if last_day else None
            self._window = (request_start.isoformat(), request_end.isoformat() if request_end else None)
        start_iso, end_iso = self._window
        params = {"start_date": start_iso}
        if end_iso is not None:
            params["end_date"] = end_iso
        return params

    def in_days(self, row: dict) -> bool:
        """The row's `date` is one of the days this pass delivers (see window_params)."""
        first_day, last_day = getattr(self, "_days", (None, None))
        day = row.get("date")
        if not day or first_day is None:
            return True
        return day >= first_day and (last_day is None or day <= last_day)


def utc_midnight(day: date) -> datetime:
    """The day's first moment in UTC."""
    return datetime.combine(day, datetime.min.time(), timezone.utc)


def local_day(value: t.Any) -> str | None:
    """The day of a CallRail time as CallRail sends it: the wall date in the company's time zone
    (start_time 2025-10-05T20:24:02-04:00 is Oct 5, not Oct 6 as in UTC). CallRail's own reports
    and its start_date/end_date filters count days this way. None when it is not a date-time."""
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10]).isoformat()
    except ValueError:
        return None


def coerce_money(value: t.Any) -> float | None:
    """A call's or form's value as a number: CallRail documents an integer, takes "$1.00"."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float, decimal.Decimal)):
        return float(value)
    if isinstance(value, str):
        cleaned = value.strip().replace("$", "").replace(",", "")
        try:
            return float(cleaned) if cleaned else None
        except ValueError:
            return None
    return None


def text_or_json(value: t.Any) -> str | None:
    """A field CallRail documents as text in one place and a list in another (call_summary)."""
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value, default=str, sort_keys=True)


def tag_objects(value: t.Any) -> list[dict] | None:
    """Tags as objects ({"name", ...}): calls send objects; a bare name becomes {"name": name}."""
    if not isinstance(value, list):
        return None if value is None else [{"name": str(value)}]
    return [tag if isinstance(tag, dict) else {"name": str(tag)} for tag in value]


def params_from_url(url: str) -> dict[str, t.Any]:
    """A next_page URL's query, as request params (relative pagination keeps its own)."""
    return dict(parse_qsl(urlparse(url).query, keep_blank_values=True))
