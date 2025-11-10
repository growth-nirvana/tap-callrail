"""REST client handling, including CallRailStream base class."""

from __future__ import annotations

import decimal
import logging
import re
import sys
import typing as t
from datetime import datetime
from importlib import resources
from urllib.parse import parse_qs, urlparse

import requests
from singer_sdk.authenticators import APIKeyAuthenticator
from singer_sdk.helpers.jsonpath import extract_jsonpath
from singer_sdk.pagination import BaseAPIPaginator  # noqa: TC002
from singer_sdk.streams import RESTStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    import requests
    from singer_sdk.helpers.types import Context


# TODO: Delete this is if not using json files for schema definition
SCHEMAS_DIR = resources.files(__package__) / "schemas"


class CallRailOffsetPaginator(BaseAPIPaginator[int]):
    """Offset paginator using CallRail metadata."""

    def __init__(
        self,
        payload_getter: t.Callable[[requests.Response], dict],
        logger: logging.Logger | None = None,
    ) -> None:
        super().__init__(start_value=1)
        self._payload_getter = payload_getter
        self._logger = logger

    def _coerce_int(self, value: t.Any) -> int | None:
        if isinstance(value, decimal.Decimal):
            return int(value)
        if isinstance(value, (int, float)):
            return int(value)
        if isinstance(value, str):
            stripped = value.strip()
            if stripped.lstrip("-").isdigit():
                return int(stripped)
        return None

    def _coerce_bool(self, value: t.Any) -> bool | None:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float, decimal.Decimal)):
            return bool(value)
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in {"true", "t", "1"}:
                return True
            if lowered in {"false", "f", "0"}:
                return False
        return None

    def _extract_metadata(
        self,
        response: requests.Response,
    ) -> tuple[int | None, int | None, int | None, int | None, bool | None]:
        payload = self._payload_getter(response)
        if not isinstance(payload, dict):
            return None, None, None, None, None

        page = self._coerce_int(payload.get("page"))
        total_pages = self._coerce_int(payload.get("total_pages"))
        per_page = self._coerce_int(payload.get("per_page"))
        total_records = self._coerce_int(payload.get("total_records"))
        has_next = self._coerce_bool(payload.get("has_next_page"))

        return page, total_pages, per_page, total_records, has_next

    @override
    def has_more(self, response: requests.Response) -> bool:
        page, total_pages, per_page, total_records, has_next = self._extract_metadata(
            response,
        )

        if has_next is not None:
            return has_next

        if total_pages is not None and page is not None:
            return page < total_pages

        if per_page and total_records is not None:
            expected_total = self._coerce_int(self.current_value) or 0
            return expected_total * per_page < total_records

        next_page = self._payload_getter(response).get("next_page")
        return bool(next_page)

    @override
    def get_next(self, response: requests.Response) -> int | None:
        page, total_pages, _per_page, _total_records, has_next = self._extract_metadata(
            response,
        )

        if has_next is False:
            return None

        if page is not None:
            return page + 1

        if total_pages is not None and self.current_value < total_pages:
            return self.current_value + 1

        next_page = self._payload_getter(response).get("next_page")
        if isinstance(next_page, (int, float, decimal.Decimal)):
            return int(next_page)
        if isinstance(next_page, str):
            parsed = urlparse(next_page)
            query_params = parse_qs(parsed.query)
            if "page" in query_params:
                coerced = self._coerce_int(query_params["page"][0])
                if coerced is not None:
                    return coerced
        return None


class CallRailStream(RESTStream):
    """CallRail stream class."""

    # Update this value if necessary or override `parse_response`.
    records_jsonpath = "$[*]"

    # Update this value if necessary or override `get_new_paginator`.
    next_page_token_jsonpath = "$.next_page"  # noqa: S105

    @override
    @property
    def url_base(self) -> str:
        """Return the API URL root, configurable via tap settings."""
        return "https://api.callrail.com/v3"

    @override
    @property
    def authenticator(self) -> APIKeyAuthenticator:
        """Return a new authenticator object.

        Returns:
            An authenticator instance.
        """
        return APIKeyAuthenticator(
            key="AUTHORIZATION",
            value=f'Token token="{self.config.get("api_key", "")}"',
            location="header",
        )

    @property
    @override
    def http_headers(self) -> dict:
        """Return the http headers needed.

        Returns:
            A dictionary of HTTP headers.
        """
        headers = {}
        headers["REQUEST-FROM"] = "meltano_tap_callrail"
        return headers

    @override
    def get_new_paginator(self) -> BaseAPIPaginator | None:
        """Create a paginator that understands CallRail's offset metadata."""
        return CallRailOffsetPaginator(
            payload_getter=self._get_response_payload,
            logger=self.logger,
        )

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any | None,
    ) -> dict[str, t.Any]:
        """Return a dictionary of values to be used in URL parameterization.

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary of URL query parameters.
        """
        params: dict = {}
        if next_page_token:
            params["page"] = next_page_token
        if self.replication_key:
            params["sort"] = self.replication_key
            params["order"] = "asc"
        return params

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: t.Any | None,
    ) -> dict | None:
        """Prepare the data payload for the REST API request.

        By default, no payload will be sent (return None).

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary with the JSON body for a POST requests.
        """
        # TODO: Delete this method if no payload is required. (Most REST APIs.)
        return None

    def _get_response_payload(self, response: requests.Response) -> dict:
        """Decode and cache the response payload with decimal precision."""
        cached = getattr(response, "_callrail_payload", None)
        if cached is None:
            cached = response.json(parse_float=decimal.Decimal)
            setattr(response, "_callrail_payload", cached)
        return cached

    @override
    def parse_response(self, response: requests.Response) -> t.Iterable[dict]:
        """Parse the response and return an iterator of result records.

        Args:
            response: The HTTP ``requests.Response`` object.

        Yields:
            Each record from the source.
        """
        payload = self._get_response_payload(response)
        records = list(
            extract_jsonpath(
                self.records_jsonpath,
                input=payload,
            ),
        )

        record_count = len(records)
        request_url = response.request.url if response.request else ""
        page_value: str | None = None
        account_id: str | None = None

        if request_url:
            parsed_url = urlparse(request_url)
            page_value = parse_qs(parsed_url.query).get("page", [None])[0]
            account_match = re.search(r"/a/(\d+)/", parsed_url.path)
            if account_match:
                account_id = account_match.group(1)

        start_times: list[datetime] = []
        for record in records:
            if isinstance(record, dict):
                start_time = record.get("start_time")
                if isinstance(start_time, str):
                    try:
                        start_times.append(
                            datetime.fromisoformat(start_time.replace("Z", "+00:00")),
                        )
                    except ValueError:
                        continue

        min_start = min(start_times).isoformat() if start_times else None
        max_start = max(start_times).isoformat() if start_times else None

        page = payload.get("page")
        per_page = payload.get("per_page")
        total_pages = payload.get("total_pages")
        total_records = payload.get("total_records")
        has_next_page = payload.get("has_next_page")

        self.logger.info(
            "Received %s records for stream=%s account_id=%s page=%s "
            "start_time_range=%s..%s status=%s per_page=%s total_pages=%s total_records=%s has_next_page=%s",
            record_count,
            self.name,
            account_id,
            page_value or page,
            min_start,
            max_start,
            response.status_code,
            per_page,
            total_pages,
            total_records,
            has_next_page,
        )

        for record in records:
            yield record

    @override
    def post_process(
        self,
        row: dict,
        context: Context | None = None,
    ) -> dict | None:
        """As needed, append or transform raw data to match expected structure.

        Note: As of SDK v0.47.0, this method is automatically executed for all stream types.
        You should not need to call this method directly in custom `get_records` implementations.

        Args:
            row: An individual record from the stream.
            context: The stream context.

        Returns:
            The updated record dictionary, or ``None`` to skip the record.
        """
        # TODO: Delete this method if not needed.
        return row

