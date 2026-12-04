"""The tap against a mocked CallRail API: what it asks for and what it sends."""

from __future__ import annotations

import io
import json
import logging
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlparse

import pytest
import requests_mock

from tap_callrail.client import RETENTION_DAYS, coerce_money, local_day, request_failure
from tap_callrail.tap import TapCallRail

API = "https://api.callrail.com/v3"
KEY = "sekret-key-123"


def _run(config: dict, state: dict | None = None) -> list[dict]:
    tap = TapCallRail(config=config, state=state or {})
    out = io.StringIO()
    with redirect_stdout(out):
        tap.sync_all()
    return [json.loads(line) for line in out.getvalue().splitlines() if line.strip()]


def _records(messages: list[dict], stream: str) -> list[dict]:
    return [m["record"] for m in messages if m["type"] == "RECORD" and m["stream"] == stream]


def _mock_api(m: requests_mock.Mocker) -> None:
    m.get(
        f"{API}/a.json",
        json={
            "page": 1,
            "per_page": 250,
            "total_pages": 1,
            "total_records": 2,
            "accounts": [
                {"id": "ACC1", "name": "One", "numeric_id": 111, "hipaa_account": False},
                {"id": "ACC2", "name": "Two", "numeric_id": 222, "hipaa_account": False},
            ],
        },
    )
    for aid in (111, 222):
        m.get(f"{API}/a/{aid}/companies.json", json={"page": 1, "total_pages": 1, "companies": [{"id": f"COM{aid}", "name": "Co", "status": "active"}]})
        m.get(
            f"{API}/a/{aid}/trackers.json",
            json={"page": 1, "total_pages": 1, "trackers": [{"id": f"TRK{aid}", "tracking_numbers": ["+15550000000"], "company": {"id": "COM", "name": "Co"}}]},
        )
    next_url = f"{API}/a/111/calls.json?per_page=250&relative_pagination=true&offset=1&start_date=x"
    m.get(
        f"{API}/a/111/calls.json",
        [
            {"json": {"has_next_page": True, "next_page": next_url, "calls": [{"id": "CAL1", "start_time": "2026-11-20T10:00:00-05:00", "value": "$12.50", "tags": [{"name": "Lead"}]}]}},
            {"json": {"has_next_page": False, "next_page": None, "calls": [{"id": "CAL2", "start_time": "2026-11-21T10:00:00-05:00", "value": None, "tags": ["Bare"], "call_summary": ["a", "b"]}]}},
        ],
    )
    m.get(f"{API}/a/222/calls.json", json={"has_next_page": False, "calls": []})
    m.get(
        f"{API}/a/111/form_submissions.json",
        [
            {"json": {"page": 1, "total_pages": 2, "form_submissions": [{"id": "FRM1", "submitted_at": "2026-11-20T10:00:00Z", "value": 3, "form_data": {"a": "b"}}]}},
            {"json": {"page": 2, "total_pages": 2, "form_submissions": [{"id": "FRM2", "submitted_at": "2026-11-22T10:00:00Z"}]}},
        ],
    )
    m.get(f"{API}/a/222/form_submissions.json", json={"page": 1, "total_pages": 1, "form_submissions": []})


def test_sync_reads_every_stream_per_account():
    with requests_mock.Mocker() as m:
        _mock_api(m)
        messages = _run({"api_key": KEY, "start_date": "2026-11-01T00:00:00Z", "account_ids": ["111"]})
        history = m.request_history

    accounts = _records(messages, "accounts")
    assert [a["id"] for a in accounts] == ["ACC1"]  # account_ids keeps only 111
    assert accounts[0]["account_id"] == "111"
    assert [c["account_id"] for c in _records(messages, "companies")] == ["111"]
    assert _records(messages, "trackers")[0]["tracking_numbers"] == ["+15550000000"]

    calls = _records(messages, "calls")
    assert [c["id"] for c in calls] == ["CAL1", "CAL2"]
    assert calls[0]["account_id"] == "111" and calls[0]["value"] == 12.5
    assert calls[1]["tags"] == [{"name": "Bare"}]
    assert json.loads(calls[1]["call_summary"]) == ["a", "b"]
    forms = _records(messages, "form_submissions")
    assert [f["id"] for f in forms] == ["FRM1", "FRM2"] and forms[0]["value"] == 3.0
    # Each row's day as CallRail counts it: the company's wall date, not the UTC one.
    assert [c["date"] for c in calls] == ["2026-11-20", "2026-11-21"]
    assert forms[0]["date"] == "2026-11-20"

    # Nothing for account 222; the key goes in the header, never the URL.
    assert not any("/a/222/" in r.url for r in history)
    assert all(r.headers["Authorization"] == f'Token token="{KEY}"' and KEY not in r.url for r in history)
    call_requests = [r for r in history if "/calls.json" in r.url]
    first, second = (parse_qs(urlparse(r.url).query) for r in call_requests)
    assert first["relative_pagination"] == ["true"] and first["start_date"][0].startswith("2026-10-31T00:00:00")
    assert "fields" in first and second["offset"] == ["1"]  # the next_page URL as given
    form_pages = [parse_qs(urlparse(r.url).query).get("page") for r in history if "/form_submissions.json" in r.url]
    assert form_pages == [["1"], ["2"]]

    states = [m["value"] for m in messages if m["type"] == "STATE"]
    partitions = states[-1]["bookmarks"]["calls"]["partitions"]
    assert partitions[0]["context"] == {"account_id": 111}
    assert partitions[0]["replication_key_value"].startswith("2026-11-21")


def test_window_is_bookmark_less_lookback_and_within_retention():
    tap = TapCallRail(config={"api_key": KEY, "start_date": "2020-01-01T00:00:00Z", "lookback_days": 10})
    calls = tap.streams["calls"]
    start, end = calls.window(None)
    assert end is None
    assert start >= datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS, minutes=1)

    state = {
        "bookmarks": {
            "calls": {"partitions": [{"context": {"account_id": 111}, "replication_key": "start_time", "replication_key_value": "2026-11-20T00:00:00+00:00"}]}
        }
    }
    tap = TapCallRail(config={"api_key": KEY, "start_date": "2026-01-01T00:00:00Z", "lookback_days": 10, "end_date": "2026-11-25"}, state=state)
    start, end = tap.streams["calls"].window({"account_id": 111})
    assert start == datetime(2026, 11, 10, tzinfo=timezone.utc)
    assert end == datetime(2026, 11, 25, tzinfo=timezone.utc)


def test_every_delivered_day_is_whole_in_the_companys_time_zone():
    """The loader replaces each account's rows from the first `date` to the last, so a pass must
    deliver whole days: it asks from a day early to two days late and keeps only its own days."""
    with requests_mock.Mocker() as m:
        _mock_api(m)
        m.get(
            f"{API}/a/111/calls.json",
            json={
                "has_next_page": False,
                "calls": [
                    {"id": "EARLY", "start_time": "2026-11-19T21:00:00-05:00"},  # Nov 20 in UTC, Nov 19 there
                    {"id": "FIRST", "start_time": "2026-11-20T00:30:00-05:00"},  # before the 07:20 UTC start
                    {"id": "LAST", "start_time": "2026-11-21T22:00:00-05:00"},  # Nov 22 in UTC
                    {"id": "LATE", "start_time": "2026-11-22T09:00:00-05:00"},
                ],
            },
        )
        config = {"api_key": KEY, "start_date": "2026-11-20T07:20:00Z", "end_date": "2026-11-21", "account_ids": ["111"]}
        messages = _run(config)
        call_requests = [parse_qs(urlparse(r.url).query) for r in m.request_history if "/calls.json" in r.url]

    assert [c["id"] for c in _records(messages, "calls")] == ["FIRST", "LAST"]
    assert call_requests[0]["start_date"][0].startswith("2026-11-19T00:00:00")
    assert call_requests[0]["end_date"][0].startswith("2026-11-23T00:00:00")


def test_refused_key_logs_one_request_failed_line_without_the_key(caplog):
    with requests_mock.Mocker() as m:
        m.get(f"{API}/a.json", status_code=401, json={"error": "HTTP Token: Access denied"})
        caplog.set_level(logging.ERROR)
        with pytest.raises(Exception):  # noqa: B017, PT011 - the SDK's FatalAPIError
            _run({"api_key": KEY})
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("REQUEST FAILED")]
    assert len(lines) == 1
    detail = json.loads(lines[0].removeprefix("REQUEST FAILED "))
    assert detail == {"tap": "tap-callrail", "stream": "accounts", "status": 401}
    assert KEY not in lines[0]


def test_request_failure_keeps_short_codes_only():
    class Response:
        status_code = 429

        def __init__(self, body):
            self.body = body

        def json(self):
            return self.body

    assert request_failure(Response({"error": "rate_limited"}), stream="calls", account_id="1", window=("a", None)) == {
        "tap": "tap-callrail",
        "stream": "calls",
        "status": 429,
        "account_id": "1",
        "start_date": "a",
        "error": "rate_limited",
    }
    assert "error" not in request_failure(Response({"error": "a long message that could repeat what was sent to it"}), stream="calls")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2025-10-05T20:24:02.501-04:00", "2025-10-05"),  # Oct 6 in UTC
        ("2026-11-30T19:03:46.186-06:00", "2026-11-30"),
        ("2026-11-20T10:00:00Z", "2026-11-20"),
        (None, None),
        ("soon", None),
    ],
)
def test_local_day_is_the_wall_date_callrail_sends(value, expected):
    assert local_day(value) == expected


@pytest.mark.parametrize(("value", "expected"), [("$1,200.50", 1200.5), (7, 7.0), ("", None), (None, None), ("n/a", None), (True, None)])
def test_coerce_money(value, expected):
    assert coerce_money(value) == expected
