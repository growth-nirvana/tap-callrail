"""CallRail tap class."""

from __future__ import annotations

import sys

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_callrail import streams

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override


class TapCallRail(Tap):
    """CallRail tap class."""

    name = "tap-callrail"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "api_key",
            th.StringType(nullable=False),
            required=True,
            secret=True,
            title="API Key",
            description="A CallRail API key (a user's key: it reaches every account that user can see)",
        ),
        th.Property(
            "start_date",
            th.DateTimeType(nullable=True),
            description="The earliest call or form submission to sync (CallRail keeps 25 months)",
        ),
        th.Property(
            "end_date",
            th.DateTimeType(nullable=True),
            description="The latest call or form submission to sync (default: now)",
        ),
        th.Property(
            "lookback_days",
            th.IntegerType(nullable=True),
            description="Days before the bookmark pulled again on every run (tags, lead status and values change after a call). Default 30.",
        ),
        th.Property(
            "account_ids",
            th.ArrayType(th.StringType),
            description="Only these accounts (numeric ids or ACC ids). Default: every account the key reaches.",
        ),
        th.Property(
            "user_agent",
            th.StringType(nullable=True),
            description="User-Agent header sent with each request",
        ),
    ).to_dict()

    @override
    def discover_streams(self) -> list[streams.CallRailStream]:
        return [
            streams.AccountsStream(self),
            streams.CompaniesStream(self),
            streams.TrackersStream(self),
            streams.CallsStream(self),
            streams.FormSubmissionsStream(self),
        ]


if __name__ == "__main__":
    TapCallRail.cli()
