"""Stream type classes for tap-callrail."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from singer_sdk import typing as th  # JSON Schema typing helpers

from tap_callrail.client import CallRailStream


class CallsStream(CallRailStream):
    """CallRail calls stream."""

    name = "calls"
    path = "/a/{account_id}/calls.json"
    primary_keys = ("id",)
    replication_key = "start_time"
    # Calls response wraps records under "calls"
    records_jsonpath = "$.calls[*]"
    parent_stream_type = None  # set after AccountsStream definition
    
    def get_url(self, context: dict | None = None) -> str:
        """Get stream entity URL.

        Args:
            context: Stream partition or context dictionary.

        Returns:
            A URL, potentially targeted to a specific resource.
        """
        account_id = None if context is None else context.get("account_id")
        if not account_id:
            # Fallback to allow discovery to work even without context
            return self.url_base + "/a.json"
        return self.url_base + f"/a/{account_id}/calls.json"

    # Child contexts now come from AccountsStream

    def get_url_params(self, context, next_page_token):  # type: ignore[override]
        params = super().get_url_params(context, next_page_token)

        # Determine effective start_date with 7-day lookback when resuming from state
        starting_ts = self.get_starting_timestamp(context)
        effective_start: datetime | None = None
        if starting_ts is not None:
            effective_start = (starting_ts - timedelta(days=7)).replace(microsecond=0)
        else:
            # Initial full sync: use config start_date if provided
            cfg_start = self.config.get("start_date")
            if isinstance(cfg_start, str):
                try:
                    effective_start = datetime.fromisoformat(cfg_start.replace("Z", "+00:00"))
                except Exception:
                    effective_start = None

        if effective_start is not None:
            if effective_start.tzinfo is None:
                effective_start = effective_start.replace(tzinfo=timezone.utc)
            params["start_date"] = effective_start.isoformat()

        # Optional end_date from config
        cfg_end = self.config.get("end_date")
        if isinstance(cfg_end, str) and cfg_end:
            try:
                end_dt = datetime.fromisoformat(cfg_end.replace("Z", "+00:00"))
                if end_dt.tzinfo is None:
                    end_dt = end_dt.replace(tzinfo=timezone.utc)
                params["end_date"] = end_dt.isoformat()
            except Exception:
                pass

        # Prefer largest page size allowed by default pagination
        params.setdefault("per_page", 250)

        # If no account context yet (SDK may probe once), avoid unsupported sorting on /a.json
        if not context or not context.get("account_id"):
            params.pop("sort", None)
            params.pop("order", None)
        else:
            # Request extra fields for calls - comprehensive field selection
            params["fields"] = (
                "agent_email,call_highlights,call_summary,call_type,campaign,company_id,company_name,"
                "company_time_zone,created_at,custom,device_type,fbclid,first_call,"
                "formatted_call_type,formatted_customer_location,formatted_business_phone_number,"
                "formatted_customer_name,formatted_customer_name_or_phone_number,formatted_customer_phone_number,"
                "formatted_duration,formatted_tracking_phone_number,formatted_tracking_source,formatted_value,"
                "ga,gclid,good_lead_call_id,good_lead_call_time,keypad_entries,keywords,keywords_spotted,"
                "landing_page_url,last_requested_url,lead_status,medium,milestones,msclkid,note,person_id,"
                "prior_calls,referrer_domain,referring_url,sentiment,session_uuid,source,source_name,"
                "speaker_percent,tags,timeline_url,total_calls,tracker_id,transcription,utm_campaign,utm_content,"
                "utm_medium,utm_source,utm_term,value,voice_assist_message,waveforms,zip_code"
            )

        bookmark = starting_ts.isoformat() if starting_ts else None
        effective_start_str = (
            effective_start.isoformat() if effective_start else None
        )
        account_id = context.get("account_id") if context else None
        self.logger.info(
            "Fetching calls: account_id=%s page=%s bookmark=%s effective_start=%s "
            "start_date=%s end_date=%s per_page=%s",
            account_id,
            next_page_token,
            bookmark,
            effective_start_str,
            params.get("start_date"),
            params.get("end_date"),
            params.get("per_page"),
        )
        return params

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="Unique call identifier"),
        th.Property("answered", th.BooleanType, description="Whether the call was answered"),
        th.Property("business_phone_number", th.StringType, description="Business phone number"),
        th.Property("customer_city", th.StringType, description="Customer city"),
        th.Property("customer_country", th.StringType, description="Customer country"),
        th.Property("customer_name", th.StringType, description="Customer name"),
        th.Property("customer_phone_number", th.StringType, description="Customer phone number"),
        th.Property("customer_state", th.StringType, description="Customer state"),
        th.Property("direction", th.StringType, description="Call direction (inbound/outbound)"),
        th.Property("duration", th.IntegerType, description="Call duration in seconds"),
        th.Property("recording", th.StringType, description="URL to call recording"),
        th.Property("recording_duration", th.IntegerType, description="Recording duration in seconds"),
        th.Property("recording_player", th.StringType, description="Standalone recording player URL"),
        th.Property("start_time", th.DateTimeType, description="Call start time"),
        th.Property("tracking_phone_number", th.StringType, description="Tracking phone number"),
        th.Property("voicemail", th.BooleanType, description="Whether call was voicemail"),
        th.Property("company_id", th.StringType, description="Company identifier"),
        th.Property("company_name", th.StringType, description="Company name"),
        th.Property("campaign", th.StringType, description="Campaign name"),
        th.Property("source", th.StringType, description="Traffic source"),
        th.Property("medium", th.StringType, description="Traffic medium"),
        th.Property("utm_source", th.StringType, description="UTM source parameter"),
        th.Property("utm_medium", th.StringType, description="UTM medium parameter"),
        th.Property("utm_campaign", th.StringType, description="UTM campaign parameter"),
        th.Property("gclid", th.StringType, description="Google Click ID"),
        th.Property("first_call", th.BooleanType, description="Whether this was the first call"),
        th.Property("call_type", th.StringType, description="Type of call"),
        th.Property("formatted_business_phone_number", th.StringType, description="Formatted business phone"),
        th.Property("formatted_tracking_phone_number", th.StringType, description="Formatted tracking phone"),
        th.Property("keywords", th.StringType, description="Keywords from search"),
        th.Property(
            "keywords_spotted",
            th.ArrayType(th.ObjectType()),
            description="Keywords spotted with offsets",
        ),
        th.Property("lead_status", th.StringType, description="Lead status"),
        th.Property("sentiment", th.StringType, description="Call sentiment"),
        th.Property(
            "tags",
            th.ArrayType(
                th.ObjectType(
                    additional_properties=True,
                ),
            ),
            description="Call tags as objects",
        ),
        th.Property("account_id", th.IntegerType, description="Numeric account id for this call"),
        # Additional comprehensive fields
        th.Property("agent_email", th.StringType, description="Email of agent who answered call"),
        th.Property("call_highlights", th.ArrayType(th.StringType), description="Relevant keywords from transcription"),
        th.Property("call_summary", th.StringType, description="Summary of call (Premium feature)"),
        th.Property("company_time_zone", th.StringType, description="Time zone of company"),
        th.Property("created_at", th.DateTimeType, description="When call was created"),
        th.Property("custom", th.ObjectType(additional_properties=True), description="Custom cookie data"),
        th.Property("device_type", th.StringType, description="Device type (mobile/desktop)"),
        th.Property("fbclid", th.StringType, description="Facebook click ID"),
        th.Property("formatted_call_type", th.StringType, description="Formatted call type"),
        th.Property("formatted_customer_location", th.StringType, description="Formatted customer city/state"),
        th.Property("formatted_customer_name", th.StringType, description="Formatted customer name"),
        th.Property("formatted_customer_name_or_phone_number", th.StringType, description="Formatted name or phone"),
        th.Property("formatted_customer_phone_number", th.StringType, description="Formatted customer phone"),
        th.Property("formatted_duration", th.StringType, description="Formatted call duration"),
        th.Property("formatted_tracking_source", th.StringType, description="Formatted tracking source"),
        th.Property("formatted_value", th.StringType, description="Formatted call value"),
        th.Property("ga", th.StringType, description="Google Analytics _ga value"),
        th.Property("good_lead_call_id", th.IntegerType, description="ID of original good lead call"),
        th.Property("good_lead_call_time", th.StringType, description="Time of original good lead call"),
        th.Property("keypad_entries", th.ObjectType(additional_properties=True), description="Keypad entries from call flow"),
        th.Property("landing_page_url", th.StringType, description="First landing page URL"),
        th.Property("last_requested_url", th.StringType, description="Active page URL at call time"),
        th.Property("milestones", th.ObjectType(additional_properties=True), description="Attribution milestones"),
        th.Property("msclkid", th.StringType, description="Microsoft Click ID"),
        th.Property("note", th.StringType, description="Notes associated with call"),
        th.Property("person_id", th.StringType, description="Lead identifier"),
        th.Property("prior_calls", th.IntegerType, description="Number of prior calls from customer"),
        th.Property("referrer_domain", th.StringType, description="Referrer domain"),
        th.Property("referring_url", th.StringType, description="Referring URL"),
        th.Property("session_uuid", th.StringType, description="Session UUID"),
        th.Property("source_name", th.StringType, description="Tracking number name"),
        th.Property("speaker_percent", th.ObjectType(additional_properties=True), description="Talking time percentages"),
        th.Property("timeline_url", th.StringType, description="URL to lead timeline"),
        th.Property("total_calls", th.IntegerType, description="Total calls from customer"),
        th.Property("tracker_id", th.StringType, description="Tracking number ID"),
        th.Property("transcription", th.StringType, description="Call transcription"),
        th.Property("utm_content", th.StringType, description="UTM content parameter"),
        th.Property("utm_term", th.StringType, description="UTM term parameter"),
        th.Property("value", th.IntegerType, description="Monetary value of call"),
        th.Property("voice_assist_message", th.ObjectType(additional_properties=True), description="Voice assistant data"),
        th.Property("waveforms", th.ArrayType(th.StringType), description="Waveform image URLs"),
        th.Property("zip_code", th.ArrayType(th.StringType), description="Zip codes from geo-routing"),
    ).to_dict()
    
    def post_process(self, row: dict, context: dict | None = None) -> dict | None:
        """Add account_id from context to each record."""
        if context and "account_id" in context:
            row["account_id"] = context["account_id"]
        return row


class AccountsStream(CallRailStream):
    """CallRail accounts stream."""

    name = "accounts"
    path = "/a.json"
    primary_keys = ("id",)
    replication_key = None

    # Accounts response wraps records under "accounts"
    records_jsonpath = "$.accounts[*]"

    def get_url(self, context: dict | None = None) -> str:  # noqa: ARG002
        return self.url_base + "/a.json"

    def get_url_params(self, context, next_page_token):  # type: ignore[override]
        params = super().get_url_params(context, next_page_token)
        # Avoid generic sort/order; only allowed sorts are id,name and we don't need sorting
        params.pop("sort", None)
        params.pop("order", None)
        params.setdefault("per_page", 250)
        # Request numeric_id so we can use it later for per-account calls
        params.setdefault("fields", "numeric_id")
        return params

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="Unique account identifier"),
        th.Property("name", th.StringType, description="Account name"),
        th.Property(
            "outbound_recording_enabled",
            th.BooleanType,
            description="Whether outbound recording is enabled",
        ),
        th.Property("hipaa_account", th.BooleanType, description="HIPAA account flag"),
        th.Property("numeric_id", th.IntegerType, description="Numeric account id"),
    ).to_dict()

    def get_child_context(self, record: dict, context: dict | None) -> dict | None:  # noqa: ARG002
        numeric_id = record.get("numeric_id")
        if numeric_id is None:
            return None
        return {"account_id": numeric_id}

# Wire the parent relationship now that AccountsStream is defined
CallsStream.parent_stream_type = AccountsStream  # type: ignore[attr-defined]

