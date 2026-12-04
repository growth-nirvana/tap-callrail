"""Stream type classes for tap-callrail.

accounts -> (companies, trackers, calls, form_submissions), each child per account. Every child
row carries account_id, the account's numeric id as text (the parent's numeric_id).
"""

from __future__ import annotations

import sys
import typing as t

from singer_sdk import typing as th

from tap_callrail.client import (
    CallRailIncrementalStream,
    CallRailRelativePaginator,
    CallRailStream,
    coerce_money,
    local_day,
    params_from_url,
    tag_objects,
    text_or_json,
)

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context
    from singer_sdk.pagination import BaseAPIPaginator

ANY_OBJECT = th.ObjectType(additional_properties=True)
ACCOUNT_ID = th.Property("account_id", th.StringType, description="The CallRail account's numeric id")


class AccountsStream(CallRailStream):
    """Every account the API key reaches (account_ids, when set, keeps only those)."""

    name = "accounts"
    path = "/a.json"
    primary_keys = ("id",)
    records_jsonpath = "$.accounts[*]"

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="The account's id (ACC...)"),
        th.Property("numeric_id", th.IntegerType, description="The account's numeric id"),
        ACCOUNT_ID,
        th.Property("name", th.StringType, description="The account's name"),
        th.Property("outbound_recording_enabled", th.BooleanType, description="Outbound calls are recorded"),
        th.Property("hipaa_account", th.BooleanType, description="The account is HIPAA-enabled"),
    ).to_dict()

    @override
    def get_url_params(self, context: Context | None, next_page_token: t.Any | None) -> dict[str, t.Any]:
        params = super().get_url_params(context, next_page_token)
        params["fields"] = "numeric_id"
        return params

    def _wanted(self, record: dict) -> bool:
        ids = {str(i).strip() for i in self.config.get("account_ids") or [] if str(i).strip()}
        return not ids or str(record.get("numeric_id")) in ids or str(record.get("id")) in ids

    @override
    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        if not self._wanted(row):
            return None
        if row.get("numeric_id") is not None:
            row["account_id"] = str(row["numeric_id"])
        return row

    @override
    def get_child_context(self, record: dict, context: Context | None) -> dict | None:
        numeric_id = record.get("numeric_id")
        return {"account_id": numeric_id} if numeric_id is not None else None


class CompaniesStream(CallRailStream):
    """Each account's companies (active and disabled)."""

    name = "companies"
    path = "/a/{account_id}/companies.json"
    primary_keys = ("id",)
    records_jsonpath = "$.companies[*]"
    parent_stream_type = AccountsStream

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="The company's id"),
        ACCOUNT_ID,
        th.Property("name", th.StringType, description="The company's name"),
        th.Property("status", th.StringType, description="active or disabled"),
        th.Property("time_zone", th.StringType, description="The company's time zone"),
        th.Property("created_at", th.DateTimeType, description="When the company was created"),
        th.Property("disabled_at", th.DateTimeType, description="When the company was disabled"),
        th.Property("dni_active", th.BooleanType, description="Dynamic number insertion is on"),
        th.Property("script_url", th.StringType, description="The company's swap script URL"),
        th.Property("callscore_enabled", th.BooleanType, description="Call scoring is on"),
        th.Property("lead_scoring_enabled", th.BooleanType, description="Lead scoring is on"),
        th.Property("swap_exclude_jquery", th.BooleanType, description="Swap script excludes jQuery (deprecated)"),
        th.Property("swap_ppc_override", th.BooleanType, description="Paid clicks override the swap source"),
        th.Property("swap_landing_override", th.StringType, description="Landing page parameter that overrides the swap source"),
        th.Property("swap_cookie_duration", th.IntegerType, description="How long the swap cookie lasts"),
        th.Property("swap_cookie_duration_unit", th.StringType, description="The unit of swap_cookie_duration"),
        th.Property("callscribe_enabled", th.BooleanType, description="Transcription is on"),
        th.Property("keyword_spotting_enabled", th.BooleanType, description="Keyword spotting is on (deprecated)"),
        th.Property("form_capture", th.BooleanType, description="Form tracking is on"),
        th.Property("premium_ci_enabled", th.BooleanType, description="Premium conversation intelligence is on"),
    ).to_dict()


class TrackersStream(CallRailStream):
    """Each account's trackers (tracking numbers and where their calls go)."""

    name = "trackers"
    path = "/a/{account_id}/trackers.json"
    primary_keys = ("id",)
    records_jsonpath = "$.trackers[*]"
    parent_stream_type = AccountsStream

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="The tracker's id"),
        ACCOUNT_ID,
        th.Property("name", th.StringType, description="The tracker's name"),
        th.Property("type", th.StringType, description="source or session"),
        th.Property("status", th.StringType, description="active or disabled"),
        th.Property("destination_number", th.StringType, description="Where the tracker's calls ring"),
        th.Property("tracking_numbers", th.ArrayType(th.StringType), description="The tracker's phone numbers"),
        th.Property("whisper_message", th.StringType, description="What the answerer hears first"),
        th.Property("sms_enabled", th.BooleanType, description="Text messages are on"),
        th.Property("sms_supported", th.BooleanType, description="The numbers can take text messages"),
        th.Property("company", ANY_OBJECT, description="The tracker's company (id, name)"),
        th.Property("call_flow", ANY_OBJECT, description="How calls are routed"),
        th.Property("source", ANY_OBJECT, description="The traffic source the tracker tracks"),
        th.Property("campaign_name", th.StringType, description="The tracker's campaign"),
        th.Property("created_at", th.DateTimeType, description="When the tracker was created"),
        th.Property("disabled_at", th.DateTimeType, description="When the tracker was disabled"),
    ).to_dict()

    @override
    def get_url_params(self, context: Context | None, next_page_token: t.Any | None) -> dict[str, t.Any]:
        params = super().get_url_params(context, next_page_token)
        params["fields"] = "campaign_name"
        return params


CALL_FIELDS = (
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


class CallsStream(CallRailIncrementalStream):
    """Each account's calls by start_time, from the bookmark less lookback_days (relative
    pagination, as CallRail asks for large sets)."""

    name = "calls"
    path = "/a/{account_id}/calls.json"
    primary_keys = ("id",)
    replication_key = "start_time"
    records_jsonpath = "$.calls[*]"
    parent_stream_type = AccountsStream

    @override
    def get_new_paginator(self) -> BaseAPIPaginator | None:
        return CallRailRelativePaginator(payload_getter=self._payload)

    @override
    def get_url_params(self, context: Context | None, next_page_token: t.Any | None) -> dict[str, t.Any]:
        if next_page_token:
            # next_page carries the whole query (filters and offset): use it as it is.
            return params_from_url(next_page_token)
        params: dict[str, t.Any] = {"per_page": 250, "relative_pagination": "true", "fields": CALL_FIELDS}
        params.update(self.window_params(context))
        return params

    @override
    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context) or row
        row["value"] = coerce_money(row.get("value"))
        row["tags"] = tag_objects(row.get("tags"))
        row["call_summary"] = text_or_json(row.get("call_summary"))
        row["date"] = local_day(row.get("start_time"))
        return row if self.in_days(row) else None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="The call's id"),
        ACCOUNT_ID,
        th.Property("answered", th.BooleanType, description="The call was answered"),
        th.Property("business_phone_number", th.StringType, description="The number the call was forwarded to"),
        th.Property("customer_city", th.StringType, description="The caller's city"),
        th.Property("customer_country", th.StringType, description="The caller's country"),
        th.Property("customer_name", th.StringType, description="The caller's name"),
        th.Property("customer_phone_number", th.StringType, description="The caller's number"),
        th.Property("customer_state", th.StringType, description="The caller's state"),
        th.Property("direction", th.StringType, description="inbound or outbound"),
        th.Property("duration", th.IntegerType, description="Seconds"),
        th.Property("recording", th.StringType, description="The recording's URL"),
        th.Property("recording_duration", th.StringType, description="The recording's length in seconds"),
        th.Property("recording_player", th.StringType, description="The recording player's URL"),
        th.Property("start_time", th.DateTimeType, description="When the call started"),
        th.Property("date", th.DateType, description="The call's day in the company's time zone (start_time's date as CallRail sends it)"),
        th.Property("tracking_phone_number", th.StringType, description="The tracking number called"),
        th.Property("voicemail", th.BooleanType, description="The call went to voicemail"),
        th.Property("agent_email", th.StringType, description="Who answered"),
        th.Property("call_highlights", th.ArrayType(th.StringType), description="Keywords from the transcription"),
        th.Property("call_summary", th.StringType, description="CallRail's summary of the call"),
        th.Property("call_type", th.StringType, description="The call's type"),
        th.Property("campaign", th.StringType, description="The campaign"),
        th.Property("company_id", th.StringType, description="The company's id"),
        th.Property("company_name", th.StringType, description="The company's name"),
        th.Property("company_time_zone", th.StringType, description="The company's time zone"),
        th.Property("created_at", th.DateTimeType, description="When the call was created"),
        th.Property("custom", ANY_OBJECT, description="Custom cookie values"),
        th.Property("device_type", th.StringType, description="desktop or mobile"),
        th.Property("fbclid", th.StringType, description="Meta click id"),
        th.Property("first_call", th.BooleanType, description="The caller's first call"),
        th.Property("formatted_call_type", th.StringType, description="The call's type, for display"),
        th.Property("formatted_customer_location", th.StringType, description="City and state, for display"),
        th.Property("formatted_business_phone_number", th.StringType, description="business_phone_number, for display"),
        th.Property("formatted_customer_name", th.StringType, description="customer_name, for display"),
        th.Property("formatted_customer_name_or_phone_number", th.StringType, description="Name, else number, for display"),
        th.Property("formatted_customer_phone_number", th.StringType, description="customer_phone_number, for display"),
        th.Property("formatted_duration", th.StringType, description="duration, for display"),
        th.Property("formatted_tracking_phone_number", th.StringType, description="tracking_phone_number, for display"),
        th.Property("formatted_tracking_source", th.StringType, description="The source, for display"),
        th.Property("formatted_value", th.StringType, description="value, for display"),
        th.Property("ga", th.StringType, description="Google Analytics _ga cookie"),
        th.Property("gclid", th.StringType, description="Google click id"),
        th.Property("good_lead_call_id", th.IntegerType, description="The first good-lead call's id"),
        th.Property("good_lead_call_time", th.StringType, description="The first good-lead call's time"),
        th.Property("keypad_entries", ANY_OBJECT, description="Keys pressed in the call flow"),
        th.Property("keywords", th.StringType, description="Search keywords"),
        th.Property("keywords_spotted", th.ArrayType(ANY_OBJECT), description="Keywords spotted in the call"),
        th.Property("landing_page_url", th.StringType, description="The first page of the visit"),
        th.Property("last_requested_url", th.StringType, description="The page open when the call was made"),
        th.Property("lead_status", th.StringType, description="good_lead, not_a_lead or empty"),
        th.Property("medium", th.StringType, description="The traffic medium"),
        th.Property("milestones", ANY_OBJECT, description="First touch, lead created, qualified and last touch"),
        th.Property("msclkid", th.StringType, description="Microsoft click id"),
        th.Property("note", th.StringType, description="Notes on the call"),
        th.Property("person_id", th.StringType, description="The lead's id"),
        th.Property("prior_calls", th.IntegerType, description="Calls from this caller before this one"),
        th.Property("referrer_domain", th.StringType, description="The referring domain"),
        th.Property("referring_url", th.StringType, description="The referring URL"),
        th.Property("sentiment", th.StringType, description="The call's sentiment"),
        th.Property("session_uuid", th.StringType, description="The visit's session id"),
        th.Property("source", th.StringType, description="The traffic source"),
        th.Property("source_name", th.StringType, description="The tracking number's name"),
        th.Property("speaker_percent", ANY_OBJECT, description="Share of talk time per speaker"),
        th.Property("tags", th.ArrayType(ANY_OBJECT), description="The call's tags"),
        th.Property("timeline_url", th.StringType, description="The lead's timeline"),
        th.Property("total_calls", th.IntegerType, description="Calls from this caller in all"),
        th.Property("tracker_id", th.StringType, description="The tracker's id"),
        th.Property("transcription", th.StringType, description="The call's transcript"),
        th.Property("utm_campaign", th.StringType, description="utm_campaign"),
        th.Property("utm_content", th.StringType, description="utm_content"),
        th.Property("utm_medium", th.StringType, description="utm_medium"),
        th.Property("utm_source", th.StringType, description="utm_source"),
        th.Property("utm_term", th.StringType, description="utm_term"),
        th.Property("value", th.NumberType, description="The call's value"),
        th.Property("voice_assist_message", ANY_OBJECT, description="Voice assist data"),
        th.Property("waveforms", th.ArrayType(th.StringType), description="Waveform image URLs"),
        th.Property("zip_code", th.ArrayType(th.StringType), description="Zip codes from geo routing"),
    ).to_dict()


FORM_FIELDS = "value,milestones,tags,lead_status,note,company_name,utm_source,utm_medium,utm_campaign,form_name,timeline_url"


class FormSubmissionsStream(CallRailIncrementalStream):
    """Each account's form submissions by submitted_at, from the bookmark less lookback_days."""

    name = "form_submissions"
    path = "/a/{account_id}/form_submissions.json"
    primary_keys = ("id",)
    replication_key = "submitted_at"
    records_jsonpath = "$.form_submissions[*]"
    parent_stream_type = AccountsStream

    @override
    def get_url_params(self, context: Context | None, next_page_token: t.Any | None) -> dict[str, t.Any]:
        params = super().get_url_params(context, next_page_token)
        params["fields"] = FORM_FIELDS
        params.update(self.window_params(context, first_page=not next_page_token or next_page_token == 1))
        return params

    @override
    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context) or row
        row["value"] = coerce_money(row.get("value"))
        row["tags"] = tag_objects(row.get("tags"))
        row["date"] = local_day(row.get("submitted_at"))
        return row if self.in_days(row) else None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="The form submission's id"),
        ACCOUNT_ID,
        th.Property("company_id", th.StringType, description="The company's id"),
        th.Property("company_name", th.StringType, description="The company's name"),
        th.Property("person_id", th.StringType, description="The lead's id"),
        th.Property("form_data", ANY_OBJECT, description="The fields submitted"),
        th.Property("form_name", th.StringType, description="The form's name"),
        th.Property("form_url", th.StringType, description="The page the form was on"),
        th.Property("landing_page_url", th.StringType, description="The first page of the visit"),
        th.Property("referrer", th.StringType, description="The referrer"),
        th.Property("referring_url", th.StringType, description="The referring URL"),
        th.Property("submitted_at", th.DateTimeType, description="When the form was submitted"),
        th.Property("date", th.DateType, description="The submission's day in the company's time zone (submitted_at's date as CallRail sends it)"),
        th.Property("first_form", th.BooleanType, description="The person's first form"),
        th.Property("customer_phone_number", th.StringType, description="The phone number submitted"),
        th.Property("customer_name", th.StringType, description="The name submitted"),
        th.Property("customer_email", th.StringType, description="The email submitted"),
        th.Property("formatted_customer_phone_number", th.StringType, description="customer_phone_number, for display"),
        th.Property("formatted_customer_name", th.StringType, description="customer_name, for display"),
        th.Property("source", th.StringType, description="The traffic source"),
        th.Property("keywords", th.StringType, description="Search keywords"),
        th.Property("campaign", th.StringType, description="The campaign"),
        th.Property("medium", th.StringType, description="The traffic medium"),
        th.Property("utm_source", th.StringType, description="utm_source"),
        th.Property("utm_medium", th.StringType, description="utm_medium"),
        th.Property("utm_campaign", th.StringType, description="utm_campaign"),
        th.Property("value", th.NumberType, description="The submission's value"),
        th.Property("milestones", ANY_OBJECT, description="First touch, lead created, qualified and last touch"),
        th.Property("tags", th.ArrayType(ANY_OBJECT), description="The submission's tags"),
        th.Property("lead_status", th.StringType, description="good_lead, not_a_lead or empty"),
        th.Property("note", th.StringType, description="Notes on the submission"),
        th.Property("timeline_url", th.StringType, description="The lead's timeline"),
    ).to_dict()
