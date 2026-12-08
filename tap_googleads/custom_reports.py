"""Custom reports: streams a connection defines in config (custom_reports), one per report.

Each report names one Google Ads view (the GAQL FROM resource) and its fields:

    {"name": "keyword_device_daily", "resource": "keyword_view",
     "fields": ["campaign.name", "ad_group_criterion.keyword.text", "segments.date",
                "segments.device", "metrics.cost_micros", "metrics.clicks"]}

and becomes the stream stream_custom_<name>. Its query adds the ids the view can carry
(customer.id, campaign.id, ad_group.id, the keyword's criterion id, the ad's id, the asset
group's id) and the view's resource_name, so its table joins the standard ones; its rows are
keyed by customer, the view row's resource name and every segment picked. Exactly one time
segment (segments.date, segments.week or segments.month) sets the window: the days from the
connection's start date (or the customer's own, start_dates_by_customer) to its end date, whole
weeks or months for those.

Its schema comes from Google's field list (GoogleAdsFieldService, googleAdsFields:search, read
once at discovery): INT64 metrics become integers, DOUBLE numbers, BOOLEAN booleans, the rest
text (ids too, as in the standard tables; repeated fields as JSON). A field Google doesn't list
is text, and the query then fails with Google's message.

Location segments (segments.geo_target_city, _region, _metro, ...) come back as resource names
(geoTargetConstants/1014221): each picked one gets a column of the location's name next to it
(segments__geoTargetCity_name, geo_target_constant.name), looked up in batches once per id per run.
An id Google doesn't know leaves the name null; the row is still emitted.

A report Google refuses (a 400: a field that doesn't exist or doesn't go with the view or the
other fields) fails alone: its stream stops, a CUSTOM REPORT FAILED line on stderr says why,
the other streams sync, and the tap ends with "CRITICAL Streams failed: <streams>" and exit 1,
so the runner loads the others and leaves that report's table as it was.
"""

from __future__ import annotations

import json
import re
import sys
from http import HTTPStatus
from typing import Any, Callable, Dict, Iterable, List, Optional, Set

import requests
from singer_sdk.exceptions import FatalAPIError

from tap_googleads.client import GoogleAdsStream
from tap_googleads.streams import ReportsStream

PREFIX = "stream_custom_"
NAME_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")
TIME_SEGMENTS = ("segments.date", "segments.week", "segments.month")
FIELD_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
RESOURCE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
MAX_FIELDS = 100
# The ids added when the view can carry them (it is that resource, or that resource is joinable:
# among its attribute_resources, or a resource name, without a dot, in its selectable_with), each
# with the resource it belongs to.
ID_FIELDS = (
    ("customer", "customer.id"),
    ("campaign", "campaign.id"),
    ("ad_group", "ad_group.id"),
    ("ad_group_criterion", "ad_group_criterion.criterion_id"),
    ("ad_group_ad", "ad_group_ad.ad.id"),
    ("asset_group", "asset_group.id"),
)
# Marks the stderr line that says why a report failed (the runner turns it into a run notice).
FAILED_MARKER = "CUSTOM REPORT FAILED"

# Location segments: their values are geo target constant resource names, each gets a name column.
GEO_SEGMENTS = tuple(
    f"segments.geo_target_{kind}"
    for kind in (
        "airport", "canton", "city", "county", "district", "metro",
        "most_specific_location", "postal_code", "province", "region", "state",
    )
)
GEO_NAME_SUFFIX = "_name"
GEO_RESOURCE_PATTERN = re.compile(r"^geoTargetConstants/[0-9]+$")
# Resource names per lookup query (well inside Google's query length limit).
GEO_BATCH_SIZE = 500
# Rows held back while their locations' names are looked up.
GEO_ROW_BUFFER = 5000

INTEGER_TYPES = {"INT32", "INT64", "UINT64"}
NUMBER_TYPES = {"DOUBLE", "FLOAT"}


class CustomReportError(ValueError):
    """A custom report the config describes wrongly (checked before any request)."""


def column(field: str) -> str:
    """campaign.name -> campaign__name; ad_group_criterion.keyword.match_type ->
    adGroupCriterion__keyword__matchType (the column the flattened row has)."""

    def camel(part: str) -> str:
        head, *rest = part.split("_")
        return head + "".join(w[:1].upper() + w[1:] for w in rest)

    return "__".join(camel(p) for p in field.split("."))


def stream_name(report: Dict[str, Any]) -> str:
    return PREFIX + str(report["name"])


def check(reports: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The reports, normalized (fields once each, in order), or CustomReportError naming what's wrong."""
    out: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    for report in reports or []:
        name = str(report.get("name") or "")
        if not NAME_PATTERN.match(name):
            raise CustomReportError(f"custom report {name!r}: the name takes letters, numbers and _ only")
        if name.lower() in seen:
            raise CustomReportError(f"custom report {name}: another report has that name")
        seen.add(name.lower())
        resource = str(report.get("resource") or "")
        if not RESOURCE_PATTERN.match(resource):
            raise CustomReportError(f"custom report {name}: name one Google Ads view as its resource (e.g. keyword_view)")
        fields = list(dict.fromkeys(str(f).strip() for f in report.get("fields") or [] if str(f).strip()))
        if bad := [f for f in fields if not FIELD_PATTERN.match(f)]:
            raise CustomReportError(f"custom report {name}: not a Google Ads field: {', '.join(bad)}")
        times = [f for f in fields if f in TIME_SEGMENTS]
        if len(times) != 1:
            raise CustomReportError(f"custom report {name}: pick exactly one of {', '.join(TIME_SEGMENTS)}")
        if not any(f.startswith("metrics.") for f in fields):
            raise CustomReportError(f"custom report {name}: pick at least one metric")
        if len(fields) > MAX_FIELDS:
            raise CustomReportError(f"custom report {name}: at most {MAX_FIELDS} fields")
        out.append({"name": name, "resource": resource, "fields": fields})
    return out


def joinable_resources(meta: Optional[Dict[str, Any]]) -> List[str]:
    """A view's joinable resources (Google's field list row for it): its attribute_resources, union the
    resources (entries without a dot) in its selectable_with. geographic_view: customer, campaign, ad_group."""
    meta = meta or {}
    attributed = list(meta.get("attributeResources") or [])
    selectable = [n for n in meta.get("selectableWith") or [] if "." not in n]
    return list(dict.fromkeys([*attributed, *selectable]))


def id_fields(resource: str, attribute_resources: Iterable[str]) -> List[str]:
    """The ids a view's rows carry: those of the view itself and of the resources joinable to it."""
    reachable = {resource, *attribute_resources}
    return [field for owner, field in ID_FIELDS if owner in reachable]


def selected_fields(report: Dict[str, Any], attribute_resources: Iterable[str]) -> List[str]:
    """Every field the report's query selects: the ids, the view's resource_name, then its own."""
    resource = report["resource"]
    return list(dict.fromkeys([*id_fields(resource, attribute_resources), f"{resource}.resource_name", *report["fields"]]))


def json_type(field: str, meta: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """A column's JSON schema from Google's field metadata (dataType, isRepeated)."""
    if field.endswith(".resource_name"):
        return {"type": ["string", "null"]}
    meta = meta or {}
    data_type = str(meta.get("dataType") or "")
    if meta.get("isRepeated"):
        return {"type": ["string", "null"]}
    if field == "segments.date":
        return {"type": ["string", "null"], "format": "date"}
    is_id = field.endswith(".id") or field.endswith("_id")
    if data_type in INTEGER_TYPES and not is_id:
        return {"type": ["integer", "null"]}
    if data_type in NUMBER_TYPES:
        return {"type": ["number", "null"]}
    if data_type == "BOOLEAN":
        return {"type": ["boolean", "null"]}
    return {"type": ["string", "null"]}


def geo_name_column(field: str) -> str:
    """segments.geo_target_city -> segments__geoTargetCity_name (sits next to segments__geoTargetCity)."""
    return column(field) + GEO_NAME_SUFFIX


def schema_for(fields: List[str], metadata: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    properties: Dict[str, Any] = {}
    for f in fields:
        properties[column(f)] = json_type(f, metadata.get(f))
        if f in GEO_SEGMENTS:
            properties[geo_name_column(f)] = {
                "type": ["string", "null"],
                "description": f"The location's name (geo_target_constant.name) for {f}",
            }
    properties["run_id"] = {"type": ["integer", "null"], "description": "Unique identifier for this tap run"}
    return {"type": "object", "properties": properties}


def key_columns(report: Dict[str, Any], fields: Optional[List[str]] = None) -> List[str]:
    """customer + the view row's resource name + the ids added (a geographic_view row is per campaign
    and ad group under one resource name) + every segment picked (the time segment included)."""
    segments = [f for f in report["fields"] if f.startswith("segments.")]
    ids = [f for _, f in ID_FIELDS if f != "customer.id" and f in (fields or [])]
    return list(dict.fromkeys([
        column("customer.id"), column(f"{report['resource']}.resource_name"),
        *(column(f) for f in ids), *(column(f) for f in segments),
    ]))


def quoted(names: Iterable[str]) -> str:
    return ", ".join("'" + n.replace("'", "") + "'" for n in names)


def field_metadata(stream: GoogleAdsStream, names: Iterable[str]) -> Dict[str, Dict[str, Any]]:
    """Google's metadata for these fields and resources (googleAdsFields:search), by name.
    Raises on a failed request: a schema can't be guessed."""
    names = sorted(set(names))
    if not names:
        return {}
    query = (
        "SELECT name, data_type, is_repeated, category, attribute_resources, selectable_with "
        f"WHERE name IN ({quoted(names)})"
    )
    url = f"{stream.url_base}/googleAdsFields:search"
    headers = {**stream.http_headers, **stream.authenticator.auth_headers, "Content-Type": "application/json"}
    found: Dict[str, Dict[str, Any]] = {}
    token = None
    while True:
        body: Dict[str, Any] = {"query": query, "pageSize": 10000}
        if token:
            body["pageToken"] = token
        response = requests.post(url, headers=headers, data=json.dumps(body), timeout=60)
        if response.status_code != HTTPStatus.OK:
            raise RuntimeError(f"Google Ads field list (googleAdsFields:search) failed: {stream.response_error_message(response)}")
        data = response.json()
        for row in data.get("results") or []:
            found[row.get("name")] = row
        token = data.get("nextPageToken")
        if not token:
            return found


def geo_query(resource_names: List[str]) -> str:
    return (
        "SELECT geo_target_constant.resource_name, geo_target_constant.id, geo_target_constant.name "
        f"FROM geo_target_constant WHERE geo_target_constant.resource_name IN ({quoted(resource_names)})"
    )


def resolve_geo_names(
    resource_names: Iterable[str],
    cache: Dict[str, Optional[str]],
    search: Callable[[str], Iterable[Dict[str, Any]]],
    batch_size: Optional[int] = None,
) -> int:
    """Look up the names of the locations not in the cache yet, batch_size per query (search runs one
    GAQL query and returns its rows), and store them in the cache: an id Google doesn't return (or
    that isn't a geo target constant resource name) is stored as None, so it isn't asked for again.
    Returns the number of queries run."""
    wanted = [r for r in dict.fromkeys(resource_names) if r and r not in cache]
    for r in wanted:
        if not GEO_RESOURCE_PATTERN.match(r):
            cache[r] = None
    wanted = [r for r in wanted if r not in cache]
    batch_size = batch_size or GEO_BATCH_SIZE
    queries = 0
    for i in range(0, len(wanted), batch_size):
        batch = wanted[i : i + batch_size]
        found: Dict[str, Optional[str]] = {}
        for row in search(geo_query(batch)):
            geo = row.get("geoTargetConstant") or {}
            if geo.get("resourceName"):
                found[geo["resourceName"]] = geo.get("name")
        queries += 1
        for r in batch:
            cache[r] = found.get(r)
    return queries


def google_message(response: Optional[requests.Response]) -> str:
    """Google's own words for a refused query: each error's message and code, and the request id."""
    if response is None:
        return ""
    try:
        error = response.json()[0]["error"] if isinstance(response.json(), list) else response.json()["error"]
    except Exception:
        return (response.text or "")[:1000]
    parts: List[str] = []
    request_id = ""
    for detail in error.get("details") or []:
        request_id = request_id or detail.get("requestId") or ""
        for item in detail.get("errors") or []:
            codes = [v for v in (item.get("errorCode") or {}).values() if isinstance(v, str)]
            parts.append(item.get("message", "") + (f" ({', '.join(codes)})" if codes else ""))
    text = " ".join(p for p in parts if p) or error.get("message") or ""
    return text + (f" · request {request_id}" if request_id else "")


class CustomReportStream(ReportsStream):
    """One custom report (config custom_reports): its GAQL, schema and key built from the report."""

    records_jsonpath = "$.results[*]"
    replication_key = None
    # The query can be long (up to 100 fields): in the body only.
    query_in_url = False

    def __init__(self, *args: Any, report: Dict[str, Any], fields: List[str], schema: Dict[str, Any], **kwargs: Any) -> None:
        self.report = report
        self.fields = fields
        self._integer_columns = [c for c, s in schema["properties"].items() if "integer" in s["type"] and c != "run_id"]
        # Nested paths of the picked location segments (segments, geoTargetCity).
        self._geo_paths = [column(f).split("__") for f in fields if f in GEO_SEGMENTS]
        super().__init__(*args, schema=schema, name=stream_name(report), **kwargs)
        self.primary_keys = key_columns(report, fields)

    @property
    def grain(self) -> str:
        return next(f for f in self.report["fields"] if f in TIME_SEGMENTS)

    @property
    def gaql(self) -> str:
        grain = self.grain
        if grain == "segments.week":
            lower, upper = self.week_start_date, self.week_end_date
        elif grain == "segments.month":
            lower, upper = self.month_start_date, self.month_end_date
        else:
            lower, upper = self.start_date, self.end_date
        return (
            f"SELECT {', '.join(self.fields)} FROM {self.report['resource']} "
            f"WHERE {grain} >= {lower} AND {grain} <= {upper}"
        )

    def post_process(self, row: dict, context: Optional[dict] = None) -> dict:
        # INT64 values arrive as JSON strings: the columns are integers.
        for name in self._integer_columns:
            path = name.split("__")
            node: Any = row
            for part in path[:-1]:
                node = node.get(part) if isinstance(node, dict) else None
            if isinstance(node, dict) and isinstance(node.get(path[-1]), str):
                try:
                    node[path[-1]] = int(node[path[-1]])
                except ValueError:
                    pass
        return row

    def get_records(self, context: Optional[dict]):
        if self.name in self._tap.failed_custom_reports:
            # Refused for one customer: the fields are refused for every one.
            return
        records = self._report_records(context)
        if not self._geo_paths:
            yield from records
            return
        rows: List[dict] = []
        for row in records:
            rows.append(row)
            if len(rows) >= GEO_ROW_BUFFER:
                yield from self._with_geo_names(rows, context)
                rows = []
        if rows:
            yield from self._with_geo_names(rows, context)

    def _geo_parent(self, row: dict, path: List[str]) -> Optional[dict]:
        node: Any = row
        for part in path[:-1]:
            node = node.get(part) if isinstance(node, dict) else None
        return node if isinstance(node, dict) else None

    def _with_geo_names(self, rows: List[dict], context: Optional[dict]) -> List[dict]:
        """The rows with each picked location segment's name set next to its id (None when unknown)."""
        cache: Dict[str, Optional[str]] = self._tap.geo_target_names
        wanted = []
        for row in rows:
            for path in self._geo_paths:
                parent = self._geo_parent(row, path)
                value = parent.get(path[-1]) if parent else None
                if isinstance(value, str):
                    wanted.append(value)
        before = len(cache)
        queries = resolve_geo_names(wanted, cache, lambda query: self._geo_search(context, query))
        if queries:
            new = list(cache.items())[before:]
            self.logger.info(
                "%s: looked up %d location names in %d queries (%d unknown)",
                self.name, len(new), queries, sum(1 for _, name in new if name is None),
            )
        for row in rows:
            for path in self._geo_paths:
                parent = self._geo_parent(row, path)
                if parent is None:
                    continue
                value = parent.get(path[-1])
                parent[path[-1] + GEO_NAME_SUFFIX] = cache.get(value) if isinstance(value, str) else None
        return rows

    def _geo_search(self, context: Optional[dict], query: str) -> List[dict]:
        """One geo_target_constant query's rows. A failure here is not the report's (never read as a
        refused report): it raises RuntimeError with Google's words."""
        try:
            return list(self.search(context, query))
        except FatalAPIError as exc:
            raise RuntimeError(
                f"Google Ads location names (geo_target_constant) failed: {google_message(getattr(exc, 'response', None)) or exc}"
            ) from exc

    def _report_records(self, context: Optional[dict]):
        try:
            yield from super().get_records(context)
        except FatalAPIError as exc:
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            if status != HTTPStatus.BAD_REQUEST:
                raise
            customer = (context or {}).get("customer_id") or ""
            why = google_message(response) or str(exc)
            self._tap.failed_custom_reports[self.name] = why
            # One line, for the runner's notice: stream, customer, Google's words.
            print(f"{FAILED_MARKER} {self.name} customer {customer}: {why}", file=sys.stderr, flush=True)
            self.logger.error("%s: Google refused the report's query for customer %s: %s", self.name, customer, why)

    def request_failure_handled(self, exc: BaseException) -> bool:
        # A refused report query (400) is the report's: _report_records notes it and the run goes on.
        # A location-name query (search) is not.
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if status == HTTPStatus.BAD_REQUEST and self._query_override is None:
            return True
        return super().request_failure_handled(exc)

    def validate_response(self, response: requests.Response) -> None:
        if response.status_code == HTTPStatus.BAD_REQUEST:
            error = FatalAPIError(self.response_error_message(response))
            error.response = response  # type: ignore[attr-defined]
            raise error
        super().validate_response(response)


def build_streams(tap: Any, reports: List[Dict[str, Any]]) -> List[CustomReportStream]:
    """One stream per report, typed from one read of Google's field list."""
    if not reports:
        return []
    probe = CustomReportProbe(tap=tap)
    names: Set[str] = set()
    for report in reports:
        names.add(report["resource"])
        names.update(report["fields"])
        names.update(f for _, f in ID_FIELDS)
    metadata = field_metadata(probe, names)
    streams = []
    for report in reports:
        fields = selected_fields(report, joinable_resources(metadata.get(report["resource"])))
        streams.append(CustomReportStream(tap=tap, report=report, fields=fields, schema=schema_for(fields, metadata)))
    return streams


class CustomReportProbe(GoogleAdsStream):
    """Not synced: the credentials and headers for the field list request."""

    name = "custom_report_probe"
    path = "/googleAdsFields:search"
    schema = {"type": "object", "properties": {}}
