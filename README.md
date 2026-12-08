# tap-googleads

`tap-googleads` is a Singer tap for GoogleAds.

This fork of `tap-googleads` will sync your GoogleAds data under the specified `customer_id`.

Built with the [Meltano Tap SDK](https://sdk.meltano.com) for Singer Taps.

## Installation

To install and use this tap with Meltano:

```bash
meltano add extractor tap-googleads
```

To use standalone, you can use the following:

```bash
pip install https://github.com/Matatika/tap-googleads.git
```


## Configuration

### Accepted Config Options

A full list of supported settings and capabilities for this tap is available by running:

```bash
tap-googleads --about
```

### Using Your Own Credentials

How to get these settings can be found in the following Google Ads documentation:

https://developers.google.com/adwords/api/docs/guides/authentication

https://developers.google.com/google-ads/api/docs/first-call/dev-token

Required settings:

- `client_id`
- `client_secret`
- `refresh_token`
- `developer_token`

Optional settings:

- `customer_ids`
- `customer_id`
- `login_customer_id`
- `start_date` (default: 90 days before the current date)
- `end_date` (default: the current date)
- `enable_click_view_report_stream` (default: `false`)
- `stream_windows`: per stream, its own `start_date` / `end_date` instead of the ones above (set by a runner from the stream's sync policy)
- `stream_since`: per stream, a day; the stream reads only what changed since then (`stream_ad`)

#### `stream_change_event`
The accounts' change history (`change_event`): one row per change, keyed by `changeEvent__resourceName`, with who made it (`user_email`, `client_type`), when (`change_date_time`, the account's time; `customer__timeZone`), what (`change_resource_type`, `change_resource_name`, `resource_change_operation`, `changed_fields`) and from what to what (`old_resource`, `new_resource`, as JSON), plus the campaign, ad group and asset resource names and their ids (`campaign_id`, `ad_group_id`, `ad_id`, `asset_id`). Google keeps 30 days and returns at most 10,000 rows a query: the stream reads its `stream_windows` window (default: the last 29 days), clamped to the last 29 days whatever it is given, paging by time.

#### `stream_ad` changes only
With `stream_since.stream_ad` set to a day, each customer's ads are read only when a change event names the ad or the ad group ad (`AD`, `AD_GROUP_AD`) since that day, or the ad had impressions since that day. A day past change_event's 30 days, or a change listing that fails, reads the customer's ads whole.

Config for settings that refer to a customer ID should be provided as a string comprising of 10 numeric characters (e.g. `123-456-7890` or `1234567890`).

#### `lookback_by_conversion_window`

When true, each customer's reports start at least its longest conversion window back: the largest
`conversion_action.click_through_lookback_window_days` of its enabled conversion actions, read once
per customer per run. Google books a conversion on the day of the click, so a 90-day window changes
days up to 90 days back. Never later than `start_date` / `start_dates_by_customer`; streams with
their own window (`stream_windows`) and a customer whose window can't be read keep theirs.

#### `custom_reports`

Reports of your own, each a stream named `stream_custom_<name>`:

```json
"custom_reports": [{
  "name": "keyword_device_daily",
  "resource": "keyword_view",
  "fields": ["campaign.name", "ad_group_criterion.keyword.text", "ad_group_criterion.keyword.match_type",
             "segments.date", "segments.device", "metrics.cost_micros", "metrics.clicks", "metrics.conversions"]
}]
```

- One Google Ads view per report (`resource`, the GAQL `FROM`), and exactly one of `segments.date`,
  `segments.week` or `segments.month` among the fields: the window is `start_date` (or the customer's
  `start_dates_by_customer`, or the stream's `stream_windows`) to `end_date`, whole weeks or months.
- The query adds the ids the view carries (`customer.id`, `campaign.id`, `ad_group.id`, the keyword's
  `ad_group_criterion.criterion_id`, `ad_group_ad.ad.id`, `asset_group.id`: those of the view and of its
  joinable resources, its `attribute_resources` union the resources in its `selectable_with`) and
  `<resource>.resource_name`. `geographic_view` rows carry `customer.id`, `campaign.id` and `ad_group.id`.
  Columns flatten as in the standard streams (`adGroupCriterion__keyword__text`, `metrics__costMicros`).
- Key: `customer__id`, the view row's resource name, the ids added and every segment picked.
- Location segments (`segments.geo_target_airport`, `_canton`, `_city`, `_county`, `_district`, `_metro`,
  `_most_specific_location`, `_postal_code`, `_province`, `_region`, `_state`) come back as resource names
  (`geoTargetConstants/1014221`): each picked one gets the location's name (`geo_target_constant.name`) in a
  column next to it, `<column>_name` (`segments__geoTargetCity` → `segments__geoTargetCity_name`). Names are
  looked up from `geo_target_constant`, 500 ids a query, each id once a run; an id Google doesn't know
  leaves the name null.
- Types come from Google's field list (`googleAdsFields:search`, read once at discovery): INT64 metrics
  are integers, DOUBLE numbers, BOOLEAN booleans; ids, enums, dates and repeated fields are text.
- A report Google refuses (HTTP 400) fails alone: a `CUSTOM REPORT FAILED <stream> customer <id>: <Google's
  message>` line goes to stderr, the other streams sync, and the tap ends with
  `CRITICAL Streams failed: <streams>` and exit code 1.

#### `customer_ids`/`customer_id`
If `customer_ids` is provided, the tap will sync get data for the corresponding customer accounts only. The same is true for `customer_id` but for a single customer account. If both are provided, `customer_ids` takes precedence. If neither are provided, all customer accounts available to the authenticated principal are synced. 

If the passed `customer-id`s are manager accounts, their children will be synced.

#### `login_customer_id`
If authenticated as a manager account, `login_customer_id` should be set to the customer ID of the manager account.

### Proxy OAuth Credentials

To run the tap yourself It is highly recommended to use the [Using Your Own Credentials](#using-your-own-credentials) section listed above.

These settings for handling your credentials through a Proxy OAuth Server, these settings are used by default in a [Matatika](https://www.matatika.com/) workspace.

The benefit to using these settings in your [Matatika](https://www.matatika.com/) workspace is that you do not have to get or provide any of the OAuth credentials. All a user needs to do it allow the Matatika App permissions to access your GoogleAds data, and choose what `customer_id` you want to get data from.

All you need to provide in your [Matatika](https://www.matatika.com/) workspace are:
- Permissions for our app to access your google account through an OAuth screen
- `customer_id` (required)
- `start_date` (optional)
- `end_date` (optional)

These are not intended for a user to set manually, as such setting them could cause some config conflicts that will now allow the tap to work correctly.

Also set in by default in your [Matatika](https://www.matatika.com/) workspace environment:

- `client_id`
- `client_secret`
- `authorization_url`
- `scope`
- `access_token`
- `refresh_token`
- `refresh_proxy_url`


### Source Authentication and Authorization

### Failed requests

A request the run fails on (Google refused it, or it still failed after its retries) logs one line
before the tap stops, `REQUEST FAILED {json}`, with only these fields: `tap`, `stream`,
`account_id` (the customer id, digits), `start_date` / `end_date` (dated queries), `status` (HTTP),
`grpc_status` (`PERMISSION_DENIED`), `reason` (Google's first error code as `<family>.<CODE>`:
`authorizationError.USER_PERMISSION_DENIED`, `authorizationError.CUSTOMER_NOT_ENABLED`,
`customerError.CUSTOMER_NOT_ACTIVE`, `queryError.<CODE>`) and `attempts`. Never a token, the query or
a record value. Requests the tap carries on past log none: the customer hierarchy listing, a click view
report a customer can't open, and a custom report whose query Google refuses (400).

## Usage

You can easily run `tap-googleads` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Tap Directly

```bash
tap-googleads --version
tap-googleads --help
tap-googleads --config CONFIG --discover > ./catalog.json
```

## Developer Resources


### Initialize your Development Environment

```bash
pipx install poetry
poetry install
```

### Create and Run Tests

Create tests within the `tap_googleads/tests` subfolder and
  then run:

```bash
poetry run pytest
```

You can also test the `tap-googleads` CLI interface directly using `poetry run`:

```bash
poetry run tap-googleads --help
```

### Testing with [Meltano](https://www.meltano.com)

_**Note:** This tap will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

Your project comes with a custom `meltano.yml` project file already created. Open the `meltano.yml` and follow any _"TODO"_ items listed in
the file.

Next, install Meltano (if you haven't already) and any needed plugins:

```bash
# Install meltano
pipx install meltano
# Initialize meltano within this directory
cd tap-googleads
meltano install
```

Now you can test and orchestrate using Meltano:

```bash
# Test invocation:
meltano invoke tap-googleads --version
# OR run a test `elt` pipeline:
meltano elt tap-googleads target-jsonl
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the SDK to 
develop your own taps and targets.
