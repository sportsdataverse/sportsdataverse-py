---
title: "Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — Gamma"
sidebar_label: "Gamma"
sidebar_position: 2
description: "Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — Gamma — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — Gamma

**See also** (this API family):

- [Polymarket docs](https://docs.polymarket.com/) — gamma = market/event/tag metadata, clob = order books and prices, us = the Polymarket US exchange's markets and best bid/offer; reads are keyless, trading needs keys

## polymarket_gamma_events

Events -- groups of related markets -- on the Gamma metadata host.

**Endpoint URL:** `GET https://gamma-api.polymarket.com/events`

**Valid URL:** [https://gamma-api.polymarket.com/events?limit=3&closed=false&tag_slug=sports](https://gamma-api.polymarket.com/events?limit=3&closed=false&tag_slug=sports)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Page size. |
| `closed` | `closed` |  |  | `Y` | Filter closed markets/events (true/false). |
| `tag_slug` | `tag_slug` |  |  | `Y` | Filter events by tag slug (e.g. sports; see /tags). |
| `offset` | `offset` |  |  | `Y` | Row offset; offset=1 shifts the first row by one (verified 2026-10-06). |

### Returns {#polymarket_gamma_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Polymarket Gamma event identifier, as a numeric string (e.g., "48361"). |
| `ticker` | String | Event ticker string, typically identical to the slug (e.g., "ballon-dor-winner-2026"). |
| `slug` | String | URL slug identifying the event on Polymarket (e.g., "ballon-dor-winner-2026"). |
| `title` | String | Headline title of the event (e.g., "Ballon d'Or Winner 2026"). |
| `description` | String | Free-text description of the event, including the rules by which its markets resolve. |
| `resolution_source` | String | Source named for resolving the event; an empty string when none is given. |
| `start_date` | String | Start timestamp of the event, as an ISO 8601 UTC string. |
| `creation_date` | String | Creation date of the event, as an ISO 8601 UTC timestamp string. |
| `end_date` | String | Scheduled end timestamp of the event, as an ISO 8601 UTC string. |
| `image` | String | URL of the event's main image. |
| `icon` | String | URL of the event's icon image. |
| `active` | Boolean | Whether the event is currently active. |
| `closed` | Boolean | Whether the event is closed. |
| `archived` | Boolean | Whether the event has been archived. |
| `new` | Boolean | Whether the event is flagged as new. |
| `featured` | Boolean | Whether the event is featured on Polymarket. |
| `restricted` | Boolean | Whether the event is flagged as restricted. |
| `liquidity` | Float64 | Total liquidity available across the event's markets. |
| `volume` | Float64 | Total trading volume across the event's markets since they opened. |
| `open_interest` | Float64 | Open interest in the event, the total value of outstanding positions across its markets. |
| `sort_by` | String | Key used to order the event's markets for display (e.g., "price"). |
| `created_at` | String | Timestamp when the event record was created, as an ISO 8601 UTC string. |
| `updated_at` | String | Timestamp when the event record was last updated, as an ISO 8601 UTC string. |
| `competitive` | Float64 | Polymarket competitiveness score of the event (e.g., 0.82). |
| `volume24hr` | Float64 | Trading volume across the event's markets over the last 24 hours. |
| `volume1wk` | Float64 | Trading volume across the event's markets over the last week. |
| `volume1mo` | Float64 | Trading volume across the event's markets over the last month. |
| `volume1yr` | Float64 | Trading volume across the event's markets over the last year. |
| `enable_order_book` | Boolean | Whether the event's markets trade on the central limit order book (CLOB). |
| `liquidity_clob` | Float64 | Liquidity available on the central limit order book (CLOB) across the event's markets. |
| `neg_risk` | Boolean | Whether the event uses Polymarket's negative-risk structure for mutually exclusive outcome markets. |
| `neg_risk_market_id` | String | Hex identifier of the event's negative-risk market, a 0x-prefixed string. |
| `comment_count` | Int64 | Number of user comments posted on the event. |
| `markets` | String | JSON-encoded list of the event's markets, each with its question, outcomes, outcome prices, volume, liquidity and order-book fields. |
| `tags` | String | JSON-encoded list of tag objects attached to the event, each with id, label and slug (e.g., label "Soccer"). |
| `cyom` | Boolean |  |
| `show_all_outcomes` | Boolean | Display flag for whether all of the event's outcomes are shown. |
| `show_market_images` | Boolean | Display flag for whether per-market images are shown for the event. |
| `enable_neg_risk` | Boolean | Whether negative-risk handling is enabled for the event. |
| `automatically_active` | Boolean | Whether the event becomes active automatically. |
| `gmp_chart_mode` | String | Chart display mode setting for the event (e.g., "default"). |
| `neg_risk_augmented` | Boolean | Whether the event is flagged as an augmented negative-risk event. |
| `featured_order` | Float64 | Ordering position of the event among featured events. |
| `estimate_value` | Boolean |  |
| `cumulative_markets` | Boolean |  |
| `pending_deployment` | Boolean | Whether the event is still pending deployment. |
| `deploying` | Boolean | Whether the event is currently being deployed. |
| `deploying_timestamp` | String | Deployment timestamp of the event, as an ISO 8601 UTC string. |
| `version` | String | Version string of the event record (e.g., "v1"). |
| `event_metadata_context_requires_regen` | Boolean | Event-metadata flag for whether the event's context needs to be regenerated. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_gamma_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_gamma_events-example}

```python
polymarket_gamma_events(closed='false', limit='3', tag_slug='sports')
```

## polymarket_gamma_market

One market by its Gamma id.

**Endpoint URL:** `GET https://gamma-api.polymarket.com/markets/{id}`

**Valid URL:** [https://gamma-api.polymarket.com/markets/608565](https://gamma-api.polymarket.com/markets/608565)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Gamma market id (from /markets). |

### Returns {#polymarket_gamma_market-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Polymarket Gamma API market identifier, as a numeric string (e.g., "5239514"). |
| `question` | String | Question the market asks traders to price (e.g., "Bitcoin Up or Down on October 5?"). |
| `condition_id` | String | On-chain condition identifier of the market, as a 0x-prefixed hex string. |
| `slug` | String | URL slug identifying the market on Polymarket. |
| `resolution_source` | String | URL of the source used to resolve the market's outcome. |
| `end_date` | String | Scheduled end timestamp of the market, as an ISO 8601 UTC string. |
| `liquidity` | String | Current market liquidity, as a decimal string. |
| `start_date` | String | Start timestamp of the market, as an ISO 8601 UTC string. |
| `image` | String | URL of the market's full-size image. |
| `icon` | String | URL of the market's icon image. |
| `description` | String | Long-form market description, including the rules that determine how the market resolves. |
| `outcomes` | String | JSON-encoded list of the market's outcome labels (e.g., ["Up", "Down"]). |
| `outcome_prices` | String | JSON-encoded list of current outcome prices as decimal strings between 0 and 1, in the same order as the outcomes list. |
| `volume` | String | Lifetime traded volume of the market, as a decimal string. |
| `active` | Boolean | Whether the market is currently active. |
| `closed` | Boolean | Whether the market is closed to trading. |
| `market_maker_address` | String | Address of the market's market-maker contract; an empty string when none is set. |
| `created_at` | String | Timestamp when the market record was created, as an ISO 8601 UTC string with fractional seconds. |
| `updated_at` | String | Timestamp when the market record was last updated, as an ISO 8601 UTC string with fractional seconds. |
| `new` | Boolean | Whether the provider flags the market as new. |
| `featured` | Boolean | Whether the market is featured by the provider. |
| `submitted_by` | String | Wallet address of the account that submitted the market, as a 0x-prefixed hex string. |
| `archived` | Boolean | Whether the market is archived. |
| `resolved_by` | String | Address of the account or contract responsible for resolving the market, as a 0x-prefixed hex string. |
| `restricted` | Boolean | Whether the provider marks the market as restricted. |
| `group_item_title` | String | Label of this market within its multi-market group, such as a candidate name. |
| `group_item_threshold` | String | Threshold or position value of this market within its group, as a string (e.g., "1"). |
| `question_id` | String | On-chain identifier of the market's question, as a 0x-prefixed hex string. |
| `enable_order_book` | Boolean | Whether the market trades on the central limit order book. |
| `order_price_min_tick_size` | Float64 | Minimum price increment allowed for orders (e.g., 0.001). |
| `order_min_size` | Int64 | Minimum allowed order size (e.g., 5). |
| `volume_num` | Float64 | Lifetime traded volume of the market, as a number. |
| `liquidity_num` | Float64 | Current market liquidity, as a number. |
| `end_date_iso` | String | Scheduled end date of the market, as a YYYY-MM-DD string. |
| `start_date_iso` | String | Start date of the market, as a YYYY-MM-DD string. |
| `has_reviewed_dates` | Boolean | Whether the market's start and end dates have been reviewed. |
| `volume24hr` | Float64 | Traded volume over the trailing 24 hours. |
| `volume1wk` | Float64 | Traded volume over the trailing week. |
| `volume1mo` | Float64 | Traded volume over the trailing month. |
| `volume1yr` | Float64 | Traded volume over the trailing year. |
| `clob_token_ids` | String | JSON-encoded list of order-book token ids, one per outcome, in the same order as the outcomes list. |
| `combo_status` | String | Status of combination trading for the market (e.g., "disabled"). |
| `uma_bond` | String | Bond amount required to propose a resolution through the UMA oracle, as a string (e.g., "250"). |
| `uma_reward` | String | Reward paid for proposing a resolution through the UMA oracle, as a string (e.g., "0.6"). |
| `volume24hr_clob` | Float64 | Order-book traded volume over the trailing 24 hours. |
| `volume1wk_clob` | Float64 | Order-book traded volume over the trailing week. |
| `volume1mo_clob` | Float64 | Order-book traded volume over the trailing month. |
| `volume1yr_clob` | Float64 | Order-book traded volume over the trailing year. |
| `volume_clob` | Float64 | Lifetime order-book traded volume of the market. |
| `liquidity_clob` | Float64 | Current liquidity resting on the market's order book. |
| `maker_base_fee` | Int64 | Base fee applied to maker orders, as an integer in the provider's units (e.g., 1000). |
| `taker_base_fee` | Int64 | Base fee applied to taker orders, as an integer in the provider's units (e.g., 1000). |
| `custom_liveness` | Int64 |  |
| `accepting_orders` | Boolean | Whether the market is currently accepting orders. |
| `neg_risk` | Boolean | Whether the market uses the negative-risk framework for mutually exclusive multi-market groups. |
| `neg_risk_market_id` | String | Identifier of the negative-risk market group this market belongs to, as a 0x-prefixed hex string. |
| `neg_risk_request_id` | String | Negative-risk request identifier for this market, as a 0x-prefixed hex string. |
| `ready` | Boolean | Whether the provider marks the market as ready. |
| `funded` | Boolean | Whether the provider marks the market as funded. |
| `accepting_orders_timestamp` | String | Timestamp when the market began accepting orders, as an ISO 8601 UTC string. |
| `cyom` | Boolean |  |
| `competitive` | Float64 | Provider competitiveness score of the market (e.g., 0.80). |
| `approved` | Boolean | Whether the market has been approved. |
| `rewards_min_size` | Int64 | Minimum order size that qualifies for liquidity rewards (e.g., 50). |
| `rewards_max_spread` | Float64 | Maximum spread from the midpoint at which orders still qualify for liquidity rewards (e.g., 4.5). |
| `spread` | Float64 | Current gap between the best ask and best bid prices. |
| `one_day_price_change` | Float64 | Change in price over the trailing day. |
| `one_hour_price_change` | Float64 | Change in price over the trailing hour. |
| `one_week_price_change` | Float64 | Change in price over the trailing week. |
| `one_month_price_change` | Float64 | Change in price over the trailing month. |
| `last_trade_price` | Float64 | Price of the most recent trade, between 0 and 1. |
| `best_bid` | Float64 | Highest current bid price on the order book, between 0 and 1. |
| `best_ask` | Float64 | Lowest current ask price on the order book, between 0 and 1. |
| `automatically_active` | Boolean | Whether the market activates automatically. |
| `clear_book_on_start` | Boolean | Whether the order book is cleared when the market starts. |
| `series_color` | String |  |
| `show_gmp_series` | Boolean |  |
| `show_gmp_outcome` | Boolean |  |
| `manual_activation` | Boolean | Whether the market requires manual activation. |
| `neg_risk_other` | Boolean | Whether this market is the catch-all "other" entry of a negative-risk group. |
| `uma_resolution_statuses` | String | JSON-encoded list of the market's UMA oracle resolution statuses over time (e.g., "proposed", "disputed"). |
| `pending_deployment` | Boolean | Whether the market is awaiting deployment. |
| `deploying` | Boolean | Whether the market is currently being deployed. |
| `deploying_timestamp` | String | Timestamp of the market's deployment, as an ISO 8601 UTC string with fractional seconds. |
| `rfq_enabled` | Boolean | Whether request-for-quote trading is enabled for the market. |
| `holding_rewards_enabled` | Boolean | Whether holding rewards are enabled for the market. |
| `fees_enabled` | Boolean | Whether trading fees are enabled for the market. |
| `fee_type` | String | Fee model applied to the market (e.g., "crypto_fees_v2"). |
| `version` | String | Version tag of the market record (e.g., "v1"). |
| `fee_schedule_exponent` | Int64 | Exponent parameter of the market's fee schedule (e.g., 1). |
| `fee_schedule_rate` | Float64 | Rate parameter of the market's fee schedule (e.g., 0.07). |
| `fee_schedule_taker_only` | Boolean | Whether the fee schedule charges only takers. |
| `fee_schedule_rebate_rate` | Float64 | Rebate rate in the market's fee schedule (e.g., 0.2). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_gamma_market-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_gamma_market-example}

```python
polymarket_gamma_market(id='608565')
```

## polymarket_gamma_markets

Markets on the Gamma metadata host, orderable by volume or liquidity.

**Endpoint URL:** `GET https://gamma-api.polymarket.com/markets`

**Valid URL:** [https://gamma-api.polymarket.com/markets?limit=3&closed=false&order=volume24hr&ascending=false](https://gamma-api.polymarket.com/markets?limit=3&closed=false&order=volume24hr&ascending=false)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Page size. |
| `closed` | `closed` |  |  | `Y` | Filter closed markets/events (true/false). |
| `order` | `order` |  |  | `Y` | Sort field, e.g. volume24hr, liquidity, startDate. |
| `ascending` | `ascending` |  |  | `Y` | Sort direction (true/false). |
| `offset` | `offset` |  |  | `Y` | Row offset; offset=1 shifts the first row by one (verified 2026-10-06). |

### Returns {#polymarket_gamma_markets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Market identifier as a numeric string (e.g., "5239514"). |
| `question` | String | Question the market asks traders to price (e.g., "Bitcoin Up or Down on October 5?"). |
| `condition_id` | String | Hex-encoded on-chain condition identifier of the market's conditional tokens. |
| `slug` | String | URL slug of the market (e.g., "bitcoin-up-or-down-on-october-5-2026"). |
| `resolution_source` | String | Source cited for resolving the market, usually a URL; may be empty. |
| `end_date` | String | Scheduled end timestamp of the market in ISO 8601 UTC (e.g., "2026-10-05T16:00:00Z"). |
| `liquidity` | String | Current liquidity in the market, as a decimal string; `liquidity_num` holds the same amount as a number. |
| `start_date` | String | Start timestamp of the market in ISO 8601 UTC. |
| `image` | String | URL of the market's full-size image. |
| `icon` | String | URL of the market's icon image. |
| `description` | String | Full text of the market's rules, including how it resolves. |
| `outcomes` | String | JSON-encoded list of outcome labels (e.g., ["Up", "Down"]). |
| `outcome_prices` | String | JSON-encoded list of outcome prices as decimal strings between 0 and 1, aligned with outcomes. Each price reads as an implied probability. |
| `volume` | String | Total trading volume of the market to date, as a decimal string; `volume_num` holds the same amount as a number. |
| `active` | Boolean | Whether the market is active. |
| `closed` | Boolean | Whether the market is closed to trading. |
| `market_maker_address` | String |  |
| `created_at` | String | Timestamp when the market record was created, in ISO 8601 UTC. |
| `updated_at` | String | Timestamp when the market record was last updated, in ISO 8601 UTC. |
| `new` | Boolean | Whether the market is flagged as new. |
| `featured` | Boolean | Whether the market is flagged as featured. |
| `submitted_by` | String | Wallet address of the account that submitted the market. |
| `archived` | Boolean | Whether the market is archived. |
| `resolved_by` | String | Wallet address of the resolver contract or account assigned to settle the market. |
| `restricted` | Boolean | Whether the market is flagged as restricted. |
| `question_id` | String | Hex-encoded identifier of the market's question in the resolution oracle. |
| `enable_order_book` | Boolean | Whether the market trades on the central limit order book. |
| `order_price_min_tick_size` | Float64 | Minimum price increment for orders, in probability units (e.g., 0.001). |
| `order_min_size` | Int64 | Minimum order size in shares (e.g., 5). |
| `uma_resolution_status` | String | Current status of the market's UMA oracle resolution (e.g., "proposed", "disputed"). |
| `volume_num` | Float64 | Total trading volume of the market to date, as a number; `volume` holds the same amount as a string. |
| `liquidity_num` | Float64 | Current liquidity in the market, as a number; `liquidity` holds the same amount as a string. |
| `end_date_iso` | String | Scheduled end date of the market as YYYY-MM-DD. |
| `start_date_iso` | String | Start date of the market as YYYY-MM-DD. |
| `has_reviewed_dates` | Boolean | Whether the market's start and end dates have been reviewed. |
| `volume24hr` | Float64 | Trading volume of the market over the past 24 hours. |
| `volume1wk` | Float64 | Trading volume of the market over the past week. |
| `volume1mo` | Float64 | Trading volume of the market over the past month. |
| `volume1yr` | Float64 | Trading volume of the market over the past year. |
| `clob_token_ids` | String | JSON-encoded list of order-book token IDs, one per outcome and in the same order as outcomes. |
| `combo_status` | String | Status of combo or parlay availability for the market (e.g., "disabled"). |
| `uma_bond` | String | Bond required to propose a resolution on the UMA oracle, as a decimal string (e.g., "250"). |
| `uma_reward` | String | Reward paid to the UMA resolution proposer, as a decimal string (e.g., "0.6"). |
| `volume24hr_clob` | Float64 | Trading volume of the market on the central limit order book over the past 24 hours. |
| `volume1wk_clob` | Float64 | Trading volume of the market on the central limit order book over the past week. |
| `volume1mo_clob` | Float64 | Trading volume of the market on the central limit order book over the past month. |
| `volume1yr_clob` | Float64 | Trading volume of the market on the central limit order book over the past year. |
| `volume_clob` | Float64 | Total trading volume of the market to date on the central limit order book. |
| `liquidity_clob` | Float64 | Current liquidity in the market on the central limit order book. |
| `maker_base_fee` | Int64 | Base fee for maker orders as the integer the API reports (e.g., 1000). |
| `taker_base_fee` | Int64 | Base fee for taker orders as the integer the API reports (e.g., 1000). |
| `custom_liveness` | Int64 | Custom liveness value for the market's oracle resolution, as an integer (e.g., 600). |
| `accepting_orders` | Boolean | Whether the order book is currently accepting orders. |
| `neg_risk` | Boolean | Whether the market belongs to a negative-risk multi-outcome event, where outcomes are mutually exclusive. |
| `events` | String | JSON-encoded list of the parent event objects of the market, including their series and metadata. |
| `ready` | Boolean |  |
| `funded` | Boolean |  |
| `accepting_orders_timestamp` | String | Timestamp when the market began accepting orders, in ISO 8601 UTC. |
| `cyom` | Boolean | Create-your-own-market flag carried on the market. |
| `competitive` | Float64 | Score for how close the market's outcome prices are to even, peaking at 1 when each side is priced at 0.5 and falling to about 0.8 as one side nears certainty. |
| `approved` | Boolean | Whether the market is flagged as approved. |
| `rewards_min_size` | Int64 | Minimum order size in shares for an order to qualify for liquidity rewards (e.g., 50). |
| `rewards_max_spread` | Float64 | Maximum distance from the midpoint, in cents, for an order to qualify for liquidity rewards (e.g., 4.5). |
| `spread` | Float64 | Current bid-ask spread on the order book, in probability units. |
| `one_day_price_change` | Float64 | Change in the market price over the last day, in probability units. |
| `last_trade_price` | Float64 | Price of the most recent trade, between 0 and 1. |
| `best_bid` | Float64 | Highest current bid on the order book, between 0 and 1. |
| `best_ask` | Float64 | Lowest current ask on the order book, between 0 and 1. |
| `automatically_active` | Boolean |  |
| `clear_book_on_start` | Boolean |  |
| `manual_activation` | Boolean |  |
| `neg_risk_other` | Boolean | Whether this market is the catch-all "other" outcome of a negative-risk event. |
| `uma_resolution_statuses` | String | JSON-encoded list of the market's successive UMA resolution statuses (e.g., "proposed", "disputed"). |
| `pending_deployment` | Boolean | Whether the market is awaiting on-chain deployment. |
| `deploying` | Boolean | Whether the market is currently being deployed on-chain. |
| `deploying_timestamp` | String | Timestamp of the market's on-chain deployment, in ISO 8601 UTC. |
| `rfq_enabled` | Boolean | Whether request-for-quote trading is enabled for the market. |
| `event_start_time` | String | Start time of the underlying event, in ISO 8601 UTC. |
| `holding_rewards_enabled` | Boolean | Whether rewards for holding positions are enabled on the market. |
| `fees_enabled` | Boolean | Whether trading fees apply to the market. |
| `fee_type` | String | Name of the fee model applied to the market (e.g., "crypto_fees_v2"). |
| `version` | String | Version tag of the market record (e.g., "v1"). |
| `fee_schedule_exponent` | Int64 | Exponent parameter of the market's fee schedule formula. |
| `fee_schedule_rate` | Float64 | Rate parameter of the market's fee schedule, as a decimal fraction (e.g., 0.07). |
| `fee_schedule_taker_only` | Boolean | Whether the fee schedule charges only taker orders. |
| `fee_schedule_rebate_rate` | Float64 | Rebate rate in the market's fee schedule, as a decimal fraction such as 0.25. |
| `group_item_title` | String | Label of this market within a grouped multi-market event, such as a candidate name. |
| `group_item_threshold` | String |  |
| `neg_risk_market_id` | String | Hex-encoded identifier of the negative-risk market group this market belongs to. |
| `neg_risk_request_id` | String | Hex-encoded identifier of the negative-risk request for this market. |
| `clob_rewards` | String | JSON-encoded list of order-book liquidity reward programs for the market. Each entry carries the reward asset address, daily rate and start and end dates. |
| `one_week_price_change` | Float64 | Change in the market price over the last week, in probability units. |
| `one_month_price_change` | Float64 | Change in the market price over the last month, in probability units. |
| `one_year_price_change` | Float64 | Change in the market price over the last year, in probability units. |
| `series_color` | String | Display color assigned to the market within its series; often empty. |
| `show_gmp_series` | Boolean |  |
| `show_gmp_outcome` | Boolean |  |
| `one_hour_price_change` | Float64 | Change in the market price over the last hour, in probability units. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_gamma_markets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_gamma_markets-example}

```python
polymarket_gamma_markets(ascending='false', closed='false', limit='3', order='volume24hr')
```

## polymarket_gamma_tags

Tags used to categorize Gamma events and markets.

**Endpoint URL:** `GET https://gamma-api.polymarket.com/tags`

**Valid URL:** [https://gamma-api.polymarket.com/tags?limit=3](https://gamma-api.polymarket.com/tags?limit=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Page size. |
| `offset` | `offset` |  |  | `Y` | Row offset; offset=1 shifts the first row by one (verified 2026-10-06). |

### Returns {#polymarket_gamma_tags-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Polymarket Gamma API identifier of the tag, as a numeric string (e.g., "101867"). |
| `label` | String | Human-readable display name of the tag as entered on Polymarket, which may contain typos (e.g., "product marekt fit"). |
| `slug` | String | URL-friendly hyphenated form of the tag label (e.g., "product-marekt-fit"). |
| `created_at` | String | Timestamp when the tag record was created, as an ISO 8601 UTC string with fractional seconds (e.g., "2025-02-18T16:58:25.464578Z"). |
| `updated_at` | String | Timestamp when the tag record was last modified, as an ISO 8601 UTC string with fractional seconds (e.g., "2026-04-17T17:23:11.67487Z"). |
| `published_at` | String | Timestamp when the tag was published, as a space-separated date-time string with a UTC offset (e.g., "2024-02-28 22:13:06.246+00"); its format differs from the other timestamp columns. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_gamma_tags-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_gamma_tags-example}

```python
polymarket_gamma_tags(limit='3')
```
