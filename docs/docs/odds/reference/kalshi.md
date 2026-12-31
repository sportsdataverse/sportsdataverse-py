---
title: Betting odds — Kalshi Trade API v2 market data (api.elections.kalshi.com)
sidebar_label: Kalshi Trade API v2 market data (api.elections.kalshi.com)
description: "Betting odds — Kalshi Trade API v2 market data (api.elections.kalshi.com) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Betting odds — Kalshi Trade API v2 market data (api.elections.kalshi.com)

`sportsdataverse.odds` — 9 endpoints.

**See also** (this API family):

- [Kalshi API docs](https://docs.kalshi.com/) — market data is keyless; /portfolio and order placement need an RSA-signed KALSHI-ACCESS-KEY and are not wrapped

## kalshi_event

One event, optionally with its markets nested.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/events/{event_ticker}`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/events/KXNFLGAME-26OCT08TBDAL?with_nested_markets=true](https://api.elections.kalshi.com/trade-api/v2/events/KXNFLGAME-26OCT08TBDAL?with_nested_markets=true)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_ticker` | `event_ticker` |  | `Y` |  | Event ticker, e.g. KXNFLGAME-26OCT08TBDAL (from /events). |
| `with_nested_markets` | `with_nested_markets` |  |  | `Y` | true nests the event's markets under event.markets. |

### Returns {#kalshi_event-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `category` | String | Top-level category the exchange files the event under (e.g., "Sports"). |
| `collateral_return_type` | String |  |
| `event_ticker` | String | Exchange ticker that uniquely identifies the event. |
| `exchange_index` | Int64 |  |
| `last_updated_ts` | String | UTC timestamp of the event's last update in ISO 8601 format, with `0001-01-01T00:00:00Z` as a placeholder rather than a real date. |
| `markets` | String | JSON-encoded list of the markets listed under the event. |
| `mutually_exclusive` | Boolean | Flag for whether the event's markets are mutually exclusive, so that at most one of them can resolve Yes. |
| `series_ticker` | String | Ticker of the series the event belongs to. |
| `settlement_sources` | String | JSON-encoded list of the sources used to settle the event's markets, each with a `name` and a `url`. |
| `strike_period` | String |  |
| `sub_title` | String | Secondary headline shown under the event title. |
| `title` | String | Headline title of the event as shown on the exchange. |
| `product_metadata_competition` | String | Name of the competition the event belongs to, such as Pro Football. |
| `product_metadata_competition_scope` | String | Part of the competition the event covers, such as Game for an event on a single game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_event-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_event-example}

```python
kalshi_event(event_ticker='KXNFLGAME-26OCT08TBDAL', with_nested_markets='true')
```

## kalshi_events

Events, filterable by series and status; cursor-paged.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/events`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/events?limit=3&status=open&series_ticker=KXNFLGAME](https://api.elections.kalshi.com/trade-api/v2/events?limit=3&status=open&series_ticker=KXNFLGAME)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Rows per page (max 1000 on /markets, 200 on /events; default 100). |
| `status` | `status` |  |  | `Y` | Lifecycle filter: open, closed, settled (events also accept unopened). |
| `series_ticker` | `series_ticker` |  |  | `Y` | Series ticker, e.g. KXNFLGAME (from /series). |
| `cursor` | `cursor` |  |  | `Y` | Opaque page cursor returned in the previous page's `cursor` field (verified 2026-10-06). |

### Returns {#kalshi_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `category` | String | Top-level Kalshi category the event is listed under (e.g., "Sports"). |
| `collateral_return_type` | String |  |
| `event_ticker` | String | Kalshi ticker that uniquely identifies the event (e.g., "KXNFLGAME-26OCT08TBDAL"). |
| `exchange_index` | Int64 |  |
| `last_updated_ts` | String | Timestamp of the event record's most recent update, as an ISO 8601 UTC string with fractional seconds. |
| `mutually_exclusive` | Boolean | Whether the event's markets are mutually exclusive, so at most one of them can resolve Yes. |
| `series_ticker` | String | Ticker of the Kalshi series the event belongs to (e.g., "KXNFLGAME"). |
| `settlement_sources` | String | JSON-style list of the sources used to settle the event's markets, each with a `name` and a `url`. |
| `strike_period` | String |  |
| `sub_title` | String | Short secondary label for the event, such as abbreviated matchup and date (e.g., "TB vs DAL (Oct 8)"). |
| `title` | String | Full display title of the event (e.g., "TB Buccaneers vs DAL Cowboys"). |
| `product_metadata_competition` | String | Competition label from the event's product metadata (e.g., "Pro Football"). |
| `product_metadata_competition_scope` | String | Scope of the event within its competition, from the product metadata (e.g., "Game"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_events-example}

```python
kalshi_events(limit='3', series_ticker='KXNFLGAME', status='open')
```

## kalshi_exchange_status

Exchange and trading status.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/exchange/status`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/exchange/status](https://api.elections.kalshi.com/trade-api/v2/exchange/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#kalshi_exchange_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `exchange_active` | Boolean | Whether the exchange as a whole is currently active (true/false), as reported by the provider's exchange status endpoint (e.g., Kalshi). |
| `exchange_index_statuses` | String | JSON-encoded list of per-index status entries. Each entry carries an exchange_index number, a description (e.g., "Default"), and its own exchange_active, trading_active and intra_exchange_transfers_active flags. |
| `intra_exchange_transfers_active` | Boolean | Whether intra-exchange transfers are currently enabled across the exchange (true/false); each exchange index carries its own flag in exchange_index_statuses. |
| `trading_active` | Boolean | Whether trading is currently active on the exchange (true/false). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_exchange_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_exchange_status-example}

```python
kalshi_exchange_status()
```

## kalshi_market

One market.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/markets/{ticker}`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/markets/KXNFLGAME-26OCT08TBDAL-DAL](https://api.elections.kalshi.com/trade-api/v2/markets/KXNFLGAME-26OCT08TBDAL-DAL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `ticker` | `ticker` |  | `Y` |  | Market ticker, e.g. KXNFLGAME-26OCT08TBDAL-DAL (from /markets). |

### Returns {#kalshi_market-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `can_close_early` | Boolean | Whether the market may close before its scheduled close time, e.g. once a winner is declared. |
| `close_time` | String | Scheduled time trading in the market closes, as an ISO-8601 UTC timestamp string (e.g., "2026-10-11T00:15:00Z"). |
| `created_time` | String | Time the market was created on the exchange, as an ISO-8601 UTC timestamp string with fractional seconds. |
| `early_close_condition` | String | Plain-text statement of when the market closes early (e.g., "This market will close and expire after a winner is declared."). |
| `event_ticker` | String | Ticker of the parent event the market belongs to (e.g., "KXNFLGAME-26OCT08TBDAL"). |
| `exchange_index` | Int64 |  |
| `expected_expiration_time` | String | Time the market is expected to expire, as an ISO-8601 UTC timestamp string. |
| `expiration_time` | String | Expiration time of the market, as an ISO-8601 UTC timestamp string. |
| `expiration_value` | String |  |
| `last_price_dollars` | String | Price of the most recent trade on the Yes side, in dollars per contract as a decimal string (e.g., "0.8100"). |
| `latest_expiration_time` | String | Latest time the market can expire, as an ISO-8601 UTC timestamp string. |
| `market_type` | String | Kind of market contract (e.g., "binary"). |
| `no_ask_dollars` | String | Best (lowest) ask price for the No side, in dollars per contract as a decimal string (e.g., "0.2000"). |
| `no_bid_dollars` | String | Best (highest) bid price for the No side, in dollars per contract as a decimal string (e.g., "0.1900"). |
| `no_sub_title` | String | Short label Kalshi gives the No side of the market; it can repeat the yes_sub_title value (e.g., the team name on a team-winner market). |
| `notional_value_dollars` | String | Payout value of one contract at settlement, in dollars as a decimal string (e.g., "1.0000"). |
| `occurrence_datetime` | String | Time of the underlying occurrence the market refers to, as an ISO-8601 UTC timestamp string. |
| `open_interest_fp` | String | Number of contracts outstanding in the market, as a fixed-point decimal string (e.g., "242310.93"). |
| `open_time` | String | Time the market opened for trading, as an ISO-8601 UTC timestamp string. |
| `previous_price_dollars` | String | Yes last-trade price at an earlier reference point, in dollars, as a decimal string. |
| `previous_yes_ask_dollars` | String | Best Yes ask price as of the previous reference point, in dollars, as a decimal string. |
| `previous_yes_bid_dollars` | String | Best Yes bid price as of the previous reference point, in dollars, as a decimal string. |
| `price_level_structure` | String | Tick structure of the market's price levels (e.g., "linear_cent"). |
| `price_ranges` | String | JSON-encoded list of price ranges, each with start, end and step prices in dollars as decimal strings (e.g., 0.0000 to 1.0000 in 0.0100 steps). |
| `result` | String | Settlement result of the market; an empty string until the market is resolved. |
| `rules_primary` | String | Primary rules text stating what makes the market resolve Yes. |
| `rules_secondary` | String | Secondary rules text with additional settlement details for the market. |
| `settlement_bounds_type` | String | Settlement bounds scheme applied to the market (e.g., "default"). |
| `settlement_timer_seconds` | Int64 | Settlement timer in seconds, as reported by the API (e.g., 60). |
| `status` | String | Current trading status of the market (e.g., "active"). |
| `strike_type` | String | How the market's strike is defined (e.g., "structured"). |
| `ticker` | String | Unique ticker of the market, extending the event ticker with an outcome suffix (e.g., "KXNFLGAME-26OCT08TBDAL-DAL"). |
| `title` | String | Human-readable title of the market outcome (e.g., "Dallas wins"). |
| `updated_time` | String | Time the market record was last updated, as an ISO-8601 UTC timestamp string with fractional seconds. |
| `volume_24h_fp` | String | Contracts traded in the market over the past 24 hours, as a fixed-point decimal string. |
| `volume_fp` | String | Total contracts traded in the market over its lifetime, as a fixed-point decimal string. |
| `yes_ask_dollars` | String | Best (lowest) ask price for the Yes side, in dollars per contract as a decimal string (e.g., "0.8100"). |
| `yes_ask_size_fp` | String | Contract quantity available at the best Yes ask, as a fixed-point decimal string. |
| `yes_bid_dollars` | String | Best (highest) bid price for the Yes side, in dollars per contract as a decimal string (e.g., "0.8000"). |
| `yes_bid_size_fp` | String | Contract quantity resting at the best Yes bid, as a fixed-point decimal string. |
| `yes_sub_title` | String | Short label for the Yes side of the market, e.g. a team name. |
| `custom_strike_football_team` | String | Identifier (UUID) of the football team that the market's custom strike refers to, present on team-outcome markets. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_market-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_market-example}

```python
kalshi_market(ticker='KXNFLGAME-26OCT08TBDAL-DAL')
```

## kalshi_markets

Markets, filterable by event/series/status; cursor-paged.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/markets`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/markets?limit=3&event_ticker=KXNFLGAME-26OCT08TBDAL](https://api.elections.kalshi.com/trade-api/v2/markets?limit=3&event_ticker=KXNFLGAME-26OCT08TBDAL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Rows per page (max 1000 on /markets, 200 on /events; default 100). |
| `event_ticker` | `event_ticker` |  |  | `Y` | Event ticker, e.g. KXNFLGAME-26OCT08TBDAL (from /events). |
| `cursor` | `cursor` |  |  | `Y` | Opaque page cursor returned in the previous page's `cursor` field (verified 2026-10-06). |

### Returns {#kalshi_markets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `can_close_early` | Boolean | Whether the market may close before its scheduled close time, for example once the outcome is decided. |
| `close_time` | String | Scheduled time the market stops trading, as an ISO 8601 UTC timestamp string (e.g., "2026-10-11T00:15:00Z"). |
| `created_time` | String | Time the market was created on the exchange, as an ISO 8601 UTC timestamp string with fractional seconds. |
| `early_close_condition` | String | Plain-text statement of when the market closes early (e.g., "This market will close and expire after a winner is declared."). |
| `event_ticker` | String | Ticker of the parent event that groups this market with its sibling outcomes (e.g., "KXNFLGAME-26OCT08TBDAL"). |
| `exchange_index` | Int64 |  |
| `expected_expiration_time` | String | Time the market is expected to expire once the underlying event resolves, as an ISO 8601 UTC timestamp string. |
| `expiration_time` | String | Scheduled expiration time of the market, as an ISO 8601 UTC timestamp string. |
| `expiration_value` | String |  |
| `last_price_dollars` | String | Price of the most recent trade on the Yes side, in dollars per contract, as a decimal string (e.g., "0.8100"). |
| `latest_expiration_time` | String | Latest time the market can expire, as an ISO 8601 UTC timestamp string. |
| `market_type` | String | Contract structure of the market (e.g., "binary"). |
| `no_ask_dollars` | String | Best (lowest) ask price for a No contract, in dollars, as a decimal string. |
| `no_bid_dollars` | String | Best (highest) bid price for a No contract, in dollars, as a decimal string. |
| `no_sub_title` | String | Short label for the No side of the market (e.g., "Dallas"). |
| `notional_value_dollars` | String | Payout value of one contract at settlement, in dollars, as a decimal string (e.g., "1.0000"). |
| `occurrence_datetime` | String | Time Kalshi assigns to the market's underlying occurrence, as an ISO 8601 UTC timestamp string; on game markets it can equal expected_expiration_time rather than the scheduled start. |
| `open_interest_fp` | String | Number of contracts currently outstanding, as a decimal string with fractional contracts allowed. |
| `open_time` | String | Time the market opened for trading, as an ISO 8601 UTC timestamp string. |
| `previous_price_dollars` | String | Yes last-trade price at an earlier reference point, in dollars, as a decimal string. |
| `previous_yes_ask_dollars` | String | Best Yes ask price as of the previous reference point, in dollars, as a decimal string. |
| `previous_yes_bid_dollars` | String | Best Yes bid price as of the previous reference point, in dollars, as a decimal string. |
| `price_level_structure` | String | Tick-size scheme used for quoting prices in the market (e.g., "linear_cent"). |
| `price_ranges` | String | JSON-encoded list of price bands, each with start, end and step values in dollars, defining the allowed price increments. |
| `result` | String |  |
| `rules_primary` | String | Primary settlement rule text describing what makes the market resolve Yes. |
| `rules_secondary` | String | Supplementary settlement rule text clarifying edge cases such as postponements or which outcome the market refers to. |
| `settlement_bounds_type` | String | Settlement bounds scheme applied to the market (e.g., "default"). |
| `settlement_timer_seconds` | Int64 | Settlement timer in seconds, as reported by the API (e.g., 60). |
| `status` | String | Current lifecycle status of the market (e.g., "active"). |
| `strike_type` | String | How the market's strike is defined (e.g., "structured" for a strike tied to a specific entity such as a team). |
| `ticker` | String | Unique ticker of the individual market, formed from the event ticker plus an outcome suffix (e.g., "KXNFLGAME-26OCT08TBDAL-DAL"). |
| `title` | String | Human-readable title of the market's Yes outcome (e.g., "Dallas wins"). |
| `updated_time` | String | Time the market record was last updated, as an ISO 8601 UTC timestamp string with fractional seconds. |
| `volume_24h_fp` | String | Contracts traded over the last 24 hours, as a decimal string with fractional contracts allowed. |
| `volume_fp` | String | Total contracts traded over the market's lifetime, as a decimal string with fractional contracts allowed. |
| `yes_ask_dollars` | String | Best (lowest) ask price for a Yes contract, in dollars, as a decimal string (e.g., "0.8100"). |
| `yes_ask_size_fp` | String | Number of contracts available at the best Yes ask price, as a decimal string. |
| `yes_bid_dollars` | String | Best (highest) bid price for a Yes contract, in dollars, as a decimal string (e.g., "0.8000"). |
| `yes_bid_size_fp` | String | Number of contracts wanted at the best Yes bid price, as a decimal string. |
| `yes_sub_title` | String | Short label for the Yes side of the market (e.g., "Dallas"). |
| `custom_strike_football_team` | String | UUID of the football team the structured strike refers to, as reported by the API. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_markets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_markets-example}

```python
kalshi_markets(event_ticker='KXNFLGAME-26OCT08TBDAL', limit='3')
```

## kalshi_orderbook

Order book of a market (fixed-point dollar levels).

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/markets/{ticker}/orderbook`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/markets/KXNFLGAME-26OCT08TBDAL-DAL/orderbook?depth=3](https://api.elections.kalshi.com/trade-api/v2/markets/KXNFLGAME-26OCT08TBDAL-DAL/orderbook?depth=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `ticker` | `ticker` |  | `Y` |  | Market ticker, e.g. KXNFLGAME-26OCT08TBDAL-DAL (from /markets). |
| `depth` | `depth` |  |  | `Y` | Price levels per side (omit for the full book). |

### Returns {#kalshi_orderbook-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `side` | String | Side of the market the price level belongs to, either `yes` or `no`. |
| `price` | String | Price of the order book level in dollars, as a fixed-point string with four decimals such as 0.7800. |
| `size` | String | Quantity resting at the price level on that side of the book, as a decimal string such as 45938.68. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_orderbook-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_orderbook-example}

```python
kalshi_orderbook(depth='3', ticker='KXNFLGAME-26OCT08TBDAL-DAL')
```

## kalshi_series

One series.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/series/{series_ticker}`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/series/KXNFLGAME](https://api.elections.kalshi.com/trade-api/v2/series/KXNFLGAME)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `series_ticker` | `series_ticker` |  | `Y` |  | Series ticker, e.g. KXNFLGAME (from /series). |

### Returns {#kalshi_series-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `additional_prohibitions` | String | JSON-encoded list of extra trading restrictions attached to the series, written as text statements (e.g., barring current players, coaches and staff of the league from trading). |
| `categories` | String | JSON-encoded list of the Kalshi category labels the series is filed under (e.g., ["Sports"]). |
| `category` | String | Primary Kalshi category label for the series (e.g., "Sports"). |
| `contract_terms_url` | String | URL of the PDF holding the series' contract terms on Kalshi's asset host. |
| `contract_url` | String | URL of the regulatory product-certification PDF for the series' contract. |
| `exchange_index` | Int64 |  |
| `fee_multiplier` | Int64 | Multiplier Kalshi applies to the series' trading fee calculation (e.g., 1). |
| `fee_type` | String | Fee schedule model applied to trades in the series (e.g., "quadratic_with_maker_fees"). |
| `frequency` | String | Cadence label for the series (e.g., "custom"). |
| `last_updated_ts` | String | ISO 8601 UTC timestamp of the last update to the series record (e.g., "2026-09-30T21:38:16.589836Z"). |
| `settlement_sources` | String | JSON-encoded list of settlement sources for the series, each with a name and url (e.g., "the Governing League"). |
| `tags` | String | JSON-encoded list of topic tags attached to the series (e.g., ["Football"]). |
| `ticker` | String | Kalshi series ticker that identifies the series and prefixes its event tickers (e.g., "KXNFLGAME"). |
| `title` | String | Human-readable title of the series (e.g., "NFL Game"). |
| `product_metadata_scope` | String | Scope of the series' markets from the product metadata (e.g., "Game"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_series-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_series-example}

```python
kalshi_series(series_ticker='KXNFLGAME')
```

## kalshi_series_list

Series (market families) in a category; the whole category in one body.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/series`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/series?category=Sports](https://api.elections.kalshi.com/trade-api/v2/series?category=Sports)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `category` | `category` |  |  | `Y` | Series category, e.g. Sports. |

### Returns {#kalshi_series_list-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `additional_prohibitions` | String | JSON-encoded list of extra trading prohibitions attached to the series, each a text statement naming who may not trade (e.g., current players, coaches and staff of the organization). |
| `categories` | String | JSON-encoded list of category labels assigned to the series (e.g., ["Sports"]). |
| `category` | String | Primary category label under which the series is listed on the exchange (e.g., "Sports"). |
| `contract_terms_url` | String | URL of the PDF holding the series' contract terms. |
| `contract_url` | String | URL of the PDF holding the series' regulatory product certification. |
| `exchange_index` | Int64 |  |
| `fee_multiplier` | Int64 | Multiplier applied to the series' trading fee calculation (e.g., 1). |
| `fee_type` | String | Name of the fee schedule applied to trades in the series (e.g., "quadratic"). |
| `frequency` | String | How often markets in the series recur (e.g., "one_off" for a single non-recurring event). |
| `last_updated_ts` | String | UTC timestamp of the series record's last update, as an ISO 8601 string with fractional seconds. |
| `settlement_sources` | String | JSON-encoded list of the sources used to settle the series' markets, each with a name and url (e.g., Fox Sports). |
| `tags` | String | JSON-encoded list of topic tags attached to the series (e.g., ["Basketball"]). |
| `ticker` | String | Exchange ticker that uniquely identifies the series (e.g., "KXWNBADRAFTTOP5"). |
| `title` | String | Human-readable title of the series (e.g., "WNBA Draft Top 5"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_series_list-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_series_list-example}

```python
kalshi_series_list(category='Sports')
```

## kalshi_trades

Public trades, filterable by market; cursor-paged.

**Endpoint URL:** `GET https://api.elections.kalshi.com/trade-api/v2/markets/trades`

**Valid URL:** [https://api.elections.kalshi.com/trade-api/v2/markets/trades?limit=3&ticker=KXNFLGAME-26OCT08TBDAL-DAL](https://api.elections.kalshi.com/trade-api/v2/markets/trades?limit=3&ticker=KXNFLGAME-26OCT08TBDAL-DAL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Rows per page (max 1000 on /markets, 200 on /events; default 100). |
| `ticker` | `ticker` |  |  | `Y` | Market ticker, e.g. KXNFLGAME-26OCT08TBDAL-DAL (from /markets). |
| `cursor` | `cursor` |  |  | `Y` | Opaque page cursor returned in the previous page's `cursor` field (verified 2026-10-06). |

### Returns {#kalshi_trades-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `count_fp` | String | Number of contracts exchanged in the trade, as a fixed-point decimal string (e.g., "1.00"). |
| `created_time` | String | Timestamp when the trade executed, as an ISO 8601 UTC string with fractional seconds (e.g., "2026-10-06T06:38:16.55614Z"). |
| `is_block_trade` | Boolean | True when the trade was a block trade. |
| `no_price_dollars` | String | Price paid per No contract in the trade, in dollars as a fixed-point decimal string (e.g., "0.1900"); it complements the Yes price to $1. |
| `taker_book_side` | String | Order book side of the taker in the trade, `bid` or `ask`; `bid` goes with a `yes` taker and `ask` with a `no` taker. |
| `taker_outcome_side` | String | Outcome side the taker took in the trade, `yes` or `no`. |
| `taker_side` | String | Side the taker took in the trade, "yes" or "no". |
| `ticker` | String | Ticker of the market the trade occurred in, e.g. "KXNFLGAME-26OCT08TBDAL-DAL". |
| `trade_id` | String | Unique identifier of the trade, as a UUID string. |
| `yes_price_dollars` | String | Price paid per Yes contract in the trade, in dollars as a fixed-point decimal string (e.g., "0.8100"); it complements the No price to $1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#kalshi_trades-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Kalshi answered 404 (unknown series, event or market ticker). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#kalshi_trades-example}

```python
kalshi_trades(limit='3', ticker='KXNFLGAME-26OCT08TBDAL-DAL')
```
