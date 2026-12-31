---
title: "Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — Clob"
sidebar_label: "Clob"
sidebar_position: 1
description: "Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — Clob — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — Clob

**See also** (this API family):

- [Polymarket docs](https://docs.polymarket.com/) — gamma = market/event/tag metadata, clob = order books and prices, us = the Polymarket US exchange's markets and best bid/offer; reads are keyless, trading needs keys

## polymarket_clob_book

Full order book, bids and asks, for one outcome token.

**Endpoint URL:** `GET https://clob.polymarket.com/book`

**Valid URL:** [https://clob.polymarket.com/book?token_id=14940935985254400645996902276818598247231942791302218826999289776538227075176](https://clob.polymarket.com/book?token_id=14940935985254400645996902276818598247231942791302218826999289776538227075176)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `token_id` | `token_id` |  | `Y` |  | Required. CLOB token id (uint256 as a decimal string) = one entry of a Gamma market's clobTokenIds. |

### Returns {#polymarket_clob_book-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `market` | String | Condition ID of the market the order book belongs to, as a 0x-prefixed hex string. |
| `asset_id` | String | Token ID of the outcome token whose order book this is, as a long decimal string. |
| `timestamp` | String | Time the order book snapshot was taken, as Unix epoch milliseconds stored as a string (e.g., "1791268820194"). |
| `hash` | String | Hex hash identifying this order book snapshot, as a string. |
| `min_order_size` | String | Minimum order size accepted for the token, stored as a string (e.g., "5"). |
| `tick_size` | String | Minimum price increment for orders on the token, stored as a string (e.g., "0.001"). |
| `neg_risk` | Boolean | Whether the market is a negative-risk market, as a boolean. |
| `last_trade_price` | String | Price of the most recent trade in the token, as a probability between 0 and 1 stored as a string (e.g., "0.022"). |
| `side` | String | Side of the order book the price level sits on, either `bid` for buy orders or `ask` for sell orders. |
| `price` | String | Price of this order book level, as a probability between 0 and 1 stored as a string (e.g., "0.001"). |
| `size` | String | Order quantity resting at this price level, stored as a string (e.g., "1187335.29"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_clob_book-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_clob_book-example}

```python
polymarket_clob_book(token_id='14940935985254400645996902276818598247231942791302218826999289776538227075176')
```

## polymarket_clob_markets

Markets on the CLOB host, cursor-paged.

**Endpoint URL:** `GET https://clob.polymarket.com/markets`

**Valid URL:** [https://clob.polymarket.com/markets?next_cursor=MA%3D%3D](https://clob.polymarket.com/markets?next_cursor=MA%3D%3D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `next_cursor` | `next_cursor` |  |  | `Y` | Page cursor from the previous response; MA== (base64 0) or empty is the first page, LTE= means no more pages. |

### Returns {#polymarket_clob_markets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `enable_order_book` | Boolean | Whether order book trading is enabled for the market. |
| `active` | Boolean | Whether the market is flagged as active on the exchange. |
| `closed` | Boolean | Whether the market has closed to trading. |
| `archived` | Boolean | Whether the market has been archived. |
| `accepting_orders` | Boolean | Whether the order book is currently accepting new orders for the market. |
| `accepting_order_timestamp` | String |  |
| `minimum_order_size` | Int64 | Smallest order size the market accepts (e.g., 5). |
| `minimum_tick_size` | Float64 | Smallest price increment allowed for orders, as a fraction of the $1 payout (e.g., 0.01). |
| `condition_id` | String | Hex-encoded on-chain condition identifier of the market, the primary key used to query its order book and trades. |
| `question_id` | String | Question identifier for the market; can be an empty string. |
| `question` | String | Full text of the question the market asks and resolves on. |
| `description` | String | Long-form market description, typically explaining how the market resolves. |
| `market_slug` | String | URL slug identifying the market on the Polymarket site. |
| `end_date_iso` | String | Scheduled end or resolution date of the market as an ISO 8601 UTC timestamp. |
| `game_start_time` | String | Scheduled start time of the underlying game for sports markets; null for markets not tied to a game. |
| `seconds_delay` | Int64 |  |
| `fpmm` | String | Address of the market's market-maker contract, as a hex string. |
| `maker_base_fee` | Int64 | Base fee applied to maker orders, as an integer in the provider's units. |
| `taker_base_fee` | Int64 | Base fee applied to taker orders, as an integer in the provider's units. |
| `notifications_enabled` | Boolean | Whether notifications are enabled for the market. |
| `neg_risk` | Boolean | Whether the market belongs to a negative-risk group, a multi-outcome event whose mutually exclusive markets are linked. |
| `neg_risk_market_id` | String | Identifier of the negative-risk market group this market belongs to; empty string when the market is not part of a negative-risk group. |
| `neg_risk_request_id` | String |  |
| `icon` | String | URL of the market's icon image. |
| `image` | String | URL of the market's main image. |
| `is_50_50_outcome` | Boolean |  |
| `tokens` | String | JSON-encoded list of the market's outcome tokens, each with its token_id, outcome label (e.g., "Yes"), price and winner flag. |
| `tags` | String | JSON-encoded list of the category tag labels attached to the market (e.g., "All"). |
| `version` | String | Version label carried on the market record (e.g., "v1"). |
| `rewards_rates` | String |  |
| `rewards_min_size` | Int64 |  |
| `rewards_max_spread` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_clob_markets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_clob_markets-example}

```python
polymarket_clob_markets(next_cursor='MA==')
```

## polymarket_clob_midpoint

Midpoint between the best bid and the best ask for one outcome token.

**Endpoint URL:** `GET https://clob.polymarket.com/midpoint`

**Valid URL:** [https://clob.polymarket.com/midpoint?token_id=14940935985254400645996902276818598247231942791302218826999289776538227075176](https://clob.polymarket.com/midpoint?token_id=14940935985254400645996902276818598247231942791302218826999289776538227075176)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `token_id` | `token_id` |  | `Y` |  | Required. CLOB token id (uint256 as a decimal string) = one entry of a Gamma market's clobTokenIds. |

### Returns {#polymarket_clob_midpoint-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `mid` | String | Midpoint price for the outcome token, returned as a decimal string (e.g., "0.0215"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_clob_midpoint-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_clob_midpoint-example}

```python
polymarket_clob_midpoint(token_id='14940935985254400645996902276818598247231942791302218826999289776538227075176')
```

## polymarket_clob_price

Best price on one side of the book for one outcome token.

**Endpoint URL:** `GET https://clob.polymarket.com/price`

**Valid URL:** [https://clob.polymarket.com/price?token_id=14940935985254400645996902276818598247231942791302218826999289776538227075176&side=buy](https://clob.polymarket.com/price?token_id=14940935985254400645996902276818598247231942791302218826999289776538227075176&side=buy)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `token_id` | `token_id` |  | `Y` |  | Required. CLOB token id (uint256 as a decimal string) = one entry of a Gamma market's clobTokenIds. |
| `side` | `side` |  | `Y` |  | Required. buy or sell. |

### Returns {#polymarket_clob_price-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `price` | String | Quoted CLOB price for the requested outcome token, returned as a decimal string (e.g., "0.021"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#polymarket_clob_price-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Polymarket answered 404 (unknown market id, token id or market slug, or a Polymarket US market that has not settled yet). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#polymarket_clob_price-example}

```python
polymarket_clob_price(side='buy', token_id='14940935985254400645996902276818598247231942791302218826999289776538227075176')
```
