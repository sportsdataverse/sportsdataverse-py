---
title: Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway)
sidebar_label: Polymarket read APIs (gamma-api, clob + the US gateway)
description: "Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Betting odds — Polymarket read APIs (gamma-api, clob + the US gateway)

`sportsdataverse.odds` — 14 endpoints.

**See also** (this API family):

- [Polymarket docs](https://docs.polymarket.com/) — gamma = market/event/tag metadata, clob = order books and prices, us = the Polymarket US exchange's markets and best bid/offer; reads are keyless, trading needs keys

## Clob

| Function | Summary |
|---|---|
| [polymarket_clob_book](polymarket/clob.md#polymarket_clob_book) | Full order book, bids and asks, for one outcome token. |
| [polymarket_clob_markets](polymarket/clob.md#polymarket_clob_markets) | Markets on the CLOB host, cursor-paged. |
| [polymarket_clob_midpoint](polymarket/clob.md#polymarket_clob_midpoint) | Midpoint between the best bid and the best ask for one outcome token. |
| [polymarket_clob_price](polymarket/clob.md#polymarket_clob_price) | Best price on one side of the book for one outcome token. |

## Gamma

| Function | Summary |
|---|---|
| [polymarket_gamma_events](polymarket/gamma.md#polymarket_gamma_events) | Events -- groups of related markets -- on the Gamma metadata host. |
| [polymarket_gamma_market](polymarket/gamma.md#polymarket_gamma_market) | One market by its Gamma id. |
| [polymarket_gamma_markets](polymarket/gamma.md#polymarket_gamma_markets) | Markets on the Gamma metadata host, orderable by volume or liquidity. |
| [polymarket_gamma_tags](polymarket/gamma.md#polymarket_gamma_tags) | Tags used to categorize Gamma events and markets. |

## Us

| Function | Summary |
|---|---|
| [polymarket_us_market_bbo](polymarket/us.md#polymarket_us_market_bbo) | Best bid and offer, last trade and volume for one Polymarket US market slug. |
| [polymarket_us_market_book](polymarket/us.md#polymarket_us_market_book) | Order book for one Polymarket US market slug, one row per bid or offer level. |
| [polymarket_us_market_by_id](polymarket/us.md#polymarket_us_market_by_id) | One Polymarket US market by its gateway id. |
| [polymarket_us_market_by_slug](polymarket/us.md#polymarket_us_market_by_slug) | One Polymarket US market by its slug. |
| [polymarket_us_market_settlement](polymarket/us.md#polymarket_us_market_settlement) | Settlement price of one Polymarket US market slug, once the market has settled. |
| [polymarket_us_markets](polymarket/us.md#polymarket_us_markets) | Markets on the Polymarket US exchange, offset-paged and filterable by active or closed. |
