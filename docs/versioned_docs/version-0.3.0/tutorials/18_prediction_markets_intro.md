---
title: Prediction markets tutorial
description: "A sportsbook quotes odds. A prediction market quotes a price: a contract that pays $1 if Seattle wins and costs $0.62 says Seattle wins 62% of the time."
sidebar_label: Prediction markets
sidebar_position: 18
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/18_prediction_markets_intro.ipynb
---

# 📈 Prediction markets: Kalshi and Polymarket

> This page is the executed notebook [`18_prediction_markets_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/18_prediction_markets_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/18_prediction_markets_intro.ipynb) to run it yourself.

A sportsbook quotes odds. A prediction market quotes a price: a contract that pays $1 if Seattle wins and costs $0.62 says
Seattle wins 62% of the time. `sportsdataverse.odds` reads the public prices, order books and trades of the two biggest markets,
[Kalshi](https://kalshi.com) and [Polymarket](https://polymarket.com). No account or key needed, and nothing here places an order.

It ends with a [recipe](#recipe-sportsbook-or-prediction-market): you like a team on Sunday, so find out which of the two pays
you more if you are right.

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| Is Kalshi open right now? | [`kalshi_exchange_status`](../odds/reference/kalshi.md#kalshi_exchange_status) |
| What kinds of market Kalshi has | [`kalshi_series_list`](../odds/reference/kalshi.md#kalshi_series_list) |
| The games in one of them | [`kalshi_events`](../odds/reference/kalshi.md#kalshi_events) |
| Prices | [`kalshi_markets`](../odds/reference/kalshi.md#kalshi_markets) |
| Who is waiting to buy and sell | [`kalshi_orderbook`](../odds/reference/kalshi.md#kalshi_orderbook), [`kalshi_book_quotes`](../odds/reference/additional.md#kalshi_book_quotes) |
| What a bigger order would really cost | [`kalshi_fill_price`](../odds/reference/additional.md#kalshi_fill_price) |
| Trades | [`kalshi_trades`](../odds/reference/kalshi.md#kalshi_trades) |
| Polymarket's events and markets | [`polymarket_gamma_events`](../odds/reference/polymarket/gamma.md#polymarket_gamma_events), [`polymarket_gamma_markets`](../odds/reference/polymarket/gamma.md#polymarket_gamma_markets) |
| Polymarket's current price | [`polymarket_clob_midpoint`](../odds/reference/polymarket/clob.md#polymarket_clob_midpoint) |


```python
import json

import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import nfl, odds
```

## Kalshi

Kalshi files its markets on three levels: a series is a kind of market ("Professional Football Game"), an event is one game, and
a market is one contract on it. There are thousands of sports series. The ones for single games end in `GAME`:


```python
odds.kalshi_exchange_status()
```




    shape: (1, 4)
    ┌─────────────────┬───────────────────────────────┬───────────────────────────────┬────────────────┐
    │ exchange_active ┆ exchange_index_statuses       ┆ intra_exchange_transfers_acti ┆ trading_active │
    │ ---             ┆ ---                           ┆ v…                            ┆ ---            │
    │ bool            ┆ str                           ┆ ---                           ┆ bool           │
    │                 ┆                               ┆ bool                          ┆                │
    ╞═════════════════╪═══════════════════════════════╪═══════════════════════════════╪════════════════╡
    │ true            ┆ [{"description": "Default",   ┆ true                          ┆ true           │
    │                 ┆ "e…                           ┆                               ┆                │
    └─────────────────┴───────────────────────────────┴───────────────────────────────┴────────────────┘




```python
series = odds.kalshi_series_list(category="Sports")
print(len(series), "sports series")
series.filter(pl.col("ticker").is_in(["KXNFLGAME", "KXNBAGAME", "KXNHLGAME", "KXMLBGAME", "KXNCAAMBGAME"])).select(
    "ticker", "title"
)
```

    4497 sports series





    shape: (5, 2)
    ┌──────────────┬───────────────────────────────┐
    │ ticker       ┆ title                         │
    │ ---          ┆ ---                           │
    │ str          ┆ str                           │
    ╞══════════════╪═══════════════════════════════╡
    │ KXNHLGAME    ┆ NHL Game                      │
    │ KXNFLGAME    ┆ NFL Game                      │
    │ KXNCAAMBGAME ┆ Men's College Basketball Game │
    │ KXNBAGAME    ┆ NBA Game                      │
    │ KXMLBGAME    ┆ Professional Baseball Game    │
    └──────────────┴───────────────────────────────┘



### One game

Take the first league with a game on offer today, and then its first game. There is one market per team. `yes_ask_dollars` is
what a contract costs right now, and `yes_bid_dollars` is what you would get for one.


```python
for league in ["KXNFLGAME", "KXNBAGAME", "KXNHLGAME", "KXMLBGAME"]:
    events = odds.kalshi_events(limit="10", status="open", series_ticker=league)
    if len(events):
        break
markets = odds.kalshi_markets(event_ticker=events["event_ticker"][0])
print(events["title"][0])
markets.select("ticker", "yes_bid_dollars", "yes_ask_dollars", "last_price_dollars", "volume_fp")
```

    New York G vs Detroit





    shape: (2, 5)
    ┌────────────────────────────┬─────────────────┬─────────────────┬────────────────────┬────────────┐
    │ ticker                     ┆ yes_bid_dollars ┆ yes_ask_dollars ┆ last_price_dollars ┆ volume_fp  │
    │ ---                        ┆ ---             ┆ ---             ┆ ---                ┆ ---        │
    │ str                        ┆ str             ┆ str             ┆ str                ┆ str        │
    ╞════════════════════════════╪═════════════════╪═════════════════╪════════════════════╪════════════╡
    │ KXNFLGAME-26DEC28NYGDET-NY ┆ 0.2600          ┆ 0.2700          ┆ 0.2700             ┆ 1669103.85 │
    │ G                          ┆                 ┆                 ┆                    ┆            │
    │ KXNFLGAME-26DEC28NYGDET-DE ┆ 0.7300          ┆ 0.7400          ┆ 0.7400             ┆ 1536340.79 │
    │ T                          ┆                 ┆                 ┆                    ┆            │
    └────────────────────────────┴─────────────────┴─────────────────┴────────────────────┴────────────┘



### The order book

Kalshi's book lists bids only, for yes and for no. A bid of $0.40 for no is the same as an offer to sell yes at $0.60, and
`kalshi_book_quotes` turns it around for you, best price first:


```python
ticker = markets["ticker"][0]
book = odds.kalshi_orderbook(ticker)
quotes = odds.kalshi_book_quotes(book).filter(pl.col("side") == "yes")
quotes.filter(pl.col("level") <= 3)
```




    shape: (6, 6)
    ┌──────┬───────┬───────┬───────┬───────────┬───────────┐
    │ side ┆ quote ┆ level ┆ price ┆ size      ┆ cum_size  │
    │ ---  ┆ ---   ┆ ---   ┆ ---   ┆ ---       ┆ ---       │
    │ str  ┆ str   ┆ i32   ┆ f64   ┆ f64       ┆ f64       │
    ╞══════╪═══════╪═══════╪═══════╪═══════════╪═══════════╡
    │ yes  ┆ ask   ┆ 1     ┆ 0.27  ┆ 6827577.3 ┆ 6827577.3 │
    │ yes  ┆ ask   ┆ 2     ┆ 0.28  ┆ 3.7657e6  ┆ 1.0593e7  │
    │ yes  ┆ ask   ┆ 3     ┆ 0.29  ┆ 2.8197e6  ┆ 1.3413e7  │
    │ yes  ┆ bid   ┆ 1     ┆ 0.26  ┆ 352729.39 ┆ 352729.39 │
    │ yes  ┆ bid   ┆ 2     ┆ 0.25  ┆ 191937.32 ┆ 544666.71 │
    │ yes  ┆ bid   ┆ 3     ┆ 0.24  ┆ 447166.87 ┆ 991833.58 │
    └──────┴───────┴───────┴───────┴───────────┴───────────┘




```python
fig, ax = plt.subplots(figsize=(8, 3.5))
for quote, color, label in [("bid", "#1b7f4b", "want to buy"), ("ask", "#d1495b", "want to sell")]:
    side = quotes.filter(pl.col("quote") == quote)
    ax.step(side["price"], side["cum_size"], where="post", color=color)
    ax.fill_between(side["price"], side["cum_size"], step="post", color=color, alpha=0.3, label=label)
ax.set_yscale("log")
ax.set_xlabel("price of a yes contract ($)")
ax.set_ylabel("contracts, added up (log scale)")
ax.set_title(ticker, loc="left")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](18_prediction_markets_intro_files/18_prediction_markets_intro_10_0.png)



The best price is only good for as many contracts as are offered there. `kalshi_fill_price` works through the book for the size
you want. `slippage` is how much worse the average gets:


```python
pl.concat([odds.kalshi_fill_price(book, size) for size in (100, 10_000, 1_000_000)]).select(
    "size_requested", "size_filled", "best_price", "avg_price", "slippage", "cost"
)
```




    shape: (3, 6)
    ┌────────────────┬─────────────┬────────────┬───────────┬──────────┬──────────┐
    │ size_requested ┆ size_filled ┆ best_price ┆ avg_price ┆ slippage ┆ cost     │
    │ ---            ┆ ---         ┆ ---        ┆ ---       ┆ ---      ┆ ---      │
    │ f64            ┆ f64         ┆ f64        ┆ f64       ┆ f64      ┆ f64      │
    ╞════════════════╪═════════════╪════════════╪═══════════╪══════════╪══════════╡
    │ 100.0          ┆ 100.0       ┆ 0.27       ┆ 0.27      ┆ 0.0      ┆ 27.0     │
    │ 10000.0        ┆ 10000.0     ┆ 0.27       ┆ 0.27      ┆ 0.0      ┆ 2700.0   │
    │ 1e6            ┆ 1e6         ┆ 0.27       ┆ 0.27      ┆ 0.0      ┆ 270000.0 │
    └────────────────┴─────────────┴────────────┴───────────┴──────────┴──────────┘



And the latest trades:


```python
odds.kalshi_trades(limit="5", ticker=ticker).select("created_time", "yes_price_dollars", "count_fp", "taker_side")
```




    shape: (5, 4)
    ┌─────────────────────────────┬───────────────────┬──────────┬────────────┐
    │ created_time                ┆ yes_price_dollars ┆ count_fp ┆ taker_side │
    │ ---                         ┆ ---               ┆ ---      ┆ ---        │
    │ str                         ┆ str               ┆ str      ┆ str        │
    ╞═════════════════════════════╪═══════════════════╪══════════╪════════════╡
    │ 2026-12-28T23:20:48.666079Z ┆ 0.2700            ┆ 52.85    ┆ yes        │
    │ 2026-12-28T23:20:48.430578Z ┆ 0.2700            ┆ 17.61    ┆ yes        │
    │ 2026-12-28T23:20:48.062386Z ┆ 0.2700            ┆ 88.09    ┆ yes        │
    │ 2026-12-28T23:20:47.44503Z  ┆ 0.2700            ┆ 17.61    ┆ yes        │
    │ 2026-12-28T23:20:46.872019Z ┆ 0.2700            ┆ 17.61    ┆ yes        │
    └─────────────────────────────┴───────────────────┴──────────┴────────────┘



[`join_espn_kalshi`](../odds/reference/additional.md#join_espn_kalshi) and
[`join_espn_polymarket`](../odds/reference/additional.md#join_espn_polymarket) match NFL, NBA and NHL markets to ESPN's games.

## Polymarket

Polymarket has a catalog, called Gamma, and an order book, called the CLOB. Start with the catalog. Volume is in dollars:


```python
events = odds.polymarket_gamma_events(
    limit="8", closed="false", tag_slug="sports", params={"order": "volume", "ascending": "false"}
)
events.select("title", (pl.col("volume").cast(pl.Float64) / 1e6).round(1).alias("volume_millions"))
```




    shape: (8, 2)
    ┌─────────────────────────────────┬─────────────────┐
    │ title                           ┆ volume_millions │
    │ ---                             ┆ ---             │
    │ str                             ┆ f64             │
    ╞═════════════════════════════════╪═════════════════╡
    │ UEFA Champions League: 2027 Ch… ┆ 86.0            │
    │ Pro Football: 2027 Champion     ┆ 79.2            │
    │ NBA: 2027 Champion              ┆ 52.0            │
    │ EPL: 2027 Champion              ┆ 30.4            │
    │ LALIGA: 2027 Champion           ┆ 10.1            │
    │ NBA: 2026-27 Rookie of the Yea… ┆ 8.5             │
    │ Pro Football: 2027 NFC Champio… ┆ 6.8             │
    │ Pro Football: 2027 AFC Champio… ┆ 4.3             │
    └─────────────────────────────────┴─────────────────┘



An event holds one or more markets, each a single question. Below is the sports market with the most trading, sports being tag
1. Every market lists its outcomes and their prices as text. `json.loads` turns them back into lists, and `clob_token_ids` holds the
id of each outcome in the order book:


```python
market = odds.polymarket_gamma_markets(
    limit="1", closed="false", order="volumeNum", ascending="false", params={"tag_id": "1"}
).row(0, named=True)
print(market["question"])
dict(zip(json.loads(market["outcomes"]), json.loads(market["outcome_prices"])))
```

    Will Shakhtar Donetsk win the 2026-27 UEFA Champions League Championship?





    {'Yes': '0.0005', 'No': '0.9995'}




```python
odds.polymarket_clob_midpoint(json.loads(market["clob_token_ids"])[0])
```




    shape: (1, 1)
    ┌────────┐
    │ mid    │
    │ ---    │
    │ str    │
    ╞════════╡
    │ 0.0005 │
    └────────┘



## Recipe: sportsbook or prediction market?

**The brief:** you like a team this Sunday, and you have an account at a sportsbook and one at Kalshi. The same $100 on the same
team pays a different amount at each. Is one of them always better, or does it depend on the game?

### 1. Get the data

Kalshi keeps settled games for about two months, so prices have to be collected as the season goes. This file has the last trade
before kickoff for all 131 NFL games from October 22 to December 21, 2026. It was made with `kalshi_markets` and
`kalshi_trades`, like this:

```python
markets = odds.kalshi_markets(limit="1000", params={"series_ticker": "KXNFLGAME", "status": "settled"})
last = odds.kalshi_trades(limit="1", ticker=ticker, params={"max_ts": kickoff_in_unix_seconds})
```

The sportsbook side is the closing moneyline in the [nflverse schedule](03_nfl_intro.md).


```python
PRICES = "https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/data/kalshi_nfl_kickoff_2026.csv"
kalshi = pl.read_csv(PRICES)

schedule = nfl.load_nfl_schedule([2026])
moneylines = pl.concat(
    [schedule.select("game_id", team=f"{side}_team", moneyline=f"{side}_moneyline") for side in ("home", "away")]
)
prices = kalshi.join(moneylines, on=["game_id", "team"]).sort("gameday", "game_id")
print(f"{len(prices)} teams in {prices['game_id'].n_unique()} games")
prices.head(4)
```

    262 teams in 131 games





    shape: (4, 5)
    ┌─────────────────┬────────────┬──────┬───────┬───────────┐
    │ game_id         ┆ gameday    ┆ team ┆ price ┆ moneyline │
    │ ---             ┆ ---        ┆ ---  ┆ ---   ┆ ---       │
    │ str             ┆ str        ┆ str  ┆ f64   ┆ i32       │
    ╞═════════════════╪════════════╪══════╪═══════╪═══════════╡
    │ 2026_07_NE_CHI  ┆ 2026-10-22 ┆ CHI  ┆ 0.6   ┆ -155      │
    │ 2026_07_NE_CHI  ┆ 2026-10-22 ┆ NE   ┆ 0.41  ┆ 130       │
    │ 2026_07_CIN_BAL ┆ 2026-10-25 ┆ CIN  ┆ 0.61  ┆ -162      │
    │ 2026_07_CIN_BAL ┆ 2026-10-25 ┆ BAL  ┆ 0.4   ┆ 136       │
    └─────────────────┴────────────┴──────┴───────┴───────────┘



### 2. Put both in the same units

Ask what it costs, at each place, to win $1 in total. A moneyline of −150 means risking 150 to get back 250, so $0.60. Kalshi
adds a fee on top of the price: [7 cents x price x (1 − price)](https://kalshi.com/docs/kalshi-fee-schedule.pdf) for each contract
you take from the book.


```python
line, price = pl.col("moneyline"), pl.col("price")
prices = prices.with_columns(
    book_cost=pl.when(line < 0).then(-line / (100 - line)).otherwise(100 / (100 + line)),
    kalshi_cost=price + 0.07 * price * (1 - price),
).with_columns(kalshi_pays_more=100 * (pl.col("book_cost") / pl.col("kalshi_cost") - 1))

prices.group_by("game_id").agg(pl.col("price", "book_cost", "kalshi_cost").sum()).select(
    pl.col("price", "book_cost", "kalshi_cost").mean().round(3)
)
```




    shape: (1, 3)
    ┌───────┬───────────┬─────────────┐
    │ price ┆ book_cost ┆ kalshi_cost │
    │ ---   ┆ ---       ┆ ---         │
    │ f64   ┆ f64       ┆ f64         │
    ╞═══════╪═══════════╪═════════════╡
    │ 1.011 ┆ 1.042     ┆ 1.039       │
    └───────┴───────────┴─────────────┘



That is the average cost of backing both teams, which always pays exactly $1. Everything over $1 is what the house keeps.
Before the fee, Kalshi keeps almost nothing. After it, the two are close.

### 3. So does it matter?

It does for one kind of game. Split the teams by how likely the sportsbook thought they were:


```python
GROUPS = ["Underdogs", "Favorites up to 80%", "Heavy favorites, 80% and up"]
prices = prices.with_columns(
    group=pl.when(pl.col("book_cost") < 0.5)
    .then(pl.lit(GROUPS[0]))
    .when(pl.col("book_cost") < 0.8)
    .then(pl.lit(GROUPS[1]))
    .otherwise(pl.lit(GROUPS[2]))
)


def compare(*by):
    more = pl.col("kalshi_pays_more")
    return prices.group_by(*by).agg(
        teams=pl.len(),
        kalshi_pays_more=more.mean().round(2),
        give_or_take=(more.std() / pl.len().sqrt()).round(2),
        kalshi_was_better=(more > 0).mean().round(2),
    )


compare("group").sort(pl.col("group").replace_strict(GROUPS, range(3)))
```




    shape: (3, 5)
    ┌─────────────────────────────┬───────┬──────────────────┬──────────────┬───────────────────┐
    │ group                       ┆ teams ┆ kalshi_pays_more ┆ give_or_take ┆ kalshi_was_better │
    │ ---                         ┆ ---   ┆ ---              ┆ ---          ┆ ---               │
    │ str                         ┆ u32   ┆ f64              ┆ f64          ┆ f64               │
    ╞═════════════════════════════╪═══════╪══════════════════╪══════════════╪═══════════════════╡
    │ Underdogs                   ┆ 126   ┆ -0.2             ┆ 0.36         ┆ 0.43              │
    │ Favorites up to 80%         ┆ 109   ┆ -0.0             ┆ 0.15         ┆ 0.5               │
    │ Heavy favorites, 80% and up ┆ 27    ┆ 1.74             ┆ 0.21         ┆ 0.93              │
    └─────────────────────────────┴───────┴──────────────────┴──────────────┴───────────────────┘



`kalshi_pays_more` is in percent. The gap for heavy favorites is small but steady. Check it in both halves of the data:


```python
half = pl.when(pl.col("gameday") < "2026-11-24").then(pl.lit("to Nov 23")).otherwise(pl.lit("from Nov 24"))
prices = prices.with_columns(half=half)
compare("group", "half").filter(pl.col("group") == GROUPS[2]).sort("half", descending=True)
```




    shape: (2, 6)
    ┌──────────────────────┬─────────────┬───────┬──────────────────┬──────────────┬───────────────────┐
    │ group                ┆ half        ┆ teams ┆ kalshi_pays_more ┆ give_or_take ┆ kalshi_was_better │
    │ ---                  ┆ ---         ┆ ---   ┆ ---              ┆ ---          ┆ ---               │
    │ str                  ┆ str         ┆ u32   ┆ f64              ┆ f64          ┆ f64               │
    ╞══════════════════════╪═════════════╪═══════╪══════════════════╪══════════════╪═══════════════════╡
    │ Heavy favorites, 80% ┆ to Nov 23   ┆ 15    ┆ 1.61             ┆ 0.3          ┆ 0.87              │
    │ and up               ┆             ┆       ┆                  ┆              ┆                   │
    │ Heavy favorites, 80% ┆ from Nov 24 ┆ 12    ┆ 1.91             ┆ 0.27         ┆ 1.0               │
    │ and up               ┆             ┆       ┆                  ┆              ┆                   │
    └──────────────────────┴─────────────┴───────┴──────────────────┴──────────────┴───────────────────┘



Why there? Take Kalshi's price as the fair one, and compare what each place adds to it, in cents:


```python
cut = [(100 * (pl.col(cost) - price)).mean().round(2).alias(cost) for cost in ("book_cost", "kalshi_cost")]
prices.group_by("group").agg(cut).sort(pl.col("group").replace_strict(GROUPS, range(3)))
```




    shape: (3, 3)
    ┌─────────────────────────────┬───────────┬─────────────┐
    │ group                       ┆ book_cost ┆ kalshi_cost │
    │ ---                         ┆ ---       ┆ ---         │
    │ str                         ┆ f64       ┆ f64         │
    ╞═════════════════════════════╪═══════════╪═════════════╡
    │ Underdogs                   ┆ 1.35      ┆ 1.45        │
    │ Favorites up to 80%         ┆ 1.58      ┆ 1.57        │
    │ Heavy favorites, 80% and up ┆ 2.41      ┆ 0.93        │
    └─────────────────────────────┴───────────┴─────────────┘



Kalshi's fee is largest for a coin flip and shrinks as a game gets lopsided. The sportsbook's cut does the opposite: it is
largest on the heavy favorite.

### 4. The chart


```python
fig, ax = plt.subplots(figsize=(8, 4.5))
heavy = pl.col("book_cost") >= 0.8
for keep, color in [(~heavy, "#b8c0c8"), (heavy, "#1b7f4b")]:
    dots = prices.filter(keep)
    ax.scatter(100 * dots["book_cost"], dots["kalshi_pays_more"], color=color, s=22, alpha=0.8)
ax.axhline(0, color="black", linewidth=0.8)
ax.set_ylim(-18, 18)
ax.set_xlabel("sportsbook's price for the team (%)")
ax.set_ylabel("how much more Kalshi pays (%)")
ax.set_title("Heavy favorites pay more at Kalshi. For the rest, check both", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](18_prediction_markets_intro_files/18_prediction_markets_intro_31_0.png)




```python
better = prices.select(pl.col("kalshi_pays_more").clip(0).mean())["kalshi_pays_more"][0]
print(f"Always taking the better of the two pays {better:.1f}% more than always using the sportsbook")
```

    Always taking the better of the two pays 1.1% more than always using the sportsbook


**The answer:** neither is always better, but there is a pattern. If you like a heavy favorite, one the sportsbook has at −400 or
shorter, buy it at Kalshi: it paid 1.7% more on average and was the better price 9 times in 10. For everyone else it is close to
a coin flip which one pays more, so look at both before you bet. Taking the better one each time is worth about 1% a bet.

Three limits. The Kalshi price is the last trade before kickoff, and to buy at once you pay the asking price, which is often a cent
higher. The sportsbook is one closing line, and [another book](12_odds_intro.md) may beat it. And a better price is not a
winning bet: both places still charge you.

## Where to next

- Odds from forty sportsbooks at once: the [sportsbook odds tour](12_odds_intro.md)
- `kalshi_series`, `kalshi_event` and `kalshi_market` fetch one record by its ticker, and `polymarket_clob_book` the whole
  Polymarket book. All of them are on the [Kalshi](../odds/reference/kalshi.md) and
  [Polymarket](../odds/reference/polymarket.md) pages.
