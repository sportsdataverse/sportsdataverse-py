---
title: Betting odds tutorial
description: "Prices from every major sportsbook: moneylines, spreads, totals, player props, scores and past odds, one row per price."
sidebar_label: Betting odds
sidebar_position: 15
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/12_odds_intro.ipynb
---

# 🎲 Betting odds

> This page is the executed notebook [`12_odds_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/12_odds_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/12_odds_intro.ipynb) to run it yourself.

Prices from every major sportsbook: moneylines, spreads, totals, player props, scores and past odds, one row per price.
`sportsdataverse.odds` wraps [The Odds API](https://the-odds-api.com), as the R package
[oddsapiR](https://oddsapir.sportsdataverse.org) does, with the same `toa_*` names.

The tour needs a key. The [recipe](#recipe-is-the-half-point-worth-the-price) at the end does not: two books offer the same
game at different numbers and different prices, so which one do you take?

## Setup

```sh
pip install sportsdataverse matplotlib
```

[Get a key](https://the-odds-api.com/#get-access) (there is a free plan) and store it in the `ODDS_API_KEY` environment
variable, or pass `api_key=` to any call. Calls are paid for in credits:

| You want | Use | Credits |
|---|---|---|
| The sports and leagues covered | [`toa_sports`](../odds/reference/additional.md#toa_sports) | free |
| A league's games | [`toa_sports_events`](../odds/reference/additional.md#toa_sports_events) | free |
| Odds for every game of a league | [`toa_sports_odds`](../odds/reference/additional.md#toa_sports_odds) | 1 per market and region |
| Odds for one game, player props included | [`toa_event_odds`](../odds/reference/additional.md#toa_event_odds) | 1 per market and region |
| The markets each book offers for a game | [`toa_event_markets`](../odds/reference/additional.md#toa_event_markets) | 1 |
| Scores | [`toa_sports_scores`](../odds/reference/additional.md#toa_sports_scores) | 1, or 2 with finished games |
| A league's teams | [`toa_sports_participants`](../odds/reference/additional.md#toa_sports_participants) | 1 |
| Odds at a past moment | [`toa_sports_odds_history`](../odds/reference/additional.md#toa_sports_odds_history), [`toa_event_odds_history`](../odds/reference/additional.md#toa_event_odds_history) | 10 per market and region |
| Your remaining credits | [`toa_usage`](../odds/reference/additional.md#toa_usage) | free |


```python
from datetime import datetime, timedelta, timezone

import matplotlib.pyplot as plt
import polars as pl
import sportsdataverse.odds as odds
from sportsdataverse.nfl import load_nfl_schedule

pl.Config.set_tbl_rows(14);
```

## What can you ask for?

The `key` column is what every other function takes as `sport=`.


```python
sports = odds.toa_sports()
sports.select("key", "group", "title").head(12)
```




    shape: (12, 3)
    ┌─────────────────────────────────┬───────────────────┬───────────────────────────┐
    │ key                             ┆ group             ┆ title                     │
    │ ---                             ┆ ---               ┆ ---                       │
    │ str                             ┆ str               ┆ str                       │
    ╞═════════════════════════════════╪═══════════════════╪═══════════════════════════╡
    │ americanfootball_ncaaf          ┆ American Football ┆ NCAAF                     │
    │ americanfootball_ncaaf_champio… ┆ American Football ┆ NCAAF Championship Winner │
    │ americanfootball_ncaaf_fcs      ┆ American Football ┆ NCAAF FCS                 │
    │ americanfootball_nfl            ┆ American Football ┆ NFL                       │
    │ americanfootball_nfl_super_bow… ┆ American Football ┆ NFL Super Bowl Winner     │
    │ aussierules_afl                 ┆ Aussie Rules      ┆ AFL                       │
    │ basketball_euroleague           ┆ Basketball        ┆ Basketball Euroleague     │
    │ basketball_nba                  ┆ Basketball        ┆ NBA                       │
    │ basketball_nba_championship_wi… ┆ Basketball        ┆ NBA Championship Winner   │
    │ basketball_nbl                  ┆ Basketball        ┆ NBL                       │
    │ basketball_ncaab                ┆ Basketball        ┆ NCAAB                     │
    │ basketball_ncaab_championship_… ┆ Basketball        ┆ NCAAB Championship Winner │
    └─────────────────────────────────┴───────────────────┴───────────────────────────┘



Listing games is free, so it is a cheap way to see who plays next. This page carries on with whichever of the big four leagues
has the next game.


```python
leagues = ["americanfootball_nfl", "basketball_nba", "icehockey_nhl", "baseball_mlb"]
games = pl.concat([odds.toa_sports_events(sport=league) for league in leagues], how="diagonal_relaxed").sort(
    "commence_time"
)
SPORT = games["sport_key"][0]

games.group_by("sport_key").agg(games=pl.len(), next_game=pl.col("commence_time").min()).sort("next_game")
```




    shape: (3, 3)
    ┌──────────────────────┬───────┬──────────────────────┐
    │ sport_key            ┆ games ┆ next_game            │
    │ ---                  ┆ ---   ┆ ---                  │
    │ str                  ┆ u32   ┆ str                  │
    ╞══════════════════════╪═══════╪══════════════════════╡
    │ icehockey_nhl        ┆ 17    ┆ 2026-12-29T00:10:00Z │
    │ basketball_nba       ┆ 6     ┆ 2026-12-29T00:40:00Z │
    │ americanfootball_nfl ┆ 17    ┆ 2026-12-29T01:15:00Z │
    └──────────────────────┴───────┴──────────────────────┘



## The board

One call returns every game at every book. `h2h` is the moneyline. Three markets in one region cost three credits, so fetch the
board once and filter it as often as you like. `outcome_point` is the line and `outcome_price` the American odds
(`odds_format="decimal"` changes that).

A game can appear before any book posts a price. Keep those games visible on the board.
Use only priced outcomes when comparing books. An empty comparison means the requested
market has no quotes yet.


```python
def odds_table(frame):
    """Keep event rows even when every bookmaker or market is absent."""
    columns = {
        "commence_time": pl.String, "away_team": pl.String, "home_team": pl.String,
        "event_id": pl.String, "bookmaker_key": pl.String, "market_key": pl.String,
        "outcome_name": pl.String, "outcome_description": pl.String,
        "outcome_point": pl.Float64, "outcome_price": pl.Float64,
    }
    missing = {key: dtype for key, dtype in columns.items() if key not in frame.columns}
    if "outcome_price" in missing or frame["outcome_price"].null_count() == frame.height:
        print("No prices posted for this request.")
    return frame.with_columns(pl.Series(key, [None] * frame.height, dtype=dtype) for key, dtype in missing.items())


board = odds.toa_sports_odds(sport=SPORT, regions="us", markets="h2h,spreads,totals")
board = odds_table(board)
board.select(
    "away_team", "home_team", "bookmaker_key", "market_key", "outcome_name", "outcome_point", "outcome_price"
).head(8)
```




    shape: (8, 7)
    ┌──────────────┬──────────────┬─────────────┬────────────┬─────────────┬─────────────┬─────────────┐
    │ away_team    ┆ home_team    ┆ bookmaker_k ┆ market_key ┆ outcome_nam ┆ outcome_poi ┆ outcome_pri │
    │ ---          ┆ ---          ┆ ey          ┆ ---        ┆ e           ┆ nt          ┆ ce          │
    │ str          ┆ str          ┆ ---         ┆ str        ┆ ---         ┆ ---         ┆ ---         │
    │              ┆              ┆ str         ┆            ┆ str         ┆ f64         ┆ i64         │
    ╞══════════════╪══════════════╪═════════════╪════════════╪═════════════╪═════════════╪═════════════╡
    │ Detroit Red  ┆ Buffalo      ┆ draftkings  ┆ h2h        ┆ Buffalo     ┆ null        ┆ -125        │
    │ Wings        ┆ Sabres       ┆             ┆            ┆ Sabres      ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ draftkings  ┆ h2h        ┆ Detroit Red ┆ null        ┆ 105         │
    │ Wings        ┆ Sabres       ┆             ┆            ┆ Wings       ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ draftkings  ┆ spreads    ┆ Buffalo     ┆ -1.5        ┆ 195         │
    │ Wings        ┆ Sabres       ┆             ┆            ┆ Sabres      ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ draftkings  ┆ spreads    ┆ Detroit Red ┆ 1.5         ┆ -238        │
    │ Wings        ┆ Sabres       ┆             ┆            ┆ Wings       ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ draftkings  ┆ totals     ┆ Over        ┆ 6.5         ┆ 100         │
    │ Wings        ┆ Sabres       ┆             ┆            ┆             ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ draftkings  ┆ totals     ┆ Under       ┆ 6.5         ┆ -120        │
    │ Wings        ┆ Sabres       ┆             ┆            ┆             ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ fanatics    ┆ h2h        ┆ Buffalo     ┆ null        ┆ -125        │
    │ Wings        ┆ Sabres       ┆             ┆            ┆ Sabres      ┆             ┆             │
    │ Detroit Red  ┆ Buffalo      ┆ fanatics    ┆ h2h        ┆ Detroit Red ┆ null        ┆ 105         │
    │ Wings        ┆ Sabres       ┆             ┆            ┆ Wings       ┆             ┆             │
    └──────────────┴──────────────┴─────────────┴────────────┴─────────────┴─────────────┴─────────────┘



### Shop for the best price

The highest number is always the better one for you, whether it is +150 against +140 or -105 against -110.


```python
moneylines = board.filter(pl.col("market_key") == "h2h", pl.col("outcome_price").is_not_null())
(
    moneylines.sort("outcome_price", descending=True)
    .group_by("commence_time", "away_team", "home_team", "outcome_name", maintain_order=True)
    .agg(best=pl.first("outcome_price"), at=pl.first("bookmaker_key"), worst=pl.last("outcome_price"))
    .sort("commence_time", "home_team")
    .head(10)
)
```




    shape: (10, 7)
    ┌──────────────────┬─────────────┬──────────────────┬─────────────────┬──────┬─────────────┬───────┐
    │ commence_time    ┆ away_team   ┆ home_team        ┆ outcome_name    ┆ best ┆ at          ┆ worst │
    │ ---              ┆ ---         ┆ ---              ┆ ---             ┆ ---  ┆ ---         ┆ ---   │
    │ str              ┆ str         ┆ str              ┆ str             ┆ i64  ┆ str         ┆ i64   │
    ╞══════════════════╪═════════════╪══════════════════╪═════════════════╪══════╪═════════════╪═══════╡
    │ 2026-12-29T00:10 ┆ Detroit Red ┆ Buffalo Sabres   ┆ Detroit Red     ┆ 107  ┆ bovada      ┆ 100   │
    │ :00Z             ┆ Wings       ┆                  ┆ Wings           ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Detroit Red ┆ Buffalo Sabres   ┆ Buffalo Sabres  ┆ -116 ┆ lowvig      ┆ -128  │
    │ :00Z             ┆ Wings       ┆                  ┆                 ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Tampa Bay   ┆ Carolina         ┆ Carolina        ┆ -230 ┆ betrivers   ┆ -250  │
    │ :00Z             ┆ Lightning   ┆ Hurricanes       ┆ Hurricanes      ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Tampa Bay   ┆ Carolina         ┆ Tampa Bay       ┆ 210  ┆ circasports ┆ 188   │
    │ :00Z             ┆ Lightning   ┆ Hurricanes       ┆ Lightning       ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Nashville   ┆ Florida Panthers ┆ Florida         ┆ -163 ┆ circasports ┆ -175  │
    │ :00Z             ┆ Predators   ┆                  ┆ Panthers        ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Nashville   ┆ Florida Panthers ┆ Nashville       ┆ 147  ┆ betonlineag ┆ 135   │
    │ :00Z             ┆ Predators   ┆                  ┆ Predators       ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Edmonton    ┆ Washington       ┆ Washington      ┆ -160 ┆ lowvig      ┆ -170  │
    │ :00Z             ┆ Oilers      ┆ Capitals         ┆ Capitals        ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ Edmonton    ┆ Washington       ┆ Edmonton Oilers ┆ 149  ┆ betonlineag ┆ 134   │
    │ :00Z             ┆ Oilers      ┆ Capitals         ┆                 ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ San Jose    ┆ Winnipeg Jets    ┆ San Jose Sharks ┆ 122  ┆ lowvig      ┆ 117   │
    │ :00Z             ┆ Sharks      ┆                  ┆                 ┆      ┆             ┆       │
    │ 2026-12-29T00:10 ┆ San Jose    ┆ Winnipeg Jets    ┆ Winnipeg Jets   ┆ -137 ┆ bovada      ┆ -146  │
    │ :00Z             ┆ Sharks      ┆                  ┆                 ┆      ┆             ┆       │
    └──────────────────┴─────────────┴──────────────────┴─────────────────┴──────┴─────────────┴───────┘



### Take the bookmaker's cut out

A price implies a chance of winning: -150 needs 60%, +130 needs 43.5%. The two sides of a game add up to more than 100%, and the
excess is the book's margin, the hold. Divide it out and what is left is the book's real opinion.


```python
implied = (
    pl.when(pl.col("outcome_price") < 0)
    .then(-pl.col("outcome_price") / (100 - pl.col("outcome_price")))
    .otherwise(100 / (100 + pl.col("outcome_price")))
)
opinions = moneylines.with_columns(implied=implied).with_columns(
    hold=pl.col("implied").sum().over("event_id", "bookmaker_key") - 1,
    fair=pl.col("implied") / pl.col("implied").sum().over("event_id", "bookmaker_key"),
)
opinions.group_by("bookmaker_key").agg(
    games=pl.col("event_id").n_unique(), average_hold=(pl.col("hold").mean() * 100).round(2)
).sort("average_hold")
```




    shape: (12, 3)
    ┌────────────────┬───────┬──────────────┐
    │ bookmaker_key  ┆ games ┆ average_hold │
    │ ---            ┆ ---   ┆ ---          │
    │ str            ┆ u32   ┆ f64          │
    ╞════════════════╪═══════╪══════════════╡
    │ lowvig         ┆ 15    ┆ 3.12         │
    │ betonlineag    ┆ 15    ┆ 3.13         │
    │ circasports    ┆ 6     ┆ 3.18         │
    │ betus          ┆ 15    ┆ 3.92         │
    │ bovada         ┆ 17    ┆ 4.0          │
    │ williamhill_us ┆ 17    ┆ 4.17         │
    │ betrivers      ┆ 17    ┆ 4.25         │
    │ draftkings     ┆ 17    ┆ 4.32         │
    │ fanatics       ┆ 17    ┆ 4.49         │
    │ fanduel        ┆ 17    ┆ 4.54         │
    │ betmgm         ┆ 17    ┆ 4.6          │
    │ mybookieag     ┆ 6     ┆ 4.96         │
    └────────────────┴───────┴──────────────┘



The books at the top give you the best prices over a season. Averaging the fair chances over all of them gives a consensus for
each game:


```python
(
    opinions.filter(pl.col("outcome_name") == pl.col("home_team"))
    .group_by("commence_time", "away_team", "home_team")
    .agg(home_wins=pl.col("fair").mean().round(3), books=pl.len())
    .sort("commence_time")
    .head(10)
)
```




    shape: (10, 5)
    ┌──────────────────────┬───────────────────────┬─────────────────────┬───────────┬───────┐
    │ commence_time        ┆ away_team             ┆ home_team           ┆ home_wins ┆ books │
    │ ---                  ┆ ---                   ┆ ---                 ┆ ---       ┆ ---   │
    │ str                  ┆ str                   ┆ str                 ┆ f64       ┆ u32   │
    ╞══════════════════════╪═══════════════════════╪═════════════════════╪═══════════╪═══════╡
    │ 2026-12-29T00:10:00Z ┆ San Jose Sharks       ┆ Winnipeg Jets       ┆ 0.563     ┆ 12    │
    │ 2026-12-29T00:10:00Z ┆ Detroit Red Wings     ┆ Buffalo Sabres      ┆ 0.53      ┆ 12    │
    │ 2026-12-29T00:10:00Z ┆ Tampa Bay Lightning   ┆ Carolina Hurricanes ┆ 0.679     ┆ 12    │
    │ 2026-12-29T00:10:00Z ┆ Edmonton Oilers       ┆ Washington Capitals ┆ 0.601     ┆ 12    │
    │ 2026-12-29T00:10:00Z ┆ Nashville Predators   ┆ Florida Panthers    ┆ 0.605     ┆ 12    │
    │ 2026-12-29T02:40:00Z ┆ Los Angeles Kings     ┆ Vancouver Canucks   ┆ 0.326     ┆ 12    │
    │ 2026-12-30T00:10:00Z ┆ Dallas Stars          ┆ Ottawa Senators     ┆ 0.561     ┆ 10    │
    │ 2026-12-30T00:10:00Z ┆ Columbus Blue Jackets ┆ Montréal Canadiens  ┆ 0.578     ┆ 10    │
    │ 2026-12-30T00:10:00Z ┆ Carolina Hurricanes   ┆ Pittsburgh Penguins ┆ 0.35      ┆ 7     │
    │ 2026-12-30T00:10:00Z ┆ Nashville Predators   ┆ Tampa Bay Lightning ┆ 0.609     ┆ 7     │
    └──────────────────────┴───────────────────────┴─────────────────────┴───────────┴───────┘



### The consensus total

Books disagree by half a point here and there. The median is a steady estimate, and the spread between them shows where to shop.


```python
(
    board.filter(pl.col("outcome_price").is_not_null(), pl.col("market_key") == "totals", pl.col("outcome_name") == "Over")
    .group_by("commence_time", "away_team", "home_team")
    .agg(
        total=pl.median("outcome_point"),
        lowest=pl.min("outcome_point"),
        highest=pl.max("outcome_point"),
        books=pl.len(),
    )
    .sort("commence_time")
    .head(10)
)
```




    shape: (10, 7)
    ┌─────────────────────┬────────────────────┬────────────────────┬───────┬────────┬─────────┬───────┐
    │ commence_time       ┆ away_team          ┆ home_team          ┆ total ┆ lowest ┆ highest ┆ books │
    │ ---                 ┆ ---                ┆ ---                ┆ ---   ┆ ---    ┆ ---     ┆ ---   │
    │ str                 ┆ str                ┆ str                ┆ f64   ┆ f64    ┆ f64     ┆ u32   │
    ╞═════════════════════╪════════════════════╪════════════════════╪═══════╪════════╪═════════╪═══════╡
    │ 2026-12-29T00:10:00 ┆ Edmonton Oilers    ┆ Washington         ┆ 6.5   ┆ 6.0    ┆ 6.5     ┆ 12    │
    │ Z                   ┆                    ┆ Capitals           ┆       ┆        ┆         ┆       │
    │ 2026-12-29T00:10:00 ┆ Nashville          ┆ Florida Panthers   ┆ 6.5   ┆ 6.5    ┆ 6.5     ┆ 12    │
    │ Z                   ┆ Predators          ┆                    ┆       ┆        ┆         ┆       │
    │ 2026-12-29T00:10:00 ┆ San Jose Sharks    ┆ Winnipeg Jets      ┆ 6.5   ┆ 6.5    ┆ 6.5     ┆ 12    │
    │ Z                   ┆                    ┆                    ┆       ┆        ┆         ┆       │
    │ 2026-12-29T00:10:00 ┆ Detroit Red Wings  ┆ Buffalo Sabres     ┆ 6.5   ┆ 6.0    ┆ 6.5     ┆ 12    │
    │ Z                   ┆                    ┆                    ┆       ┆        ┆         ┆       │
    │ 2026-12-29T00:10:00 ┆ Tampa Bay          ┆ Carolina           ┆ 6.0   ┆ 5.5    ┆ 6.5     ┆ 12    │
    │ Z                   ┆ Lightning          ┆ Hurricanes         ┆       ┆        ┆         ┆       │
    │ 2026-12-29T02:40:00 ┆ Los Angeles Kings  ┆ Vancouver Canucks  ┆ 6.5   ┆ 6.0    ┆ 6.5     ┆ 12    │
    │ Z                   ┆                    ┆                    ┆       ┆        ┆         ┆       │
    │ 2026-12-30T00:10:00 ┆ Dallas Stars       ┆ Ottawa Senators    ┆ 5.5   ┆ 5.5    ┆ 5.5     ┆ 10    │
    │ Z                   ┆                    ┆                    ┆       ┆        ┆         ┆       │
    │ 2026-12-30T00:10:00 ┆ Nashville          ┆ Tampa Bay          ┆ 6.5   ┆ 5.5    ┆ 6.5     ┆ 7     │
    │ Z                   ┆ Predators          ┆ Lightning          ┆       ┆        ┆         ┆       │
    │ 2026-12-30T00:10:00 ┆ Columbus Blue      ┆ Montréal Canadiens ┆ 6.0   ┆ 5.5    ┆ 6.0     ┆ 10    │
    │ Z                   ┆ Jackets            ┆                    ┆       ┆        ┆         ┆       │
    │ 2026-12-30T00:10:00 ┆ Carolina           ┆ Pittsburgh         ┆ 6.5   ┆ 6.5    ┆ 6.5     ┆ 7     │
    │ Z                   ┆ Hurricanes         ┆ Penguins           ┆       ┆        ┆         ┆       │
    └─────────────────────┴────────────────────┴────────────────────┴───────┴────────┴─────────┴───────┘



### Only some games, only one book

`commence_time_from` and `commence_time_to` take UTC times. `bookmakers=` picks books by key and replaces `regions=`.


```python
now = datetime.now(timezone.utc)
one_book = odds.toa_sports_odds(
    sport=SPORT,
    bookmakers="draftkings",
    markets="h2h",
    commence_time_from=now.strftime("%Y-%m-%dT%H:%M:%SZ"),
    commence_time_to=(now + timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ"),
)
one_book = odds_table(one_book)
one_book.select("commence_time", "away_team", "home_team", "outcome_name", "outcome_price").head(6)
```




    shape: (6, 5)
    ┌─────────────────────┬─────────────────────┬────────────────┬─────────────────────┬───────────────┐
    │ commence_time       ┆ away_team           ┆ home_team      ┆ outcome_name        ┆ outcome_price │
    │ ---                 ┆ ---                 ┆ ---            ┆ ---                 ┆ ---           │
    │ str                 ┆ str                 ┆ str            ┆ str                 ┆ i64           │
    ╞═════════════════════╪═════════════════════╪════════════════╪═════════════════════╪═══════════════╡
    │ 2026-12-29T00:10:00 ┆ Detroit Red Wings   ┆ Buffalo Sabres ┆ Buffalo Sabres      ┆ -125          │
    │ Z                   ┆                     ┆                ┆                     ┆               │
    │ 2026-12-29T00:10:00 ┆ Detroit Red Wings   ┆ Buffalo Sabres ┆ Detroit Red Wings   ┆ 105           │
    │ Z                   ┆                     ┆                ┆                     ┆               │
    │ 2026-12-29T00:10:00 ┆ Tampa Bay Lightning ┆ Carolina       ┆ Carolina Hurricanes ┆ -238          │
    │ Z                   ┆                     ┆ Hurricanes     ┆                     ┆               │
    │ 2026-12-29T00:10:00 ┆ Tampa Bay Lightning ┆ Carolina       ┆ Tampa Bay Lightning ┆ 195           │
    │ Z                   ┆                     ┆ Hurricanes     ┆                     ┆               │
    │ 2026-12-29T00:10:00 ┆ Edmonton Oilers     ┆ Washington     ┆ Edmonton Oilers     ┆ 142           │
    │ Z                   ┆                     ┆ Capitals       ┆                     ┆               │
    │ 2026-12-29T00:10:00 ┆ Edmonton Oilers     ┆ Washington     ┆ Washington Capitals ┆ -170          │
    │ Z                   ┆                     ┆ Capitals       ┆                     ┆               │
    └─────────────────────┴─────────────────────┴────────────────┴─────────────────────┴───────────────┘



## One game: markets and player props

Props come one game at a time. [`toa_event_markets`](../odds/reference/additional.md#toa_event_markets) says what each book
offers for it:


```python
next_game = games["id"][0]
menu = odds.toa_event_markets(sport=SPORT, event_id=next_game)
if {"market_key", "bookmaker_key"} <= set(menu.columns):
    menu = (
        menu.group_by("bookmaker_key")
        .agg(markets=pl.col("market_key").n_unique())
        .sort("markets", descending=True)
    )
menu.head(8)
```




    shape: (8, 2)
    ┌────────────────┬─────────┐
    │ bookmaker_key  ┆ markets │
    │ ---            ┆ ---     │
    │ str            ┆ u32     │
    ╞════════════════╪═════════╡
    │ fanduel        ┆ 51      │
    │ draftkings     ┆ 41      │
    │ bovada         ┆ 37      │
    │ betmgm         ┆ 35      │
    │ betrivers      ┆ 27      │
    │ williamhill_us ┆ 23      │
    │ betonlineag    ┆ 16      │
    │ fanatics       ┆ 13      │
    └────────────────┴─────────┘



Pick a prop from the menu and compare books on it. `outcome_description` is the player.


```python
player_prop = {
    "americanfootball_nfl": "player_pass_tds",
    "basketball_nba": "player_points",
    "icehockey_nhl": "player_points",
    "baseball_mlb": "pitcher_strikeouts",
}[SPORT]
props = odds.toa_event_odds(sport=SPORT, event_id=next_game, markets=player_prop)
(
    odds_table(props).filter(pl.col("outcome_price").is_not_null(), pl.col("outcome_name") == "Over")
    .select("outcome_description", "outcome_point", "bookmaker_key", "outcome_price")
    .sort("outcome_description", "outcome_point", "outcome_price", descending=[False, False, True])
    .head(12)
)
```




    shape: (12, 4)
    ┌─────────────────────┬───────────────┬────────────────┬───────────────┐
    │ outcome_description ┆ outcome_point ┆ bookmaker_key  ┆ outcome_price │
    │ ---                 ┆ ---           ┆ ---            ┆ ---           │
    │ str                 ┆ f64           ┆ str            ┆ i64           │
    ╞═════════════════════╪═══════════════╪════════════════╪═══════════════╡
    │ Albert Johansson    ┆ 0.5           ┆ draftkings     ┆ 370           │
    │ Alex DeBrincat      ┆ 0.5           ┆ betonlineag    ┆ -172          │
    │ Alex DeBrincat      ┆ 0.5           ┆ betmgm         ┆ -175          │
    │ Alex DeBrincat      ┆ 0.5           ┆ williamhill_us ┆ -190          │
    │ Alex DeBrincat      ┆ 0.5           ┆ draftkings     ┆ -190          │
    │ Andrew Copp         ┆ 0.5           ┆ williamhill_us ┆ 113           │
    │ Andrew Copp         ┆ 0.5           ┆ betonlineag    ┆ 112           │
    │ Andrew Copp         ┆ 0.5           ┆ draftkings     ┆ 105           │
    │ Andrew Copp         ┆ 0.5           ┆ betmgm         ┆ 100           │
    │ Anton Johansson     ┆ 0.5           ┆ draftkings     ┆ 330           │
    │ Beck Malenstyn      ┆ 0.5           ┆ draftkings     ┆ 400           │
    │ Braden Schneider    ┆ 0.5           ┆ draftkings     ┆ 320           │
    └─────────────────────┴───────────────┴────────────────┴───────────────┘



## Scores

`days_from=3` adds the games finished in the last three days. The score sits in a nested list, so read the raw answer and pick it
apart:


```python
finals = [g for g in odds.toa_sports_scores(sport=SPORT, days_from=3, return_parsed=False) if g["completed"]]
pl.DataFrame(
    [
        {
            "start": g["commence_time"],
            **{f"{i}_{k}": s[k] for i, s in enumerate(g["scores"], 1) for k in ("name", "score")},
        }
        for g in finals
    ]
).head(8)
```




    shape: (8, 5)
    ┌──────────────────────┬─────────────────────┬─────────┬───────────────────────┬─────────┐
    │ start                ┆ 1_name              ┆ 1_score ┆ 2_name                ┆ 2_score │
    │ ---                  ┆ ---                 ┆ ---     ┆ ---                   ┆ ---     │
    │ str                  ┆ str                 ┆ str     ┆ str                   ┆ str     │
    ╞══════════════════════╪═════════════════════╪═════════╪═══════════════════════╪═════════╡
    │ 2026-12-26T23:08:00Z ┆ Florida Panthers    ┆ 4       ┆ Tampa Bay Lightning   ┆ 1       │
    │ 2026-12-27T00:08:00Z ┆ Boston Bruins       ┆ 5       ┆ New York Islanders    ┆ 2       │
    │ 2026-12-27T00:08:00Z ┆ Buffalo Sabres      ┆ 5       ┆ New Jersey Devils     ┆ 1       │
    │ 2026-12-27T00:08:00Z ┆ Carolina Hurricanes ┆ 8       ┆ Pittsburgh Penguins   ┆ 2       │
    │ 2026-12-27T00:08:00Z ┆ Nashville Predators ┆ 3       ┆ Detroit Red Wings     ┆ 1       │
    │ 2026-12-27T00:08:00Z ┆ Montréal Canadiens  ┆ 3       ┆ Toronto Maple Leafs   ┆ 2       │
    │ 2026-12-27T00:15:00Z ┆ Minnesota Wild      ┆ 2       ┆ Winnipeg Jets         ┆ 3       │
    │ 2026-12-27T01:08:00Z ┆ Washington Capitals ┆ 6       ┆ Columbus Blue Jackets ┆ 4       │
    └──────────────────────┴─────────────────────┴─────────┴───────────────────────┴─────────┘



## Teams

[`toa_sports_participants`](../odds/reference/additional.md#toa_sports_participants) has the spelling of every team name in the
odds, which is what you match your own data against.


```python
odds.toa_sports_participants(sport=SPORT).head(6)
```




    shape: (6, 2)
    ┌─────────────────────┬────────────────────────────────┐
    │ full_name           ┆ id                             │
    │ ---                 ┆ ---                            │
    │ str                 ┆ str                            │
    ╞═════════════════════╪════════════════════════════════╡
    │ Anaheim Ducks       ┆ par_01hqmkqsbdexkrajf9bpd7j731 │
    │ Arizona Coyotes     ┆ par_01hqmkqsbeemp921a35m7cc7ef │
    │ Boston Bruins       ┆ par_01hqmkqsbffa1r1vyhj0qj6hp0 │
    │ Buffalo Sabres      ┆ par_01hqmkqsbgexss9gzq27ebm3xw │
    │ Calgary Flames      ┆ par_01hqmkqsbhfm5rvh126cktxgzp │
    │ Carolina Hurricanes ┆ par_01hqmkqsbjek1sjx942a60ad0w │
    └─────────────────────┴────────────────────────────────┘



## Past odds

Paid plans can ask for the board as it stood at any moment since June 2020. Ask for the minute before kickoff to get closing
lines:

```python
odds.toa_sports_odds_history(sport="americanfootball_nfl", date="2025-11-27T17:29:00Z", markets="spreads")
```

[`toa_sports_events_history`](../odds/reference/additional.md#toa_sports_events_history) lists the games of that moment for one
credit, and [`toa_event_odds_history`](../odds/reference/additional.md#toa_event_odds_history) covers one game, props included.

## What did all that cost?

[`toa_usage`](../odds/reference/additional.md#toa_usage) repeats what the last answer said about your account, without another
request.


```python
odds.toa_usage()
```




    shape: (1, 3)
    ┌────────────────────┬───────────────┬───────────┐
    │ requests_remaining ┆ requests_used ┆ last_cost │
    │ ---                ┆ ---           ┆ ---       │
    │ i64                ┆ i64           ┆ i64       │
    ╞════════════════════╪═══════════════╪═══════════╡
    │ 293775             ┆ 4706225       ┆ 1         │
    └────────────────────┴───────────────┴───────────┘



## Recipe: is the half point worth the price?

**The brief:** Same NFL game, two books. One has your team at **-3 for -110**. The other has it at **-2.5 for -125**. The second
one still wins if they win by a field goal, but you pay 15 cents more for it. Which one do you take, and what would the answer
be at -7 or at -5?

No key needed: nflverse has kept the closing line and the score of every game since 1999.

### 1. Get the data

`spread_line` is how many points the home team was favored by, and `result` is how many it won by. Turn both around for the games
where the road team was the favorite.


```python
nfl = (
    load_nfl_schedule(list(range(1999, 2026)))
    .filter(pl.col("home_score").is_not_null(), pl.col("spread_line") != 0)
    .with_columns(home_favorite=pl.col("spread_line") > 0)
    .select(
        "season",
        line=pl.col("spread_line").abs(),
        won_by=pl.when("home_favorite").then("result").otherwise(-pl.col("result")),
    )
)
nfl.describe(percentiles=[0.5])
```




    shape: (7, 4)
    ┌────────────┬─────────────┬──────────┬──────────┐
    │ statistic  ┆ season      ┆ line     ┆ won_by   │
    │ ---        ┆ ---         ┆ ---      ┆ ---      │
    │ str        ┆ f64         ┆ f64      ┆ f64      │
    ╞════════════╪═════════════╪══════════╪══════════╡
    │ count      ┆ 7245.0      ┆ 7245.0   ┆ 7245.0   │
    │ null_count ┆ 0.0         ┆ 0.0      ┆ 0.0      │
    │ mean       ┆ 2012.210214 ┆ 5.371084 ┆ 5.462664 │
    │ std        ┆ 7.81001     ┆ 3.448617 ┆ 13.73601 │
    │ min        ┆ 1999.0      ┆ 1.0      ┆ -45.0    │
    │ 50%        ┆ 2012.0      ┆ 4.0      ┆ 5.0      │
    │ max        ┆ 2025.0      ┆ 27.0     ┆ 59.0     │
    └────────────┴─────────────┴──────────┴──────────┘



### 2. How often does the half point matter?

It matters only when the favorite wins by exactly the number. Count how often that happens for each number, among games with a
line within a point of it (few games are lined at exactly 5 or 8).


```python
def exact_rate(games, number):
    near = games.filter((pl.col("line") - number).abs() <= 1)
    return near.height, (near["won_by"] == number).mean()


NUMBERS = range(1, 15)
exact = pl.DataFrame(
    [(n, *exact_rate(nfl, n)) for n in NUMBERS], schema=["number", "games", "wins_by_exactly"], orient="row"
)
exact.with_columns(pl.col("wins_by_exactly").round(3))
```




    shape: (14, 3)
    ┌────────┬───────┬─────────────────┐
    │ number ┆ games ┆ wins_by_exactly │
    │ ---    ┆ ---   ┆ ---             │
    │ i64    ┆ i64   ┆ f64             │
    ╞════════╪═══════╪═════════════════╡
    │ 1      ┆ 919   ┆ 0.018           │
    │ 2      ┆ 2603  ┆ 0.029           │
    │ 3      ┆ 2877  ┆ 0.092           │
    │ 4      ┆ 2611  ┆ 0.029           │
    │ 5      ┆ 1418  ┆ 0.02            │
    │ 6      ┆ 1638  ┆ 0.034           │
    │ 7      ┆ 1576  ┆ 0.06            │
    │ 8      ┆ 1137  ┆ 0.018           │
    │ 9      ┆ 730   ┆ 0.01            │
    │ 10     ┆ 744   ┆ 0.047           │
    │ 11     ┆ 504   ┆ 0.016           │
    │ 12     ┆ 275   ┆ 0.015           │
    │ 13     ┆ 307   ┆ 0.033           │
    │ 14     ┆ 266   ┆ 0.049           │
    └────────┴───────┴─────────────────┘



Three is in a class of its own at 9 games in 100, and seven comes second at 6.

### 3. Turn that into a price

At -3, a win by exactly 3 gives you your money back. At -2.5, it pays. If the line of 3 is fair, the other games split evenly, so
with `x` for the chance of landing on the number:

- at the number you win `(1 - x) / 2`, lose `(1 - x) / 2` and get your money back `x` of the time;
- with the half point you win `(1 + x) / 2` and lose `(1 - x) / 2`.

The fair price is the one that makes both bets worth the same.


```python
def payout(american):
    """What a winning $1 bet earns."""
    return 100 / -american if american < 0 else american / 100


def american(payout):
    """The American odds that earn this much on $1."""
    return round(100 * payout) if payout >= 1 else round(-100 / payout)


def fair_price(x, price=-110):
    """The most you should pay with the half point, if the number itself costs `price`."""
    return american(payout(price) * (1 - x) / (1 + x))


prices = exact.with_columns(
    pay_up_to=pl.Series([fair_price(x) for x in exact["wins_by_exactly"]]),
)
prices.select("number", pl.col("wins_by_exactly").round(3), "pay_up_to")
```




    shape: (14, 3)
    ┌────────┬─────────────────┬───────────┐
    │ number ┆ wins_by_exactly ┆ pay_up_to │
    │ ---    ┆ ---             ┆ ---       │
    │ i64    ┆ f64             ┆ i64       │
    ╞════════╪═════════════════╪═══════════╡
    │ 1      ┆ 0.018           ┆ -114      │
    │ 2      ┆ 0.029           ┆ -117      │
    │ 3      ┆ 0.092           ┆ -132      │
    │ 4      ┆ 0.029           ┆ -117      │
    │ 5      ┆ 0.02            ┆ -115      │
    │ 6      ┆ 0.034           ┆ -118      │
    │ 7      ┆ 0.06            ┆ -124      │
    │ 8      ┆ 0.018           ┆ -114      │
    │ 9      ┆ 0.01            ┆ -112      │
    │ 10     ┆ 0.047           ┆ -121      │
    │ 11     ┆ 0.016           ┆ -114      │
    │ 12     ┆ 0.015           ┆ -113      │
    │ 13     ┆ 0.033           ┆ -117      │
    │ 14     ┆ 0.049           ┆ -121      │
    └────────┴─────────────────┴───────────┘



At 3 the half point is worth up to -132. At 7 it is worth -124, and at 5 only -115. But do rates from old seasons hold in
new ones?

### 4. Try it on seasons it hasn't seen

Take the rates from 1999 to 2014 and predict how many games lined at a whole number land exactly on it from 2015 to 2025:


```python
before, after = nfl.filter(pl.col("season") < 2015), nfl.filter(pl.col("season") >= 2015)
groups = {
    "3": [3.0],
    "7": [7.0],
    "6, 10 and 14": [6.0, 10.0, 14.0],
    "the rest": [1.0, 2.0, 4.0, 5.0, 8.0, 9.0, 11.0, 12.0, 13.0],
}
rows = []
for name, numbers in groups.items():
    lined = after.filter(pl.col("line").is_in(numbers))
    predicted = sum(exact_rate(before, n)[1] for n in lined["line"])
    actual = (lined["won_by"] == lined["line"]).sum()
    x = actual / lined.height
    at_number = 100 * (1 - x) / 2 * (payout(-110) - 1)
    half_point = 100 * ((1 + x) / 2 * payout(-125) - (1 - x) / 2)
    rows.append((name, lined.height, round(predicted), actual, round(at_number, 1), round(half_point, 1)))
pl.DataFrame(
    rows,
    schema=["line", "games", "predicted", "landed", "per_100_at_-110", "per_100_half_point_-125"],
    orient="row",
)
```




    shape: (4, 6)
    ┌──────────────┬───────┬───────────┬────────┬─────────────────┬─────────────────────────┐
    │ line         ┆ games ┆ predicted ┆ landed ┆ per_100_at_-110 ┆ per_100_half_point_-125 │
    │ ---          ┆ ---   ┆ ---       ┆ ---    ┆ ---             ┆ ---                     │
    │ str          ┆ i64   ┆ i64       ┆ i64    ┆ f64             ┆ f64                     │
    ╞══════════════╪═══════╪═══════════╪════════╪═════════════════╪═════════════════════════╡
    │ 3            ┆ 433   ┆ 40        ┆ 44     ┆ -4.1            ┆ -0.9                    │
    │ 7            ┆ 172   ┆ 10        ┆ 11     ┆ -4.3            ┆ -4.2                    │
    │ 6, 10 and 14 ┆ 264   ┆ 10        ┆ 14     ┆ -4.3            ┆ -5.2                    │
    │ the rest     ┆ 600   ┆ 13        ┆ 5      ┆ -4.5            ┆ -9.3                    │
    └──────────────┴───────┴───────────┴────────┴─────────────────┴─────────────────────────┘



The last two columns are what $100 bets on either side of those games returned on average, at the number for -110 and with the
half point for -125. At 3 the half point paid for itself, at 7 it made no difference, and at the rest it doubled the loss.

### 5. The card to keep


```python
cents = [-p - 110 for p in prices["pay_up_to"]]
worth_it = [c >= 15 for c in cents]
fig, ax = plt.subplots(figsize=(9, 4.6))
ax.bar(prices["number"], cents, color=["#1f6f54" if w else "#c9ccd1" for w in worth_it], width=0.75)
ax.axhline(15, color="#b3392f", lw=1.2, ls="--")
ax.text(14.45, 15.4, "asking price in the brief", color="#b3392f", ha="right", fontsize=9)
for n, c, p in zip(prices["number"], cents, prices["pay_up_to"]):
    ax.text(n, c + 0.3, p, ha="center", fontsize=8.5, bbox={"fc": "white", "ec": "none", "pad": 1})
ax.set_xticks(list(NUMBERS))
ax.set_xlabel("The number you move off")
ax.set_ylabel("Cents above -110")
ax.set_title("Pay for the half point at 3, and almost nowhere else", loc="left", fontsize=13, weight="bold")
ax.spines[["top", "right"]].set_visible(False)
fig.text(
    0.01,
    -0.02,
    "Label: the highest price worth paying with the half point. NFL closing lines, 1999-2025, nflverse.",
    fontsize=8.5,
)
plt.show()
```



![png](12_odds_intro_files/12_odds_intro_39_0.png)



**The answer:** take **-2.5 at -125**. Off a 3 the half point is worth paying up to about -132. Off a 7 the same trade is a coin
flip (fair at -124), so take whichever you like. Off a 5, or almost any other number, stay at -110: the half point is worth five
cents there and you are being charged fifteen.

The same table works for the underdog, where the choice is +3 or +3.5. Three things to know before you use it:

- It says which of two bets is better, not that either is good. Both columns of the test lose money, because -110 already
  includes the book's cut.
- It assumes the number itself is a fair line. If every other book is at -3.5, a -3 is worth more than this table says.
- It is an NFL table. Run steps 1 to 3 on another league's lines before you use it there, because 3 and 7 are football numbers.

With a key, `fair_price` turns tonight's board into the same comparison:

```python
spreads = odds.toa_sports_odds(sport="americanfootball_nfl", markets="spreads")
spreads.filter(pl.col("outcome_point").is_in([-3.0, -2.5])).sort("outcome_name", "outcome_price").select(
    "outcome_name", "outcome_point", "outcome_price", "bookmaker_key"
)
```

## Where to next

- The [prediction markets tour](18_prediction_markets_intro.md) has prices without a bookmaker, from Kalshi and Polymarket.
- [Analysis tools](26_analysis_tools_intro.md) takes the bookmaker's cut out of a price and tests a rating against the line.
- The [NFL tour](03_nfl_intro.md) has the plays and players behind the lines.
- `return_as_pandas=True` on any call returns pandas, and `return_parsed=False` returns the raw answer.
- Every function: the [odds reference](../odds/index.md).
