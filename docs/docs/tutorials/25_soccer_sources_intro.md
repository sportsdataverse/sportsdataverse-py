---
title: Soccer beyond ESPN tutorial
description: "ESPN has the scores. These sources have the rest: expected goals and salaries for American leagues, official Champions League tables, transfer fees and market values, and thirty years of results…"
sidebar_label: Soccer beyond ESPN
sidebar_position: 25
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/25_soccer_sources_intro.ipynb
---

# 🌍 Soccer beyond ESPN

> This page is the executed notebook [`25_soccer_sources_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/25_soccer_sources_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/25_soccer_sources_intro.ipynb) to run it yourself.

ESPN has the scores. These sources have the rest: expected goals and salaries for American leagues, official Champions League tables,
transfer fees and market values, and thirty years of results with betting odds. No key needed.

The page ends with a [recipe](#recipe-which-mls-players-are-worth-more-than-they-cost), using MLS, where everyone's salary is public.

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| Expected goals for MLS, NWSL and USL teams | [`asa_teams_xgoals`](../soccer/reference/asa.md#asa_teams_xgoals) |
| Player value and MLS salaries | [`asa_players_goals_added`](../soccer/reference/asa.md#asa_players_goals_added), [`asa_players_salaries`](../soccer/reference/asa.md#asa_players_salaries) |
| Champions League tables and matches | [`uefa_standings`](../soccer/reference/uefa/other-3.md#uefa_standings), [`uefa_matches`](../soccer/reference/uefa/other-2.md#uefa_matches) |
| Transfers and market values | [`load_soccer_transfermarkt_transfers`](../soccer/reference/additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_transfers), [`load_soccer_transfermarkt_player_valuations`](../soccer/reference/additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_player_valuations) |
| Results and odds for European leagues | [`football_data_league_season`](../soccer/reference/football_data.md#football_data_league_season) |

[American Soccer Analysis](https://www.americansocceranalysis.com) is ASA in the function names.


```python
import json

import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import soccer

SEASON = 2026
```

## Who earned their points?

Expected points replay every match using the quality of the chances. In the NWSL:


```python
names = soccer.asa_teams(league_slug="nwsl").select("team_id", "team_name")
nwsl = soccer.asa_teams_xgoals(league_slug="nwsl", season_name=str(SEASON)).join(names, on="team_id")
nwsl.with_columns(luck=(pl.col("points") - pl.col("xpoints")).round(1)).sort("points", descending=True).select(
    "team_name", "points", pl.col("xpoints").round(1), "luck", "goal_difference", pl.col("xgoal_difference").round(1)
).head(8)
```




    shape: (8, 6)
    ┌─────────────────────┬────────┬─────────┬──────┬─────────────────┬──────────────────┐
    │ team_name           ┆ points ┆ xpoints ┆ luck ┆ goal_difference ┆ xgoal_difference │
    │ ---                 ┆ ---    ┆ ---     ┆ ---  ┆ ---             ┆ ---              │
    │ str                 ┆ i64    ┆ f64     ┆ f64  ┆ i64             ┆ f64              │
    ╞═════════════════════╪════════╪═════════╪══════╪═════════════════╪══════════════════╡
    │ NJ/NY Gotham FC     ┆ 67     ┆ 47.9    ┆ 19.1 ┆ 15              ┆ 10.0             │
    │ Kansas City Current ┆ 62     ┆ 52.1    ┆ 9.9  ┆ 17              ┆ 20.8             │
    │ Washington Spirit   ┆ 61     ┆ 49.5    ┆ 11.5 ┆ 17              ┆ 13.1             │
    │ San Diego Wave FC   ┆ 58     ┆ 55.5    ┆ 2.5  ┆ 10              ┆ 21.1             │
    │ Angel City FC       ┆ 52     ┆ 51.0    ┆ 1.0  ┆ 21              ┆ 14.7             │
    │ Portland Thorns FC  ┆ 50     ┆ 44.0    ┆ 6.0  ┆ 6               ┆ 3.0              │
    │ Utah Royals FC      ┆ 50     ┆ 43.2    ┆ 6.8  ┆ 4               ┆ 1.4              │
    │ Seattle Reign FC    ┆ 47     ┆ 42.7    ┆ 4.3  ┆ 2               ┆ 0.8              │
    └─────────────────────┴────────┴─────────┴──────┴─────────────────┴──────────────────┘



## The Champions League

Competition `1` is the Champions League, and a season is named for the year it ends. UEFA nests the table inside one row, so unpack it:


```python
table = soccer.uefa_standings(competition_id="1", season_year=str(SEASON))
rows = json.loads(table["items"].item())
pl.DataFrame(
    {"rank": row["rank"], "team": row["team"]["internationalName"], "won": row["won"], "lost": row["lost"]}
    | {"goal_difference": row["goalDifference"], "points": row["points"]}
    for row in rows
).head(8)
```




    shape: (8, 6)
    ┌──────┬────────────────┬─────┬──────┬─────────────────┬────────┐
    │ rank ┆ team           ┆ won ┆ lost ┆ goal_difference ┆ points │
    │ ---  ┆ ---            ┆ --- ┆ ---  ┆ ---             ┆ ---    │
    │ i64  ┆ str            ┆ i64 ┆ i64  ┆ i64             ┆ i64    │
    ╞══════╪════════════════╪═════╪══════╪═════════════════╪════════╡
    │ 1    ┆ Arsenal        ┆ 8   ┆ 0    ┆ 19              ┆ 24     │
    │ 2    ┆ Bayern München ┆ 7   ┆ 1    ┆ 14              ┆ 21     │
    │ 3    ┆ Liverpool      ┆ 6   ┆ 2    ┆ 12              ┆ 18     │
    │ 4    ┆ Tottenham      ┆ 5   ┆ 1    ┆ 10              ┆ 17     │
    │ 5    ┆ Barcelona      ┆ 5   ┆ 2    ┆ 8               ┆ 16     │
    │ 6    ┆ Chelsea        ┆ 5   ┆ 2    ┆ 7               ┆ 16     │
    │ 7    ┆ Sporting CP    ┆ 5   ┆ 2    ┆ 6               ┆ 16     │
    │ 8    ┆ Man City       ┆ 5   ┆ 2    ┆ 6               ┆ 16     │
    └──────┴────────────────┴─────┴──────┴─────────────────┴────────┘



## Transfers

[Transfermarkt](https://www.transfermarkt.com) fees, in euros. This is the published dataset, which runs to the summer of 2026:


```python
transfers = soccer.load_soccer_transfermarkt_transfers()
transfers.filter(pl.col("transfer_season") == "25/26").sort("transfer_fee", descending=True, nulls_last=True).select(
    "player_name", "from_club_name", "to_club_name", "transfer_fee", "market_value_in_eur"
).head(6)
```




    shape: (6, 5)
    ┌────────────────┬────────────────┬──────────────┬──────────────┬─────────────────────┐
    │ player_name    ┆ from_club_name ┆ to_club_name ┆ transfer_fee ┆ market_value_in_eur │
    │ ---            ┆ ---            ┆ ---          ┆ ---          ┆ ---                 │
    │ str            ┆ str            ┆ str          ┆ f64          ┆ f64                 │
    ╞════════════════╪════════════════╪══════════════╪══════════════╪═════════════════════╡
    │ Alexander Isak ┆ Newcastle      ┆ Liverpool    ┆ 1.45e8       ┆ 1.2e8               │
    │ Florian Wirtz  ┆ Leverkusen     ┆ Liverpool    ┆ 1.25e8       ┆ 1.4e8               │
    │ Hugo Ekitiké   ┆ Frankfurt      ┆ Liverpool    ┆ 9.5e7        ┆ 7.5e7               │
    │ Benjamin Sesko ┆ Leipzig        ┆ Man Utd      ┆ 7.65e7       ┆ 7e7                 │
    │ Nick Woltemade ┆ Stuttgart      ┆ Newcastle    ┆ 7.5e7        ┆ 3e7                 │
    │ Victor Osimhen ┆ Napoli         ┆ Galatasaray  ┆ 7.5e7        ┆ 7e7                 │
    └────────────────┴────────────────┴──────────────┴──────────────┴─────────────────────┘



Liverpool made the three biggest signings of that summer. To line these clubs up with ESPN's, use
[`soccer_espn_transfermarkt_team_crosswalk`](../soccer/reference/additional/transfermarkt-dataset-cc0.md#soccer_espn_transfermarkt_team_crosswalk).

## Results with odds

[Football-Data.co.uk](https://www.football-data.co.uk) has one file per league and season. `E0` is the Premier League, `fthg` and `ftag` are the
final goals, and the `b365` columns are Bet365's prices:


```python
soccer.football_data_league_season(season="2526", div="E0").select(
    "date", "home_team", "away_team", "fthg", "ftag", "b365_h", "b365_d", "b365_a"
).head()
```




    shape: (5, 8)
    ┌────────────┬─────────────┬─────────────┬──────┬──────┬────────┬────────┬────────┐
    │ date       ┆ home_team   ┆ away_team   ┆ fthg ┆ ftag ┆ b365_h ┆ b365_d ┆ b365_a │
    │ ---        ┆ ---         ┆ ---         ┆ ---  ┆ ---  ┆ ---    ┆ ---    ┆ ---    │
    │ str        ┆ str         ┆ str         ┆ i64  ┆ i64  ┆ f64    ┆ f64    ┆ f64    │
    ╞════════════╪═════════════╪═════════════╪══════╪══════╪════════╪════════╪════════╡
    │ 15/08/2025 ┆ Liverpool   ┆ Bournemouth ┆ 4    ┆ 2    ┆ 1.3    ┆ 6.0    ┆ 8.5    │
    │ 16/08/2025 ┆ Aston Villa ┆ Newcastle   ┆ 0    ┆ 0    ┆ 2.25   ┆ 3.5    ┆ 2.9    │
    │ 16/08/2025 ┆ Brighton    ┆ Fulham      ┆ 1    ┆ 1    ┆ 1.91   ┆ 3.6    ┆ 4.0    │
    │ 16/08/2025 ┆ Sunderland  ┆ West Ham    ┆ 3    ┆ 0    ┆ 3.25   ┆ 3.4    ┆ 2.25   │
    │ 16/08/2025 ┆ Tottenham   ┆ Burnley     ┆ 3    ┆ 0    ┆ 1.38   ┆ 4.75   ┆ 8.5    │
    └────────────┴─────────────┴─────────────┴──────┴──────┴────────┴────────┴────────┘



## Recipe: Which MLS players are worth more than they cost?

**The brief:** you run an MLS team under a salary cap. A few stars take most of the money, so games are won by the players on
ordinary pay. Who is giving teams far more than they cost, and will they do it again if you trade for them?

### 1. Value and pay, side by side

Goals added measures everything a player does with the ball, passes and dribbles included, in goals. We use the figure above
an average player at the same position. Salaries come from the players' union:


```python
def value(year):
    actions = soccer.asa_players_goals_added(league_slug="mls", season_name=str(year))["actions"]
    return actions.group_by("player_id").agg(
        added=pl.col("goals_added_above_avg").sum(),
        minutes=pl.col("minutes_played").max(),
        position=pl.col("general_position").first(),
    )


def pay(year):
    listed = soccer.asa_players_salaries(league_slug="mls", season_name=str(year)).sort("mlspa_release")
    return listed.group_by("player_id").agg(salary=pl.col("guaranteed_compensation").last().cast(pl.Float64))


YEARS = range(2021, SEASON + 1)
seasons = pl.concat(value(year).join(pay(year), on="player_id").with_columns(year=year) for year in YEARS)
seasons = seasons.filter((pl.col("minutes") >= 1000) & (pl.col("position") != "GK"))
print(seasons.height, "player seasons of 1,000 minutes or more")
```

    2550 player seasons of 1,000 minutes or more


### 2. Does money buy goals added?


```python
bands = (
    seasons.with_columns(
        rank=pl.when(pl.col("salary") < 200_000)
        .then(1)
        .when(pl.col("salary") < 500_000)
        .then(2)
        .when(pl.col("salary") < 1_000_000)
        .then(3)
        .when(pl.col("salary") < 3_000_000)
        .then(4)
        .otherwise(5)
    )
    .group_by("rank")
    .agg(
        players=pl.len(),
        goals_added=pl.col("added").mean().round(2),
        above_average=(pl.col("added") > 0).mean().round(2),
    )
    .sort("rank")
)
LABELS = ["under $200k", "$200k-500k", "$500k-1m", "$1m-3m", "$3m or more"]
bands.with_columns(pay=pl.Series(LABELS)).select("pay", "players", "goals_added", "above_average")
```




    shape: (5, 4)
    ┌─────────────┬─────────┬─────────────┬───────────────┐
    │ pay         ┆ players ┆ goals_added ┆ above_average │
    │ ---         ┆ ---     ┆ ---         ┆ ---           │
    │ str         ┆ u32     ┆ f64         ┆ f64           │
    ╞═════════════╪═════════╪═════════════╪═══════════════╡
    │ under $200k ┆ 479     ┆ -0.27       ┆ 0.35          │
    │ $200k-500k  ┆ 702     ┆ -0.17       ┆ 0.4           │
    │ $500k-1m    ┆ 815     ┆ -0.02       ┆ 0.47          │
    │ $1m-3m      ┆ 428     ┆ 0.46        ┆ 0.55          │
    │ $3m or more ┆ 126     ┆ 1.5         ┆ 0.68          │
    └─────────────┴─────────┴─────────────┴───────────────┘



Some. The average player on $3 million or more adds 1.5 goals above average, and the cheapest group is a little below zero. But
about a third of the cheapest players still beat the average at their position. Those are the ones to look for.

### 3. Do the bargains last?

Call it a bargain when someone paid under $300,000 adds at least 1.5 goals above average. Then look at the same player a year later, next to
everyone else on that pay:


```python
later = seasons.select("player_id", pl.col("year") - 1, next_added="added", next_salary="salary")
pairs = seasons.join(later, on=["player_id", "year"])
cheap = pairs.filter(pl.col("salary") < 300_000).with_columns(bargain=pl.col("added") >= 1.5)
cheap.group_by("bargain").agg(
    players=pl.len(),
    goals_added=pl.col("added").mean().round(2),
    next_season=pl.col("next_added").mean().round(2),
    above_average_again=(pl.col("next_added") > 0).mean().round(2),
    salary=pl.col("salary").median(),
    next_salary=pl.col("next_salary").median(),
).sort("bargain")
```




    shape: (2, 7)
    ┌─────────┬─────────┬─────────────┬─────────────┬─────────────────────┬──────────┬─────────────┐
    │ bargain ┆ players ┆ goals_added ┆ next_season ┆ above_average_again ┆ salary   ┆ next_salary │
    │ ---     ┆ ---     ┆ ---         ┆ ---         ┆ ---                 ┆ ---      ┆ ---         │
    │ bool    ┆ u32     ┆ f64         ┆ f64         ┆ f64                 ┆ f64      ┆ f64         │
    ╞═════════╪═════════╪═════════════╪═════════════╪═════════════════════╪══════════╪═════════════╡
    │ false   ┆ 368     ┆ -0.33       ┆ -0.26       ┆ 0.35                ┆ 143531.5 ┆ 247771.0    │
    │ true    ┆ 18      ┆ 2.26        ┆ 0.89        ┆ 0.72                ┆ 121345.0 ┆ 379666.5    │
    └─────────┴─────────┴─────────────┴─────────────┴─────────────────────┴──────────┴─────────────┘



Mostly, yes. The bargains added 2.3 goals above average, then 0.9 the next year, while other players on that pay stayed below
zero. About 70% of the bargains were above average again, twice the rate of the rest. Their pay tripled, to $380,000, which is still
a small salary in this league.

### 4. This season's list


```python
who = soccer.asa_players(league_slug="mls").select("player_id", "player_name")
now = seasons.filter(pl.col("year") == SEASON).join(who, on="player_id")
bargains = now.filter((pl.col("salary") < 300_000) & (pl.col("added") >= 1.5)).sort("added", descending=True)
bargains.select("player_name", "position", "minutes", pl.col("added").round(2), "salary").head(10)
```




    shape: (10, 5)
    ┌───────────────────┬──────────┬─────────┬───────┬──────────┐
    │ player_name       ┆ position ┆ minutes ┆ added ┆ salary   │
    │ ---               ┆ ---      ┆ ---     ┆ ---   ┆ ---      │
    │ str               ┆ str      ┆ i64     ┆ f64   ┆ f64      │
    ╞═══════════════════╪══════════╪═════════╪═══════╪══════════╡
    │ Preston Judd      ┆ ST       ┆ 2907    ┆ 4.28  ┆ 299375.0 │
    │ Sergi Solans      ┆ ST       ┆ 2798    ┆ 4.04  ┆ 88025.0  │
    │ Peyton Miller     ┆ W        ┆ 3018    ┆ 3.88  ┆ 115400.0 │
    │ Julian Hall       ┆ ST       ┆ 3131    ┆ 3.19  ┆ 257241.0 │
    │ Frankie Westfield ┆ FB       ┆ 2968    ┆ 2.31  ┆ 125285.0 │
    │ Justin Ellis      ┆ ST       ┆ 1701    ┆ 2.09  ┆ 112424.0 │
    │ Morrison Agyemang ┆ CB       ┆ 2831    ┆ 1.91  ┆ 262080.0 │
    │ Ronald Donkor     ┆ CM       ┆ 2867    ┆ 1.73  ┆ 175400.0 │
    │ Zavier Gozo       ┆ FB       ┆ 1610    ┆ 1.58  ┆ 126123.0 │
    │ Beau Leroux       ┆ DM       ┆ 3080    ┆ 1.51  ┆ 249996.0 │
    └───────────────────┴──────────┴─────────┴───────┴──────────┘




```python
stars = now.filter(pl.col("salary") >= 3_000_000)
fig, ax = plt.subplots(figsize=(8, 5))
ax.scatter(now["salary"], now["added"], s=14, color="#c4c4c4")
ax.scatter(bargains["salary"], bargains["added"], s=32, color="#2a9d8f")
top = pl.concat([stars.sort("added", descending=True).head(2), bargains.head(3)])
offsets = [(6, 3), (6, 3), (6, 3), (-4, 8), (-14, -13)]
for (name, salary, added), offset in zip(top.select("player_name", "salary", "added").iter_rows(), offsets):
    ax.annotate(name, (salary, added), xytext=offset, textcoords="offset points", fontsize=9)
ax.axhline(0, color="#999999", lw=1, ls=":")
ax.set_xscale("log")
ax.set_xticks([100_000, 300_000, 1_000_000, 3_000_000, 10_000_000], ["$100k", "$300k", "$1m", "$3m", "$10m"])
ax.set_xlabel("salary")
ax.set_ylabel("goals added above average")
ax.set_title("A few MLS players give star value on a small salary", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](25_soccer_sources_intro_files/25_soccer_sources_intro_22_0.png)



**The answer:** shop among cheap players who have already had one good year, and expect them to keep a bit less than half of it. Preston Judd,
Sergi Solans and Peyton Miller added more this season than the average player on $3 million or more, for under $300,000 each.

Go carefully, because only 18 bargains stayed long enough to check. Players who left the league or lost their place aren't in the
second year, so the real number is probably lower. And goals added counts what a player does with the ball. A defender who
is always in the right spot gets little credit for it.

## Where to next

- [Soccer](13_soccer_intro.md): ESPN scores and tables, and StatsBomb's free event data.
- [Prediction markets](18_prediction_markets_intro.md): what people pay for a team to win.
- [Golf](23_golf_intro.md): another look at what lasts from season to season.
