---
title: ESPN Fantasy tutorial
description: "ESPN runs fantasy games for football, men's and women's basketball, baseball and hockey."
sidebar_label: ESPN Fantasy
sidebar_position: 20
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/20_espn_fantasy_intro.ipynb
---

# 🏆 Fantasy leagues on ESPN

> This page is the executed notebook [`20_espn_fantasy_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/20_espn_fantasy_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/20_espn_fantasy_intro.ipynb) to run it yourself.

ESPN runs fantasy games for football, men's and women's basketball, baseball and hockey. `espn_fantasy` reads the public part of
them: who owns whom, what each stat is worth, the schedules, and every league that is open to view. No account needed.

It ends with a [recipe](#recipe-who-do-you-stream-this-week): you have a few roster spots to turn over every Monday, so find out
which kind of free agent is worth picking up.

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| Every fantasy game and its current season | [`espn_fantasy_games`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_games) |
| All players, and how many leagues own them | [`espn_fantasy_players`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_players) |
| Which real games count in which week | [`espn_fantasy_pro_schedule`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_pro_schedule) |
| What each stat is worth | [`espn_fantasy_default_scoring`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_default_scoring) |
| Public leagues | [`espn_fantasy_league_directory`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_league_directory) |
| A league's standings | [`espn_fantasy_league_teams`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_league_teams) |
| Its head-to-head results | [`espn_fantasy_league_matchups`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_league_matchups) |
| Its free agents | [`espn_fantasy_player_pool`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_player_pool) |
| News about a player | [`espn_fantasy_player_news`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_player_news) |

The first argument is always the game: `ffl` for football, `fba` and `wfba` for basketball, `flb` for baseball, `fhl` for hockey.


```python
import datetime as dt
import json

import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import nba
from sportsdataverse.providers import espn_fantasy as ef

SEASON = 2027
```

## Games and seasons

Football seasons are named for the year they start, and basketball and hockey for the year they end, so the NBA season of
2026-27 is `2027`. A scoring period is a week in football and a day everywhere else.


```python
ef.espn_fantasy_games().select("game_abbrev", "game_name", "current_season_id", "current_scoring_period_id")
```




    shape: (5, 4)
    ┌─────────────┬───────────────────────────┬───────────────────┬───────────────────────────┐
    │ game_abbrev ┆ game_name                 ┆ current_season_id ┆ current_scoring_period_id │
    │ ---         ┆ ---                       ┆ ---               ┆ ---                       │
    │ str         ┆ str                       ┆ i64               ┆ i64                       │
    ╞═════════════╪═══════════════════════════╪═══════════════════╪═══════════════════════════╡
    │ FFL         ┆ Fantasy Football          ┆ 2026              ┆ 16                        │
    │ FLB         ┆ Fantasy Baseball          ┆ 2026              ┆ 188                       │
    │ FBA         ┆ Fantasy Basketball        ┆ 2027              ┆ 70                        │
    │ FHL         ┆ Fantasy Hockey            ┆ 2027              ┆ 91                        │
    │ WFBA        ┆ Fantasy Womens Basketball ┆ 2026              ┆ 141                       │
    └─────────────┴───────────────────────────┴───────────────────┴───────────────────────────┘



## Players and who owns them

`percent_owned` is the share of ESPN leagues in which the player is on a team. `player_id` is ESPN's athlete id, the same one as
in the [box scores](04_nba_intro.md), so the two tables join directly.


```python
players = ef.espn_fantasy_players("fba", SEASON)
players.select("player_id", "full_name", "pro_team_id", "percent_owned").sort("percent_owned", descending=True).head()
```




    shape: (5, 4)
    ┌───────────┬─────────────────────────┬─────────────┬───────────────┐
    │ player_id ┆ full_name               ┆ pro_team_id ┆ percent_owned │
    │ ---       ┆ ---                     ┆ ---         ┆ ---           │
    │ i64       ┆ str                     ┆ i64         ┆ f64           │
    ╞═══════════╪═════════════════════════╪═════════════╪═══════════════╡
    │ 5104157   ┆ Victor Wembanyama       ┆ 24          ┆ 99.95         │
    │ 3112335   ┆ Nikola Jokic            ┆ 7           ┆ 99.94         │
    │ 4278073   ┆ Shai Gilgeous-Alexander ┆ 25          ┆ 99.94         │
    │ 3908809   ┆ Donovan Mitchell        ┆ 5           ┆ 99.93         │
    │ 3032977   ┆ Giannis Antetokounmpo   ┆ 14          ┆ 99.93         │
    └───────────┴─────────────────────────┴─────────────┴───────────────┘



## What a stat is worth

ESPN's standard scoring comes in several versions, one per `league_default_id`. Number 2 is head-to-head points. Stats are
numbered, so name the ones you need. These eleven are the whole basketball points formula:


```python
STATS = {
    0: "points",
    1: "blocks",
    2: "steals",
    3: "assists",
    6: "rebounds",
    11: "turnovers",
    13: "field_goals_made",
    14: "field_goals_attempted",
    15: "free_throws_made",
    16: "free_throws_attempted",
    17: "three_point_field_goals_made",
}
scoring = ef.espn_fantasy_default_scoring("fba", SEASON, league_default_id=2)
worth = {STATS[stat]: points for stat, points in scoring.select("stat_id", "points").sort("stat_id").iter_rows()}
worth
```




    {'points': 1.0,
     'blocks': 4.0,
     'steals': 4.0,
     'assists': 2.0,
     'rebounds': 1.0,
     'turnovers': -2.0,
     'field_goals_made': 2.0,
     'field_goals_attempted': -1.0,
     'free_throws_made': 1.0,
     'free_throws_attempted': -1.0,
     'three_point_field_goals_made': 1.0}



Add those up and a made two is worth 3, a made three 5, a made free throw 1, and any miss costs 1. A steal or a block is worth 4.

## Which games count

The schedule ties every real game to its scoring period. In football, that is how to find the weeks when teams are off:


```python
ef.espn_fantasy_pro_schedule("ffl", 2026).group_by(week="scoring_period_id").agg(games=pl.len()).filter(
    pl.col("games") < 16
).sort("week")
```




    shape: (9, 2)
    ┌──────┬───────┐
    │ week ┆ games │
    │ ---  ┆ ---   │
    │ i64  ┆ u32   │
    ╞══════╪═══════╡
    │ 5    ┆ 15    │
    │ 6    ┆ 14    │
    │ 7    ┆ 14    │
    │ 8    ┆ 14    │
    │ 9    ┆ 15    │
    │ 10   ┆ 14    │
    │ 11   ┆ 13    │
    │ 13   ┆ 14    │
    │ 14   ┆ 15    │
    └──────┴───────┘



## Look inside a league

The directory lists public leagues from ESPN's draft lobby. Anyone can read them by `league_id`. Take one that has filled up and
drafted:


```python
lobby = ef.espn_fantasy_league_directory("fba", SEASON)
drafted = lobby.filter(pl.col("full") == True).sort("draft_date")
drafted.select("league_id", "league_name", "scoring_type", "draft_type", "draft_date").head()
```




    shape: (5, 5)
    ┌────────────┬───────────────────────────────┬──────────────┬────────────┬─────────────────────────┐
    │ league_id  ┆ league_name                   ┆ scoring_type ┆ draft_type ┆ draft_date              │
    │ ---        ┆ ---                           ┆ ---          ┆ ---        ┆ ---                     │
    │ i64        ┆ str                           ┆ str          ┆ str        ┆ datetime[ms, UTC]       │
    ╞════════════╪═══════════════════════════════╪══════════════╪════════════╪═════════════════════════╡
    │ 1535462463 ┆ Minnesota Pro H2H Points      ┆ H2H_POINTS   ┆ SNAKE      ┆ 2026-11-11 00:18:00 UTC │
    │            ┆ Leagu…                        ┆              ┆            ┆                         │
    │ 1804910101 ┆ San Antonio Pro H2H Points    ┆ H2H_POINTS   ┆ SNAKE      ┆ 2026-11-11 00:23:00 UTC │
    │            ┆ Lea…                          ┆              ┆            ┆                         │
    │ 1109550710 ┆ Toronto Pro H2H Points League ┆ H2H_POINTS   ┆ SNAKE      ┆ 2026-11-12 00:18:00 UTC │
    │ 535080381  ┆ Charlotte Pro H2H Points      ┆ H2H_POINTS   ┆ SNAKE      ┆ 2026-11-12 00:23:00 UTC │
    │            ┆ Leagu…                        ┆              ┆            ┆                         │
    │ 254471202  ┆ Toronto Beginner H2H Points   ┆ H2H_POINTS   ┆ SNAKE      ┆ 2026-11-12 00:38:00 UTC │
    │            ┆ Le…                           ┆              ┆            ┆                         │
    └────────────┴───────────────────────────────┴──────────────┴────────────┴─────────────────────────┘




```python
LEAGUE = drafted["league_id"][0]
ef.espn_fantasy_league_teams("fba", SEASON, LEAGUE).select(
    "team_id", "wins", "losses", "points_for", "playoff_seed"
).sort("playoff_seed")
```




    shape: (10, 5)
    ┌─────────┬──────┬────────┬────────────┬──────────────┐
    │ team_id ┆ wins ┆ losses ┆ points_for ┆ playoff_seed │
    │ ---     ┆ ---  ┆ ---    ┆ ---        ┆ ---          │
    │ i64     ┆ i64  ┆ i64    ┆ f64        ┆ i64          │
    ╞═════════╪══════╪════════╪════════════╪══════════════╡
    │ 6       ┆ 6    ┆ 0      ┆ 7473.0     ┆ 1            │
    │ 2       ┆ 6    ┆ 0      ┆ 6127.0     ┆ 2            │
    │ 4       ┆ 5    ┆ 1      ┆ 6136.0     ┆ 3            │
    │ 3       ┆ 4    ┆ 2      ┆ 6291.0     ┆ 4            │
    │ 5       ┆ 3    ┆ 3      ┆ 6139.0     ┆ 5            │
    │ 7       ┆ 3    ┆ 3      ┆ 4741.0     ┆ 6            │
    │ 1       ┆ 1    ┆ 5      ┆ 4721.0     ┆ 7            │
    │ 8       ┆ 1    ┆ 5      ┆ 4460.0     ┆ 8            │
    │ 10      ┆ 1    ┆ 5      ┆ 3954.0     ┆ 9            │
    │ 9       ┆ 0    ┆ 6      ┆ 4540.0     ┆ 10           │
    └─────────┴──────┴────────┴────────────┴──────────────┘




```python
matchups = ef.espn_fantasy_league_matchups("fba", SEASON, LEAGUE)
matchups.filter(pl.col("winner") != "UNDECIDED").select(
    "matchup_period_id", "home_team_id", "home_total_points", "away_total_points", "away_team_id", "winner"
).head()
```




    shape: (5, 6)
    ┌───────────────────┬──────────────┬───────────────────┬───────────────────┬──────────────┬────────┐
    │ matchup_period_id ┆ home_team_id ┆ home_total_points ┆ away_total_points ┆ away_team_id ┆ winner │
    │ ---               ┆ ---          ┆ ---               ┆ ---               ┆ ---          ┆ ---    │
    │ i64               ┆ i64          ┆ f64               ┆ f64               ┆ i64          ┆ str    │
    ╞═══════════════════╪══════════════╪═══════════════════╪═══════════════════╪══════════════╪════════╡
    │ 5                 ┆ 6            ┆ 1257.0            ┆ 909.0             ┆ 9            ┆ HOME   │
    │ 5                 ┆ 1            ┆ 1046.0            ┆ 1277.0            ┆ 3            ┆ AWAY   │
    │ 5                 ┆ 2            ┆ 991.0             ┆ 929.0             ┆ 7            ┆ HOME   │
    │ 5                 ┆ 5            ┆ 1269.0            ┆ 852.0             ┆ 10           ┆ HOME   │
    │ 5                 ┆ 4            ┆ 1101.0            ┆ 737.0             ┆ 8            ┆ HOME   │
    └───────────────────┴──────────────┴───────────────────┴───────────────────┴──────────────┴────────┘



`espn_fantasy_player_pool` answers "who is still available?" in that league. The filter is ESPN's own JSON: this one asks for
free agents, most owned first.


```python
FREE_AGENTS = json.dumps(
    {
        "players": {
            "limit": 10,
            "sortPercOwned": {"sortPriority": 1, "sortAsc": False},
            "filterStatus": {"value": ["FREEAGENT", "WAIVERS"]},
        }
    }
)
ef.espn_fantasy_player_pool("fba", SEASON, LEAGUE, fantasy_filter=FREE_AGENTS).select(
    "player_id", "full_name", "status", "injury_status", "percent_owned"
)
```




    shape: (10, 5)
    ┌───────────┬──────────────────────┬───────────┬───────────────┬───────────────┐
    │ player_id ┆ full_name            ┆ status    ┆ injury_status ┆ percent_owned │
    │ ---       ┆ ---                  ┆ ---       ┆ ---           ┆ ---           │
    │ i64       ┆ str                  ┆ str       ┆ str           ┆ f64           │
    ╞═══════════╪══════════════════════╪═══════════╪═══════════════╪═══════════════╡
    │ 5160992   ┆ Alex Sarr            ┆ FREEAGENT ┆ ACTIVE        ┆ 74.06         │
    │ 4277961   ┆ Jaren Jackson Jr.    ┆ FREEAGENT ┆ ACTIVE        ┆ 60.64         │
    │ 4591725   ┆ Ryan Rollins         ┆ FREEAGENT ┆ ACTIVE        ┆ 58.2          │
    │ 5093267   ┆ Collin Murray-Boyles ┆ FREEAGENT ┆ ACTIVE        ┆ 55.55         │
    │ 4432194   ┆ Day'Ron Sharpe       ┆ FREEAGENT ┆ ACTIVE        ┆ 54.27         │
    │ 4278049   ┆ Daniel Gafford       ┆ FREEAGENT ┆ ACTIVE        ┆ 53.4          │
    │ 4683778   ┆ Jared McCain         ┆ FREEAGENT ┆ ACTIVE        ┆ 53.19         │
    │ 4433249   ┆ Moussa Diabate       ┆ FREEAGENT ┆ OUT           ┆ 51.63         │
    │ 5174983   ┆ Aday Mara            ┆ FREEAGENT ┆ ACTIVE        ┆ 49.56         │
    │ 4431767   ┆ Christian Braun      ┆ FREEAGENT ┆ ACTIVE        ┆ 48.17         │
    └───────────┴──────────────────────┴───────────┴───────────────┴───────────────┘



A private league answers with an error, because it needs its owner's login, and the package does not take one. For your own
private league, use `espn_fantasy_players` and its ownership numbers instead, as the recipe does.

## News

The note next to a player's name in the ESPN app:


```python
star = players.sort("percent_owned", descending=True)["player_id"][0]
ef.espn_fantasy_player_news("fba", star).select("published", "type", "headline").head()
```




    shape: (5, 3)
    ┌─────────────────────────┬──────────┬─────────────────────────────────┐
    │ published               ┆ type     ┆ headline                        │
    │ ---                     ┆ ---      ┆ ---                             │
    │ datetime[ms, UTC]       ┆ str      ┆ str                             │
    ╞═════════════════════════╪══════════╪═════════════════════════════════╡
    │ 2026-12-27 18:21:09 UTC ┆ Rotowire ┆ Wembanyama (ankle) has been ru… │
    │ 2026-12-26 22:44:17 UTC ┆ Rotowire ┆ Wembanyama (ankle) is listed a… │
    │ 2026-12-25 23:11:45 UTC ┆ Media    ┆ Wemby gets a 41-point double-d… │
    │ 2026-12-25 21:00:34 UTC ┆ Media    ┆ San Antonio Spurs vs New York … │
    │ 2026-12-25 20:31:21 UTC ┆ Media    ┆ Wemby's and-1 trey fouls KAT o… │
    └─────────────────────────┴──────────┴─────────────────────────────────┘



## Recipe: who do you stream this week?

**The brief:** you play in a head-to-head points league. The top of your roster never changes, but you use the last few spots to
"stream": every Monday you drop someone and add a free agent for the week. Do you want the best player left, the one who is on
fire, or the one with the most games?

### 1. Get the data

Three finished seasons to learn from, and this one. The box scores have every stat in the scoring formula, so each player's
fantasy points for each game are one line.


```python
LEARN = [2024, 2025, 2026]

box = (
    nba.load_nba_player_boxscore([*LEARN, SEASON])
    .filter((pl.col("season_type") == 2) & (pl.col("minutes") > 0))
    .select(
        "season",
        "athlete_id",
        pl.col("team_id").cast(pl.Int64),
        player="athlete_display_name",
        team="team_abbreviation",
        date="game_date",
        fantasy=pl.sum_horizontal(pl.col(stat) * points for stat, points in worth.items()),
    )
    .sort("date")
)
box.sort("fantasy", descending=True).select("date", "player", "team", "fantasy").head(3)
```




    shape: (3, 4)
    ┌────────────┬───────────────────┬──────┬─────────┐
    │ date       ┆ player            ┆ team ┆ fantasy │
    │ ---        ┆ ---               ┆ ---  ┆ ---     │
    │ date       ┆ str               ┆ str  ┆ f64     │
    ╞════════════╪═══════════════════╪══════╪═════════╡
    │ 2023-12-25 ┆ Luka Doncic       ┆ DAL  ┆ 119.0   │
    │ 2026-11-04 ┆ Victor Wembanyama ┆ SA   ┆ 119.0   │
    │ 2024-01-26 ┆ Luka Doncic       ┆ DAL  ┆ 117.0   │
    └────────────┴───────────────────┴──────┴─────────┘



And every team's games, played or still to come:


```python
schedule = nba.load_nba_schedule([*LEARN, SEASON]).filter(pl.col("season_type") == 2)
team_games = pl.concat(
    [
        schedule.select(team_id=pl.col(side).cast(pl.Int64), date=pl.col("game_date").cast(pl.Date))
        for side in ("home_id", "away_id")
    ]
)
len(team_games)
```




    9886



### 2. What you could have known on a Monday

`board` is the page you would have had in front of you on any Monday: each player's average, his last five games, and how many
games his team plays that week. It uses nothing from after that morning.


```python
def board(season, monday):
    past = box.filter((pl.col("season") == season) & (pl.col("date") < monday))
    week = team_games.filter(pl.col("date").is_between(monday, monday + dt.timedelta(days=6)))
    return (
        past.group_by("athlete_id")
        .agg(
            pl.col("player", "team", "team_id").last(),
            average=pl.col("fantasy").mean(),
            last_five=pl.col("fantasy").tail(5).mean(),
            total=pl.col("fantasy").sum(),
            played=pl.len(),
            latest=pl.col("date").max(),
        )
        .sort("athlete_id")
        .with_columns(place=pl.col("total").rank("ordinal", descending=True))
        .filter((pl.col("played") >= 5) & (pl.col("latest") >= monday - dt.timedelta(days=7)))
        .join(week.group_by("team_id").agg(games=pl.len()), on="team_id", how="left")
        .with_columns(pl.col("games").fill_null(0))
    )
```

Now rebuild that page for every Monday of three seasons, starting a month in. Ownership numbers from the past are not kept, so
call a player a free agent if at least 130 others had more fantasy points by then: that is ten teams of thirteen. Then add what
he really scored that week.


```python
played_weeks = box.filter(pl.col("season").is_in(LEARN)).with_columns(monday=pl.col("date").dt.truncate("1w"))
mondays = played_weeks.select("season", "monday").unique().sort("monday")
mondays = mondays.filter(pl.int_range(pl.len()).over("season") >= 4)
actual = played_weeks.group_by("athlete_id", "monday").agg(scored=pl.col("fantasy").sum())

free_agents = (
    pl.concat(
        [board(season, monday).with_columns(season=season, monday=monday) for season, monday in mondays.iter_rows()]
    )
    .filter(pl.col("place") > 130)
    .join(actual, on=["athlete_id", "monday"], how="left")
    .with_columns(pl.col("scored").fill_null(0))
    .sort("season", "monday", "athlete_id")
)
print(f"{len(mondays)} Mondays, about {len(free_agents) // len(mondays)} free agents to choose from each time")
```

    63 Mondays, about 257 free agents to choose from each time


### 3. Try four ways to choose

Each rule picks its five favorites every Monday. The score is what they went on to give you that week, zeros for the injured
included.


```python
RULES = {
    "Hot hand: last five games": pl.col("last_five"),
    "Best player: season average": pl.col("average"),
    "Most games, best average first": pl.col("games") + pl.col("average") / 1000,
    "Average x games this week": pl.col("average") * pl.col("games"),
}
picks = pl.concat(
    [
        free_agents.filter(score.rank("ordinal", descending=True).over("season", "monday") <= 5).with_columns(
            rule=pl.lit(rule)
        )
        for rule, score in RULES.items()
    ]
)
results = picks.group_by("rule").agg(per_pickup=pl.col("scored").mean()).sort("per_pickup")
picks.pivot("season", index="rule", values="scored", aggregate_function="mean", sort_columns=True).join(
    results, on="rule"
).sort("per_pickup").with_columns(pl.exclude("rule").round(1))
```




    shape: (4, 5)
    ┌────────────────────────────────┬───────┬───────┬──────┬────────────┐
    │ rule                           ┆ 2024  ┆ 2025  ┆ 2026 ┆ per_pickup │
    │ ---                            ┆ ---   ┆ ---   ┆ ---  ┆ ---        │
    │ str                            ┆ f64   ┆ f64   ┆ f64  ┆ f64        │
    ╞════════════════════════════════╪═══════╪═══════╪══════╪════════════╡
    │ Hot hand: last five games      ┆ 92.9  ┆ 93.1  ┆ 82.9 ┆ 89.6       │
    │ Best player: season average    ┆ 105.7 ┆ 93.8  ┆ 82.5 ┆ 94.0       │
    │ Most games, best average first ┆ 110.2 ┆ 91.7  ┆ 86.8 ┆ 96.3       │
    │ Average x games this week      ┆ 110.6 ┆ 100.1 ┆ 90.0 ┆ 100.2      │
    └────────────────────────────────┴───────┴───────┴──────┴────────────┘



### 4. Is the gap real?

A rule can win on average because of one lucky month. So compare the best rule with the hot hand Monday by Monday:


```python
weekly = (
    picks.group_by("season", "monday", "rule")
    .agg(pl.col("scored").sum())
    .pivot("rule", index=["season", "monday"], values="scored")
)
gap = weekly["Average x games this week"] - weekly["Hot hand: last five games"]
print(f"{gap.mean():.0f} more points a week from five pickups, give or take {gap.std() / len(gap) ** 0.5:.0f}")
print(f"Better in {(gap > 0).sum()} weeks, worse in {(gap < 0).sum()}, same players in {(gap == 0).sum()}")
```

    53 more points a week from five pickups, give or take 12
    Better in 44 weeks, worse in 19, same players in 0


### 5. The chart


```python
fig, ax = plt.subplots(figsize=(8, 3.2))
colors = ["#b8c0c8"] * (len(results) - 1) + ["#1b7f4b"]
bars = ax.barh(results["rule"], results["per_pickup"], color=colors)
ax.bar_label(bars, fmt="%.0f", padding=4)
ax.set_xlim(0, 118)
ax.set_xlabel("fantasy points per pickup in the week that followed")
ax.set_title("Count the games, and don't chase the hot hand", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](20_espn_fantasy_intro_files/20_espn_fantasy_intro_32_0.png)



### 6. This week's list

Now use it for real. `percent_owned` says who is actually available: under half of all ESPN leagues is a fair cut. The page is
dated Monday, December 21, 2026. Set `WEEK` to any Monday for your own list.


```python
WEEK = dt.date(2026, 12, 21)

available = players.filter(pl.col("percent_owned") < 50).select(athlete_id="player_id", owned="percent_owned")
board(SEASON, WEEK).join(available, on="athlete_id").with_columns(expect=pl.col("average") * pl.col("games")).sort(
    "expect", descending=True
).select("player", "team", "owned", "games", pl.col("average", "last_five", "expect").round(1)).head(10)
```




    shape: (10, 7)
    ┌────────────────────┬──────┬───────┬───────┬─────────┬───────────┬────────┐
    │ player             ┆ team ┆ owned ┆ games ┆ average ┆ last_five ┆ expect │
    │ ---                ┆ ---  ┆ ---   ┆ ---   ┆ ---     ┆ ---       ┆ ---    │
    │ str                ┆ str  ┆ f64   ┆ u32   ┆ f64     ┆ f64       ┆ f64    │
    ╞════════════════════╪══════╪═══════╪═══════╪═════════╪═══════════╪════════╡
    │ Ajay Mitchell      ┆ OKC  ┆ 24.27 ┆ 4     ┆ 30.8    ┆ 31.4      ┆ 123.4  │
    │ Christian Braun    ┆ DEN  ┆ 48.17 ┆ 4     ┆ 29.2    ┆ 21.0      ┆ 116.6  │
    │ Jrue Holiday       ┆ POR  ┆ 49.7  ┆ 4     ┆ 28.9    ┆ 25.0      ┆ 115.7  │
    │ Daniss Jenkins     ┆ DET  ┆ 43.63 ┆ 4     ┆ 28.7    ┆ 31.4      ┆ 114.9  │
    │ Paul Reed          ┆ DET  ┆ 25.25 ┆ 4     ┆ 28.3    ┆ 27.2      ┆ 113.1  │
    │ Aday Mara          ┆ OKC  ┆ 49.56 ┆ 4     ┆ 28.1    ┆ 35.2      ┆ 112.5  │
    │ Wendell Carter Jr. ┆ ORL  ┆ 47.04 ┆ 4     ┆ 28.0    ┆ 21.0      ┆ 111.8  │
    │ Jalen Suggs        ┆ ORL  ┆ 45.77 ┆ 4     ┆ 27.5    ┆ 42.2      ┆ 109.9  │
    │ Isaiah Joe         ┆ DET  ┆ 19.32 ┆ 4     ┆ 26.4    ┆ 21.4      ┆ 105.6  │
    │ Grayson Allen      ┆ CHA  ┆ 18.66 ┆ 4     ┆ 26.3    ┆ 28.6      ┆ 105.0  │
    └────────────────────┴──────┴───────┴───────┴─────────┴───────────┴────────┘



**The answer:** count the games. Multiply each free agent's season average by the number of games his team plays this week, and take
the top of that list. Over three seasons that was worth 11 points more per pickup than taking whoever had the best last five
games, or more than 50 a week if you turn over five spots. Chasing the hot hand was the worst of the four.

Two things the test leaves out. It assumes you can start every game, so on a night when your lineup is full an extra game is
worth nothing. And it does not read the injury report, which you should.

To use it for the WNBA, load `wnba.load_wnba_player_boxscore` and ask for the `wfba` scoring. For your own league's settings,
replace `worth` with your points; for a public league, [`espn_fantasy_league_scoring`](../espn_fantasy/reference/espn_fantasy.md#espn_fantasy_league_scoring)
returns them.

## Where to next

- The box scores and schedules behind the recipe: the [NBA tour](04_nba_intro.md)
- Fantasy football on Sleeper: [ratings and fantasy](31_ratings_and_fantasy_intro.md)
- Rosters, drafts, box scores and transactions of a league are on the
  [fantasy reference page](../espn_fantasy/reference/espn_fantasy.md)
- `team_id` starts again at 1 in every league, so join league tables on `league_id` and `team_id` together
