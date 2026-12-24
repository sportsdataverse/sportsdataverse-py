---
title: MLB tutorial
description: "Every pitch since 2015 with its speed, movement and result, every game's plays, official rosters and stats from MLB, and Baseball Savant's leaderboards. No key needed."
sidebar_label: MLB
sidebar_position: 8
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/09_mlb_intro.ipynb
---

# ⚾ Major League Baseball

> This page is the executed notebook [`09_mlb_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/09_mlb_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/09_mlb_intro.ipynb) to run it yourself.

Every pitch since 2015 with its speed, movement and result, every game's plays, official rosters and stats from MLB, and
Baseball Savant's leaderboards. No key needed.

If you know the R package [baseballr](https://billpetti.github.io/baseballr/) or Python's
[pybaseball](https://github.com/jldbc/pybaseball), the data will look familiar. The page ends with a
[recipe](#recipe-when-should-the-starter-come-out): the lineup is coming up for the third time, so does your starter stay in?

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| A season of games or plays | [`load_mlb_schedule`](../mlb/reference/loaders/other.md#load_mlb_schedule), [`load_mlb_pbp`](../mlb/reference/loaders/other.md#load_mlb_pbp) |
| Every pitch of a season | [`load_mlb_statcast`](../mlb/reference/loaders/other.md#load_mlb_statcast) |
| Expected stats, fielding and pitch quality, by season | [`load_mlb_expected_stats`](../mlb/reference/loaders/other.md#load_mlb_expected_stats), [`load_mlb_oaa`](../mlb/reference/loaders/other.md#load_mlb_oaa), [`load_mlb_stuff_plus`](../mlb/reference/loaders/other.md#load_mlb_stuff_plus) |
| Names and ids | [`load_mlb_chadwick_register`](../mlb/reference/additional/chadwick-baseball-bureau-register.md#load_mlb_chadwick_register) |
| Standings, rosters, player stats and leaders from MLB | [`mlb_standings`](../mlb/reference/additional/mlb-stats-api.md#mlb_standings), [`mlb_team_roster`](../mlb/reference/mlb_api/team.md#mlb_team_roster), [`mlb_person_stats`](../mlb/reference/additional/mlb-stats-api.md#mlb_person_stats), [`mlb_stats_leaders`](../mlb/reference/additional/mlb-stats-api.md#mlb_stats_leaders) |
| One game | [`mlb_boxscore`](../mlb/reference/mlb_api/other.md#mlb_boxscore), [`mlb_play_by_play`](../mlb/reference/mlb_api/play.md#mlb_play_by_play), [`mlb_win_probability`](../mlb/reference/mlb_api/other.md#mlb_win_probability) |
| Pitches for a few days, or with a filter | [`mlb_statcast_search`](../mlb/reference/additional/baseball-savant-statcast.md#mlb_statcast_search) |
| Savant's leaderboards | [`mlb_statcast_leaderboard_sprint_speed`](../mlb/reference/mlb_statcast/leaderboard.md#mlb_statcast_leaderboard_sprint_speed), [`mlb_statcast_leaderboard_bat_tracking`](../mlb/reference/mlb_statcast/leaderboard.md#mlb_statcast_leaderboard_bat_tracking) and 35 more |

The `load_*` functions download finished files, so they are the quick way to a whole season. The `mlb_*` functions ask MLB or
Savant when you call them.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import mlb

SEASON = 2026
```

## The season's games

[`load_mlb_schedule`](../mlb/reference/loaders/other.md#load_mlb_schedule) has one row per game. `game_type` is `S` for spring
training, `R` for the regular season, `F`, `D`, `L` and `W` for the playoff rounds. The World Series:


```python
games = mlb.load_mlb_schedule([SEASON])
world_series = (
    games.filter(pl.col("game_type") == "W")
    .sort("game_datetime")
    .select("game_pk", "game_date", "away_team_name", "away_score", "home_team_name", "home_score")
)
world_series
```




    shape: (5, 6)
    ┌─────────┬────────────┬───────────────────┬────────────┬───────────────────┬────────────┐
    │ game_pk ┆ game_date  ┆ away_team_name    ┆ away_score ┆ home_team_name    ┆ home_score │
    │ ---     ┆ ---        ┆ ---               ┆ ---        ┆ ---               ┆ ---        │
    │ i64     ┆ str        ┆ str               ┆ i64        ┆ str               ┆ i64        │
    ╞═════════╪════════════╪═══════════════════╪════════════╪═══════════════════╪════════════╡
    │ 849805  ┆ 2026-10-23 ┆ Tampa Bay Rays    ┆ 2          ┆ Milwaukee Brewers ┆ 3          │
    │ 849802  ┆ 2026-10-24 ┆ Tampa Bay Rays    ┆ 4          ┆ Milwaukee Brewers ┆ 5          │
    │ 849804  ┆ 2026-10-26 ┆ Milwaukee Brewers ┆ 10         ┆ Tampa Bay Rays    ┆ 1          │
    │ 849803  ┆ 2026-10-27 ┆ Milwaukee Brewers ┆ 3          ┆ Tampa Bay Rays    ┆ 4          │
    │ 849799  ┆ 2026-10-28 ┆ Milwaukee Brewers ┆ 4          ┆ Tampa Bay Rays    ┆ 1          │
    └─────────┴────────────┴───────────────────┴────────────┴───────────────────┴────────────┘



`game_pk` is MLB's id for a game. Every one-game function takes it, and so do the joins below.


```python
final_game = world_series["game_pk"][-1]
final_game
```




    849799



## Names for the ids

Most season files identify players by MLB's number alone. The
[Chadwick register](../mlb/reference/additional/chadwick-baseball-bureau-register.md#load_mlb_chadwick_register) turns that number into a name, and into the
player's id at Baseball-Reference, FanGraphs or Retrosheet.


```python
names = (
    mlb.load_mlb_chadwick_register()
    .filter(pl.col("key_mlbam").is_not_null())
    .select(
        player_id="key_mlbam",
        player=pl.concat_str("name_first", "name_last", separator=" "),
        fangraphs="key_fangraphs",
        bbref="key_bbref",
    )
)
names.filter(pl.col("player") == "Aaron Judge")
```




    shape: (1, 4)
    ┌───────────┬─────────────┬───────────┬───────────┐
    │ player_id ┆ player      ┆ fangraphs ┆ bbref     │
    │ ---       ┆ ---         ┆ ---       ┆ ---       │
    │ i64       ┆ str         ┆ i64       ┆ str       │
    ╞═══════════╪═════════════╪═══════════╪═══════════╡
    │ 592450    ┆ Aaron Judge ┆ 15640     ┆ judgeaa01 │
    └───────────┴─────────────┴───────────┴───────────┘



## Who has been lucky at the plate?

[`load_mlb_expected_stats`](../mlb/reference/loaders/other.md#load_mlb_expected_stats) sets each hitter's wOBA (weighted on-base
average, which counts a homer for more than a single) beside the wOBA his contact deserved. A big gap is usually luck,
fielding or speed, and the first two don't last.


```python
hitters = (
    mlb.load_mlb_expected_stats([SEASON])
    .filter(pl.col("pa") >= 400)
    .join(names, left_on="batter", right_on="player_id")
    .with_columns(gap=pl.col("woba") - pl.col("xwoba"))
)
hitters.select("player", "pa", pl.col("woba", "xwoba", "gap").round(3)).sort("gap").head(6)
```




    shape: (6, 5)
    ┌────────────────┬─────┬───────┬───────┬────────┐
    │ player         ┆ pa  ┆ woba  ┆ xwoba ┆ gap    │
    │ ---            ┆ --- ┆ ---   ┆ ---   ┆ ---    │
    │ str            ┆ i64 ┆ f64   ┆ f64   ┆ f64    │
    ╞════════════════╪═════╪═══════╪═══════╪════════╡
    │ J. T. Realmuto ┆ 468 ┆ 0.28  ┆ 0.319 ┆ -0.04  │
    │ Salvador Pérez ┆ 630 ┆ 0.291 ┆ 0.329 ┆ -0.038 │
    │ Juan Soto      ┆ 482 ┆ 0.386 ┆ 0.424 ┆ -0.038 │
    │ Corey Seager   ┆ 437 ┆ 0.324 ┆ 0.36  ┆ -0.037 │
    │ JJ Wetherholt  ┆ 620 ┆ 0.325 ┆ 0.361 ┆ -0.036 │
    │ Trent Grisham  ┆ 485 ┆ 0.313 ┆ 0.35  ┆ -0.036 │
    └────────────────┴─────┴───────┴───────┴────────┘



Those are the unlucky ones. The hitters whose results ran ahead of their contact:


```python
hitters.select("player", "pa", pl.col("woba", "xwoba", "gap").round(3)).sort("gap", descending=True).head(6)
```




    shape: (6, 5)
    ┌──────────────────┬─────┬───────┬───────┬───────┐
    │ player           ┆ pa  ┆ woba  ┆ xwoba ┆ gap   │
    │ ---              ┆ --- ┆ ---   ┆ ---   ┆ ---   │
    │ str              ┆ i64 ┆ f64   ┆ f64   ┆ f64   │
    ╞══════════════════╪═════╪═══════╪═══════╪═══════╡
    │ Chandler Simpson ┆ 615 ┆ 0.32  ┆ 0.268 ┆ 0.053 │
    │ Javier Sanoja    ┆ 492 ┆ 0.357 ┆ 0.307 ┆ 0.05  │
    │ Ceddanne Rafaela ┆ 576 ┆ 0.341 ┆ 0.294 ┆ 0.047 │
    │ Oneil Cruz       ┆ 420 ┆ 0.382 ┆ 0.337 ┆ 0.045 │
    │ Mickey Moniak    ┆ 436 ┆ 0.324 ┆ 0.283 ┆ 0.041 │
    │ Nolan Arenado    ┆ 599 ┆ 0.353 ┆ 0.312 ┆ 0.041 │
    └──────────────────┴─────┴───────┴───────┴───────┘



## The best gloves

[`load_mlb_oaa`](../mlb/reference/loaders/other.md#load_mlb_oaa) counts outs above average: how many more plays a fielder made than
an average one would have. `position` uses scorecard numbers (6 is shortstop, 8 is center field). The id in this file is text,
so turn it into a number before the join.


```python
(
    mlb.load_mlb_oaa([SEASON])
    .with_columns(pl.col("fielder_id").cast(pl.Int64))
    .join(names, left_on="fielder_id", right_on="player_id")
    .sort("oaa", descending=True)
    .select("player", "position", "opportunities", pl.col("oaa").round(1))
    .head(8)
)
```




    shape: (8, 4)
    ┌─────────────────────┬──────────┬───────────────┬──────┐
    │ player              ┆ position ┆ opportunities ┆ oaa  │
    │ ---                 ┆ ---      ┆ ---           ┆ ---  │
    │ str                 ┆ i64      ┆ u32           ┆ f64  │
    ╞═════════════════════╪══════════╪═══════════════╪══════╡
    │ Corbin Carroll      ┆ 9        ┆ 670           ┆ 18.1 │
    │ Cody Bellinger      ┆ 7        ┆ 418           ┆ 18.1 │
    │ Taylor Walls        ┆ 6        ┆ 361           ┆ 18.0 │
    │ Pete Crow-Armstrong ┆ 8        ┆ 664           ┆ 15.6 │
    │ JJ Wetherholt       ┆ 4        ┆ 416           ┆ 14.0 │
    │ Mookie Betts        ┆ 6        ┆ 322           ┆ 13.9 │
    │ Randy Arozarena     ┆ 7        ┆ 568           ┆ 13.1 │
    │ Michael Harris      ┆ 8        ┆ 604           ┆ 12.5 │
    └─────────────────────┴──────────┴───────────────┴──────┘



## Every pitch

[`load_mlb_statcast`](../mlb/reference/loaders/other.md#load_mlb_statcast) is the big one: a row per pitch and 120 columns, spring
training included. What do pitchers throw, how hard, and how often does a swing miss?


```python
pitches = mlb.load_mlb_statcast([SEASON]).filter(pl.col("game_type") == "R")
miss = pl.col("description").is_in(["swinging_strike", "swinging_strike_blocked", "foul_tip"])
swing = miss | pl.col("description").is_in(["foul", "hit_into_play"])
(
    pitches.group_by("pitch_name")
    .agg(
        thrown=pl.len(),
        mph=pl.col("release_speed").mean().round(1),
        spin=pl.col("release_spin_rate").mean().round(0),
        miss_rate=(miss.sum() / swing.sum()).round(3),
    )
    .sort("thrown", descending=True)
    .head(8)
)
```




    shape: (8, 5)
    ┌─────────────────┬────────┬──────┬────────┬───────────┐
    │ pitch_name      ┆ thrown ┆ mph  ┆ spin   ┆ miss_rate │
    │ ---             ┆ ---    ┆ ---  ┆ ---    ┆ ---       │
    │ str             ┆ u32    ┆ f64  ┆ f64    ┆ f64       │
    ╞═════════════════╪════════╪══════╪════════╪═══════════╡
    │ 4-Seam Fastball ┆ 219170 ┆ 94.8 ┆ 2314.0 ┆ 0.219     │
    │ Sinker          ┆ 118801 ┆ 94.1 ┆ 2200.0 ┆ 0.136     │
    │ Slider          ┆ 93540  ┆ 86.3 ┆ 2434.0 ┆ 0.334     │
    │ Changeup        ┆ 79841  ┆ 86.0 ┆ 1754.0 ┆ 0.314     │
    │ Sweeper         ┆ 59340  ┆ 82.8 ┆ 2595.0 ┆ 0.312     │
    │ Cutter          ┆ 57248  ┆ 89.8 ┆ 2390.0 ┆ 0.229     │
    │ Curveball       ┆ 45409  ┆ 80.2 ┆ 2605.0 ┆ 0.306     │
    │ Split-Finger    ┆ 23080  ┆ 86.6 ┆ 1369.0 ┆ 0.344     │
    └─────────────────┴────────┴──────┴────────┴───────────┘



The hardest-hit home runs of the season:


```python
(
    pitches.filter(pl.col("events") == "home_run")
    .sort("launch_speed", descending=True, nulls_last=True)
    .select("game_date", "player_name", "launch_speed", "launch_angle", "hit_distance_sc")
    .head(8)
)
```




    shape: (8, 5)
    ┌────────────┬─────────────────┬──────────────┬──────────────┬─────────────────┐
    │ game_date  ┆ player_name     ┆ launch_speed ┆ launch_angle ┆ hit_distance_sc │
    │ ---        ┆ ---             ┆ ---          ┆ ---          ┆ ---             │
    │ str        ┆ str             ┆ f64          ┆ f64          ┆ f64             │
    ╞════════════╪═════════════════╪══════════════╪══════════════╪═════════════════╡
    │ 2026-09-10 ┆ Cruz, Oneil     ┆ 117.4        ┆ 25.0         ┆ 433.0           │
    │ 2026-04-22 ┆ Cruz, Oneil     ┆ 116.9        ┆ 30.0         ┆ 432.0           │
    │ 2026-09-13 ┆ Adell, Jo       ┆ 116.8        ┆ 29.0         ┆ 451.0           │
    │ 2026-06-13 ┆ Walker, Jordan  ┆ 116.6        ┆ 24.0         ┆ 454.0           │
    │ 2026-04-13 ┆ Judge, Aaron    ┆ 116.2        ┆ 26.0         ┆ 456.0           │
    │ 2026-04-18 ┆ Alvarez, Yordan ┆ 116.2        ┆ 28.0         ┆ 421.0           │
    │ 2026-06-26 ┆ Goodman, Hunter ┆ 116.2        ┆ 27.0         ┆ 451.0           │
    │ 2026-09-08 ┆ Montes, Lazaro  ┆ 116.1        ┆ 24.0         ┆ 474.0           │
    └────────────┴─────────────────┴──────────────┴──────────────┴─────────────────┘



`player_name` is the batter here. For the pitcher, join `names` on the `pitcher` column.

Which pitches are nastiest on speed and movement alone?
[`load_mlb_stuff_plus`](../mlb/reference/loaders/other.md#load_mlb_stuff_plus) grades them with 100 as average. Here are the best
that were thrown at least 500 times:


```python
(
    mlb.load_mlb_stuff_plus([SEASON])
    .join(pitches.group_by("pitcher", "pitch_type").agg(thrown=pl.len()), on=["pitcher", "pitch_type"])
    .filter(pl.col("thrown") >= 500)
    .join(names, left_on="pitcher", right_on="player_id")
    .sort("stuff_plus", descending=True)
    .select("player", "pitch_type", "thrown", pl.col("stuff_plus").round(1))
    .head(8)
)
```




    shape: (8, 4)
    ┌─────────────────┬────────────┬────────┬────────────┐
    │ player          ┆ pitch_type ┆ thrown ┆ stuff_plus │
    │ ---             ┆ ---        ┆ ---    ┆ ---        │
    │ str             ┆ str        ┆ u32    ┆ f64        │
    ╞═════════════════╪════════════╪════════╪════════════╡
    │ Emerson Hancock ┆ SI         ┆ 508    ┆ 108.1      │
    │ Freddy Peralta  ┆ CH         ┆ 693    ┆ 107.5      │
    │ Tarik Skubal    ┆ FF         ┆ 896    ┆ 106.2      │
    │ Kevin Gausman   ┆ FF         ┆ 1521   ┆ 105.7      │
    │ Sandy Alcántara ┆ CH         ┆ 681    ┆ 105.6      │
    │ Mason Miller    ┆ FF         ┆ 555    ┆ 105.5      │
    │ Landen Roupp    ┆ CH         ┆ 552    ┆ 105.2      │
    │ Tyler Rogers    ┆ SI         ┆ 773    ┆ 105.0      │
    └─────────────────┴────────────┴────────┴────────────┘



## Every plate appearance

[`load_mlb_pbp`](../mlb/reference/loaders/other.md#load_mlb_pbp) has a row per plate appearance of the regular season and postseason, with MLB's own
description and the score afterwards. The games that ended on the last swing are the ones where the final play is in the bottom
half and puts the home team ahead. How do walk-offs happen?


```python
plays = mlb.load_mlb_pbp([SEASON]).sort("game_pk", "at_bat_index")
walk_offs = (
    plays.group_by("game_pk", maintain_order=True)
    .last()
    .filter(
        (pl.col("half_inning") == "bottom") & (pl.col("inning") >= 9) & (pl.col("home_score") > pl.col("away_score"))
    )
)
walk_offs.group_by("event").agg(games=pl.len()).sort("games", descending=True).head(6)
```




    shape: (6, 2)
    ┌─────────────────┬───────┐
    │ event           ┆ games │
    │ ---             ┆ ---   │
    │ str             ┆ u32   │
    ╞═════════════════╪═══════╡
    │ Single          ┆ 99    │
    │ Home Run        ┆ 57    │
    │ Double          ┆ 15    │
    │ Sac Fly         ┆ 10    │
    │ Fielders Choice ┆ 6     │
    │ Walk            ┆ 5     │
    └─────────────────┴───────┘



And how a season of plate appearances ends:


```python
(
    plays.group_by("event")
    .agg(plays=pl.len())
    .with_columns(share=(pl.col("plays") / pl.col("plays").sum()).round(3))
    .sort("plays", descending=True)
    .head(8)
)
```




    shape: (8, 3)
    ┌───────────┬───────┬───────┐
    │ event     ┆ plays ┆ share │
    │ ---       ┆ ---   ┆ ---   │
    │ str       ┆ u32   ┆ f64   │
    ╞═══════════╪═══════╪═══════╡
    │ Strikeout ┆ 41298 ┆ 0.221 │
    │ Groundout ┆ 31225 ┆ 0.167 │
    │ Single    ┆ 26512 ┆ 0.142 │
    │ Flyout    ┆ 24228 ┆ 0.129 │
    │ Walk      ┆ 16038 ┆ 0.086 │
    │ Lineout   ┆ 10539 ┆ 0.056 │
    │ Pop Out   ┆ 8947  ┆ 0.048 │
    │ Double    ┆ 7576  ┆ 0.04  │
    └───────────┴───────┴───────┘



## Straight from MLB

These calls are live. [`mlb_schedule`](../mlb/reference/additional/mlb-stats-api.md#mlb_schedule),
[`mlb_standings`](../mlb/reference/additional/mlb-stats-api.md#mlb_standings), [`mlb_teams`](../mlb/reference/additional/mlb-stats-api.md#mlb_teams) and
[`mlb_person_stats`](../mlb/reference/additional/mlb-stats-api.md#mlb_person_stats) return MLB's raw reply, so pass it to the matching
`parse_` function to get a table. The rest of the `mlb_*` functions give you a table directly.


```python
mlb.parse_mlb_api_schedule(mlb.mlb_schedule(date="2026-07-01")).select(
    "game_pk",
    "status_detailed_state",
    "teams_away_team_name",
    "teams_away_score",
    "teams_home_team_name",
    "teams_home_score",
).head()
```




    shape: (5, 6)
    ┌─────────┬─────────────────┬─────────────────┬─────────────────┬─────────────────┬────────────────┐
    │ game_pk ┆ status_detailed ┆ teams_away_team ┆ teams_away_scor ┆ teams_home_team ┆ teams_home_sco │
    │ ---     ┆ _state          ┆ _name           ┆ e               ┆ _name           ┆ re             │
    │ i64     ┆ ---             ┆ ---             ┆ ---             ┆ ---             ┆ ---            │
    │         ┆ str             ┆ str             ┆ i64             ┆ str             ┆ i64            │
    ╞═════════╪═════════════════╪═════════════════╪═════════════════╪═════════════════╪════════════════╡
    │ 824818  ┆ Final           ┆ Chicago White   ┆ 1               ┆ Baltimore       ┆ 6              │
    │         ┆                 ┆ Sox             ┆                 ┆ Orioles         ┆                │
    │ 824419  ┆ Final           ┆ Texas Rangers   ┆ 4               ┆ Cleveland       ┆ 9              │
    │         ┆                 ┆                 ┆                 ┆ Guardians       ┆                │
    │ 824740  ┆ Final           ┆ Washington      ┆ 10              ┆ Boston Red Sox  ┆ 2              │
    │         ┆                 ┆ Nationals       ┆                 ┆                 ┆                │
    │ 823530  ┆ Final           ┆ Detroit Tigers  ┆ 6               ┆ New York        ┆ 2              │
    │         ┆                 ┆                 ┆                 ┆ Yankees         ┆                │
    │ 824660  ┆ Final           ┆ San Diego       ┆ 3               ┆ Chicago Cubs    ┆ 23             │
    │         ┆                 ┆ Padres          ┆                 ┆                 ┆                │
    └─────────┴─────────────────┴─────────────────┴─────────────────┴─────────────────┴────────────────┘




```python
mlb.parse_mlb_api_standings(mlb.mlb_standings(season=SEASON)).select(
    "team_name", "wins", "losses", "winning_percentage", "games_back"
).sort("wins", descending=True).head(8)
```




    shape: (8, 5)
    ┌───────────┬──────┬────────┬────────────────────┬────────────┐
    │ team_name ┆ wins ┆ losses ┆ winning_percentage ┆ games_back │
    │ ---       ┆ ---  ┆ ---    ┆ ---                ┆ ---        │
    │ str       ┆ i64  ┆ i64    ┆ str                ┆ str        │
    ╞═══════════╪══════╪════════╪════════════════════╪════════════╡
    │ Brewers   ┆ 103  ┆ 59     ┆ .636               ┆ -          │
    │ Dodgers   ┆ 100  ┆ 62     ┆ .617               ┆ -          │
    │ Rays      ┆ 98   ┆ 64     ┆ .605               ┆ -          │
    │ Braves    ┆ 94   ┆ 68     ┆ .580               ┆ -          │
    │ Yankees   ┆ 93   ┆ 68     ┆ .578               ┆ 4.5        │
    │ Padres    ┆ 91   ┆ 71     ┆ .562               ┆ 9.0        │
    │ Cubs      ┆ 89   ┆ 73     ┆ .549               ┆ 14.0       │
    │ Phillies  ┆ 88   ┆ 74     ┆ .543               ┆ 6.0        │
    └───────────┴──────┴────────┴────────────────────┴────────────┘



Team ids come from [`mlb_teams`](../mlb/reference/additional/mlb-stats-api.md#mlb_teams). The Yankees are 147:


```python
mlb.mlb_team_roster(team_id=147, season=SEASON).select(
    "jersey_number", "person_id", "person_full_name", "position_abbreviation"
).head()
```




    shape: (5, 4)
    ┌───────────────┬───────────┬──────────────────┬───────────────────────┐
    │ jersey_number ┆ person_id ┆ person_full_name ┆ position_abbreviation │
    │ ---           ┆ ---       ┆ ---              ┆ ---                   │
    │ str           ┆ i64       ┆ str              ┆ str                   │
    ╞═══════════════╪═══════════╪══════════════════╪═══════════════════════╡
    │ 99            ┆ 592450    ┆ Aaron Judge      ┆ RF                    │
    │ 39            ┆ 645305    ┆ Ali Sánchez      ┆ C                     │
    │ 57            ┆ 683409    ┆ Angel Chivilli   ┆ P                     │
    │ 11            ┆ 683011    ┆ Anthony Volpe    ┆ SS                    │
    │ 28            ┆ 669224    ┆ Austin Wells     ┆ C                     │
    └───────────────┴───────────┴──────────────────┴───────────────────────┘



One player: who he is, and his season.


```python
JUDGE = 592450
mlb.mlb_person(person_id=JUDGE).select(
    "full_name", "primary_number", "birth_date", "height", "weight", "mlb_debut_date"
)
```




    shape: (1, 6)
    ┌─────────────┬────────────────┬────────────┬────────┬────────┬────────────────┐
    │ full_name   ┆ primary_number ┆ birth_date ┆ height ┆ weight ┆ mlb_debut_date │
    │ ---         ┆ ---            ┆ ---        ┆ ---    ┆ ---    ┆ ---            │
    │ str         ┆ str            ┆ str        ┆ str    ┆ i64    ┆ str            │
    ╞═════════════╪════════════════╪════════════╪════════╪════════╪════════════════╡
    │ Aaron Judge ┆ 99             ┆ 1992-04-26 ┆ 6' 7"  ┆ 282    ┆ 2016-08-13     │
    └─────────────┴────────────────┴────────────┴────────┴────────┴────────────────┘




```python
mlb.parse_mlb_api_person_stats(
    mlb.mlb_person_stats(person_id=JUDGE, stats="season", group="hitting", season=SEASON)
).select("season", "stat_games_played", "stat_home_runs", "stat_rbi", "stat_avg", "stat_obp", "stat_slg", "stat_ops")
```




    shape: (1, 8)
    ┌────────┬─────────────────┬────────────────┬──────────┬──────────┬──────────┬──────────┬──────────┐
    │ season ┆ stat_games_play ┆ stat_home_runs ┆ stat_rbi ┆ stat_avg ┆ stat_obp ┆ stat_slg ┆ stat_ops │
    │ ---    ┆ ed              ┆ ---            ┆ ---      ┆ ---      ┆ ---      ┆ ---      ┆ ---      │
    │ str    ┆ ---             ┆ i64            ┆ i64      ┆ str      ┆ str      ┆ str      ┆ str      │
    │        ┆ i64             ┆                ┆          ┆          ┆          ┆          ┆          │
    ╞════════╪═════════════════╪════════════════╪══════════╪══════════╪══════════╪══════════╪══════════╡
    │ 2026   ┆ 66              ┆ 18             ┆ 41       ┆ .241     ┆ .360     ┆ .511     ┆ .871     │
    └────────┴─────────────────┴────────────────┴──────────┴──────────┴──────────┴──────────┴──────────┘



League leaders come back as MLB's nested reply. Pull out the parts you want:


```python
reply = mlb.mlb_stats_leaders(leader_categories="homeRuns", season=SEASON, stat_group="hitting", limit=8)
pl.DataFrame(
    [
        {"rank": row["rank"], "player": row["person"]["fullName"], "team": row["team"]["name"], "homers": row["value"]}
        for row in reply["leagueLeaders"][0]["leaders"]
    ]
)
```




    shape: (8, 4)
    ┌──────┬─────────────────────┬───────────────────────┬────────┐
    │ rank ┆ player              ┆ team                  ┆ homers │
    │ ---  ┆ ---                 ┆ ---                   ┆ ---    │
    │ i64  ┆ str                 ┆ str                   ┆ str    │
    ╞══════╪═════════════════════╪═══════════════════════╪════════╡
    │ 1    ┆ Pete Crow-Armstrong ┆ Chicago Cubs          ┆ 45     │
    │ 1    ┆ Kyle Schwarber      ┆ Philadelphia Phillies ┆ 45     │
    │ 3    ┆ Pete Alonso         ┆ Baltimore Orioles     ┆ 43     │
    │ 4    ┆ Yordan Alvarez      ┆ Houston Astros        ┆ 42     │
    │ 4    ┆ Junior Caminero     ┆ Tampa Bay Rays        ┆ 42     │
    │ 6    ┆ Hunter Goodman      ┆ Colorado Rockies      ┆ 41     │
    │ 6    ┆ Matt Olson          ┆ Atlanta Braves        ┆ 41     │
    │ 6    ┆ Ben Rice            ┆ New York Yankees      ┆ 41     │
    └──────┴─────────────────────┴───────────────────────┴────────┘



### One game

The box score has a row per player. Hitting, pitching and fielding are all there, in columns that start with
`stats_batting_`, `stats_pitching_` and `stats_fielding_`. The final game's best days at the plate:


```python
box = mlb.mlb_boxscore(game_pk=final_game)
box.select(
    "team_name",
    "person_full_name",
    "position_abbreviation",
    pl.col("stats_batting_at_bats", "stats_batting_hits", "stats_batting_home_runs", "stats_batting_rbi"),
).sort("stats_batting_hits", descending=True, nulls_last=True).head(8)
```




    shape: (8, 7)
    ┌──────────────┬─────────────┬─────────────┬─────────────┬─────────────┬─────────────┬─────────────┐
    │ team_name    ┆ person_full ┆ position_ab ┆ stats_batti ┆ stats_batti ┆ stats_batti ┆ stats_batti │
    │ ---          ┆ _name       ┆ breviation  ┆ ng_at_bats  ┆ ng_hits     ┆ ng_home_run ┆ ng_rbi      │
    │ str          ┆ ---         ┆ ---         ┆ ---         ┆ ---         ┆ s           ┆ ---         │
    │              ┆ str         ┆ str         ┆ f64         ┆ f64         ┆ ---         ┆ f64         │
    │              ┆             ┆             ┆             ┆             ┆ f64         ┆             │
    ╞══════════════╪═════════════╪═════════════╪═════════════╪═════════════╪═════════════╪═════════════╡
    │ Tampa Bay    ┆ Chandler    ┆ LF          ┆ 4.0         ┆ 2.0         ┆ 0.0         ┆ 1.0         │
    │ Rays         ┆ Simpson     ┆             ┆             ┆             ┆             ┆             │
    │ Milwaukee    ┆ Cooper      ┆ SS          ┆ 3.0         ┆ 2.0         ┆ 0.0         ┆ 2.0         │
    │ Brewers      ┆ Pratt       ┆             ┆             ┆             ┆             ┆             │
    │ Milwaukee    ┆ Brice       ┆ 2B          ┆ 4.0         ┆ 2.0         ┆ 0.0         ┆ 0.0         │
    │ Brewers      ┆ Turang      ┆             ┆             ┆             ┆             ┆             │
    │ Tampa Bay    ┆ Liam Hicks  ┆ C           ┆ 3.0         ┆ 1.0         ┆ 0.0         ┆ 0.0         │
    │ Rays         ┆             ┆             ┆             ┆             ┆             ┆             │
    │ Tampa Bay    ┆ Junior      ┆ 3B          ┆ 4.0         ┆ 1.0         ┆ 0.0         ┆ 0.0         │
    │ Rays         ┆ Caminero    ┆             ┆             ┆             ┆             ┆             │
    │ Milwaukee    ┆ Jackson     ┆ LF          ┆ 4.0         ┆ 1.0         ┆ 0.0         ┆ 0.0         │
    │ Brewers      ┆ Chourio     ┆             ┆             ┆             ┆             ┆             │
    │ Milwaukee    ┆ Garrett     ┆ CF          ┆ 3.0         ┆ 1.0         ┆ 0.0         ┆ 0.0         │
    │ Brewers      ┆ Mitchell    ┆             ┆             ┆             ┆             ┆             │
    │ Milwaukee    ┆ David       ┆ 3B          ┆ 4.0         ┆ 1.0         ┆ 0.0         ┆ 1.0         │
    │ Brewers      ┆ Hamilton    ┆             ┆             ┆             ┆             ┆             │
    └──────────────┴─────────────┴─────────────┴─────────────┴─────────────┴─────────────┴─────────────┘



[`mlb_win_probability`](../mlb/reference/mlb_api/other.md#mlb_win_probability) has the home team's chance after every play, which
makes a chart:


```python
wp = mlb.mlb_win_probability(game_pk=final_game)
final = world_series.row(-1, named=True)

fig, ax = plt.subplots(figsize=(9, 3.6))
ax.plot(wp["at_bat_index"], wp["home_team_win_probability"], color="#1f4e79", lw=2)
ax.axhline(50, color="#999999", lw=0.8)
ax.set(ylim=(0, 100), xlabel="Plate appearance", ylabel=f"{final['home_team_name']} chance (%)")
ax.set_title(
    f"{final['away_team_name']} {final['away_score']}, {final['home_team_name']} {final['home_score']}", loc="left"
)
ax.spines[["top", "right"]].set_visible(False)
```



![png](09_mlb_intro_files/09_mlb_intro_38_0.png)



### Awards and the draft


```python
pl.concat(
    [
        mlb.mlb_award_recipients(award_id=award, season=SEASON).select(
            award=pl.lit(label), winner=pl.col("player_name_first_last")
        )
        for label, award in {"AL MVP": "ALMVP", "NL MVP": "NLMVP", "AL Cy Young": "ALCY", "NL Cy Young": "NLCY"}.items()
    ]
)
```




    shape: (4, 2)
    ┌─────────────┬─────────────────────┐
    │ award       ┆ winner              │
    │ ---         ┆ ---                 │
    │ str         ┆ str                 │
    ╞═════════════╪═════════════════════╡
    │ AL MVP      ┆ Yordan Alvarez      │
    │ NL MVP      ┆ Pete Crow-Armstrong │
    │ AL Cy Young ┆ Cam Schlittler      │
    │ NL Cy Young ┆ Jacob Misiorowski   │
    └─────────────┴─────────────────────┘



The [`mlb_draft`](../mlb/reference/mlb_api/draft.md#mlb_draft) reply nests picks inside rounds, so ask for the raw version:


```python
draft = mlb.mlb_draft(year=SEASON, return_parsed=False)
pl.DataFrame(
    [
        {
            "pick": pick["pickNumber"],
            "player": pick["person"]["fullName"],
            "position": pick["person"]["primaryPosition"]["abbreviation"],
            "school": pick["school"]["name"],
            "team": pick["team"]["name"],
        }
        for pick in draft["drafts"]["rounds"][0]["picks"][:8]
    ]
)
```




    shape: (8, 5)
    ┌──────┬────────────────┬──────────┬─────────────────────────┬──────────────────────┐
    │ pick ┆ player         ┆ position ┆ school                  ┆ team                 │
    │ ---  ┆ ---            ┆ ---      ┆ ---                     ┆ ---                  │
    │ i64  ┆ str            ┆ str      ┆ str                     ┆ str                  │
    ╞══════╪════════════════╪══════════╪═════════════════════════╪══════════════════════╡
    │ 1    ┆ Roch Cholowsky ┆ SS       ┆ UCLA                    ┆ Chicago White Sox    │
    │ 2    ┆ Grady Emerson  ┆ SS       ┆ Fort Worth Christian HS ┆ Tampa Bay Rays       │
    │ 3    ┆ Vahn Lackey    ┆ C        ┆ Georgia Tech            ┆ Minnesota Twins      │
    │ 4    ┆ Jackson Flora  ┆ P        ┆ UC Santa Barbara        ┆ San Francisco Giants │
    │ 5    ┆ Derek Curiel   ┆ OF       ┆ LSU                     ┆ Pittsburgh Pirates   │
    │ 6    ┆ Zion Rose      ┆ CF       ┆ Louisville              ┆ Kansas City Royals   │
    │ 7    ┆ Eric Booth Jr. ┆ OF       ┆ Oak Grove HS            ┆ Baltimore Orioles    │
    │ 8    ┆ Drew Burress   ┆ OF       ┆ Georgia Tech            ┆ Athletics            │
    └──────┴────────────────┴──────────┴─────────────────────────┴──────────────────────┘



## Straight from Baseball Savant

[`mlb_statcast_search`](../mlb/reference/additional/baseball-savant-statcast.md#mlb_statcast_search) runs the search on Savant's site. Use it for a few
days, or to filter by player, pitch or result. It splits long date ranges for you.


```python
mlb.mlb_statcast_search(start_dt="2026-07-01", end_dt="2026-07-02", at_bat_result="home_run").select(
    "game_date", "player_name", "pitch_type", "release_speed", "launch_speed", "hit_distance_sc"
).sort("launch_speed", descending=True, nulls_last=True).head()
```




    shape: (5, 6)
    ┌────────────┬────────────────┬────────────┬───────────────┬──────────────┬─────────────────┐
    │ game_date  ┆ player_name    ┆ pitch_type ┆ release_speed ┆ launch_speed ┆ hit_distance_sc │
    │ ---        ┆ ---            ┆ ---        ┆ ---           ┆ ---          ┆ ---             │
    │ str        ┆ str            ┆ str        ┆ f64           ┆ f64          ┆ f64             │
    ╞════════════╪════════════════╪════════════╪═══════════════╪══════════════╪═════════════════╡
    │ 2026-07-01 ┆ Bell, Josh     ┆ SL         ┆ 87.1          ┆ 112.6        ┆ 452.0           │
    │ 2026-07-01 ┆ Rosario, Amed  ┆ SL         ┆ 89.9          ┆ 110.9        ┆ 361.0           │
    │ 2026-07-01 ┆ Ramos, Heliot  ┆ SI         ┆ 90.8          ┆ 110.7        ┆ 427.0           │
    │ 2026-07-01 ┆ O'Neill, Tyler ┆ ST         ┆ 82.8          ┆ 109.5        ┆ 430.0           │
    │ 2026-07-01 ┆ Song, Sung-Mun ┆ FF         ┆ 94.1          ┆ 107.7        ┆ 385.0           │
    └────────────┴────────────────┴────────────┴───────────────┴──────────────┴─────────────────┘



The leaderboards take a `year`. Who runs fastest, and who swings hardest?


```python
mlb.mlb_statcast_leaderboard_sprint_speed(year=SEASON).select(
    "last_name, first_name", "team", "position", "competitive_runs", "sprint_speed"
).sort("sprint_speed", descending=True).head(6)
```




    shape: (6, 5)
    ┌───────────────────────┬──────┬──────────┬──────────────────┬──────────────┐
    │ last_name, first_name ┆ team ┆ position ┆ competitive_runs ┆ sprint_speed │
    │ ---                   ┆ ---  ┆ ---      ┆ ---              ┆ ---          │
    │ str                   ┆ str  ┆ str      ┆ i64              ┆ f64          │
    ╞═══════════════════════╪══════╪══════════╪══════════════════╪══════════════╡
    │ Cauley, Cam           ┆ TEX  ┆ CF       ┆ 24               ┆ 30.5         │
    │ Bolte, Henry          ┆ ATH  ┆ CF       ┆ 199              ┆ 30.5         │
    │ Jorge, Carlos         ┆ CIN  ┆ CF       ┆ 16               ┆ 30.4         │
    │ White, Eli            ┆ BOS  ┆ RF       ┆ 108              ┆ 30.3         │
    │ Mateo, Jorge          ┆ TB   ┆ SS       ┆ 75               ┆ 30.2         │
    │ Troy, Tommy           ┆ AZ   ┆ LF       ┆ 55               ┆ 30.1         │
    └───────────────────────┴──────┴──────────┴──────────────────┴──────────────┘




```python
mlb.mlb_statcast_leaderboard_bat_tracking(year=SEASON, type="batter").select(
    "name", "swings_competitive", "avg_bat_speed", "hard_swing_rate", "swing_length"
).sort("avg_bat_speed", descending=True).head(6)
```




    shape: (6, 5)
    ┌───────────────────┬────────────────────┬───────────────┬─────────────────┬──────────────┐
    │ name              ┆ swings_competitive ┆ avg_bat_speed ┆ hard_swing_rate ┆ swing_length │
    │ ---               ┆ ---                ┆ ---           ┆ ---             ┆ ---          │
    │ str               ┆ i64                ┆ f64           ┆ f64             ┆ f64          │
    ╞═══════════════════╪════════════════════╪═══════════════╪═════════════════╪══════════════╡
    │ Caminero, Junior  ┆ 1064               ┆ 79.448459     ┆ 0.848684        ┆ 8.710483     │
    │ Walker, Jordan    ┆ 1100               ┆ 79.262162     ┆ 0.854545        ┆ 8.336535     │
    │ Kurtz, Nick       ┆ 668                ┆ 78.191794     ┆ 0.803892        ┆ 7.759191     │
    │ Smith, Cam        ┆ 1021               ┆ 77.932441     ┆ 0.779628        ┆ 7.692896     │
    │ Cruz, Oneil       ┆ 655                ┆ 77.703353     ┆ 0.726718        ┆ 7.531575     │
    │ Mitchell, Garrett ┆ 827                ┆ 77.638018     ┆ 0.80653         ┆ 7.252277     │
    └───────────────────┴────────────────────┴───────────────┴─────────────────┴──────────────┘



[`mlb_statcast_gamefeed`](../mlb/reference/mlb_statcast/other.md#mlb_statcast_gamefeed) has every pitch of one game, minutes after it
is thrown:


```python
mlb.mlb_statcast_gamefeed(game_pk=final_game).select(
    "inning", "half_inning", "pitcher_name", "batter_name", "pitch_type", "start_speed", "events"
).head()
```




    shape: (5, 7)
    ┌────────┬─────────────┬────────────────┬─────────────────┬────────────┬─────────────┬───────────┐
    │ inning ┆ half_inning ┆ pitcher_name   ┆ batter_name     ┆ pitch_type ┆ start_speed ┆ events    │
    │ ---    ┆ ---         ┆ ---            ┆ ---             ┆ ---        ┆ ---         ┆ ---       │
    │ i64    ┆ str         ┆ str            ┆ str             ┆ str        ┆ f64         ┆ str       │
    ╞════════╪═════════════╪════════════════╪═════════════════╪════════════╪═════════════╪═══════════╡
    │ 1      ┆ top         ┆ Drew Rasmussen ┆ Jackson Chourio ┆ FF         ┆ 95.8        ┆ Strikeout │
    │ 1      ┆ top         ┆ Drew Rasmussen ┆ Jackson Chourio ┆ SI         ┆ 95.6        ┆ Strikeout │
    │ 1      ┆ top         ┆ Drew Rasmussen ┆ Jackson Chourio ┆ FC         ┆ 87.0        ┆ Strikeout │
    │ 1      ┆ top         ┆ Drew Rasmussen ┆ Jackson Chourio ┆ FF         ┆ 96.8        ┆ Strikeout │
    │ 1      ┆ top         ┆ Drew Rasmussen ┆ Jackson Chourio ┆ FC         ┆ 86.0        ┆ Strikeout │
    └────────┴─────────────┴────────────────┴─────────────────┴────────────┴─────────────┴───────────┘



ESPN covers baseball too, with the same functions as every other league on this site:
[`espn_mlb_scoreboard`](../mlb/reference/site/other.md#espn_mlb_scoreboard) for one day's games, `espn_mlb_team_roster`,
`espn_mlb_summary` and the rest.


```python
mlb.espn_mlb_scoreboard(dates=20260701).select(
    "game_id", "away_display_name", "away_score", "home_display_name", "home_score", "status_type_detail"
).head()
```




    shape: (5, 6)
    ┌───────────┬────────────────────┬────────────┬───────────────────┬────────────┬───────────────────┐
    │ game_id   ┆ away_display_name  ┆ away_score ┆ home_display_name ┆ home_score ┆ status_type_detai │
    │ ---       ┆ ---                ┆ ---        ┆ ---               ┆ ---        ┆ l                 │
    │ i64       ┆ str                ┆ str        ┆ str               ┆ str        ┆ ---               │
    │           ┆                    ┆            ┆                   ┆            ┆ str               │
    ╞═══════════╪════════════════════╪════════════╪═══════════════════╪════════════╪═══════════════════╡
    │ 401815979 ┆ Chicago White Sox  ┆ 1          ┆ Baltimore Orioles ┆ 6          ┆ Final             │
    │ 401815984 ┆ Texas Rangers      ┆ 4          ┆ Cleveland         ┆ 9          ┆ Final             │
    │           ┆                    ┆            ┆ Guardians         ┆            ┆                   │
    │ 401815980 ┆ Detroit Tigers     ┆ 6          ┆ New York Yankees  ┆ 2          ┆ Final/11          │
    │ 401815985 ┆ Washington         ┆ 10         ┆ Boston Red Sox    ┆ 2          ┆ Final             │
    │           ┆ Nationals          ┆            ┆                   ┆            ┆                   │
    │ 401815988 ┆ San Diego Padres   ┆ 3          ┆ Chicago Cubs      ┆ 23         ┆ Final             │
    └───────────┴────────────────────┴────────────┴───────────────────┴────────────┴───────────────────┘



## Recipe: when should the starter come out?

**The brief:** you manage the game. Your starter has been through the lineup twice, and their best hitter is walking up for a
third look. Everyone says pitchers get hit harder the third time. Is that true, is a reliever really better, and does it depend
on who is pitching?

### 1. Get the data

Each `load_mlb_statcast` season is 700,000 pitches or more. We only need the last pitch of each plate appearance, the one that
carries a result, so read a season, keep what matters and move on. This takes about half a minute.


```python
SEASONS = range(2015, SEASON + 1)
keep = ["season", "game_date", "game_pk", "inning_topbot", "at_bat_number", "pitcher", "batter"]


def plate_appearances(season):
    pitches = mlb.load_mlb_statcast([season])
    return pitches.filter((pl.col("game_type") == "R") & (pl.col("woba_denom") > 0)).select(
        *keep, woba="woba_value", trip="n_thruorder_pitcher"
    )


pa = pl.concat([plate_appearances(season) for season in SEASONS], how="vertical_relaxed").sort(
    "game_date", "game_pk", "at_bat_number"
)
pa.shape
```




    (2056266, 9)



`trip` counts how often this pitcher has faced the lineup today. The starter is whoever threw to his side's first batter.

### 2. Compare like with like

The hitters who come up a third time are not average: the top of the order gets there most. So measure every plate appearance
against what that hitter did all season. `extra` is wOBA above or below his usual, and lower is better for the pitcher.


```python
pa = pa.with_columns(
    starter=pl.col("pitcher") == pl.col("pitcher").first().over("game_pk", "inning_topbot"),
    extra=pl.col("woba") - pl.col("woba").mean().over("season", "batter"),
)
role = (
    pl.when(~pl.col("starter"))
    .then(pl.lit("reliever"))
    .otherwise(pl.format("starter, trip {}", pl.col("trip").clip(1, 4)))
)
pa.group_by(role=role).agg(
    batters=pl.len(), woba=pl.col("woba").mean().round(3), extra=pl.col("extra").mean().round(4)
).sort("role")
```




    shape: (5, 4)
    ┌─────────────────┬─────────┬───────┬─────────┐
    │ role            ┆ batters ┆ woba  ┆ extra   │
    │ ---             ┆ ---     ┆ ---   ┆ ---     │
    │ str             ┆ u32     ┆ f64   ┆ f64     │
    ╞═════════════════╪═════════╪═══════╪═════════╡
    │ reliever        ┆ 833582  ┆ 0.322 ┆ -0.0046 │
    │ starter, trip 1 ┆ 485566  ┆ 0.32  ┆ -0.0041 │
    │ starter, trip 2 ┆ 459944  ┆ 0.332 ┆ 0.0073  │
    │ starter, trip 3 ┆ 266693  ┆ 0.345 ┆ 0.0094  │
    │ starter, trip 4 ┆ 10481   ┆ 0.333 ┆ -0.0081 │
    └─────────────────┴─────────┴───────┴─────────┘



True, then. Hitters do 9 points better than usual against a starter the third time around, and 5 points worse than usual
against a reliever. That gap of 14 points is worth about a tenth of a run for every nine batters: real, but small. (Pitchers who
see a lineup a fourth time are the ones having a great day, which is why that row looks good.)

### 3. Does it depend on who is pitching?

Use only what the manager knows at that moment. `form` is how the starter's first two trips have gone in his earlier games
this season, once he has faced 150 batters. Sort starters into five equal groups by form, then look at what happened the third
time through.


```python
starts = (
    pa.filter("starter")
    .group_by("season", "game_date", "game_pk", "pitcher")
    .agg(
        early_batters=(pl.col("trip") <= 2).sum(),
        early=pl.col("extra").filter(pl.col("trip") <= 2).sum(),
        third_batters=(pl.col("trip") == 3).sum(),
        third=pl.col("extra").filter(pl.col("trip") == 3).sum(),
    )
    .sort("game_date", "game_pk")
    .with_columns(
        seen=pl.col("early_batters").cum_sum().over("season", "pitcher") - pl.col("early_batters"),
        total=pl.col("early").cum_sum().over("season", "pitcher") - pl.col("early"),
    )
    .filter(pl.col("seen") >= 150)
    .with_columns(form=pl.col("total") / pl.col("seen"), today=pl.col("early") / pl.col("early_batters"))
)


def groups(column, n):
    """1 (best) to n (worst), in equal groups within each season."""
    return (pl.col(column).rank("ordinal") * n / pl.len()).ceil().over("season").cast(pl.Int64)


starts = starts.with_columns(form_group=groups("form", 5), today_group=groups("today", 3))
third_time = (pl.col("third").sum() / pl.col("third_batters").sum()).round(4)
starts.group_by("form_group").agg(
    batters=pl.col("third_batters").sum(),
    form=pl.col("form").mean().round(3),
    third_time=third_time,
    before_2021=(
        pl.col("third").filter(pl.col("season") < 2021).sum()
        / pl.col("third_batters").filter(pl.col("season") < 2021).sum()
    ).round(4),
    since_2021=(
        pl.col("third").filter(pl.col("season") >= 2021).sum()
        / pl.col("third_batters").filter(pl.col("season") >= 2021).sum()
    ).round(4),
).sort("form_group")
```




    shape: (5, 6)
    ┌────────────┬─────────┬────────┬────────────┬─────────────┬────────────┐
    │ form_group ┆ batters ┆ form   ┆ third_time ┆ before_2021 ┆ since_2021 │
    │ ---        ┆ ---     ┆ ---    ┆ ---        ┆ ---         ┆ ---        │
    │ i64        ┆ u32     ┆ f64    ┆ f64        ┆ f64         ┆ f64        │
    ╞════════════╪═════════╪════════╪════════════╪═════════════╪════════════╡
    │ 1          ┆ 33327   ┆ -0.06  ┆ -0.0163    ┆ -0.0134     ┆ -0.0193    │
    │ 2          ┆ 31441   ┆ -0.027 ┆ 0.0019     ┆ 0.0021      ┆ 0.0018     │
    │ 3          ┆ 30104   ┆ -0.007 ┆ 0.007      ┆ 0.0091      ┆ 0.0049     │
    │ 4          ┆ 28943   ┆ 0.012  ┆ 0.0155     ┆ 0.0208      ┆ 0.01       │
    │ 5          ┆ 27947   ┆ 0.047  ┆ 0.028      ┆ 0.0244      ┆ 0.0319     │
    └────────────┴─────────┴────────┴────────────┴─────────────┴────────────┘



The best fifth of starters are still better than a typical reliever on the third trip, by 11 points or so. Every other group is
worse than the reliever. The order is the same in both halves of the twelve years, so this is not one odd season.

### 4. "But he's dealing today"

Does it matter how the first two trips went *today*? Split each group by that as well.


```python
grid = (
    starts.group_by("form_group", "today_group")
    .agg(third_time=third_time)
    .sort("today_group")
    .pivot(on="today_group", index="form_group", values="third_time")
    .rename({"1": "good today", "2": "ordinary", "3": "poor today"})
    .sort("form_group")
)
grid
```




    shape: (5, 4)
    ┌────────────┬────────────┬──────────┬────────────┐
    │ form_group ┆ good today ┆ ordinary ┆ poor today │
    │ ---        ┆ ---        ┆ ---      ┆ ---        │
    │ i64        ┆ f64        ┆ f64      ┆ f64        │
    ╞════════════╪════════════╪══════════╪════════════╡
    │ 1          ┆ -0.0316    ┆ -0.0091  ┆ -0.0004    │
    │ 2          ┆ -0.0088    ┆ 0.0009   ┆ 0.0178     │
    │ 3          ┆ -0.001     ┆ 0.0044   ┆ 0.0196     │
    │ 4          ┆ 0.007      ┆ 0.016    ┆ 0.0236     │
    │ 5          ┆ 0.0195     ┆ 0.0319   ┆ 0.0315     │
    └────────────┴────────────┴──────────┴────────────┘



A bit. A good day is worth something like 12 to 30 points over a poor one, but it doesn't turn an average starter into an ace.


```python
reliever = pa.filter(~pl.col("starter"))["extra"].mean() * 1000
labels = ["Best fifth", "Second", "Middle", "Fourth", "Worst fifth"]
looks = {"good today": ("#1f4e79", "o"), "ordinary": ("#8aa9c4", "s"), "poor today": ("#c0504d", "D")}

fig, ax = plt.subplots(figsize=(9, 5))
for day, (color, marker) in looks.items():
    values = grid[day] * 1000
    ax.plot(range(5), values, color=color, marker=marker, lw=2, ms=8)
    nudge = {"ordinary": 1.5, "poor today": -1.5}.get(day, 0)
    ax.text(4.12, values[-1] + nudge, day, color=color, va="center")
ax.axhline(reliever, color="#333333", ls="--", lw=1.2)
ax.text(4.88, reliever - 2.2, "average reliever", color="#333333", ha="right")
ax.set_xticks(range(5), labels)
ax.set_xlim(-0.3, 4.9)
ax.set_ylim(-37, 37)
ax.set_ylabel("Points of wOBA against the hitter's usual")
ax.set_xlabel("Starter's form this season")
ax.set_title("Third time through, only the best starters beat a fresh arm", loc="left", fontsize=13, weight="bold")
ax.grid(axis="y", color="#e6e6e6")
ax.set_axisbelow(True)
ax.spines[["top", "right"]].set_visible(False)
```



![png](09_mlb_intro_files/09_mlb_intro_61_0.png)



### 5. Who has earned it?

The best form going into each starter's last start of the season. These are the ones to leave in:


```python
(
    starts.filter(pl.col("season") == SEASON)
    .sort("game_date")
    .group_by("pitcher")
    .last()
    .filter(pl.col("seen") >= 400)
    .join(names, left_on="pitcher", right_on="player_id")
    .sort("form")
    .select("player", batters="seen", form=pl.col("form").round(3))
    .head(10)
)
```




    shape: (10, 3)
    ┌────────────────────┬─────────┬────────┐
    │ player             ┆ batters ┆ form   │
    │ ---                ┆ ---     ┆ ---    │
    │ str                ┆ u32     ┆ f64    │
    ╞════════════════════╪═════════╪════════╡
    │ Dylan Cease        ┆ 502     ┆ -0.096 │
    │ Jacob Misiorowski  ┆ 511     ┆ -0.096 │
    │ Cam Schlittler     ┆ 567     ┆ -0.091 │
    │ Yoshinobu Yamamoto ┆ 486     ┆ -0.085 │
    │ Parker Messick     ┆ 552     ┆ -0.069 │
    │ Zack Wheeler       ┆ 472     ┆ -0.059 │
    │ Drew Rasmussen     ┆ 515     ┆ -0.059 │
    │ Chris Sale         ┆ 459     ┆ -0.056 │
    │ Tarik Skubal       ┆ 446     ┆ -0.052 │
    │ Walbert Ureña      ┆ 460     ┆ -0.051 │
    └────────────────────┴─────────┴────────┘



**The answer:** if he is one of the best fifth of starters, leave him in. If he is in the second group and having a good day,
he is about as good as a reliever and saves you an arm. Otherwise go to the bullpen when the top of the order comes round
again.

Three cautions. The bar is an *average* reliever: a tired or thin bullpen lowers it, and a rested closer raises it. The starters
we saw face a third trip were chosen by their managers, so the ones who were pulled early might have done worse still. And the
gaps are small in one game. Over nine batters, 14 points is a tenth of a run, so it matters over a season more than on a given
night.

To run it again, change `SEASON` at the top. The files update during the season, so you can use it in June with the form column
as it stands.

## Where to next

- [Every MLB function](../mlb/index.md), grouped by source.
- [`load_mlb_re24_matrix`](../mlb/reference/loaders/other.md#load_mlb_re24_matrix) for run values by base and out, and
  [`load_mlb_xera`](../mlb/reference/loaders/other.md#load_mlb_xera) for the ERA a pitcher's contact deserved.
- [College baseball and other sources](19_more_sources_intro.md).
- [Player careers across leagues](22_espn_core_v2_players.md).
