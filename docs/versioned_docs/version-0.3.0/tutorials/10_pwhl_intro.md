---
title: PWHL tutorial
description: "The Professional Women's Hockey League from its first game in January 2024: box scores, play-by-play with expected goals, and shifts from the SportsDataverse releases, plus the league's own live…"
sidebar_label: PWHL
sidebar_position: 10
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/10_pwhl_intro.ipynb
---

# 🏒 PWHL

> This page is the executed notebook [`10_pwhl_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/10_pwhl_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/10_pwhl_intro.ipynb) to run it yourself.

The Professional Women's Hockey League from its first game in January 2024: box scores, play-by-play with expected goals, and
shifts from the SportsDataverse releases, plus the league's own live feed. No key needed.

If you know the R package [fastRhockey](https://fastRhockey.sportsdataverse.org), the names will look familiar. The page ends
with a [recipe](#recipe-who-makes-the-playoffs): five weeks to go, one playoff place open, and three teams after it.

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| Every game and its result | [`load_pwhl_schedule`](../pwhl/reference/loaders.md#load_pwhl_schedules), [`load_pwhl_game_info`](../pwhl/reference/loaders.md#load_pwhl_game_info) |
| Box scores | [`load_pwhl_skater_box`](../pwhl/reference/loaders.md#load_pwhl_skater_boxscores), [`load_pwhl_goalie_box`](../pwhl/reference/loaders.md#load_pwhl_goalie_boxscores), [`load_pwhl_team_box`](../pwhl/reference/loaders.md#load_pwhl_team_boxscores) |
| Every play | [`load_pwhl_pbp`](../pwhl/reference/loaders.md#load_pwhl_pbp), or [`load_pwhl_xg_pbp`](../pwhl/reference/loaders.md#load_pwhl_xg_pbp) with expected goals |
| Goals and penalties, one row each | [`load_pwhl_scoring_summary`](../pwhl/reference/loaders.md#load_pwhl_scoring_summary), [`load_pwhl_penalty_summary`](../pwhl/reference/loaders.md#load_pwhl_penalty_summary) |
| Today's standings and leaders | [`pwhl_standings`](../pwhl/reference/additional/hockeytech-leaguestat-2.md#pwhl_standings), [`pwhl_leaders`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_leaders) |
| One player | [`pwhl_player_search`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_player_search), [`pwhl_player_stats`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_player_stats) |
| Who was on the ice | [`load_pwhl_shifts`](../pwhl/reference/loaders.md#load_pwhl_shifts), [`pwhl_player_toi`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_player_toi), [`pwhl_game_corsi`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_game_corsi) |

A season is named for the year it ends, so 2026 is 2025-26, the first with eight teams.


```python
import matplotlib.pyplot as plt
import numpy as np
import polars as pl
from sportsdataverse import pwhl

SEASON = 2026
```

## Games

The schedule file keeps scores as text and has no sortable date. [`load_pwhl_game_info`](../pwhl/reference/loaders.md#load_pwhl_game_info)
has the date and the attendance, so join the two once and use the result everywhere:


```python
def season_games(seasons):
    info = pwhl.load_pwhl_game_info(seasons).select(
        "game_id", "attendance", date=pl.col("game_date_iso").str.slice(0, 10).str.to_date()
    )
    return (
        pwhl.load_pwhl_schedule(seasons)
        .join(info, on="game_id")
        .select(
            "season",
            "game_type",
            "game_id",
            "date",
            "away_team",
            pl.col("away_score").cast(pl.Int64),
            "home_team",
            pl.col("home_score").cast(pl.Int64),
            "game_status",
            "winner",
            "attendance",
        )
        .sort("date", "game_id")
    )


games = season_games([SEASON])
games.drop("season", "game_id", "winner").head()
```




    shape: (5, 8)
    ┌───────────┬────────────┬───────────┬────────────┬───────────┬────────────┬───────────┬───────────┐
    │ game_type ┆ date       ┆ away_team ┆ away_score ┆ home_team ┆ home_score ┆ game_stat ┆ attendanc │
    │ ---       ┆ ---        ┆ ---       ┆ ---        ┆ ---       ┆ ---        ┆ us        ┆ e         │
    │ str       ┆ date       ┆ str       ┆ i64        ┆ str       ┆ i64        ┆ ---       ┆ ---       │
    │           ┆            ┆           ┆            ┆           ┆            ┆ str       ┆ i64       │
    ╞═══════════╪════════════╪═══════════╪════════════╪═══════════╪════════════╪═══════════╪═══════════╡
    │ regular   ┆ 2025-11-21 ┆ Toronto   ┆ 2          ┆ Minnesota ┆ 1          ┆ Final     ┆ 9138      │
    │ regular   ┆ 2025-11-21 ┆ Seattle   ┆ 3          ┆ Vancouver ┆ 4          ┆ Final OT  ┆ 14958     │
    │ regular   ┆ 2025-11-22 ┆ New York  ┆ 4          ┆ Ottawa    ┆ 0          ┆ Final     ┆ 7371      │
    │ regular   ┆ 2025-11-23 ┆ Montréal  ┆ 0          ┆ Boston    ┆ 2          ┆ Final     ┆ 5166      │
    │ regular   ┆ 2025-11-25 ┆ New York  ┆ 0          ┆ Montréal  ┆ 4          ┆ Final     ┆ 8392      │
    └───────────┴────────────┴───────────┴────────────┴───────────┴────────────┴───────────┴───────────┘



The biggest wins of the season:


```python
games.with_columns(margin=(pl.col("home_score") - pl.col("away_score")).abs()).sort("margin", descending=True).select(
    "date", "away_team", "away_score", "home_team", "home_score"
).head()
```




    shape: (5, 5)
    ┌────────────┬───────────┬────────────┬───────────┬────────────┐
    │ date       ┆ away_team ┆ away_score ┆ home_team ┆ home_score │
    │ ---        ┆ ---       ┆ ---        ┆ ---       ┆ ---        │
    │ date       ┆ str       ┆ i64        ┆ str       ┆ i64        │
    ╞════════════╪═══════════╪════════════╪═══════════╪════════════╡
    │ 2026-01-22 ┆ Toronto   ┆ 0          ┆ Vancouver ┆ 5          │
    │ 2026-03-18 ┆ Ottawa    ┆ 0          ┆ Minnesota ┆ 5          │
    │ 2025-11-22 ┆ New York  ┆ 4          ┆ Ottawa    ┆ 0          │
    │ 2025-11-25 ┆ New York  ┆ 0          ┆ Montréal  ┆ 4          │
    │ 2025-11-26 ┆ Vancouver ┆ 1          ┆ Ottawa    ┆ 5          │
    └────────────┴───────────┴────────────┴───────────┴────────────┘



And one matchup, every time they met. Boston and Montréal finished level on points at the top:


```python
pair = ["Boston", "Montréal"]
games.filter(pl.col("home_team").is_in(pair) & pl.col("away_team").is_in(pair)).select(
    "date", "game_type", "away_team", "away_score", "home_team", "home_score", "game_status"
)
```




    shape: (4, 7)
    ┌────────────┬───────────┬───────────┬────────────┬───────────┬────────────┬─────────────┐
    │ date       ┆ game_type ┆ away_team ┆ away_score ┆ home_team ┆ home_score ┆ game_status │
    │ ---        ┆ ---       ┆ ---       ┆ ---        ┆ ---       ┆ ---        ┆ ---         │
    │ date       ┆ str       ┆ str       ┆ i64        ┆ str       ┆ i64        ┆ str         │
    ╞════════════╪═══════════╪═══════════╪════════════╪═══════════╪════════════╪═════════════╡
    │ 2025-11-23 ┆ regular   ┆ Montréal  ┆ 0          ┆ Boston    ┆ 2          ┆ Final       │
    │ 2026-03-15 ┆ regular   ┆ Boston    ┆ 4          ┆ Montréal  ┆ 3          ┆ Final OT    │
    │ 2026-04-11 ┆ regular   ┆ Montréal  ┆ 1          ┆ Boston    ┆ 0          ┆ Final       │
    │ 2026-04-17 ┆ regular   ┆ Boston    ┆ 2          ┆ Montréal  ┆ 3          ┆ Final OT    │
    └────────────┴───────────┴───────────┴────────────┴───────────┴────────────┴─────────────┘



### Standings

A win in regulation is worth three points, a win in overtime or a shootout two, and a loss there one.


```python
def standings(games):
    late = pl.col("game_status") != "Final"
    sides = pl.concat(
        [
            games.select(team=f"{a}_team", won=pl.col(f"{a}_score") > pl.col(f"{b}_score"), late=late)
            for a, b in [("home", "away"), ("away", "home")]
        ]
    )
    points = (
        pl.when(pl.col("won") & ~pl.col("late"))
        .then(3)
        .when(pl.col("won"))
        .then(2)
        .when(pl.col("late"))
        .then(1)
        .otherwise(0)
    )
    return (
        sides.group_by("team")
        .agg(
            games=pl.len(),
            regulation_wins=(pl.col("won") & ~pl.col("late")).sum(),
            late_wins=(pl.col("won") & pl.col("late")).sum(),
            late_losses=(~pl.col("won") & pl.col("late")).sum(),
            points=points.sum(),
        )
        .sort("points", "regulation_wins", "team", descending=[True, True, False])
    )


regular = games.filter(pl.col("game_type") == "regular")
standings(regular)
```




    shape: (8, 6)
    ┌───────────┬───────┬─────────────────┬───────────┬─────────────┬────────┐
    │ team      ┆ games ┆ regulation_wins ┆ late_wins ┆ late_losses ┆ points │
    │ ---       ┆ ---   ┆ ---             ┆ ---       ┆ ---         ┆ ---    │
    │ str       ┆ u32   ┆ u32             ┆ u32       ┆ u32         ┆ i32    │
    ╞═══════════╪═══════╪═════════════════╪═══════════╪═════════════╪════════╡
    │ Boston    ┆ 30    ┆ 16              ┆ 5         ┆ 4           ┆ 62     │
    │ Montréal  ┆ 30    ┆ 16              ┆ 6         ┆ 2           ┆ 62     │
    │ Minnesota ┆ 30    ┆ 13              ┆ 3         ┆ 5           ┆ 50     │
    │ Ottawa    ┆ 30    ┆ 9               ┆ 8         ┆ 1           ┆ 44     │
    │ Toronto   ┆ 30    ┆ 10              ┆ 1         ┆ 6           ┆ 38     │
    │ Vancouver ┆ 30    ┆ 9               ┆ 3         ┆ 4           ┆ 37     │
    │ New York  ┆ 30    ┆ 9               ┆ 3         ┆ 3           ┆ 36     │
    │ Seattle   ┆ 30    ┆ 8               ┆ 1         ┆ 5           ┆ 31     │
    └───────────┴───────┴─────────────────┴───────────┴─────────────┴────────┘



## Players

Box scores have one row per player per game. The scoring leaders, regular season only:


```python
regular_ids = regular["game_id"].to_list()
skaters = pwhl.load_pwhl_skater_box([SEASON]).filter(pl.col("game_id").is_in(regular_ids))
skaters.group_by("player_id", "first_name", "last_name", "position").agg(
    games=pl.len(),
    goals=pl.col("goals").sum(),
    assists=pl.col("assists").sum(),
    points=pl.col("points").sum(),
).drop("player_id").sort("points", "goals", descending=True).head()
```




    shape: (5, 7)
    ┌────────────┬─────────────────┬──────────┬───────┬───────┬─────────┬────────┐
    │ first_name ┆ last_name       ┆ position ┆ games ┆ goals ┆ assists ┆ points │
    │ ---        ┆ ---             ┆ ---      ┆ ---   ┆ ---   ┆ ---     ┆ ---    │
    │ str        ┆ str             ┆ str      ┆ u32   ┆ i64   ┆ i64     ┆ i64    │
    ╞════════════╪═════════════════╪══════════╪═══════╪═══════╪═════════╪════════╡
    │ Kelly      ┆ Pannek          ┆ C        ┆ 30    ┆ 16    ┆ 17      ┆ 33     │
    │ Taylor     ┆ Fox             ┆ C        ┆ 30    ┆ 13    ┆ 17      ┆ 30     │
    │ Brianne    ┆ Jenner          ┆ C        ┆ 29    ┆ 12    ┆ 14      ┆ 26     │
    │ Grace      ┆ Zumwinkle       ┆ RW       ┆ 29    ┆ 13    ┆ 10      ┆ 23     │
    │ Kendall    ┆ Coyne Schofield ┆ LW       ┆ 23    ┆ 12    ┆ 11      ┆ 23     │
    └────────────┴─────────────────┴──────────┴───────┴───────┴─────────┴────────┘



The skaters who do the work that doesn't show in the points, and the ones who win the draws:


```python
skaters.group_by("player_id", "first_name", "last_name", "position").agg(
    hits=pl.col("hits").sum(), blocked_shots=pl.col("blocked_shots").sum()
).drop("player_id").sort(pl.col("hits") + pl.col("blocked_shots"), descending=True).head()
```




    shape: (5, 5)
    ┌────────────┬──────────────────┬──────────┬──────┬───────────────┐
    │ first_name ┆ last_name        ┆ position ┆ hits ┆ blocked_shots │
    │ ---        ┆ ---              ┆ ---      ┆ ---  ┆ ---           │
    │ str        ┆ str              ┆ str      ┆ i64  ┆ i64           │
    ╞════════════╪══════════════════╪══════════╪══════╪═══════════════╡
    │ Ella       ┆ Shelton          ┆ LD       ┆ 47   ┆ 51            │
    │ Mellissa   ┆ Channell-Watkins ┆ LD       ┆ 44   ┆ 37            │
    │ Renata     ┆ Fast             ┆ RD       ┆ 58   ┆ 20            │
    │ Haley      ┆ Winn             ┆ RD       ┆ 32   ┆ 45            │
    │ Blayre     ┆ Turnbull         ┆ C        ┆ 50   ┆ 26            │
    └────────────┴──────────────────┴──────────┴──────┴───────────────┘




```python
skaters.group_by("player_id", "first_name", "last_name").agg(
    won=pl.col("faceoff_wins").sum(), taken=pl.col("faceoff_attempts").sum()
).drop("player_id").filter(pl.col("taken") >= 200).with_columns(
    percent=(100 * pl.col("won") / pl.col("taken")).round(1)
).sort("percent", descending=True).head()
```




    shape: (5, 5)
    ┌──────────────┬───────────┬─────┬───────┬─────────┐
    │ first_name   ┆ last_name ┆ won ┆ taken ┆ percent │
    │ ---          ┆ ---       ┆ --- ┆ ---   ┆ ---     │
    │ str          ┆ str       ┆ i64 ┆ i64   ┆ f64     │
    ╞══════════════╪═══════════╪═════╪═══════╪═════════╡
    │ Alina        ┆ Müller    ┆ 253 ┆ 400   ┆ 63.2    │
    │ Marie-Philip ┆ Poulin    ┆ 206 ┆ 329   ┆ 62.6    │
    │ Kelly        ┆ Pannek    ┆ 341 ┆ 575   ┆ 59.3    │
    │ Alex         ┆ Carpenter ┆ 440 ┆ 745   ┆ 59.1    │
    │ Brianne      ┆ Jenner    ┆ 311 ┆ 545   ┆ 57.1    │
    └──────────────┴───────────┴─────┴───────┴─────────┘



Goalies with at least 300 shots against:


```python
goalies = pwhl.load_pwhl_goalie_box([SEASON]).filter(pl.col("game_id").is_in(regular_ids))
goalies.group_by("player_id", "first_name", "last_name").agg(
    shots_against=pl.col("shots_against").sum(), saves=pl.col("saves").sum()
).drop("player_id").filter(pl.col("shots_against") >= 300).with_columns(
    save_pct=(pl.col("saves") / pl.col("shots_against")).round(3)
).sort("save_pct", descending=True).head()
```




    shape: (5, 5)
    ┌────────────┬───────────┬───────────────┬───────┬──────────┐
    │ first_name ┆ last_name ┆ shots_against ┆ saves ┆ save_pct │
    │ ---        ┆ ---       ┆ ---           ┆ ---   ┆ ---      │
    │ str        ┆ str       ┆ i64           ┆ i64   ┆ f64      │
    ╞════════════╪═══════════╪═══════════════╪═══════╪══════════╡
    │ Ann-Renée  ┆ Desbiens  ┆ 620           ┆ 592   ┆ 0.955    │
    │ Aerin      ┆ Frankel   ┆ 662           ┆ 631   ┆ 0.953    │
    │ Raygan     ┆ Kirk      ┆ 641           ┆ 599   ┆ 0.934    │
    │ Gwyneth    ┆ Philips   ┆ 844           ┆ 786   ┆ 0.931    │
    │ Maddie     ┆ Rooney    ┆ 419           ┆ 386   ┆ 0.921    │
    └────────────┴───────────┴───────────────┴───────┴──────────┘



[`load_pwhl_three_stars`](../pwhl/reference/loaders.md#load_pwhl_three_stars) has the three players picked after each game.
Who was named first star most often:


```python
pwhl.load_pwhl_three_stars([SEASON]).filter((pl.col("star") == 1) & pl.col("game_id").is_in(regular_ids)).group_by(
    "first_name", "last_name"
).agg(first_stars=pl.len()).sort("first_stars", "last_name", descending=[True, False]).head()
```




    shape: (5, 3)
    ┌────────────┬───────────┬─────────────┐
    │ first_name ┆ last_name ┆ first_stars │
    │ ---        ┆ ---       ┆ ---         │
    │ str        ┆ str       ┆ u32         │
    ╞════════════╪═══════════╪═════════════╡
    │ Aerin      ┆ Frankel   ┆ 7           │
    │ Ann-Renée  ┆ Desbiens  ┆ 6           │
    │ Brianne    ┆ Jenner    ┆ 4           │
    │ Raygan     ┆ Kirk      ┆ 4           │
    │ Rebecca    ┆ Leslie    ┆ 4           │
    └────────────┴───────────┴─────────────┘



[`load_pwhl_rosters`](../pwhl/reference/loaders.md#load_pwhl_rosters) has birth dates. A player gets a new row for each
number or position she was listed with, so keep one per id. The five youngest in the league:


```python
rosters = pwhl.load_pwhl_rosters([SEASON]).unique("player_id", keep="first", maintain_order=True)
rosters.select(
    "team", "first_name", "last_name", "position", pl.col("birth_date").str.to_date(strict=False)
).drop_nulls("birth_date").sort("birth_date", "last_name", descending=[True, False]).head()
```




    shape: (5, 5)
    ┌─────────────────┬────────────┬───────────────┬──────────┬────────────┐
    │ team            ┆ first_name ┆ last_name     ┆ position ┆ birth_date │
    │ ---             ┆ ---        ┆ ---           ┆ ---      ┆ ---        │
    │ str             ┆ str        ┆ str           ┆ str      ┆ date       │
    ╞═════════════════╪════════════╪═══════════════╪══════════╪════════════╡
    │ Minnesota Frost ┆ Vanessa    ┆ Upson         ┆ C        ┆ 2003-11-18 │
    │ Ottawa Charge   ┆ Sarah      ┆ Wozniewicz    ┆ LW       ┆ 2003-08-25 │
    │ Seattle Torrent ┆ Hannah     ┆ Murphy        ┆ G        ┆ 2003-08-03 │
    │ Ottawa Charge   ┆ Vita       ┆ Poniatovskaia ┆ RD       ┆ 2003-08-03 │
    │ Boston Fleet    ┆ Haley      ┆ Winn          ┆ RD       ┆ 2003-07-14 │
    └─────────────────┴────────────┴───────────────┴──────────┴────────────┘



## Teams

Shooting and special teams from the team box score:


```python
pwhl.load_pwhl_team_box([SEASON]).filter(pl.col("game_id").is_in(regular_ids)).group_by("team").agg(
    shots=pl.col("shots").mean().round(1),
    shooting=(100 * pl.col("goals").sum() / pl.col("shots").sum()).round(1),
    power_play=(100 * pl.col("pp_goals").sum() / pl.col("pp_opportunities").sum()).round(1),
    faceoffs=pl.col("faceoff_win_pct").cast(pl.Float64).mean().round(1),
    hits=pl.col("hits").mean().round(1),
).sort("power_play", descending=True)
```




    shape: (8, 6)
    ┌──────────────────────┬───────┬──────────┬────────────┬──────────┬──────┐
    │ team                 ┆ shots ┆ shooting ┆ power_play ┆ faceoffs ┆ hits │
    │ ---                  ┆ ---   ┆ ---      ┆ ---        ┆ ---      ┆ ---  │
    │ str                  ┆ f64   ┆ f64      ┆ f64        ┆ f64      ┆ f64  │
    ╞══════════════════════╪═══════╪══════════╪════════════╪══════════╪══════╡
    │ Minnesota Frost      ┆ 28.3  ┆ 10.7     ┆ 23.0       ┆ 51.1     ┆ 9.1  │
    │ Montréal Victoire    ┆ 29.8  ┆ 8.7      ┆ 19.3       ┆ 52.6     ┆ 11.4 │
    │ Ottawa Charge        ┆ 26.4  ┆ 9.0      ┆ 17.8       ┆ 50.2     ┆ 18.6 │
    │ Seattle Torrent      ┆ 27.9  ┆ 7.6      ┆ 15.7       ┆ 50.0     ┆ 9.9  │
    │ Boston Fleet         ┆ 27.3  ┆ 9.0      ┆ 14.0       ┆ 51.3     ┆ 16.8 │
    │ New York Sirens      ┆ 29.6  ┆ 7.1      ┆ 12.7       ┆ 50.0     ┆ 13.2 │
    │ Toronto Sceptres     ┆ 28.3  ┆ 6.0      ┆ 10.8       ┆ 47.3     ┆ 13.3 │
    │ Vancouver Goldeneyes ┆ 26.4  ┆ 8.6      ┆ 10.7       ┆ 47.6     ┆ 17.9 │
    └──────────────────────┴───────┴──────────┴────────────┴──────────┴──────┘



## Goals and penalties

One row per goal, with who scored, who assisted and the situation. `scoring` answers questions like who scores the winners:


```python
scoring = pwhl.load_pwhl_scoring_summary([SEASON]).filter(pl.col("game_id").is_in(regular_ids))
scoring.group_by("scorer_first", "scorer_last").agg(
    goals=pl.len(),
    power_play=pl.col("is_power_play").cast(pl.Int64).sum(),
    game_winners=pl.col("is_game_winning").cast(pl.Int64).sum(),
).sort("game_winners", "goals", descending=True).head()
```




    shape: (5, 5)
    ┌──────────────┬──────────────┬───────┬────────────┬──────────────┐
    │ scorer_first ┆ scorer_last  ┆ goals ┆ power_play ┆ game_winners │
    │ ---          ┆ ---          ┆ ---   ┆ ---        ┆ ---          │
    │ str          ┆ str          ┆ u32   ┆ i64        ┆ i64          │
    ╞══════════════╪══════════════╪═══════╪════════════╪══════════════╡
    │ Kelly        ┆ Pannek       ┆ 16    ┆ 7          ┆ 4            │
    │ Rebecca      ┆ Leslie       ┆ 14    ┆ 4          ┆ 4            │
    │ Sarah        ┆ Wozniewicz   ┆ 7     ┆ 0          ┆ 4            │
    │ Brianne      ┆ Jenner       ┆ 12    ┆ 4          ┆ 3            │
    │ Britta       ┆ Curl-Salemme ┆ 11    ┆ 0          ┆ 3            │
    └──────────────┴──────────────┴───────┴────────────┴──────────────┘



When goals are scored:


```python
scoring.group_by("period").agg(goals=pl.len()).sort("period")
```




    shape: (4, 2)
    ┌────────┬───────┐
    │ period ┆ goals │
    │ ---    ┆ ---   │
    │ str    ┆ u32   │
    ╞════════╪═══════╡
    │ 1st    ┆ 163   │
    │ 1st OT ┆ 20    │
    │ 2nd    ┆ 145   │
    │ 3rd    ┆ 222   │
    └────────┴───────┘



What gets called, and how often:


```python
penalties = pwhl.load_pwhl_penalty_summary([SEASON]).filter(pl.col("game_id").is_in(regular_ids))
penalties.group_by("description").agg(calls=pl.len()).sort("calls", descending=True).head()
```




    shape: (5, 2)
    ┌──────────────┬───────┐
    │ description  ┆ calls │
    │ ---          ┆ ---   │
    │ str          ┆ u32   │
    ╞══════════════╪═══════╡
    │ Tripping     ┆ 139   │
    │ Hooking      ┆ 98    │
    │ Roughing     ┆ 79    │
    │ Interference ┆ 66    │
    │ Holding      ┆ 58    │
    └──────────────┴───────┘




```python
penalties.drop_nulls("taken_by_last").group_by("taken_by_first", "taken_by_last").agg(
    minutes=pl.col("minutes").sum(), penalties=pl.len()
).sort("minutes", descending=True).head()
```




    shape: (5, 4)
    ┌────────────────┬───────────────┬─────────┬───────────┐
    │ taken_by_first ┆ taken_by_last ┆ minutes ┆ penalties │
    │ ---            ┆ ---           ┆ ---     ┆ ---       │
    │ str            ┆ str           ┆ i64     ┆ u32       │
    ╞════════════════╪═══════════════╪═════════╪═══════════╡
    │ Micah          ┆ Zandee-Hart   ┆ 50      ┆ 10        │
    │ Kristýna       ┆ Kaltounková   ┆ 45      ┆ 13        │
    │ Maggie         ┆ Flaherty      ┆ 35      ┆ 8         │
    │ Taylor         ┆ Girard        ┆ 34      ┆ 4         │
    │ Abby           ┆ Roque         ┆ 31      ┆ 10        │
    └────────────────┴───────────────┴─────────┴───────────┘



[`load_pwhl_shots_by_period`](../pwhl/reference/loaders.md#load_pwhl_shots_by_period) has shots and goals per period for each team.

## Every play

[`load_pwhl_xg_pbp`](../pwhl/reference/loaders.md#load_pwhl_xg_pbp) adds `xg` to each shot: the chance that an average shooter
scores from there. The players who scored most above it:


```python
shots = pwhl.load_pwhl_xg_pbp([SEASON]).filter(pl.col("game_id").is_in(regular_ids))
shots.group_by("player_id").agg(
    shots=pl.len(), goals=pl.col("goal").sum(), expected=pl.col("xg").sum().round(1)
).with_columns(above=(pl.col("goals") - pl.col("expected")).round(1)).join(
    rosters.select("player_id", "first_name", "last_name"), on="player_id"
).select("first_name", "last_name", "shots", "goals", "expected", "above").sort("above", descending=True).head()
```




    shape: (5, 6)
    ┌──────────────┬───────────┬───────┬───────┬──────────┬───────┐
    │ first_name   ┆ last_name ┆ shots ┆ goals ┆ expected ┆ above │
    │ ---          ┆ ---       ┆ ---   ┆ ---   ┆ ---      ┆ ---   │
    │ str          ┆ str       ┆ u32   ┆ u32   ┆ f64      ┆ f64   │
    ╞══════════════╪═══════════╪═══════╪═══════╪══════════╪═══════╡
    │ Kelly        ┆ Pannek    ┆ 57    ┆ 16    ┆ 7.4      ┆ 8.6   │
    │ Jessie       ┆ Eldridge  ┆ 75    ┆ 14    ┆ 7.4      ┆ 6.6   │
    │ Taylor       ┆ Fox       ┆ 89    ┆ 13    ┆ 7.0      ┆ 6.0   │
    │ Fanuza       ┆ Kadirova  ┆ 48    ┆ 10    ┆ 4.7      ┆ 5.3   │
    │ Marie-Philip ┆ Poulin    ┆ 58    ┆ 9     ┆ 4.5      ┆ 4.5   │
    └──────────────┴───────────┴───────┴───────┴──────────┴───────┘



### Shifts

[`load_pwhl_shifts`](../pwhl/reference/loaders.md#load_pwhl_shifts) has every shift. The times count down, like the clock in
the rink: a shift that starts at 1200 begins with the period. The skaters who play the most:


```python
shifts = pwhl.load_pwhl_shifts([SEASON]).filter(pl.col("game_id").is_in(regular_ids))
skater_ids = rosters.filter(pl.col("player_type") == "skater")["player_id"].to_list()
shifts.filter(pl.col("player_id").is_in(skater_ids)).group_by("player_id", "first_name", "last_name").agg(
    games=pl.col("game_id").n_unique(),
    minutes_a_game=((pl.col("start_s") - pl.col("end_s")).sum() / 60 / pl.col("game_id").n_unique()).round(1),
    seconds_a_shift=(pl.col("start_s") - pl.col("end_s")).mean().round(0),
).drop("player_id").filter(pl.col("games") >= 15).sort("minutes_a_game", descending=True).head()
```




    shape: (5, 5)
    ┌────────────┬───────────┬───────┬────────────────┬─────────────────┐
    │ first_name ┆ last_name ┆ games ┆ minutes_a_game ┆ seconds_a_shift │
    │ ---        ┆ ---       ┆ ---   ┆ ---            ┆ ---             │
    │ str        ┆ str       ┆ u32   ┆ f64            ┆ f64             │
    ╞════════════╪═══════════╪═══════╪════════════════╪═════════════════╡
    │ Haley      ┆ Winn      ┆ 30    ┆ 26.8           ┆ 54.0            │
    │ Megan      ┆ Keller    ┆ 30    ┆ 26.7           ┆ 53.0            │
    │ Lee        ┆ Stecklein ┆ 28    ┆ 24.7           ┆ 51.0            │
    │ Sophie     ┆ Jaques    ┆ 30    ┆ 24.7           ┆ 53.0            │
    │ Renata     ┆ Fast      ┆ 26    ┆ 24.7           ┆ 47.0            │
    └────────────┴───────────┴───────┴────────────────┴─────────────────┘



## Live from the league

These functions ask the league's feed when you call them. Standings mark the teams that have clinched, so `x - Montréal
Victoire` is not a typo.


```python
pwhl.pwhl_standings(season=SEASON).select(
    "team_rank", "team", "games_played", "wins", "points", "goals_for", "goals_against"
)
```




    shape: (8, 7)
    ┌───────────┬──────────────────────────┬──────────────┬──────┬────────┬───────────┬───────────────┐
    │ team_rank ┆ team                     ┆ games_played ┆ wins ┆ points ┆ goals_for ┆ goals_against │
    │ ---       ┆ ---                      ┆ ---          ┆ ---  ┆ ---    ┆ ---       ┆ ---           │
    │ i64       ┆ str                      ┆ str          ┆ i64  ┆ i64    ┆ str       ┆ str           │
    ╞═══════════╪══════════════════════════╪══════════════╪══════╪════════╪═══════════╪═══════════════╡
    │ 1         ┆ x - Montréal Victoire    ┆ 30           ┆ 22   ┆ 62     ┆ 78        ┆ 41            │
    │ 2         ┆ x - Boston Fleet         ┆ 30           ┆ 21   ┆ 62     ┆ 74        ┆ 45            │
    │ 3         ┆ x - Minnesota Frost      ┆ 30           ┆ 16   ┆ 50     ┆ 91        ┆ 73            │
    │ 4         ┆ x - Ottawa Charge        ┆ 30           ┆ 17   ┆ 44     ┆ 71        ┆ 73            │
    │ 5         ┆ e - Toronto Sceptres     ┆ 30           ┆ 11   ┆ 38     ┆ 51        ┆ 72            │
    │ 6         ┆ e - Vancouver Goldeneyes ┆ 30           ┆ 12   ┆ 37     ┆ 68        ┆ 81            │
    │ 7         ┆ e - New York Sirens      ┆ 30           ┆ 12   ┆ 36     ┆ 63        ┆ 83            │
    │ 8         ┆ e - Seattle Torrent      ┆ 30           ┆ 9    ┆ 31     ┆ 64        ┆ 92            │
    └───────────┴──────────────────────────┴──────────────┴──────┴────────┴───────────┴───────────────┘




```python
pwhl.pwhl_leaders(season=SEASON).select("rank", "name", "team_code", "type_formatted", "stat_formatted").head()
```




    shape: (5, 5)
    ┌──────┬─────────────────────┬───────────┬────────────────┬────────────────┐
    │ rank ┆ name                ┆ team_code ┆ type_formatted ┆ stat_formatted │
    │ ---  ┆ ---                 ┆ ---       ┆ ---            ┆ ---            │
    │ i64  ┆ str                 ┆ str       ┆ str            ┆ str            │
    ╞══════╪═════════════════════╪═══════════╪════════════════╪════════════════╡
    │ 1    ┆ Kelly Pannek        ┆ MIN       ┆ Points         ┆ 33             │
    │ 2    ┆ Taylor Fox          ┆ MIN       ┆ Points         ┆ 30             │
    │ 3    ┆ Britta Curl-Salemme ┆ MIN       ┆ Points         ┆ 29             │
    │ 4    ┆ Brianne Jenner      ┆ OTT       ┆ Points         ┆ 26             │
    │ 5    ┆ Jessie Eldridge     ┆ BOS       ┆ Points         ┆ 23             │
    └──────┴─────────────────────┴───────────┴────────────────┴────────────────┘



Look a player up by name, then ask for her career with the id:


```python
found = pwhl.pwhl_player_search("Poulin")
player_id = int(found["player_id"][0])
pwhl.pwhl_player_stats(player_id=player_id).select(
    "season_name", "team_code", "games_played", "goals", "assists", "points", "points_per_game"
)
```




    shape: (6, 7)
    ┌─────────────────────┬───────────┬──────────────┬───────┬─────────┬────────┬─────────────────┐
    │ season_name         ┆ team_code ┆ games_played ┆ goals ┆ assists ┆ points ┆ points_per_game │
    │ ---                 ┆ ---       ┆ ---          ┆ ---   ┆ ---     ┆ ---    ┆ ---             │
    │ str                 ┆ str       ┆ str          ┆ str   ┆ str     ┆ str    ┆ str             │
    ╞═════════════════════╪═══════════╪══════════════╪═══════╪═════════╪════════╪═════════════════╡
    │ 2024 Regular Season ┆ TOR       ┆ 11           ┆ 0     ┆ 0       ┆ 0      ┆ 0.00            │
    │ Total               ┆ null      ┆ 11           ┆ 0     ┆ 0       ┆ 0      ┆ 0.00            │
    │ 2026-27 Pre-Season  ┆ MIN       ┆ 1            ┆ 0     ┆ 0       ┆ 0      ┆ 0.00            │
    │ 2024-25 Preseason   ┆ BOS       ┆ 1            ┆ 0     ┆ 0       ┆ 0      ┆ 0.00            │
    │ 2024 Preseason      ┆ MON       ┆ 3            ┆ 0     ┆ 0       ┆ 0      ┆ 0.00            │
    │ Total               ┆ null      ┆ 5            ┆ 0     ┆ 0       ┆ 0      ┆ 0.00            │
    └─────────────────────┴───────────┴──────────────┴───────┴─────────┴────────┴─────────────────┘



Teams work the same way. Montréal is team 3:


```python
pwhl.pwhl_teams(season=SEASON).select("team_id", "team_name", "team_code")
```




    shape: (12, 3)
    ┌─────────┬──────────────────────┬───────────┐
    │ team_id ┆ team_name            ┆ team_code │
    │ ---     ┆ ---                  ┆ ---       │
    │ i64     ┆ str                  ┆ str       │
    ╞═════════╪══════════════════════╪═══════════╡
    │ 1       ┆ Boston Fleet         ┆ BOS       │
    │ 10      ┆ Detroit Clutch       ┆ DET       │
    │ 11      ┆ Hamilton Havoc       ┆ HAM       │
    │ 2       ┆ Minnesota Frost      ┆ MIN       │
    │ 3       ┆ Montréal Victoire    ┆ MTL       │
    │ …       ┆ …                    ┆ …         │
    │ 13      ┆ San Jose Sea Lions   ┆ SJ        │
    │ 8       ┆ Seattle Torrent      ┆ SEA       │
    │ 6       ┆ Toronto Sceptres     ┆ TOR       │
    │ 9       ┆ Vancouver Goldeneyes ┆ VAN       │
    │ 12      ┆ Vegas Vanguards      ┆ VGS       │
    └─────────┴──────────────────────┴───────────┘




```python
pwhl.pwhl_team_roster(team_id=3, season=SEASON).select(
    "first_name", "last_name", "tp_jersey_number", "position", "birthdate", "hometown"
).head()
```




    shape: (5, 6)
    ┌────────────┬───────────┬──────────────────┬──────────┬────────────┬──────────────────┐
    │ first_name ┆ last_name ┆ tp_jersey_number ┆ position ┆ birthdate  ┆ hometown         │
    │ ---        ┆ ---       ┆ ---              ┆ ---      ┆ ---        ┆ ---              │
    │ str        ┆ str       ┆ str              ┆ str      ┆ str        ┆ str              │
    ╞════════════╪═══════════╪══════════════════╪══════════╪════════════╪══════════════════╡
    │ Megan      ┆ Warrener  ┆ 1                ┆ G        ┆ 2003-07-03 ┆ Stoney Creek, ON │
    │ Maya       ┆ Labad     ┆ 4                ┆ F        ┆ 2002-05-07 ┆ Mascouche, QC    │
    │ Samantha   ┆ Isbell    ┆ 5                ┆ F        ┆ 1998-02-17 ┆ Thunder Bay, ON  │
    │ Laura      ┆ Stacey    ┆ 7                ┆ F        ┆ 1994-05-05 ┆ Kleinburg, ON    │
    │ Kati       ┆ Tabin     ┆ 9                ┆ D        ┆ 1997-04-21 ┆ Winnipeg, MB     │
    └────────────┴───────────┴──────────────────┴──────────┴────────────┴──────────────────┘



### One game

Everything about a single game takes the id from the schedule. Here is the last game of the 2026 final:


```python
final_id = games["game_id"][-1]
pwhl.pwhl_pbp(game_id=final_id).filter(pl.col("event") == "goal").select(
    "period_of_game", "time_of_period", "player_name_first", "player_name_last"
)
```




    shape: (4, 4)
    ┌────────────────┬────────────────┬───────────────────┬──────────────────┐
    │ period_of_game ┆ time_of_period ┆ player_name_first ┆ player_name_last │
    │ ---            ┆ ---            ┆ ---               ┆ ---              │
    │ str            ┆ str            ┆ str               ┆ str              │
    ╞════════════════╪════════════════╪═══════════════════╪══════════════════╡
    │ 2              ┆ 3:49           ┆ Abby              ┆ Roque            │
    │ 3              ┆ 9:58           ┆ Abby              ┆ Roque            │
    │ 3              ┆ 13:54          ┆ Maggie            ┆ Flaherty         │
    │ 3              ┆ 15:44          ┆ Lina              ┆ Ljungblom        │
    └────────────────┴────────────────┴───────────────────┴──────────────────┘



[`pwhl_player_toi`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_player_toi) adds up ice time and
[`pwhl_game_corsi`](../pwhl/reference/additional/hockeytech-leaguestat.md#pwhl_game_corsi) counts the shot attempts for and against while each player
was on the ice. The feed records no missed shots, so these counts are lower than NHL ones.


```python
ice = pwhl.pwhl_player_toi(game_id=final_id).select("player_id", "first_name", "last_name", "toi_seconds", "num_shifts")
attempts = pwhl.pwhl_game_corsi(game_id=final_id).select("player_id", "corsi_for", "corsi_against")
ice.join(attempts, on="player_id").with_columns(
    net=pl.col("corsi_for").cast(pl.Int64) - pl.col("corsi_against").cast(pl.Int64)
).drop("player_id").sort("net", "toi_seconds", descending=True).head()
```




    shape: (5, 7)
    ┌────────────┬────────────┬─────────────┬────────────┬───────────┬───────────────┬─────┐
    │ first_name ┆ last_name  ┆ toi_seconds ┆ num_shifts ┆ corsi_for ┆ corsi_against ┆ net │
    │ ---        ┆ ---        ┆ ---         ┆ ---        ┆ ---       ┆ ---           ┆ --- │
    │ str        ┆ str        ┆ i64         ┆ u32        ┆ i64       ┆ i64           ┆ i64 │
    ╞════════════╪════════════╪═════════════╪════════════╪═══════════╪═══════════════╪═════╡
    │ Fanuza     ┆ Kadirova   ┆ 1114        ┆ 21         ┆ 15        ┆ 3             ┆ 12  │
    │ Jocelyne   ┆ Larocque   ┆ 1428        ┆ 30         ┆ 18        ┆ 7             ┆ 11  │
    │ Sarah      ┆ Wozniewicz ┆ 1185        ┆ 29         ┆ 17        ┆ 6             ┆ 11  │
    │ Michela    ┆ Cava       ┆ 1035        ┆ 21         ┆ 12        ┆ 4             ┆ 8   │
    │ Rebecca    ┆ Leslie     ┆ 1118        ┆ 26         ┆ 17        ┆ 10            ┆ 7   │
    └────────────┴────────────┴─────────────┴────────────┴───────────┴───────────────┴─────┘



## Recipe: who makes the playoffs?

**The brief:** it is the morning of March 22, 2026, with 36 of 120 games left. Four of eight teams go to the playoffs. Toronto
holds the last place, and you work for Ottawa, just behind. The ticket office wants to know how likely a home playoff game is,
and the coach wants to know how many points it will take.

### 1. Get the data

All three seasons, because the method has to prove itself on races that are already over.


```python
history = season_games([2024, 2025, 2026])
seasons = history.filter(pl.col("game_type") == "regular")
made_it = {
    season: set(history.filter((pl.col("season") == season) & (pl.col("game_type") == "playoffs"))["home_team"])
    for season in [2024, 2025, 2026]
}
race = seasons.filter(pl.col("season") == 2026)
today = pl.date(2026, 3, 22)
done, left = race.filter(pl.col("date") < today), race.filter(pl.col("date") >= today)
print(len(left), "games left")
standings(done).select("team", "games", "points")
```

    36 games left





    shape: (8, 3)
    ┌───────────┬───────┬────────┐
    │ team      ┆ games ┆ points │
    │ ---       ┆ ---   ┆ ---    │
    │ str       ┆ u32   ┆ i32    │
    ╞═══════════╪═══════╪════════╡
    │ Minnesota ┆ 21    ┆ 42     │
    │ Boston    ┆ 21    ┆ 42     │
    │ Montréal  ┆ 20    ┆ 39     │
    │ Toronto   ┆ 22    ┆ 31     │
    │ Ottawa    ┆ 21    ┆ 28     │
    │ New York  ┆ 21    ┆ 27     │
    │ Vancouver ┆ 21    ┆ 24     │
    │ Seattle   ┆ 21    ┆ 19     │
    └───────────┴───────┴────────┘



### 2. Play the rest of the season 10,000 times

Keep the points each team already has, and play every remaining game on the real schedule. To start, make each game a coin
flip. The one number to measure is how often a game goes past regulation, because those games hand out points to both sides.


```python
late_share = (seasons["game_status"] != "Final").mean()
print(f"{late_share:.0%} of games go past regulation")


def simulate(done, left, runs=10_000, seed=1):
    rng = np.random.default_rng(seed)
    table = standings(done)
    row = {team: i for i, team in enumerate(table["team"])}
    points = np.tile(table["points"].to_numpy(), (runs, 1))
    for home, away in left.select("home_team", "away_team").iter_rows():
        winner_points = np.where(rng.random(runs) < late_share, 2, 3)
        home_points = np.where(rng.random(runs) < 0.5, winner_points, 3 - winner_points)
        points[:, row[home]] += home_points
        points[:, row[away]] += 3 - home_points
    order = points + rng.random(points.shape) / 2  # ties are broken at random
    places = (-order).argsort(axis=1).argsort(axis=1) + 1
    return table["team"].to_list(), points, places


teams, points, places = simulate(done, left)
odds = pl.DataFrame(
    {"team": teams, "odds": (places <= 4).mean(axis=0).round(2), "average_points": points.mean(axis=0).round(1)}
)
odds.sort("odds", descending=True)
```

    27% of games go past regulation





    shape: (8, 3)
    ┌───────────┬──────┬────────────────┐
    │ team      ┆ odds ┆ average_points │
    │ ---       ┆ ---  ┆ ---            │
    │ str       ┆ f64  ┆ f64            │
    ╞═══════════╪══════╪════════════════╡
    │ Minnesota ┆ 1.0  ┆ 55.4           │
    │ Boston    ┆ 1.0  ┆ 55.5           │
    │ Montréal  ┆ 0.99 ┆ 54.0           │
    │ Toronto   ┆ 0.45 ┆ 43.0           │
    │ Ottawa    ┆ 0.3  ┆ 41.5           │
    │ New York  ┆ 0.21 ┆ 40.5           │
    │ Vancouver ┆ 0.05 ┆ 37.5           │
    │ Seattle   ┆ 0.0  ┆ 32.5           │
    └───────────┴──────┴────────────────┘



### 3. Does it work?

Go back to each season at six points between 40% and 90% of the way through, forecast, and compare with the teams that got in.
The rival is the simplest forecast there is: the four teams in front today will stay there.


```python
rows = []
for season, qualified in made_it.items():
    season_table = seasons.filter(pl.col("season") == season)
    for share in [0.4, 0.5, 0.6, 0.7, 0.8, 0.9]:
        cut = round(share * len(season_table))
        names, _, finish = simulate(season_table[:cut], season_table[cut:])
        for place, (team, chance) in enumerate(zip(names, (finish <= 4).mean(axis=0)), start=1):
            rows.append((season, share, team, float(chance), float(place <= 4), float(team in qualified)))
checks = pl.DataFrame(rows, schema=["season", "share", "team", "odds", "in_front", "made_it"], orient="row")
checks.group_by("season").agg(
    error_simulation=((pl.col("odds") - pl.col("made_it")) ** 2).mean().round(3),
    error_top_four_today=((pl.col("in_front") - pl.col("made_it")) ** 2).mean().round(3),
).sort("season")
```




    shape: (3, 3)
    ┌────────┬──────────────────┬──────────────────────┐
    │ season ┆ error_simulation ┆ error_top_four_today │
    │ ---    ┆ ---              ┆ ---                  │
    │ i64    ┆ f64              ┆ f64                  │
    ╞════════╪══════════════════╪══════════════════════╡
    │ 2024   ┆ 0.134            ┆ 0.222                │
    │ 2025   ┆ 0.212            ┆ 0.333                │
    │ 2026   ┆ 0.088            ┆ 0.208                │
    └────────┴──────────────────┴──────────────────────┘



Lower is better, and the simulation wins in all three seasons. The other test is whether its percentages mean what they say:


```python
checks.with_columns(
    said=pl.when(pl.col("odds") < 0.25)
    .then(pl.lit("under 25%"))
    .when(pl.col("odds") < 0.5)
    .then(pl.lit("25 to 50%"))
    .when(pl.col("odds") < 0.75)
    .then(pl.lit("50 to 75%"))
    .otherwise(pl.lit("over 75%"))
).group_by("said").agg(
    forecasts=pl.len(), average_odds=pl.col("odds").mean().round(2), made_it=pl.col("made_it").mean().round(2)
).sort("average_odds")
```




    shape: (4, 4)
    ┌───────────┬───────────┬──────────────┬─────────┐
    │ said      ┆ forecasts ┆ average_odds ┆ made_it │
    │ ---       ┆ ---       ┆ ---          ┆ ---     │
    │ str       ┆ u32       ┆ f64          ┆ f64     │
    ╞═══════════╪═══════════╪══════════════╪═════════╡
    │ under 25% ┆ 26        ┆ 0.1          ┆ 0.08    │
    │ 25 to 50% ┆ 24        ┆ 0.39         ┆ 0.5     │
    │ 50 to 75% ┆ 18        ┆ 0.62         ┆ 0.67    │
    │ over 75%  ┆ 52        ┆ 0.94         ┆ 0.88    │
    └───────────┴───────────┴──────────────┴─────────┘



### 4. How many points does it take?

Look inside the simulated seasons. For each points total Ottawa ended on, how often was it enough?


```python
ottawa = teams.index("Ottawa")
needed = (
    pl.DataFrame({"points": points[:, ottawa], "made_it": places[:, ottawa] <= 4})
    .group_by("points")
    .agg(seasons=pl.len(), chance=pl.col("made_it").mean().round(2))
    .filter(pl.col("seasons") >= 100)
    .sort("points")
)
needed.filter(pl.col("chance").is_between(0.02, 0.98))
```




    shape: (9, 3)
    ┌────────┬─────────┬────────┐
    │ points ┆ seasons ┆ chance │
    │ ---    ┆ ---     ┆ ---    │
    │ i32    ┆ u32     ┆ f64    │
    ╞════════╪═════════╪════════╡
    │ 40     ┆ 988     ┆ 0.03   │
    │ 41     ┆ 955     ┆ 0.09   │
    │ 42     ┆ 933     ┆ 0.18   │
    │ 43     ┆ 935     ┆ 0.34   │
    │ 44     ┆ 813     ┆ 0.53   │
    │ 45     ┆ 685     ┆ 0.68   │
    │ 46     ┆ 564     ┆ 0.85   │
    │ 47     ┆ 407     ┆ 0.92   │
    │ 48     ┆ 274     ┆ 0.98   │
    └────────┴─────────┴────────┘



### 5. The chart

Run the forecast after every day of games to see the race the way the ticket office lived it.


```python
days = race["date"].unique().sort().to_list()
days = [day for day in days if race.filter(pl.col("date") <= day).height >= 24]
lines = {team: [] for team in teams}
for day in days:
    names, _, finish = simulate(race.filter(pl.col("date") <= day), race.filter(pl.col("date") > day), runs=4_000)
    for team, chance in zip(names, (finish <= 4).mean(axis=0)):
        lines[team].append(100 * chance)

colors = {"Ottawa": "#c8102e", "Toronto": "#1f6fb2", "New York": "#00856f"}
fig, ax = plt.subplots(figsize=(9, 5))
for team in sorted(teams, key=lambda name: name in colors):
    ax.plot(days, lines[team], color=colors.get(team, "#c3cad1"), linewidth=2.6 if team in colors else 1.4)
brief = done["date"][-1]
ax.axvline(brief, color="black", linestyle="--", linewidth=1)
ax.text(brief, 103, "March 22", ha="center")
labels = [
    ("Ottawa", "2026-04-17", 84, "right"),
    ("Toronto", "2026-04-09", 61, "left"),
    ("New York", "2026-01-20", 71, "center"),
]
for team, day, value, side in labels:
    ax.text(np.datetime64(day), value, team, color=colors[team], weight="bold", ha=side)
ax.text(np.datetime64("2026-02-12"), 60, "Olympic break", color="#5b6670", ha="center")
ax.xaxis.set_major_locator(plt.matplotlib.dates.MonthLocator())
ax.xaxis.set_major_formatter(plt.matplotlib.dates.DateFormatter("%b"))
ax.set_ylim(-2, 110)
ax.set_yticks(range(0, 101, 25), [f"{value}%" for value in range(0, 101, 25)])
ax.set_title(
    "Three teams, one place, and Ottawa took it in April\nChance of making the 2026 PWHL playoffs, after each day of games",
    loc="left",
)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](10_pwhl_intro_files/10_pwhl_intro_58_0.png)



**The answer:** tell the ticket office 30%, about one in three. Hold the arena dates, but don't sell them yet. Tell the coach
that 44 points is a coin flip, 46 is fairly safe and 48 is as good as certain. Ottawa had 28 points and nine games to play, so
a coin flip meant 16 of the 27 points still on offer.

They got exactly 16. Ottawa finished on 44, and Toronto stopped at 38, so in the end 39 would have done. That is how a 30%
chance works: it comes in about three times in ten, and the forecast was not wrong before and is not proven by it now.

Two limits. A coin flip ignores who is good, so it is a little too kind to weak teams and too careful about strong ones. And
three seasons is a small test: the calibration table has only 24 forecasts in its second row.

To run it on this season, change 2026 to the current season and `today` to the date, and take the games still to come from
[`pwhl_schedule`](../pwhl/reference/additional/hockeytech-leaguestat-2.md#pwhl_schedule). For another league, change the points for a win and the number
of playoff places.

## Where to next

- Every PWHL function: [release files](../pwhl/reference/loaders.md) and [live feed and on-ice numbers](../pwhl/reference/additional.md).
  Each release file also takes `return_as_pandas=True`.
- [`load_phf_schedules`](../pwhl/reference/loaders.md) and its siblings hold the older Premier Hockey Federation.
- The [minor and junior leagues tour](11_junior_hockey_intro.md) uses the same feed for 19 more leagues, and the
  [NHL tour](07_nhl_intro.md) covers the men's league.
- In R, use [fastRhockey](https://fastRhockey.sportsdataverse.org).
