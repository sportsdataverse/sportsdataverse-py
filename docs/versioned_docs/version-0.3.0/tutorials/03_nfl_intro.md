---
title: NFL tutorial
description: "Standings, injury reports and player tracking from NFL.com, and every play since 1999 from nflverse. The functions on this page need no key unless it says so."
sidebar_label: NFL
sidebar_position: 6
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/03_nfl_intro.ipynb
---

# 🏈 The NFL

> This page is the executed notebook [`03_nfl_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/03_nfl_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/03_nfl_intro.ipynb) to run it yourself.

Standings, injury reports and player tracking from NFL.com, and every play since 1999 from
[nflverse](https://nflverse.nflverse.com). The functions on this page need no key unless it says so.

If you know [nflreadpy](https://github.com/nflverse/nflreadpy), the `load_*` names will look familiar. The page ends with a
[recipe](#recipe-which-coaches-give-games-away-on-fourth-down): which teams gave away the most by kicking on fourth down?

## Setup

```sh
pip install "sportsdataverse[all]"
```

| You want | Use |
|---|---|
| Every play, with EPA and win probability | [`load_nfl_pbp`](../nfl/reference/loaders/pbp.md#load_nfl_pbp) |
| Games, scores and betting lines | [`load_nfl_schedule`](../nfl/reference/additional/nflverse-data-releases-3.md#load_nfl_schedule) |
| Weekly player stats, snap counts | [`load_nfl_player_stats`](../nfl/reference/additional/nflverse-data-releases-3.md#load_nfl_player_stats), [`load_nfl_snap_counts`](../nfl/reference/loaders/other-2.md#load_nfl_snap_counts) |
| Rosters, depth charts and drafts | [`load_nfl_rosters`](../nfl/reference/loaders/other-2.md#load_nfl_rosters), [`load_nfl_depth_charts`](../nfl/reference/loaders/other-2.md#load_nfl_depth_charts), [`load_nfl_draft_picks`](../nfl/reference/additional/nflverse-data-releases-2.md#load_nfl_draft_picks) |
| Standings and injuries from NFL.com | [`nfl_standings`](../nfl/reference/nfl_api/other.md#nfl_standings), [`nfl_injuries`](../nfl/reference/nfl_api/other.md#nfl_injuries) |
| Player tracking (Next Gen Stats) | [`nfl_ngs_statboard`](../nfl/reference/additional/nfl-pro.md#nfl_ngs_statboard), [`nfl_ngs_leaders`](../nfl/reference/additional/nfl-pro.md#nfl_ngs_leaders) |
| Today's scores from ESPN | [`espn_nfl_schedule`](../nfl/reference/additional/espn.md#espn_nfl_schedule) |


```python
import matplotlib.pyplot as plt
import polars as pl
import sdvplot
from sportsdataverse import nfl

SEASON = 2025
```

## Every play of a season

About 49,000 rows, one per play. `epa` is how many points the play was worth compared with an average play from the same
spot.


```python
pbp = nfl.load_nfl_pbp([SEASON])
print(pbp.shape)
pbp.filter(pl.col("down").is_not_null()).select(
    "game_id", "posteam", "down", "ydstogo", "play_type", "yards_gained", "epa", "wp"
).head()
```

    (48771, 372)





    shape: (5, 8)
    ┌────────────────┬─────────┬──────┬─────────┬───────────┬──────────────┬───────────┬──────────┐
    │ game_id        ┆ posteam ┆ down ┆ ydstogo ┆ play_type ┆ yards_gained ┆ epa       ┆ wp       │
    │ ---            ┆ ---     ┆ ---  ┆ ---     ┆ ---       ┆ ---          ┆ ---       ┆ ---      │
    │ str            ┆ str     ┆ f64  ┆ f64     ┆ str       ┆ f64          ┆ f64       ┆ f64      │
    ╞════════════════╪═════════╪══════╪═════════╪═══════════╪══════════════╪═══════════╪══════════╡
    │ 2025_01_ARI_NO ┆ ARI     ┆ 1.0  ┆ 10.0    ┆ run       ┆ 3.0          ┆ -0.196533 ┆ 0.433909 │
    │ 2025_01_ARI_NO ┆ ARI     ┆ 2.0  ┆ 7.0     ┆ pass      ┆ 11.0         ┆ 0.903273  ┆ 0.419904 │
    │ 2025_01_ARI_NO ┆ ARI     ┆ 1.0  ┆ 10.0    ┆ pass      ┆ -11.0        ┆ -1.186692 ┆ 0.454899 │
    │ 2025_01_ARI_NO ┆ ARI     ┆ 2.0  ┆ 21.0    ┆ run       ┆ -2.0         ┆ -0.666085 ┆ 0.404215 │
    │ 2025_01_ARI_NO ┆ ARI     ┆ 3.0  ┆ 23.0    ┆ run       ┆ 1.0          ┆ -0.579724 ┆ 0.379757 │
    └────────────────┴─────────┴──────┴─────────┴───────────┴──────────────┴───────────┴──────────┘



The best offenses, and how often they score once they get inside the 20:


```python
snaps = pbp.filter(pl.col("play_type").is_in(["run", "pass"]) & pl.col("epa").is_not_null())
snaps.group_by("posteam").agg(plays=pl.len(), epa_per_play=pl.col("epa").mean().round(3)).sort(
    "epa_per_play", descending=True
).head()
```




    shape: (5, 3)
    ┌─────────┬───────┬──────────────┐
    │ posteam ┆ plays ┆ epa_per_play │
    │ ---     ┆ ---   ┆ ---          │
    │ str     ┆ u32   ┆ f64          │
    ╞═════════╪═══════╪══════════════╡
    │ LA      ┆ 1260  ┆ 0.137        │
    │ BUF     ┆ 1203  ┆ 0.124        │
    │ GB      ┆ 1063  ┆ 0.111        │
    │ DET     ┆ 1051  ┆ 0.087        │
    │ DAL     ┆ 1104  ┆ 0.086        │
    └─────────┴───────┴──────────────┘




```python
pbp.filter((pl.col("yardline_100") <= 20) & pl.col("down").is_not_null()).group_by("posteam", "game_id", "drive").agg(
    scored=(pl.col("td_team") == pl.col("posteam")).any()
).group_by("posteam").agg(trips=pl.len(), touchdown_pct=(pl.col("scored").mean() * 100).round(1)).sort(
    "touchdown_pct", descending=True
).head()
```




    shape: (5, 3)
    ┌─────────┬───────┬───────────────┐
    │ posteam ┆ trips ┆ touchdown_pct │
    │ ---     ┆ ---   ┆ ---           │
    │ str     ┆ u32   ┆ f64           │
    ╞═════════╪═══════╪═══════════════╡
    │ CIN     ┆ 54    ┆ 66.7          │
    │ BUF     ┆ 75    ┆ 66.7          │
    │ PHI     ┆ 50    ┆ 66.0          │
    │ WAS     ┆ 49    ┆ 65.3          │
    │ SF      ┆ 69    ┆ 65.2          │
    └─────────┴───────┴───────────────┘



### A win probability chart

Baltimore led Buffalo by 15 with a little over four minutes left in week 1. `home_wp` is the home team's chance of winning before each
play, and the colors come from [sdvplot](https://sdvplot.sportsdataverse.org/).


```python
game = pbp.filter(pl.col("game_id") == f"{SEASON}_01_BAL_BUF").drop_nulls("home_wp")
home_color, away_color = sdvplot.team_colors("nfl", ["BUF", "BAL"])
x, y = range(game.height), game["home_wp"].to_numpy()

fig, ax = plt.subplots(figsize=(9, 4))
ax.fill_between(x, 0.5, y, where=y >= 0.5, interpolate=True, color=home_color, label="Buffalo")
ax.fill_between(x, 0.5, y, where=y < 0.5, interpolate=True, color=away_color, label="Baltimore")
ax.set_ylim(0, 1)
ax.set_xlabel("Play number")
ax.set_ylabel("Buffalo's chance of winning")
ax.set_title(f"Baltimore at Buffalo, week 1 of {SEASON}", loc="left")
ax.legend(frameon=False)
plt.show()
```



![png](03_nfl_intro_files/03_nfl_intro_9_0.png)



## Players

`load_nfl_player_stats` has one row per player and week, so season totals are a `group_by` away:


```python
weekly = nfl.load_nfl_player_stats([SEASON]).filter(pl.col("season_type") == "REG")
weekly.group_by("player_display_name", "position").agg(
    pl.col("targets", "receptions", "receiving_yards", "receiving_tds").sum(),
    epa=pl.col("receiving_epa").sum().round(1),
).sort("receiving_yards", descending=True).head()
```




    shape: (5, 7)
    ┌─────────────────────┬──────────┬─────────┬────────────┬─────────────────┬───────────────┬──────┐
    │ player_display_name ┆ position ┆ targets ┆ receptions ┆ receiving_yards ┆ receiving_tds ┆ epa  │
    │ ---                 ┆ ---      ┆ ---     ┆ ---        ┆ ---             ┆ ---           ┆ ---  │
    │ str                 ┆ str      ┆ i32     ┆ i32        ┆ f64             ┆ i32           ┆ f64  │
    ╞═════════════════════╪══════════╪═════════╪════════════╪═════════════════╪═══════════════╪══════╡
    │ Jaxon Smith-Njigba  ┆ WR       ┆ 163     ┆ 119        ┆ 1793.0          ┆ 10            ┆ 71.2 │
    │ Puka Nacua          ┆ WR       ┆ 166     ┆ 129        ┆ 1715.0          ┆ 10            ┆ 95.3 │
    │ George Pickens      ┆ WR       ┆ 137     ┆ 93         ┆ 1429.0          ┆ 9             ┆ 71.7 │
    │ Ja'Marr Chase       ┆ WR       ┆ 185     ┆ 125        ┆ 1412.0          ┆ 8             ┆ 32.4 │
    │ Amon-Ra St. Brown   ┆ WR       ┆ 172     ┆ 117        ┆ 1401.0          ┆ 11            ┆ 46.9 │
    └─────────────────────┴──────────┴─────────┴────────────┴─────────────────┴───────────────┴──────┘



Which running backs never come off the field?


```python
nfl.load_nfl_snap_counts([SEASON]).filter((pl.col("position") == "RB") & (pl.col("game_type") == "REG")).group_by(
    "player", "team"
).agg(games=pl.len(), snap_pct=(pl.col("offense_pct").mean() * 100).round(1)).filter(pl.col("games") >= 10).sort(
    "snap_pct", descending=True
).head()
```




    shape: (5, 4)
    ┌─────────────────────┬──────┬───────┬──────────┐
    │ player              ┆ team ┆ games ┆ snap_pct │
    │ ---                 ┆ ---  ┆ ---   ┆ ---      │
    │ str                 ┆ str  ┆ u32   ┆ f64      │
    ╞═════════════════════╪══════╪═══════╪══════════╡
    │ Christian McCaffrey ┆ SF   ┆ 17    ┆ 83.1     │
    │ Jonathan Taylor     ┆ IND  ┆ 17    ┆ 82.6     │
    │ Saquon Barkley      ┆ PHI  ┆ 16    ┆ 78.3     │
    │ Bijan Robinson      ┆ ATL  ┆ 17    ┆ 78.2     │
    │ Ashton Jeanty       ┆ LV   ┆ 17    ┆ 77.9     │
    └─────────────────────┴──────┴───────┴──────────┘



The best value of the 2020 draft, by Pro Football Reference's weighted career value (`w_av`):


```python
nfl.load_nfl_draft_picks().filter(pl.col("season") == 2020).sort("w_av", descending=True, nulls_last=True).select(
    "round", "pick", "team", "pfr_player_name", "position", "college", "w_av"
).head()
```




    shape: (5, 7)
    ┌───────┬──────┬──────┬──────────────────┬──────────┬──────────┬──────┐
    │ round ┆ pick ┆ team ┆ pfr_player_name  ┆ position ┆ college  ┆ w_av │
    │ ---   ┆ ---  ┆ ---  ┆ ---              ┆ ---      ┆ ---      ┆ ---  │
    │ i32   ┆ i32  ┆ str  ┆ str              ┆ str      ┆ str      ┆ i32  │
    ╞═══════╪══════╪══════╪══════════════════╪══════════╪══════════╪══════╡
    │ 2     ┆ 53   ┆ PHI  ┆ Jalen Hurts      ┆ QB       ┆ Oklahoma ┆ 79   │
    │ 1     ┆ 6    ┆ LAC  ┆ Justin Herbert   ┆ QB       ┆ Oregon   ┆ 74   │
    │ 1     ┆ 17   ┆ DAL  ┆ CeeDee Lamb      ┆ WR       ┆ Oklahoma ┆ 65   │
    │ 1     ┆ 22   ┆ MIN  ┆ Justin Jefferson ┆ WR       ┆ LSU      ┆ 65   │
    │ 1     ┆ 13   ┆ TAM  ┆ Tristan Wirfs    ┆ T        ┆ Iowa     ┆ 64   │
    └───────┴──────┴──────┴──────────────────┴──────────┴──────────┴──────┘



## Games, lines and standings


```python
schedule = nfl.load_nfl_schedule([SEASON]).filter(pl.col("game_type") == "REG")
schedule.with_columns(upset=pl.col("spread_line").abs()).filter(
    pl.col("result").sign() == -pl.col("spread_line").sign()
).sort("upset", descending=True).select(
    "week", "away_team", "away_score", "home_team", "home_score", "spread_line"
).head()
```




    shape: (5, 6)
    ┌──────┬───────────┬────────────┬───────────┬────────────┬─────────────┐
    │ week ┆ away_team ┆ away_score ┆ home_team ┆ home_score ┆ spread_line │
    │ ---  ┆ ---       ┆ ---        ┆ ---       ┆ ---        ┆ ---         │
    │ i32  ┆ str       ┆ i32        ┆ str       ┆ i32        ┆ f64         │
    ╞══════╪═══════════╪════════════╪═══════════╪════════════╪═════════════╡
    │ 9    ┆ CAR       ┆ 16         ┆ GB        ┆ 13         ┆ 12.5        │
    │ 13   ┆ LA        ┆ 28         ┆ CAR       ┆ 31         ┆ -10.0       │
    │ 9    ┆ MIN       ┆ 27         ┆ DET       ┆ 24         ┆ 9.5         │
    │ 18   ┆ CLE       ┆ 20         ┆ CIN       ┆ 18         ┆ 9.5         │
    │ 3    ┆ GB        ┆ 10         ┆ CLE       ┆ 13         ┆ -8.5        │
    └──────┴───────────┴────────────┴───────────┴────────────┴─────────────┘



Those are the biggest upsets. `spread_line` is how many points the home team was expected to win by.

[`nfl_season_standings`](../nfl/reference/additional/analytics.md#nfl_season_standings) turns any table of games into standings, with the
NFL's tiebreakers and playoff seeds. It works on a season in progress, or on games you simulated yourself.


```python
nfl.nfl_season_standings(nfl.load_nfl_schedule([SEASON])).filter(pl.col("conf") == "AFC").sort("conf_rank").select(
    "conf_rank", "team", "wins", "losses", "div_rank"
).head(7)
```




    shape: (7, 5)
    ┌───────────┬──────┬──────┬────────┬──────────┐
    │ conf_rank ┆ team ┆ wins ┆ losses ┆ div_rank │
    │ ---       ┆ ---  ┆ ---  ┆ ---    ┆ ---      │
    │ i64       ┆ str  ┆ f64  ┆ i64    ┆ i64      │
    ╞═══════════╪══════╪══════╪════════╪══════════╡
    │ 1         ┆ DEN  ┆ 14.0 ┆ 3      ┆ 1        │
    │ 2         ┆ NE   ┆ 14.0 ┆ 3      ┆ 1        │
    │ 3         ┆ JAX  ┆ 13.0 ┆ 4      ┆ 1        │
    │ 4         ┆ PIT  ┆ 10.0 ┆ 7      ┆ 1        │
    │ 5         ┆ HOU  ┆ 12.0 ┆ 5      ┆ 2        │
    │ 6         ┆ BUF  ┆ 12.0 ┆ 5      ┆ 2        │
    │ 7         ┆ LAC  ┆ 11.0 ┆ 6      ┆ 2        │
    └───────────┴──────┴──────┴────────┴──────────┘



## From NFL.com

The library asks NFL.com for an anonymous token by itself, so these work without an account.


```python
nfl.nfl_standings(season=SEASON, season_type="REG", week=18).sort("overall_wins", descending=True).select(
    "team_full_name", "overall_wins", "overall_losses", "division_rank", "conference_rank"
).head()
```




    shape: (5, 5)
    ┌──────────────────────┬──────────────┬────────────────┬───────────────┬─────────────────┐
    │ team_full_name       ┆ overall_wins ┆ overall_losses ┆ division_rank ┆ conference_rank │
    │ ---                  ┆ ---          ┆ ---            ┆ ---           ┆ ---             │
    │ str                  ┆ i64          ┆ i64            ┆ i64           ┆ i64             │
    ╞══════════════════════╪══════════════╪════════════════╪═══════════════╪═════════════════╡
    │ Denver Broncos       ┆ 14           ┆ 3              ┆ 1             ┆ 1               │
    │ New England Patriots ┆ 14           ┆ 3              ┆ 1             ┆ 2               │
    │ Seattle Seahawks     ┆ 14           ┆ 3              ┆ 1             ┆ 1               │
    │ Jacksonville Jaguars ┆ 13           ┆ 4              ┆ 1             ┆ 3               │
    │ Buffalo Bills        ┆ 12           ┆ 5              ┆ 2             ┆ 6               │
    └──────────────────────┴──────────────┴────────────────┴───────────────┴─────────────────┘




```python
nfl.nfl_injuries(season=SEASON, season_type="REG", week=10).filter(pl.col("injury_status") == "OUT").select(
    "team_full_name", "person_display_name", "position", "injuries", "practice_status"
).head()
```




    shape: (5, 5)
    ┌──────────────────┬─────────────────────┬──────────┬──────────────────┬─────────────────┐
    │ team_full_name   ┆ person_display_name ┆ position ┆ injuries         ┆ practice_status │
    │ ---              ┆ ---                 ┆ ---      ┆ ---              ┆ ---             │
    │ str              ┆ str                 ┆ str      ┆ str              ┆ str             │
    ╞══════════════════╪═════════════════════╪══════════╪══════════════════╪═════════════════╡
    │ Atlanta Falcons  ┆ DeMarcco Hellams    ┆ S        ┆ ['Hamstring']    ┆ DIDNOT          │
    │ Atlanta Falcons  ┆ Jack Nelson         ┆ T        ┆ ['Calf']         ┆ DIDNOT          │
    │ Baltimore Ravens ┆ Isaiah Likely       ┆ TE       ┆ ['Foot']         ┆ DIDNOT          │
    │ Baltimore Ravens ┆ Patrick Ricard      ┆ FB       ┆ ['Calf']         ┆ DIDNOT          │
    │ Buffalo Bills    ┆ Tyler Bass          ┆ K        ┆ ['Hip', 'Groin'] ┆ DIDNOT          │
    └──────────────────┴─────────────────────┴──────────┴──────────────────┴─────────────────┘




```python
nfl.nfl_weekly_game_details(season=SEASON, season_type="REG", week=1).select(
    "date", "away_team_full_name", "home_team_full_name"
).head()
```




    shape: (5, 3)
    ┌────────────┬──────────────────────┬──────────────────────┐
    │ date       ┆ away_team_full_name  ┆ home_team_full_name  │
    │ ---        ┆ ---                  ┆ ---                  │
    │ str        ┆ str                  ┆ str                  │
    ╞════════════╪══════════════════════╪══════════════════════╡
    │ 2025-09-05 ┆ Dallas Cowboys       ┆ Philadelphia Eagles  │
    │ 2025-09-06 ┆ Kansas City Chiefs   ┆ Los Angeles Chargers │
    │ 2025-09-07 ┆ Tampa Bay Buccaneers ┆ Atlanta Falcons      │
    │ 2025-09-07 ┆ Cincinnati Bengals   ┆ Cleveland Browns     │
    │ 2025-09-07 ┆ Miami Dolphins       ┆ Indianapolis Colts   │
    └────────────┴──────────────────────┴──────────────────────┘



[`nfl_rosters`](../nfl/reference/nfl_api/other.md#nfl_rosters), [`nfl_weeks`](../nfl/reference/nfl_api/other.md#nfl_weeks) and
[`nfl_game_summaries`](../nfl/reference/nfl_api/game.md#nfl_game_summaries) (the live state of each game) work the same way.

## Player tracking

Next Gen Stats come from the chips in the players' shoulder pads. A statboard is a season table for passing, rushing or
receiving:


```python
nfl.nfl_ngs_statboard(stat_type="passing", season=SEASON, season_type="REG").sort(
    "completionPercentageAboveExpectation", descending=True
).select("playerName", "attempts", "completionPercentageAboveExpectation", "avgTimeToThrow", "aggressiveness").head()
```




    shape: (5, 5)
    ┌──────────────┬──────────┬─────────────────────────────────┬────────────────┬────────────────┐
    │ playerName   ┆ attempts ┆ completionPercentageAboveExpec… ┆ avgTimeToThrow ┆ aggressiveness │
    │ ---          ┆ ---      ┆ ---                             ┆ ---            ┆ ---            │
    │ str          ┆ i64      ┆ f64                             ┆ f64            ┆ f64            │
    ╞══════════════╪══════════╪═════════════════════════════════╪════════════════╪════════════════╡
    │ Drake Maye   ┆ 492      ┆ 9.027012                        ┆ 2.973246       ┆ 17.886179      │
    │ Brock Purdy  ┆ 284      ┆ 4.865669                        ┆ 3.168426       ┆ 15.84507       │
    │ Dak Prescott ┆ 600      ┆ 4.600967                        ┆ 2.8197         ┆ 20.333333      │
    │ Sam Darnold  ┆ 477      ┆ 4.098784                        ┆ 2.865097       ┆ 13.207547      │
    │ Jordan Love  ┆ 439      ┆ 3.929385                        ┆ 2.890995       ┆ 16.173121      │
    └──────────────┴──────────┴─────────────────────────────────┴────────────────┴────────────────┘



The fastest ball carriers of the season, in miles per hour:


```python
nfl.nfl_ngs_leaders(category="speed", season=SEASON, season_type="REG").select(
    "leader_playerName", "leader_teamAbbr", "leader_maxSpeed", "leader_yards"
).head()
```




    shape: (5, 4)
    ┌───────────────────┬─────────────────┬─────────────────┬──────────────┐
    │ leader_playerName ┆ leader_teamAbbr ┆ leader_maxSpeed ┆ leader_yards │
    │ ---               ┆ ---             ┆ ---             ┆ ---          │
    │ str               ┆ str             ┆ f64             ┆ i64          │
    ╞═══════════════════╪═════════════════╪═════════════════╪══════════════╡
    │ Jonathan Taylor   ┆ IND             ┆ 22.377273       ┆ 43           │
    │ Jahmyr Gibbs      ┆ DET             ┆ 22.34           ┆ 42           │
    │ Jahmyr Gibbs      ┆ DET             ┆ 22.234091       ┆ 78           │
    │ Jahmyr Gibbs      ┆ DET             ┆ 22.172727       ┆ 69           │
    │ Brian Thomas Jr.  ┆ JAX             ┆ 22.131818       ┆ 46           │
    └───────────────────┴─────────────────┴─────────────────┴──────────────┘



For history back to 2016, [`load_nfl_nextgen_stats`](../nfl/reference/additional/nflverse-data-releases-2.md#load_nfl_nextgen_stats) reads the same numbers
from release files. Week 0 holds the season totals. Who gets open?


```python
nfl.load_nfl_nextgen_stats([SEASON], stat_type="receiving").filter(
    (pl.col("week") == 0) & (pl.col("targets") >= 80) & (pl.col("player_position") == "WR")
).sort("avg_separation", descending=True).select(
    "player_display_name", "team_abbr", "targets", pl.col("avg_separation", "avg_cushion").round(2)
).head()
```




    shape: (5, 5)
    ┌─────────────────────┬───────────┬─────────┬────────────────┬─────────────┐
    │ player_display_name ┆ team_abbr ┆ targets ┆ avg_separation ┆ avg_cushion │
    │ ---                 ┆ ---       ┆ ---     ┆ ---            ┆ ---         │
    │ str                 ┆ str       ┆ i32     ┆ f64            ┆ f64         │
    ╞═════════════════════╪═══════════╪═════════╪════════════════╪═════════════╡
    │ Khalil Shakir       ┆ BUF       ┆ 95      ┆ 3.79           ┆ 6.76        │
    │ Tre Tucker          ┆ LV        ┆ 92      ┆ 3.56           ┆ 7.65        │
    │ Deebo Samuel        ┆ WAS       ┆ 99      ┆ 3.55           ┆ 6.25        │
    │ Zay Flowers         ┆ BAL       ┆ 118     ┆ 3.52           ┆ 6.49        │
    │ Wan'Dale Robinson   ┆ NYG       ┆ 140     ┆ 3.34           ┆ 6.71        │
    └─────────────────────┴───────────┴─────────┴────────────────┴─────────────┘



## Scores from ESPN


```python
nfl.espn_nfl_schedule(dates=20250907).select(
    "away_display_name", "away_score", "home_score", "home_display_name", "status_type_description"
).head()
```




    shape: (5, 5)
    ┌──────────────────────┬────────────┬────────────┬──────────────────────┬─────────────────────────┐
    │ away_display_name    ┆ away_score ┆ home_score ┆ home_display_name    ┆ status_type_description │
    │ ---                  ┆ ---        ┆ ---        ┆ ---                  ┆ ---                     │
    │ str                  ┆ str        ┆ str        ┆ str                  ┆ str                     │
    ╞══════════════════════╪════════════╪════════════╪══════════════════════╪═════════════════════════╡
    │ Tampa Bay Buccaneers ┆ 23         ┆ 20         ┆ Atlanta Falcons      ┆ Final                   │
    │ Cincinnati Bengals   ┆ 17         ┆ 16         ┆ Cleveland Browns     ┆ Final                   │
    │ Miami Dolphins       ┆ 8          ┆ 33         ┆ Indianapolis Colts   ┆ Final                   │
    │ Las Vegas Raiders    ┆ 20         ┆ 13         ┆ New England Patriots ┆ Final                   │
    │ Arizona Cardinals    ┆ 20         ┆ 13         ┆ New Orleans Saints   ┆ Final                   │
    └──────────────────────┴────────────┴────────────┴──────────────────────┴─────────────────────────┘



## Sources that need an account

- **NFL Pro** (`pro.nfl.com`) needs an NFL+ Premium login: set `NFLPRO_TOKEN`, or `NFLPRO_EMAIL` and `NFLPRO_PW`.
- **PFF** needs an API key from PFF: set `SDV_PY_PFF_API_KEY`.

```python
from sportsdataverse.nfl.nflpro import nfl_pro_players_offense_passing_season
from sportsdataverse.nfl.pff_api import pff_api_facet_defense_coverage

nfl_pro_players_offense_passing_season(season=2025)
pff_api_facet_defense_coverage(season=2025)
```

To run our own play-by-play processing on one game, live or finished, use
[`NFLPlayProcess`](../nfl/reference/additional/play-by-play-processing.md#NFLPlayProcess). It reads ESPN by default, and `source="shield"` reads NFL.com.

## Recipe: which coaches give games away on fourth down?

**The brief:** you are writing a column about cautious coaches. You want to name the teams that lost the most by kicking
when they should have gone for it, and you want a number that survives an angry phone call.

### 1. Get the data

Every fourth down of the 2025 regular season, without overtime.


```python
fourth = pbp.filter(
    (pl.col("season_type") == "REG")
    & (pl.col("down") == 4)
    & (pl.col("qtr") <= 4)
    & pl.col("play_type").is_in(["run", "pass", "punt", "field_goal"])
).with_columns(went=pl.col("play_type").is_in(["run", "pass"]))
print(f"{fourth.height:,} fourth downs, and teams went for it on {fourth['went'].mean():.0%} of them")
```

    3,773 fourth downs, and teams went for it on 23% of them


### 2. The list you were handed

The usual way to rank bold coaches is by how often they go for it.


```python
fourth.group_by("posteam").agg(
    fourth_downs=pl.len(), went_pct=(pl.col("went").mean() * 100).round(1), average_wp=pl.col("wp").mean().round(2)
).sort("went_pct", descending=True).head()
```




    shape: (5, 4)
    ┌─────────┬──────────────┬──────────┬────────────┐
    │ posteam ┆ fourth_downs ┆ went_pct ┆ average_wp │
    │ ---     ┆ ---          ┆ ---      ┆ ---        │
    │ str     ┆ u32          ┆ f64      ┆ f64        │
    ╞═════════╪══════════════╪══════════╪════════════╡
    │ CAR     ┆ 120          ┆ 32.5     ┆ 0.4        │
    │ BUF     ┆ 101          ┆ 31.7     ┆ 0.52       │
    │ DAL     ┆ 109          ┆ 31.2     ┆ 0.45       │
    │ NYG     ┆ 121          ┆ 30.6     ┆ 0.42       │
    │ NYJ     ┆ 139          ┆ 29.5     ┆ 0.26       │
    └─────────┴──────────────┴──────────┴────────────┘



The Jets make the top five, and they were not bold. They were losing: when a fourth down came up, their chance of winning
(`average_wp`) was 26% on average, and a team that far behind goes for it because it has to. A fair list has to look at
each decision in its own situation.

### 3. Judge every decision

[`get_4th_down_probs`](../nfl/reference/additional/models-and-calculators-9.md#get_4th_down_probs) works out the chance of winning for each choice (go,
kick, punt) from the score, the clock, the distance and the field position. `go_boost` is how many percentage points going
for it adds over the best kick.


```python
decisions = pl.from_pandas(nfl.get_4th_down_probs(fourth))
clear = decisions.filter(pl.col("go_boost") >= 2)
print(f"{clear.height} times, going for it was worth at least 2 points of win probability")
print(f"Coaches did it {clear['went'].mean():.0%} of the time")
clear.group_by("ydstogo").agg(chances=pl.len(), went_pct=(pl.col("went").mean() * 100).round(0)).sort("ydstogo").head()
```

    Downloading fd_model.ubj from the nfl_model_artifacts release… (caching under /home/runner/.cache/sportsdataverse/nfl/models/nfl_model_artifacts)


    Downloading wp_model.ubj from the nfl_model_artifacts release… (caching under /home/runner/.cache/sportsdataverse/nfl/models/nfl_model_artifacts)


    666 times, going for it was worth at least 2 points of win probability
    Coaches did it 62% of the time





    shape: (5, 3)
    ┌─────────┬─────────┬──────────┐
    │ ydstogo ┆ chances ┆ went_pct │
    │ ---     ┆ ---     ┆ ---      │
    │ f64     ┆ u32     ┆ f64      │
    ╞═════════╪═════════╪══════════╡
    │ 1.0     ┆ 302     ┆ 78.0     │
    │ 2.0     ┆ 107     ┆ 55.0     │
    │ 3.0     ┆ 83      ┆ 51.0     │
    │ 4.0     ┆ 54      ┆ 50.0     │
    │ 5.0     ┆ 36      ┆ 33.0     │
    └─────────┴─────────┴──────────┘



We only count calls worth 2 points or more, because the model cannot settle a closer one. Coaches have learned to go on
fourth and 1. With 5 yards to go, they still pass up most of the good chances.

### 4. The bill

Add up what each team gave away when it kicked instead. A total of 100 is one whole win.


```python
bill = (
    clear.group_by("posteam")
    .agg(
        chances=pl.len(),
        kicked=(~pl.col("went")).sum(),
        given_away=pl.col("go_boost").filter(~pl.col("went")).sum().round(1),
    )
    .sort("given_away")
)

fig, ax = plt.subplots(figsize=(9, 7.5))
ax.barh(bill["posteam"], bill["given_away"], color=sdvplot.team_colors("nfl", bill["posteam"].to_list()))
ax.set_xlabel("Win probability given away over the season (100 = one win)")
ax.set_title("What each team gave away by kicking", loc="left")
ax.spines[["top", "right"]].set_visible(False)
ax.margins(y=0.01)
plt.show()
bill.reverse().head()
```



![png](03_nfl_intro_files/03_nfl_intro_44_0.png)






    shape: (5, 4)
    ┌─────────┬─────────┬────────┬────────────┐
    │ posteam ┆ chances ┆ kicked ┆ given_away │
    │ ---     ┆ ---     ┆ ---    ┆ ---        │
    │ str     ┆ u32     ┆ u32    ┆ f64        │
    ╞═════════╪═════════╪════════╪════════════╡
    │ PIT     ┆ 35      ┆ 18     ┆ 60.9       │
    │ HOU     ┆ 25      ┆ 15     ┆ 47.2       │
    │ KC      ┆ 37      ┆ 14     ┆ 46.2       │
    │ BAL     ┆ 22      ┆ 11     ┆ 41.1       │
    │ CHI     ┆ 31      ┆ 13     ┆ 39.5       │
    └─────────┴─────────┴────────┴────────────┘



The single worst call of the season is one you have already seen on this page. With 1:33 left in week 1, Baltimore led
Buffalo by 2 and punted on fourth and 3:


```python
clear.filter(~pl.col("went")).sort("go_boost", descending=True).select(
    "week", "posteam", "defteam", "qtr", "time", "ydstogo", "score_differential", pl.col("go_boost").round(1)
).head(3)
```




    shape: (3, 8)
    ┌──────┬─────────┬─────────┬─────┬───────┬─────────┬────────────────────┬──────────┐
    │ week ┆ posteam ┆ defteam ┆ qtr ┆ time  ┆ ydstogo ┆ score_differential ┆ go_boost │
    │ ---  ┆ ---     ┆ ---     ┆ --- ┆ ---   ┆ ---     ┆ ---                ┆ ---      │
    │ i32  ┆ str     ┆ str     ┆ f64 ┆ str   ┆ f64     ┆ f64                ┆ f64      │
    ╞══════╪═════════╪═════════╪═════╪═══════╪═════════╪════════════════════╪══════════╡
    │ 1    ┆ BAL     ┆ BUF     ┆ 4.0 ┆ 01:33 ┆ 3.0     ┆ 2.0                ┆ 8.8      │
    │ 7    ┆ PIT     ┆ CIN     ┆ 4.0 ┆ 05:26 ┆ 4.0     ┆ -6.0               ┆ 8.0      │
    │ 17   ┆ CLE     ┆ PIT     ┆ 4.0 ┆ 02:24 ┆ 1.0     ┆ 4.0                ┆ 7.9      │
    └──────┴─────────┴─────────┴─────┴───────┴─────────┴────────────────────┴──────────┘




```python
worst = bill.row(-1, named=True)
stubborn = bill.filter(pl.col("chances") >= 15).sort(pl.col("kicked") / pl.col("chances")).row(-1, named=True)
for label, team in [("Gave away the most", worst), ("Most stubborn, from 15 chances", stubborn)]:
    print(
        f"{label}: {team['posteam']}, {team['kicked']} kicks in {team['chances']} chances, {team['given_away'] / 100:.2f} wins"
    )
```

    Gave away the most: PIT, 18 kicks in 35 chances, 0.61 wins
    Most stubborn, from 15 chances: LAC, 13 kicks in 17 chances, 0.39 wins


**The answer:** Pittsburgh gave away the most, more than half a win. The Chargers were the most stubborn: they kicked on about
three of every four clear chances.

Before you print it: a season of these mistakes costs even the worst team less than one win, so "his punting cost them the
playoffs" is a claim about one game, not the year. The model also doesn't know that the center was hurt or that it was
windy. To run this for another year, change `SEASON`.

## Where to next

- [All NFL functions](../nfl/index.md)
- [Betting odds tutorial](../tutorials/12_odds_intro.md): live lines and what they imply
- [College football tutorial](../tutorials/02_cfb_intro.md)
- [Fantasy tutorial](../tutorials/31_ratings_and_fantasy_intro.md): who everyone is picking up, and whether they should
- In R, the same data lives in [nflreadr](https://nflreadr.nflverse.com) and [nflfastR](https://www.nflfastr.com)
