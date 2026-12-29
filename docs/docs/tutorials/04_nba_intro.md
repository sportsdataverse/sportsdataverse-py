---
title: NBA tutorial
description: "Scores, standings and players from ESPN, whole seasons of box scores and shots from the SportsDataverse releases, and the official stats.nba.com API."
sidebar_label: NBA
sidebar_position: 2
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/04_nba_intro.ipynb
---

# 🏀 The NBA

> This page is the executed notebook [`04_nba_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/04_nba_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/04_nba_intro.ipynb) to run it yourself.

Scores, standings and players from ESPN, whole seasons of box scores and shots from the SportsDataverse releases, and the
official stats.nba.com API.

If you know the R package [hoopR](https://hoopR.sportsdataverse.org), the names will look familiar. The page ends with a
[recipe](#recipe-what-does-a-back-to-back-cost): how many points does a team lose by playing two nights in a row, and who
got the worst of the 2026 schedule?

## Setup

```sh
pip install "sportsdataverse[all]"
```

| You want | Use |
|---|---|
| A season of box scores | [`load_nba_team_boxscore`](../nba/reference/loaders/team.md#load_nba_team_boxscore), [`load_nba_player_boxscore`](../nba/reference/loaders/player.md#load_nba_player_boxscore) |
| A season of games, plays or shots | [`load_nba_schedule`](../nba/reference/loaders/schedule.md#load_nba_schedule), [`load_nba_pbp`](../nba/reference/loaders/other.md#load_nba_pbp), [`load_nba_shots`](../nba/reference/loaders/shot.md#load_nba_shots) |
| Final standings | [`load_nba_standings`](../nba/reference/loaders/other.md#load_nba_standings) |
| Scores, standings and injuries right now | [`espn_nba_scoreboard`](../nba/reference/site/other.md#espn_nba_scoreboard), [`espn_nba_standings`](../nba/reference/site/other.md#espn_nba_standings), [`espn_nba_injuries`](../nba/reference/site/other.md#espn_nba_injuries) |
| One team | [`espn_nba_team_roster`](../nba/reference/site/team.md#espn_nba_team_roster), [`espn_nba_team_schedule`](../nba/reference/site/team.md#espn_nba_team_schedule) |
| One player | [`espn_nba_player_gamelog`](../nba/reference/web.md#espn_nba_player_gamelog) |
| One game | [`espn_nba_pbp`](../nba/reference/additional/espn.md#espn_nba_pbp), [`espn_nba_game_rosters`](../nba/reference/additional/espn.md#espn_nba_game_rosters) |
| Referees and Last Two Minute reports | [`nba_officiating`](../nba/reference/additional/analytics-7.md#nba_referee_assignments) |

A season is named by the year it ends, so 2026 is 2025-26.


```python
import matplotlib.pyplot as plt
import polars as pl
import sdvplot
from sportsdataverse import nba
from sportsdataverse.nba import nba_officiating

SEASON = 2026
```

## A season of box scores

One row per team per game. `season_type` 2 is the regular season and 3 the playoffs. ESPN files the All-Star games under
the regular season too, with team ids above 30.


```python
team_box = nba.load_nba_team_boxscore([SEASON]).filter((pl.col("season_type") == 2) & (pl.col("team_id") <= 30))
team_box.group_by("team_abbreviation").agg(
    games=pl.len(),
    scored=pl.col("team_score").mean().round(1),
    allowed=pl.col("opponent_team_score").mean().round(1),
).with_columns(margin=(pl.col("scored") - pl.col("allowed")).round(1)).sort("margin", descending=True).head()
```




    shape: (5, 5)
    ┌───────────────────┬───────┬────────┬─────────┬────────┐
    │ team_abbreviation ┆ games ┆ scored ┆ allowed ┆ margin │
    │ ---               ┆ ---   ┆ ---    ┆ ---     ┆ ---    │
    │ str               ┆ u32   ┆ f64    ┆ f64     ┆ f64    │
    ╞═══════════════════╪═══════╪════════╪═════════╪════════╡
    │ OKC               ┆ 82    ┆ 119.0  ┆ 107.9   ┆ 11.1   │
    │ DET               ┆ 82    ┆ 117.8  ┆ 109.6   ┆ 8.2    │
    │ SA                ┆ 83    ┆ 119.7  ┆ 111.7   ┆ 8.0    │
    │ BOS               ┆ 82    ┆ 114.9  ┆ 107.2   ┆ 7.7    │
    │ NY                ┆ 83    ┆ 116.5  ┆ 110.2   ┆ 6.3    │
    └───────────────────┴───────┴────────┴─────────┴────────┘



To get a team's three-point percentage, add up the makes and attempts first. The average of 82 game percentages is a
different number.


```python
team_box.group_by("team_abbreviation").agg(
    made=pl.col("three_point_field_goals_made").sum(), attempts=pl.col("three_point_field_goals_attempted").sum()
).with_columns(three_pct=(100 * pl.col("made") / pl.col("attempts")).round(1)).sort("three_pct", descending=True).head()
```




    shape: (5, 4)
    ┌───────────────────┬──────┬──────────┬───────────┐
    │ team_abbreviation ┆ made ┆ attempts ┆ three_pct │
    │ ---               ┆ ---  ┆ ---      ┆ ---       │
    │ str               ┆ i32  ┆ i32      ┆ f64       │
    ╞═══════════════════╪══════╪══════════╪═══════════╡
    │ DEN               ┆ 1161 ┆ 2934     ┆ 39.6      │
    │ MIL               ┆ 1240 ┆ 3205     ┆ 38.7      │
    │ CHA               ┆ 1343 ┆ 3549     ┆ 37.8      │
    │ NY                ┆ 1183 ┆ 3173     ┆ 37.3      │
    │ ATL               ┆ 1201 ┆ 3237     ┆ 37.1      │
    └───────────────────┴──────┴──────────┴───────────┘



One season series, game by game:


```python
team_box.filter((pl.col("team_abbreviation") == "BOS") & (pl.col("opponent_team_abbreviation") == "NY")).select(
    "game_date", "team_home_away", "team_score", "opponent_team_score", "team_winner"
).sort("game_date")
```




    shape: (4, 5)
    ┌────────────┬────────────────┬────────────┬─────────────────────┬─────────────┐
    │ game_date  ┆ team_home_away ┆ team_score ┆ opponent_team_score ┆ team_winner │
    │ ---        ┆ ---            ┆ ---        ┆ ---                 ┆ ---         │
    │ date       ┆ str            ┆ i32        ┆ i32                 ┆ bool        │
    ╞════════════╪════════════════╪════════════╪═════════════════════╪═════════════╡
    │ 2025-10-24 ┆ away           ┆ 95         ┆ 105                 ┆ false       │
    │ 2025-12-02 ┆ home           ┆ 123        ┆ 117                 ┆ true        │
    │ 2026-02-08 ┆ home           ┆ 89         ┆ 111                 ┆ false       │
    │ 2026-04-09 ┆ away           ┆ 106        ┆ 112                 ┆ false       │
    └────────────┴────────────────┴────────────┴─────────────────────┴─────────────┘



### Players

The player file has a row for everyone on the box score, including those who did not play.


```python
player_box = nba.load_nba_player_boxscore([SEASON]).filter((pl.col("season_type") == 2) & (pl.col("minutes") > 0))
player_box.group_by("athlete_display_name").agg(
    games=pl.len(),
    points=pl.col("points").mean().round(1),
    rebounds=pl.col("rebounds").mean().round(1),
    assists=pl.col("assists").mean().round(1),
).filter(pl.col("games") >= 50).sort("points", descending=True).head()
```




    shape: (5, 5)
    ┌─────────────────────────┬───────┬────────┬──────────┬─────────┐
    │ athlete_display_name    ┆ games ┆ points ┆ rebounds ┆ assists │
    │ ---                     ┆ ---   ┆ ---    ┆ ---      ┆ ---     │
    │ str                     ┆ u32   ┆ f64    ┆ f64      ┆ f64     │
    ╞═════════════════════════╪═══════╪════════╪══════════╪═════════╡
    │ Luka Doncic             ┆ 65    ┆ 33.0   ┆ 7.6      ┆ 8.2     │
    │ Shai Gilgeous-Alexander ┆ 68    ┆ 31.1   ┆ 4.3      ┆ 6.6     │
    │ Anthony Edwards         ┆ 64    ┆ 28.0   ┆ 4.9      ┆ 3.6     │
    │ Jaylen Brown            ┆ 74    ┆ 27.7   ┆ 6.7      ┆ 4.9     │
    │ Tyrese Maxey            ┆ 73    ┆ 27.3   ┆ 4.0      ┆ 6.4     │
    └─────────────────────────┴───────┴────────┴──────────┴─────────┘



Double-doubles, counting games with ten or more in at least two of points, rebounds and assists:


```python
player_box.filter(pl.sum_horizontal(pl.col("points", "rebounds", "assists") >= 10) >= 2).group_by(
    "athlete_display_name"
).agg(double_doubles=pl.len()).sort("double_doubles", descending=True).head()
```




    shape: (5, 2)
    ┌──────────────────────┬────────────────┐
    │ athlete_display_name ┆ double_doubles │
    │ ---                  ┆ ---            │
    │ str                  ┆ u32            │
    ╞══════════════════════╪════════════════╡
    │ Karl-Anthony Towns   ┆ 57             │
    │ Nikola Jokic         ┆ 55             │
    │ Jalen Johnson        ┆ 49             │
    │ Victor Wembanyama    ┆ 42             │
    │ Jalen Duren          ┆ 41             │
    └──────────────────────┴────────────────┘



### Games and standings

The highest-scoring games of the season:


```python
schedule = nba.load_nba_schedule([SEASON]).filter(pl.col("status_type_completed") == True)
schedule.with_columns(total=pl.col("home_score") + pl.col("away_score")).select(
    "game_date", "home_abbreviation", "home_score", "away_abbreviation", "away_score", "total"
).sort("total", descending=True).head()
```




    shape: (5, 6)
    ┌────────────┬───────────────────┬────────────┬───────────────────┬────────────┬───────┐
    │ game_date  ┆ home_abbreviation ┆ home_score ┆ away_abbreviation ┆ away_score ┆ total │
    │ ---        ┆ ---               ┆ ---        ┆ ---               ┆ ---        ┆ ---   │
    │ date       ┆ str               ┆ i32        ┆ str               ┆ i32        ┆ i32   │
    ╞════════════╪═══════════════════╪════════════╪═══════════════════╪════════════╪═══════╡
    │ 2025-12-21 ┆ ATL               ┆ 150        ┆ CHI               ┆ 152        ┆ 302   │
    │ 2025-11-16 ┆ UTAH              ┆ 150        ┆ CHI               ┆ 147        ┆ 297   │
    │ 2026-03-25 ┆ PHI               ┆ 157        ┆ CHI               ┆ 137        ┆ 294   │
    │ 2026-04-07 ┆ NO                ┆ 156        ┆ UTAH              ┆ 137        ┆ 293   │
    │ 2025-12-02 ┆ NO                ┆ 142        ┆ MIN               ┆ 149        ┆ 291   │
    └────────────┴───────────────────┴────────────┴───────────────────┴────────────┴───────┘



The standings file has one row for each team and statistic. `pivot` turns it into the table you expect.


```python
nba.load_nba_standings([SEASON]).filter(pl.col("stat_name").is_in(["wins", "losses", "playoffSeed"])).pivot(
    on="stat_name", index=["group_name", "team_abbreviation"], values="value"
).sort("wins", descending=True).head()
```




    shape: (5, 5)
    ┌────────────────────┬───────────────────┬────────┬─────────────┬──────┐
    │ group_name         ┆ team_abbreviation ┆ losses ┆ playoffSeed ┆ wins │
    │ ---                ┆ ---               ┆ ---    ┆ ---         ┆ ---  │
    │ str                ┆ str               ┆ f64    ┆ f64         ┆ f64  │
    ╞════════════════════╪═══════════════════╪════════╪═════════════╪══════╡
    │ Western Conference ┆ OKC               ┆ 18.0   ┆ 1.0         ┆ 64.0 │
    │ Western Conference ┆ SA                ┆ 20.0   ┆ 2.0         ┆ 62.0 │
    │ Eastern Conference ┆ DET               ┆ 22.0   ┆ 1.0         ┆ 60.0 │
    │ Eastern Conference ┆ BOS               ┆ 26.0   ┆ 2.0         ┆ 56.0 │
    │ Western Conference ┆ DEN               ┆ 28.0   ┆ 3.0         ┆ 54.0 │
    └────────────────────┴───────────────────┴────────┴─────────────┴──────┘



## Shots

[`load_nba_shots`](../nba/reference/loaders/shot.md#load_nba_shots) has every shot and free throw. The join keeps the regular
season. Which teams get the most of their points from three?


```python
shots = nba.load_nba_shots([SEASON]).filter(pl.col("scoring_play") == True)
shots = shots.join(team_box.select("game_id").unique(), on="game_id", how="semi")
shots.group_by("team_abbrev").agg(
    points=pl.col("score_value").sum(), from_three=pl.col("score_value").filter(pl.col("score_value") == 3).sum()
).with_columns(share=(100 * pl.col("from_three") / pl.col("points")).round(1)).sort("share", descending=True).head()
```




    shape: (5, 4)
    ┌─────────────┬────────┬────────────┬───────┐
    │ team_abbrev ┆ points ┆ from_three ┆ share │
    │ ---         ┆ ---    ┆ ---        ┆ ---   │
    │ str         ┆ i32    ┆ i32        ┆ f64   │
    ╞═════════════╪════════╪════════════╪═══════╡
    │ CHA         ┆ 9513   ┆ 4029       ┆ 42.4  │
    │ GS          ┆ 9398   ┆ 3858       ┆ 41.1  │
    │ MIL         ┆ 9072   ┆ 3720       ┆ 41.0  │
    │ BOS         ┆ 9418   ┆ 3804       ┆ 40.4  │
    │ PHX         ┆ 9232   ┆ 3630       ┆ 39.3  │
    └─────────────┴────────┴────────────┴───────┘



For a shot chart, use the stats.nba.com shots in
[`load_nba_stats_shots`](../nba/reference/loaders/stats-2.md#load_nba_stats_shots). That file is named by the year a season
**starts**, so 2025 is 2025-26. [sdvplot](https://sdvplot.sportsdataverse.org/) draws the court and puts the shots on it.
Here is the player who took the most shots:


```python
stats_shots = nba.load_nba_stats_shots([2025])
player, team = stats_shots.group_by("player_name", "team_tricode").len().sort("len").row(-1)[:2]
points = sdvplot.court_coords(stats_shots.filter(pl.col("player_name") == player))
made = points.filter(pl.col("shot_result") == "Made")
missed = points.filter(pl.col("shot_result") == "Missed")

ax = sdvplot.surface("nba", display_range="defense")
ax.scatter(missed["court_x"], missed["court_y"], s=5, color="lightgrey", alpha=0.6, zorder=10, label="missed")
ax.scatter(made["court_x"], made["court_y"], s=7, color=sdvplot.team_colors("nba", team), zorder=10, label="made")
ax.set_title(f"{player}, 2025-26: {made.height:,} of {points.height:,} shots made")
ax.legend(loc="upper right")
plt.show()
```



![png](04_nba_intro_files/04_nba_intro_20_0.png)



## Live from ESPN

These functions ask ESPN when you call them. `dates` takes a day as `YYYYMMDD`; leave it out for today. This is the first
game of the 2024 Finals:


```python
nba.espn_nba_scoreboard(dates="20240606").select(
    "game_id", "short_name", "home_score", "away_score", "status_type_detail"
)
```




    shape: (1, 5)
    ┌───────────┬────────────┬────────────┬────────────┬────────────────────┐
    │ game_id   ┆ short_name ┆ home_score ┆ away_score ┆ status_type_detail │
    │ ---       ┆ ---        ┆ ---        ┆ ---        ┆ ---                │
    │ i64       ┆ str        ┆ str        ┆ str        ┆ str                │
    ╞═══════════╪════════════╪════════════╪════════════╪════════════════════╡
    │ 401656359 ┆ DAL @ BOS  ┆ 107        ┆ 89         ┆ Final              │
    └───────────┴────────────┴────────────┴────────────┴────────────────────┘




```python
nba.espn_nba_standings(season=SEASON).select(
    "group_name", "team_display_name", "wins", "losses", "games_behind", "point_differential"
).sort("wins", descending=True).head()
```




    shape: (5, 6)
    ┌────────────────────┬───────────────────────┬──────┬────────┬──────────────┬────────────────────┐
    │ group_name         ┆ team_display_name     ┆ wins ┆ losses ┆ games_behind ┆ point_differential │
    │ ---                ┆ ---                   ┆ ---  ┆ ---    ┆ ---          ┆ ---                │
    │ str                ┆ str                   ┆ f64  ┆ f64    ┆ f64          ┆ f64                │
    ╞════════════════════╪═══════════════════════╪══════╪════════╪══════════════╪════════════════════╡
    │ Western Conference ┆ Oklahoma City Thunder ┆ 64.0 ┆ 18.0   ┆ 0.0          ┆ 914.0              │
    │ Western Conference ┆ San Antonio Spurs     ┆ 62.0 ┆ 20.0   ┆ 2.0          ┆ 681.0              │
    │ Eastern Conference ┆ Detroit Pistons       ┆ 60.0 ┆ 22.0   ┆ 0.0          ┆ 669.0              │
    │ Eastern Conference ┆ Boston Celtics        ┆ 56.0 ┆ 26.0   ┆ 4.0          ┆ 631.0              │
    │ Western Conference ┆ Denver Nuggets        ┆ 54.0 ┆ 28.0   ┆ 10.0         ┆ 423.0              │
    └────────────────────┴───────────────────────┴──────┴────────┴──────────────┴────────────────────┘



Team functions take a `team_id` from [`espn_nba_teams`](../nba/reference/additional/highlights.md#espn_nba_teams). Boston is 2.


```python
nba.espn_nba_teams().select("team_id", "team_location", "team_name", "team_abbreviation").head()
```




    shape: (5, 4)
    ┌─────────┬───────────────┬───────────┬───────────────────┐
    │ team_id ┆ team_location ┆ team_name ┆ team_abbreviation │
    │ ---     ┆ ---           ┆ ---       ┆ ---               │
    │ i64     ┆ str           ┆ str       ┆ str               │
    ╞═════════╪═══════════════╪═══════════╪═══════════════════╡
    │ 1       ┆ Atlanta       ┆ Hawks     ┆ ATL               │
    │ 2       ┆ Boston        ┆ Celtics   ┆ BOS               │
    │ 17      ┆ Brooklyn      ┆ Nets      ┆ BKN               │
    │ 30      ┆ Charlotte     ┆ Hornets   ┆ CHA               │
    │ 4       ┆ Chicago       ┆ Bulls     ┆ CHI               │
    └─────────┴───────────────┴───────────┴───────────────────┘




```python
nba.espn_nba_team_roster(team_id=2).select(
    "full_name", "jersey", "position_abbreviation", "height", "weight", "age"
).head()
```




    shape: (5, 6)
    ┌─────────────────┬────────┬───────────────────────┬────────┬────────┬─────┐
    │ full_name       ┆ jersey ┆ position_abbreviation ┆ height ┆ weight ┆ age │
    │ ---             ┆ ---    ┆ ---                   ┆ ---    ┆ ---    ┆ --- │
    │ str             ┆ str    ┆ str                   ┆ f64    ┆ f64    ┆ i64 │
    ╞═════════════════╪════════╪═══════════════════════╪════════╪════════╪═════╡
    │ Devin Carter    ┆ 99     ┆ G                     ┆ 74.0   ┆ 188.0  ┆ 24  │
    │ Chris Cenac Jr. ┆ 12     ┆ F                     ┆ 83.0   ┆ 240.0  ┆ 19  │
    │ Mike Conley     ┆ 45     ┆ G                     ┆ 73.0   ┆ 175.0  ┆ 39  │
    │ Luka Garza      ┆ 52     ┆ C                     ┆ 82.0   ┆ 243.0  ┆ 28  │
    │ Paul George     ┆ 13     ┆ F                     ┆ 80.0   ┆ 221.0  ┆ 36  │
    └─────────────────┴────────┴───────────────────────┴────────┴────────┴─────┘




```python
nba.espn_nba_team_schedule(team_id=2, season=SEASON).select("id", "date", "short_name").head()
```




    shape: (5, 3)
    ┌───────────┬───────────────────┬────────────┐
    │ id        ┆ date              ┆ short_name │
    │ ---       ┆ ---               ┆ ---        │
    │ i64       ┆ str               ┆ str        │
    ╞═══════════╪═══════════════════╪════════════╡
    │ 401809936 ┆ 2025-10-22T23:30Z ┆ PHI @ BOS  │
    │ 401809945 ┆ 2025-10-24T23:30Z ┆ BOS @ NY   │
    │ 401809961 ┆ 2025-10-26T19:30Z ┆ BOS @ DET  │
    │ 401809972 ┆ 2025-10-28T00:00Z ┆ BOS @ NO   │
    │ 401809983 ┆ 2025-10-29T23:00Z ┆ CLE @ BOS  │
    └───────────┴───────────────────┴────────────┘



A player's games, newest first. LeBron James is 1966.


```python
nba.espn_nba_player_gamelog(athlete_id=1966, season=SEASON).select(
    "event_date", "opponent_abbreviation", "game_result", "score", "minutes", "points", "total_rebounds", "assists"
).head()
```




    shape: (5, 8)
    ┌───────────────┬──────────────┬─────────────┬─────────┬─────────┬────────┬──────────────┬─────────┐
    │ event_date    ┆ opponent_abb ┆ game_result ┆ score   ┆ minutes ┆ points ┆ total_reboun ┆ assists │
    │ ---           ┆ reviation    ┆ ---         ┆ ---     ┆ ---     ┆ ---    ┆ ds           ┆ ---     │
    │ str           ┆ ---          ┆ str         ┆ str     ┆ str     ┆ str    ┆ ---          ┆ str     │
    │               ┆ str          ┆             ┆         ┆         ┆        ┆ str          ┆         │
    ╞═══════════════╪══════════════╪═════════════╪═════════╪═════════╪════════╪══════════════╪═════════╡
    │ 2026-05-12T02 ┆ OKC          ┆ L           ┆ 115-110 ┆ 40      ┆ 24     ┆ 12           ┆ 3       │
    │ :30:00.000+00 ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ :00           ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ 2026-05-10T00 ┆ OKC          ┆ L           ┆ 131-108 ┆ 37      ┆ 19     ┆ 6            ┆ 8       │
    │ :30:00.000+00 ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ :00           ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ 2026-05-08T01 ┆ OKC          ┆ L           ┆ 125-107 ┆ 38      ┆ 23     ┆ 2            ┆ 6       │
    │ :30:00.000+00 ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ :00           ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ 2026-05-06T00 ┆ OKC          ┆ L           ┆ 108-90  ┆ 36      ┆ 27     ┆ 4            ┆ 6       │
    │ :30:00.000+00 ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ :00           ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ 2026-05-02T01 ┆ HOU          ┆ W           ┆ 98-78   ┆ 37      ┆ 28     ┆ 7            ┆ 8       │
    │ :30:00.000+00 ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    │ :00           ┆              ┆             ┆         ┆         ┆        ┆              ┆         │
    └───────────────┴──────────────┴─────────────┴─────────┴─────────┴────────┴──────────────┴─────────┘



### Who is hurt

[`espn_injuries_snapshot`](../reference/python-helpers/espn.md#espn_injuries_snapshot) turns ESPN's injury report into one
row per player and stamps it with today's date. ESPN only shows the current report, so save a copy each day if you want a
history.


```python
from sportsdataverse.espn_snapshots import espn_injuries_snapshot

espn_injuries_snapshot("nba").select("as_of_date", "team_display_name", "athlete_display_name", "status").head()
```




    shape: (5, 4)
    ┌────────────┬───────────────────┬──────────────────────┬────────────┐
    │ as_of_date ┆ team_display_name ┆ athlete_display_name ┆ status     │
    │ ---        ┆ ---               ┆ ---                  ┆ ---        │
    │ date       ┆ str               ┆ str                  ┆ str        │
    ╞════════════╪═══════════════════╪══════════════════════╪════════════╡
    │ 2026-12-28 ┆ Atlanta Hawks     ┆ Jalen Johnson        ┆ Out        │
    │ 2026-12-28 ┆ Atlanta Hawks     ┆ Corey Kispert        ┆ Day-To-Day │
    │ 2026-12-28 ┆ Atlanta Hawks     ┆ CJ McCollum          ┆ Out        │
    │ 2026-12-28 ┆ Atlanta Hawks     ┆ Mouhamed Gueye       ┆ Out        │
    │ 2026-12-28 ┆ Atlanta Hawks     ┆ Aaron Wiggins        ┆ Out        │
    └────────────┴───────────────────┴──────────────────────┴────────────┘



### One game

[`espn_nba_pbp`](../nba/reference/additional/espn.md#espn_nba_pbp) returns the whole game page. With `return_parsed=False` you
get the dictionary, and `plays` holds the play-by-play. Here are the first threes of that Finals game:


```python
game = nba.espn_nba_pbp(game_id=401585660, return_parsed=False)
plays = pl.DataFrame(game["plays"], infer_schema_length=None)
plays.filter((pl.col("scoringPlay") == True) & (pl.col("scoreValue") == 3)).select(
    "period.number", "clock.displayValue", "text", "awayScore", "homeScore"
).head()
```




    shape: (5, 5)
    ┌───────────────┬────────────────────┬─────────────────────────────────┬───────────┬───────────┐
    │ period.number ┆ clock.displayValue ┆ text                            ┆ awayScore ┆ homeScore │
    │ ---           ┆ ---                ┆ ---                             ┆ ---       ┆ ---       │
    │ i64           ┆ str                ┆ str                             ┆ i64       ┆ i64       │
    ╞═══════════════╪════════════════════╪═════════════════════════════════╪═══════════╪═══════════╡
    │ 1             ┆ 11:42              ┆ Aaron Nesmith makes 26-foot th… ┆ 3         ┆ 0         │
    │ 1             ┆ 10:14              ┆ Andrew Nembhard makes 23-foot … ┆ 6         ┆ 2         │
    │ 1             ┆ 9:58               ┆ LeBron James makes 26-foot thr… ┆ 6         ┆ 5         │
    │ 1             ┆ 5:44               ┆ Myles Turner makes 25-foot thr… ┆ 19        ┆ 15        │
    │ 1             ┆ 1:41               ┆ Doug McDermott makes 28-foot t… ┆ 31        ┆ 23        │
    └───────────────┴────────────────────┴─────────────────────────────────┴───────────┴───────────┘




```python
nba.espn_nba_game_rosters(game_id=401585660).select(
    "team_id", "athlete_display_name", "starter", "jersey", "did_not_play"
).head()
```




    shape: (5, 5)
    ┌─────────┬──────────────────────┬─────────┬────────┬──────────────┐
    │ team_id ┆ athlete_display_name ┆ starter ┆ jersey ┆ did_not_play │
    │ ---     ┆ ---                  ┆ ---     ┆ ---    ┆ ---          │
    │ i64     ┆ str                  ┆ bool    ┆ str    ┆ bool         │
    ╞═════════╪══════════════════════╪═════════╪════════╪══════════════╡
    │ 13      ┆ LeBron James         ┆ true    ┆ 23     ┆ false        │
    │ 13      ┆ Anthony Davis        ┆ true    ┆ 23     ┆ false        │
    │ 13      ┆ Rui Hachimura        ┆ true    ┆ 8      ┆ false        │
    │ 13      ┆ Spencer Dinwiddie    ┆ true    ┆ 26     ┆ false        │
    │ 13      ┆ Austin Reaves        ┆ true    ┆ 15     ┆ false        │
    └─────────┴──────────────────────┴─────────┴────────┴──────────────┘



## Referees

[`nba_referee_assignments`](../nba/reference/additional/analytics-7.md#nba_referee_assignments) reads a day's crews from
official.nba.com, and [`nba_l2m_games`](../nba/reference/additional/analytics-4.md#nba_l2m_games) lists the games with a Last Two
Minute report, which the league publishes when a game is close at the end. Pass a `game_id` from that list to
[`nba_l2m`](../nba/reference/additional/analytics-3.md#nba_l2m) for the calls themselves.


```python
crews = nba_officiating.nba_referee_assignments("2026-01-15")
crews["officials"].select("game_code", "crew_position", "official_name", "jersey_num").head()
```




    shape: (5, 4)
    ┌─────────────────┬───────────────┬───────────────────┬────────────┐
    │ game_code       ┆ crew_position ┆ official_name     ┆ jersey_num │
    │ ---             ┆ ---           ┆ ---               ┆ ---        │
    │ str             ┆ i32           ┆ str               ┆ str        │
    ╞═════════════════╪═══════════════╪═══════════════════╪════════════╡
    │ 20260115/MEMORL ┆ 1             ┆ Courtney Kirkland ┆ 61         │
    │ 20260115/MEMORL ┆ 2             ┆ Marat Kogut       ┆ 32         │
    │ 20260115/MEMORL ┆ 3             ┆ Scott Twardoski   ┆ 52         │
    │ 20260115/PHXDET ┆ 1             ┆ JB DeRosa         ┆ 14         │
    │ 20260115/PHXDET ┆ 2             ┆ Brent Barnaky     ┆ 36         │
    └─────────────────┴───────────────┴───────────────────┴────────────┘




```python
nba_officiating.nba_l2m_games(SEASON).select("game_id", "season_type", "label").head()
```




    shape: (5, 3)
    ┌────────────┬─────────────┬───────────────────────┐
    │ game_id    ┆ season_type ┆ label                 │
    │ ---        ┆ ---         ┆ ---                   │
    │ str        ┆ str         ┆ str                   │
    ╞════════════╪═════════════╪═══════════════════════╡
    │ 0042500405 ┆ playoffs    ┆ Knicks 94, Spurs 90   │
    │ 0042500404 ┆ playoffs    ┆ Knicks 107, Spurs 106 │
    │ 0042500403 ┆ playoffs    ┆ Spurs 115, Knicks 111 │
    │ 0042500402 ┆ playoffs    ┆ Knicks 105, Spurs 104 │
    │ 0042500401 ┆ playoffs    ┆ Knicks 105, Spurs 95  │
    └────────────┴─────────────┴───────────────────────┘



## The stats.nba.com API

[`nba_stats`](../nba/reference/nba_stats.md) wraps the league's own API. One `league_id` argument picks
the league: `"00"` is the NBA, `"20"` the G League and `"15"` Summer League. An endpoint with several tables returns a
dictionary of frames.

```python
from sportsdataverse.nba import nba_stats

nba_stats.nba_stats_leaguedashplayerstats(league_id="00")
nba_stats.nba_stats_leaguedashplayerstats(league_id="20")

career = nba_stats.nba_stats_playercareerstats(player_id="2544")
career.keys()
```

Run these from your own computer. stats.nba.com does not answer most cloud servers, including the one that builds this
page, so there is no output here. The `[all]` install above includes `curl_cffi`, which these calls need.

## Recipe: what does a back-to-back cost?

**The brief:** a coach says the schedule cost the team this year. How many points is a back-to-back worth, and which teams
really got the worst of it in 2025-26?

### 1. Get the data

Twelve seasons of team box scores. A team is `tired` if it also played the night before.


```python
SEASONS = list(range(2015, 2027))

games = (
    nba.load_nba_team_boxscore(SEASONS)
    .filter((pl.col("season_type") == 2) & (pl.col("team_id") <= 30))
    .sort("game_date")
    .select(
        "season",
        "game_id",
        "team_id",
        "opponent_team_id",
        "team_home_away",
        team="team_abbreviation",
        margin=pl.col("team_score").cast(pl.Int64) - pl.col("opponent_team_score"),
        tired=(pl.col("game_date").diff().over("season", "team_id") == pl.duration(days=1)).fill_null(False),
    )
)
opponent = games.select("game_id", opponent_team_id="team_id", opponent_tired="tired")
games = games.join(opponent, on=["game_id", "opponent_team_id"])
games.filter(pl.col("season") == SEASON).head()
```




    shape: (5, 9)
    ┌────────┬───────────┬─────────┬──────────────────┬───┬──────┬────────┬───────┬────────────────┐
    │ season ┆ game_id   ┆ team_id ┆ opponent_team_id ┆ … ┆ team ┆ margin ┆ tired ┆ opponent_tired │
    │ ---    ┆ ---       ┆ ---     ┆ ---              ┆   ┆ ---  ┆ ---    ┆ ---   ┆ ---            │
    │ i32    ┆ i32       ┆ i32     ┆ i32              ┆   ┆ str  ┆ i64    ┆ bool  ┆ bool           │
    ╞════════╪═══════════╪═════════╪══════════════════╪═══╪══════╪════════╪═══════╪════════════════╡
    │ 2026   ┆ 401809243 ┆ 25      ┆ 10               ┆ … ┆ OKC  ┆ 1      ┆ false ┆ false          │
    │ 2026   ┆ 401809243 ┆ 10      ┆ 25               ┆ … ┆ HOU  ┆ -1     ┆ false ┆ false          │
    │ 2026   ┆ 401809244 ┆ 13      ┆ 9                ┆ … ┆ LAL  ┆ -10    ┆ false ┆ false          │
    │ 2026   ┆ 401809244 ┆ 9       ┆ 13               ┆ … ┆ GS   ┆ 10     ┆ false ┆ false          │
    │ 2026   ┆ 401809234 ┆ 18      ┆ 5                ┆ … ┆ NY   ┆ 8      ┆ false ┆ false          │
    └────────┴───────────┴─────────┴──────────────────┴───┴──────┴────────┴───────┴────────────────┘



### 2. The list you were handed

This is the number people quote: how teams do on the second night compared with every other night.


```python
games.group_by("tired").agg(
    games=pl.len(),
    win_pct=(100 * (pl.col("margin") > 0).mean()).round(1),
    margin=pl.col("margin").mean().round(2),
    away_pct=(100 * (pl.col("team_home_away") == "away").mean()).round(1),
).sort("tired")
```




    shape: (2, 5)
    ┌───────┬───────┬─────────┬────────┬──────────┐
    │ tired ┆ games ┆ win_pct ┆ margin ┆ away_pct │
    │ ---   ┆ ---   ┆ ---     ┆ ---    ┆ ---      │
    │ bool  ┆ u32   ┆ f64     ┆ f64    ┆ f64      │
    ╞═══════╪═══════╪═════════╪════════╪══════════╡
    │ false ┆ 23533 ┆ 51.2    ┆ 0.43   ┆ 47.7     │
    │ true  ┆ 5347  ┆ 44.8    ┆ -1.91  ┆ 60.3     │
    └───────┴───────┴─────────┴────────┴──────────┘



Tired teams do worse, but look at the last column. Second nights are on the road 60% of the time, and road teams lose more
often anyway. Some of that gap is just home court. The opponent can be tired as well, and good and bad teams do not get the
same schedule.

### 3. Compare like with like

Keep one row per game, from the home team's side. Take out how good the two teams were that season, using their average
margins, then group the games by who was tired.


```python
strength = games.group_by("season", "team_id").agg(strength=pl.col("margin").mean())
home = (
    games.filter(pl.col("team_home_away") == "home")
    .join(strength, on=["season", "team_id"])
    .join(
        strength.rename({"team_id": "opponent_team_id", "strength": "opponent_strength"}),
        on=["season", "opponent_team_id"],
    )
    .with_columns(home_edge=pl.col("margin") - pl.col("strength") + pl.col("opponent_strength"))
)


def by_rest(frame):
    return (
        frame.group_by("tired", "opponent_tired")
        .agg(
            games=pl.len(),
            home_edge=pl.col("home_edge").mean().round(2),
            give_or_take=(2 * pl.col("home_edge").std() / pl.len().sqrt()).round(2),
        )
        .sort("tired", "opponent_tired")
    )


edges = by_rest(home)
edges
```




    shape: (4, 5)
    ┌───────┬────────────────┬───────┬───────────┬──────────────┐
    │ tired ┆ opponent_tired ┆ games ┆ home_edge ┆ give_or_take │
    │ ---   ┆ ---            ┆ ---   ┆ ---       ┆ ---          │
    │ bool  ┆ bool           ┆ u32   ┆ f64       ┆ f64          │
    ╞═══════╪════════════════╪═══════╪═══════════╪══════════════╡
    │ false ┆ false          ┆ 9833  ┆ 2.05      ┆ 0.26         │
    │ false ┆ true           ┆ 2486  ┆ 3.93      ┆ 0.51         │
    │ true  ┆ false          ┆ 1381  ┆ -0.33     ┆ 0.71         │
    │ true  ┆ true           ┆ 740   ┆ 2.65      ┆ 0.96         │
    └───────┴────────────────┴───────┴───────────┴──────────────┘



With both teams rested, playing at home is worth about 2 points. When only the visitor is tired it is worth nearly 4. When
only the home team is tired it is worth nothing at all. So a back-to-back costs about 2 points either way, and it cancels
out when both teams are on one.

Does it hold up? Split the seasons in half:


```python
early = by_rest(home.filter(pl.col("season") <= 2020)).select("tired", "opponent_tired", seasons_2015_2020="home_edge")
late = by_rest(home.filter(pl.col("season") > 2020)).select("tired", "opponent_tired", seasons_2021_2026="home_edge")
early.join(late, on=["tired", "opponent_tired"])
```




    shape: (4, 4)
    ┌───────┬────────────────┬───────────────────┬───────────────────┐
    │ tired ┆ opponent_tired ┆ seasons_2015_2020 ┆ seasons_2021_2026 │
    │ ---   ┆ ---            ┆ ---               ┆ ---               │
    │ bool  ┆ bool           ┆ f64               ┆ f64               │
    ╞═══════╪════════════════╪═══════════════════╪═══════════════════╡
    │ false ┆ false          ┆ 2.34              ┆ 1.76              │
    │ false ┆ true           ┆ 4.01              ┆ 3.82              │
    │ true  ┆ false          ┆ 0.66              ┆ -0.99             │
    │ true  ┆ true           ┆ 2.55              ┆ 2.74              │
    └───────┴────────────────┴───────────────────┴───────────────────┘



The order is the same in both halves. If anything, the cost has grown.

### 4. Who got the worst schedule?

Every team plays back-to-backs. What matters is how often you were tired against a rested team, minus how often it was the
other way round. Give each of those games its cost in points and add them up.


```python
edge = {(row["tired"], row["opponent_tired"]): row["home_edge"] for row in edges.to_dicts()}
home_cost = edge[(False, False)] - edge[(True, False)]
away_cost = edge[(False, True)] - edge[(False, False)]
print(f"a tired home team loses {home_cost:.1f} points, a tired road team {away_cost:.1f}")

at_home = pl.col("team_home_away") == "home"
own = pl.when(at_home).then(home_cost).otherwise(away_cost)
theirs = pl.when(at_home).then(away_cost).otherwise(home_cost)
bill = (
    games.filter(pl.col("season") == SEASON)
    .with_columns(
        tired_alone=pl.col("tired") & ~pl.col("opponent_tired"),
        rested_alone=~pl.col("tired") & pl.col("opponent_tired"),
    )
    .group_by("team")
    .agg(
        back_to_backs=pl.col("tired").sum(),
        tired_alone=pl.col("tired_alone").sum(),
        rested_alone=pl.col("rested_alone").sum(),
        points=((pl.col("rested_alone") * theirs) - (pl.col("tired_alone") * own)).sum().round(1),
    )
    .sort("points")
)
pl.concat([bill.head(3), bill.tail(3)])
```

    a tired home team loses 2.4 points, a tired road team 1.9





    shape: (6, 5)
    ┌──────┬───────────────┬─────────────┬──────────────┬────────┐
    │ team ┆ back_to_backs ┆ tired_alone ┆ rested_alone ┆ points │
    │ ---  ┆ ---           ┆ ---         ┆ ---          ┆ ---    │
    │ str  ┆ u32           ┆ u32         ┆ u32          ┆ f64    │
    ╞══════╪═══════════════╪═════════════╪══════════════╪════════╡
    │ DEN  ┆ 17            ┆ 13          ┆ 8            ┆ -10.4  │
    │ MIA  ┆ 17            ┆ 12          ┆ 8            ┆ -8.5   │
    │ CHA  ┆ 16            ┆ 10          ┆ 7            ┆ -7.1   │
    │ SAC  ┆ 14            ┆ 11          ┆ 14           ┆ 7.1    │
    │ UTAH ┆ 15            ┆ 11          ┆ 14           ┆ 7.6    │
    │ CLE  ┆ 14            ┆ 6           ┆ 10           ┆ 8.0    │
    └──────┴───────────────┴─────────────┴──────────────┴────────┘



### 5. The chart


```python
colors = ["#b2182b" if points < 0 else "#2166ac" for points in bill["points"]]
fig, ax = plt.subplots(figsize=(8, 7))
ax.barh(bill["team"], bill["points"], color=colors)
ax.invert_yaxis()
ax.axvline(0, color="black", linewidth=0.8)
ax.bar_label(ax.containers[0], fmt="%+.0f", padding=3, fontsize=8)
ax.margins(x=0.1)
ax.set_xlabel("Points gained or lost over the season from being the only tired team")
ax.set_title("Even the worst schedule of 2025-26 cost about 10 points all season", loc="left")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](04_nba_intro_files/04_nba_intro_50_0.png)



**The answer:** a back-to-back costs about two points, once you allow for home court and the opponent. Denver had the worst
of it in 2025-26: 13 games as the only tired team and 8 against one, which adds up to about 10 points over the season.
A point here or there can flip a close game, but 10 points spread over 82 games is not why a season went wrong.

Two caveats. This only counts yesterday's game, not travel or three games in four nights. And the team averages include the
tired games, which hides a little of the cost. To run it on another league, change the loader:
[`load_wnba_team_boxscore`](../wnba/reference/loaders/team.md#load_wnba_team_boxscore) has the same columns.

## Where to next

- The [WNBA tour](08_wnba_intro.md) and the [men's college tour](06_mbb_intro.md) use the same function names.
- [Injury reports and Summer League](32_injuries_weather_intro.md), and [player ratings](31_ratings_and_fantasy_intro.md).
- Every NBA function: [release files](../nba/reference/loaders.md), [ESPN](../nba/reference/site.md),
  [stats.nba.com](../nba/reference/nba_stats.md).
- In R, use [hoopR](https://hoopR.sportsdataverse.org).
