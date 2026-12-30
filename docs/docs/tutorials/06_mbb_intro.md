---
title: MBB tutorial
description: "Every Division I game since 2001-02 from the SportsDataverse releases, opponent-adjusted team ratings, and scores, polls and play-by-play from ESPN. No key needed."
sidebar_label: MBB
sidebar_position: 4
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/06_mbb_intro.ipynb
---

# 🏀 Men's college basketball

> This page is the executed notebook [`06_mbb_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/06_mbb_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/06_mbb_intro.ipynb) to run it yourself.

Every Division I game since 2001-02 from the SportsDataverse releases, opponent-adjusted team ratings, and scores, polls and
play-by-play from ESPN. No key needed.

If you know the R package [hoopR](https://hoopR.sportsdataverse.org), the names will look familiar. The page ends with a
[recipe](#recipe-which-upsets-belong-in-your-bracket): your bracket is due on Thursday morning, so which of the lower seeds
are worth picking?

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| A season of box scores | [`load_mbb_team_boxscore`](../mbb/reference/loaders/team.md#load_mbb_team_boxscore), [`load_mbb_player_boxscore`](../mbb/reference/loaders/player.md#load_mbb_player_boxscore) |
| A season of games or plays | [`load_mbb_schedule`](../mbb/reference/loaders/schedule.md#load_mbb_schedule), [`load_mbb_pbp`](../mbb/reference/loaders/other.md#load_mbb_pbp) |
| Opponent-adjusted team ratings | [`load_mbb_ratings`](../mbb/reference/loaders/other.md#load_mbb_ratings) |
| Scores, polls and standings right now | [`espn_mbb_scoreboard`](../mbb/reference/site/other.md#espn_mbb_scoreboard), [`espn_mbb_rankings`](../mbb/reference/site/other.md#espn_mbb_rankings), [`espn_mbb_standings`](../mbb/reference/site/other.md#espn_mbb_standings) |
| One team | [`espn_mbb_team_roster`](../mbb/reference/site/team.md#espn_mbb_team_roster), [`espn_mbb_team_schedule`](../mbb/reference/site/team.md#espn_mbb_team_schedule) |
| One game | [`espn_mbb_summary`](../mbb/reference/site/other.md#espn_mbb_summary), [`espn_mbb_pbp`](../mbb/reference/additional/highlights.md#espn_mbb_pbp), [`espn_mbb_game_rosters`](../mbb/reference/additional/highlights.md#espn_mbb_game_rosters) |
| Ratings from other sites | [`torvik_ratings`](../mbb/reference/torvik.md#torvik_ratings), [`kenpom_ratings`](../mbb/reference/kenpom/other.md#kenpom_ratings) |

A season is named by the year it ends, so 2026 is 2025-26.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import mbb

SEASON = 2026
```

## Which teams were best?

[`load_mbb_ratings`](../mbb/reference/loaders/other.md#load_mbb_ratings) has points scored and allowed per 100 possessions,
adjusted for the opponents. `adj_em` is the difference between the two. It identifies teams by id only, so take the names
from the team box scores.


```python
team_box = mbb.load_mbb_team_boxscore([SEASON])
names = team_box.select(pl.col("team_id").cast(pl.Int64), team="team_short_display_name").unique()

ratings = mbb.load_mbb_ratings([SEASON]).with_columns(pl.col("team_id").cast(pl.Int64)).join(names, on="team_id")
ratings.sort("rank", nulls_last=True).select("rank", "team", "games", pl.col("adj_o", "adj_d", "adj_em", "adj_tempo").round(1)).head()
```




    shape: (5, 7)
    ┌──────┬──────────┬───────┬───────┬───────┬────────┬───────────┐
    │ rank ┆ team     ┆ games ┆ adj_o ┆ adj_d ┆ adj_em ┆ adj_tempo │
    │ ---  ┆ ---      ┆ ---   ┆ ---   ┆ ---   ┆ ---    ┆ ---       │
    │ i64  ┆ str      ┆ i64   ┆ f64   ┆ f64   ┆ f64    ┆ f64       │
    ╞══════╪══════════╪═══════╪═══════╪═══════╪════════╪═══════════╡
    │ 1    ┆ Michigan ┆ 40    ┆ 132.9 ┆ 85.5  ┆ 47.4   ┆ 71.6      │
    │ 2    ┆ Duke     ┆ 38    ┆ 131.9 ┆ 86.5  ┆ 45.4   ┆ 66.3      │
    │ 3    ┆ Arizona  ┆ 39    ┆ 130.2 ┆ 86.8  ┆ 43.4   ┆ 70.5      │
    │ 4    ┆ Illinois ┆ 37    ┆ 134.5 ┆ 93.7  ┆ 40.8   ┆ 66.1      │
    │ 5    ┆ Florida  ┆ 35    ┆ 129.5 ┆ 89.2  ┆ 40.4   ┆ 70.7      │
    └──────┴──────────┴───────┴───────┴───────┴────────┴───────────┘



The box scores have the raw numbers. The best three-point shooting teams, adding up makes and attempts before dividing:


```python
team_box.group_by("team_short_display_name").agg(
    games=pl.len(),
    made=pl.col("three_point_field_goals_made").sum(),
    attempts=pl.col("three_point_field_goals_attempted").sum(),
).filter(pl.col("games") >= 25).with_columns(three_pct=(100 * pl.col("made") / pl.col("attempts")).round(1)).sort(
    "three_pct", descending=True
).head()
```




    shape: (5, 5)
    ┌─────────────────────────┬───────┬──────┬──────────┬───────────┐
    │ team_short_display_name ┆ games ┆ made ┆ attempts ┆ three_pct │
    │ ---                     ┆ ---   ┆ ---  ┆ ---      ┆ ---       │
    │ str                     ┆ u32   ┆ i32  ┆ i32      ┆ f64       │
    ╞═════════════════════════╪═══════╪══════╪══════════╪═══════════╡
    │ Belmont                 ┆ 32    ┆ 349  ┆ 865      ┆ 40.3      │
    │ Saint Louis             ┆ 35    ┆ 379  ┆ 958      ┆ 39.6      │
    │ Yale                    ┆ 31    ┆ 263  ┆ 664      ┆ 39.6      │
    │ Cornell                 ┆ 28    ┆ 362  ┆ 922      ┆ 39.3      │
    │ Liberty                 ┆ 34    ┆ 351  ┆ 893      ┆ 39.3      │
    └─────────────────────────┴───────┴──────┴──────────┴───────────┘



How Michigan won the title, by filtering the same file:


```python
team_box.filter(pl.col("team_id") == 130).sort("game_date").select(
    "game_date", "opponent_team_short_display_name", "team_score", "opponent_team_score", "team_winner"
).tail(6)
```




    shape: (6, 5)
    ┌────────────┬─────────────────────────────────┬────────────┬─────────────────────┬─────────────┐
    │ game_date  ┆ opponent_team_short_display_na… ┆ team_score ┆ opponent_team_score ┆ team_winner │
    │ ---        ┆ ---                             ┆ ---        ┆ ---                 ┆ ---         │
    │ date       ┆ str                             ┆ i32        ┆ i32                 ┆ bool        │
    ╞════════════╪═════════════════════════════════╪════════════╪═════════════════════╪═════════════╡
    │ 2026-03-19 ┆ Howard                          ┆ 101        ┆ 80                  ┆ true        │
    │ 2026-03-21 ┆ Saint Louis                     ┆ 95         ┆ 72                  ┆ true        │
    │ 2026-03-27 ┆ Alabama                         ┆ 90         ┆ 77                  ┆ true        │
    │ 2026-03-29 ┆ Tennessee                       ┆ 95         ┆ 62                  ┆ true        │
    │ 2026-04-04 ┆ Arizona                         ┆ 91         ┆ 73                  ┆ true        │
    │ 2026-04-06 ┆ UConn                           ┆ 69         ┆ 63                  ┆ true        │
    └────────────┴─────────────────────────────────┴────────────┴─────────────────────┴─────────────┘



## Players

The player file includes everyone on the roster, so drop the rows with no minutes. True shooting percentage counts threes and
free throws, so it is a fairer measure of a scorer than field goal percentage.


```python
player_box = mbb.load_mbb_player_boxscore([SEASON]).filter(pl.col("minutes") > 0)
player_box.group_by("athlete_id", "athlete_display_name", "team_short_display_name").agg(
    games=pl.len(),
    points=pl.col("points").mean().round(1),
    rebounds=pl.col("rebounds").mean().round(1),
    true_shooting=(
        50 * pl.col("points").sum() / (pl.col("field_goals_attempted") + 0.44 * pl.col("free_throws_attempted")).sum()
    ).round(1),
).filter(pl.col("games") >= 20).drop("athlete_id").sort("points", descending=True).head()
```




    shape: (5, 6)
    ┌──────────────────────┬─────────────────────────┬───────┬────────┬──────────┬───────────────┐
    │ athlete_display_name ┆ team_short_display_name ┆ games ┆ points ┆ rebounds ┆ true_shooting │
    │ ---                  ┆ ---                     ┆ ---   ┆ ---    ┆ ---      ┆ ---           │
    │ str                  ┆ str                     ┆ u32   ┆ f64    ┆ f64      ┆ f64           │
    ╞══════════════════════╪═════════════════════════╪═══════╪════════╪══════════╪═══════════════╡
    │ AJ Dybantsa          ┆ BYU                     ┆ 35    ┆ 25.5   ┆ 6.8      ┆ 60.9          │
    │ Dior Johnson         ┆ Tarleton St             ┆ 20    ┆ 24.0   ┆ 3.2      ┆ 65.6          │
    │ Jordan Riley         ┆ East Carolina           ┆ 30    ┆ 23.6   ┆ 6.0      ┆ 50.6          │
    │ Darius Acuff Jr.     ┆ Arkansas                ┆ 36    ┆ 23.5   ┆ 3.1      ┆ 61.1          │
    │ P.J. Haggerty        ┆ Kansas St               ┆ 31    ┆ 23.4   ┆ 5.3      ┆ 56.3          │
    └──────────────────────┴─────────────────────────┴───────┴────────┴──────────┴───────────────┘



Every loader takes `return_as_pandas=True` if you would rather work in pandas. The players with the most double-doubles:


```python
box = mbb.load_mbb_player_boxscore([SEASON], return_as_pandas=True)
box["double_doubles"] = (box[["points", "rebounds", "assists", "steals", "blocks"]] >= 10).sum(axis=1) >= 2
box.groupby(["athlete_display_name", "team_short_display_name"])["double_doubles"].sum().nlargest(5).reset_index()
```




      athlete_display_name team_short_display_name  double_doubles
    0       Cameron Boozer                    Duke              22
    1   Delrecco Gillespie              Kent State              22
    2     Hannes Steinbach              Washington              22
    3         Justin Neely          UNC Greensboro              20
    4          Aidan Kehoe                    Navy              19



## Every play of a season

Almost three million rows, one per play. Who scored the most in the last two minutes of the second half and in overtime?


```python
pbp = mbb.load_mbb_pbp([SEASON])
print(pbp.shape)
players = player_box.select("athlete_id", "athlete_display_name", "team_short_display_name").unique("athlete_id")
pbp.filter(
    (pl.col("period_number") >= 2) & (pl.col("start_game_seconds_remaining") <= 120) & (pl.col("scoring_play") == True)
).group_by(athlete_id="athlete_id_1").agg(points=pl.col("score_value").sum()).join(players, on="athlete_id").select(
    "athlete_display_name", "team_short_display_name", "points"
).sort("points", descending=True).head()
```

    (2915731, 165)





    shape: (5, 3)
    ┌───────────────────────┬─────────────────────────┬────────┐
    │ athlete_display_name  ┆ team_short_display_name ┆ points │
    │ ---                   ┆ ---                     ┆ ---    │
    │ str                   ┆ str                     ┆ i32    │
    ╞═══════════════════════╪═════════════════════════╪════════╡
    │ Nasir Whitlock        ┆ Lehigh                  ┆ 104    │
    │ Brody Robinson        ┆ Oakland                 ┆ 90     │
    │ Tariq Francis         ┆ Rutgers                 ┆ 89     │
    │ Chance Gladden        ┆ Boston U                ┆ 84     │
    │ Dominique Daniels Jr. ┆ CA Baptist              ┆ 84     │
    └───────────────────────┴─────────────────────────┴────────┘



## Live from ESPN

These functions ask ESPN when you call them. `dates` takes a day as `YYYYMMDD`; leave it out for today. This is the 2026
Final Four:


```python
mbb.espn_mbb_scoreboard(dates="20260404").select(
    "game_id", "away_display_name", "away_score", "home_display_name", "home_score", "status_type_detail"
)
```




    shape: (4, 6)
    ┌───────────┬────────────────────┬────────────┬───────────────────┬────────────┬───────────────────┐
    │ game_id   ┆ away_display_name  ┆ away_score ┆ home_display_name ┆ home_score ┆ status_type_detai │
    │ ---       ┆ ---                ┆ ---        ┆ ---               ┆ ---        ┆ l                 │
    │ i64       ┆ str                ┆ str        ┆ str               ┆ str        ┆ ---               │
    │           ┆                    ┆            ┆                   ┆            ┆ str               │
    ╞═══════════╪════════════════════╪════════════╪═══════════════════╪════════════╪═══════════════════╡
    │ 401858383 ┆ Oklahoma Sooners   ┆ 82         ┆ Baylor Bears      ┆ 69         ┆ Final             │
    │ 401858384 ┆ West Virginia      ┆ 87         ┆ Creighton         ┆ 70         ┆ Final             │
    │           ┆ Mountaineers       ┆            ┆ Bluejays          ┆            ┆                   │
    │ 401856599 ┆ Michigan           ┆ 91         ┆ Arizona Wildcats  ┆ 73         ┆ Final             │
    │           ┆ Wolverines         ┆            ┆                   ┆            ┆                   │
    │ 401856598 ┆ Illinois Fighting  ┆ 62         ┆ UConn Huskies     ┆ 71         ┆ Final             │
    │           ┆ Illini             ┆            ┆                   ┆            ┆                   │
    └───────────┴────────────────────┴────────────┴───────────────────┴────────────┴───────────────────┘




```python
polls = mbb.espn_mbb_rankings()
polls.select("poll_name", "week_display", "rank", "previous_rank", "team_location", "record_summary").head()
```




    shape: (5, 6)
    ┌──────────────┬──────────────┬──────┬───────────────┬────────────────┬────────────────┐
    │ poll_name    ┆ week_display ┆ rank ┆ previous_rank ┆ team_location  ┆ record_summary │
    │ ---          ┆ ---          ┆ ---  ┆ ---           ┆ ---            ┆ ---            │
    │ str          ┆ str          ┆ i64  ┆ i64           ┆ str            ┆ str            │
    ╞══════════════╪══════════════╪══════╪═══════════════╪════════════════╪════════════════╡
    │ Coaches Poll ┆ Week 9       ┆ 1    ┆ 1             ┆ Illinois       ┆ 11-1           │
    │ Coaches Poll ┆ Week 9       ┆ 2    ┆ 2             ┆ Texas          ┆ 13-0           │
    │ Coaches Poll ┆ Week 9       ┆ 3    ┆ 3             ┆ Houston        ┆ 12-1           │
    │ Coaches Poll ┆ Week 9       ┆ 4    ┆ 4             ┆ Michigan State ┆ 12-1           │
    │ Coaches Poll ┆ Week 9       ┆ 5    ┆ 5             ┆ Vanderbilt     ┆ 13-0           │
    └──────────────┴──────────────┴──────┴───────────────┴────────────────┴────────────────┘




```python
standings = mbb.espn_mbb_standings(season=SEASON)
standings.filter(pl.col("group_name") == "Big Ten Conference").select(
    "team_display_name", "wins", "losses", "avg_points_for", "avg_points_against"
).sort("wins", descending=True).head()
```




    shape: (5, 5)
    ┌──────────────────────────┬──────┬────────┬────────────────┬────────────────────┐
    │ team_display_name        ┆ wins ┆ losses ┆ avg_points_for ┆ avg_points_against │
    │ ---                      ┆ ---  ┆ ---    ┆ ---            ┆ ---                │
    │ str                      ┆ f64  ┆ f64    ┆ f64            ┆ f64                │
    ╞══════════════════════════╪══════╪════════╪════════════════╪════════════════════╡
    │ Michigan Wolverines      ┆ 19.0 ┆ 1.0    ┆ 85.95          ┆ 70.9               │
    │ Nebraska Cornhuskers     ┆ 15.0 ┆ 5.0    ┆ 75.1           ┆ 66.2               │
    │ Michigan State Spartans  ┆ 15.0 ┆ 5.0    ┆ 76.95          ┆ 68.4               │
    │ Illinois Fighting Illini ┆ 15.0 ┆ 5.0    ┆ 81.65          ┆ 70.8               │
    │ Wisconsin Badgers        ┆ 14.0 ┆ 6.0    ┆ 82.05          ┆ 77.75              │
    └──────────────────────────┴──────┴────────┴────────────────┴────────────────────┘



Team functions take a `team_id`, which [`espn_mbb_teams`](../mbb/reference/additional/highlights.md#espn_mbb_teams) lists. Michigan is
130.


```python
mbb.espn_mbb_teams().select("team_id", "team_location", "team_name", "team_abbreviation").head()
```




    shape: (5, 4)
    ┌─────────┬───────────────────┬──────────────┬───────────────────┐
    │ team_id ┆ team_location     ┆ team_name    ┆ team_abbreviation │
    │ ---     ┆ ---               ┆ ---          ┆ ---               │
    │ i64     ┆ str               ┆ str          ┆ str               │
    ╞═════════╪═══════════════════╪══════════════╪═══════════════════╡
    │ 2000    ┆ Abilene Christian ┆ Wildcats     ┆ ACU               │
    │ 2005    ┆ Air Force         ┆ Falcons      ┆ AF                │
    │ 2006    ┆ Akron             ┆ Zips         ┆ AKR               │
    │ 2010    ┆ Alabama A&M       ┆ Bulldogs     ┆ AAMU              │
    │ 333     ┆ Alabama           ┆ Crimson Tide ┆ ALA               │
    └─────────┴───────────────────┴──────────────┴───────────────────┘




```python
mbb.espn_mbb_team_roster(team_id=130).select(
    "id", "full_name", "jersey", "position_abbreviation", "display_height"
).head()
```




    shape: (5, 5)
    ┌─────────┬───────────────────┬────────┬───────────────────────┬────────────────┐
    │ id      ┆ full_name         ┆ jersey ┆ position_abbreviation ┆ display_height │
    │ ---     ┆ ---               ┆ ---    ┆ ---                   ┆ ---            │
    │ i64     ┆ str               ┆ str    ┆ str                   ┆ str            │
    ╞═════════╪═══════════════════╪════════╪═══════════════════════╪════════════════╡
    │ 5310822 ┆ Malachi Brown     ┆ 15     ┆ G                     ┆ 6' 6"          │
    │ 4869764 ┆ Elliot Cadeau     ┆ 3      ┆ G                     ┆ 6' 1"          │
    │ 5210435 ┆ Lincoln Cosby     ┆ 5      ┆ F                     ┆ 6' 10"         │
    │ 5292584 ┆ Quinn Costello    ┆ 8      ┆ F                     ┆ 6' 10"         │
    │ 5239559 ┆ Howard Eisley Jr. ┆ 7      ┆ G                     ┆ 6' 0"          │
    └─────────┴───────────────────┴────────┴───────────────────────┴────────────────┘




```python
mbb.espn_mbb_team_schedule(team_id=130, season=SEASON).select("id", "date", "short_name").head()
```




    shape: (5, 3)
    ┌───────────┬───────────────────┬──────────────┐
    │ id        ┆ date              ┆ short_name   │
    │ ---       ┆ ---               ┆ ---          │
    │ i64       ┆ str               ┆ str          │
    ╞═══════════╪═══════════════════╪══════════════╡
    │ 401826083 ┆ 2025-11-04T01:30Z ┆ OAK @ MICH   │
    │ 401817529 ┆ 2025-11-11T23:30Z ┆ WAKE VS MICH │
    │ 401812252 ┆ 2025-11-15T02:00Z ┆ MICH @ TCU   │
    │ 401822996 ┆ 2025-11-19T23:30Z ┆ MTSU @ MICH  │
    │ 401823764 ┆ 2025-11-25T03:30Z ┆ SDSU VS MICH │
    └───────────┴───────────────────┴──────────────┘



[`espn_mbb_conferences`](../mbb/reference/site/other.md#espn_mbb_conferences) has the conference ids,
[`espn_mbb_leaders`](../mbb/reference/web.md#espn_mbb_leaders) the national leaders, and
[`espn_mbb_player_gamelog`](../mbb/reference/web.md#espn_mbb_player_gamelog) one player's season.

### One game

[`espn_mbb_summary`](../mbb/reference/site/other.md#espn_mbb_summary) has the box score, plays, officials, odds and more for a game.
It returns a dictionary of tables. The 2026 national championship, Michigan 69, UConn 63:


```python
summary = mbb.espn_mbb_summary(event_id=401856600)
print(", ".join(name for name, table in summary.items() if table.height))
summary["boxscore_player"].select(
    "athlete_display_name", "team_abbreviation", "minutes", "points", "rebounds", "assists"
).head()
```

    boxscore_player, boxscore_team, plays, winprobability, leaders, game_info, officials, header, standings, broadcasts, format, pickcenter, news





    shape: (5, 6)
    ┌──────────────────────┬───────────────────┬─────────┬────────┬──────────┬─────────┐
    │ athlete_display_name ┆ team_abbreviation ┆ minutes ┆ points ┆ rebounds ┆ assists │
    │ ---                  ┆ ---               ┆ ---     ┆ ---    ┆ ---      ┆ ---     │
    │ str                  ┆ str               ┆ str     ┆ str    ┆ str      ┆ str     │
    ╞══════════════════════╪═══════════════════╪═════════╪════════╪══════════╪═════════╡
    │ Alex Karaban         ┆ CONN              ┆ 40      ┆ 17     ┆ 11       ┆ 2       │
    │ Tarris Reed Jr.      ┆ CONN              ┆ 34      ┆ 13     ┆ 14       ┆ 0       │
    │ Braylon Mullins      ┆ CONN              ┆ 36      ┆ 11     ┆ 7        ┆ 2       │
    │ Silas Demary Jr.     ┆ CONN              ┆ 21      ┆ 2      ┆ 2        ┆ 2       │
    │ Solo Ball            ┆ CONN              ┆ 16      ┆ 11     ┆ 0        ┆ 0       │
    └──────────────────────┴───────────────────┴─────────┴────────┴──────────┴─────────┘



[`espn_mbb_pbp`](../mbb/reference/additional/highlights.md#espn_mbb_pbp) returns the whole game page. With `return_parsed=False` you
get the dictionary, and `plays` holds the play-by-play:


```python
game = mbb.espn_mbb_pbp(game_id=401856600, return_parsed=False)
plays = pl.DataFrame(game["plays"], infer_schema_length=None)
plays.filter(pl.col("scoringPlay") == True).select(
    "period.number", "clock.displayValue", "text", "awayScore", "homeScore"
).tail()
```




    shape: (5, 5)
    ┌───────────────┬────────────────────┬─────────────────────────────────┬───────────┬───────────┐
    │ period.number ┆ clock.displayValue ┆ text                            ┆ awayScore ┆ homeScore │
    │ ---           ┆ ---                ┆ ---                             ┆ ---       ┆ ---       │
    │ i64           ┆ str                ┆ str                             ┆ i64       ┆ i64       │
    ╞═══════════════╪════════════════════╪═════════════════════════════════╪═══════════╪═══════════╡
    │ 2             ┆ 0:53               ┆ Alex Karaban makes free throw … ┆ 59        ┆ 67        │
    │ 2             ┆ 0:53               ┆ Alex Karaban makes free throw … ┆ 60        ┆ 67        │
    │ 2             ┆ 0:37               ┆ Solo Ball makes 26-foot three … ┆ 63        ┆ 67        │
    │ 2             ┆ 0:13               ┆ Trey McKenney makes free throw… ┆ 63        ┆ 68        │
    │ 2             ┆ 0:13               ┆ Trey McKenney makes free throw… ┆ 63        ┆ 69        │
    └───────────────┴────────────────────┴─────────────────────────────────┴───────────┴───────────┘



## Other sources

**Bart Torvik's T-Rank and KenPom.** barttorvik.com is free but refuses most cloud servers, including the one that builds this
page. KenPom needs a subscription: put your login in `KENPOM_EMAIL` and `KENPOM_PASSWORD`. Run both from your own computer:

```python
mbb.torvik_ratings(year=2026)
mbb.kenpom_ratings(season=2026)
```

**stats.ncaa.org.** The `ncaa_mbb_*` functions read schedules, box scores, play-by-play and lineups from the NCAA's own
site, as [bigballR](https://github.com/jflancer/bigballR) does in R. The site blocks addresses that ask too often, so set
up a proxy first and keep the requests few. The NCAA's team ids come with the package:


```python
mbb.ncaa_mbb_team_ids().filter(pl.col("season") == "2025-26").head()
```




    shape: (5, 4)
    ┌────────────────────┬────────────┬────────┬─────────┐
    │ team               ┆ conference ┆ id     ┆ season  │
    │ ---                ┆ ---        ┆ ---    ┆ ---     │
    │ str                ┆ str        ┆ i64    ┆ str     │
    ╞════════════════════╪════════════╪════════╪═════════╡
    │ A&M-Corpus Christi ┆ Southland  ┆ 609609 ┆ 2025-26 │
    │ Abilene Christian  ┆ WAC        ┆ 609614 ┆ 2025-26 │
    │ Air Force          ┆ MWC        ┆ 609502 ┆ 2025-26 │
    │ Akron              ┆ MAC        ┆ 609541 ┆ 2025-26 │
    │ Alabama            ┆ SEC        ┆ 609617 ┆ 2025-26 │
    └────────────────────┴────────────┴────────┴─────────┘



```python
mbb.ncaa_mbb_game_pbp(game_id)  # one row per event
mbb.ncaa_mbb_lineups(game_id)  # one row per five-player stint
```

## Recipe: which upsets belong in your bracket?

**The brief:** your bracket pool closes on Thursday morning. Everyone picks a few upsets, and you want yours to come from
something better than a hunch. Which of the teams seeded 10th or lower have a real chance in the first round?

### 1. Get the data

Eleven seasons of games. `tournament_id` 22 is the NCAA tournament, and from 2023 on ESPN's rank columns hold the seeds for
those games. There was no tournament in 2020.


```python
SEASONS = [season for season in range(2015, 2027) if season != 2020]

games = (
    mbb.load_mbb_schedule(SEASONS)
    .filter((pl.col("status_type_completed") == True) & (pl.col("home_score") + pl.col("away_score") > 0))
    .select(
        "season",
        "game_date",
        "tournament_id",
        "notes_headline",
        "neutral_site",
        "home_id",
        "away_id",
        home="home_short_display_name",
        away="away_short_display_name",
        home_seed="home_current_rank",
        away_seed="away_current_rank",
        margin=pl.col("home_score").cast(pl.Int64) - pl.col("away_score").cast(pl.Int64),
    )
)
tournament = games.filter(pl.col("tournament_id") == 22)
first_day = tournament.group_by("season").agg(first_day=pl.col("game_date").min())
before = games.join(first_day, on="season").filter(pl.col("game_date") < pl.col("first_day"))
print(f"{len(before):,} games before the tournaments, {len(tournament)} tournament games")
```

    63,799 games before the tournaments, 734 tournament games


Only games from `before` go into the ratings below. A rating that has already seen the tournament would look much smarter
than it is.

### 2. The list you were handed

The easy list ranks the low seeds by how much they won by all season.


```python
sides = pl.concat(
    [
        before.select("season", team_id="home_id", margin="margin"),
        before.select("season", team_id="away_id", margin=-pl.col("margin")),
    ]
)
average = sides.group_by("season", "team_id").agg(average_margin=pl.col("margin").mean())

low_is_home = pl.col("home_seed") > pl.col("away_seed")
first_round = tournament.filter((pl.col("season") >= 2023) & pl.col("notes_headline").str.contains("1st Round")).select(
    "season",
    seed=pl.max_horizontal("home_seed", "away_seed").cast(pl.Int64),
    team=pl.when(low_is_home).then("home").otherwise("away"),
    team_id=pl.when(low_is_home).then("home_id").otherwise("away_id"),
    opponent=pl.when(low_is_home).then("away").otherwise("home"),
    opponent_id=pl.when(low_is_home).then("away_id").otherwise("home_id"),
    upset=pl.when(low_is_home).then(pl.col("margin") > 0).otherwise(pl.col("margin") < 0),
)
low_seeds = first_round.filter(pl.col("seed") >= 10).join(average, on=["season", "team_id"])
low_seeds.filter(pl.col("season") == SEASON).sort("average_margin", descending=True).select(
    "seed", "team", "opponent", pl.col("average_margin").round(1)
).head(6)
```




    shape: (6, 4)
    ┌──────┬───────────────┬─────────────┬────────────────┐
    │ seed ┆ team          ┆ opponent    ┆ average_margin │
    │ ---  ┆ ---           ┆ ---         ┆ ---            │
    │ i64  ┆ str           ┆ str         ┆ f64            │
    ╞══════╪═══════════════╪═════════════╪════════════════╡
    │ 12   ┆ High Point    ┆ Wisconsin   ┆ 19.7           │
    │ 11   ┆ Miami OH      ┆ Tennessee   ┆ 15.4           │
    │ 12   ┆ Akron         ┆ Texas Tech  ┆ 14.9           │
    │ 12   ┆ McNeese       ┆ Vanderbilt  ┆ 13.6           │
    │ 11   ┆ South Florida ┆ Louisville  ┆ 12.2           │
    │ 14   ┆ N Dakota St   ┆ Michigan St ┆ 11.1           │
    └──────┴───────────────┴─────────────┴────────────────┘



Most of these teams ran up big margins in smaller leagues. The list says nothing about whom they beat, or about the team they
play on Thursday.

### 3. Rate every team against its schedule

Give each team one number so that, over all the games of a season, the difference between two numbers comes as close as
possible to the score. That is a least squares problem with one row per game, and the home edge is one more unknown. Margins
over 30 count as 30, so that running up the score does not help.


```python
import numpy as np


def rate(season_games):
    """One rating per team, in points, from the margins of one season."""
    teams = np.unique(season_games.select("home_id", "away_id").to_numpy())
    rows = np.arange(len(season_games))
    design = np.zeros((len(season_games), len(teams) + 1))
    design[rows, np.searchsorted(teams, season_games["home_id"])] = 1
    design[rows, np.searchsorted(teams, season_games["away_id"])] = -1
    design[:, -1] = ~season_games["neutral_site"].to_numpy()  # home edge
    margin = season_games["margin"].clip(-30, 30).to_numpy()
    pull = np.eye(len(teams) + 1)  # pulls teams with few games towards average
    solution = np.linalg.solve(design.T @ design + pull, design.T @ margin)
    return pl.DataFrame(
        {
            "season": season_games["season"][: len(teams)],
            "team_id": teams,
            "rating": solution[:-1],
        }
    )


rated = pl.concat([rate(season_games) for season_games in before.partition_by("season")])
names = games.select("season", team_id="home_id", team="home").unique(["season", "team_id"])
rated.filter(pl.col("season") == SEASON).join(names, on=["season", "team_id"]).sort("rating", descending=True).select(
    "team", pl.col("rating").round(1)
).head()
```




    shape: (5, 2)
    ┌────────────┬────────┐
    │ team       ┆ rating │
    │ ---        ┆ ---    │
    │ str        ┆ f64    │
    ╞════════════╪════════╡
    │ Michigan   ┆ 32.1   │
    │ Arizona    ┆ 32.0   │
    │ Duke       ┆ 31.8   │
    │ Florida    ┆ 29.4   │
    │ Iowa State ┆ 28.1   │
    └────────────┴────────┘



### 4. From ratings to a chance of winning

A 5-point better team does not always win. The tournaments up to 2022 say how much a gap in the ratings is worth, and how far
the real margins spread around it.


```python
from statistics import NormalDist


def add_edge(frame, team, opponent):
    """Rating of `team` minus the rating of `opponent`."""
    return (
        frame.join(rated.rename({"team_id": team, "rating": "ours"}), on=["season", team])
        .join(rated.rename({"team_id": opponent, "rating": "theirs"}), on=["season", opponent])
        .with_columns(edge=pl.col("ours") - pl.col("theirs"))
    )


past = add_edge(tournament.filter(pl.col("season") <= 2022), "home_id", "away_id")
points_per_edge = (past["edge"] * past["margin"]).sum() / (past["edge"] ** 2).sum()
spread = (past["margin"] - points_per_edge * past["edge"]).std()
print(f"expected margin = {points_per_edge:.2f} x rating gap, give or take {spread:.1f} points")


def chance(edge):
    return NormalDist(0, spread).cdf(points_per_edge * edge)


low_seeds = add_edge(low_seeds, "team_id", "opponent_id").with_columns(
    chance=pl.col("edge").map_elements(chance, return_dtype=pl.Float64)
)
```

    expected margin = 1.11 x rating gap, give or take 11.6 points


### 5. Test it on tournaments it has not seen

Four tournaments, 2023 to 2026, played no part in step 4. If the chances are honest, teams given about a 1 in 3 chance should
win about 1 time in 3.


```python
low_seeds.group_by(
    group=pl.when(pl.col("chance") >= 1 / 3)
    .then(pl.lit("1 in 3 or better"))
    .when(pl.col("chance") >= 1 / 5)
    .then(pl.lit("1 in 5 to 1 in 3"))
    .otherwise(pl.lit("under 1 in 5"))
).agg(
    teams=pl.len(),
    promised=(100 * pl.col("chance").mean()).round(),
    upsets=pl.col("upset").sum(),
    won=(100 * pl.col("upset").mean()).round(),
).sort("promised", descending=True)
```




    shape: (3, 5)
    ┌──────────────────┬───────┬──────────┬────────┬──────┐
    │ group            ┆ teams ┆ promised ┆ upsets ┆ won  │
    │ ---              ┆ ---   ┆ ---      ┆ ---    ┆ ---  │
    │ str              ┆ u32   ┆ f64      ┆ u32    ┆ f64  │
    ╞══════════════════╪═══════╪══════════╪════════╪══════╡
    │ 1 in 3 or better ┆ 40    ┆ 44.0     ┆ 14     ┆ 35.0 │
    │ 1 in 5 to 1 in 3 ┆ 17    ┆ 26.0     ┆ 4      ┆ 24.0 │
    │ under 1 in 5     ┆ 55    ┆ 10.0     ┆ 4      ┆ 7.0  │
    └──────────────────┴───────┴──────────┴────────┴──────┘



The groups come out in the right order, and close to what was promised, if a little generous at the top. Now the same number
of picks from each list, ten a year:


```python
def ten_a_year(column):
    picks = low_seeds.sort(column, descending=True).group_by("season", maintain_order=True).head(10)
    return picks.select(picks=pl.len(), upsets=pl.col("upset").sum(), won=(100 * pl.col("upset").mean()).round())


pl.concat(
    [
        ten_a_year("average_margin").with_columns(list=pl.lit("average margin")),
        ten_a_year("chance").with_columns(list=pl.lit("chance from the ratings")),
    ]
).select("list", "picks", "upsets", "won")
```




    shape: (2, 4)
    ┌─────────────────────────┬───────┬────────┬──────┐
    │ list                    ┆ picks ┆ upsets ┆ won  │
    │ ---                     ┆ ---   ┆ ---    ┆ ---  │
    │ str                     ┆ u32   ┆ u32    ┆ f64  │
    ╞═════════════════════════╪═══════╪════════╪══════╡
    │ average margin          ┆ 40    ┆ 9      ┆ 22.0 │
    │ chance from the ratings ┆ 40    ┆ 14     ┆ 35.0 │
    └─────────────────────────┴───────┴────────┴──────┘



### 6. The chart

This year's low seeds, with the ones that did win in red.


```python
year = low_seeds.filter(pl.col("season") == SEASON).sort("chance").tail(12)

fig, ax = plt.subplots(figsize=(8, 5))
colors = ["#b2182b" if won else "#9aa5b1" for won in year["upset"]]
bars = ax.barh(
    [f"{seed} {team} over {opponent}" for seed, team, opponent in year.select("seed", "team", "opponent").iter_rows()],
    100 * year["chance"],
    color=colors,
)
ax.bar_label(bars, fmt="{:.0f}%", padding=3)
ax.set_xlim(0, 60)
ax.set_xlabel("Chance of winning before the game (%)")
ax.set_title("Seven low seeds had a real chance in 2026, and three of them won", loc="left")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](06_mbb_intro_files/06_mbb_intro_44_0.png)



**The answer:** pick from the seven teams with at least a 1 in 3 chance: Santa Clara, VCU, Missouri, Texas, Texas A&M, UCF and
South Florida. Three of them won. Over four tournaments, ten picks a year from this list hit 35% of the time. Ten picks from
the average margin list hit 22%, hardly better than the 20% you get by picking every low seed.

Three limits. Even the best upset pick is usually wrong, so take one only when your pool pays extra for it. High Point beat
Wisconsin at 27%, and a 27% chance does come in sometimes. And four tournaments are a small sample: 40 picks can't tell a
35% list from a 40% one. The ratings know nothing about injuries either, so check the news before Thursday. For next March,
add 2027 to `SEASONS` and change `SEASON`.

## Where to next

- The [women's college tour](05_wbb_intro.md) and the [NBA tour](04_nba_intro.md) use the same function names.
- Every men's college function: [release files](../mbb/reference/loaders.md), [ESPN](../mbb/reference/site.md),
  [everything else](../mbb/reference/additional.md).
- In R, use [hoopR](https://hoopR.sportsdataverse.org).
