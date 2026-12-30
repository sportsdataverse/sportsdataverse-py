---
title: WBB tutorial
description: "Every Division I game since 2003-04 from the SportsDataverse releases, opponent-adjusted team ratings, and scores, polls and win probability from ESPN. No key needed."
sidebar_label: WBB
sidebar_position: 5
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/05_wbb_intro.ipynb
---

# 🏀 Women's college basketball

> This page is the executed notebook [`05_wbb_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/05_wbb_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/05_wbb_intro.ipynb) to run it yourself.

Every Division I game since 2003-04 from the SportsDataverse releases, opponent-adjusted team ratings, and scores, polls
and win probability from ESPN. No key needed.

If you know the R package [wehoop](https://wehoop.sportsdataverse.org), the names will look familiar. The page ends with a
[recipe](#recipe-will-a-transfers-scoring-come-with-her): when a big scorer moves up to a power conference, how much of her
scoring comes along?

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| A season of box scores | [`load_wbb_team_boxscore`](../wbb/reference/loaders/team.md#load_wbb_team_boxscore), [`load_wbb_player_boxscore`](../wbb/reference/loaders/player.md#load_wbb_player_boxscore) |
| A season of games or plays | [`load_wbb_schedule`](../wbb/reference/loaders/schedule.md#load_wbb_schedule), [`load_wbb_pbp`](../wbb/reference/loaders/other.md#load_wbb_pbp) |
| Opponent-adjusted team ratings | [`load_wbb_ratings`](../wbb/reference/loaders/other.md#load_wbb_ratings) |
| Scores, polls and standings right now | [`espn_wbb_scoreboard`](../wbb/reference/site/other.md#espn_wbb_scoreboard), [`espn_wbb_rankings`](../wbb/reference/site/other.md#espn_wbb_rankings), [`espn_wbb_standings`](../wbb/reference/additional/espn-2.md#espn_wbb_standings) |
| One team | [`espn_wbb_team_roster`](../wbb/reference/additional/espn-2.md#espn_wbb_team_roster), [`espn_wbb_team_schedule`](../wbb/reference/site/team.md#espn_wbb_team_schedule) |
| One game | [`espn_wbb_pbp`](../wbb/reference/additional/espn.md#espn_wbb_pbp), [`espn_wbb_game_probabilities`](../wbb/reference/core/game.md#espn_wbb_game_probabilities), [`espn_wbb_game_predictor`](../wbb/reference/core/game-2.md#espn_wbb_game_predictor) |
| ESPN's Basketball Power Index | [`espn_wbb_season_powerindex`](../wbb/reference/core/season-2.md#espn_wbb_season_powerindex) |

A season is named by the year it ends, so 2026 is 2025-26.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import wbb

SEASON = 2026
```

## Which teams were best?

[`load_wbb_ratings`](../wbb/reference/loaders/other.md#load_wbb_ratings) has points scored and allowed per 100 possessions,
adjusted for the opponents. `adj_em` is the difference between the two. It identifies teams by id only, so take the names
from the team box scores.


```python
team_box = wbb.load_wbb_team_boxscore([SEASON])
names = team_box.select(pl.col("team_id").cast(pl.Int64), team="team_short_display_name").unique()

ratings = wbb.load_wbb_ratings([SEASON]).with_columns(pl.col("team_id").cast(pl.Int64)).join(names, on="team_id")
ratings.sort("rank", nulls_last=True).select("rank", "team", "games", pl.col("adj_o", "adj_d", "adj_em", "adj_tempo").round(1)).head()
```




    shape: (5, 7)
    ┌──────┬────────────────┬───────┬───────┬───────┬────────┬───────────┐
    │ rank ┆ team           ┆ games ┆ adj_o ┆ adj_d ┆ adj_em ┆ adj_tempo │
    │ ---  ┆ ---            ┆ ---   ┆ ---   ┆ ---   ┆ ---    ┆ ---       │
    │ i64  ┆ str            ┆ i64   ┆ f64   ┆ f64   ┆ f64    ┆ f64       │
    ╞══════╪════════════════╪═══════╪═══════╪═══════╪════════╪═══════════╡
    │ 1    ┆ UConn          ┆ 39    ┆ 129.3 ┆ 58.1  ┆ 71.2   ┆ 72.8      │
    │ 2    ┆ UCLA           ┆ 38    ┆ 135.1 ┆ 63.9  ┆ 71.1   ┆ 68.2      │
    │ 3    ┆ South Carolina ┆ 40    ┆ 130.5 ┆ 63.4  ┆ 67.1   ┆ 71.5      │
    │ 4    ┆ Texas          ┆ 39    ┆ 127.3 ┆ 61.3  ┆ 66.0   ┆ 71.7      │
    │ 5    ┆ LSU            ┆ 35    ┆ 130.6 ┆ 68.4  ┆ 62.3   ┆ 77.0      │
    └──────┴────────────────┴───────┴───────┴───────┴────────┴───────────┘



The box scores have the raw numbers. The best three-point shooting teams, adding up makes and attempts before dividing:


```python
team_box.group_by("team_short_display_name").agg(
    games=pl.len(),
    made=pl.col("three_point_field_goals_made").sum(),
    attempts=pl.col("three_point_field_goals_attempted").sum(),
).filter(pl.col("games") >= 20).with_columns(three_pct=(100 * pl.col("made") / pl.col("attempts")).round(1)).sort(
    "three_pct", descending=True
).head()
```




    shape: (5, 5)
    ┌─────────────────────────┬───────┬──────┬──────────┬───────────┐
    │ team_short_display_name ┆ games ┆ made ┆ attempts ┆ three_pct │
    │ ---                     ┆ ---   ┆ ---  ┆ ---      ┆ ---       │
    │ str                     ┆ u32   ┆ i32  ┆ i32      ┆ f64       │
    ╞═════════════════════════╪═══════╪══════╪══════════╪═══════════╡
    │ Gonzaga                 ┆ 34    ┆ 244  ┆ 623      ┆ 39.2      │
    │ UConn                   ┆ 39    ┆ 358  ┆ 930      ┆ 38.5      │
    │ LSU                     ┆ 35    ┆ 201  ┆ 532      ┆ 37.8      │
    │ Lindenwood              ┆ 33    ┆ 277  ┆ 737      ┆ 37.6      │
    │ Boise St                ┆ 34    ┆ 229  ┆ 609      ┆ 37.6      │
    └─────────────────────────┴───────┴──────┴──────────┴───────────┘



How UConn finished the season, by filtering the same file:


```python
team_box.filter(pl.col("team_id") == 41).sort("game_date").select(
    "game_date", "opponent_team_short_display_name", "team_score", "opponent_team_score", "team_winner"
).tail()
```




    shape: (5, 5)
    ┌────────────┬─────────────────────────────────┬────────────┬─────────────────────┬─────────────┐
    │ game_date  ┆ opponent_team_short_display_na… ┆ team_score ┆ opponent_team_score ┆ team_winner │
    │ ---        ┆ ---                             ┆ ---        ┆ ---                 ┆ ---         │
    │ date       ┆ str                             ┆ i32        ┆ i32                 ┆ bool        │
    ╞════════════╪═════════════════════════════════╪════════════╪═════════════════════╪═════════════╡
    │ 2026-03-21 ┆ UTSA                            ┆ 90         ┆ 52                  ┆ true        │
    │ 2026-03-23 ┆ Syracuse                        ┆ 98         ┆ 45                  ┆ true        │
    │ 2026-03-27 ┆ North Carolina                  ┆ 63         ┆ 42                  ┆ true        │
    │ 2026-03-29 ┆ Notre Dame                      ┆ 70         ┆ 52                  ┆ true        │
    │ 2026-04-03 ┆ South Carolina                  ┆ 48         ┆ 62                  ┆ false       │
    └────────────┴─────────────────────────────────┴────────────┴─────────────────────┴─────────────┘



## Players

The player file includes everyone on the roster, so drop the rows with no minutes.


```python
player_box = wbb.load_wbb_player_boxscore([SEASON]).filter(pl.col("minutes") > 0)
player_box.group_by("athlete_id", "athlete_display_name", "team_short_display_name").agg(
    games=pl.len(),
    points=pl.col("points").mean().round(1),
    rebounds=pl.col("rebounds").mean().round(1),
    assists=pl.col("assists").mean().round(1),
).filter(pl.col("games") >= 20).drop("athlete_id").sort("points", descending=True).head()
```




    shape: (5, 6)
    ┌──────────────────────┬─────────────────────────┬───────┬────────┬──────────┬─────────┐
    │ athlete_display_name ┆ team_short_display_name ┆ games ┆ points ┆ rebounds ┆ assists │
    │ ---                  ┆ ---                     ┆ ---   ┆ ---    ┆ ---      ┆ ---     │
    │ str                  ┆ str                     ┆ u32   ┆ f64    ┆ f64      ┆ f64     │
    ╞══════════════════════╪═════════════════════════╪═══════╪════════╪══════════╪═════════╡
    │ Mikayla Blakes       ┆ Vanderbilt              ┆ 34    ┆ 27.0   ┆ 4.1      ┆ 4.5     │
    │ Audi Crooks          ┆ Iowa State              ┆ 31    ┆ 25.8   ┆ 7.7      ┆ 1.7     │
    │ Hannah Hidalgo       ┆ Notre Dame              ┆ 36    ┆ 25.2   ┆ 6.9      ┆ 5.2     │
    │ Mia Nicastro         ┆ W Illinois              ┆ 32    ┆ 24.1   ┆ 9.8      ┆ 1.2     │
    │ Hannah Wickstrom     ┆ UC Riverside            ┆ 29    ┆ 23.4   ┆ 7.3      ┆ 2.8     │
    └──────────────────────┴─────────────────────────┴───────┴────────┴──────────┴─────────┘



## Every play of a season

About three million rows, one per play. Who scored the most in the last two minutes of the fourth quarter and in
overtime?


```python
pbp = wbb.load_wbb_pbp([SEASON])
print(pbp.shape)
players = player_box.select("athlete_id", "athlete_display_name", "team_short_display_name").unique("athlete_id")
pbp.filter(
    (pl.col("period_number") >= 4) & (pl.col("start_game_seconds_remaining") <= 120) & (pl.col("scoring_play") == True)
).group_by(athlete_id="athlete_id_1").agg(points=pl.col("score_value").sum()).join(players, on="athlete_id").select(
    "athlete_display_name", "team_short_display_name", "points"
).sort("points", descending=True).head()
```

    (2824090, 173)





    shape: (5, 3)
    ┌──────────────────────┬─────────────────────────┬────────┐
    │ athlete_display_name ┆ team_short_display_name ┆ points │
    │ ---                  ┆ ---                     ┆ ---    │
    │ str                  ┆ str                     ┆ i32    │
    ╞══════════════════════╪═════════════════════════╪════════╡
    │ Camryn Runner        ┆ Evansville              ┆ 90     │
    │ Kymora Johnson       ┆ Virginia                ┆ 83     │
    │ Lulu Twidale         ┆ California              ┆ 71     │
    │ Zahirah Walton       ┆ George Mason            ┆ 70     │
    │ Halli Poock          ┆ Murray St               ┆ 67     │
    └──────────────────────┴─────────────────────────┴────────┘



## Live from ESPN

These functions ask ESPN when you call them. `dates` takes a day as `YYYYMMDD`; leave it out for today. This is the 2025
Final Four:


```python
wbb.espn_wbb_scoreboard(dates="20250404").select(
    "game_id", "away_display_name", "away_score", "home_display_name", "home_score", "status_type_detail"
)
```




    shape: (2, 6)
    ┌───────────┬───────────────────┬────────────┬────────────────────┬────────────┬───────────────────┐
    │ game_id   ┆ away_display_name ┆ away_score ┆ home_display_name  ┆ home_score ┆ status_type_detai │
    │ ---       ┆ ---               ┆ ---        ┆ ---                ┆ ---        ┆ l                 │
    │ i64       ┆ str               ┆ str        ┆ str                ┆ str        ┆ ---               │
    │           ┆                   ┆            ┆                    ┆            ┆ str               │
    ╞═══════════╪═══════════════════╪════════════╪════════════════════╪════════════╪═══════════════════╡
    │ 401746073 ┆ Texas Longhorns   ┆ 57         ┆ South Carolina     ┆ 74         ┆ Final             │
    │           ┆                   ┆            ┆ Gamecocks          ┆            ┆                   │
    │ 401746074 ┆ UConn Huskies     ┆ 85         ┆ UCLA Bruins        ┆ 51         ┆ Final             │
    └───────────┴───────────────────┴────────────┴────────────────────┴────────────┴───────────────────┘




```python
polls = wbb.espn_wbb_rankings()
polls.select("poll_name", "week_display", "rank", "previous_rank", "team_location", "record_summary").head()
```




    shape: (5, 6)
    ┌───────────┬──────────────┬──────┬───────────────┬────────────────┬────────────────┐
    │ poll_name ┆ week_display ┆ rank ┆ previous_rank ┆ team_location  ┆ record_summary │
    │ ---       ┆ ---          ┆ ---  ┆ ---           ┆ ---            ┆ ---            │
    │ str       ┆ str          ┆ i64  ┆ i64           ┆ str            ┆ str            │
    ╞═══════════╪══════════════╪══════╪═══════════════╪════════════════╪════════════════╡
    │ AP Top 25 ┆ Week 8       ┆ 1    ┆ 1             ┆ South Carolina ┆ 15-0           │
    │ AP Top 25 ┆ Week 8       ┆ 2    ┆ 2             ┆ Michigan       ┆ 11-0           │
    │ AP Top 25 ┆ Week 8       ┆ 3    ┆ 3             ┆ Texas          ┆ 15-0           │
    │ AP Top 25 ┆ Week 8       ┆ 4    ┆ 4             ┆ USC            ┆ 13-1           │
    │ AP Top 25 ┆ Week 8       ┆ 5    ┆ 6             ┆ Kentucky       ┆ 13-0           │
    └───────────┴──────────────┴──────┴───────────────┴────────────────┴────────────────┘




```python
wbb.espn_wbb_standings(season=SEASON).select(
    "team_display_name", "conference_abbreviation", "wins", "losses", "points_for", "points_against"
).sort("wins", descending=True).head()
```




    shape: (5, 6)
    ┌─────────────────────┬─────────────────────────┬──────┬────────┬────────────┬────────────────┐
    │ team_display_name   ┆ conference_abbreviation ┆ wins ┆ losses ┆ points_for ┆ points_against │
    │ ---                 ┆ ---                     ┆ ---  ┆ ---    ┆ ---        ┆ ---            │
    │ str                 ┆ str                     ┆ i64  ┆ i64    ┆ f64        ┆ f64            │
    ╞═════════════════════╪═════════════════════════╪══════╪════════╪════════════╪════════════════╡
    │ McNeese Cowgirls    ┆ land                    ┆ 21   ┆ 1      ┆ 1536.0     ┆ 1140.0         │
    │ UConn Huskies       ┆ bige                    ┆ 20   ┆ 0      ┆ 1781.0     ┆ 951.0          │
    │ Fairfield Stags     ┆ Metro                   ┆ 19   ┆ 1      ┆ 1533.0     ┆ 1021.0         │
    │ Quinnipiac Bobcats  ┆ Metro                   ┆ 19   ┆ 1      ┆ 1391.0     ┆ 983.0          │
    │ Murray State Racers ┆ mvc                     ┆ 19   ┆ 1      ┆ 1755.0     ┆ 1455.0         │
    └─────────────────────┴─────────────────────────┴──────┴────────┴────────────┴────────────────┘



Team functions take a `team_id`, which [`espn_wbb_teams`](../wbb/reference/additional/espn-2.md#espn_wbb_teams) lists. UConn is
41.


```python
wbb.espn_wbb_teams().select("team_id", "team_location", "team_name", "team_abbreviation").head()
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
wbb.espn_wbb_team_roster(team_id=41, season=SEASON).select(
    "athlete_id", "full_name", "jersey", "position_abbreviation", "display_height"
).head()
```




    shape: (5, 5)
    ┌────────────┬───────────────┬────────┬───────────────────────┬────────────────┐
    │ athlete_id ┆ full_name     ┆ jersey ┆ position_abbreviation ┆ display_height │
    │ ---        ┆ ---           ┆ ---    ┆ ---                   ┆ ---            │
    │ str        ┆ str           ┆ str    ┆ str                   ┆ str            │
    ╞════════════╪═══════════════╪════════╪═══════════════════════╪════════════════╡
    │ 5174491    ┆ KK Arnold     ┆ 2      ┆ G                     ┆ 5' 9"          │
    │ 5239593    ┆ Morgan Cheli  ┆ 23     ┆ G                     ┆ 6' 2"          │
    │ 5455213    ┆ Marine Dursus ┆ 5      ┆ G                     ┆ 5' 10"         │
    │ 5125264    ┆ Jana El Alfy  ┆ 8      ┆ C                     ┆ 6' 5"          │
    │ 5312307    ┆ Kelis Fisher  ┆ 7      ┆ G                     ┆ 5' 9"          │
    └────────────┴───────────────┴────────┴───────────────────────┴────────────────┘




```python
wbb.espn_wbb_team_schedule(team_id=41, season=SEASON).select("id", "date", "short_name").head()
```




    shape: (5, 3)
    ┌───────────┬───────────────────┬──────────────┐
    │ id        ┆ date              ┆ short_name   │
    │ ---       ┆ ---               ┆ ---          │
    │ i64       ┆ str               ┆ str          │
    ╞═══════════╪═══════════════════╪══════════════╡
    │ 401817381 ┆ 2025-11-04T22:30Z ┆ LOU VS CONN  │
    │ 401817382 ┆ 2025-11-09T21:30Z ┆ FSU @ CONN   │
    │ 401817383 ┆ 2025-11-13T00:30Z ┆ LUC @ CONN   │
    │ 401817384 ┆ 2025-11-16T17:00Z ┆ OSU @ CONN   │
    │ 401817385 ┆ 2025-11-22T01:00Z ┆ MICH VS CONN │
    └───────────┴───────────────────┴──────────────┘



[`espn_wbb_conferences`](../wbb/reference/site/other.md#espn_wbb_conferences) has the conference ids,
[`espn_wbb_leaders`](../wbb/reference/web.md#espn_wbb_leaders) the national leaders, and
[`espn_wbb_player_gamelog`](../wbb/reference/web.md#espn_wbb_player_gamelog) and
[`espn_wbb_player_splits`](../wbb/reference/web.md#espn_wbb_player_splits) one player's season. ESPN's women's injury
report ([`espn_wbb_injuries`](../wbb/reference/site/other.md#espn_wbb_injuries)) is usually empty, even in season.

### One game

ESPN's chance of winning before each play. This is the 2025 national championship, where UConn beat South Carolina 82-59:


```python
wp = wbb.espn_wbb_game_probabilities(event_id=401746075)

fig, ax = plt.subplots(figsize=(8, 3.5))
ax.plot(100 * (1 - wp["home_win_percentage"]), color="#000E2F")
ax.axhline(50, color="grey", linewidth=0.8, linestyle="--")
ax.set_ylim(0, 100)
ax.set_xlabel("Play")
ax.set_ylabel("UConn's chance of winning (%)")
ax.set_title("UConn's chance of winning the 2025 championship game", loc="left")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](05_wbb_intro_files/05_wbb_intro_23_0.png)



[`espn_wbb_pbp`](../wbb/reference/additional/espn.md#espn_wbb_pbp) returns the whole game page. With `return_parsed=False` you
get the dictionary, and `plays` holds the play-by-play:


```python
game = wbb.espn_wbb_pbp(game_id=401746075, return_parsed=False)
plays = pl.DataFrame(game["plays"], infer_schema_length=None)
plays.filter(pl.col("scoringPlay") == True).select(
    "period.number", "clock.displayValue", "text", "awayScore", "homeScore"
).head()
```




    shape: (5, 5)
    ┌───────────────┬────────────────────┬─────────────────────────────────┬───────────┬───────────┐
    │ period.number ┆ clock.displayValue ┆ text                            ┆ awayScore ┆ homeScore │
    │ ---           ┆ ---                ┆ ---                             ┆ ---       ┆ ---       │
    │ i64           ┆ str                ┆ str                             ┆ i64       ┆ i64       │
    ╞═══════════════╪════════════════════╪═════════════════════════════════╪═══════════╪═══════════╡
    │ 1             ┆ 9:18               ┆ Te-Hina Paopao made Three Poin… ┆ 0         ┆ 3         │
    │ 1             ┆ 8:58               ┆ Sarah Strong made Jumper.       ┆ 2         ┆ 3         │
    │ 1             ┆ 8:36               ┆ Chloe Kitts made Jumper.        ┆ 2         ┆ 5         │
    │ 1             ┆ 8:13               ┆ Paige Bueckers made Jumper.     ┆ 4         ┆ 5         │
    │ 1             ┆ 7:24               ┆ Azzi Fudd made Jumper. Assiste… ┆ 6         ┆ 5         │
    └───────────────┴────────────────────┴─────────────────────────────────┴───────────┴───────────┘



## Other sources

**Bart Torvik's women's T-Rank.** barttorvik.com refuses most cloud servers, including the one that builds this page, so
run this from your own computer:

```python
wbb.bart_wbb_ratings(year=2026)
```

**stats.ncaa.org.** The `ncaa_wbb_*` functions read schedules, box scores, play-by-play and lineups from the NCAA's own
site, as [bigballR](https://github.com/jflancer/bigballR) does in R. The site blocks addresses that ask too often, so set
up a proxy first and keep the requests few. The NCAA's team ids come with the package:


```python
wbb.ncaa_wbb_team_ids().filter(pl.col("season") == "2025-26").head()
```




    shape: (5, 4)
    ┌────────────────────┬────────────┬────────┬─────────┐
    │ team               ┆ conference ┆ id     ┆ season  │
    │ ---                ┆ ---        ┆ ---    ┆ ---     │
    │ str                ┆ str        ┆ i64    ┆ str     │
    ╞════════════════════╪════════════╪════════╪═════════╡
    │ A&M-Corpus Christi ┆ Southland  ┆ 610016 ┆ 2025-26 │
    │ Abilene Christian  ┆ WAC        ┆ 610128 ┆ 2025-26 │
    │ Air Force          ┆ MWC        ┆ 609930 ┆ 2025-26 │
    │ Akron              ┆ MAC        ┆ 610133 ┆ 2025-26 │
    │ Alabama            ┆ SEC        ┆ 610143 ┆ 2025-26 │
    └────────────────────┴────────────┴────────┴─────────┘



```python
wbb.ncaa_wbb_game_pbp(game_id)  # one row per event
wbb.ncaa_wbb_lineups(game_id)  # one row per five-player stint
```

## Recipe: will a transfer's scoring come with her?

**The brief:** you recruit for a power-conference team. The transfer list is sorted by points per game, and the names at the
top come from smaller leagues. How much should you expect from them, and what else should you look at?

### 1. Get the data

Seven seasons of player box scores. The schedule says which conference each team was in.


```python
SEASONS = list(range(2020, 2027))
POWER = [2, 4, 7, 8, 21, 23]  # ACC, Big East, Big Ten, Big 12, Pac-12 (through 2024), SEC

schedule = wbb.load_wbb_schedule(SEASONS)
conference = (
    pl.concat(
        [
            schedule.select("season", team_id="home_id", conference="home_conference_id"),
            schedule.select("season", team_id="away_id", conference="away_conference_id"),
        ]
    )
    .drop_nulls()
    .group_by("season", "team_id")
    .agg(pl.col("conference").mode().first())
)

chances = pl.col("field_goals_attempted") + 0.44 * pl.col("free_throws_attempted") + pl.col("turnovers")
seasons = (
    wbb.load_wbb_player_boxscore(SEASONS)
    .filter(pl.col("minutes") > 0)
    .group_by("season", "athlete_id", "team_id")
    .agg(
        player=pl.col("athlete_display_name").first(),
        team=pl.col("team_short_display_name").first(),
        games=pl.len(),
        ppg=pl.col("points").mean(),
        per_chance=pl.col("points").sum() / chances.sum(),
    )
    .filter(pl.col("games") >= 15)
    .join(conference, on=["season", "team_id"])
    .with_columns(power=pl.col("conference").is_in(POWER))
)
seasons.shape
```




    (25602, 10)



`per_chance` is points for each chance she used: a shot, a trip to the free-throw line or a turnover.

### 2. The list you were handed

The top scorers of 2025-26 outside the power conferences:


```python
targets = seasons.filter((pl.col("season") == SEASON) & ~pl.col("power")).sort("ppg", descending=True)
targets.select("player", "team", pl.col("ppg").round(1), pl.col("per_chance").round(2)).head(10)
```




    shape: (10, 4)
    ┌──────────────────┬──────────────┬──────┬────────────┐
    │ player           ┆ team         ┆ ppg  ┆ per_chance │
    │ ---              ┆ ---          ┆ ---  ┆ ---        │
    │ str              ┆ str          ┆ f64  ┆ f64        │
    ╞══════════════════╪══════════════╪══════╪════════════╡
    │ Mia Nicastro     ┆ W Illinois   ┆ 24.1 ┆ 1.12       │
    │ Hannah Wickstrom ┆ UC Riverside ┆ 23.4 ┆ 1.01       │
    │ Adrianna Smith   ┆ Maine        ┆ 22.8 ┆ 0.9        │
    │ Brooklyn Meyer   ┆ S Dakota St  ┆ 22.6 ┆ 1.2        │
    │ Halli Poock      ┆ Murray St    ┆ 22.5 ┆ 0.99       │
    │ Maggie Doogan    ┆ Richmond     ┆ 21.1 ┆ 1.05       │
    │ Naomi White      ┆ N Arizona    ┆ 20.8 ┆ 0.88       │
    │ Madi Morson      ┆ C Michigan   ┆ 20.1 ┆ 0.97       │
    │ Taryn Barbot     ┆ Charleston   ┆ 20.1 ┆ 0.91       │
    │ Riley Weiss      ┆ Columbia     ┆ 20.1 ┆ 0.99       │
    └──────────────────┴──────────────┴──────┴────────────┘



### 3. What happened to the ones who moved up?

Find every player who scored at least 10 a game outside the power conferences and was on a power-conference team the next
season.


```python
next_year = seasons.filter(pl.col("power")).select(
    "athlete_id",
    season=pl.col("season") - 1,
    new_team="team",
    new_ppg="ppg",
    new_per_chance="per_chance",
)
moved = seasons.filter(~pl.col("power") & (pl.col("ppg") >= 10)).join(next_year, on=["season", "athlete_id"])
moved = moved.filter(pl.col("team") != pl.col("new_team"))
moved.select(
    players=pl.len(),
    before=pl.col("ppg").mean().round(1),
    after=pl.col("new_ppg").mean().round(1),
    still_in_double_figures=(100 * (pl.col("new_ppg") >= 10).mean()).round(),
)
```




    shape: (1, 4)
    ┌─────────┬────────┬───────┬─────────────────────────┐
    │ players ┆ before ┆ after ┆ still_in_double_figures │
    │ ---     ┆ ---    ┆ ---   ┆ ---                     │
    │ u32     ┆ f64    ┆ f64   ┆ f64                     │
    ╞═════════╪════════╪═══════╪═════════════════════════╡
    │ 237     ┆ 14.3   ┆ 7.9   ┆ 32.0                    │
    └─────────┴────────┴───────┴─────────────────────────┘



The average scorer went from 14 points a game to 8, and only about a third stayed in double figures. So the list is not a
forecast. It is not useless either, so check what each column tells you about the next season:


```python
pl.DataFrame(
    {
        "to predict": ["points per game", "points per chance"],
        "her points per game": [
            moved.select(pl.corr("ppg", "new_ppg")).item(),
            moved.select(pl.corr("ppg", "new_per_chance")).item(),
        ],
        "her points per chance": [
            moved.select(pl.corr("per_chance", "new_ppg")).item(),
            moved.select(pl.corr("per_chance", "new_per_chance")).item(),
        ],
    }
).with_columns(pl.selectors.float().round(2))
```




    shape: (2, 3)
    ┌───────────────────┬─────────────────────┬───────────────────────┐
    │ to predict        ┆ her points per game ┆ her points per chance │
    │ ---               ┆ ---                 ┆ ---                   │
    │ str               ┆ f64                 ┆ f64                   │
    ╞═══════════════════╪═════════════════════╪═══════════════════════╡
    │ points per game   ┆ 0.45                ┆ 0.12                  │
    │ points per chance ┆ 0.31                ┆ 0.44                  │
    └───────────────────┴─────────────────────┴───────────────────────┘



The two columns do different jobs. Points per game says something about how much she will score, and points per chance says
something about how well. Neither one can stand in for the other.

### 4. A rule, and a test of it

Fit a line on the players who moved after the seasons up to 2023, then use it on the players who moved later.


```python
import numpy as np

fit = moved.filter(pl.col("season") <= 2023)
test = moved.filter(pl.col("season") > 2023)
slope, start = np.polyfit(fit["ppg"], fit["new_ppg"], 1)
print(f"expected points = {start:.1f} + {slope:.2f} x points per game")

test.select(
    players=pl.len(),
    miss_if_you_expect_the_same=(pl.col("ppg") - pl.col("new_ppg")).abs().mean().round(1),
    miss_with_the_rule=(start + slope * pl.col("ppg") - pl.col("new_ppg")).abs().mean().round(1),
)
```

    expected points = -0.6 + 0.57 x points per game





    shape: (1, 3)
    ┌─────────┬─────────────────────────────┬────────────────────┐
    │ players ┆ miss_if_you_expect_the_same ┆ miss_with_the_rule │
    │ ---     ┆ ---                         ┆ ---                │
    │ u32     ┆ f64                         ┆ f64                │
    ╞═════════╪═════════════════════════════╪════════════════════╡
    │ 107     ┆ 6.1                         ┆ 3.3                │
    └─────────┴─────────────────────────────┴────────────────────┘



### 5. The chart


```python
fig, ax = plt.subplots(figsize=(7, 6))
ax.scatter(moved["ppg"], moved["new_ppg"], s=22, color="#4c78a8", alpha=0.6, linewidths=0)
line = np.array([10, moved["ppg"].max()])
ax.plot(line, line, color="grey", linestyle="--", linewidth=1)
ax.plot(line, start + slope * line, color="#b2182b", linewidth=2)
ax.text(18.2, 18.8, "same scoring", color="grey", ha="right")
ax.text(line[1], start + slope * line[1] + 0.5, "the rule", color="#b2182b", ha="right")
ax.set_xlabel("Points per game before the move")
ax.set_ylabel("Points per game in a power conference")
ax.set_title("Scorers who move up keep a little over half their points", loc="left")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](05_wbb_intro_files/05_wbb_intro_40_0.png)



Now the list again, with what to expect from each player in a power conference and how her scoring efficiency compares with
the other double-figure scorers outside those leagues:


```python
targets.filter(pl.col("ppg") >= 10).with_columns(
    expect=(start + slope * pl.col("ppg")).round(1),
    efficiency_percentile=(100 * pl.col("per_chance").rank() / pl.len()).round(),
).select("player", "team", pl.col("ppg").round(1), "expect", "efficiency_percentile").head(10)
```




    shape: (10, 5)
    ┌──────────────────┬──────────────┬──────┬────────┬───────────────────────┐
    │ player           ┆ team         ┆ ppg  ┆ expect ┆ efficiency_percentile │
    │ ---              ┆ ---          ┆ ---  ┆ ---    ┆ ---                   │
    │ str              ┆ str          ┆ f64  ┆ f64    ┆ f64                   │
    ╞══════════════════╪══════════════╪══════╪════════╪═══════════════════════╡
    │ Mia Nicastro     ┆ W Illinois   ┆ 24.1 ┆ 13.1   ┆ 99.0                  │
    │ Hannah Wickstrom ┆ UC Riverside ┆ 23.4 ┆ 12.8   ┆ 93.0                  │
    │ Adrianna Smith   ┆ Maine        ┆ 22.8 ┆ 12.4   ┆ 64.0                  │
    │ Brooklyn Meyer   ┆ S Dakota St  ┆ 22.6 ┆ 12.2   ┆ 100.0                 │
    │ Halli Poock      ┆ Murray St    ┆ 22.5 ┆ 12.2   ┆ 88.0                  │
    │ Maggie Doogan    ┆ Richmond     ┆ 21.1 ┆ 11.4   ┆ 96.0                  │
    │ Naomi White      ┆ N Arizona    ┆ 20.8 ┆ 11.3   ┆ 54.0                  │
    │ Madi Morson      ┆ C Michigan   ┆ 20.1 ┆ 10.9   ┆ 85.0                  │
    │ Taryn Barbot     ┆ Charleston   ┆ 20.1 ┆ 10.9   ┆ 64.0                  │
    │ Riley Weiss      ┆ Columbia     ┆ 20.1 ┆ 10.8   ┆ 88.0                  │
    └──────────────────┴──────────────┴──────┴────────┴───────────────────────┘



**The answer:** take a little over half of what she scored. Of 235 double-figure scorers who moved up, 32% were still in
double figures a year later. The rule misses by about 3 points a game, against 6 if you expect the same scoring. Then use
points per chance to choose between players with similar totals: Brooklyn Meyer and Adrianna Smith both scored nearly 23 a
game, but Meyer did it on far fewer chances.

Three caveats. The rule only covers players who moved and then played at least 15 games, so it leaves out those who never got
on the floor. Few of them had scored more than 20 a game, so treat the top of the list with care. And the box scores do not
say who has used up their eligibility. The same code works for the men with
[`load_mbb_player_boxscore`](../mbb/reference/loaders/player.md#load_mbb_player_boxscore) and
[`load_mbb_schedule`](../mbb/reference/loaders/schedule.md#load_mbb_schedule).

## Where to next

- The [men's college tour](06_mbb_intro.md) and the [WNBA tour](08_wnba_intro.md) use the same function names.
- Every women's college function: [release files](../wbb/reference/loaders.md), [ESPN](../wbb/reference/site.md),
  [everything else](../wbb/reference/additional.md).
- In R, use [wehoop](https://wehoop.sportsdataverse.org).
