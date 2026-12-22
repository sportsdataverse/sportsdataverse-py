---
title: Public ratings and fantasy tutorial
description: "Two things people argue about with friends: who is best, and who to start."
sidebar_label: Public ratings and fantasy
sidebar_position: 31
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/31_ratings_and_fantasy_intro.ipynb
---

# 📈 Public ratings and fantasy football

> This page is the executed notebook [`31_ratings_and_fantasy_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/31_ratings_and_fantasy_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/31_ratings_and_fantasy_intro.ipynb) to run it yourself.

Two things people argue about with friends: who is best, and who to start. This page has the ratings SportsDataverse publishes for
NBA players and college teams, and the player lists and waiver-wire trends of [Sleeper](https://sleeper.com), a fantasy football app. No key
needed.

The page ends with a [recipe](#recipe-everyone-is-adding-this-player-should-you): a player nobody owned just scored 20. Is it real?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| NBA player ratings, since 1996-97 | [`load_nba_player_impact`](../nba/reference/loaders/player.md#load_nba_player_impact) |
| College basketball team ratings, since 2005-06 | [`load_mbb_ratings`](../mbb/reference/loaders/other.md#load_mbb_ratings), [`load_wbb_ratings`](../wbb/reference/loaders/other.md#load_wbb_ratings) |
| Every NFL player, with injuries and depth chart spots | [`sleeper_players`](../nfl/reference/sleeper/other.md#sleeper_players) |
| Who people are adding right now | [`sleeper_trending_adds`](../nfl/reference/sleeper/other.md#sleeper_trending_adds) |
| Your own Sleeper league | [`sleeper_league`](../nfl/reference/sleeper/other.md#sleeper_league), [`sleeper_rosters`](../nfl/reference/sleeper/other.md#sleeper_rosters), [`sleeper_matchups`](../nfl/reference/sleeper/other.md#sleeper_matchups) |
| Weekly NFL stats, with fantasy points | [`load_nfl_player_stats`](../nfl/reference/additional/nflverse-data-releases-2.md#load_nfl_player_stats) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import mbb, nba, nfl

SEASON = 2025
```

## NBA player ratings

One row per player and season. `bpm` rates a player from the box score. `adj_rapm` never looks at the box score: it asks how the
score moved while the player was on the floor, allowing for the other nine. Both are points per 100 possessions better than an average
player:


```python
impact = nba.load_nba_player_impact([2026]).filter(
    (pl.col("season_type") == "Regular Season") & (pl.col("min") >= 1500)
)
ratings = impact.select("player_name", "team_abbreviation", pl.col("bpm", "adj_rapm").round(1))
ratings.sort("bpm", descending=True).head(8)
```




    shape: (8, 4)
    ┌─────────────────────────┬───────────────────┬──────┬──────────┐
    │ player_name             ┆ team_abbreviation ┆ bpm  ┆ adj_rapm │
    │ ---                     ┆ ---               ┆ ---  ┆ ---      │
    │ str                     ┆ str               ┆ f64  ┆ f64      │
    ╞═════════════════════════╪═══════════════════╪══════╪══════════╡
    │ Nikola Jokić            ┆ DEN               ┆ 14.0 ┆ 4.5      │
    │ Shai Gilgeous-Alexander ┆ OKC               ┆ 11.1 ┆ 6.1      │
    │ Luka Dončić             ┆ LAL               ┆ 8.3  ┆ 2.2      │
    │ Victor Wembanyama       ┆ SAS               ┆ 7.9  ┆ 6.0      │
    │ Cade Cunningham         ┆ DET               ┆ 6.6  ┆ 3.8      │
    │ Kawhi Leonard           ┆ LAC               ┆ 5.8  ┆ 5.3      │
    │ Tyrese Maxey            ┆ PHI               ┆ 5.7  ┆ 2.0      │
    │ James Harden            ┆ LAC               ┆ 5.2  ┆ 0.2      │
    └─────────────────────────┴───────────────────┴──────┴──────────┘



Players the box score misses, because what they do has no column:


```python
ratings.with_columns(hidden=(pl.col("adj_rapm") - pl.col("bpm")).round(1)).sort("hidden", descending=True).head(5)
```




    shape: (5, 5)
    ┌────────────────┬───────────────────┬──────┬──────────┬────────┐
    │ player_name    ┆ team_abbreviation ┆ bpm  ┆ adj_rapm ┆ hidden │
    │ ---            ┆ ---               ┆ ---  ┆ ---      ┆ ---    │
    │ str            ┆ str               ┆ f64  ┆ f64      ┆ f64    │
    ╞════════════════╪═══════════════════╪══════╪══════════╪════════╡
    │ Nique Clifford ┆ SAC               ┆ -5.0 ┆ 0.9      ┆ 5.9    │
    │ Marcus Smart   ┆ LAL               ┆ -2.1 ┆ 3.7      ┆ 5.8    │
    │ Herbert Jones  ┆ NOP               ┆ -3.3 ┆ 1.7      ┆ 5.0    │
    │ Cedric Coward  ┆ MEM               ┆ -1.4 ┆ 2.4      ┆ 3.8    │
    │ Dillon Brooks  ┆ PHX               ┆ -4.0 ┆ -0.5     ┆ 3.5    │
    └────────────────┴───────────────────┴──────┴──────────┴────────┘



## College basketball ratings

[Torvik](https://barttorvik.com) and KenPom made these famous: points scored and allowed per 100 possessions, adjusted for who
you played. [`load_mbb_ratings`](../mbb/reference/loaders/other.md#load_mbb_ratings) has the same idea for every Division I men's team. The ids are ESPN's, so names come
from a second file:


```python
teams = mbb.load_mbb_team_boxscore([2026]).select("team_id", "team_display_name").unique("team_id")
college = mbb.load_mbb_ratings([2026]).with_columns(pl.col("team_id").cast(pl.Int64))
college.join(teams.with_columns(pl.col("team_id").cast(pl.Int64)), on="team_id").sort("rank").select(
    "rank", "team_display_name", pl.col("adj_o", "adj_d", "adj_em", "adj_tempo").round(1)
).head(8)
```




    shape: (8, 6)
    ┌──────┬──────────────────────────┬───────┬───────┬────────┬───────────┐
    │ rank ┆ team_display_name        ┆ adj_o ┆ adj_d ┆ adj_em ┆ adj_tempo │
    │ ---  ┆ ---                      ┆ ---   ┆ ---   ┆ ---    ┆ ---       │
    │ i64  ┆ str                      ┆ f64   ┆ f64   ┆ f64    ┆ f64       │
    ╞══════╪══════════════════════════╪═══════╪═══════╪════════╪═══════════╡
    │ 1    ┆ Michigan Wolverines      ┆ 132.9 ┆ 85.5  ┆ 47.4   ┆ 71.6      │
    │ 2    ┆ Duke Blue Devils         ┆ 131.9 ┆ 86.5  ┆ 45.4   ┆ 66.3      │
    │ 3    ┆ Arizona Wildcats         ┆ 130.2 ┆ 86.8  ┆ 43.4   ┆ 70.5      │
    │ 4    ┆ Illinois Fighting Illini ┆ 134.5 ┆ 93.7  ┆ 40.8   ┆ 66.1      │
    │ 5    ┆ Florida Gators           ┆ 129.5 ┆ 89.2  ┆ 40.4   ┆ 70.7      │
    │ 6    ┆ Houston Cougars          ┆ 127.4 ┆ 87.1  ┆ 40.2   ┆ 63.8      │
    │ 7    ┆ Iowa State Cyclones      ┆ 128.1 ┆ 89.1  ┆ 39.0   ┆ 67.9      │
    │ 8    ┆ Purdue Boilermakers      ┆ 134.8 ┆ 96.9  ┆ 37.9   ┆ 65.0      │
    └──────┴──────────────────────────┴───────┴───────┴────────┴───────────┘



`adj_o` is offense, `adj_d` is defense (lower is better), and `adj_em` is the difference: how many points better than an
average team over 100 possessions.

## Sleeper's player list

About 12,000 players, one row each, with ids that match the other NFL files on this site:


```python
players = nfl.sleeper_players()
print(players.shape)
players.filter(pl.col("injury_status").is_not_null() & pl.col("search_rank").is_not_null()).sort("search_rank").select(
    "full_name", "position", "team", "injury_status", "injury_body_part"
).head()
```

    (12229, 110)





    shape: (5, 5)
    ┌───────────────────┬──────────┬──────┬───────────────┬──────────────────┐
    │ full_name         ┆ position ┆ team ┆ injury_status ┆ injury_body_part │
    │ ---               ┆ ---      ┆ ---  ┆ ---           ┆ ---              │
    │ str               ┆ str      ┆ str  ┆ str           ┆ str              │
    ╞═══════════════════╪══════════╪══════╪═══════════════╪══════════════════╡
    │ Bijan Robinson    ┆ RB       ┆ ATL  ┆ Questionable  ┆ Knee             │
    │ Puka Nacua        ┆ WR       ┆ LAR  ┆ IR            ┆ Knee - MCL       │
    │ Amon-Ra St. Brown ┆ WR       ┆ DET  ┆ Out           ┆ Ribs             │
    │ De'Von Achane     ┆ RB       ┆ MIA  ┆ IR            ┆ Knee - ACL       │
    │ Saquon Barkley    ┆ RB       ┆ PHI  ┆ Out           ┆ Shoulder         │
    └───────────────────┴──────────┴──────┴───────────────┴──────────────────┘



Who managers picked up in the last 24 hours:


```python
trending = nfl.sleeper_trending_adds(limit=50).join(players, on="player_id").sort("count", descending=True)
trending.select("full_name", "position", "team", "count").head(8)
```




    shape: (8, 4)
    ┌────────────────────┬──────────┬──────┬────────┐
    │ full_name          ┆ position ┆ team ┆ count  │
    │ ---                ┆ ---      ┆ ---  ┆ ---    │
    │ str                ┆ str      ┆ str  ┆ i64    │
    ╞════════════════════╪══════════╪══════╪════════╡
    │ Emanuel Wilson     ┆ RB       ┆ SEA  ┆ 431982 │
    │ Brian Robinson Jr. ┆ RB       ┆ ATL  ┆ 208902 │
    │ null               ┆ DEF      ┆ NO   ┆ 161050 │
    │ Elic Ayomanor      ┆ WR       ┆ TEN  ┆ 129960 │
    │ Tommy Tremble      ┆ TE       ┆ CAR  ┆ 129332 │
    │ Fernando Mendoza   ┆ QB       ┆ LV   ┆ 127944 │
    │ Will Howard        ┆ QB       ┆ PIT  ┆ 111025 │
    │ Gunnar Helm        ┆ TE       ┆ TEN  ┆ 109935 │
    └────────────────────┴──────────┴──────┴────────┘



## Recipe: Everyone is adding this player. Should you?

**The brief:** a player nobody owned scores 20 points on Sunday and is the most added player in the app by Monday. Some of them
are starters from then on. Most vanish again. How do you tell which one this is?

### 1. Find the past surprises

Eleven seasons of weekly stats, for running backs, receivers and tight ends. `fantasy_points_ppr` is the common scoring with a point per
catch. A chance is a carry or a throw their way. A surprise is 15 points or more
from someone who had averaged under 8:


```python
weeks = nfl.load_nfl_player_stats(range(SEASON - 10, SEASON + 1)).filter(
    (pl.col("season_type") == "REG") & pl.col("position").is_in(["RB", "WR", "TE"])
)
one = ["player_id", "season"]
weeks = (
    weeks.select(
        *one,
        "player_display_name",
        "position",
        "week",
        points=pl.col("fantasy_points_ppr"),
        chances=pl.col("carries").fill_null(0) + pl.col("targets").fill_null(0),
        touchdowns=pl.col("rushing_tds").fill_null(0) + pl.col("receiving_tds").fill_null(0),
    )
    .sort(*one, "week")
    .with_columns(games_before=pl.int_range(pl.len()).over(one), total=pl.col("points").cum_sum().over(one))
    .with_columns(average_before=(pl.col("total") - pl.col("points")) / pl.col("games_before"))
)
surprises = weeks.filter(
    (pl.col("games_before") >= 3) & (pl.col("average_before") < 8) & (pl.col("points") >= 15) & (pl.col("week") <= 13)
)
print(surprises.height, "surprises")
surprises.filter(pl.col("season") == SEASON).sort("points", descending=True).select(
    "player_display_name", "week", "average_before", "points", "chances", "touchdowns"
).head()
```

    808 surprises





    shape: (5, 6)
    ┌─────────────────────┬──────┬────────────────┬────────┬─────────┬────────────┐
    │ player_display_name ┆ week ┆ average_before ┆ points ┆ chances ┆ touchdowns │
    │ ---                 ┆ ---  ┆ ---            ┆ ---    ┆ ---     ┆ ---        │
    │ str                 ┆ i32  ┆ f64            ┆ f64    ┆ i32     ┆ i32        │
    ╞═════════════════════╪══════╪════════════════╪════════╪═════════╪════════════╡
    │ Sean Tucker         ┆ 11   ┆ 4.916667       ┆ 34.0   ┆ 21      ┆ 3          │
    │ Michael Wilson      ┆ 11   ┆ 5.677778       ┆ 33.5   ┆ 18      ┆ 0          │
    │ Rico Dowdle         ┆ 5    ┆ 5.325          ┆ 32.4   ┆ 27      ┆ 1          │
    │ Kenny Gainwell      ┆ 4    ┆ 7.166667       ┆ 31.4   ┆ 25      ┆ 2          │
    │ Colston Loveland    ┆ 9    ┆ 3.766667       ┆ 29.8   ┆ 7       ┆ 2          │
    └─────────────────────┴──────┴────────────────┴────────┴─────────┴────────────┘



### 2. See what they did next

Average their games over the next four weeks, and ask what in the big week hinted at it. A correlation of 0 means no hint at all:


```python
later = weeks.select(*one, later_week="week", later_points="points")
after = (
    surprises.join(later, on=one)
    .filter(pl.col("later_week").is_between(pl.col("week") + 1, pl.col("week") + 4))
    .group_by(*one, "week")
    .agg(next_four=pl.col("later_points").mean())
)
surprises = surprises.join(after, on=[*one, "week"])
print(f"{surprises['points'].mean():.1f} points in the big week, {surprises['next_four'].mean():.1f} a game after it")
surprises.select(
    big_week_points=pl.corr("points", "next_four").round(2),
    touchdowns=pl.corr("touchdowns", "next_four").round(2),
    chances=pl.corr("chances", "next_four").round(2),
)
```

    19.7 points in the big week, 8.9 a game after it





    shape: (1, 3)
    ┌─────────────────┬────────────┬─────────┐
    │ big_week_points ┆ touchdowns ┆ chances │
    │ ---             ┆ ---        ┆ ---     │
    │ f64             ┆ f64        ┆ f64     │
    ╞═════════════════╪════════════╪═════════╡
    │ 0.16            ┆ -0.04      ┆ 0.27    │
    └─────────────────┴────────────┴─────────┘



Big weeks fade: 20 points becomes 9. Touchdowns, the reason most people noticed, say nothing about what comes next. The number of
chances says the most. None of the three is a strong hint, so expect to be wrong often.

### 3. Turn it into a rule


```python
surprises = surprises.with_columns(
    group=pl.when(pl.col("chances") <= 5)
    .then(pl.lit("5 or fewer"))
    .when(pl.col("chances") <= 10)
    .then(pl.lit("6 to 10"))
    .when(pl.col("chances") <= 15)
    .then(pl.lit("11 to 15"))
    .otherwise(pl.lit("16 or more")),
    recent=pl.col("season") > SEASON - 5,
)


def outcome(data):
    return data.agg(
        players=pl.len(),
        big_week=pl.col("points").mean().round(1),
        next_four=pl.col("next_four").mean().round(1),
        still_useful=(pl.col("next_four") >= 10).mean().round(2),
        fewest=pl.col("chances").min(),
    ).sort("fewest")


outcome(surprises.group_by("group")).drop("fewest")
```




    shape: (4, 5)
    ┌────────────┬─────────┬──────────┬───────────┬──────────────┐
    │ group      ┆ players ┆ big_week ┆ next_four ┆ still_useful │
    │ ---        ┆ ---     ┆ ---      ┆ ---       ┆ ---          │
    │ str        ┆ u32     ┆ f64      ┆ f64       ┆ f64          │
    ╞════════════╪═════════╪══════════╪═══════════╪══════════════╡
    │ 5 or fewer ┆ 158     ┆ 18.2     ┆ 7.3       ┆ 0.22         │
    │ 6 to 10    ┆ 344     ┆ 19.2     ┆ 8.4       ┆ 0.32         │
    │ 11 to 15   ┆ 134     ┆ 20.2     ┆ 9.9       ┆ 0.41         │
    │ 16 or more ┆ 162     ┆ 21.6     ┆ 10.7      ┆ 0.56         │
    └────────────┴─────────┴──────────┴───────────┴──────────────┘



`still_useful` is the share who averaged 10 points or more, about what you need from a last starter. Check that it isn't one lucky
stretch by splitting the years:


```python
outcome(surprises.group_by("group", "recent")).select("group", "recent", "players", "next_four", "still_useful")
```




    shape: (8, 5)
    ┌────────────┬────────┬─────────┬───────────┬──────────────┐
    │ group      ┆ recent ┆ players ┆ next_four ┆ still_useful │
    │ ---        ┆ ---    ┆ ---     ┆ ---       ┆ ---          │
    │ str        ┆ bool   ┆ u32     ┆ f64       ┆ f64          │
    ╞════════════╪════════╪═════════╪═══════════╪══════════════╡
    │ 5 or fewer ┆ false  ┆ 89      ┆ 7.4       ┆ 0.22         │
    │ 5 or fewer ┆ true   ┆ 69      ┆ 7.2       ┆ 0.22         │
    │ 6 to 10    ┆ true   ┆ 170     ┆ 8.3       ┆ 0.35         │
    │ 6 to 10    ┆ false  ┆ 174     ┆ 8.4       ┆ 0.3          │
    │ 11 to 15   ┆ false  ┆ 80      ┆ 10.3      ┆ 0.48         │
    │ 11 to 15   ┆ true   ┆ 54      ┆ 9.2       ┆ 0.31         │
    │ 16 or more ┆ true   ┆ 61      ┆ 10.2      ┆ 0.57         │
    │ 16 or more ┆ false  ┆ 101     ┆ 11.0      ┆ 0.54         │
    └────────────┴────────┴─────────┴───────────┴──────────────┘



The two ends hold up in both halves: about 22% after a week with 5 chances or fewer, and about 55% after 16 or more. The middle
moves around, so treat it as a maybe.

### 4. The chart


```python
rule = outcome(surprises.group_by("group"))
fig, ax = plt.subplots(figsize=(8, 4))
bars = ax.bar(rule["group"], 100 * rule["still_useful"], color=["#b8b8b8", "#b8b8b8", "#b8b8b8", "#1f6f8b"])
ax.bar_label(bars, fmt="%.0f%%", padding=3)
ax.set_ylim(0, 65)
ax.set_xlabel("carries and targets in the big week")
ax.set_ylabel("averaged 10+ points after (%)")
ax.set_title("Add the player who got the ball, not the one who got lucky", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](31_ratings_and_fantasy_intro_files/31_ratings_and_fantasy_intro_25_0.png)



### 5. Ask it about this week

Take Sleeper's most added players and look up their last game. [`load_nfl_ff_playerids`](../nfl/reference/additional/nflverse-data-releases-2.md#load_nfl_ff_playerids) matches Sleeper's player ids to the
ids in the NFL stats:


```python
now = nfl.load_nfl_player_stats([nfl.get_current_nfl_season()]).sort("week")
latest = now.group_by("player_id").agg(
    week=pl.col("week").last(),
    points=pl.col("fantasy_points_ppr").last(),
    chances=(pl.col("carries").fill_null(0) + pl.col("targets").fill_null(0)).last(),
)
ids = nfl.load_nfl_ff_playerids().select(player_id="sleeper_id", nfl_id="gsis_id").drop_nulls()
adds = trending.filter(pl.col("position").is_in(["RB", "WR", "TE"])).join(ids, on="player_id")
adds.join(latest, left_on="nfl_id", right_on="player_id").sort("count", descending=True).select(
    "full_name", "position", "team", "count", "week", "points", "chances"
).head(8)
```




    shape: (8, 7)
    ┌────────────────────┬──────────┬──────┬────────┬──────┬────────┬─────────┐
    │ full_name          ┆ position ┆ team ┆ count  ┆ week ┆ points ┆ chances │
    │ ---                ┆ ---      ┆ ---  ┆ ---    ┆ ---  ┆ ---    ┆ ---     │
    │ str                ┆ str      ┆ str  ┆ i64    ┆ i32  ┆ f64    ┆ i32     │
    ╞════════════════════╪══════════╪══════╪════════╪══════╪════════╪═════════╡
    │ Emanuel Wilson     ┆ RB       ┆ SEA  ┆ 431982 ┆ 15   ┆ 11.6   ┆ 13      │
    │ Brian Robinson Jr. ┆ RB       ┆ ATL  ┆ 208902 ┆ 15   ┆ 6.8    ┆ 14      │
    │ Elic Ayomanor      ┆ WR       ┆ TEN  ┆ 129960 ┆ 15   ┆ 19.0   ┆ 6       │
    │ Tommy Tremble      ┆ TE       ┆ CAR  ┆ 129332 ┆ 15   ┆ 17.0   ┆ 7       │
    │ Gunnar Helm        ┆ TE       ┆ TEN  ┆ 109935 ┆ 15   ┆ 15.6   ┆ 7       │
    │ Jordan Addison     ┆ WR       ┆ MIN  ┆ 55269  ┆ 15   ┆ 23.6   ┆ 10      │
    │ Pat Bryant         ┆ WR       ┆ DEN  ┆ 48704  ┆ 15   ┆ 21.4   ┆ 9       │
    │ Quentin Johnston   ┆ WR       ┆ LAC  ┆ 39963  ┆ 15   ┆ 12.2   ┆ 9       │
    └────────────────────┴──────────┴──────┴────────┴──────┴────────┴─────────┘



**The answer:** look at the carries and targets, not the points. After 16 or more chances, a surprise player kept averaging 10 points
56% of the time. After 5 or fewer, 22%. Scoring twice on four touches is a story about last week.

Chances usually come from an injury ahead of them, so check who is due back: [`sleeper_players`](../nfl/reference/sleeper/other.md#sleeper_players) has `injury_status` and
`depth_chart_order`. The averages here only count games the player got into, so someone who was benched outright looks a little better
than they were. And this is one common scoring system. If yours has no point per catch, use `fantasy_points` and lower the bar.

## Where to next

- [NFL](03_nfl_intro.md): play-by-play, standings and injuries.
- [ESPN fantasy leagues](20_espn_fantasy_intro.md): read your own league from ESPN.
- [Injury reports](32_injuries_weather_intro.md): what Questionable means in the NBA.
- [Men's college basketball](06_mbb_intro.md): the games behind the ratings.
