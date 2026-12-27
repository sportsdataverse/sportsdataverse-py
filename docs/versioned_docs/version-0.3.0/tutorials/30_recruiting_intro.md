---
title: College recruiting tutorial
description: "Team rankings, high school players, the transfer portal and expert predictions from 247Sports. No key needed."
sidebar_label: College recruiting
sidebar_position: 30
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/30_recruiting_intro.ipynb
---

# 🎓 College recruiting

> This page is the executed notebook [`30_recruiting_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/30_recruiting_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/30_recruiting_intro.ipynb) to run it yourself.

Team rankings, high school players, the transfer portal and expert predictions from [247Sports](https://247sports.com). No key needed.

The page ends with a [recipe](#recipe-which-teams-win-more-than-their-recruits-say): stars on paper against wins on the field.

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| A year's team rankings | [`sports247_composite_team_ranking_feed`](../cfb/reference/sports247.md#sports247_composite_team_ranking_feed) |
| High school players | [`sports247_recruits`](../cfb/reference/sports247.md#sports247_recruits) |
| Players in the transfer portal | [`sports247_transfer_portal_player_feed`](../cfb/reference/sports247.md#sports247_transfer_portal_player_feed) |
| Where experts think a player will go | [`sports247_target_predictions`](../cfb/reference/sports247.md#sports247_target_predictions) |

The year is the class: players who sign in the winter of 2025-26 are the class of 2026. `sport_key=1` is football, the
default, and `sport_key=2` is men's basketball.


```python
import matplotlib.pyplot as plt
import numpy as np
import polars as pl
from sportsdataverse import cfb

SEASON = 2026
```

## The best classes

The composite rating blends the big recruiting services into one number:


```python
cfb.sports247_composite_team_ranking_feed(year=SEASON, page_size=200).sort("composite_rating", descending=True).select(
    "name", "composite_rating", "composite_five_stars", "composite_four_stars"
).head(8)
```




    shape: (8, 4)
    ┌────────────┬──────────────────┬──────────────────────┬──────────────────────┐
    │ name       ┆ composite_rating ┆ composite_five_stars ┆ composite_four_stars │
    │ ---        ┆ ---              ┆ ---                  ┆ ---                  │
    │ str        ┆ f64              ┆ i64                  ┆ i64                  │
    ╞════════════╪══════════════════╪══════════════════════╪══════════════════════╡
    │ USC        ┆ 310.67           ┆ 3                    ┆ 19                   │
    │ Alabama    ┆ 303.79           ┆ 4                    ┆ 11                   │
    │ Oregon     ┆ 303.22           ┆ 4                    ┆ 14                   │
    │ Ohio State ┆ 301.23           ┆ 3                    ┆ 15                   │
    │ Notre Dame ┆ 299.28           ┆ 4                    ┆ 20                   │
    │ Texas      ┆ 298.38           ┆ 4                    ┆ 13                   │
    │ Georgia    ┆ 292.14           ┆ 1                    ┆ 22                   │
    │ Tennessee  ┆ 290.74           ┆ 2                    ┆ 14                   │
    └────────────┴──────────────────┴──────────────────────┴──────────────────────┘



The same call for men's basketball:


```python
cfb.sports247_composite_team_ranking_feed(year=SEASON, sport_key=2, page_size=50).sort("composite_overall_rank").select(
    "name", "composite_overall_rank", "composite_rating"
).head(5)
```




    shape: (5, 3)
    ┌──────────┬────────────────────────┬──────────────────┐
    │ name     ┆ composite_overall_rank ┆ composite_rating │
    │ ---      ┆ ---                    ┆ ---              │
    │ str      ┆ i64                    ┆ f64              │
    ╞══════════╪════════════════════════╪══════════════════╡
    │ Arkansas ┆ 1                      ┆ 70.43            │
    │ Duke     ┆ 2                      ┆ 70.15            │
    │ Kansas   ┆ 3                      ┆ 68.98            │
    │ Texas    ┆ 4                      ┆ 68.67            │
    │ Michigan ┆ 5                      ┆ 68.54            │
    └──────────┴────────────────────────┴──────────────────┘



## The transfer portal

The top players who changed schools, and where they went:


```python
cfb.sports247_transfer_portal_player_feed(year=SEASON, page_size=100).sort("group_rank").select(
    "full_name", "position_abbr", "current_institution", "target_institution", "star_rating"
).head(8)
```




    shape: (8, 5)
    ┌───────────────────────┬───────────────┬─────────────────────┬────────────────────┬─────────────┐
    │ full_name             ┆ position_abbr ┆ current_institution ┆ target_institution ┆ star_rating │
    │ ---                   ┆ ---           ┆ ---                 ┆ ---                ┆ ---         │
    │ str                   ┆ str           ┆ str                 ┆ str                ┆ i64         │
    ╞═══════════════════════╪═══════════════╪═════════════════════╪════════════════════╪═════════════╡
    │ Sam Leavitt           ┆ QB            ┆ AZST                ┆ LSU                ┆ 5           │
    │ Cam Coleman           ┆ WR            ┆ AUB                 ┆ TEX                ┆ 5           │
    │ Jordan Seaton         ┆ OT            ┆ COL                 ┆ LSU                ┆ 5           │
    │ Drew Mestemaker       ┆ QB            ┆ NTEX                ┆ OKST               ┆ 5           │
    │ Jacarrius Peak        ┆ OT            ┆ NCST                ┆ SCAR               ┆ 5           │
    │ Princewill Umanmielen ┆ Edge          ┆ MISS                ┆ LSU                ┆ 5           │
    │ Lance Heard           ┆ OT            ┆ TENN                ┆ KY                 ┆ 4           │
    │ Damon Wilson II       ┆ Edge          ┆ MIZZ                ┆ MIA                ┆ 4           │
    └───────────────────────┴───────────────┴─────────────────────┴────────────────────┴─────────────┘



## Expert predictions

Before a player signs, 247Sports writers predict where they'll go. `site_key` is a school's page on the site, and `24` is Penn State.
Each prediction carries the writer's record:


```python
picks = cfb.sports247_target_predictions(site_key=24, year=SEASON + 1)
picks.with_columns(
    record=(100 * pl.col("expert_yearly_total_correct") / pl.col("expert_yearly_total_made")).round(1)
).select("player_name", "position", "prediction", "expert_name", "record").head(6)
```




    shape: (3, 5)
    ┌────────────────┬──────────┬────────────┬─────────────────┬────────┐
    │ player_name    ┆ position ┆ prediction ┆ expert_name     ┆ record │
    │ ---            ┆ ---      ┆ ---        ┆ ---             ┆ ---    │
    │ str            ┆ str      ┆ str        ┆ str             ┆ f64    │
    ╞════════════════╪══════════╪════════════╪═════════════════╪════════╡
    │ Mekhi Paschall ┆ CB       ┆ PSU        ┆ Brian Dohn      ┆ 91.9   │
    │ Mekhi Paschall ┆ CB       ┆ PSU        ┆ Tyler Calvaruso ┆ 89.8   │
    │ Josiah Pouncy  ┆ LB       ┆ PSU        ┆ Brian Dohn      ┆ 91.9   │
    └────────────────┴──────────┴────────────┴─────────────────┴────────┘



## Recipe: Which teams win more than their recruits say?

**The brief:** you're an athletic director hiring a coach. Winning with the best recruits in the country proves little. You want
someone who wins with less. How much of winning is just talent, and who beats it year after year?

### 1. Measure talent

A roster is mostly four classes of recruits, so average a team's last four class ratings:


```python
FIRST = 2014
classes = pl.concat(
    cfb.sports247_composite_team_ranking_feed(year=year, page_size=200).select(
        team="name", year=pl.lit(year), rating=pl.col("composite_rating").cast(pl.Float64)
    )
    for year in range(FIRST - 3, SEASON + 1)
)
talent = (
    pl.concat(classes.with_columns(season=pl.col("year") + wait) for wait in range(4))
    .group_by("season", "team")
    .agg(talent=pl.col("rating").mean(), classes=pl.len())
    .filter(pl.col("classes") == 4)
)
talent.filter(pl.col("season") == SEASON).sort("talent", descending=True).head()
```




    shape: (5, 4)
    ┌────────┬────────────┬──────────┬─────────┐
    │ season ┆ team       ┆ talent   ┆ classes │
    │ ---    ┆ ---        ┆ ---      ┆ ---     │
    │ i32    ┆ str        ┆ f64      ┆ u32     │
    ╞════════╪════════════╪══════════╪═════════╡
    │ 2026   ┆ Alabama    ┆ 310.2325 ┆ 4       │
    │ 2026   ┆ Georgia    ┆ 307.4575 ┆ 4       │
    │ 2026   ┆ Texas      ┆ 300.965  ┆ 4       │
    │ 2026   ┆ Ohio State ┆ 294.6925 ┆ 4       │
    │ 2026   ┆ Oregon     ┆ 291.76   ┆ 4       │
    └────────┴────────────┴──────────┴─────────┘



### 2. Measure winning, fairly

Beating weak opponents says little, so use only games between teams of the same major conference. A 40-point win is not twice as good
as a 20-point one, so count nothing past 28:


```python
MAJOR = ["SEC", "Big Ten", "Big 12", "ACC", "Pac-12"]
schedule = cfb.load_cfb_schedule(list(range(FIRST, SEASON + 1))).filter(
    (pl.col("completed") == True)
    & (pl.col("conference_game") == True)
    & pl.col("home_conference").is_in(MAJOR)
    & ~((pl.col("home_conference") == "Pac-12") & (pl.col("season") > 2023))
)
margin = (pl.col("home_points") - pl.col("away_points")).cast(pl.Float64).clip(-28, 28)
sides = pl.concat(
    [
        schedule.select("season", team="home_team", conference="home_conference", margin=margin),
        schedule.select("season", team="away_team", conference="away_conference", margin=-margin),
    ]
)
results = (
    sides.group_by("season", "team", "conference")
    .agg(games=pl.len(), margin=pl.col("margin").mean(), wins=(pl.col("margin") > 0).sum())
    .filter(pl.col("games") >= 6)
)
teams = results.join(talent.select("season", "team", "talent"), on=["season", "team"])
print(results.height, "team seasons,", teams.height, "with a talent rating")
```

    838 team seasons, 838 with a talent rating


The Pac-12 stops after 2023, when most of its teams left.

### 3. How much does talent explain?

Compare each team with its own conference that year, since that's who it plays:


```python
group = ["season", "conference"]
teams = teams.with_columns(edge=pl.col("talent") - pl.col("talent").mean().over(group))
slope, start = np.polyfit(teams["edge"], teams["margin"], 1)
link = teams.select(pl.corr("edge", "margin")).item()
print(f"correlation {link:.2f}, so talent explains {100 * link**2:.0f}% of the differences")
print(f"50 rating points more than your conference is worth {50 * slope:.1f} points a game")
teams = teams.with_columns(expected=start + slope * pl.col("edge")).with_columns(
    beat_talent=pl.col("margin") - pl.col("expected")
)
```

    correlation 0.50, so talent explains 25% of the differences
    50 rating points more than your conference is worth 7.2 points a game


So talent matters, and most of the story is something else: coaching, transfers, injuries, luck.

### 4. Is beating your talent a skill?

If it were luck, one year would say nothing about the next:


```python
following = teams.select("team", pl.col("season") - 1, next_year="beat_talent")
pairs = teams.join(following, on=["team", "season"])
print(pairs.height, "pairs, correlation", round(pairs.select(pl.corr("beat_talent", "next_year")).item(), 2))
```

    760 pairs, correlation 0.35


A correlation of 0.35 is real but modest: roughly a third of what a team did beyond its talent shows up again next year. One great season
isn't enough to hire on, so average the last five:


```python
five = (
    teams.filter(pl.col("season") > SEASON - 5)
    .group_by("team")
    .agg(
        seasons=pl.len(),
        talent=pl.col("talent").mean().round(0),
        margin=pl.col("margin").mean().round(1),
        beat_talent=pl.col("beat_talent").mean().round(1),
    )
    .filter(pl.col("seasons") >= 3)
    .sort("beat_talent", descending=True)
)
five.head(8)
```




    shape: (8, 5)
    ┌────────────┬─────────┬────────┬────────┬─────────────┐
    │ team       ┆ seasons ┆ talent ┆ margin ┆ beat_talent │
    │ ---        ┆ ---     ┆ ---    ┆ ---    ┆ ---         │
    │ str        ┆ u32     ┆ f64    ┆ f64    ┆ f64         │
    ╞════════════╪═════════╪════════╪════════╪═════════════╡
    │ SMU        ┆ 3       ┆ 174.0  ┆ 11.0   ┆ 15.9        │
    │ Indiana    ┆ 5       ┆ 194.0  ┆ 4.3    ┆ 8.4         │
    │ Ole Miss   ┆ 5       ┆ 231.0  ┆ 5.0    ┆ 8.4         │
    │ Louisville ┆ 5       ┆ 198.0  ┆ 6.2    ┆ 7.8         │
    │ Iowa       ┆ 5       ┆ 212.0  ┆ 6.2    ┆ 7.7         │
    │ Duke       ┆ 5       ┆ 189.0  ┆ 4.1    ┆ 6.9         │
    │ Georgia    ┆ 5       ┆ 311.0  ┆ 14.6   ┆ 6.5         │
    │ Texas Tech ┆ 5       ┆ 205.0  ┆ 6.9    ┆ 6.5         │
    └────────────┴─────────┴────────┴────────┴─────────────┘




```python
five.tail(5)
```




    shape: (5, 5)
    ┌───────────────────┬─────────┬────────┬────────┬─────────────┐
    │ team              ┆ seasons ┆ talent ┆ margin ┆ beat_talent │
    │ ---               ┆ ---     ┆ ---    ┆ ---    ┆ ---         │
    │ str               ┆ u32     ┆ f64    ┆ f64    ┆ f64         │
    ╞═══════════════════╪═════════╪════════╪════════╪═════════════╡
    │ West Virginia     ┆ 5       ┆ 204.0  ┆ -6.6   ┆ -6.8        │
    │ Rutgers           ┆ 5       ┆ 203.0  ┆ -10.3  ┆ -7.5        │
    │ Mississippi State ┆ 5       ┆ 223.0  ┆ -12.6  ┆ -8.0        │
    │ Michigan State    ┆ 5       ┆ 211.0  ┆ -11.7  ┆ -10.1       │
    │ Stanford          ┆ 5       ┆ 216.0  ┆ -11.6  ┆ -12.8       │
    └───────────────────┴─────────┴────────┴────────┴─────────────┘



### 5. The chart


```python
now = teams.filter(pl.col("season") == SEASON).sort("beat_talent")
fig, ax = plt.subplots(figsize=(8, 5))
ax.scatter(now["edge"], now["margin"], color="#b8b8b8", s=22)
line = np.array([now["edge"].min(), now["edge"].max()])
ax.plot(line, start + slope * line, color="#666666", lw=1.5, ls="--")
for group_of, color in ((now.tail(4), "#2a9d8f"), (now.head(3), "#c1121f")):
    ax.scatter(group_of["edge"], group_of["margin"], color=color, s=40)
    for team, x, y in group_of.select("team", "edge", "margin").iter_rows():
        ax.annotate(team, (x, y), xytext=(6, 3), textcoords="offset points", fontsize=9)
ax.set_xlabel("recruiting rating above or below the conference average")
ax.set_ylabel("points per conference game")
ax.set_title("2026: who did more with less", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](30_recruiting_intro_files/30_recruiting_intro_25_0.png)



**The answer:** talent explains about a quarter of the differences between teams in a conference. Part of the rest repeats, so look for a coach
who has done it for years. Indiana, Ole Miss, Louisville and Iowa have beaten their recruiting by about a touchdown
or more a game over five seasons. SMU has the biggest number, from only three seasons in the ACC.

These are teams, not coaches, so check who was in charge before you call anyone. The class ratings also leave out transfers,
and a team that shops well there looks like it is beating its talent. [`sports247_transfer_portal_team_feed`](../cfb/reference/sports247.md#sports247_transfer_portal_team_feed) is the place to look for that.

## Where to next

- [College football](02_cfb_intro.md): the games themselves, play by play.
- [Yahoo and Fox](29_yahoo_fox_intro.md): which excuse holds up when a team loses.
- [Men's college basketball](06_mbb_intro.md): scores, ratings and brackets.
