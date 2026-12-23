---
title: Rugby and Australian football tutorial
description: "World Rugby's rankings and results, the NRL's ladder and leaders, and the AFL with Squiggle, where some thirty public models tip every game. No key needed."
sidebar_label: Rugby and Australian football
sidebar_position: 36
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/36_rugby_afl_intro.ipynb
---

# 🏉 Rugby and Australian football

> This page is the executed notebook [`36_rugby_afl_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/36_rugby_afl_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/36_rugby_afl_intro.ipynb) to run it yourself.

World Rugby's rankings and results, the NRL's ladder and leaders, and the AFL with Squiggle, where some thirty public models tip every game.
No key needed.

The page ends with a [recipe](#recipe-which-model-should-you-copy-in-a-tipping-pool): your office runs a tipping pool. Whose tips do you copy?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| World rankings, men and women | [`world_rugby_rankings`](../rugby/reference/world_rugby.md#world_rugby_rankings) |
| Union results between two dates | [`world_rugby_matches`](../rugby/reference/world_rugby.md#world_rugby_matches) |
| NRL ladder and season leaders | [`nrl_ladder`](../rugby_league/reference/nrl.md#nrl_ladder), [`nrl_season_leaders`](../rugby_league/reference/nrl.md#nrl_season_leaders) |
| AFL table and every model's tips | [`squiggle_standings`](../australian_football/reference/squiggle.md#squiggle_standings), [`squiggle_tips`](../australian_football/reference/squiggle.md#squiggle_tips) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import australian_football as afl
from sportsdataverse import rugby, rugby_league

SEASON = 2026
```

## Rugby union: the world rankings


```python
rugby.world_rugby_rankings().select("position", "previous_position", "team_name", "points").head(10)
```




    shape: (10, 4)
    ┌──────────┬───────────────────┬──────────────┬───────────┐
    │ position ┆ previous_position ┆ team_name    ┆ points    │
    │ ---      ┆ ---               ┆ ---          ┆ ---       │
    │ i64      ┆ i64               ┆ str          ┆ f64       │
    ╞══════════╪═══════════════════╪══════════════╪═══════════╡
    │ 1        ┆ 1                 ┆ France       ┆ 90.579893 │
    │ 2        ┆ 2                 ┆ Ireland      ┆ 90.429587 │
    │ 3        ┆ 3                 ┆ New Zealand  ┆ 90.1651   │
    │ 4        ┆ 4                 ┆ South Africa ┆ 89.174163 │
    │ 5        ┆ 5                 ┆ England      ┆ 87.475996 │
    │ 6        ┆ 6                 ┆ Scotland     ┆ 83.911608 │
    │ 7        ┆ 7                 ┆ Argentina    ┆ 82.996358 │
    │ 8        ┆ 8                 ┆ Australia    ┆ 82.510819 │
    │ 9        ┆ 9                 ┆ Wales        ┆ 79.645617 │
    │ 10       ┆ 10                ┆ Fiji         ┆ 77.23789  │
    └──────────┴───────────────────┴──────────────┴───────────┘



## A month of matches

This covers everything World Rugby tracks, from the Tests to national club cups. `outcome` is `A` for a win by the first team listed (the home
side), `B` for the other and `D` for a draw, and `event_name` is the column to filter on.


```python
november = rugby.world_rugby_matches(start_date=f"{SEASON}-11-01", end_date=f"{SEASON}-11-30")
ranked = rugby.world_rugby_rankings().head(12)["team_name"].to_list()
november.filter(pl.col("home_team_name").is_in(ranked) & pl.col("away_team_name").is_in(ranked)).select(
    "match_date", "home_team_name", "home_score", "away_score", "away_team_name", "venue_name"
)
```




    shape: (20, 6)
    ┌────────────┬────────────────┬────────────┬────────────┬────────────────┬──────────────────┐
    │ match_date ┆ home_team_name ┆ home_score ┆ away_score ┆ away_team_name ┆ venue_name       │
    │ ---        ┆ ---            ┆ ---        ┆ ---        ┆ ---            ┆ ---              │
    │ date       ┆ str            ┆ i64        ┆ i64        ┆ str            ┆ str              │
    ╞════════════╪════════════════╪════════════╪════════════╪════════════════╪══════════════════╡
    │ 2026-11-06 ┆ Ireland        ┆ 42         ┆ 12         ┆ Argentina      ┆ Aviva Stadium    │
    │ 2026-11-07 ┆ Italy          ┆ 7          ┆ 66         ┆ South Africa   ┆ Allianz Stadium  │
    │ 2026-11-07 ┆ Scotland       ┆ 21         ┆ 43         ┆ New Zealand    ┆ Murrayfield      │
    │ 2026-11-07 ┆ France         ┆ 54         ┆ 17         ┆ Fiji           ┆ Groupama Stadium │
    │ 2026-11-08 ┆ England        ┆ 45         ┆ 22         ┆ Australia      ┆ Allianz Stadium  │
    │ …          ┆ …              ┆ …          ┆ …          ┆ …              ┆ …                │
    │ 2026-11-27 ┆ Italy          ┆ 23         ┆ 21         ┆ Fiji           ┆ Allianz Stadium  │
    │ 2026-11-27 ┆ Ireland        ┆ 38         ┆ 14         ┆ Australia      ┆ Allianz Stadium  │
    │ 2026-11-28 ┆ England        ┆ 8          ┆ 26         ┆ New Zealand    ┆ Allianz Stadium  │
    │ 2026-11-29 ┆ Scotland       ┆ 26         ┆ 34         ┆ Argentina      ┆ Allianz Stadium  │
    │ 2026-11-29 ┆ France         ┆ 40         ┆ 34         ┆ South Africa   ┆ Allianz Stadium  │
    └────────────┴────────────────┴────────────┴────────────┴────────────────┴──────────────────┘



## Rugby league: the NRL ladder

It includes the count of close games, a quick way to see who played a lot of tight ones.


```python
rugby_league.nrl_ladder(season=SEASON).select(
    "position", "team", "wins", "losses", "points", "point_differential", "close_games"
).head(8)
```




    shape: (8, 7)
    ┌──────────┬───────────┬──────┬────────┬────────┬────────────────────┬─────────────┐
    │ position ┆ team      ┆ wins ┆ losses ┆ points ┆ point_differential ┆ close_games │
    │ ---      ┆ ---       ┆ ---  ┆ ---    ┆ ---    ┆ ---                ┆ ---         │
    │ i64      ┆ str       ┆ i64  ┆ i64    ┆ i64    ┆ i64                ┆ i64         │
    ╞══════════╪═══════════╪══════╪════════╪════════╪════════════════════╪═════════════╡
    │ 1        ┆ Panthers  ┆ 18   ┆ 6      ┆ 42     ┆ 336                ┆ 7           │
    │ 2        ┆ Warriors  ┆ 18   ┆ 6      ┆ 42     ┆ 310                ┆ 5           │
    │ 3        ┆ Dolphins  ┆ 17   ┆ 7      ┆ 40     ┆ 156                ┆ 7           │
    │ 4        ┆ Roosters  ┆ 16   ┆ 8      ┆ 38     ┆ 118                ┆ 6           │
    │ 5        ┆ Sharks    ┆ 14   ┆ 10     ┆ 34     ┆ 149                ┆ 5           │
    │ 6        ┆ Rabbitohs ┆ 14   ┆ 10     ┆ 34     ┆ 113                ┆ 6           │
    │ 7        ┆ Knights   ┆ 14   ┆ 10     ┆ 34     ┆ 42                 ┆ 10          │
    │ 8        ┆ Cowboys   ┆ 13   ┆ 11     ┆ 32     ┆ -84                ┆ 6           │
    └──────────┴───────────┴──────┴────────┴────────┴────────────────────┴─────────────┘



## Australian football: the table


```python
afl.squiggle_standings(season=SEASON).select("rank", "team", "wins", "losses", "draws", "percentage").head(8)
```




    shape: (8, 6)
    ┌──────┬──────────────────┬──────┬────────┬───────┬────────────┐
    │ rank ┆ team             ┆ wins ┆ losses ┆ draws ┆ percentage │
    │ ---  ┆ ---              ┆ ---  ┆ ---    ┆ ---   ┆ ---        │
    │ i64  ┆ str              ┆ i64  ┆ i64    ┆ i64   ┆ f64        │
    ╞══════╪══════════════════╪══════╪════════╪═══════╪════════════╡
    │ 1    ┆ Fremantle        ┆ 19   ┆ 4      ┆ 0     ┆ 137.214886 │
    │ 2    ┆ Sydney           ┆ 18   ┆ 5      ┆ 0     ┆ 136.062065 │
    │ 3    ┆ Brisbane Lions   ┆ 16   ┆ 7      ┆ 0     ┆ 121.665044 │
    │ 4    ┆ Hawthorn         ┆ 15   ┆ 6      ┆ 2     ┆ 120.148857 │
    │ 5    ┆ Geelong          ┆ 15   ┆ 8      ┆ 0     ┆ 122.337662 │
    │ 6    ┆ Adelaide         ┆ 15   ┆ 8      ┆ 0     ┆ 117.306652 │
    │ 7    ┆ Melbourne        ┆ 15   ┆ 8      ┆ 0     ┆ 109.62363  │
    │ 8    ┆ Western Bulldogs ┆ 13   ┆ 9      ┆ 1     ┆ 95.431727  │
    └──────┴──────────────────┴──────┴────────┴───────┴────────────┘



## Recipe: which model should you copy in a tipping pool?

**The brief:** you have to tip every AFL game this year and you know nothing about it. Squiggle publishes the tips of a crowd of computer
models. Do you copy last year's champion, or go with the crowd?

### 1. Every tip, nine seasons

One call a season. `correct` says whether the tip came in. Squiggle is run by one person and asks callers to fetch a thing once and keep it, so run
this cell once.


```python
FIRST = SEASON - 8
tips = pl.concat([afl.squiggle_tips(season=year) for year in range(FIRST, SEASON + 1)], how="diagonal_relaxed")
tips = tips.filter(pl.col("correct").is_not_null() & (pl.col("source") != "Aggregate"))
games = tips.group_by("season").agg(games=pl.col("game_id").n_unique())
tips.group_by("season").agg(models=pl.col("source").n_unique(), tips=pl.len()).join(games, on="season").sort("season")
```




    shape: (9, 4)
    ┌────────┬────────┬──────┬───────┐
    │ season ┆ models ┆ tips ┆ games │
    │ ---    ┆ ---    ┆ ---  ┆ ---   │
    │ i64    ┆ u32    ┆ u32  ┆ u32   │
    ╞════════╪════════╪══════╪═══════╡
    │ 2018   ┆ 13     ┆ 2691 ┆ 207   │
    │ 2019   ┆ 17     ┆ 3510 ┆ 207   │
    │ 2020   ┆ 16     ┆ 2482 ┆ 162   │
    │ 2021   ┆ 17     ┆ 3519 ┆ 207   │
    │ 2022   ┆ 25     ┆ 5175 ┆ 207   │
    │ 2023   ┆ 26     ┆ 5615 ┆ 216   │
    │ 2024   ┆ 29     ┆ 6240 ┆ 216   │
    │ 2025   ┆ 27     ┆ 5815 ┆ 216   │
    │ 2026   ┆ 30     ┆ 6483 ┆ 218   │
    └────────┴────────┴──────┴───────┘



`Aggregate` is Squiggle's own blend of the others. Leave it out and build the crowd yourself, so you know what is in it.

### 2. Two ways to tip

**Copy the champion:** take the model that got the most right last year, and follow it this year. If it skips a game, take the tip of last year's
next best. Models level at the top go in alphabetical order. **Follow the crowd:** tip whichever team most of the models tip, and flip a coin when they are level. Both use only what you knew before each
game.


```python
# Models that tipped every game of a season, so their totals can be compared.
full = (
    tips.group_by("season", "source")
    .agg(right=pl.col("correct").sum(), tipped=pl.len())
    .join(games, on="season")
    .filter(pl.col("tipped") == pl.col("games"))
)

rows = []
for year in range(FIRST + 1, SEASON + 1):
    votes = tips.filter(pl.col("season") == year)
    last_year = full.filter(pl.col("season") == year - 1).sort("right", "source", descending=[True, False])
    order = last_year.with_row_index("place").select("source", "place")
    copied = votes.join(order, on="source").sort("place").group_by("game_id").agg(right=pl.col("correct").first())
    crowd = votes.group_by("game_id").agg(share_right=pl.col("correct").mean())["share_right"]
    this_year = full.filter(pl.col("season") == year)
    rows.append(
        {
            "season": year,
            "champion": order["source"][0],
            "champion_right": copied["right"].sum(),
            "crowd_right": (crowd > 0.5).sum() + (crowd == 0.5).sum() / 2,
            "typical_model": this_year["right"].median(),
            "best_model": this_year["right"].max(),
        }
    )
results = pl.DataFrame(rows)
results
```




    shape: (8, 6)
    ┌────────┬──────────────────────┬────────────────┬─────────────┬───────────────┬────────────┐
    │ season ┆ champion             ┆ champion_right ┆ crowd_right ┆ typical_model ┆ best_model │
    │ ---    ┆ ---                  ┆ ---            ┆ ---         ┆ ---           ┆ ---        │
    │ i64    ┆ str                  ┆ i64            ┆ f64         ┆ f64           ┆ i64        │
    ╞════════╪══════════════════════╪════════════════╪═════════════╪═══════════════╪════════════╡
    │ 2019   ┆ Live Ladders         ┆ 135            ┆ 136.0       ┆ 136.0         ┆ 139        │
    │ 2020   ┆ Massey Ratings       ┆ 109            ┆ 115.0       ┆ 111.0         ┆ 117        │
    │ 2021   ┆ Punters              ┆ 138            ┆ 139.0       ┆ 136.0         ┆ 141        │
    │ 2022   ┆ FMI                  ┆ 151            ┆ 152.0       ┆ 150.0         ┆ 158        │
    │ 2023   ┆ PlusSixOne           ┆ 151            ┆ 149.0       ┆ 149.0         ┆ 156        │
    │ 2024   ┆ Elo Predicts!        ┆ 139            ┆ 140.0       ┆ 139.5         ┆ 156        │
    │ 2025   ┆ Live Ladders         ┆ 160            ┆ 159.0       ┆ 155.0         ┆ 163        │
    │ 2026   ┆ Don't Blame the Data ┆ 156            ┆ 159.0       ┆ 155.0         ┆ 163        │
    └────────┴──────────────────────┴────────────────┴─────────────┴───────────────┴────────────┘



`typical_model` and `best_model` are there to compare with: the middle and the top of the models that tipped every game that year.

### 3. Add it up


```python
total = results.select(pl.sum("champion_right", "crowd_right", "typical_model", "best_model"))
played = games.filter(pl.col("season") > FIRST)["games"].sum()
print(f"{played} games")
total.unpivot(variable_name="who", value_name="right").with_columns(share=(pl.col("right") / played).round(3))
```

    1649 games





    shape: (4, 3)
    ┌────────────────┬────────┬───────┐
    │ who            ┆ right  ┆ share │
    │ ---            ┆ ---    ┆ ---   │
    │ str            ┆ f64    ┆ f64   │
    ╞════════════════╪════════╪═══════╡
    │ champion_right ┆ 1139.0 ┆ 0.691 │
    │ crowd_right    ┆ 1149.0 ┆ 0.697 │
    │ typical_model  ┆ 1131.5 ┆ 0.686 │
    │ best_model     ┆ 1193.0 ┆ 0.723 │
    └────────────────┴────────┴───────┘



### 4. Was last year's champion any better than the rest?

If skill carried over, the models that did well one year would do well the next. Line up each model with itself a year later, measured against
that season's average. This takes models that tipped every game in both years. A correlation of 1 means last year tells you everything, and 0 means it
tells you nothing.


```python
ranked = full.with_columns(edge=pl.col("right") / pl.col("games") - (pl.col("right") / pl.col("games")).mean().over("season"))
next_year = ranked.select("source", pl.col("season") - 1, next_edge="edge")
pairs = ranked.join(next_year, on=["source", "season"])
print(f"{pairs.height} pairs of seasons, correlation {pairs.select(pl.corr('edge', 'next_edge')).item():.2f}")
```

    132 pairs of seasons, correlation 0.10


### 5. The chart


```python
fig, ax = plt.subplots(figsize=(8, 4.5))
for column, color, label in (
    ("champion_right", "#d95f02", "Copy last year's champion"),
    ("crowd_right", "#1b9e77", "Follow the crowd"),
):
    ax.plot(results["season"], results[column] - results["typical_model"], marker="o", color=color, label=label)
ax.axhline(0, color="#999999", linewidth=1)
ax.set_ylabel("Tips right, compared with a typical model")
ax.set_title("Last year's champion has no edge on the crowd", loc="left", fontweight="bold")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](36_rugby_afl_intro_files/36_rugby_afl_intro_21_0.png)



**The answer:** follow the crowd. Over eight seasons and 1,649 games it got 1,149 right, or 69.7%, and last year's champion 1,139, or 69.1%. That
gap is about one game a season, too small to call, but it means the champion's extra homework buys you nothing. Both were a little ahead of a typical
model. The best model of each year did better still, by five to seven games a season, but nobody knows which one that will be: how a model did one year
says almost nothing about how it does the next.

Two things this can't see. A pool pays for finishing first, not for tipping well, so if you are behind late in the season you need to disagree
with the crowd. And the models that tipped every game are the serious ones, so "a typical model" is already a good tipper.

## Where to next

- Every function: [World Rugby](../rugby/reference/world_rugby.md), [NRL](../rugby_league/reference/nrl.md),
  [AFL](../australian_football/reference/afl.md), [Squiggle](../australian_football/reference/squiggle.md), and ESPN for
  [rugby union](../rugby/reference/site.md) and [rugby league](../rugby_league/reference/site.md).
- ESPN's rugby, rugby league and Australian football scoreboards refuse a range of days: ask for one day, a month or a year.
- Terms and limits for each feed: [leagues' own feeds](../guides/families/league-feeds.md).
