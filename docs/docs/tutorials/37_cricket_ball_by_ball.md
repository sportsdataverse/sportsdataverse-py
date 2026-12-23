---
title: Cricket, ball by ball tutorial
description: "Every ball of more than 20,000 matches, from Cricsheet, an open data set. Tests, one-day matches, T20s and the big leagues, men and women. No key needed."
sidebar_label: Cricket, ball by ball
sidebar_position: 37
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/37_cricket_ball_by_ball.ipynb
---

# 🏏 Cricket, ball by ball

> This page is the executed notebook [`37_cricket_ball_by_ball.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/37_cricket_ball_by_ball.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/37_cricket_ball_by_ball.ipynb) to run it yourself.

Every ball of more than 20,000 matches, from [Cricsheet](https://cricsheet.org), an open data set. Tests, one-day matches, T20s and the big
leagues, men and women. No key needed. For live scores and scorecards, ESPN's cricket functions are in
[Cricket](../cricket/reference/site.md).

The page ends with a [recipe](#recipe-who-should-bowl-the-last-four-overs): the captain has four overs left to give out in an IPL match. Do
last season's figures say who should get them?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| The list of data sets: leagues, formats, teams | [`cricsheet_datasets`](../cricket/reference/cricsheet.md#cricsheet_datasets) |
| One row a match | [`cricsheet_matches`](../cricket/reference/cricsheet.md#cricsheet_matches) |
| One row a ball | [`cricsheet_deliveries`](../cricket/reference/cricsheet.md#cricsheet_deliveries) |
| Player ids at other sites | [`cricsheet_people`](../cricket/reference/cricsheet.md#cricsheet_people) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import cricket
```

## What is there

A data set is a file of matches: a league, a format or a team. Its short name goes in every other call.


```python
datasets = cricket.cricsheet_datasets()
datasets.sort("matches", descending=True).select("dataset", "name", "group", "matches", "matches_female", "matches_male").head(8)
```




    shape: (8, 6)
    ┌─────────┬────────────────────────┬────────────┬─────────┬────────────────┬──────────────┐
    │ dataset ┆ name                   ┆ group      ┆ matches ┆ matches_female ┆ matches_male │
    │ ---     ┆ ---                    ┆ ---        ┆ ---     ┆ ---            ┆ ---          │
    │ str     ┆ str                    ┆ str        ┆ i64     ┆ i64            ┆ i64          │
    ╞═════════╪════════════════════════╪════════════╪═════════╪════════════════╪══════════════╡
    │ all     ┆ All matches            ┆ match type ┆ 23661   ┆ 4816           ┆ 18845        │
    │ t20s    ┆ T20 internationals     ┆ match type ┆ 5954    ┆ 2257           ┆ 3697         │
    │ odis    ┆ One-day internationals ┆ match type ┆ 3289    ┆ 629            ┆ 2660         │
    │ 2026    ┆ 2026                   ┆ year       ┆ 2714    ┆ 777            ┆ 1937         │
    │ 2025    ┆ 2025                   ┆ year       ┆ 2546    ┆ 760            ┆ 1786         │
    │ 2024    ┆ 2024                   ┆ year       ┆ 2441    ┆ 651            ┆ 1790         │
    │ mdms    ┆ Multi-day matches      ┆ match type ┆ 2263    ┆ 0              ┆ 2263         │
    │ odms    ┆ One-day matches        ┆ match type ┆ 2097    ┆ 357            ┆ 1740         │
    └─────────┴────────────────────────┴────────────┴─────────┴────────────────┴──────────────┘



## Matches

The Indian Premier League is `ipl`. The whole competition is one file, so this is one download for every season. The functions keep the last
file they read, so the next call on it costs nothing.


```python
matches = cricket.cricsheet_matches("ipl").with_columns(year=pl.col("match_date").dt.year())
matches.filter(pl.col("event_stage") == "Final").sort("match_date").select(
    "match_date", "team_1", "team_2", "winner", "win_by_runs", "win_by_wickets"
).tail(5)
```




    shape: (5, 6)
    ┌────────────┬──────────────────┬─────────────────┬─────────────────┬─────────────┬────────────────┐
    │ match_date ┆ team_1           ┆ team_2          ┆ winner          ┆ win_by_runs ┆ win_by_wickets │
    │ ---        ┆ ---              ┆ ---             ┆ ---             ┆ ---         ┆ ---            │
    │ date       ┆ str              ┆ str             ┆ str             ┆ i64         ┆ i64            │
    ╞════════════╪══════════════════╪═════════════════╪═════════════════╪═════════════╪════════════════╡
    │ 2022-05-29 ┆ Rajasthan Royals ┆ Gujarat Titans  ┆ Gujarat Titans  ┆ null        ┆ 7              │
    │ 2023-05-29 ┆ Gujarat Titans   ┆ Chennai Super   ┆ Chennai Super   ┆ null        ┆ 5              │
    │            ┆                  ┆ Kings           ┆ Kings           ┆             ┆                │
    │ 2024-05-26 ┆ Sunrisers        ┆ Kolkata Knight  ┆ Kolkata Knight  ┆ null        ┆ 8              │
    │            ┆ Hyderabad        ┆ Riders          ┆ Riders          ┆             ┆                │
    │ 2025-06-03 ┆ Royal            ┆ Punjab Kings    ┆ Royal           ┆ 6           ┆ null           │
    │            ┆ Challengers      ┆                 ┆ Challengers     ┆             ┆                │
    │            ┆ Bengaluru        ┆                 ┆ Bengaluru       ┆             ┆                │
    │ 2026-05-31 ┆ Gujarat Titans   ┆ Royal           ┆ Royal           ┆ null        ┆ 5              │
    │            ┆                  ┆ Challengers     ┆ Challengers     ┆             ┆                │
    │            ┆                  ┆ Bengaluru       ┆ Bengaluru       ┆             ┆                │
    └────────────┴──────────────────┴─────────────────┴─────────────────┴─────────────┴────────────────┘



Use the year of `match_date` to group seasons. The `season` column is text, because a season that runs over New Year is `"2007/08"`.

## Balls

`over` counts from zero, so the first over is 0 and the last over of a T20 is 19.


```python
balls = cricket.cricsheet_deliveries("ipl").join(matches.select("match_id", "year"), on="match_id")
print(f"{balls.height:,} balls, {balls['match_id'].n_unique():,} matches")
latest = balls["year"].max()
balls.filter(pl.col("year") == latest).group_by("batter").agg(
    runs=pl.col("runs_batter").sum(), sixes=(pl.col("runs_batter") == 6).sum()
).sort("runs", descending=True).head(5)
```

    295,732 balls, 1,243 matches





    shape: (5, 3)
    ┌─────────────────┬──────┬───────┐
    │ batter          ┆ runs ┆ sixes │
    │ ---             ┆ ---  ┆ ---   │
    │ str             ┆ i64  ┆ u32   │
    ╞═════════════════╪══════╪═══════╡
    │ V Suryavanshi   ┆ 776  ┆ 72    │
    │ Shubman Gill    ┆ 732  ┆ 33    │
    │ B Sai Sudharsan ┆ 722  ┆ 30    │
    │ V Kohli         ┆ 675  ┆ 25    │
    │ H Klaasen       ┆ 624  ┆ 31    │
    └─────────────────┴──────┴───────┘



## Recipe: who should bowl the last four overs?

**The brief:** you captain a T20 side and overs 17 to 20 are coming. The last three cost the most runs of all. Your analyst hands you last season's figures and
says "him, he was the best at the death". How much should you trust that?

### 1. What an over costs

A bowler isn't charged for byes and leg byes, so take those off. A super over is a different game, so leave it out. The table
shows a few overs from each part of the innings.


```python
bowling = balls.filter(pl.col("super_over") == False).with_columns(
    conceded=pl.col("runs_total") - pl.col("byes") - pl.col("legbyes"), death=pl.col("over") >= 16
)
by_over = bowling.filter(pl.col("year") >= latest - 2).group_by(over=pl.col("over") + 1).agg(
    runs_per_over=(pl.col("conceded").sum() / pl.col("is_legal").sum() * 6).round(2)
)
by_over.sort("over").filter(pl.col("over").is_in([1, 6, 7, 12, 16, 17, 18, 19, 20]))
```




    shape: (9, 2)
    ┌──────┬───────────────┐
    │ over ┆ runs_per_over │
    │ ---  ┆ ---           │
    │ i64  ┆ f64           │
    ╞══════╪═══════════════╡
    │ 1    ┆ 7.81          │
    │ 6    ┆ 10.2          │
    │ 7    ┆ 8.28          │
    │ 12   ┆ 9.54          │
    │ 16   ┆ 10.09         │
    │ 17   ┆ 10.08         │
    │ 18   ┆ 10.83         │
    │ 19   ┆ 11.2          │
    │ 20   ┆ 12.55         │
    └──────┴───────────────┘



### 2. Each bowler's death overs, against the league

Scoring at the death has gone up over the years, so compare each bowler with that season's average. Keep bowlers with ten overs or more.


```python
MIN_BALLS = 60
death = bowling.filter(pl.col("death")).group_by("year", "bowler_id").agg(
    bowler=pl.col("bowler").first(), balls=pl.col("is_legal").sum(), conceded=pl.col("conceded").sum()
)
league = death.group_by("year").agg(league=pl.col("conceded").sum() / pl.col("balls").sum() * 6)
death = death.join(league, on="year").with_columns(economy=pl.col("conceded") / pl.col("balls") * 6)
death = death.with_columns(against_league=pl.col("economy") - pl.col("league"))
regulars = death.filter(pl.col("balls") >= MIN_BALLS)
regulars.filter(pl.col("year") == latest).sort("economy").select(
    "bowler", "balls", pl.col("economy").round(2), pl.col("against_league").round(2)
).head(6)
```




    shape: (6, 4)
    ┌───────────────┬───────┬─────────┬────────────────┐
    │ bowler        ┆ balls ┆ economy ┆ against_league │
    │ ---           ┆ ---   ┆ ---     ┆ ---            │
    │ str           ┆ u32   ┆ f64     ┆ f64            │
    ╞═══════════════╪═══════╪═════════╪════════════════╡
    │ L Ngidi       ┆ 80    ┆ 7.95    ┆ -2.89          │
    │ JJ Bumrah     ┆ 66    ┆ 8.18    ┆ -2.66          │
    │ B Kumar       ┆ 108   ┆ 8.5     ┆ -2.34          │
    │ Sakib Hussain ┆ 78    ┆ 8.92    ┆ -1.92          │
    │ VG Arora      ┆ 84    ┆ 9.36    ┆ -1.48          │
    │ JC Archer     ┆ 78    ┆ 9.38    ┆ -1.45          │
    └───────────────┴───────┴─────────┴────────────────┘



### 3. How much of it comes back next year?

Line up each bowler with himself a year later, using seasons up to 2020 only. Then fit a line. `start` is what to expect from a regular whose last
season was average, and `keep` says how much of any edge to carry over.


```python
LAST_LEARN = 2020
later = regulars.select("bowler_id", year=pl.col("year") - 1, next_year="against_league")
pairs = regulars.join(later, on=["bowler_id", "year"])
learn = pairs.filter(pl.col("year") < LAST_LEARN)
test = pairs.filter(pl.col("year") >= LAST_LEARN)
keep = learn.select(pl.cov("against_league", "next_year") / pl.col("against_league").var()).item()
start = learn["next_year"].mean() - keep * learn["against_league"].mean()
print(f"{learn.height} pairs to learn from, {test.height} to test on")
print(f"Next year = {start:+.2f} + {keep:.2f} x last year (a typical regular: {learn['next_year'].mean():+.2f})")
```

    71 pairs to learn from, 52 to test on
    Next year = -0.14 + 0.50 x last year (a typical regular: -0.55)


### 4. Try it on the seasons since

Four ways to guess a bowler's figure: call him average for the league, call him a typical regular, trust last year in full, or use the line. Regulars are better than the league,
because captains don't give ten death overs to a bowler who can't bowl them, so "typical" is a bit below zero. The error is the typical miss, in runs an
over.


```python
def typical_miss(guess):
    return test.select(((pl.col("next_year") - guess) ** 2).mean().sqrt()).item()


pl.DataFrame(
    {
        "guess": ["He is average for the league", "He is a typical regular", "Trust last year in full", "Use the line"],
        "typical_miss": [
            round(typical_miss(guess), 2)
            for guess in (
                pl.lit(0.0),
                pl.lit(learn["next_year"].mean()),
                pl.col("against_league"),
                start + keep * pl.col("against_league"),
            )
        ],
    }
)
```




    shape: (4, 2)
    ┌──────────────────────────────┬──────────────┐
    │ guess                        ┆ typical_miss │
    │ ---                          ┆ ---          │
    │ str                          ┆ f64          │
    ╞══════════════════════════════╪══════════════╡
    │ He is average for the league ┆ 1.73         │
    │ He is a typical regular      ┆ 1.68         │
    │ Trust last year in full      ┆ 1.96         │
    │ Use the line                 ┆ 1.68         │
    └──────────────────────────────┴──────────────┘



### 5. The chart


```python
fig, ax = plt.subplots(figsize=(8, 5))
ax.scatter(pairs["against_league"], pairs["next_year"], color="#1b6ca8", alpha=0.6, edgecolor="none")
edge = [pairs["against_league"].min(), pairs["against_league"].max()]
ax.plot(edge, edge, color="#999999", linestyle="--", label="If nothing changed")
ax.plot(edge, [start + keep * value for value in edge], color="#d95f02", linewidth=2, label=f"Fitted on seasons to {LAST_LEARN}")
ax.set_xlabel("Runs an over against the league, one season")
ax.set_ylabel("The same bowler, next season")
ax.set_title("Last season's death figures say little about the next", loc="left", fontweight="bold")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](37_cricket_ball_by_ball_files/37_cricket_ball_by_ball_18_0.png)



**The answer:** hardly at all. In the seasons since 2020, taking last year's figure at face value was clearly the worst guess. The line did no better
than ignoring the figure and calling every bowler a typical regular, about half a run an over better than the league. So pick from the bowlers your captains already trust at the death, and choose among them on something else, such as the batter
at the crease.

Three things this can't see. The test has only 52 pairs of seasons, so a small lasting edge could hide in it. It covers only bowlers who got ten death
overs again the next year, and the ones who were dropped may have done worse. And ten overs is a small sample: a few edges for four move the figure by a
run an over.

## Where to next

- Every function: [Cricsheet](../cricket/reference/cricsheet.md) and [ESPN cricket](../cricket/reference/site.md). A Cricsheet `match_id` is
  ESPN's event id too, so the two join.
- Cricsheet's data is free to reuse under the [Open Data Commons Attribution License](https://opendatacommons.org/licenses/by/1-0/). Name
  Cricsheet as the source when you publish something made with it.
- Which numbers last from one season to the next in other sports: [golf](23_golf_intro.md) and [Unrivaled](40_unrivaled_intro.md).
