---
title: Unrivaled (3-on-3) tutorial
description: "The winter league where WNBA players go three against three on a short court: schedule, standings, player statistics and play-by-play, read from the league's own pages. No key needed."
sidebar_label: Unrivaled (3-on-3)
sidebar_position: 40
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/40_unrivaled_intro.ipynb
---

# 🏀 Unrivaled (3-on-3)

> This page is the executed notebook [`40_unrivaled_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/40_unrivaled_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/40_unrivaled_intro.ipynb) to run it yourself.

The winter league where WNBA players go three against three on a short court: schedule, standings, player statistics and play-by-play, read from
the league's own pages. No key needed.

The page ends with a [recipe](#recipe-who-will-score-in-unrivaled): the season is about to start. Does what a player did in the WNBA tell you
who will score?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| Schedule and scores | [`unrivaled_schedule`](../unrivaled/reference/unrivaled.md#unrivaled_schedule) |
| Standings | [`unrivaled_standings`](../unrivaled/reference/unrivaled.md#unrivaled_standings) |
| Player averages for a season | [`unrivaled_player_stats`](../unrivaled/reference/unrivaled.md#unrivaled_player_stats) |
| Every play of a game | [`unrivaled_play_by_play`](../unrivaled/reference/unrivaled.md#unrivaled_play_by_play) |


```python
import unicodedata

import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse.basketball import unrivaled
from sportsdataverse.wnba import load_wnba_player_boxscore

SEASON = 2026
```

## Standings

A season is named for the year it is played in: 2026 ran from January to March 2026. Leave `season` out and you get the league's current one,
which is the next season once its schedule is up.


```python
unrivaled.unrivaled_standings(season=SEASON).select("rank", "team", "wins", "losses", "point_differential", "streak")
```




    shape: (8, 6)
    ┌──────┬────────────┬──────┬────────┬────────────────────┬────────┐
    │ rank ┆ team       ┆ wins ┆ losses ┆ point_differential ┆ streak │
    │ ---  ┆ ---        ┆ ---  ┆ ---    ┆ ---                ┆ ---    │
    │ i64  ┆ str        ┆ i64  ┆ i64    ┆ i64                ┆ str    │
    ╞══════╪════════════╪══════╪════════╪════════════════════╪════════╡
    │ 1    ┆ Phantom    ┆ 11   ┆ 3      ┆ 96                 ┆ W7     │
    │ 2    ┆ Mist       ┆ 10   ┆ 4      ┆ 109                ┆ W4     │
    │ 3    ┆ Laces      ┆ 10   ┆ 4      ┆ 77                 ┆ W1     │
    │ 4    ┆ Rose       ┆ 6    ┆ 8      ┆ -44                ┆ L1     │
    │ 5    ┆ Breeze     ┆ 6    ┆ 8      ┆ 15                 ┆ L2     │
    │ 6    ┆ Vinyl      ┆ 5    ┆ 9      ┆ -30                ┆ L1     │
    │ 7    ┆ Lunar Owls ┆ 4    ┆ 10     ┆ -91                ┆ W1     │
    │ 8    ┆ Hive       ┆ 4    ┆ 10     ┆ -132               ┆ L2     │
    └──────┴────────────┴──────┴────────┴────────────────────┴────────┘



## The playoffs


```python
games = unrivaled.unrivaled_schedule(season=SEASON)
games.filter(pl.col("playoffs") == True).select("game_date", "event", "away_team", "away_score", "home_score", "home_team")
```




    shape: (5, 6)
    ┌────────────┬──────────────┬───────────┬────────────┬────────────┬───────────┐
    │ game_date  ┆ event        ┆ away_team ┆ away_score ┆ home_score ┆ home_team │
    │ ---        ┆ ---          ┆ ---       ┆ ---        ┆ ---        ┆ ---       │
    │ date       ┆ str          ┆ str       ┆ i64        ┆ i64        ┆ str       │
    ╞════════════╪══════════════╪═══════════╪════════════╪════════════╪═══════════╡
    │ 2026-02-28 ┆ First Round  ┆ Vinyl     ┆ 82         ┆ 69         ┆ Laces     │
    │ 2026-02-28 ┆ First Round  ┆ Breeze    ┆ 69         ┆ 50         ┆ Rose      │
    │ 2026-03-02 ┆ Semifinals   ┆ Vinyl     ┆ 75         ┆ 83         ┆ Phantom   │
    │ 2026-03-02 ┆ Semifinals   ┆ Breeze    ┆ 69         ┆ 73         ┆ Mist      │
    │ 2026-03-04 ┆ Championship ┆ Mist      ┆ 80         ┆ 74         ┆ Phantom   │
    └────────────┴──────────────┴───────────┴────────────┴────────────┴───────────┘



## How a game ends

The fourth quarter isn't timed. It is played to a target score, so its clock counts **up** and `clock_counts_up` is true. The closing "End of 4th
Quarter" row carries its own clock value, so read the end of the game from the last score. Here that
is a free throw worth two points.


```python
title_game = games.filter(pl.col("event") == "Championship")["game_id"][0]
plays = unrivaled.unrivaled_play_by_play(game_id=title_game)
plays.select("quarter", "clock", "clock_counts_up", "team", "text", "away_score", "home_score").tail(6)
```




    shape: (6, 7)
    ┌─────────┬───────┬─────────────────┬─────────┬──────────────────────────┬────────────┬────────────┐
    │ quarter ┆ clock ┆ clock_counts_up ┆ team    ┆ text                     ┆ away_score ┆ home_score │
    │ ---     ┆ ---   ┆ ---             ┆ ---     ┆ ---                      ┆ ---        ┆ ---        │
    │ i64     ┆ str   ┆ bool            ┆ str     ┆ str                      ┆ i64        ┆ i64        │
    ╞═════════╪═══════╪═════════════════╪═════════╪══════════════════════════╪════════════╪════════════╡
    │ 4       ┆ +3:41 ┆ true            ┆ Phantom ┆ Tiffany Hayes shooting   ┆ 78         ┆ 74         │
    │         ┆       ┆                 ┆         ┆ foul (B…                 ┆            ┆            │
    │ 4       ┆ +3:41 ┆ true            ┆ Mist    ┆ Instant replay           ┆ 78         ┆ 74         │
    │         ┆       ┆                 ┆         ┆ (challenge: cha…         ┆            ┆            │
    │ 4       ┆ +3:41 ┆ true            ┆ Mist    ┆ Mist challenge timeout   ┆ 78         ┆ 74         │
    │ 4       ┆ +3:41 ┆ true            ┆ Phantom ┆ Phantom lineup change    ┆ 78         ┆ 74         │
    │         ┆       ┆                 ┆         ┆ (Kelsey …                ┆            ┆            │
    │ 4       ┆ +3:41 ┆ true            ┆ Mist    ┆ Breanna Stewart makes    ┆ 80         ┆ 74         │
    │         ┆       ┆                 ┆         ┆ two poin…                ┆            ┆            │
    │ 4       ┆ +3:34 ┆ true            ┆ null    ┆ End of 4th Quarter.      ┆ 80         ┆ 74         │
    └─────────┴───────┴─────────────────┴─────────┴──────────────────────────┴────────────┴────────────┘



## Recipe: who will score in Unrivaled?

**The brief:** a friend runs a fantasy league for Unrivaled and the draft is tonight. You know the WNBA season that just ended. Three-on-three
means more space and more shots for everyone. Do the same players score?

### 1. Both leagues, one scale

Compare points a minute, since the two leagues play different minutes. The leagues don't share player ids, so join on the name, with accents
removed: one source writes Azurá Stevens and the other Azura. To keep the rates steady, this takes players with 300 WNBA minutes and seven Unrivaled
games, and it prints how many of the league that leaves.


```python
def plain(name):
    return unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower().strip()


def with_key(table, column):
    return table.with_columns(key=pl.col(column).map_elements(plain, return_dtype=pl.String))


def wnba(season):
    box = load_wnba_player_boxscore(seasons=[season]).filter((pl.col("season_type") == 2) & (pl.col("minutes") > 0))
    totals = box.group_by("athlete_display_name").agg(pl.col("minutes", "points").sum())
    return with_key(totals.filter(pl.col("minutes") >= 300), "athlete_display_name").select(
        "key", wnba_rate=pl.col("points") / pl.col("minutes")
    )


def three_on_three(season):
    stats = unrivaled.unrivaled_player_stats(season=season).filter(pl.col("games") >= 7)
    return with_key(stats, "player").select("key", "player", "team", rate=pl.col("points") / pl.col("minutes"))


def both(season):
    return three_on_three(season).join(wnba(season - 1), on="key", how="inner")


learn = both(SEASON - 1)
everyone = unrivaled.unrivaled_player_stats(season=SEASON - 1).height
print(f"{learn.height} of {everyone} players, WNBA {SEASON - 2} then Unrivaled {SEASON - 1}")
learn.select(pl.col("wnba_rate", "rate").mean().round(2))
```

    32 of 41 players, WNBA 2024 then Unrivaled 2025





    shape: (1, 2)
    ┌───────────┬──────┐
    │ wnba_rate ┆ rate │
    │ ---       ┆ ---  │
    │ f64       ┆ f64  │
    ╞═══════════╪══════╡
    │ 0.45      ┆ 0.92 │
    └───────────┴──────┘



### 2. Fit a line on the first season

Everyone scores more, about double. The line says how much of a player's WNBA edge comes with her.


```python
slope = learn.select(pl.cov("wnba_rate", "rate") / pl.col("wnba_rate").var()).item()
start = learn["rate"].mean() - slope * learn["wnba_rate"].mean()
print(f"Unrivaled points a minute = {start:.2f} + {slope:.2f} x WNBA points a minute")
```

    Unrivaled points a minute = 0.50 + 0.94 x WNBA points a minute


### 3. Predict the second season

Use only the line from 2025 and the 2025 WNBA season, then compare with what happened in 2026. The other guess says everyone scores at the
2025 average.


```python
test = both(SEASON).with_columns(expected=start + slope * pl.col("wnba_rate"))
miss_line = (test["rate"] - test["expected"]).abs().mean()
miss_average = (test["rate"] - learn["rate"].mean()).abs().mean()
print(f"{test.height} players. Average miss: {miss_line:.3f} with the line, {miss_average:.3f} without")
print(f"Correlation with the WNBA season: {test.select(pl.corr('rate', 'wnba_rate')).item():.2f}")
```

    45 players. Average miss: 0.161 with the line, 0.207 without
    Correlation with the WNBA season: 0.67


### 4. Who beat the line?


```python
test.with_columns(extra=pl.col("rate") - pl.col("expected")).sort("extra", descending=True).select(
    "player", "team", pl.col("wnba_rate", "rate", "expected", "extra").round(2)
).head(6)
```




    shape: (6, 6)
    ┌─────────────────┬────────────┬───────────┬──────┬──────────┬───────┐
    │ player          ┆ team       ┆ wnba_rate ┆ rate ┆ expected ┆ extra │
    │ ---             ┆ ---        ┆ ---       ┆ ---  ┆ ---      ┆ ---   │
    │ str             ┆ str        ┆ f64       ┆ f64  ┆ f64      ┆ f64   │
    ╞═════════════════╪════════════╪═══════════╪══════╪══════════╪═══════╡
    │ Allisha Gray    ┆ Mist       ┆ 0.54      ┆ 1.39 ┆ 1.0      ┆ 0.39  │
    │ Marina Mabrey   ┆ Lunar Owls ┆ 0.46      ┆ 1.28 ┆ 0.92     ┆ 0.36  │
    │ Aaliyah Edwards ┆ Lunar Owls ┆ 0.36      ┆ 1.15 ┆ 0.84     ┆ 0.32  │
    │ Brittney Sykes  ┆ Laces      ┆ 0.47      ┆ 1.24 ┆ 0.93     ┆ 0.3   │
    │ Chelsea Gray    ┆ Rose       ┆ 0.36      ┆ 1.13 ┆ 0.83     ┆ 0.29  │
    │ Kelsey Plum     ┆ Phantom    ┆ 0.56      ┆ 1.22 ┆ 1.02     ┆ 0.19  │
    └─────────────────┴────────────┴───────────┴──────┴──────────┴───────┘



### 5. The chart


```python
fig, ax = plt.subplots(figsize=(8, 5.5))
ax.scatter(test["wnba_rate"], test["rate"], color="#6a3d9a", alpha=0.7, edgecolor="none")
edge = [test["wnba_rate"].min(), test["wnba_rate"].max()]
ax.plot(edge, [start + slope * value for value in edge], color="#ff7f00", linewidth=2, label="Expected from 2025")
residual = test.with_columns(extra=(pl.col("rate") - pl.col("expected"))).sort("extra")
for row in pl.concat([residual.head(3), residual.tail(3)]).iter_rows(named=True):
    ax.annotate(row["player"], (row["wnba_rate"], row["rate"]), xytext=(6, 4), textcoords="offset points", fontsize=9)
ax.set_xlabel(f"WNBA {SEASON - 1}: points a minute")
ax.set_ylabel(f"Unrivaled {SEASON}: points a minute")
ax.set_title("WNBA scorers score in Unrivaled too", loc="left", fontweight="bold")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](40_unrivaled_intro_files/40_unrivaled_intro_18_0.png)



**The answer:** yes, up to a point. The line from one season cut the average miss in the next by about a fifth, and the correlation with the WNBA season
was 0.67. So start your draft with the WNBA's scorers, and expect everyone to score about twice as fast. The players who beat the line by the
most in 2026 were Allisha Gray, Marina Mabrey and Aaliyah Edwards.

Two things this can't see. A player without 300 WNBA minutes the season before isn't here at all: college stars and anyone
who sat out need another source. And two
seasons is all there is, so treat the line as a first guess.

## Where to next

- Every function: [Unrivaled](../unrivaled/reference/unrivaled.md) and the [WNBA](08_wnba_intro.md).
- These functions read the league's pages while you wait, and its terms don't allow collecting them in bulk.
  [Leagues' own feeds](../guides/families/league-feeds.md) has the details.
