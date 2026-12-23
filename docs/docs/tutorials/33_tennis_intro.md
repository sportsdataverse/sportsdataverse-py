---
title: Tennis tutorial
description: "Every ATP and WTA result from ESPN in one call a season, with set scores and seeds, and the WTA's own feed for tournaments and match detail. No key needed."
sidebar_label: Tennis
sidebar_position: 33
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/33_tennis_intro.ipynb
---

# 🎾 Tennis

> This page is the executed notebook [`33_tennis_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/33_tennis_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/33_tennis_intro.ipynb) to run it yourself.

Every ATP and WTA result from ESPN in one call a season, with set scores and seeds, and the WTA's own feed for tournaments and match
detail. No key needed.

The page ends with a [recipe](#recipe-your-player-lost-the-first-set-is-it-over): a player drops the first set. How often do they
still win?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| Results for a day, a month or a season, both tours | [`espn_tennis_scoreboard`](../tennis/reference/site.md#espn_tennis_scoreboard) |
| ATP or WTA rankings, top 150 | [`espn_tennis_rankings`](../tennis/reference/site.md#espn_tennis_rankings) |
| The full WTA ranking list | [`wta_rankings`](../tennis/reference/wta.md#wta_rankings) |
| WTA, WTA 125 and ITF tournaments, with surface and prize money | [`wta_tournaments`](../tennis/reference/wta.md#wta_tournaments) |
| Every match of a WTA tournament | [`wta_tournament_matches`](../tennis/reference/wta.md#wta_tournament_matches) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import tennis

SEASON = 2026
```

## A season of results

`dates` takes a day (`"20260712"`), a month (`"202607"`) or a whole year. One row is one match. A range (`"20260629-20260712"`) works too, but it
returns only the tournaments that start or end inside it.


```python
atp = tennis.espn_tennis_scoreboard(league="atp", dates=str(SEASON))
finals = atp.filter((pl.col("round") == "Final") & (pl.col("draw") == "mens-singles") & (pl.col("major") == True))
finals.select("event_name", "player_1_name", "player_1_sets_won", "player_2_sets_won", "player_2_name")
```




    shape: (4, 5)
    ┌─────────────────┬──────────────────┬───────────────────┬───────────────────┬──────────────────┐
    │ event_name      ┆ player_1_name    ┆ player_1_sets_won ┆ player_2_sets_won ┆ player_2_name    │
    │ ---             ┆ ---              ┆ ---               ┆ ---               ┆ ---              │
    │ str             ┆ str              ┆ i64               ┆ i64               ┆ str              │
    ╞═════════════════╪══════════════════╪═══════════════════╪═══════════════════╪══════════════════╡
    │ Australian Open ┆ Carlos Alcaraz   ┆ 3                 ┆ 1                 ┆ Novak Djokovic   │
    │ Roland Garros   ┆ Flavio Cobolli   ┆ 2                 ┆ 3                 ┆ Alexander Zverev │
    │ Wimbledon       ┆ Jannik Sinner    ┆ 3                 ┆ 1                 ┆ Alexander Zverev │
    │ US Open         ┆ Alexander Zverev ┆ 3                 ┆ 1                 ┆ Ben Shelton      │
    └─────────────────┴──────────────────┴───────────────────┴───────────────────┴──────────────────┘



Two things to know before you count anything. The combined events (the four majors, Indian Wells and others) come back from **both**
`league="atp"` and `league="wta"`, with the men's and the women's draws in each, so drop repeated `match_id`s if you stack the two. And
`event_id` is text, such as `188-2026`: the number is `tournament_id`.


```python
atp.group_by("draw").agg(matches=pl.len(), events=pl.col("event_id").n_unique()).sort("matches", descending=True)
```




    shape: (5, 3)
    ┌────────────────┬─────────┬────────┐
    │ draw           ┆ matches ┆ events │
    │ ---            ┆ ---     ┆ ---    │
    │ str            ┆ u32     ┆ u32    │
    ╞════════════════╪═════════╪════════╡
    │ mens-singles   ┆ 3891    ┆ 60     │
    │ womens-singles ┆ 2253    ┆ 19     │
    │ mens-doubles   ┆ 1276    ┆ 59     │
    │ womens-doubles ┆ 601     ┆ 19     │
    │ mixed-doubles  ┆ 114     ┆ 4      │
    └────────────────┴─────────┴────────┘



## Rankings

ESPN has the top 150 of each tour.


```python
tennis.espn_tennis_rankings(league="atp").select("rank", "previous_rank", "player_name", "country", "points").head(10)
```




    shape: (10, 5)
    ┌──────┬───────────────┬──────────────────┬─────────┬─────────┐
    │ rank ┆ previous_rank ┆ player_name      ┆ country ┆ points  │
    │ ---  ┆ ---           ┆ ---              ┆ ---     ┆ ---     │
    │ i64  ┆ i64           ┆ str              ┆ str     ┆ f64     │
    ╞══════╪═══════════════╪══════════════════╪═════════╪═════════╡
    │ 1    ┆ 1             ┆ Alexander Zverev ┆ Germany ┆ 10350.0 │
    │ 2    ┆ 2             ┆ Jannik Sinner    ┆ Italy   ┆ 7950.0  │
    │ 3    ┆ 3             ┆ Carlos Alcaraz   ┆ Spain   ┆ 7600.0  │
    │ 4    ┆ 4             ┆ Ben Shelton      ┆ USA     ┆ 5570.0  │
    │ 5    ┆ 5             ┆ Daniil Medvedev  ┆ Russia  ┆ 4220.0  │
    │ 6    ┆ 6             ┆ Arthur Fils      ┆ France  ┆ 3825.0  │
    │ 7    ┆ 7             ┆ Flavio Cobolli   ┆ Italy   ┆ 3680.0  │
    │ 8    ┆ 8             ┆ Frances Tiafoe   ┆ USA     ┆ 3590.0  │
    │ 9    ┆ 9             ┆ Taylor Fritz     ┆ USA     ┆ 3300.0  │
    │ 10   ┆ 10            ┆ Rafael Jodar     ┆ Spain   ┆ 3234.0  │
    └──────┴───────────────┴──────────────────┴─────────┴─────────┘



## The WTA's own tournament list

This one goes below the main tour: WTA 125s and the ITF circuit are in it too, each with its surface.


```python
events = tennis.wta_tournaments(from_date=f"{SEASON}-01-01", to_date=f"{SEASON}-12-31")
events.group_by("level").agg(tournaments=pl.len(), biggest_purse=pl.col("prize_money").max()).sort("biggest_purse", descending=True)
```




    shape: (8, 3)
    ┌───────────────┬─────────────┬───────────────┐
    │ level         ┆ tournaments ┆ biggest_purse │
    │ ---           ┆ ---         ┆ ---           │
    │ str           ┆ u32         ┆ i64           │
    ╞═══════════════╪═════════════╪═══════════════╡
    │ Grand Slam    ┆ 4           ┆ 48980000      │
    │ Finals        ┆ 1           ┆ 10000000      │
    │ WTA 1000      ┆ 10          ┆ 9415725       │
    │ WTA 500       ┆ 19          ┆ 5903345       │
    │ WTA 250       ┆ 20          ┆ 283347        │
    │ WTA 125       ┆ 72          ┆ 225000        │
    │ ITF           ┆ 594         ┆ 100000        │
    │ International ┆ 1           ┆ 40000         │
    └───────────────┴─────────────┴───────────────┘



## One tournament, match by match

Take the `tournament_id` from the list above. Wimbledon is 904 here (and 188 at ESPN: the two sources number everything differently, players
included).


```python
wimbledon = tennis.wta_tournament_matches(tournament_id=904, year=SEASON)
wimbledon.filter((pl.col("discipline") == "singles") & (pl.col("draw") == "main")).select(
    "round", "player_a", "seed_a", "player_b", "seed_b", "winner", "score"
).tail(8)
```




    shape: (8, 7)
    ┌───────┬──────────────────┬────────┬──────────────────┬────────┬────────┬─────────────────┐
    │ round ┆ player_a         ┆ seed_a ┆ player_b         ┆ seed_b ┆ winner ┆ score           │
    │ ---   ┆ ---              ┆ ---    ┆ ---              ┆ ---    ┆ ---    ┆ ---             │
    │ str   ┆ str              ┆ i64    ┆ str              ┆ i64    ┆ str    ┆ str             │
    ╞═══════╪══════════════════╪════════╪══════════════════╪════════╪════════╪═════════════════╡
    │ 4     ┆ Madison Keys     ┆ 26     ┆ Linda Noskova    ┆ 9      ┆ b      ┆ 4-6,6(7)-7      │
    │ Q     ┆ Jessica Pegula   ┆ 4      ┆ Coco Gauff       ┆ 7      ┆ b      ┆ 6-4,3-6,3-6     │
    │ Q     ┆ Naomi Osaka      ┆ 14     ┆ Karolina Muchova ┆ 10     ┆ b      ┆ 6(7)-7,4-6      │
    │ Q     ┆ Linda Noskova    ┆ 9      ┆ Elise Mertens    ┆ 25     ┆ a      ┆ 6-3,7-5         │
    │ Q     ┆ Marta Kostyuk    ┆ 12     ┆ Jasmine Paolini  ┆ 13     ┆ a      ┆ 6-3,6-2         │
    │ S     ┆ Karolina Muchova ┆ 10     ┆ Coco Gauff       ┆ 7      ┆ a      ┆ 6-2,1-6,7-6(12) │
    │ S     ┆ Marta Kostyuk    ┆ 12     ┆ Linda Noskova    ┆ 9      ┆ b      ┆ 4-6,4-6         │
    │ F     ┆ Karolina Muchova ┆ 10     ┆ Linda Noskova    ┆ 9      ┆ b      ┆ 2-6,7-5,3-6     │
    └───────┴──────────────────┴────────┴──────────────────┴────────┴────────┴─────────────────┘



## Recipe: your player lost the first set. Is it over?

**The brief:** you are watching a match on your phone and your player has just dropped the first set. You want a number: how often does the
player who loses the first set come back to win, and does it depend on how the set went?

### 1. Two seasons to learn from

Both tours, singles only, finished matches only. A retirement or a walkover isn't a comeback, so keep `STATUS_FINAL`. Filter on `season` too: a
calendar year includes the first days of the next season, which starts in late December.


```python
def singles(season):
    both = [tennis.espn_tennis_scoreboard(league=tour, dates=str(season)) for tour in ("atp", "wta")]
    matches = pl.concat(both, how="diagonal_relaxed").unique("match_id")
    return matches.filter(
        (pl.col("season") == season)
        & pl.col("draw").is_in(["mens-singles", "womens-singles"])
        & (pl.col("match_status") == "STATUS_FINAL")
        & (pl.max_horizontal("player_1_sets_won", "player_2_sets_won") >= 2)
    )


learn = pl.concat([singles(year) for year in (SEASON - 3, SEASON - 2)], how="diagonal_relaxed")
learn.group_by("season", "draw").agg(matches=pl.len()).sort("season", "draw")
```




    shape: (4, 3)
    ┌────────┬────────────────┬─────────┐
    │ season ┆ draw           ┆ matches │
    │ ---    ┆ ---            ┆ ---     │
    │ i64    ┆ str            ┆ u32     │
    ╞════════╪════════════════╪═════════╡
    │ 2023   ┆ mens-singles   ┆ 3921    │
    │ 2023   ┆ womens-singles ┆ 4829    │
    │ 2024   ┆ mens-singles   ┆ 3999    │
    │ 2024   ┆ womens-singles ┆ 5111    │
    └────────┴────────────────┴─────────┘



### 2. Mark the comebacks

A comeback is a match won by the player who lost set one. Men's matches at the majors are best of five, which leaves more time to recover, so
keep those apart.


```python
def mark(matches):
    first_to_player_1 = pl.col("player_1_set_1") > pl.col("player_2_set_1")
    winner_sets = pl.max_horizontal("player_1_sets_won", "player_2_sets_won")
    return matches.filter(pl.col("player_1_set_1") != pl.col("player_2_set_1")).with_columns(
        comeback=first_to_player_1 != (pl.col("winner") == 1),
        loser_games=pl.min_horizontal("player_1_set_1", "player_2_set_1"),
        match_type=pl.when(pl.col("draw") == "womens-singles")
        .then(pl.lit("Women, best of 3"))
        .when(winner_sets == 3)
        .then(pl.lit("Men, best of 5"))
        .otherwise(pl.lit("Men, best of 3")),
    )


learn = mark(learn)
rates = learn.group_by("match_type").agg(matches=pl.len(), comeback=pl.col("comeback").mean().round(3)).sort("comeback")
rates
```




    shape: (3, 3)
    ┌──────────────────┬─────────┬──────────┐
    │ match_type       ┆ matches ┆ comeback │
    │ ---              ┆ ---     ┆ ---      │
    │ str              ┆ u32     ┆ f64      │
    ╞══════════════════╪═════════╪══════════╡
    │ Women, best of 3 ┆ 9940    ┆ 0.177    │
    │ Men, best of 3   ┆ 6873    ┆ 0.191    │
    │ Men, best of 5   ┆ 1047    ┆ 0.25     │
    └──────────────────┴─────────┴──────────┘



### 3. Does the score of the set matter?

It does. After a 6-0, about one player in ten comes back. After a tie-break, it is closer to one in four.


```python
three_sets = learn.filter(pl.col("match_type") != "Men, best of 5")
by_score = (
    three_sets.group_by("match_type", "loser_games")
    .agg(matches=pl.len(), comeback=pl.col("comeback").mean())
    .sort("match_type", "loser_games")
)
by_score.pivot(on="match_type", index="loser_games", values="comeback").with_columns(pl.exclude("loser_games").round(3))
```




    shape: (7, 3)
    ┌─────────────┬────────────────┬──────────────────┐
    │ loser_games ┆ Men, best of 3 ┆ Women, best of 3 │
    │ ---         ┆ ---            ┆ ---              │
    │ i64         ┆ f64            ┆ f64              │
    ╞═════════════╪════════════════╪══════════════════╡
    │ 0           ┆ 0.127          ┆ 0.087            │
    │ 1           ┆ 0.143          ┆ 0.132            │
    │ 2           ┆ 0.144          ┆ 0.149            │
    │ 3           ┆ 0.184          ┆ 0.189            │
    │ 4           ┆ 0.195          ┆ 0.209            │
    │ 5           ┆ 0.207          ┆ 0.191            │
    │ 6           ┆ 0.244          ┆ 0.223            │
    └─────────────┴────────────────┴──────────────────┘



### 4. Try it on two seasons it hasn't seen

A rate is only useful if it holds next year. Predict the comebacks in the two later seasons from the table above, then compare with what happened,
separately for heavy, ordinary and close first sets.


```python
later = mark(pl.concat([singles(year) for year in (SEASON - 1, SEASON)], how="diagonal_relaxed"))
check = later.join(
    by_score.select("match_type", "loser_games", expected="comeback"), on=["match_type", "loser_games"], how="inner"
)
kind = pl.when(pl.col("loser_games") <= 1).then(pl.lit("6-0 or 6-1")).when(pl.col("loser_games") >= 5).then(pl.lit("7-5 or 7-6"))
check.group_by("match_type", first_set=kind.otherwise(pl.lit("6-2 to 6-4"))).agg(
    matches=pl.len(), predicted=pl.col("expected").mean().round(3), actual=pl.col("comeback").mean().round(3)
).sort("match_type", "first_set")
```




    shape: (6, 5)
    ┌──────────────────┬────────────┬─────────┬───────────┬────────┐
    │ match_type       ┆ first_set  ┆ matches ┆ predicted ┆ actual │
    │ ---              ┆ ---        ┆ ---     ┆ ---       ┆ ---    │
    │ str              ┆ str        ┆ u32     ┆ f64       ┆ f64    │
    ╞══════════════════╪════════════╪═════════╪═══════════╪════════╡
    │ Men, best of 3   ┆ 6-0 or 6-1 ┆ 596     ┆ 0.14      ┆ 0.156  │
    │ Men, best of 3   ┆ 6-2 to 6-4 ┆ 3973    ┆ 0.18      ┆ 0.19   │
    │ Men, best of 3   ┆ 7-5 or 7-6 ┆ 1907    ┆ 0.232     ┆ 0.212  │
    │ Women, best of 3 ┆ 6-0 or 6-1 ┆ 2173    ┆ 0.119     ┆ 0.109  │
    │ Women, best of 3 ┆ 6-2 to 6-4 ┆ 7433    ┆ 0.184     ┆ 0.183  │
    │ Women, best of 3 ┆ 7-5 or 7-6 ┆ 2427    ┆ 0.208     ┆ 0.215  │
    └──────────────────┴────────────┴─────────┴───────────┴────────┘



### 5. The chart


```python
fig, ax = plt.subplots(figsize=(8, 4.5))
for name, color in (("Women, best of 3", "#7b3294"), ("Men, best of 3", "#008837")):
    line = by_score.filter(pl.col("match_type") == name)
    ax.plot(line["loser_games"], line["comeback"] * 100, marker="o", color=color, label=name)
ax.set_xticks(range(7), [f"6-{games}" for games in range(5)] + ["7-5", "7-6"])
ax.set_ylim(0, 40)
ax.set_xlabel("Score of the first set they lost")
ax.set_ylabel("Still won the match (%)")
ax.set_title("A closer first set leaves more hope", loc="left", fontweight="bold")
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](33_tennis_intro_files/33_tennis_intro_22_0.png)



**The answer:** it's not over, but it is a long shot. In best of three, the player who loses the first set wins a little under one match in
five, and best of five lifts that to one in four. The score matters as much as the format: a set lost in a tie-break leaves well over half
again the chance that a 6-1 does. The predictions for best of three came out close in the two later seasons. The best-of-five figure comes from the
two learning seasons alone.

Two things this can't see. It doesn't know who was better to begin with, and a top seed who drops a set to a qualifier is a different case
from the qualifier who drops one to the seed (`player_1_seed` and `player_2_seed` are there if you want to split it). And ESPN's list is heavy
on early rounds and qualifying, where mismatches are common.

## Where to next

- Every function: [ESPN tennis](../tennis/reference/site.md) and the [WTA feed](../tennis/reference/wta.md).
- The same kind of question in another sport: [win probability in lacrosse](24_lacrosse_intro.md) or [volleyball's fifth set](39_volleyball_netball_ncaa_intro.md).
- The WTA functions call the tour's site live, page by page. [Leagues' own feeds](../guides/families/league-feeds.md) has the limits and the
  terms.
