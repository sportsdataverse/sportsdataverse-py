---
title: Analysis tools tutorial
description: "Most of sportsdataverse-py fetches data. This page is about the part that works on it: who deserved to win a game, what a moneyline says once the bookmaker's cut is gone, how good a rating really…"
sidebar_label: Analysis tools
sidebar_position: 26
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/26_analysis_tools_intro.ipynb
---

# 🧮 Analysis tools: deserved wins, fair odds and data checks

> This page is the executed notebook [`26_analysis_tools_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/26_analysis_tools_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/26_analysis_tools_intro.ipynb) to run it yourself.

Most of sportsdataverse-py fetches data. This page is about the part that works on it: who deserved to win a game, what a
moneyline says once the bookmaker's cut is gone, how good a rating really is, and whether a play-by-play file can be trusted.

It ends with a [recipe](#recipe-when-your-rating-disagrees-with-the-betting-line-who-is-right): your rating likes the home team
much more than the betting line does. Who is right?

## Setup

```sh
pip install sportsdataverse matplotlib
```

| You want | Use |
|---|---|
| Who deserved to win a football game | [`paper_index_games`](../reference/python-helpers/models-and-calculators.md#paper_index_games) |
| Deserved wins over a season | [`deserved_wins`](../reference/python-helpers/models-and-calculators.md#deserved_wins) |
| A fair chance from two moneylines | [`moneyline_pair_prob`](../reference/subpackages/wexp/models-and-calculators.md#moneyline_pair_prob) |
| A chance from a point spread | [`spread_to_prob`](../reference/subpackages/wexp/models-and-calculators-2.md#spread_to_prob) |
| Every NFL game with its closing line | [`build_nfl_market_oracle`](../reference/subpackages/wexp/models-and-calculators.md#build_nfl_market_oracle) |
| Elo ratings, and a fair test of them | [`elo_predictor`](../reference/subpackages/wexp/models-and-calculators.md#elo_predictor), [`run_backtest`](../reference/subpackages/wexp/models-and-calculators-2.md#run_backtest) |
| Is this game's play-by-play sound? | [`validate_game`](../reference/subpackages/validation.md#validate_game) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import cfb, wexp
from sportsdataverse.analytics import paper_index
from sportsdataverse.validation import validate_game

SEASON = 2025
```

## Who deserved to win?

The Paper Index reads how a football game was played (efficiency, explosive plays, field position, turnovers and a few more) and
gives each team its chance of winning a game that went like that. Two rows per game, and the two shares add up to 1. It needs
only some of the play-by-play columns, listed in `PBP_COLUMNS`:


```python
plays = cfb.load_cfb_pbp(SEASON).select(paper_index.PBP_COLUMNS)
games = paper_index.paper_index_games(plays, "cfb")
print(f"{games['game_id'].n_unique()} games")
games.select("game_id", "team_id", "week", "won", "paper_share", "opp_share").head(4)
```

    956 games





    shape: (4, 6)
    ┌───────────┬─────────┬──────┬───────┬─────────────┬───────────┐
    │ game_id   ┆ team_id ┆ week ┆ won   ┆ paper_share ┆ opp_share │
    │ ---       ┆ ---     ┆ ---  ┆ ---   ┆ ---         ┆ ---       │
    │ i64       ┆ i64     ┆ i64  ┆ bool  ┆ f64         ┆ f64       │
    ╞═══════════╪═════════╪══════╪═══════╪═════════════╪═══════════╡
    │ 401752665 ┆ 52      ┆ 1    ┆ true  ┆ 0.798257    ┆ 0.201743  │
    │ 401752665 ┆ 333     ┆ 1    ┆ false ┆ 0.201743    ┆ 0.798257  │
    │ 401752666 ┆ 8       ┆ 1    ┆ true  ┆ 0.999839    ┆ 0.000161  │
    │ 401752666 ┆ 2010    ┆ 1    ┆ false ┆ 0.000161    ┆ 0.999839  │
    └───────────┴─────────┴──────┴───────┴─────────────┴───────────┘



Which winners deserved it least? The schedule has the names and scores:


```python
schedule = cfb.load_cfb_schedule([SEASON])
sides = pl.concat(
    [
        schedule.select(
            pl.col("game_id").cast(games.schema["game_id"]),
            pl.col(f"{side}_id").cast(games.schema["team_id"]).alias("team_id"),
            team=f"{side}_team",
            points=f"{side}_points",
            opponent=f"{other}_team",
            opp_points=f"{other}_points",
        )
        for side, other in [("home", "away"), ("away", "home")]
    ]
)
games = games.join(sides, on=["game_id", "team_id"])
games.filter(pl.col("won") == True).sort("paper_share").select(
    "week", "team", "points", "opponent", "opp_points", pl.col("paper_share").round(3)
).head(5)
```




    shape: (5, 6)
    ┌──────┬───────────────┬────────┬───────────────────┬────────────┬─────────────┐
    │ week ┆ team          ┆ points ┆ opponent          ┆ opp_points ┆ paper_share │
    │ ---  ┆ ---           ┆ ---    ┆ ---               ┆ ---        ┆ ---         │
    │ i64  ┆ str           ┆ i64    ┆ str               ┆ i64        ┆ f64         │
    ╞══════╪═══════════════╪════════╪═══════════════════╪════════════╪═════════════╡
    │ 4    ┆ UTSA          ┆ 17     ┆ Colorado State    ┆ 16         ┆ 0.005       │
    │ 13   ┆ Akron         ┆ 19     ┆ Bowling Green     ┆ 16         ┆ 0.011       │
    │ 13   ┆ James Madison ┆ 24     ┆ Washington State  ┆ 20         ┆ 0.029       │
    │ 14   ┆ Kent State    ┆ 35     ┆ Northern Illinois ┆ 31         ┆ 0.035       │
    │ 11   ┆ Army          ┆ 14     ┆ Temple            ┆ 13         ┆ 0.053       │
    └──────┴───────────────┴────────┴───────────────────┴────────────┴─────────────┘



### A whole season

Add up a team's shares and you have the wins it deserved. `luck_wins` is real wins minus deserved ones:


```python
names = sides.select("team_id", "team").unique("team_id")
season = paper_index.deserved_wins(games).join(names, on="team_id").sort("luck_wins", descending=True)
table = season.select("team", "games", "wins", pl.col("deserved_wins", "luck_wins", "luck_z").round(1))
pl.concat([table.head(5), table.tail(5)])
```




    shape: (10, 6)
    ┌────────────────┬───────┬──────┬───────────────┬───────────┬────────┐
    │ team           ┆ games ┆ wins ┆ deserved_wins ┆ luck_wins ┆ luck_z │
    │ ---            ┆ ---   ┆ ---  ┆ ---           ┆ ---       ┆ ---    │
    │ str            ┆ i64   ┆ i64  ┆ f64           ┆ f64       ┆ f64    │
    ╞════════════════╪═══════╪══════╪═══════════════╪═══════════╪════════╡
    │ Houston        ┆ 13    ┆ 10   ┆ 7.9           ┆ 2.1       ┆ 1.6    │
    │ Virginia       ┆ 14    ┆ 11   ┆ 9.0           ┆ 2.0       ┆ 2.0    │
    │ Louisiana      ┆ 13    ┆ 6    ┆ 4.0           ┆ 2.0       ┆ 2.0    │
    │ Kennesaw State ┆ 14    ┆ 10   ┆ 8.1           ┆ 1.9       ┆ 1.7    │
    │ James Madison  ┆ 14    ┆ 12   ┆ 10.2          ┆ 1.8       ┆ 2.2    │
    │ Colorado State ┆ 12    ┆ 2    ┆ 4.0           ┆ -2.0      ┆ -2.3   │
    │ Clemson        ┆ 13    ┆ 7    ┆ 9.0           ┆ -2.0      ┆ -2.0   │
    │ Oregon State   ┆ 12    ┆ 2    ┆ 4.4           ┆ -2.4      ┆ -2.3   │
    │ UTEP           ┆ 12    ┆ 2    ┆ 4.4           ┆ -2.4      ┆ -2.1   │
    │ Marshall       ┆ 12    ┆ 5    ┆ 8.0           ┆ -3.0      ┆ -3.0   │
    └────────────────┴───────┴──────┴───────────────┴───────────┴────────┘



`luck_z` puts the same thing in standard deviations. By chance alone about 1 team in 20 lands past 2 in either
direction, so with more than 130 teams a few always do.

## What does a price say?

Two moneylines add up to more than 100%, and the extra is the bookmaker's cut. `moneyline_pair_prob` takes it out and returns the
home team's fair chance. `spread_to_prob` does the same for a point spread, given how widely real results scatter around it
(about 13.5 points in the NFL):


```python
print(f"home −150, away +130:  {wexp.moneyline_pair_prob(-150, 130):.3f}")
print(f"home −500, away +380:  {wexp.moneyline_pair_prob(-500, 380):.3f}")
print(f"home favored by 3:     {wexp.spread_to_prob(3, sigma=13.45):.3f}")
print(f"home favored by 7:     {wexp.spread_to_prob(7, sigma=13.45):.3f}")
```

    home −150, away +130:  0.580
    home −500, away +380:  0.800
    home favored by 3:     0.588
    home favored by 7:     0.699


## Is the file sound?

[`validate_game`](../reference/subpackages/validation.md#validate_game) runs one game's plays through a list of rules: does the score only go up, do the downs
follow each other, does the win probability carry over from play to play? Errors make `ok` false. Warnings are worth a look:


```python
one_game = cfb.load_cfb_pbp(SEASON).filter(pl.col("game_id") == games["game_id"][0])
report = validate_game(one_game, "cfb")
print(f"{report.n_rows} plays, ok: {report.ok}, {len(report.errors)} errors, {len(report.warnings)} warnings")
report.counts_by_rule
```

    172 plays, ok: True, 0 errors, 3 warnings





    {'ytg.start_matches_down_distance_text': 1,
     'flags.rush_pass_not_scrimmage': 1,
     'type.null_abbreviation': 30}



## Recipe: when your rating disagrees with the betting line, who is right?

**The brief:** you keep Elo ratings for the NFL. This week they give the home team a 65% chance and the betting line gives it 45%.
Is that a chance to bet, or a sign that your rating has missed something?

### 1. Get the data

One row per game since 2006, with the closing line turned into a chance (`p_close`), and Elo's chance for the same
game. `run_backtest` goes week by week, so Elo only ever knows the games before:


```python
oracle = wexp.build_nfl_market_oracle(range(2006, 2026))
elo, scores = wexp.run_backtest(oracle, wexp.elo_predictor(), model_id="elo")
print(f"{len(elo):,} games")
elo.columns
```

    5,431 games





    ['league',
     'game_id',
     'season',
     'week',
     'season_type',
     'home_team',
     'away_team',
     'home_team_id',
     'away_team_id',
     'neutral_site',
     'fbs_vs_fbs',
     'home_margin',
     'home_win',
     'spread_close',
     'total_close',
     'ml_home_close',
     'ml_away_close',
     'spread_open',
     'p_close_spread',
     'p_close_ml',
     'p_close',
     'p_home']



### 2. How often do they disagree?


```python
line, rating = pl.col("p_close"), pl.col("p_home")
elo = elo.drop_nulls(["p_close", "p_home", "home_win"]).with_columns(gap=rating - line)
half = pl.when(pl.col("season") < 2016).then(pl.lit("2006 to 2015")).otherwise(pl.lit("2016 to 2025"))
elo = elo.with_columns(years=half)
elo.group_by("years").agg(
    games=pl.len(),
    typical_gap=pl.col("gap").abs().mean().round(3),
    gap_over_10_points=(pl.col("gap").abs() > 0.10).mean().round(3),
    gap_over_20_points=(pl.col("gap").abs() > 0.20).mean().round(3),
).sort("years")
```




    shape: (2, 5)
    ┌──────────────┬───────┬─────────────┬────────────────────┬────────────────────┐
    │ years        ┆ games ┆ typical_gap ┆ gap_over_10_points ┆ gap_over_20_points │
    │ ---          ┆ ---   ┆ ---         ┆ ---                ┆ ---                │
    │ str          ┆ u32   ┆ f64         ┆ f64                ┆ f64                │
    ╞══════════════╪═══════╪═════════════╪════════════════════╪════════════════════╡
    │ 2006 to 2015 ┆ 2666  ┆ 0.068       ┆ 0.234              ┆ 0.029              │
    │ 2016 to 2025 ┆ 2751  ┆ 0.077       ┆ 0.284              ┆ 0.051              │
    └──────────────┴───────┴─────────────┴────────────────────┴────────────────────┘



### 3. Who was right?

Sort the games by how much more Elo likes the home team than the line does, and look at what happened. If Elo knew something,
the real results would sit near its column:


```python
STEP = 0.05
elo = elo.with_columns(step=((pl.col("gap") / STEP).round() * STEP).clip(-0.20, 0.20).round(2))


def compare(*by):
    return elo.group_by(*by).agg(
        games=pl.len(),
        elo=rating.mean().round(3),
        line=line.mean().round(3),
        home_team_won=pl.col("home_win").mean().round(3),
    )


compare("step").sort("step")
```




    shape: (9, 5)
    ┌───────┬───────┬───────┬───────┬───────────────┐
    │ step  ┆ games ┆ elo   ┆ line  ┆ home_team_won │
    │ ---   ┆ ---   ┆ ---   ┆ ---   ┆ ---           │
    │ f64   ┆ u32   ┆ f64   ┆ f64   ┆ f64           │
    ╞═══════╪═══════╪═══════╪═══════╪═══════════════╡
    │ -0.2  ┆ 95    ┆ 0.413 ┆ 0.643 ┆ 0.674         │
    │ -0.15 ┆ 167   ┆ 0.479 ┆ 0.624 ┆ 0.593         │
    │ -0.1  ┆ 444   ┆ 0.507 ┆ 0.602 ┆ 0.583         │
    │ -0.05 ┆ 846   ┆ 0.554 ┆ 0.601 ┆ 0.61          │
    │ 0.0   ┆ 1257  ┆ 0.594 ┆ 0.593 ┆ 0.596         │
    │ 0.05  ┆ 1191  ┆ 0.606 ┆ 0.557 ┆ 0.547         │
    │ 0.1   ┆ 771   ┆ 0.613 ┆ 0.515 ┆ 0.525         │
    │ 0.15  ┆ 397   ┆ 0.629 ┆ 0.482 ┆ 0.476         │
    │ 0.2   ┆ 249   ┆ 0.647 ┆ 0.411 ┆ 0.369         │
    └───────┴───────┴───────┴───────┴───────────────┘



The results follow the line, not Elo. Check the big disagreements in each decade, both ways round:


```python
big = pl.when(pl.col("gap") > 0.10).then(pl.lit("Elo likes home more")).when(pl.col("gap") < -0.10).then(pl.lit("Elo likes away more"))
elo = elo.with_columns(side=big)
compare("side", "years").drop_nulls().sort("side", "years")
```




    shape: (4, 6)
    ┌─────────────────────┬──────────────┬───────┬───────┬───────┬───────────────┐
    │ side                ┆ years        ┆ games ┆ elo   ┆ line  ┆ home_team_won │
    │ ---                 ┆ ---          ┆ ---   ┆ ---   ┆ ---   ┆ ---           │
    │ str                 ┆ str          ┆ u32   ┆ f64   ┆ f64   ┆ f64           │
    ╞═════════════════════╪══════════════╪═══════╪═══════╪═══════╪═══════════════╡
    │ Elo likes away more ┆ 2006 to 2015 ┆ 241   ┆ 0.479 ┆ 0.627 ┆ 0.602         │
    │ Elo likes away more ┆ 2016 to 2025 ┆ 187   ┆ 0.449 ┆ 0.604 ┆ 0.578         │
    │ Elo likes home more ┆ 2006 to 2015 ┆ 383   ┆ 0.62  ┆ 0.467 ┆ 0.47          │
    │ Elo likes home more ┆ 2016 to 2025 ┆ 593   ┆ 0.635 ┆ 0.473 ┆ 0.457         │
    └─────────────────────┴──────────────┴───────┴───────┴───────┴───────────────┘



A last try: maybe Elo is not right on its own but still adds a little. Mix it with the line, and score each mix by its squared
error (the Brier score, lower is better):


```python
def brier(weight):
    mix = weight * rating + (1 - weight) * line
    return ((mix - pl.col("home_win")) ** 2).mean().round(5).alias(f"{weight:.0%} Elo")


elo.group_by("years").agg([brier(w) for w in (0, 0.1, 0.25, 0.5, 1)]).sort("years")
```




    shape: (2, 6)
    ┌──────────────┬─────────┬─────────┬─────────┬─────────┬──────────┐
    │ years        ┆ 0% Elo  ┆ 10% Elo ┆ 25% Elo ┆ 50% Elo ┆ 100% Elo │
    │ ---          ┆ ---     ┆ ---     ┆ ---     ┆ ---     ┆ ---      │
    │ str          ┆ f64     ┆ f64     ┆ f64     ┆ f64     ┆ f64      │
    ╞══════════════╪═════════╪═════════╪═════════╪═════════╪══════════╡
    │ 2006 to 2015 ┆ 0.21174 ┆ 0.21177 ┆ 0.21211 ┆ 0.21348 ┆ 0.21921  │
    │ 2016 to 2025 ┆ 0.21083 ┆ 0.21113 ┆ 0.21197 ┆ 0.2144  ┆ 0.22312  │
    └──────────────┴─────────┴─────────┴─────────┴─────────┴──────────┘



### 4. The chart


```python
steps = compare("step").sort("step")
fig, ax = plt.subplots(figsize=(8, 4.8))
x = 100 * steps["step"]
ax.plot(x, 100 * steps["elo"], color="#d1495b", linewidth=2)
ax.plot(x, 100 * steps["line"], color="#1f6f8b", linewidth=2)
error = 100 * (steps["home_team_won"] * (1 - steps["home_team_won"]) / steps["games"]).sqrt()
ax.errorbar(x, 100 * steps["home_team_won"], yerr=error, fmt="o", color="black", capsize=3)
ax.text(x[-1] + 0.6, 100 * steps["elo"][-1], "Elo said", color="#d1495b", va="center")
ax.text(x[-1] + 0.6, 100 * steps["line"][-1], "the line said", color="#1f6f8b", va="center")
ax.text(-2, 66, "dots: what really happened", ha="center")
ax.set_xlim(-21, 27)
ax.set_xlabel("how much more Elo likes the home team than the line does (points)")
ax.set_ylabel("home team's chance (%)")
ax.set_title("When Elo and the betting line disagree, the line is right", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](26_analysis_tools_intro_files/26_analysis_tools_intro_24_0.png)



**The answer:** the line. When Elo liked the home team at least 10 points more than the line did, it gave that team 63% and the
line gave it 47%. The home team won 46%. The same holds the other way round and in both decades, and mixing in even a tenth of
Elo made the line no better. So a big gap is not a bet. It is a question to answer before kickoff: who is injured, resting or
new that your rating can't see?

This is one simple rating, built from scores alone, against the closing line, the sharpest price there is. A better rating, or a
line from earlier in the week, could do better. Test it the same way: put your own chances in the `p_home` column.

## Where to next

- [Betting odds](12_odds_intro.md): current lines from many books, and more ways to take the cut out.
- [Prediction markets](18_prediction_markets_intro.md): the same question, asked of Kalshi's prices.
- [NFL](03_nfl_intro.md) and [college football](02_cfb_intro.md): the play-by-play behind all of this.
- Every function on this page: [models and calculators](../reference/python-helpers/models-and-calculators.md),
  [win expectancy](../reference/subpackages/wexp/models-and-calculators.md) and [validation](../reference/subpackages/validation.md).
