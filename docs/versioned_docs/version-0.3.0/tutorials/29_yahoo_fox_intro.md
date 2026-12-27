---
title: Yahoo and Fox tutorial
description: "Most of this site runs on ESPN and the leagues' own data. Yahoo and Fox are useful for what those leave out: a full page of season stats for every college football team in one request, betting lines…"
sidebar_label: Yahoo and Fox
sidebar_position: 29
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/29_yahoo_fox_intro.ipynb
---

# 📺 Yahoo and Fox

> This page is the executed notebook [`29_yahoo_fox_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/29_yahoo_fox_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/29_yahoo_fox_intro.ipynb) to run it yourself.

Most of this site runs on ESPN and the leagues' own data. Yahoo and Fox are useful for what those leave out: a full page of
season stats for every college football team in one request, betting lines with the share of bets on each side, and a second
opinion when a score looks wrong. No key needed.

The page ends with a [recipe](#recipe-which-excuse-should-a-coach-use): after a loss the coach blames the penalties. Is that ever true?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| College football scores for a week | [`yahoo_cfb_scoreboard`](../cfb/reference/additional/yahoo-sports-shangrila.md#yahoo_cfb_scoreboard) |
| 100 season stats for every FBS team | [`yahoo_cfb_team_season_stats`](../cfb/reference/additional/yahoo-sports-shangrila.md#yahoo_cfb_team_season_stats) |
| Today's NFL and NBA betting lines | [`yahoo_odds_snapshot`](../reference/python-helpers/yahoo-sports-shangrila.md#yahoo_odds_snapshot) |
| A college football season from Fox | [`fox_cfb_schedule`](../cfb/reference/additional/fox-sports-api.md#fox_cfb_schedule) |
| Fox's box scores and leaders | [`fox_cfb_boxscore`](../cfb/reference/additional/fox-sports-api.md#fox_cfb_boxscore), [`fox_cfb_league_leaders`](../cfb/reference/additional/fox-sports-api.md#fox_cfb_league_leaders) |
| NFL standings and scores from Fox | [`fox_nfl_league_standings`](../nfl/reference/additional/fox-sports-api.md#fox_nfl_league_standings), [`fox_nfl_scoreboard`](../nfl/reference/additional/fox-sports-api.md#fox_nfl_scoreboard) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import cfb, nfl
from sportsdataverse.yahoo_snapshots import yahoo_odds_snapshot

SEASON = 2026
```

## A week of scores from Yahoo


```python
week = cfb.yahoo_cfb_scoreboard(season=2025, week=10)
print(week.height, "games")
week.select("start_date", "away_team", "away_score", "home_score", "home_team", "status").head()
```

    110 games





    shape: (5, 6)
    ┌──────────────────┬──────────────────────┬────────────┬────────────┬─────────────────────┬────────┐
    │ start_date       ┆ away_team            ┆ away_score ┆ home_score ┆ home_team           ┆ status │
    │ ---              ┆ ---                  ┆ ---        ┆ ---        ┆ ---                 ┆ ---    │
    │ str              ┆ str                  ┆ i64        ┆ i64        ┆ str                 ┆ str    │
    ╞══════════════════╪══════════════════════╪════════════╪════════════╪═════════════════════╪════════╡
    │ 2025-10-28-05:00 ┆ James Madison Dukes  ┆ 52         ┆ 20         ┆ Texas State Bobcats ┆ FINAL  │
    │ 2025-10-28-05:00 ┆ UTEP Miners          ┆ 20         ┆ 33         ┆ Kennesaw State Owls ┆ FINAL  │
    │ 2025-10-29-05:00 ┆ Jacksonville State   ┆ 24         ┆ 21         ┆ Middle Tennessee    ┆ FINAL  │
    │                  ┆ Gamecocks            ┆            ┆            ┆ Blue Raiders        ┆        │
    │ 2025-10-29-05:00 ┆ Florida              ┆ 21         ┆ 28         ┆ Missouri State      ┆ FINAL  │
    │                  ┆ International        ┆            ┆            ┆ Bears               ┆        │
    │                  ┆ Panthers             ┆            ┆            ┆                     ┆        │
    │ 2025-10-30-05:00 ┆ Norfolk State        ┆ 20         ┆ 27         ┆ Delaware State      ┆ FINAL  │
    │                  ┆ Spartans             ┆            ┆            ┆ Hornets             ┆        │
    └──────────────────┴──────────────────────┴────────────┴────────────┴─────────────────────┴────────┘



## Today's betting lines

One row for each side of each bet. `wager_percentage` is the share of bets placed on that side, where Yahoo has it. Lines are not
kept, so save them yourself if you want a history:


```python
lines = yahoo_odds_snapshot("nfl")
lines.filter((pl.col("bet_type") == "SPREAD") & pl.col("wager_percentage").is_not_null()).select(
    "as_of_date", "yahoo_game_id", "option_name", "option_value", "odds_american", "wager_percentage"
).head(6)
```




    shape: (6, 6)
    ┌────────────┬──────────────────┬─────────────────┬──────────────┬───────────────┬─────────────────┐
    │ as_of_date ┆ yahoo_game_id    ┆ option_name     ┆ option_value ┆ odds_american ┆ wager_percentag │
    │ ---        ┆ ---              ┆ ---             ┆ ---          ┆ ---           ┆ e               │
    │ date       ┆ str              ┆ str             ┆ f64          ┆ i64           ┆ ---             │
    │            ┆                  ┆                 ┆              ┆               ┆ f64             │
    ╞════════════╪══════════════════╪═════════════════╪══════════════╪═══════════════╪═════════════════╡
    │ 2026-12-22 ┆ nfl.g.2026121702 ┆ LA Chargers     ┆ 9.5          ┆ -107          ┆ 22.03           │
    │            ┆ 4                ┆ +9.5            ┆              ┆               ┆                 │
    │ 2026-12-22 ┆ nfl.g.2026121702 ┆ San Francisco   ┆ -9.5         ┆ -110          ┆ 77.97           │
    │            ┆ 4                ┆ -9.5            ┆              ┆               ┆                 │
    │ 2026-12-22 ┆ nfl.g.2026121902 ┆ Philadelphia    ┆ 11.5         ┆ -111          ┆ 12.72           │
    │            ┆ 1                ┆ +11.5           ┆              ┆               ┆                 │
    │ 2026-12-22 ┆ nfl.g.2026121902 ┆ Seattle -11.5   ┆ -11.5        ┆ -108          ┆ 87.28           │
    │            ┆ 1                ┆                 ┆              ┆               ┆                 │
    │ 2026-12-22 ┆ nfl.g.2026121900 ┆ Buffalo -3.5    ┆ -3.5         ┆ -102          ┆ 33.27           │
    │            ┆ 2                ┆                 ┆              ┆               ┆                 │
    │ 2026-12-22 ┆ nfl.g.2026121900 ┆ Chicago +3.5    ┆ 3.5          ┆ -118          ┆ 66.73           │
    │            ┆ 2                ┆                 ┆              ┆               ┆                 │
    └────────────┴──────────────────┴─────────────────┴──────────────┴───────────────┴─────────────────┘



## A season from Fox

Every game of a season, bowls and playoff included:


```python
fox = cfb.fox_cfb_schedule(season=2025)
print(fox.height, "games")
fox.select("game_id", "away_team", "home_team", "status").tail(3)
```

    934 games





    shape: (3, 4)
    ┌─────────┬───────────────────────┬──────────────────┬────────┐
    │ game_id ┆ away_team             ┆ home_team        ┆ status │
    │ ---     ┆ ---                   ┆ ---              ┆ ---    │
    │ str     ┆ str                   ┆ str              ┆ str    │
    ╞═════════╪═══════════════════════╪══════════════════╪════════╡
    │ 42822   ┆ Miami (FL) Hurricanes ┆ Ole Miss Rebels  ┆ FINAL  │
    │ 42838   ┆ Oregon Ducks          ┆ Indiana Hoosiers ┆ FINAL  │
    │ 42792   ┆ Miami (FL) Hurricanes ┆ Indiana Hoosiers ┆ FINAL  │
    └─────────┴───────────────────────┴──────────────────┴────────┘



The `game_id` opens the box score, one row per number:


```python
box = cfb.fox_cfb_boxscore(fox["game_id"][-1])
box.head(8)
```




    shape: (8, 7)
    ┌─────────┬────────────┬────────────┬─────────┬────────────┬──────┬───────┐
    │ game_id ┆ team       ┆ stat_group ┆ player  ┆ athlete_id ┆ stat ┆ value │
    │ ---     ┆ ---        ┆ ---        ┆ ---     ┆ ---        ┆ ---  ┆ ---   │
    │ str     ┆ str        ┆ str        ┆ str     ┆ str        ┆ str  ┆ str   │
    ╞═════════╪════════════╪════════════╪═════════╪════════════╪══════╪═══════╡
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ com  ┆ 19/32 │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ pct  ┆ 59.4  │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ yds  ┆ 232   │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ avg  ┆ 7.2   │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ td   ┆ 1     │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ int  ┆ 1     │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ C. Beck ┆ 179027     ┆ qbr  ┆ 124.3 │
    │ 42792   ┆ MIAMI (FL) ┆ PASSING    ┆ TOTALS  ┆ null       ┆ com  ┆ 19/32 │
    └─────────┴────────────┴────────────┴─────────┴────────────┴──────┴───────┘



## NFL standings from Fox


```python
nfl.fox_nfl_league_standings().filter(pl.col("section") == "DIVISION").select(team="v1", record="w_l_t", scored="pf", allowed="pa").head(8)
```




    shape: (8, 4)
    ┌──────────┬────────┬────────┬─────────┐
    │ team     ┆ record ┆ scored ┆ allowed │
    │ ---      ┆ ---    ┆ ---    ┆ ---     │
    │ str      ┆ str    ┆ str    ┆ str     │
    ╞══════════╪════════╪════════╪═════════╡
    │ Bills    ┆ 12-2   ┆ 424    ┆ 309     │
    │ Patriots ┆ 8-6    ┆ 314    ┆ 306     │
    │ Jets     ┆ 5-9    ┆ 301    ┆ 328     │
    │ Dolphins ┆ 1-13   ┆ 209    ┆ 371     │
    │ Bengals  ┆ 9-5    ┆ 377    ┆ 316     │
    │ Steelers ┆ 8-5-1  ┆ 276    ┆ 256     │
    │ Browns   ┆ 8-6    ┆ 268    ┆ 280     │
    │ Ravens   ┆ 4-9-1  ┆ 310    ┆ 366     │
    └──────────┴────────┴────────┴─────────┘



## Recipe: Which excuse should a coach use?

**The brief:** the team lost again. At the press conference the coach blames penalties. Last week it was time of possession, and
the week before, third downs. You cover the team. Which of these really goes with losing?

### 1. Get every team, every year

Yahoo's page goes back to 2013, but don't use all of it. Sacks and interceptions are all zero before 2017, and too high in some of
the years after it. From 2022 on the counts look right, so start there. The numbers arrive as text, so turn them into numbers, and
put each stat on a per-game footing:


```python
WANTED = [
    "games_offense",
    "points",
    "points_allowed",
    "team_penalty_yards_lost",
    "third_down_conversion_percentage",
    "interceptions_forced",
    "passing_interceptions",
    "sacks_taken",
]


def season_stats(year):
    table = cfb.yahoo_cfb_team_season_stats(season=year)
    number = {name: pl.col(name).cast(pl.Float64) for name in table.columns if name in WANTED}
    clock = pl.col("time_of_possession_per_game").str.split(":").list
    return table.select(
        "team",
        season=pl.lit(year),
        minutes_of_possession=clock.get(0).cast(pl.Float64) + clock.get(1).cast(pl.Float64) / 60,
        **number,
    )


teams = pl.concat([season_stats(year) for year in range(2022, SEASON + 1)], how="diagonal_relaxed")
per_game = pl.col("games_offense")
teams = teams.select(
    "team",
    "season",
    margin=(pl.col("points") - pl.col("points_allowed")) / per_game,
    penalty_yards=pl.col("team_penalty_yards_lost") / per_game,
    possession="minutes_of_possession",
    third_downs="third_down_conversion_percentage",
    interceptions=(pl.col("interceptions_forced") - pl.col("passing_interceptions")) / per_game,
    sacks_taken=pl.col("sacks_taken") / per_game,
)
print(teams.height, "team seasons")
teams.filter(pl.col("season") == SEASON).sort("margin", descending=True).head()
```

    675 team seasons





    shape: (5, 8)
    ┌────────────┬────────┬───────────┬────────────┬────────────┬────────────┬────────────┬────────────┐
    │ team       ┆ season ┆ margin    ┆ penalty_ya ┆ possession ┆ third_down ┆ intercepti ┆ sacks_take │
    │ ---        ┆ ---    ┆ ---       ┆ rds        ┆ ---        ┆ s          ┆ ons        ┆ n          │
    │ str        ┆ i32    ┆ f64       ┆ ---        ┆ f64        ┆ ---        ┆ ---        ┆ ---        │
    │            ┆        ┆           ┆ f64        ┆            ┆ f64        ┆ f64        ┆ f64        │
    ╞════════════╪════════╪═══════════╪════════════╪════════════╪════════════╪════════════╪════════════╡
    │ Georgia    ┆ 2026   ┆ 29.153846 ┆ 45.0       ┆ 32.9       ┆ 53.1       ┆ 0.538462   ┆ 1.076923   │
    │ Notre Dame ┆ 2026   ┆ 26.083333 ┆ 38.666667  ┆ 31.9       ┆ 47.1       ┆ 0.833333   ┆ 0.416667   │
    │ Wake       ┆ 2026   ┆ 25.923077 ┆ 76.307692  ┆ 29.566667  ┆ 53.2       ┆ 0.384615   ┆ 1.461538   │
    │ Forest     ┆        ┆           ┆            ┆            ┆            ┆            ┆            │
    │ Miami (FL) ┆ 2026   ┆ 21.692308 ┆ 52.846154  ┆ 33.466667  ┆ 53.2       ┆ 0.230769   ┆ 1.230769   │
    │ James      ┆ 2026   ┆ 20.416667 ┆ 75.166667  ┆ 28.75      ┆ 41.3       ┆ 0.25       ┆ 1.083333   │
    │ Madison    ┆        ┆           ┆            ┆            ┆            ┆            ┆            │
    └────────────┴────────┴───────────┴────────────┴────────────┴────────────┴────────────┴────────────┘



`margin` is points scored minus points allowed per game, the best single number for how good a season was. `interceptions` is
the ones you caught minus the ones you threw.

### 2. Line each excuse up with winning

A correlation of 1 or -1 is a perfect match, and 0 is none. The last two columns are the lowest and highest single season, to see if it holds every
year:


```python
EXCUSES = {
    "penalty_yards": "Penalties",
    "possession": "Time of possession",
    "third_downs": "Third downs",
    "interceptions": "Interceptions",
    "sacks_taken": "Sacks taken",
}
rows = []
for stat, label in EXCUSES.items():
    by_year = teams.group_by("season").agg(r=pl.corr(stat, "margin"))["r"]
    overall = teams.select(pl.corr(stat, "margin")).item()
    rows.append({"excuse": label, "link": overall, "lowest": by_year.min(), "highest": by_year.max()})
links = pl.DataFrame(rows).with_columns(pl.col("link", "lowest", "highest").round(2))
links.sort(pl.col("link").abs(), descending=True)
```




    shape: (5, 4)
    ┌────────────────────┬───────┬────────┬─────────┐
    │ excuse             ┆ link  ┆ lowest ┆ highest │
    │ ---                ┆ ---   ┆ ---    ┆ ---     │
    │ str                ┆ f64   ┆ f64    ┆ f64     │
    ╞════════════════════╪═══════╪════════╪═════════╡
    │ Third downs        ┆ 0.63  ┆ 0.57   ┆ 0.68    │
    │ Interceptions      ┆ 0.59  ┆ 0.52   ┆ 0.69    │
    │ Sacks taken        ┆ -0.41 ┆ -0.48  ┆ -0.36   │
    │ Time of possession ┆ 0.2   ┆ 0.08   ┆ 0.41    │
    │ Penalties          ┆ -0.05 ┆ -0.15  ┆ 0.01    │
    └────────────────────┴───────┴────────┴─────────┘



Third downs and interceptions go with winning in every season. Sacks do too, a bit less. Time of possession is weak, and in one season
it was almost nothing. Penalties sit close to zero.

### 3. Say it in points

Compare the best and worst quarter of teams on each one:


```python
points = []
for stat, label in EXCUSES.items():
    low, high = teams[stat].quantile(0.25), teams[stat].quantile(0.75)
    fewest = teams.filter(pl.col(stat) <= low)["margin"].mean()
    most = teams.filter(pl.col(stat) >= high)["margin"].mean()
    points.append({"excuse": label, "low_team": round(low, 1), "high_team": round(high, 1), "gap": abs(most - fewest)})
gaps = pl.DataFrame(points).with_columns(pl.col("gap").round(1)).sort("gap")
gaps.sort("gap", descending=True)
```




    shape: (5, 4)
    ┌────────────────────┬──────────┬───────────┬──────┐
    │ excuse             ┆ low_team ┆ high_team ┆ gap  │
    │ ---                ┆ ---      ┆ ---       ┆ ---  │
    │ str                ┆ f64      ┆ f64       ┆ f64  │
    ╞════════════════════╪══════════╪═══════════╪══════╡
    │ Third downs        ┆ 35.9     ┆ 43.5      ┆ 16.1 │
    │ Interceptions      ┆ -0.2     ┆ 0.3       ┆ 15.6 │
    │ Sacks taken        ┆ 1.5      ┆ 2.5       ┆ 11.1 │
    │ Time of possession ┆ 28.8     ┆ 31.3      ┆ 7.3  │
    │ Penalties          ┆ 45.3     ┆ 60.2      ┆ 1.0  │
    └────────────────────┴──────────┴───────────┴──────┘



### 4. The chart


```python
fig, ax = plt.subplots(figsize=(8, 3.8))
colors = ["#b0b0b0" if name == "Penalties" else "#7b2cbf" for name in gaps["excuse"]]
bars = ax.barh(gaps["excuse"], gaps["gap"], color=colors)
ax.bar_label(bars, fmt="%.1f", padding=4)
ax.set_xlabel("points per game between the best and worst quarter of teams")
ax.set_title("Penalties are the excuse that doesn't hold up", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](29_yahoo_fox_intro_files/29_yahoo_fox_intro_22_0.png)



**The answer:** if the coach blames penalties, ask another question. The most penalized quarter of teams did about one point a game worse
than the cleanest quarter. Third downs and interceptions are worth asking about, with gaps of about 16 points a game.

These numbers show what goes with losing, not what causes it. A team that is far behind has to throw, and that brings
interceptions and sacks. And a season total can't say anything about one night. A flag that wiped out the winning touchdown
really did cost that game.

## Where to next

- [College football](02_cfb_intro.md): play-by-play with win probability.
- [Betting odds](12_odds_intro.md): lines from many sportsbooks, with history.
- [College football recruiting](30_recruiting_intro.md): how much of winning is decided before kickoff.
