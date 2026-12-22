---
title: Plotting with sdvplot tutorial
description: "sportsdataverse gets the data; sdvplot draws it with the right logos and colors."
sidebar_label: Plotting with sdvplot
sidebar_position: 21
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/21_plotting_with_sdvplot.ipynb
---

# 🎨 Team logos and colors with sdvplot

> This page is the executed notebook [`21_plotting_with_sdvplot.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/21_plotting_with_sdvplot.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/21_plotting_with_sdvplot.ipynb) to run it yourself.

`sportsdataverse` gets the data; [`sdvplot`](https://sdvplot.sportsdataverse.org/) draws it with the right logos and colors.
You give it the team names in your table, and it finds the team, the mark that team wore in that season, and its colors.

The page uses NFL data, and the same calls work for every league in sdvplot. It ends with a
[recipe](#recipe-are-the-hot-teams-the-dangerous-ones): your editor wants a "who's hot going into the playoffs" chart, so
make it, and find out whether the headline is true.

## Setup

```sh
pip install "sportsdataverse[sdvplot]"
```

| You want | Use |
|---|---|
| Every play of a season | [`load_nfl_pbp`](../nfl/reference/loaders/pbp.md#load_nfl_pbp) |
| Team totals by week, and the results | [`load_nfl_team_stats`](../nfl/reference/additional/nflverse-data-releases-3.md#load_nfl_team_stats), [`load_nfl_schedule`](../nfl/reference/additional/nflverse-data-releases-3.md#load_nfl_schedule) |
| Any team name, abbreviation or id turned into one id | `sdvplot.resolve` |
| Team colors | `sdvplot.palette`, `sdvplot.team_colors` |
| Logos on a chart | `sdvplot.add_logos` for points, `sdvplot.axis_logos` for axis labels |
| The address of one logo, or the list of teams | `sdvplot.logo_url`, `sdvplot.teams` |

Logos are downloaded the first time you draw them and kept on your computer after that. They belong to the teams and leagues.


```python
import matplotlib.pyplot as plt
import numpy as np
import polars as pl
import sdvplot
from sportsdataverse import nfl

SEASON = 2025
```

## Find a team

`resolve` takes whatever your table has. The Raiders are one franchise, whichever city or spelling you use:


```python
sdvplot.resolve(["LV", "OAK", "Las Vegas Raiders"], "nfl")
```




    ['13', '13', '13']



With `season=`, `logo_url` gives the mark a team wore that year. The Rams have worn two, and a 2015 chart should have the old one:


```python
for season in [2015, 2025]:
    print(season, sdvplot.logo_url("LA", "nfl", season=season))
```

    2015 https://sdv.nyc3.cdn.digitaloceanspaces.com/assets/public/sha256/51/519d52b92508ba622c6084c1845313d6ac4bc67269575e175128ecc6db26d27e.png
    2025 https://sdv.nyc3.cdn.digitaloceanspaces.com/assets/public/sha256/e2/e289b738a5e1259cccea921bee02eec881d35b4241761a8c4e12fe5964cab75c.png


`palette` returns a dictionary, which is what most plotting libraries want, and `team_colors` returns a list in the order you ask:


```python
print(sdvplot.palette("nfl", teams=["KC", "BAL", "DET"]))
print(sdvplot.team_colors("nfl", ["KC", "BAL", "DET"], which="secondary"))
```

    {'KC': '#e31837', 'BAL': '#241773', 'DET': '#0076b6'}
    ['#ffb612', '#9e7c0c', '#b0b7bc']


`teams` is the whole index, for when you need full names or conferences:


```python
sdvplot.teams("nfl").select("abbr", "name", "conference", "color_primary", "color_secondary").head()
```




    shape: (5, 5)
    ┌──────┬────────────────────┬──────────────────────────────┬───────────────┬─────────────────┐
    │ abbr ┆ name               ┆ conference                   ┆ color_primary ┆ color_secondary │
    │ ---  ┆ ---                ┆ ---                          ┆ ---           ┆ ---             │
    │ str  ┆ str                ┆ str                          ┆ str           ┆ str             │
    ╞══════╪════════════════════╪══════════════════════════════╪═══════════════╪═════════════════╡
    │ ATL  ┆ Atlanta Falcons    ┆ National Football Conference ┆ #a71930       ┆ #000000         │
    │ TEN  ┆ Tennessee Titans   ┆ American Football Conference ┆ #4495d2       ┆ #d50a0a         │
    │ IND  ┆ Indianapolis Colts ┆ American Football Conference ┆ #002c5f       ┆ #a5acaf         │
    │ KC   ┆ Kansas City Chiefs ┆ American Football Conference ┆ #e31837       ┆ #ffb612         │
    │ LV   ┆ Las Vegas Raiders  ┆ American Football Conference ┆ #000000       ┆ #a5acaf         │
    └──────┴────────────────────┴──────────────────────────────┴───────────────┴─────────────────┘



## Get something to draw

Expected points added (EPA) says how much each play helped. Average it by the team with the ball for the offense, and by the
team without it for the defense.


```python
plays = nfl.load_nfl_pbp([SEASON]).filter(
    (pl.col("season_type") == "REG") & ((pl.col("pass") == 1) | (pl.col("rush") == 1)) & pl.col("epa").is_not_null()
)
offense = plays.group_by(team="posteam").agg(offense=pl.col("epa").mean())
defense = plays.group_by(team="defteam").agg(defense=pl.col("epa").mean())
team_epa = offense.join(defense, on="team").sort("offense", descending=True)
team_epa.head()
```




    shape: (5, 3)
    ┌──────┬──────────┬───────────┐
    │ team ┆ offense  ┆ defense   │
    │ ---  ┆ ---      ┆ ---       │
    │ str  ┆ f64      ┆ f64       │
    ╞══════╪══════════╪═══════════╡
    │ LA   ┆ 0.143808 ┆ -0.035835 │
    │ NE   ┆ 0.137014 ┆ -0.026569 │
    │ BUF  ┆ 0.124661 ┆ 0.008573  │
    │ GB   ┆ 0.111515 ┆ 0.046366  │
    │ DAL  ┆ 0.096959 ┆ 0.143149  │
    └──────┴──────────┴───────────┘



## Every team as its logo

`add_logos` puts a logo at each point. Draw an invisible scatter first, because matplotlib needs it to set the axes.


```python
fig, ax = plt.subplots(figsize=(8, 7))
ax.scatter(team_epa["offense"], team_epa["defense"], s=0)
ax.margins(0.08)
sdvplot.add_logos(
    ax, team_epa["offense"], team_epa["defense"], team_epa["team"], league="nfl", season=SEASON, height=0.06
)
ax.invert_yaxis()
ax.axhline(0, color="lightgrey", lw=0.8, zorder=0)
ax.axvline(0, color="lightgrey", lw=0.8, zorder=0)
ax.set_xlabel("Offense: EPA per play")
ax.set_ylabel("Defense: EPA per play allowed (good defenses at the top)")
ax.set_title(f"The best NFL teams of {SEASON} are at the top right")
plt.show()
```



![png](21_plotting_with_sdvplot_files/21_plotting_with_sdvplot_14_0.png)



## Bars in team colors

Bars take the list from `team_colors`. `axis_logos` then swaps the abbreviations under the bars for logos, so call it last.


```python
top = team_epa.head(12)

fig, ax = plt.subplots(figsize=(9, 4))
ax.bar(top["team"], top["offense"], color=sdvplot.team_colors("nfl", top["team"]))
ax.set_ylabel("EPA per play")
ax.set_title(f"The twelve best NFL offenses of {SEASON}")
sdvplot.axis_logos(ax, "x", league="nfl", season=SEASON, height=0.1)
plt.show()
```



![png](21_plotting_with_sdvplot_files/21_plotting_with_sdvplot_16_0.png)



## Recipe: are the hot teams the dangerous ones?

**The brief:** the NFL regular season is over, and you make the charts for a newsletter. The editor wants one picture of who is
hot going into the playoffs, under the headline "Peaking at the right time". You have the afternoon to make it, and to check
that it is true.

### 1. Get the data

[`load_nfl_team_stats`](../nfl/reference/additional/nflverse-data-releases-3.md#load_nfl_team_stats) has every team's EPA by week. Twenty seasons gives
enough playoff games to test the headline.


```python
SEASONS = list(range(2006, SEASON + 1))

weeks = (
    nfl.load_nfl_team_stats(SEASONS)
    .filter(pl.col("season_type") == "REG")
    .select(
        "season",
        "week",
        "team",
        "opponent_team",
        epa=pl.col("passing_epa") + pl.col("rushing_epa"),
        plays=pl.col("attempts") + pl.col("sacks_suffered") + pl.col("carries"),
    )
)
playoffs = nfl.load_nfl_schedule(SEASONS).filter(pl.col("game_type").is_in(["WC", "DIV", "CON", "SB"]))
print(len(playoffs), "playoff games")
```

    232 playoff games


### 2. Measure the season and the finish

A team's number is its EPA per play minus its opponents'. Work it out for the whole season, for the last six weeks, and for
everything before that.


```python
opponents = weeks.select("season", "week", opponent_team="team", their_epa="epa", their_plays="plays")
games = weeks.join(opponents, on=["season", "week", "opponent_team"]).with_columns(
    late=pl.col("week") > pl.col("week").max().over("season") - 6
)


def margin(rows):
    ours = pl.col("epa").filter(rows).sum() / pl.col("plays").filter(rows).sum()
    theirs = pl.col("their_epa").filter(rows).sum() / pl.col("their_plays").filter(rows).sum()
    return ours - theirs


form = games.group_by("season", "team").agg(
    season_long=margin(pl.lit(True)), before=margin(~pl.col("late")), last_six=margin(pl.col("late"))
)
form = form.with_columns(change=pl.col("last_six") - pl.col("before"))
form.filter(pl.col("season") == SEASON).sort("change", descending=True).head()
```




    shape: (5, 6)
    ┌────────┬──────┬─────────────┬───────────┬──────────┬──────────┐
    │ season ┆ team ┆ season_long ┆ before    ┆ last_six ┆ change   │
    │ ---    ┆ ---  ┆ ---         ┆ ---       ┆ ---      ┆ ---      │
    │ i32    ┆ str  ┆ f64         ┆ f64       ┆ f64      ┆ f64      │
    ╞════════╪══════╪═════════════╪═══════════╪══════════╪══════════╡
    │ 2025   ┆ JAX  ┆ 0.110122    ┆ 0.015753  ┆ 0.289983 ┆ 0.27423  │
    │ 2025   ┆ NO   ┆ -0.002549   ┆ -0.099866 ┆ 0.171717 ┆ 0.271583 │
    │ 2025   ┆ MIN  ┆ -0.020606   ┆ -0.098541 ┆ 0.133217 ┆ 0.231758 │
    │ 2025   ┆ CIN  ┆ -0.093274   ┆ -0.169699 ┆ 0.058539 ┆ 0.228239 │
    │ 2025   ┆ NYG  ┆ -0.05053    ┆ -0.091792 ┆ 0.059746 ┆ 0.151538 │
    └────────┴──────┴─────────────┴───────────┴──────────┴──────────┘



### 3. Join teams that moved

The schedule calls the old Raiders, Chargers and Rams `OAK`, `SD` and `STL`, and the stats file uses today's names. A plain join
would lose their games without a word. `resolve` gives both tables the same id:


```python
form = form.with_columns(id=pl.Series(sdvplot.resolve(form["team"], "nfl")))
tests = playoffs.select(
    "season", "game_type", "home_team", "away_team", points=pl.col("home_score") - pl.col("away_score")
)
for side in ["home", "away"]:
    ids = pl.Series(f"{side}_id", sdvplot.resolve(tests[f"{side}_team"], "nfl"))
    numbers = form.select("season", pl.col("id", "season_long", "last_six", "change").name.prefix(f"{side}_"))
    tests = tests.with_columns(ids).join(numbers, on=["season", f"{side}_id"])

tests = tests.with_columns(
    (pl.col(f"home_{name}") - pl.col(f"away_{name}")).alias(name) for name in ["season_long", "last_six", "change"]
)
print(len(tests), "playoff games, so none were lost")
```

    232 playoff games, so none were lost


### 4. Is the headline true?

Pick every playoff game by three rules: the better team over the season, the better team over the last six weeks, and the team
that improved more.


```python
home_won = pl.col("points") > 0
tests.select(
    better_all_season=((pl.col("season_long") > 0) == home_won).mean().round(2),
    better_last_six_weeks=((pl.col("last_six") > 0) == home_won).mean().round(2),
    improved_more=((pl.col("change") > 0) == home_won).mean().round(2),
)
```




    shape: (1, 3)
    ┌───────────────────┬───────────────────────┬───────────────┐
    │ better_all_season ┆ better_last_six_weeks ┆ improved_more │
    │ ---               ┆ ---                   ┆ ---           │
    │ f64               ┆ f64                   ┆ f64           │
    ╞═══════════════════╪═══════════════════════╪═══════════════╡
    │ 0.6               ┆ 0.62                  ┆ 0.49          │
    └───────────────────┴───────────────────────┴───────────────┘



Teams that are good late are mostly teams that were good all along, so the first two rules pick mostly the same winners.
Improvement alone does no better than a coin. To separate them, fit the final margin on both at once: the season number, and how
far the last six weeks were above or below it.


```python
X = np.column_stack([np.ones(len(tests)), tests["season_long"], tests["last_six"] - tests["season_long"]])
y = tests["points"].to_numpy()
weights, *_ = np.linalg.lstsq(X, y, rcond=None)
noise = ((y - X @ weights) ** 2).sum() / (len(y) - 3)
errors = np.sqrt(noise * np.diag(np.linalg.inv(X.T @ X)))
for name, weight, error in zip(["season", "hot finish"], weights[1:], errors[1:]):
    print(f"{name:>10}: 0.1 EPA per play is worth {weight / 10:.1f} points, give or take {error / 10:.1f}")
```

        season: 0.1 EPA per play is worth 3.4 points, give or take 1.0
    hot finish: 0.1 EPA per play is worth 0.1 points, give or take 0.8


### 5. The chart

The editor still gets the picture. It now shows the thing that matters: how good each team was before the last six weeks, how
good it was after, and who won in the end.


```python
now = playoffs.filter(pl.col("season") == SEASON)
field = form.filter(
    (pl.col("season") == SEASON) & pl.col("team").is_in(now["home_team"].to_list() + now["away_team"].to_list())
)
final = now.filter(pl.col("game_type") == "SB").row(0, named=True)
champion = final["home_team"] if final["home_score"] > final["away_score"] else final["away_team"]
winner = field.filter(pl.col("team") == champion)

fig, ax = plt.subplots(figsize=(9, 8))
ax.scatter(field["before"], field["last_six"], s=0)
ax.scatter(
    winner["before"], winner["last_six"], s=1900, facecolors="none", edgecolors="#d4a017", linewidths=2.5, zorder=30
)
ax.margins(0.12)
low, high = ax.get_xlim()
ax.plot([low, high], [low, high], color="lightgrey", lw=1, zorder=0)
ax.set_xlim(low, high)
sdvplot.add_logos(ax, field["before"], field["last_six"], field["team"], league="nfl", season=SEASON, height=0.055)
ax.text(0.03, 0.96, "Better in the last six weeks", transform=ax.transAxes, color="grey", va="top")
ax.text(0.97, 0.04, "Worse in the last six weeks", transform=ax.transAxes, color="grey", ha="right")
ax.set_xlabel("EPA per play margin before the last six weeks")
ax.set_ylabel("EPA per play margin in the last six weeks")
ax.set_title(f"The {SEASON} playoff field. The gold ring won it")
plt.show()
```



![png](21_plotting_with_sdvplot_files/21_plotting_with_sdvplot_28_0.png)



**The answer:** run the chart, but not the headline. Over 20 seasons the team that improved more won just under half of its
playoff games. How good a team was over the whole season predicts the margin, and once you know that, finishing 0.1 EPA per
play hotter adds about a tenth of a point, with an error several times that size. "Peaking at the right time" is a story people tell afterwards.

A fair headline is "Who was good all year, and who got better". One caution: 232 games is enough to rule out a big effect
of form, not a small one, and the numbers do not know that a quarterback came back in week 14.

To use it elsewhere, swap in another league's team stats and change `"nfl"` in the `sdvplot` calls. For college football that is
[`load_cfb_team_box`](../cfb/reference/loaders/team.md#load_cfb_team_box) and `"cfb"`.

## Where to next

- Shot charts need a playing surface as well: `sdvplot.surface` draws it and `sdvplot.court_coords` moves the shots onto it. See
  the [NBA](04_nba_intro.md), [NHL](07_nhl_intro.md) and [soccer](13_soccer_intro.md) pages.
- `add_logos` and `axis_logos` also work on plotly, altair, bokeh and others. The [sdvplot docs](https://sdvplot.sportsdataverse.org/)
  have a page for each, and more recipes like the one above.
- In R, the same charts come from [sdvplotR](https://sdvplotR.sportsdataverse.org/).
