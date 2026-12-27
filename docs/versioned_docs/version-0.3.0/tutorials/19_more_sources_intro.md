---
title: More sources tutorial
description: "Four sources that don't have a tour of their own: the NBA G League, Formula 1, TheSportsDB and ESPN's news feed. None needs a key."
sidebar_label: More sources
sidebar_position: 19
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/19_more_sources_intro.ipynb
---

# 🧭 F1, the G League and other sources with `sportsdataverse-py`

> This page is the executed notebook [`19_more_sources_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/19_more_sources_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/19_more_sources_intro.ipynb) to run it yourself.

Four sources that don't have a tour of their own: the NBA G League, Formula 1, TheSportsDB and ESPN's news feed. None needs a key.
The recipe at the end asks a question every F1 team has over the summer: [which driver do you re-sign?](#recipe-which-driver-do-you-re-sign)

## Setup

```sh
pip install "sportsdataverse[sdvplot]"
```

| You want | Use |
|---|---|
| G League tables and scores | `sportsdataverse.nbagl` |
| Formula 1 results, laps, standings | `sportsdataverse.f1` |
| A league that nobody else covers | `sportsdataverse.providers.thesportsdb` |
| Headlines | `sportsdataverse.providers.espn_content` |


```python
from math import comb

import matplotlib.pyplot as plt
import polars as pl
import sdvplot

from sportsdataverse import f1, nbagl
from sportsdataverse.providers import espn_content, thesportsdb

SEASON = 2026
```

## NBA G League

ESPN carries the G League in the same shape as its other leagues. `season` is the year the season ends.
[`espn_nbagl_standings`](../nbagl/reference/site/other.md#espn_nbagl_standings) has one row per team, and sdvplot knows the team colors:


```python
table = nbagl.espn_nbagl_standings(season=SEASON).sort("win_percent", "point_differential")
colors = sdvplot.team_colors("nbagl", [str(team) for team in table["team_id"]])

fig, ax = plt.subplots(figsize=(7, 7.5))
ax.barh(table["team_display_name"], table["win_percent"], color=[c or "#999999" for c in colors])
ax.axvline(0.5, color="#333333", linewidth=0.8)
ax.set_xlabel("winning percentage")
ax.set_xticks([0, 0.25, 0.5, 0.75], [".000", ".250", ".500", ".750"])
ax.set_title("G League regular season, 2025-26", loc="left", weight="bold")
ax.margins(y=0.01)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](19_more_sources_intro_files/19_more_sources_intro_4_0.png)



[`espn_nbagl_scoreboard`](../nbagl/reference/site/other.md#espn_nbagl_scoreboard) takes a date. This is the second game of the 2026
Finals:


```python
nbagl.espn_nbagl_scoreboard(dates="20260410").select(
    "short_name", "away_display_name", "away_score", "home_display_name", "home_score"
)
```




    shape: (1, 5)
    ┌────────────┬───────────────────┬────────────┬───────────────────┬────────────┐
    │ short_name ┆ away_display_name ┆ away_score ┆ home_display_name ┆ home_score │
    │ ---        ┆ ---               ┆ ---        ┆ ---               ┆ ---        │
    │ str        ┆ str               ┆ str        ┆ str               ┆ str        │
    ╞════════════╪═══════════════════╪════════════╪═══════════════════╪════════════╡
    │ GBO @ STO  ┆ Greensboro Swarm  ┆ 119        ┆ Stockton Kings    ┆ 104        │
    └────────────┴───────────────────┴────────────┴───────────────────┴────────────┘



`nbagl_enhanced_pbp`, `nbagl_possessions` and `nbagl_rapm_from_games` go deeper, down to who was on the court. They read
stats.nba.com, which doesn't answer cloud servers, so run those from your own computer.

## Formula 1

Every championship since 1950, from the open [Jolpica](https://github.com/jolpica/jolpica-f1) API. Seasons and rounds are strings.
[`f1_driver_standings`](../f1/reference/f1.md#f1_driver_standings) gives the table after the last race so far:


```python
f1.f1_driver_standings(str(SEASON)).select(
    "position", "driver_given_name", "driver_family_name", "points", "wins"
).head()
```




    shape: (5, 5)
    ┌──────────┬───────────────────┬────────────────────┬────────┬──────┐
    │ position ┆ driver_given_name ┆ driver_family_name ┆ points ┆ wins │
    │ ---      ┆ ---               ┆ ---                ┆ ---    ┆ ---  │
    │ i64      ┆ str               ┆ str                ┆ f64    ┆ i64  │
    ╞══════════╪═══════════════════╪════════════════════╪════════╪══════╡
    │ 1        ┆ Andrea Kimi       ┆ Antonelli          ┆ 442.0  ┆ 10   │
    │ 2        ┆ Max               ┆ Verstappen         ┆ 341.0  ┆ 5    │
    │ 3        ┆ George            ┆ Russell            ┆ 294.0  ┆ 3    │
    │ 4        ┆ Lando             ┆ Norris             ┆ 284.0  ┆ 3    │
    │ 5        ┆ Lewis             ┆ Hamilton           ┆ 283.0  ┆ 1    │
    └──────────┴───────────────────┴────────────────────┴────────┴──────┘



[`f1_results`](../f1/reference/f1.md#f1_results) is one race, one row per car. [`f1_laps`](../f1/reference/additional.md#f1_laps) is
every car's position on every lap. Together they redraw a race, here the season opener:


```python
race = f1.f1_results(str(SEASON), "1")
laps = f1.f1_laps(str(SEASON), "1").with_columns(pl.col("lap_number", "position").cast(pl.Int64))
top = race.sort(pl.col("position").cast(pl.Int64)).head(5)

fig, ax = plt.subplots(figsize=(8.5, 4))
for driver, name, color in zip(
    top["driver_id"], top["driver_family_name"], ["#e10600", "#1f77b4", "#ff8700", "#2a9d8f", "#6c5b7b"]
):
    line = laps.filter(pl.col("driver_id") == driver).sort("lap_number")
    ax.plot(line["lap_number"], line["position"], color=color, linewidth=2)
    ax.text(line["lap_number"][-1] + 0.6, line["position"][-1], name, color=color, va="center", weight="bold")
ax.invert_yaxis()
ax.set_xlabel("lap")
ax.set_ylabel("position")
ax.set_title(f"{race['race_name'][0]} {SEASON}: how the top five got there", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](19_more_sources_intro_files/19_more_sources_intro_10_0.png)



## TheSportsDB

A community database that covers leagues most feeds skip. The free key returns samples: a few leagues, and the top five rows of a
[`thesportsdb_table`](../thesportsdb/reference/thesportsdb.md#thesportsdb_table). That is enough to check the shape before you pay
for a key.


```python
thesportsdb.thesportsdb_leagues().select("id_league", "str_league", "str_sport").head()
```




    shape: (5, 3)
    ┌───────────┬─────────────────────────────┬───────────┐
    │ id_league ┆ str_league                  ┆ str_sport │
    │ ---       ┆ ---                         ┆ ---       │
    │ str       ┆ str                         ┆ str       │
    ╞═══════════╪═════════════════════════════╪═══════════╡
    │ 4328      ┆ English Premier League      ┆ Soccer    │
    │ 4329      ┆ English League Championship ┆ Soccer    │
    │ 4330      ┆ Scottish Premier League     ┆ Soccer    │
    │ 4331      ┆ German Bundesliga           ┆ Soccer    │
    │ 4332      ┆ Italian Serie A             ┆ Soccer    │
    └───────────┴─────────────────────────────┴───────────┘




```python
thesportsdb.thesportsdb_table("4328", "2025-2026").select(
    "int_rank", "str_team", "int_played", "int_win", "int_draw", "int_loss", "int_points"
)
```




    shape: (5, 7)
    ┌──────────┬───────────────────┬────────────┬─────────┬──────────┬──────────┬────────────┐
    │ int_rank ┆ str_team          ┆ int_played ┆ int_win ┆ int_draw ┆ int_loss ┆ int_points │
    │ ---      ┆ ---               ┆ ---        ┆ ---     ┆ ---      ┆ ---      ┆ ---        │
    │ str      ┆ str               ┆ str        ┆ str     ┆ str      ┆ str      ┆ str        │
    ╞══════════╪═══════════════════╪════════════╪═════════╪══════════╪══════════╪════════════╡
    │ 1        ┆ Arsenal           ┆ 38         ┆ 26      ┆ 7        ┆ 5        ┆ 85         │
    │ 2        ┆ Manchester City   ┆ 38         ┆ 23      ┆ 9        ┆ 6        ┆ 78         │
    │ 3        ┆ Manchester United ┆ 38         ┆ 20      ┆ 11       ┆ 7        ┆ 71         │
    │ 4        ┆ Aston Villa       ┆ 38         ┆ 19      ┆ 8        ┆ 11       ┆ 65         │
    │ 5        ┆ Liverpool         ┆ 38         ┆ 17      ┆ 9        ┆ 12       ┆ 60         │
    └──────────┴───────────────────┴────────────┴─────────┴──────────┴──────────┴────────────┘



[`thesportsdb_leagues`](../thesportsdb/reference/thesportsdb.md#thesportsdb_leagues) is where the `4328` comes from: it is the
English Premier League.

## ESPN headlines

[`espn_content_league_news`](../espn_content/reference/espn_content.md#espn_content_league_news) takes ESPN's own names for a sport
and a league. [`espn_content_news`](../espn_content/reference/espn_content.md#espn_content_news) mixes all sports.


```python
espn_content.espn_content_league_news("basketball", "nba", limit="5").select("published", "headline")
```




    shape: (5, 2)
    ┌──────────────────────┬─────────────────────────────────┐
    │ published            ┆ headline                        │
    │ ---                  ┆ ---                             │
    │ str                  ┆ str                             │
    ╞══════════════════════╪═════════════════════════════════╡
    │ 2026-12-22T09:44:38Z ┆ Los Angeles plays Denver, look… │
    │ 2026-12-22T07:03:33Z ┆ Philadelphia faces Houston in … │
    │ 2026-12-22T07:03:32Z ┆ Powell leads Chicago against M… │
    │ 2026-12-22T07:03:31Z ┆ Orlando takes on conference fo… │
    │ 2026-12-22T07:02:48Z ┆ New York hosts Utah on home sk… │
    └──────────────────────┴─────────────────────────────────┘



## Recipe: which driver do you re-sign?

**The brief:** you run a Formula 1 team. It is the middle of the season, one of your two contracts is up, and both drivers want to
stay. They drive the same car, so for once the comparison is fair: one of them has finished ahead of the other in 8 of 12 races.
Is that enough to sign today, or do you wait?

### 1. Know what luck looks like

Before you look at any driver, ask what two *equal* drivers would do. If every race were a coin flip, how often would one of them
be this far ahead after 12?


```python
def by_luck(wins, races=12):
    return 2 * sum(comb(races, k) for k in range(wins, races + 1)) / 2**races


pl.DataFrame(
    {
        "record": [f"{w}-{12 - w} or better" for w in (7, 8, 9, 10)],
        "by_luck": [f"{by_luck(w):.0%}" for w in (7, 8, 9, 10)],
    }
)
```




    shape: (4, 2)
    ┌────────────────┬─────────┐
    │ record         ┆ by_luck │
    │ ---            ┆ ---     │
    │ str            ┆ str     │
    ╞════════════════╪═════════╡
    │ 7-5 or better  ┆ 77%     │
    │ 8-4 or better  ┆ 39%     │
    │ 9-3 or better  ┆ 15%     │
    │ 10-2 or better ┆ 4%      │
    └────────────────┴─────────┘



Two equal drivers go 8-4 or better four times in ten. So set the bar at 9-3 now, before seeing whether it works.

### 2. Get the races

[`f1_season_results`](../f1/reference/additional.md#f1_season_results) reads every finish of a season in about five requests:


```python
results = [f1.f1_season_results(str(season)) for season in range(SEASON - 2, SEASON + 1)]

races = pl.concat(results, how="diagonal_relaxed").select(
    pl.col("season", "round", "position").cast(pl.Int64),
    pl.col("points").cast(pl.Float64),
    team="constructor_name",
    driver="driver_family_name",
)
print(len(races), "finishes")
```

    1464 finishes


### 3. Put the team-mates side by side

Join each race to itself, and keep the pairs who shared a car for at least six races in each half. `ahead` is how often the first
driver finished in front:


```python
HALFWAY = 12

same_car = races.join(races, on=["season", "round", "team"], suffix="_2").filter(pl.col("driver") < pl.col("driver_2"))
first, second = pl.col("round") <= HALFWAY, pl.col("round") > HALFWAY
won = pl.col("position") < pl.col("position_2")
pairs = (
    same_car.group_by("season", "team", "driver", "driver_2")
    .agg(
        races=first.sum(),
        races_after=second.sum(),
        ahead=won.filter(first).mean(),
        ahead_after=won.filter(second).mean(),
        points_lead=(pl.col("points") - pl.col("points_2")).filter(first).sum(),
    )
    .filter((pl.col("races") >= 6) & (pl.col("races_after") >= 6))
)
print(len(pairs), "pairs of team-mates")
```

    30 pairs of team-mates


### 4. Did the leader stay ahead?

Turn every pair around so that the leader at halfway comes first, then look at the second half. Do it for the head-to-head record,
and for the number everybody quotes, the points lead:


```python
def second_half(rows, lead):
    after = pl.when(lead > 0).then("ahead_after").otherwise(1 - pl.col("ahead_after"))
    after = rows.filter(lead != 0).select(after=after)["after"]
    return {
        "pairs": len(after),
        "stayed_ahead": (after > 0.5).sum(),
        "level": (after == 0.5).sum(),
        "passed": (after < 0.5).sum(),
    }


head_to_head = pl.col("ahead") - 0.5
clear = head_to_head.abs() >= 0.25
pl.DataFrame(
    [
        {"at_halfway": "9-3 or better"} | second_half(pairs.filter(clear), head_to_head),
        {"at_halfway": "closer than 9-3"} | second_half(pairs.filter(~clear), head_to_head),
        {"at_halfway": "ahead on points"} | second_half(pairs, pl.col("points_lead")),
    ]
)
```




    shape: (3, 5)
    ┌─────────────────┬───────┬──────────────┬───────┬────────┐
    │ at_halfway      ┆ pairs ┆ stayed_ahead ┆ level ┆ passed │
    │ ---             ┆ ---   ┆ ---          ┆ ---   ┆ ---    │
    │ str             ┆ i64   ┆ i64          ┆ i64   ┆ i64    │
    ╞═════════════════╪═══════╪══════════════╪═══════╪════════╡
    │ 9-3 or better   ┆ 10    ┆ 8            ┆ 2     ┆ 0      │
    │ closer than 9-3 ┆ 18    ┆ 11           ┆ 1     ┆ 6      │
    │ ahead on points ┆ 28    ┆ 16           ┆ 3     ┆ 9      │
    └─────────────────┴───────┴──────────────┴───────┴────────┘



### 5. Show it to the board


```python
leader_first = pairs.with_columns(
    before=pl.max_horizontal("ahead", 1 - pl.col("ahead")),
    after=pl.when(pl.col("ahead") >= 0.5).then("ahead_after").otherwise(1 - pl.col("ahead_after")),
    leader=pl.when(pl.col("ahead") >= 0.5).then("driver").otherwise("driver_2"),
).sort("before", "after")

fig, ax = plt.subplots(figsize=(8, 5))
ax.axhspan(0, 0.5, color="#f3f4f6")
ax.axhline(0.5, color="#333333", linewidth=0.8)
ax.axvline(0.735, color="#333333", linewidth=0.8, linestyle=":")
for row in leader_first.iter_rows(named=True):
    color = "#e10600" if row["before"] >= 0.75 else "#9aa5b1"
    ax.scatter(row["before"], row["after"], s=70, color=color, edgecolor="white", zorder=3)
for season, leader, dx, dy in [
    (2025, "Hülkenberg", -92, -4),
    (2025, "Albon", 8, -4),
    (2025, "Verstappen", -30, 9),
    (2025, "Russell", -20, 9),
    (2025, "Hadjar", 8, -4),
]:
    row = leader_first.row(by_predicate=(pl.col("season") == season) & (pl.col("leader") == leader), named=True)
    ax.annotate(
        f"{leader} {season}", (row["before"], row["after"]), xytext=(dx, dy), textcoords="offset points", fontsize=9
    )
ax.text(0.495, 0.03, "team-mate took over", color="#666666")
ax.set_xlabel("races finished ahead of the team-mate, first 12 rounds")
ax.set_ylabel("and after that")
ax.set_xticks([0.5, 0.75, 1], ["half", "three in four", "all"])
ax.set_yticks([0, 0.5, 1], ["none", "half", "all"])
ax.set_xlim(0.48, 1.03)
ax.set_ylim(0, 1.06)
ax.set_title(
    "No driver with a 9-3 lead was passed by a team-mate\nTeam-mates in Formula 1, 2024 to 2026",
    loc="left",
    weight="bold",
)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](19_more_sources_intro_files/19_more_sources_intro_25_0.png)



### 6. Would another cut-off change your mind?

Ten pairs is a small sample, and round 12 is a choice. Move the line and count again:


```python
def at(cut):
    first, second = pl.col("round") <= cut, pl.col("round") > cut
    rows = same_car.group_by("season", "team", "driver", "driver_2").agg(
        races=first.sum(),
        races_after=second.sum(),
        ahead=won.filter(first).mean(),
        ahead_after=won.filter(second).mean(),
    )
    rows = rows.filter((pl.col("races") >= 6) & (pl.col("races_after") >= 6))
    return second_half(rows.filter(clear), head_to_head)


pl.DataFrame([{"after_round": cut} | at(cut) for cut in range(8, 16)])
```




    shape: (8, 5)
    ┌─────────────┬───────┬──────────────┬───────┬────────┐
    │ after_round ┆ pairs ┆ stayed_ahead ┆ level ┆ passed │
    │ ---         ┆ ---   ┆ ---          ┆ ---   ┆ ---    │
    │ i64         ┆ i64   ┆ i64          ┆ i64   ┆ i64    │
    ╞═════════════╪═══════╪══════════════╪═══════╪════════╡
    │ 8           ┆ 18    ┆ 13           ┆ 1     ┆ 4      │
    │ 9           ┆ 14    ┆ 14           ┆ 0     ┆ 0      │
    │ 10          ┆ 9     ┆ 8            ┆ 1     ┆ 0      │
    │ 11          ┆ 6     ┆ 6            ┆ 0     ┆ 0      │
    │ 12          ┆ 10    ┆ 8            ┆ 2     ┆ 0      │
    │ 13          ┆ 8     ┆ 7            ┆ 0     ┆ 1      │
    │ 14          ┆ 6     ┆ 6            ┆ 0     ┆ 0      │
    │ 15          ┆ 7     ┆ 7            ┆ 0     ┆ 0      │
    └─────────────┴───────┴──────────────┴───────┴────────┘



**The answer:** at 8-4, wait. Equal drivers get that far apart four times in ten, and of the 18 pairs that were closer than 9-3, the
leader was passed in six. At 9-3, sign. All ten drivers who had that lead kept it or finished level, and moving the line to any
round from 9 to 15 gives at most one exception.

Don't let the points table make the choice. The driver with more points at halfway was passed nine times in 28. In 2025, Nico
Hülkenberg led Gabriel Bortoleto by 33 points after 12 races. Almost half of them came from one podium at Silverstone, the
record was 8-4, and Bortoleto finished ahead more often in the rest of the season.

Two cautions. Ten pairs without an exception still leaves room for a real failure rate of one in four, so add a season to the
loop when you can. And a retirement counts as a loss here even when the car broke. Before you use this on your own drivers, take
out the races that were decided in the garage.

## Where to next

- F1 also has [`f1_schedule`](../f1/reference/f1.md#f1_schedule), and qualifying, sprints and pit stops one race per call.
  Jolpica allows 500 requests an hour, so wait a second between calls in a loop.
- [NASCAR, IndyCar and MotoGP](34_motorsport_intro.md): races, standings and what pole is worth.
- The G League has the same functions as the [NBA](04_nba_intro.md), with `nbagl` in the name.
- [Yahoo and Fox](29_yahoo_fox_intro.md) are two more places to get scores, lines and team stats.
- For more leagues, see [other ESPN leagues](15_other_espn_leagues_intro.md), [international basketball](16_international_basketball_intro.md)
  and [European and college hockey](17_european_college_hockey_intro.md).
