---
title: Injuries, weather and more tutorial
description: "Who is hurt, what the weather was, and the basketball played when the NBA isn't: Summer League and the Olympics."
sidebar_label: Injuries, weather and more
sidebar_position: 32
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/32_injuries_weather_intro.ipynb
---

# 🩹 Injury reports, weather and summer hoops

> This page is the executed notebook [`32_injuries_weather_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/32_injuries_weather_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/32_injuries_weather_intro.ipynb) to run it yourself.

Who is hurt, what the weather was, and the basketball played when the NBA isn't: Summer League and the Olympics.

The page ends with a [recipe](#recipe-does-questionable-mean-theyll-play): your player is listed as Questionable. Does that mean
they'll play?

## Setup

```sh
pip install "sportsdataverse[all]" matplotlib
```

| You want | Use |
|---|---|
| The NBA's injury report, as it stood at any time | [`nba_injury_report`](../nba/reference/additional/nba-official-injury-report.md#nba_injury_report) |
| Every NBA report of a season | [`load_nba_stats_injury_report`](../nba/reference/loaders/stats.md#load_nba_stats_injury_report) |
| The WNBA's injury report | [`wnba_injury_report`](../wnba/reference/additional/wnba-official-injury-report.md#wnba_injury_report) |
| The weather that happened at an airport | [`weather_observed`](../reference/subpackages/venues.md#weather_observed) |
| Any airport or stadium in the world, back to 1940 | [`weather_reanalysis`](../reference/subpackages/venues.md#weather_reanalysis) |
| Las Vegas Summer League | [`espn_nbasl_lv_scoreboard`](../nbasl_lv/reference/site/other.md#espn_nbasl_lv_scoreboard), [`espn_nbasl_lv_summary`](../nbasl_lv/reference/site/other.md#espn_nbasl_lv_summary) |
| Olympic basketball | [`espn_olympics_mbk_scoreboard`](../olympics_mbk/reference/site/other.md#espn_olympics_mbk_scoreboard), [`espn_olympics_wbk_scoreboard`](../olympics_wbk/reference/site/other.md#espn_olympics_wbk_scoreboard) |


```python
import datetime as dt

import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import nba, venues, wnba
from sportsdataverse.basketball import nbasl_lv, olympics_mbk, olympics_wbk

SEASON = 2026
```

## The official injury report

NBA teams have to say who is hurt, and the league publishes the list many times a day. Ask for any date and time and you get the
report as it read then. This is the 5:30 PM one, shortly before the evening's first games:


```python
report = nba.nba_injury_report(report_time=dt.datetime(2026, 1, 15, 17, 30))
print(report.height, "names")
report.select("matchup", "team", "player_name", "current_status", "reason").head()
```

    155 names





    shape: (5, 5)
    ┌─────────┬───────────────────┬─────────────────┬────────────────┬─────────────────────────────────┐
    │ matchup ┆ team              ┆ player_name     ┆ current_status ┆ reason                          │
    │ ---     ┆ ---               ┆ ---             ┆ ---            ┆ ---                             │
    │ str     ┆ str               ┆ str             ┆ str            ┆ str                             │
    ╞═════════╪═══════════════════╪═════════════════╪════════════════╪═════════════════════════════════╡
    │ MEM@ORL ┆ Memphis Grizzlies ┆ Clarke, Brandon ┆ Out            ┆ Injury/Illness - Right Calf; S… │
    │ MEM@ORL ┆ Memphis Grizzlies ┆ Edey, Zach      ┆ Out            ┆ Injury/Illness - Left Ankle; S… │
    │ MEM@ORL ┆ Memphis Grizzlies ┆ Jerome, Ty      ┆ Out            ┆ Injury/Illness - Right Calf; S… │
    │ MEM@ORL ┆ Memphis Grizzlies ┆ Mashack, Jahmai ┆ Out            ┆ G League - Two-Way              │
    │ MEM@ORL ┆ Memphis Grizzlies ┆ Morant, Ja      ┆ Out            ┆ Injury/Illness - Right Calf; C… │
    └─────────┴───────────────────┴─────────────────┴────────────────┴─────────────────────────────────┘



The WNBA does the same:


```python
wnba.wnba_injury_report(dt.date(2026, 8, 15)).select("matchup", "player_name", "current_status", "reason").head()
```




    shape: (5, 4)
    ┌─────────┬──────────────────┬────────────────┬─────────────────────────────────┐
    │ matchup ┆ player_name      ┆ current_status ┆ reason                          │
    │ ---     ┆ ---              ┆ ---            ┆ ---                             │
    │ str     ┆ str              ┆ str            ┆ str                             │
    ╞═════════╪══════════════════╪════════════════╪═════════════════════════════════╡
    │ NYL@CON ┆ Fiebich, Leonie  ┆ Out            ┆ Injury/Illness - Left Foot; No… │
    │ NYL@CON ┆ Ionescu, Sabrina ┆ Out            ┆ Injury/Illness - Left Foot; L.… │
    │ NYL@CON ┆ Sabally, Satou   ┆ Out            ┆ Injury/Illness - Head; Not Wit… │
    │ NYL@CON ┆ Edwards, Aaliyah ┆ Out            ┆ Injury/Illness - Left Ankle; -  │
    │ NYL@CON ┆ Griner, Brittney ┆ Out            ┆ Injury/Illness - Left Knee; -   │
    └─────────┴──────────────────┴────────────────┴─────────────────────────────────┘



## The weather at kickoff

Every big American airport records the weather at least once an hour. This is Buffalo's airport on a January afternoon. Times are in
UTC, five hours ahead of Buffalo in winter:


```python
UTC = dt.timezone.utc
weather = venues.weather_observed(
    "KBUF", dt.datetime(2026, 1, 10, 17, tzinfo=UTC), dt.datetime(2026, 1, 10, 21, tzinfo=UTC)
)
weather.select("valid_time", "temp_c", "wind_speed_kt", "wind_gust_kt", "precip_1h_in").head()
```




    shape: (5, 5)
    ┌─────────────────────────┬────────┬───────────────┬──────────────┬──────────────┐
    │ valid_time              ┆ temp_c ┆ wind_speed_kt ┆ wind_gust_kt ┆ precip_1h_in │
    │ ---                     ┆ ---    ┆ ---           ┆ ---          ┆ ---          │
    │ datetime[μs, UTC]       ┆ f64    ┆ f64           ┆ f64          ┆ f64          │
    ╞═════════════════════════╪════════╪═══════════════╪══════════════╪══════════════╡
    │ 2026-01-10 17:12:00 UTC ┆ 3.89   ┆ 8.0           ┆ null         ┆ 0.0          │
    │ 2026-01-10 17:54:00 UTC ┆ 4.44   ┆ 10.0          ┆ null         ┆ 0.0          │
    │ 2026-01-10 18:54:00 UTC ┆ 4.44   ┆ 11.0          ┆ null         ┆ 0.0          │
    │ 2026-01-10 19:54:00 UTC ┆ 4.44   ┆ 7.0           ┆ null         ┆ 0.0001       │
    │ 2026-01-10 20:54:00 UTC ┆ 3.89   ┆ 7.0           ┆ null         ┆ 0.03         │
    └─────────────────────────┴────────┴───────────────┴──────────────┴──────────────┘



## Summer League

Each summer league has its own module. This is one day in Las Vegas:


```python
summer = nbasl_lv.espn_nbasl_lv_scoreboard(dates="20260710")
summer.select("game_id", "away_display_name", "away_score", "home_display_name", "home_score")
```




    shape: (8, 5)
    ┌───────────┬────────────────────────┬────────────┬────────────────────┬────────────┐
    │ game_id   ┆ away_display_name      ┆ away_score ┆ home_display_name  ┆ home_score │
    │ ---       ┆ ---                    ┆ ---        ┆ ---                ┆ ---        │
    │ i64       ┆ str                    ┆ str        ┆ str                ┆ str        │
    ╞═══════════╪════════════════════════╪════════════╪════════════════════╪════════════╡
    │ 401881828 ┆ Milwaukee Bucks        ┆ 86         ┆ Miami Heat         ┆ 119        │
    │ 401881829 ┆ Cleveland Cavaliers    ┆ 93         ┆ Indiana Pacers     ┆ 99         │
    │ 401881830 ┆ Brooklyn Nets          ┆ 91         ┆ New York Knicks    ┆ 65         │
    │ 401881831 ┆ Houston Rockets        ┆ 97         ┆ Denver Nuggets     ┆ 86         │
    │ 401879489 ┆ Chicago Bulls          ┆ 96         ┆ Memphis Grizzlies  ┆ 97         │
    │ 401881832 ┆ Boston Celtics         ┆ 83         ┆ Toronto Raptors    ┆ 80         │
    │ 401881833 ┆ Oklahoma City Thunder  ┆ 84         ┆ Los Angeles Lakers ┆ 96         │
    │ 401881834 ┆ Portland Trail Blazers ┆ 79         ┆ Phoenix Suns       ┆ 81         │
    └───────────┴────────────────────────┴────────────┴────────────────────┴────────────┘



[`espn_nbasl_lv_summary`](../nbasl_lv/reference/site/other.md#espn_nbasl_lv_summary) has the box score of a game:


```python
box = nbasl_lv.espn_nbasl_lv_summary(event_id=summer["game_id"][0])["boxscore_player"]
box.select("team_abbreviation", "athlete_display_name", "minutes", "points", "rebounds", "assists").sort(
    pl.col("points").cast(pl.Int64, strict=False), descending=True, nulls_last=True
).head()
```




    shape: (5, 6)
    ┌───────────────────┬──────────────────────┬─────────┬────────┬──────────┬─────────┐
    │ team_abbreviation ┆ athlete_display_name ┆ minutes ┆ points ┆ rebounds ┆ assists │
    │ ---               ┆ ---                  ┆ ---     ┆ ---    ┆ ---      ┆ ---     │
    │ str               ┆ str                  ┆ str     ┆ str    ┆ str      ┆ str     │
    ╞═══════════════════╪══════════════════════╪═════════╪════════╪══════════╪═════════╡
    │ MIA               ┆ Ryan Conwell         ┆ 27      ┆ 19     ┆ 1        ┆ 3       │
    │ MIA               ┆ Jahmir Young         ┆ 20      ┆ 19     ┆ 2        ┆ 7       │
    │ MIL               ┆ Brayden Burries      ┆ 22      ┆ 18     ┆ 3        ┆ 3       │
    │ MIL               ┆ Pete Nance           ┆ 26      ┆ 16     ┆ 7        ┆ 0       │
    │ MIA               ┆ Tre White            ┆ 24      ┆ 16     ┆ 10       ┆ 2       │
    └───────────────────┴──────────────────────┴─────────┴────────┴──────────┴─────────┘



## The Olympics

The medal games in Paris, men and women:


```python
finals = pl.concat(
    [
        olympics_mbk.espn_olympics_mbk_scoreboard(dates="20240810"),
        olympics_wbk.espn_olympics_wbk_scoreboard(dates="20240811"),
    ],
    how="diagonal_relaxed",
)
finals.select("date", "home_display_name", "home_score", "away_display_name", "away_score")
```




    shape: (4, 5)
    ┌───────────────────┬───────────────────┬────────────┬───────────────────┬────────────┐
    │ date              ┆ home_display_name ┆ home_score ┆ away_display_name ┆ away_score │
    │ ---               ┆ ---               ┆ ---        ┆ ---               ┆ ---        │
    │ str               ┆ str               ┆ str        ┆ str               ┆ str        │
    ╞═══════════════════╪═══════════════════╪════════════╪═══════════════════╪════════════╡
    │ 2024-08-10T09:00Z ┆ Serbia            ┆ 93         ┆ Germany           ┆ 83         │
    │ 2024-08-10T19:30Z ┆ United States     ┆ 98         ┆ France            ┆ 87         │
    │ 2024-08-11T09:30Z ┆ Australia         ┆ 85         ┆ Belgium           ┆ 81         │
    │ 2024-08-11T13:30Z ┆ United States     ┆ 67         ┆ France            ┆ 66         │
    └───────────────────┴───────────────────┴────────────┴───────────────────┴────────────┘



## Recipe: Does "Questionable" mean they'll play?

**The brief:** it's 5:30, lineups lock at 7, and your best player is Questionable. People read that word as "50-50". Do teams
use it that way, or is it a polite way of saying yes?

### 1. Get the 5:30 reports

[`load_nba_stats_injury_report`](../nba/reference/loaders/stats.md#load_nba_stats_injury_report) has every report since 2018. A season is named by the year it starts in, so 2025 is 2025-26. We
keep the 5:30 PM report on the day of the game, for evening games in the regular season:


```python
YEARS = range(2018, 2026)

reports = nba.load_nba_stats_injury_report(YEARS)
today = pl.col("report_datetime").dt.date() == pl.col("game_date")
at_530 = pl.col("report_datetime").dt.time() == dt.time(17, 30)
evening = pl.col("game_time").str.slice(0, 2).is_in(["06", "07", "08", "09", "10"])
regular = pl.col("game_id").str.starts_with("002")
listed = reports.filter(today & at_530 & evening & regular & pl.col("person_id").is_not_null())
listed = listed.unique(["game_id", "person_id"], keep="last")
listed["current_status"].value_counts(sort=True)
```




    shape: (5, 2)
    ┌────────────────┬───────┐
    │ current_status ┆ count │
    │ ---            ┆ ---   │
    │ str            ┆ u32   │
    ╞════════════════╪═══════╡
    │ Out            ┆ 57801 │
    │ Questionable   ┆ 9786  │
    │ Available      ┆ 4356  │
    │ Probable       ┆ 3941  │
    │ Doubtful       ┆ 1448  │
    └────────────────┴───────┘



### 2. See who played

The box scores say how long each player was on the floor. No minutes, or no line at all, means they sat:


```python
box = nba.load_nba_stats_player_boxscores(YEARS).select(
    "game_id", "person_id", minutes=pl.col("minutes").cast(pl.String).str.split(":").list.first().cast(pl.Float64, strict=False)
)
box = box.unique(["game_id", "person_id"])
usual = (
    box.filter(regular & (pl.col("minutes") > 0))
    .group_by("person_id", year=pl.col("game_id").str.slice(3, 2))
    .agg(usual_minutes=pl.col("minutes").median())
)

listed = (
    listed.join(box.select("game_id").unique(), on="game_id")
    .join(box, on=["game_id", "person_id"], how="left")
    .with_columns(played=pl.col("minutes").fill_null(0) > 0, year=pl.col("game_id").str.slice(3, 2))
    .join(usual, on=["person_id", "year"], how="left")
)
status = listed.group_by("current_status").agg(
    times=pl.len(),
    played=pl.col("played").mean().round(3),
    share_of_usual_minutes=(pl.col("minutes") / pl.col("usual_minutes")).filter(pl.col("played")).mean().round(2),
)
status.sort("played")
```




    shape: (5, 4)
    ┌────────────────┬───────┬────────┬────────────────────────┐
    │ current_status ┆ times ┆ played ┆ share_of_usual_minutes │
    │ ---            ┆ ---   ┆ ---    ┆ ---                    │
    │ str            ┆ u32   ┆ f64    ┆ f64                    │
    ╞════════════════╪═══════╪════════╪════════════════════════╡
    │ Out            ┆ 57801 ┆ 0.002  ┆ 0.83                   │
    │ Doubtful       ┆ 1448  ┆ 0.021  ┆ 1.01                   │
    │ Questionable   ┆ 9786  ┆ 0.493  ┆ 0.96                   │
    │ Available      ┆ 4356  ┆ 0.76   ┆ 1.0                    │
    │ Probable       ┆ 3941  ┆ 0.901  ┆ 0.99                   │
    └────────────────┴───────┴────────┴────────────────────────┘



Questionable is honest: 49% of those players got into the game. Probable means yes, nine times in ten. Doubtful sounds like
a small chance, but only 1 in 50 played. And a Questionable player who does play gets about their usual minutes, so there is no
need to mark them down.

Don't read Available as a warning about health. Those players were cleared, and most of the ones who sat were simply not picked.

### 3. Is it the same every year, and for everyone?


```python
questionable = listed.filter(pl.col("current_status") == "Questionable")
regulars = pl.col("usual_minutes") >= 30
questionable.group_by("season").agg(
    times=pl.len(),
    played=pl.col("played").mean().round(2),
    regulars_played=pl.col("played").filter(regulars).mean().round(2),
    others_played=pl.col("played").filter(~regulars).mean().round(2),
).sort("season")
```




    shape: (8, 5)
    ┌────────┬───────┬────────┬─────────────────┬───────────────┐
    │ season ┆ times ┆ played ┆ regulars_played ┆ others_played │
    │ ---    ┆ ---   ┆ ---    ┆ ---             ┆ ---           │
    │ i64    ┆ u32   ┆ f64    ┆ f64             ┆ f64           │
    ╞════════╪═══════╪════════╪═════════════════╪═══════════════╡
    │ 2019   ┆ 515   ┆ 0.48   ┆ 0.55            ┆ 0.44          │
    │ 2020   ┆ 707   ┆ 0.49   ┆ 0.53            ┆ 0.47          │
    │ 2021   ┆ 1045  ┆ 0.51   ┆ 0.56            ┆ 0.47          │
    │ 2022   ┆ 1448  ┆ 0.52   ┆ 0.57            ┆ 0.5           │
    │ 2023   ┆ 1460  ┆ 0.49   ┆ 0.54            ┆ 0.45          │
    │ 2024   ┆ 1756  ┆ 0.49   ┆ 0.66            ┆ 0.39          │
    │ 2025   ┆ 1737  ┆ 0.47   ┆ 0.57            ┆ 0.42          │
    │ 2026   ┆ 1118  ┆ 0.5    ┆ 0.67            ┆ 0.44          │
    └────────┴───────┴────────┴─────────────────┴───────────────┘



Every season lands between 47% and 52%, so this is how teams use the word, not one odd year. Regulars (30 minutes or more a night)
play more often than the rest, in every season. Part of that is who else gets the label. Look at the reasons:


```python
hurt = pl.col("reason").str.to_lowercase()
kinds = {"ankle": "ankle", "knee": "knee", "illness;|illness$": "illness", "hamstring": "hamstring", "g league": "G League"}
rows = [
    questionable.filter(hurt.str.contains(pattern)).select(
        reason=pl.lit(name), times=pl.len(), played=pl.col("played").mean().round(2)
    )
    for pattern, name in kinds.items()
]
pl.concat(rows).sort("played", descending=True)
```




    shape: (5, 3)
    ┌───────────┬───────┬────────┐
    │ reason    ┆ times ┆ played │
    │ ---       ┆ ---   ┆ ---    │
    │ str       ┆ u32   ┆ f64    │
    ╞═══════════╪═══════╪════════╡
    │ ankle     ┆ 1656  ┆ 0.57   │
    │ knee      ┆ 1372  ┆ 0.51   │
    │ hamstring ┆ 390   ┆ 0.47   │
    │ illness   ┆ 972   ┆ 0.45   │
    │ G League  ┆ 713   ┆ 0.17   │
    └───────────┴───────┴────────┘



### 4. The chart


```python
order = ["Out", "Doubtful", "Questionable", "Probable"]
shown = {row["current_status"]: 100 * row["played"] for row in status.iter_rows(named=True)}
fig, ax = plt.subplots(figsize=(8, 3.6))
colors = ["#b8b8b8", "#b8b8b8", "#d1495b", "#b8b8b8"]
bars = ax.barh(order, [shown[name] for name in order], color=colors)
ax.bar_label(bars, fmt="%.0f%%", padding=12)
ax.axvline(50, color="black", linewidth=1, linestyle=":")
ax.invert_yaxis()
ax.set_xlim(0, 100)
ax.set_xlabel("how often the player got into the game (%)")
ax.set_title("Questionable really is a coin flip. Doubtful means no.", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](32_injuries_weather_intro_files/32_injuries_weather_intro_25_0.png)



**The answer:** it's a real coin flip. Over eight seasons, Questionable players got into 49% of games. Lean yes for a regular
(about 6 in 10), and yes a little more for an ankle than for an illness. Lean no for a two-way player on a G League listing (1 in 6).
Treat Doubtful as Out, and Probable as in.

What this can't tell you: teams update the report until tip-off, so check again before you lock. Pulling
[`nba_injury_report`](../nba/reference/additional/nba-official-injury-report.md#nba_injury_report) with a later `report_time` does that. And someone who plays can still leave after five minutes.

## Where to next

- [NBA](04_nba_intro.md) and [WNBA](08_wnba_intro.md): box scores, shots and play-by-play.
- [Fantasy football and public ratings](31_ratings_and_fantasy_intro.md): the same start-or-sit question, in the NFL.
- Every [injury report function](../nba/reference/additional/nba-official-injury-report.md) and
  [weather function](../reference/subpackages/venues.md).
