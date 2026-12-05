---
title: Plotting with sdvplot tutorial
description: "sportsdataverse-py fetches the data; `sdvplot` draws it with the right team logos and colours."
sidebar_label: Plotting with sdvplot
sidebar_position: 21
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/21_plotting_with_sdvplot.ipynb
---

# 🎨 Plotting `sportsdataverse` data with `sdvplot`

> This page is the executed notebook [`21_plotting_with_sdvplot.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/21_plotting_with_sdvplot.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/21_plotting_with_sdvplot.ipynb) to run it yourself.

`sportsdataverse-py` fetches the data; [`sdvplot`](https://sdvplot.sportsdataverse.org/) draws it with the right **team logos and colours**. It resolves a team abbreviation, name or provider id across the leagues it indexes, picks the mark of the right era for a season, and hands colours to any plotting library through plain strings and dicts. Here you will turn a season of nflverse play-by-play into two team-branded charts.

`sdvplot` is the Python counterpart of the R package [sdvplotR](https://sdvplotR.sportsdataverse.org/). Team names, logos and colours belong to their leagues and teams; `sdvplot` ships no image files and fetches the marks at run time from the SportsDataverse logo archive.

## 🧰 The toolbox

| Function | What it gives you |
|---|---|
| [`load_nfl_pbp`](../nfl/reference/loaders/pbp.md#load_nfl_pbp) | sdv-py: the nflfastR play-by-play the charts are built from |
| `sdvplot.resolve` | Team abbreviations, names or ids mapped to one team id per league |
| `sdvplot.team_colors` / `sdvplot.palette` | Primary or secondary colours, as a list or as a `{team: colour}` dict |
| `sdvplot.logo_url` / `sdvplot.logo_image` | A team's mark as a URL, or as a PIL image |
| `sdvplot.teams` | The bundled team index: ids, names, conferences and colours |
| `sdvplot.add_logos` | Draw logos at `(x, y)` points on a matplotlib, plotly, altair and other plots |
| `sdvplot.axis_logos` | Replace an axis' team tick labels with logos |

## 🔌 Setup

```sh
pip install sportsdataverse
pip install "sportsdataverse[sdvplot]"   # sdvplot with matplotlib
```

No API key needed: the nflverse release parquets and the logo archive are public. The first logo call downloads the marks it draws into a local cache (`SDVPLOT_CACHE_DIR`), so later runs are quick.


```python
import matplotlib.pyplot as plt
import polars as pl
import sdvplot

import sportsdataverse.nfl as nfl

pl.Config.set_tbl_rows(10)
```




    polars.config.Config



A small `safe()` helper prints a one-line skip instead of stopping the notebook, naming whether the answer was *nothing there* (`NoDataError`) or *the fetch failed* (`AssetFetchError`). 🛟


```python
from sportsdataverse.errors import AssetFetchError, NoDataError

def safe(label, thunk):
    try:
        out = thunk()
        print(f"✅ {label}")
        return out
    except (NoDataError, AssetFetchError) as e:
        print(f"\u23ed\ufe0f  {label}: {type(e).__name__}: {e}")
        return None

# 2024 is a complete season with full data everywhere, a safe default to demo.
SEASON = 2024
```

## 🏈 Team EPA from play-by-play

[`load_nfl_pbp`](../nfl/reference/loaders/pbp.md#load_nfl_pbp) reads a season of nflfastR play-by-play. Expected points added (`epa`) per rush or pass play, by the team with the ball (`posteam`) and by the team defending (`defteam`), gives each club an offence and a defence number. The two frames share the abbreviation as the join key, both `String`.


```python
pbp = safe("nflverse play-by-play", lambda: nfl.load_nfl_pbp(seasons=SEASON))
plays = (pbp.filter((pl.col("season_type") == "REG") & ((pl.col("pass") == 1) | (pl.col("rush") == 1)))
            .drop_nulls("epa"))
off = plays.group_by("posteam").agg(off_epa=pl.col("epa").mean(), plays=pl.len())
dfn = plays.group_by("defteam").agg(def_epa=pl.col("epa").mean())
assert off.schema["posteam"] == dfn.schema["defteam"]
team_epa = off.join(dfn, left_on="posteam", right_on="defteam").rename({"posteam": "team"})
team_epa.sort("off_epa", descending=True).head(8)
```

    ✅ nflverse play-by-play





    shape: (8, 4)
    ┌──────┬──────────┬───────┬───────────┐
    │ team ┆ off_epa  ┆ plays ┆ def_epa   │
    │ ---  ┆ ---      ┆ ---   ┆ ---       │
    │ str  ┆ f64      ┆ u32   ┆ f64       │
    ╞══════╪══════════╪═══════╪═══════════╡
    │ BAL  ┆ 0.173056 ┆ 1091  ┆ -0.001565 │
    │ BUF  ┆ 0.164183 ┆ 1065  ┆ 0.008713  │
    │ DET  ┆ 0.149281 ┆ 1125  ┆ -0.018754 │
    │ WAS  ┆ 0.128831 ┆ 1142  ┆ 0.048629  │
    │ TB   ┆ 0.119033 ┆ 1128  ┆ 0.023745  │
    │ PHI  ┆ 0.104193 ┆ 1129  ┆ -0.056073 │
    │ CIN  ┆ 0.098889 ┆ 1121  ┆ 0.059172  │
    │ GB   ┆ 0.072485 ┆ 1071  ┆ -0.037403 │
    └──────┴──────────┴───────┴───────────┘



## 🔎 From an abbreviation to a team

`sdvplot.resolve` turns whatever you have into one team id for a league. `OAK` and `LV` are the same franchise, so both resolve to the Raiders. `palette` and `team_colors` return the colours, and `logo_url` the mark; pass `season=` to get the mark that team wore then.


```python
print(sdvplot.resolve(["LV", "OAK", "Las Vegas Raiders"], "nfl"))
print(sdvplot.palette("nfl", teams=["KC", "BAL", "DET"]))
print(sdvplot.team_colors("nfl", ["KC", "BAL"], which="secondary"))
print(sdvplot.logo_url("OAK", "nfl", season=2010))
```

    ['13', '13', '13']
    {'KC': '#e31837', 'BAL': '#241773', 'DET': '#0076b6'}
    ['#ffb612', '#9e7c0c']


    https://sdv.nyc3.cdn.digitaloceanspaces.com/assets/public/sha256/94/94de716ea6d3859effbfbc0966c8327eefc0a004e0d2f16c77ca80b58fd95eaa.png


`sdvplot.teams` is the bundled index behind all of it. Every nflverse abbreviation in the EPA frame should be in it:


```python
index = sdvplot.teams("nfl")
print("teams in the index:", index.height, "| in the EPA frame but not the index:",
      set(team_epa["team"]) - set(index["abbr"]) or "none")
index.select("abbr", "name", "conference", "color_primary", "color_secondary").head(5)
```

    teams in the index: 32 | in the EPA frame but not the index: none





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



## 📈 Chart 1: every team as its logo

`add_logos(ax, x, y, teams, league=...)` draws one logo per point, in data coordinates. Offence is on the x axis; defence is on the y axis, flipped so that the best defences (fewest EPA per play allowed) sit at the top. The top right is the best of both.


```python
fig, ax = plt.subplots(figsize=(8, 7))
ax.scatter(team_epa["off_epa"], team_epa["def_epa"], s=0)  # sets the axis limits; the logos are the marks
sdvplot.add_logos(ax, team_epa["off_epa"], team_epa["def_epa"], team_epa["team"], league="nfl", height=0.06)
ax.invert_yaxis()
ax.axhline(0, color="lightgrey", lw=0.8, zorder=0)
ax.axvline(0, color="lightgrey", lw=0.8, zorder=0)
ax.set_xlabel("Offensive EPA per play")
ax.set_ylabel("Defensive EPA per play allowed (lower is better)")
ax.set_title(f"NFL {SEASON} regular season: team EPA per play")
plt.show()
```



![png](21_plotting_with_sdvplot_files/21_plotting_with_sdvplot_13_0.png)



## 📊 Chart 2: team-coloured bars with logos on the axis

`team_colors` returns one colour per team, in the order you pass them, so it feeds `ax.bar(color=...)` directly. `axis_logos` then swaps the abbreviation tick labels for the logos; call it after the bars are drawn.


```python
top = team_epa.sort("off_epa", descending=True).head(12)

fig, ax = plt.subplots(figsize=(9, 4))
ax.bar(top["team"], top["off_epa"], color=sdvplot.team_colors("nfl", top["team"]))
ax.set_ylabel("Offensive EPA per play")
ax.set_title(f"The twelve best NFL offences, {SEASON}")
sdvplot.axis_logos(ax, "x", league="nfl", height=0.1)
plt.show()
```



![png](21_plotting_with_sdvplot_files/21_plotting_with_sdvplot_15_0.png)



## 🧭 Where next

- The same calls work for every league `sdvplot` indexes: swap `"nfl"` for `"cfb"`, `"nba"`, `"nhl"` and the like, and the abbreviation column of that league's sdv-py frame.
- Shot charts need a playing surface too: `sdvplot.surface("nba")` draws the court and `sdvplot.court_coords` moves stats-API shot locations onto it. See the shot charts in the [NBA](04_nba_intro.md), [WNBA](08_wnba_intro.md) and [NHL](07_nhl_intro.md) tutorials (they also need `pip install "sportsdataverse[sdvplot,sportypy]"`).
- `add_logos` and `axis_logos` also draw on plotly, altair, bokeh and other backends; each needs its own `sdvplot` extra (`sdvplot[plotly]`, ...). The [sdvplot docs](https://sdvplot.sportsdataverse.org/) have a cookbook per backend and a tutorial per league.
