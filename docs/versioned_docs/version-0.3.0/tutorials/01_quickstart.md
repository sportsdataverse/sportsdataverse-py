---
title: Quickstart tutorial
description: "sportsdataverse reads sports data from the leagues, ESPN and other public sources, and gives you one tidy polars frame per call."
sidebar_label: Quickstart
sidebar_position: 1
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/01_quickstart.ipynb
---

# 🏟️ Quickstart

> This page is the executed notebook [`01_quickstart.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/01_quickstart.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/01_quickstart.ipynb) to run it yourself.

`sportsdataverse` reads sports data from the leagues, ESPN and other public sources, and gives you one tidy **polars**
frame per call. This page shows how the functions are named, how to find the one you want, and one call to each kind
of source.

It ends with a [recipe](#recipe-how-much-is-home-advantage-worth): which sport has the biggest home advantage, and why
the obvious answer is wrong.

## Setup

```sh
pip install "sportsdataverse[all]"
```

Nothing on this page needs an API key.


```python
import polars as pl
import sportsdataverse as sdv
```

## The map

Every league is a submodule, with its own tutorial and reference.

| Sport | Tutorial | Reference | The league's own data | ESPN | Season files |
|---|---|---|---|---|---|
| College football | [tutorial](../tutorials/02_cfb_intro.md) | [cfb](../cfb/index.md) | `cfb_ncaa_*` | `espn_cfb_*` | `load_cfb_*` |
| NFL | [tutorial](../tutorials/03_nfl_intro.md) | [nfl](../nfl/index.md) | `nfl_*` | `espn_nfl_*` | `load_nfl_*` |
| NBA | [tutorial](../tutorials/04_nba_intro.md) | [nba](../nba/index.md) | `nba_stats_*` | `espn_nba_*` | `load_nba_*` |
| WNBA | [tutorial](../tutorials/08_wnba_intro.md) | [wnba](../wnba/index.md) | `wnba_stats_*` | `espn_wnba_*` | `load_wnba_*` |
| Women's college basketball | [tutorial](../tutorials/05_wbb_intro.md) | [wbb](../wbb/index.md) | `ncaa_wbb_*` | `espn_wbb_*` | `load_wbb_*` |
| Men's college basketball | [tutorial](../tutorials/06_mbb_intro.md) | [mbb](../mbb/index.md) | `ncaa_mbb_*` | `espn_mbb_*` | `load_mbb_*` |
| NHL | [tutorial](../tutorials/07_nhl_intro.md) | [nhl](../nhl/index.md) | `nhl_*`, `nhl_edge_*` | `espn_nhl_*` | `load_nhl_*` |
| MLB | [tutorial](../tutorials/09_mlb_intro.md) | [mlb](../mlb/index.md) | `mlb_*`, `mlb_statcast_*` | `espn_mlb_*` | `load_mlb_*` |
| PWHL | [tutorial](../tutorials/10_pwhl_intro.md) | [pwhl](../pwhl/index.md) | `pwhl_*` | | `load_pwhl_*` |
| AHL and junior hockey | [tutorial](../tutorials/11_junior_hockey_intro.md) | [ahl](../ahl/index.md) | `ahl_*`, `ohl_*`, `whl_*` | | |
| Soccer | [tutorial](../tutorials/13_soccer_intro.md) | [soccer](../soccer/index.md) | `mls_api_*`, `nwsl_api_*` | `espn_soccer_*` | `load_soccer_*` |
| Cricket | [tutorial](../tutorials/14_cricket_intro.md) | [cricket](../cricket/index.md) | | `espn_cricket_*` | |

There are also tutorials for [golf](../tutorials/23_golf_intro.md),
[lacrosse](../tutorials/24_lacrosse_intro.md),
[soccer beyond ESPN](../tutorials/25_soccer_sources_intro.md),
[other ESPN leagues](../tutorials/15_other_espn_leagues_intro.md),
[EuroLeague, British, Australian and Spanish basketball](../tutorials/16_international_basketball_intro.md),
[more basketball leagues](../tutorials/27_basketball_leagues_intro.md),
[European and college hockey](../tutorials/17_european_college_hockey_intro.md),
[more European hockey](../tutorials/28_more_european_hockey_intro.md),
[college recruiting](../tutorials/30_recruiting_intro.md),
[ratings and fantasy football](../tutorials/31_ratings_and_fantasy_intro.md),
[ESPN Fantasy](../tutorials/20_espn_fantasy_intro.md),
[injuries, weather and Summer League](../tutorials/32_injuries_weather_intro.md),
[Yahoo and Fox](../tutorials/29_yahoo_fox_intro.md),
[betting odds](../tutorials/12_odds_intro.md),
[prediction markets](../tutorials/18_prediction_markets_intro.md),
[analysis tools](../tutorials/26_analysis_tools_intro.md) and
[charts with sdvplot](../tutorials/21_plotting_with_sdvplot.md).

## Season files

`load_<league>_*` reads whole seasons from files that are rebuilt daily during a season. It is the fastest way to get a
lot of data, and the arguments are the same for every league: a list of seasons.


```python
games = sdv.load_nba_schedule(seasons=[2025])
games.select("game_date", "away_display_name", "away_score", "home_score", "home_display_name").tail()
```




    shape: (5, 5)
    ┌────────────┬────────────────────────┬────────────┬────────────┬────────────────────┐
    │ game_date  ┆ away_display_name      ┆ away_score ┆ home_score ┆ home_display_name  │
    │ ---        ┆ ---                    ┆ ---        ┆ ---        ┆ ---                │
    │ date       ┆ str                    ┆ i32        ┆ i32        ┆ str                │
    ╞════════════╪════════════════════════╪════════════╪════════════╪════════════════════╡
    │ 2024-10-23 ┆ Milwaukee Bucks        ┆ 124        ┆ 109        ┆ Philadelphia 76ers │
    │ 2024-10-23 ┆ Cleveland Cavaliers    ┆ 136        ┆ 106        ┆ Toronto Raptors    │
    │ 2024-10-23 ┆ Indiana Pacers         ┆ 115        ┆ 109        ┆ Detroit Pistons    │
    │ 2024-10-22 ┆ Minnesota Timberwolves ┆ 103        ┆ 110        ┆ Los Angeles Lakers │
    │ 2024-10-22 ┆ New York Knicks        ┆ 109        ┆ 132        ┆ Boston Celtics     │
    └────────────┴────────────────────────┴────────────┴────────────┴────────────────────┘



Basketball and hockey seasons are named by the year they end (2025 is 2024-25). Football, baseball and the WNBA use the
year they start.

## Live data

`espn_<league>_*` asks ESPN right now. The same names exist for every ESPN league, so once you know one you know the
rest: `espn_nba_standings`, `espn_nhl_standings`, `espn_mlb_standings`.


```python
for league in ["nba", "nhl", "mlb"]:
    standings = getattr(sdv, f"espn_{league}_standings")()
    print(f"espn_{league}_standings(): {standings.height} teams, {standings.width} columns")
```

    espn_nba_standings(): 30 teams, 30 columns
    espn_nhl_standings(): 32 teams, 34 columns
    espn_mlb_standings(): 30 teams, 47 columns


The leagues' own feeds usually go deeper than ESPN. One call to each:


```python
from sportsdataverse import mlb, nfl, nhl

nfl.nfl_standings(season=2025, week=18).select("team_full_name", "overall_wins", "overall_losses").head(3)
```




    shape: (3, 3)
    ┌───────────────────┬──────────────┬────────────────┐
    │ team_full_name    ┆ overall_wins ┆ overall_losses │
    │ ---               ┆ ---          ┆ ---            │
    │ str               ┆ i64          ┆ i64            │
    ╞═══════════════════╪══════════════╪════════════════╡
    │ Arizona Cardinals ┆ 3            ┆ 14             │
    │ Atlanta Falcons   ┆ 8            ┆ 9              │
    │ Baltimore Ravens  ┆ 8            ┆ 9              │
    └───────────────────┴──────────────┴────────────────┘




```python
nhl.nhl_edge_skater_speed_top_10(positions="all", sort_by="max", season=20252026).select(
    "player_first_name_default", "player_last_name_default", "player_team_abbrev", "max_speed_imperial", "bursts_over22"
).head(3)
```




    shape: (3, 5)
    ┌────────────────────┬────────────────────┬────────────────────┬───────────────────┬───────────────┐
    │ player_first_name_ ┆ player_last_name_d ┆ player_team_abbrev ┆ max_speed_imperia ┆ bursts_over22 │
    │ default            ┆ efault             ┆ ---                ┆ l                 ┆ ---           │
    │ ---                ┆ ---                ┆ str                ┆ ---               ┆ i64           │
    │ str                ┆ str                ┆                    ┆ f64               ┆               │
    ╞════════════════════╪════════════════════╪════════════════════╪═══════════════════╪═══════════════╡
    │ Beck               ┆ Malenstyn          ┆ BUF                ┆ 24.9389           ┆ 14            │
    │ Nathan             ┆ MacKinnon          ┆ COL                ┆ 24.7795           ┆ 45            │
    │ Connor             ┆ McDavid            ┆ EDM                ┆ 24.6119           ┆ 151           │
    └────────────────────┴────────────────────┴────────────────────┴───────────────────┴───────────────┘




```python
pitches = mlb.mlb_statcast_search(start_dt="2025-07-01", end_dt="2025-07-01")
pitches.select("player_name", "pitch_type", "release_speed", "launch_speed", "launch_angle", "events").head(3)
```




    shape: (3, 6)
    ┌────────────────┬────────────┬───────────────┬──────────────┬──────────────┬───────────┐
    │ player_name    ┆ pitch_type ┆ release_speed ┆ launch_speed ┆ launch_angle ┆ events    │
    │ ---            ┆ ---        ┆ ---           ┆ ---          ┆ ---          ┆ ---       │
    │ str            ┆ str        ┆ f64           ┆ f64          ┆ f64          ┆ str       │
    ╞════════════════╪════════════╪═══════════════╪══════════════╪══════════════╪═══════════╡
    │ O'Hoppe, Logan ┆ SL         ┆ 85.7          ┆ null         ┆ null         ┆ strikeout │
    │ O'Hoppe, Logan ┆ CU         ┆ 84.7          ┆ null         ┆ null         ┆ null      │
    │ O'Hoppe, Logan ┆ SL         ┆ 85.1          ┆ null         ┆ null         ┆ null      │
    └────────────────┴────────────┴───────────────┴──────────────┴──────────────┴───────────┘



## What comes back

- **polars** by default.
- `return_as_pandas=True` for pandas.
- `return_parsed=False` for the JSON exactly as the source sent it, on live functions.

Two errors tell you what went wrong, and they mean different things:

| Error | Meaning |
|---|---|
| `NoDataError` | The source answered: there is nothing here. A season that hasn't started, a game id that doesn't exist |
| `AssetFetchError` | The source didn't answer properly. Try again later, and don't record it as "no games" |

Both come from `sportsdataverse.errors`.

## Finding a function

`list_functions` searches the names. Leave out the league to search all of them.


```python
sdv.list_functions("nba", search="injur")
```




    ['bref_injuries',
     'espn_nba_injuries',
     'espn_nba_player_injuries',
     'espn_nba_team_injuries',
     'load_nba_injuries',
     'load_nba_stats_injury_report',
     'nba_injury_report',
     'nba_injury_report_slots',
     'nba_injury_report_url',
     'parse_nba_injury_report',
     'rotowire_injuries']



`find_team` and `find_athlete` turn a name into the id that other functions want:


```python
lakers = sdv.find_team("Lakers", "nba")
print(lakers["displayName"], lakers["id"])

roster = sdv.espn_nba_team_roster(team_id=lakers["id"])
roster.select("display_name", "jersey", "position_abbreviation", "age").head()
```

    Los Angeles Lakers 13





    shape: (5, 4)
    ┌────────────────┬────────┬───────────────────────┬─────┐
    │ display_name   ┆ jersey ┆ position_abbreviation ┆ age │
    │ ---            ┆ ---    ┆ ---                   ┆ --- │
    │ str            ┆ str    ┆ str                   ┆ i64 │
    ╞════════════════╪════════╪═══════════════════════╪═════╡
    │ Cameron Carr   ┆ 43     ┆ G                     ┆ 22  │
    │ Carson Cooper  ┆ 20     ┆ C                     ┆ 22  │
    │ Luka Doncic    ┆ 77     ┆ G                     ┆ 27  │
    │ Quentin Grimes ┆ 5      ┆ G                     ┆ 26  │
    │ Jaden Hardy    ┆ 7      ┆ G                     ┆ 24  │
    └────────────────┴────────┴───────────────────────┴─────┘



## Ready-made calculations

`sportsdataverse.analytics` turns loaded data into common summaries. `metric_curves` measures a rate along a scale,
such as field goals by distance:


```python
from sportsdataverse.analytics.metric_curves import NFLFASTR_ATTEMPT_COLUMNS, metric_curves, nflfastr_attempts

plays = nfl.load_nfl_model_pbp([2025]).select(NFLFASTR_ATTEMPT_COLUMNS)
curves = metric_curves(nflfastr_attempts(plays), league="nfl")
curves.filter((pl.col("metric") == "fg_pct_by_distance") & (pl.col("entity_type") == "league")).select(
    "x_lo", "x_hi", "attempts", pl.col("rate").round(3)
)
```




    shape: (11, 4)
    ┌──────┬──────┬──────────┬───────┐
    │ x_lo ┆ x_hi ┆ attempts ┆ rate  │
    │ ---  ┆ ---  ┆ ---      ┆ ---   │
    │ f64  ┆ f64  ┆ i64      ┆ f64   │
    ╞══════╪══════╪══════════╪═══════╡
    │ 15.0 ┆ 20.0 ┆ 4        ┆ 1.0   │
    │ 20.0 ┆ 25.0 ┆ 79       ┆ 0.987 │
    │ 25.0 ┆ 30.0 ┆ 138      ┆ 0.978 │
    │ 30.0 ┆ 35.0 ┆ 152      ┆ 0.974 │
    │ 35.0 ┆ 40.0 ┆ 161      ┆ 0.894 │
    │ …    ┆ …    ┆ …        ┆ …     │
    │ 45.0 ┆ 50.0 ┆ 157      ┆ 0.828 │
    │ 50.0 ┆ 55.0 ┆ 161      ┆ 0.727 │
    │ 55.0 ┆ 60.0 ┆ 94       ┆ 0.66  │
    │ 60.0 ┆ 65.0 ┆ 17       ┆ 0.529 │
    │ 65.0 ┆ 80.0 ┆ 6        ┆ 0.5   │
    └──────┴──────┴──────────┴───────┘



`rolling_windows` does the same for form: here, the best three-point shooters over their last 200 attempts.
`career_baseline` is everything before those 200, and stays empty until there are 200 of those too.


```python
from sportsdataverse.analytics.rolling_windows import SHOT_COLUMNS, rolling_windows, shot_events
from sportsdataverse.nba import load_nba_stats_schedules, load_nba_stats_shots

shots = load_nba_stats_shots([2025]).select(SHOT_COLUMNS)  # NBA Stats files use the start year: this is 2025-26
dates = load_nba_stats_schedules([2025]).select("game_id", pl.col("game_date").str.to_date()).unique("game_id")
form = rolling_windows(shot_events(shots, dates), season=2026)
form.filter((pl.col("metric") == "fg3_pct") & (pl.col("window_n") == 200) & (pl.col("qualified") == True)).sort(
    "cur", descending=True
).select("entity_name", "cur", "career_baseline").head()
```




    shape: (5, 3)
    ┌──────────────────┬───────┬─────────────────┐
    │ entity_name      ┆ cur   ┆ career_baseline │
    │ ---              ┆ ---   ┆ ---             │
    │ str              ┆ f64   ┆ f64             │
    ╞══════════════════╪═══════╪═════════════════╡
    │ Kennard          ┆ 0.495 ┆ null            │
    │ Hachimura        ┆ 0.485 ┆ null            │
    │ Robinson         ┆ 0.47  ┆ 0.392019        │
    │ Alexander-Walker ┆ 0.465 ┆ 0.372881        │
    │ Anunoby          ┆ 0.46  ┆ 0.367003        │
    └──────────────────┴───────┴─────────────────┘



And `sportsdataverse.registry` explains the short column names in the published files:


```python
from sportsdataverse import registry

metric = registry.resolve("EPAplay_off_pass_rank")
{key: metric[key] for key in ("label", "short", "side", "phase", "suffix", "polarity")}
```




    {'label': 'EPA/Dropback',
     'short': 'EPA/DB',
     'side': 'off',
     'phase': 'pass',
     'suffix': '_rank',
     'polarity': 'higher'}



## Recipe: how much is home advantage worth?

**The brief:** a podcast wants one number per league: how often does the home team win? They already have a headline,
"nobody defends home court like college basketball". Check it before they say it on air.

### 1. Get the data

Three regular seasons per league, without neutral-site games. Leagues name their columns differently, so a small table
says which ones to use, and everything after it is shared.


```python
SEASONS = [2023, 2024, 2025]
ESPN = {"home": "home_id", "away": "away_id", "keep": (pl.col("season_type") == 2) & (pl.col("neutral_site") == False)}
CODES = {"home": "home_team", "away": "away_team"}
LEAGUES = {
    "NBA": (sdv.load_nba_schedule, ESPN),
    "WNBA": (sdv.load_wnba_schedule, ESPN),
    "Men's college basketball": (sdv.load_mbb_schedule, ESPN),
    "Women's college basketball": (sdv.load_wbb_schedule, ESPN),
    "NFL": (nfl.load_nfl_schedule, CODES | {"keep": (pl.col("game_type") == "REG") & (pl.col("location") == "Home")}),
    "NHL": (
        sdv.load_nhl_schedule,
        {"home": "home_team_abbr", "away": "away_team_abbr", "keep": pl.col("game_type") == "R"},
    ),
    "MLB": (
        sdv.load_mlb_schedule,
        {"home": "home_team_id", "away": "away_team_id", "keep": pl.col("game_type") == "R"},
    ),
}


def results(league):
    load, columns = LEAGUES[league]
    return (
        load(seasons=SEASONS)
        .filter(columns["keep"])
        .select(
            pl.col("season").cast(pl.Int64),
            league=pl.lit(league),
            home=pl.col(columns["home"]).cast(pl.String),
            away=pl.col(columns["away"]).cast(pl.String),
            margin=pl.col("home_score").cast(pl.Int64) - pl.col("away_score").cast(pl.Int64),
        )
        .filter(pl.col("margin") != 0)  # drops ties and games not played
    )


played = pl.concat([results(league) for league in LEAGUES])
print(f"{played.height:,} games")
```

    48,614 games


### 2. The headline's number


```python
raw = played.group_by("league").agg(games=pl.len(), home_win=(pl.col("margin") > 0).mean())
raw.sort("home_win", descending=True).with_columns(pl.col("home_win").round(3))
```




    shape: (7, 3)
    ┌────────────────────────────┬───────┬──────────┐
    │ league                     ┆ games ┆ home_win │
    │ ---                        ┆ ---   ┆ ---      │
    │ str                        ┆ u32   ┆ f64      │
    ╞════════════════════════════╪═══════╪══════════╡
    │ Men's college basketball   ┆ 16412 ┆ 0.68     │
    │ Women's college basketball ┆ 15712 ┆ 0.63     │
    │ NBA                        ┆ 3685  ┆ 0.556    │
    │ NHL                        ┆ 3936  ┆ 0.542    │
    │ NFL                        ┆ 798   ┆ 0.54     │
    │ WNBA                       ┆ 768   ┆ 0.535    │
    │ MLB                        ┆ 7303  ┆ 0.528    │
    └────────────────────────────┴───────┴──────────┘



Men's college teams win 68% at home. But who are they playing? Before conference season, big programs pay small ones to
visit and never return the trip. Those wins are about the schedule, not the building.

### 3. Compare like with like

Keep only pairs of teams that played at *both* places in the same season. Each team is then at home once, so the
difference in strength cancels out and what is left is the venue.


```python
at_home = played.group_by("league", "season", "home", "away").agg(home_win=(pl.col("margin") > 0).mean())
returned = at_home.join(
    at_home, left_on=["league", "season", "home", "away"], right_on=["league", "season", "away", "home"]
)
pairs = returned.filter(pl.col("home") < pl.col("away")).with_columns(  # each pair once
    pair_win=pl.mean_horizontal("home_win", "home_win_right")
)
fair = pairs.group_by("league").agg(
    pairs=pl.len(), fair_home_win=pl.col("pair_win").mean(), error=pl.col("pair_win").std() / pl.len().sqrt()
)
table = raw.join(fair, on="league").sort("fair_home_win", descending=True)
table.with_columns(pl.col("home_win", "fair_home_win", "error").round(3))
```




    shape: (7, 6)
    ┌────────────────────────────┬───────┬──────────┬───────┬───────────────┬───────┐
    │ league                     ┆ games ┆ home_win ┆ pairs ┆ fair_home_win ┆ error │
    │ ---                        ┆ ---   ┆ ---      ┆ ---   ┆ ---           ┆ ---   │
    │ str                        ┆ u32   ┆ f64      ┆ u32   ┆ f64           ┆ f64   │
    ╞════════════════════════════╪═══════╪══════════╪═══════╪═══════════════╪═══════╡
    │ Men's college basketball   ┆ 16412 ┆ 0.68     ┆ 4055  ┆ 0.596         ┆ 0.005 │
    │ Women's college basketball ┆ 15712 ┆ 0.63     ┆ 3766  ┆ 0.564         ┆ 0.005 │
    │ NBA                        ┆ 3685  ┆ 0.556    ┆ 1303  ┆ 0.555         ┆ 0.008 │
    │ NHL                        ┆ 3936  ┆ 0.542    ┆ 1488  ┆ 0.542         ┆ 0.008 │
    │ WNBA                       ┆ 768   ┆ 0.535    ┆ 210   ┆ 0.537         ┆ 0.016 │
    │ NFL                        ┆ 798   ┆ 0.54     ┆ 143   ┆ 0.535         ┆ 0.028 │
    │ MLB                        ┆ 7303  ┆ 0.528    ┆ 675   ┆ 0.53          ┆ 0.007 │
    └────────────────────────────┴───────┴──────────┴───────┴───────────────┴───────┘



### 4. The chart


```python
import matplotlib.pyplot as plt

rows = table.sort("fair_home_win")
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.hlines(rows["league"], rows["fair_home_win"], rows["home_win"], color="#cccccc", lw=3, zorder=1)
ax.scatter(rows["home_win"], rows["league"], color="#aaaaaa", s=70, zorder=2, label="All home games")
ax.scatter(rows["fair_home_win"], rows["league"], color="#c8102e", s=70, zorder=3, label="Same two teams, both venues")
ax.axvline(0.5, color="#999999", lw=0.8, ls=":")
ax.set_xticks([0.50, 0.55, 0.60, 0.65, 0.70])
ax.xaxis.set_major_formatter("{x:.0%}")
ax.set_xlabel("Home teams' winning percentage")
ax.set_title("Half of college basketball's home advantage is the schedule", loc="left")
ax.legend(frameon=False, loc="lower right")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](01_quickstart_files/01_quickstart_31_0.png)



**The answer:** the headline survives, at a smaller size. Two men's college teams that visit each other split about
60-40 for the home side, not 68-32, and that is still the biggest edge here. Every other league sits between 53% and
57%. The NFL's figure is the shakiest: only division rivals play each other twice, so its error is about three points.
College football is missing for the same reason. Its teams almost never play each other home and away in one season.

## Where to next

Pick your sport from [the map](#the-map). Each tutorial is built the same way: a tour of the functions, then a recipe
that answers a real question. If you use R, the same names work in hoopR, wehoop, cfbfastR, baseballr and fastRhockey.
