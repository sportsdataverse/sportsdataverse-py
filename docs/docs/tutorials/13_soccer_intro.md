---
title: Soccer tutorial
description: "sportsdataverse.soccer covers club and international soccer, men's and women's, in tidy polars DataFrames."
sidebar_label: Soccer
sidebar_position: 12
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/13_soccer_intro.ipynb
---

# ⚽ Soccer with `sportsdataverse-py`

> This page is the executed notebook [`13_soccer_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/13_soccer_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/13_soccer_intro.ipynb) to run it yourself.

`sportsdataverse.soccer` covers club and international soccer, men's and women's, in tidy **polars** DataFrames. Most
of it comes from ESPN's public endpoints through one family of `espn_soccer_*` functions that take a `league=` slug,
so the same call works for the Premier League, MLS, the Champions League or the NWSL. For event data (every pass and
shot with coordinates) it reads StatsBomb's open matches through [kloppy](https://kloppy.pysport.org).

The first half of this page is a tour of the functions. The second half is a
[recipe](#recipe-find-the-creators-the-goals-column-misses): a scouting question answered from raw events to a chart.

## The toolbox

Every function returns a **polars** `DataFrame`. Pass `return_as_pandas=True` for pandas, or `return_parsed=False` for
the JSON exactly as ESPN sent it.

| Function | What it gives you |
|---|---|
| [`espn_soccer_scoreboard`](../soccer/reference/site/other.md#espn_soccer_scoreboard) | Results or live scores for a date |
| [`espn_soccer_standings`](../soccer/reference/site/other.md#espn_soccer_standings) | League, conference or group tables |
| [`espn_soccer_summary`](../soccer/reference/site/other.md#espn_soccer_summary) | One match: lineups, key events, team stats, commentary |
| [`espn_soccer_teams_site`](../soccer/reference/site/team.md#espn_soccer_teams_site) | Every team in a league, with its `team_id` |
| [`espn_soccer_team_roster`](../soccer/reference/site/team.md#espn_soccer_team_roster) | One team's squad |
| [`espn_soccer_team_schedule`](../soccer/reference/site/team.md#espn_soccer_team_schedule) | One team's results for a season |
| [`espn_soccer_news`](../soccer/reference/site/other.md#espn_soccer_news) | Latest headlines for a league |

| `league=` | Competition | | `league=` | Competition |
|---|---|---|---|---|
| `eng.1` | Premier League | | `uefa.champions` | Champions League |
| `esp.1` | La Liga | | `uefa.europa` | Europa League |
| `ger.1` | Bundesliga | | `usa.1` | MLS |
| `ita.1` | Serie A | | `usa.nwsl` | NWSL |
| `fra.1` | Ligue 1 | | `mex.1` | Liga MX |
| `fifa.world` | World Cup | | `fifa.wwc` | Women's World Cup |

## Setup

```sh
pip install "sportsdataverse[soccer,sdvplot,sportypy]"
```

No API key is needed. The extras are only for the second half: `soccer` reads event data, `sdvplot` and `sportypy`
draw the pitch.


```python
import polars as pl
import sportsdataverse.soccer as soccer

SEASON = 2025  # the 2025-26 season: ESPN names a European season by the year it starts
```

## A day's results

`dates=` takes `YYYYMMDD`. This is the last day of the 2025-26 Premier League season.


```python
board = soccer.espn_soccer_scoreboard(league="eng.1", dates=20260524)
board.select("event_id", "home_team", "home_score", "away_score", "away_team", "venue")
```




    shape: (10, 6)
    ┌──────────┬────────────────────┬────────────┬────────────┬────────────────────┬───────────────────┐
    │ event_id ┆ home_team          ┆ home_score ┆ away_score ┆ away_team          ┆ venue             │
    │ ---      ┆ ---                ┆ ---        ┆ ---        ┆ ---                ┆ ---               │
    │ str      ┆ str                ┆ str        ┆ str        ┆ str                ┆ str               │
    ╞══════════╪════════════════════╪════════════╪════════════╪════════════════════╪═══════════════════╡
    │ 740966   ┆ Brighton & Hove    ┆ 0          ┆ 3          ┆ Manchester United  ┆ American Express  │
    │          ┆ Albion             ┆            ┆            ┆                    ┆ Stadium           │
    │ 740967   ┆ Burnley            ┆ 1          ┆ 1          ┆ Wolverhampton      ┆ Turf Moor         │
    │          ┆                    ┆            ┆            ┆ Wanderers          ┆                   │
    │ 740968   ┆ Crystal Palace     ┆ 1          ┆ 2          ┆ Arsenal            ┆ Selhurst Park     │
    │ 740969   ┆ Fulham             ┆ 2          ┆ 0          ┆ Newcastle United   ┆ Craven Cottage    │
    │ 740975   ┆ Liverpool          ┆ 1          ┆ 1          ┆ Brentford          ┆ Anfield           │
    │ 740970   ┆ Manchester City    ┆ 1          ┆ 2          ┆ Aston Villa        ┆ Etihad Stadium    │
    │ 740972   ┆ Nottingham Forest  ┆ 1          ┆ 1          ┆ AFC Bournemouth    ┆ The City Ground   │
    │ 740973   ┆ Sunderland         ┆ 2          ┆ 1          ┆ Chelsea            ┆ Stadium of Light  │
    │ 740974   ┆ Tottenham Hotspur  ┆ 1          ┆ 0          ┆ Everton            ┆ Tottenham Hotspur │
    │          ┆                    ┆            ┆            ┆                    ┆ Stadium           │
    │ 740971   ┆ West Ham United    ┆ 3          ┆ 0          ┆ Leeds United       ┆ London Stadium    │
    └──────────┴────────────────────┴────────────┴────────────┴────────────────────┴───────────────────┘



## Standings

One row per team. `points_for` and `points_against` are goals, `ties` are draws, and `note` says what a position is
worth: a European place or relegation.


```python
table = soccer.espn_soccer_standings(league="eng.1", season=SEASON)
table.select("rank", "team", "wins", "ties", "losses", "points_for", "points_against", "points", "note")
```




    shape: (20, 9)
    ┌──────┬─────────────────────┬──────┬──────┬───┬────────────┬────────────────┬────────┬────────────┐
    │ rank ┆ team                ┆ wins ┆ ties ┆ … ┆ points_for ┆ points_against ┆ points ┆ note       │
    │ ---  ┆ ---                 ┆ ---  ┆ ---  ┆   ┆ ---        ┆ ---            ┆ ---    ┆ ---        │
    │ f64  ┆ str                 ┆ f64  ┆ f64  ┆   ┆ f64        ┆ f64            ┆ f64    ┆ str        │
    ╞══════╪═════════════════════╪══════╪══════╪═══╪════════════╪════════════════╪════════╪════════════╡
    │ 1.0  ┆ Arsenal             ┆ 26.0 ┆ 7.0  ┆ … ┆ 71.0       ┆ 27.0           ┆ 85.0   ┆ Champions  │
    │      ┆                     ┆      ┆      ┆   ┆            ┆                ┆        ┆ League     │
    │ 2.0  ┆ Manchester City     ┆ 23.0 ┆ 9.0  ┆ … ┆ 77.0       ┆ 35.0           ┆ 78.0   ┆ Champions  │
    │      ┆                     ┆      ┆      ┆   ┆            ┆                ┆        ┆ League     │
    │ 3.0  ┆ Manchester United   ┆ 20.0 ┆ 11.0 ┆ … ┆ 69.0       ┆ 50.0           ┆ 71.0   ┆ Champions  │
    │      ┆                     ┆      ┆      ┆   ┆            ┆                ┆        ┆ League     │
    │ 4.0  ┆ Aston Villa         ┆ 19.0 ┆ 8.0  ┆ … ┆ 56.0       ┆ 49.0           ┆ 65.0   ┆ Champions  │
    │      ┆                     ┆      ┆      ┆   ┆            ┆                ┆        ┆ League     │
    │ 5.0  ┆ Liverpool           ┆ 17.0 ┆ 9.0  ┆ … ┆ 63.0       ┆ 53.0           ┆ 60.0   ┆ Champions  │
    │      ┆                     ┆      ┆      ┆   ┆            ┆                ┆        ┆ League     │
    │ …    ┆ …                   ┆ …    ┆ …    ┆ … ┆ …          ┆ …              ┆ …      ┆ …          │
    │ 16.0 ┆ Nottingham Forest   ┆ 11.0 ┆ 11.0 ┆ … ┆ 48.0       ┆ 51.0           ┆ 44.0   ┆ null       │
    │ 17.0 ┆ Tottenham Hotspur   ┆ 10.0 ┆ 11.0 ┆ … ┆ 48.0       ┆ 57.0           ┆ 41.0   ┆ null       │
    │ 18.0 ┆ West Ham United     ┆ 10.0 ┆ 9.0  ┆ … ┆ 46.0       ┆ 65.0           ┆ 39.0   ┆ Relegation │
    │ 19.0 ┆ Burnley             ┆ 4.0  ┆ 10.0 ┆ … ┆ 38.0       ┆ 75.0           ┆ 22.0   ┆ Relegation │
    │ 20.0 ┆ Wolverhampton       ┆ 3.0  ┆ 11.0 ┆ … ┆ 27.0       ┆ 68.0           ┆ 20.0   ┆ Relegation │
    │      ┆ Wanderers           ┆      ┆      ┆   ┆            ┆                ┆        ┆            │
    └──────┴─────────────────────┴──────┴──────┴───┴────────────┴────────────────┴────────┴────────────┘



Leagues split into conferences or groups put them all in one frame, told apart by the `group` column.


```python
mls = soccer.espn_soccer_standings(league="usa.1", season=2025)
mls.sort("group", "rank").group_by("group", maintain_order=True).head(3).select("group", "rank", "team", "points")
```




    shape: (6, 4)
    ┌────────────────────┬──────┬─────────────────────┬────────┐
    │ group              ┆ rank ┆ team                ┆ points │
    │ ---                ┆ ---  ┆ ---                 ┆ ---    │
    │ str                ┆ f64  ┆ str                 ┆ f64    │
    ╞════════════════════╪══════╪═════════════════════╪════════╡
    │ Eastern Conference ┆ 1.0  ┆ Philadelphia Union  ┆ 66.0   │
    │ Eastern Conference ┆ 2.0  ┆ FC Cincinnati       ┆ 65.0   │
    │ Eastern Conference ┆ 3.0  ┆ Inter Miami CF      ┆ 65.0   │
    │ Western Conference ┆ 1.0  ┆ San Diego FC        ┆ 63.0   │
    │ Western Conference ┆ 2.0  ┆ Vancouver Whitecaps ┆ 63.0   │
    │ Western Conference ┆ 3.0  ┆ LAFC                ┆ 60.0   │
    └────────────────────┴──────┴─────────────────────┴────────┘



## One match

`espn_soccer_summary` returns a dict of frames, one per section of ESPN's match page. The `event_id` comes from the
scoreboard; this is Manchester United's 3-0 win at Brighton.


```python
match = soccer.espn_soccer_summary(league="eng.1", event_id=740966)
{section: frame.shape for section, frame in match.items()}
```




    {'header': (1, 16),
     'lineups': (40, 10),
     'key_events': (18, 23),
     'team_stats': (2, 32),
     'commentary': (96, 24),
     'leaders': (6, 11),
     'standings': (20, 12),
     'head_to_head': (0, 0),
     'last_five': (10, 16),
     'game_info': (1, 7),
     'shootout': (0, 0)}



`key_events` holds the goals, cards and substitutions:


```python
match["key_events"].filter(pl.col("scoring_play") == True).select("clock", "team_name", "type", "short_text")
```




    shape: (3, 4)
    ┌───────┬───────────────────┬───────────────┬─────────────────────────────┐
    │ clock ┆ team_name         ┆ type          ┆ short_text                  │
    │ ---   ┆ ---               ┆ ---           ┆ ---                         │
    │ str   ┆ str               ┆ str           ┆ str                         │
    ╞═══════╪═══════════════════╪═══════════════╪═════════════════════════════╡
    │ 33'   ┆ Manchester United ┆ Goal - Header ┆ Patrick Dorgu Goal - Header │
    │ 44'   ┆ Manchester United ┆ Goal          ┆ Bryan Mbeumo Goal           │
    │ 48'   ┆ Manchester United ┆ Goal          ┆ Bruno Fernandes Goal        │
    └───────┴───────────────────┴───────────────┴─────────────────────────────┘



`team_stats` has one row per team. Its numbers arrive as text, so cast the ones you compute with.


```python
match["team_stats"].select(
    "team_name",
    pl.col("possession_pct", "total_shots", "shots_on_target", "won_corners", "accurate_passes").cast(pl.Float64),
)
```




    shape: (2, 6)
    ┌─────────────────┬────────────────┬─────────────┬─────────────────┬─────────────┬─────────────────┐
    │ team_name       ┆ possession_pct ┆ total_shots ┆ shots_on_target ┆ won_corners ┆ accurate_passes │
    │ ---             ┆ ---            ┆ ---         ┆ ---             ┆ ---         ┆ ---             │
    │ str             ┆ f64            ┆ f64         ┆ f64             ┆ f64         ┆ f64             │
    ╞═════════════════╪════════════════╪═════════════╪═════════════════╪═════════════╪═════════════════╡
    │ Brighton & Hove ┆ 52.4           ┆ 13.0        ┆ 2.0             ┆ 0.0         ┆ 415.0           │
    │ Albion          ┆                ┆             ┆                 ┆             ┆                 │
    │ Manchester      ┆ 47.6           ┆ 11.0        ┆ 7.0             ┆ 3.0         ┆ 372.0           │
    │ United          ┆                ┆             ┆                 ┆             ┆                 │
    └─────────────────┴────────────────┴─────────────┴─────────────────┴─────────────┴─────────────────┘



`lineups` lists the starters and the bench, with who came on and off:


```python
match["lineups"].filter(pl.col("home_away") == "away").select(
    "athlete", "position", "jersey", "starter", "subbed_in", "subbed_out"
).head(12)
```




    shape: (12, 6)
    ┌───────────────────┬──────────┬────────┬─────────┬───────────┬────────────┐
    │ athlete           ┆ position ┆ jersey ┆ starter ┆ subbed_in ┆ subbed_out │
    │ ---               ┆ ---      ┆ ---    ┆ ---     ┆ ---       ┆ ---        │
    │ str               ┆ str      ┆ str    ┆ bool    ┆ bool      ┆ bool       │
    ╞═══════════════════╪══════════╪════════╪═════════╪═══════════╪════════════╡
    │ Senne Lammens     ┆ G        ┆ 31     ┆ true    ┆ false     ┆ false      │
    │ Lisandro Martínez ┆ CD-L     ┆ 6      ┆ true    ┆ false     ┆ false      │
    │ Harry Maguire     ┆ CD-R     ┆ 5      ┆ true    ┆ false     ┆ false      │
    │ Luke Shaw         ┆ LB       ┆ 23     ┆ true    ┆ false     ┆ true       │
    │ Noussair Mazraoui ┆ RB       ┆ 3      ┆ true    ┆ false     ┆ true       │
    │ …                 ┆ …        ┆ …      ┆ …       ┆ …         ┆ …          │
    │ Mason Mount       ┆ RM       ┆ 7      ┆ true    ┆ false     ┆ true       │
    │ Bryan Mbeumo      ┆ F        ┆ 19     ┆ true    ┆ false     ┆ true       │
    │ Patrick Dorgu     ┆ AM-L     ┆ 13     ┆ true    ┆ false     ┆ true       │
    │ Amad Diallo       ┆ AM-R     ┆ 16     ┆ true    ┆ false     ┆ false      │
    │ Leny Yoro         ┆ SUB      ┆ 15     ┆ false   ┆ true      ┆ false      │
    └───────────────────┴──────────┴────────┴─────────┴───────────┴────────────┘



The `shootout` section fills in when a match goes to penalties. The 2026 Champions League final did.


```python
final = soccer.espn_soccer_summary(league="uefa.champions", event_id=401862897)
final["shootout"].select("team_name", "shot_number", "player", "did_score")
```




    shape: (10, 4)
    ┌─────────────────────┬─────────────┬────────────────────┬───────────┐
    │ team_name           ┆ shot_number ┆ player             ┆ did_score │
    │ ---                 ┆ ---         ┆ ---                ┆ ---       │
    │ str                 ┆ i64         ┆ str                ┆ bool      │
    ╞═════════════════════╪═════════════╪════════════════════╪═══════════╡
    │ Paris Saint-Germain ┆ 1           ┆ Gonçalo Ramos      ┆ true      │
    │ Paris Saint-Germain ┆ 2           ┆ Désiré Doué        ┆ true      │
    │ Paris Saint-Germain ┆ 3           ┆ Nuno Mendes        ┆ false     │
    │ Paris Saint-Germain ┆ 4           ┆ Achraf Hakimi      ┆ true      │
    │ Paris Saint-Germain ┆ 5           ┆ Lucas Beraldo      ┆ true      │
    │ Arsenal             ┆ 1           ┆ Viktor Gyökeres    ┆ true      │
    │ Arsenal             ┆ 2           ┆ Eberechi Eze       ┆ false     │
    │ Arsenal             ┆ 3           ┆ Declan Rice        ┆ true      │
    │ Arsenal             ┆ 4           ┆ Gabriel Martinelli ┆ true      │
    │ Arsenal             ┆ 5           ┆ Gabriel Magalhães  ┆ false     │
    └─────────────────────┴─────────────┴────────────────────┴───────────┘



## Teams, squads and schedules

`team_id` from the teams frame is the key for every team-level call.


```python
teams = soccer.espn_soccer_teams_site(league="eng.1")
teams.select("team_id", "display_name", "abbreviation", "location").head()
```




    shape: (5, 4)
    ┌─────────┬────────────────────────┬──────────────┬────────────────────────┐
    │ team_id ┆ display_name           ┆ abbreviation ┆ location               │
    │ ---     ┆ ---                    ┆ ---          ┆ ---                    │
    │ str     ┆ str                    ┆ str          ┆ str                    │
    ╞═════════╪════════════════════════╪══════════════╪════════════════════════╡
    │ 349     ┆ AFC Bournemouth        ┆ BOU          ┆ AFC Bournemouth        │
    │ 359     ┆ Arsenal                ┆ ARS          ┆ Arsenal                │
    │ 362     ┆ Aston Villa            ┆ AVL          ┆ Aston Villa            │
    │ 337     ┆ Brentford              ┆ BRE          ┆ Brentford              │
    │ 331     ┆ Brighton & Hove Albion ┆ BHA          ┆ Brighton & Hove Albion │
    └─────────┴────────────────────────┴──────────────┴────────────────────────┘




```python
ARSENAL = 359
squad = soccer.espn_soccer_team_roster(league="eng.1", team_id=ARSENAL)
squad.select("display_name", "jersey", "position_name", "age", "citizenship").head()
```




    shape: (5, 5)
    ┌───────────────────┬────────┬───────────────┬─────┬─────────────┐
    │ display_name      ┆ jersey ┆ position_name ┆ age ┆ citizenship │
    │ ---               ┆ ---    ┆ ---           ┆ --- ┆ ---         │
    │ str               ┆ str    ┆ str           ┆ i64 ┆ str         │
    ╞═══════════════════╪════════╪═══════════════╪═════╪═════════════╡
    │ Kepa Arrizabalaga ┆ 13     ┆ Goalkeeper    ┆ 32  ┆ Spain       │
    │ David Raya        ┆ 1      ┆ Goalkeeper    ┆ 31  ┆ Spain       │
    │ Illan Meslier     ┆ 30     ┆ Goalkeeper    ┆ 26  ┆ France      │
    │ Jack Porter       ┆ 55     ┆ Goalkeeper    ┆ 18  ┆ England     │
    │ Ezri Konsa        ┆ 15     ┆ Defender      ┆ 29  ┆ England     │
    └───────────────────┴────────┴───────────────┴─────┴─────────────┘



## Shorter names for one league

Twelve competitions have their own module with `league=` already filled in: `epl`, `mls`, `ucl`, `uel`, `laliga`,
`bundesliga`, `seriea`, `ligue1`, `nwsl`, `ligamx`, `wc` and `wwc`. These two calls return the same table:

```python
soccer.espn_soccer_standings(league="usa.nwsl", season=2025)
nwsl.espn_nwsl_standings(season=2025)
```


```python
from sportsdataverse.soccer import nwsl

nwsl.espn_nwsl_standings(season=2025).sort("rank").select("rank", "team", "wins", "ties", "losses", "points").head()
```




    shape: (5, 6)
    ┌──────┬─────────────────────┬──────┬──────┬────────┬────────┐
    │ rank ┆ team                ┆ wins ┆ ties ┆ losses ┆ points │
    │ ---  ┆ ---                 ┆ ---  ┆ ---  ┆ ---    ┆ ---    │
    │ f64  ┆ str                 ┆ f64  ┆ f64  ┆ f64    ┆ f64    │
    ╞══════╪═════════════════════╪══════╪══════╪════════╪════════╡
    │ 1.0  ┆ Kansas City Current ┆ 21.0 ┆ 2.0  ┆ 3.0    ┆ 65.0   │
    │ 2.0  ┆ Washington Spirit   ┆ 12.0 ┆ 8.0  ┆ 6.0    ┆ 44.0   │
    │ 3.0  ┆ Portland Thorns FC  ┆ 11.0 ┆ 7.0  ┆ 8.0    ┆ 40.0   │
    │ 4.0  ┆ Orlando Pride       ┆ 11.0 ┆ 7.0  ┆ 8.0    ┆ 40.0   │
    │ 5.0  ┆ Seattle Reign FC    ┆ 10.0 ┆ 9.0  ┆ 7.0    ┆ 39.0   │
    └──────┴─────────────────────┴──────┴──────┴────────┴────────┘



Because the league is only a string, comparing competitions is a loop. How many points separated the champions from
fourth place?


```python
LEAGUES = {"eng.1": "Premier League", "esp.1": "La Liga", "ger.1": "Bundesliga", "ita.1": "Serie A"}
rows = []
for slug, name in LEAGUES.items():
    top = soccer.espn_soccer_standings(league=slug, season=SEASON).sort("rank")
    rows.append({"league": name, "champion": top["team"][0], "points": top["points"][0], "fourth": top["points"][3]})
pl.DataFrame(rows).with_columns(gap=pl.col("points") - pl.col("fourth")).sort("gap", descending=True)
```




    shape: (4, 5)
    ┌────────────────┬────────────────┬────────┬────────┬──────┐
    │ league         ┆ champion       ┆ points ┆ fourth ┆ gap  │
    │ ---            ┆ ---            ┆ ---    ┆ ---    ┆ ---  │
    │ str            ┆ str            ┆ f64    ┆ f64    ┆ f64  │
    ╞════════════════╪════════════════╪════════╪════════╪══════╡
    │ Bundesliga     ┆ Bayern Munich  ┆ 89.0   ┆ 62.0   ┆ 27.0 │
    │ La Liga        ┆ Barcelona      ┆ 94.0   ┆ 69.0   ┆ 25.0 │
    │ Premier League ┆ Arsenal        ┆ 85.0   ┆ 65.0   ┆ 20.0 │
    │ Serie A        ┆ Internazionale ┆ 87.0   ┆ 71.0   ┆ 16.0 │
    └────────────────┴────────────────┴────────┴────────┴──────┘



## Event data

ESPN describes a match; event data lets you measure it. `soccer_open_events("statsbomb", match_id)` loads one match of
[StatsBomb open data](https://github.com/statsbomb/open-data) (free for research and non-commercial use, with credit to
StatsBomb), one row per event. Match 8658 is the 2018 World Cup final, France 4-2 Croatia.


```python
import warnings

from sportsdataverse.soccer import soccer_open_events

warnings.filterwarnings("ignore", message=r"\s*You are about to use StatsBomb")  # the license notice, once is enough

events = soccer_open_events("statsbomb", 8658, coordinates="statsbomb")
shots = events.filter(pl.col("event_type") == "SHOT")
shots.group_by("team_id", "result").len().sort("team_id", "len", descending=[False, True])
```




    shape: (9, 3)
    ┌─────────┬────────────┬─────┐
    │ team_id ┆ result     ┆ len │
    │ ---     ┆ ---        ┆ --- │
    │ str     ┆ str        ┆ u32 │
    ╞═════════╪════════════╪═════╡
    │ 771     ┆ SAVED      ┆ 3   │
    │ 771     ┆ GOAL       ┆ 3   │
    │ 771     ┆ BLOCKED    ┆ 1   │
    │ 771     ┆ OFF_TARGET ┆ 1   │
    │ 785     ┆ OFF_TARGET ┆ 8   │
    │ 785     ┆ BLOCKED    ┆ 4   │
    │ 785     ┆ GOAL       ┆ 2   │
    │ 785     ┆ OWN_GOAL   ┆ 1   │
    │ 785     ┆ SAVED      ┆ 1   │
    └─────────┴────────────┴─────┘



[sdvplot](https://sdvplot.sportsdataverse.org/) puts those coordinates on a pitch. StatsBomb records every shot as if
the team attacked left to right, so `flip=` turns France's to the other end. The own goal is left out: it is recorded
from the defending side.


```python
import matplotlib.pyplot as plt
import sdvplot

GRASS, LINES = "#f3f5f0", "#9aa394"
MARKINGS = ["touchline", "goal_line", "corner_arc", "halfway_line", "center_circle", "center_mark", "penalty_box",
            "goal_box", "penalty_mark", "corner_defensive_mark", "goal"]
LIGHT = {"plot_background": "white", "pitch_apron": GRASS, "defensive_half_pitch": GRASS, "offensive_half_pitch": GRASS}
LIGHT |= dict.fromkeys(MARKINGS, LINES)  # a pale pitch, so the marks are what you see
TEAMS = {"771": ("France", "#0055a4"), "785": ("Croatia", "#c8102e")}  # StatsBomb's team ids
xy = sdvplot.pitch_coords(
    shots.filter(pl.col("result") != "OWN_GOAL").with_columns(france=pl.col("team_id") == "771"),
    provider="statsbomb",
    x="coordinates_x",
    y="coordinates_y",
    flip="france",
)
ax = sdvplot.surface("soccer", color_updates=LIGHT)
for team_id, (team, color) in TEAMS.items():
    own = xy.filter(pl.col("team_id") == team_id)
    goals = own.filter(pl.col("result") == "GOAL")
    ax.scatter(own["pitch_x"], own["pitch_y"], s=30, color=color, alpha=0.6, zorder=10, label=f"{team} shots")
    ax.scatter(goals["pitch_x"], goals["pitch_y"], s=200, marker="*", color=color, edgecolor="black", zorder=10,
               label=f"{team} goals")
ax.set_title("2018 World Cup final: France (attacking left) v Croatia (attacking right)")
ax.legend(loc="upper center", ncol=2, bbox_to_anchor=(0.5, 0))
plt.show()
```



![png](13_soccer_intro_files/13_soccer_intro_30_0.png)



## Recipe: find the creators the goals column misses

**The brief:** a club wants a wide player or midfielder who gets the ball into dangerous places. The list on the desk
is sorted by goals, which rewards whoever takes the last touch. Using the last eight matches of the 2018 World Cup,
quarter-finals to final, rank players by what they did *before* the shot.

The measure is [Expected Threat](https://karun.in/blog/expected-threat.html) (xT). The pitch is cut into zones, each
worth the chance that a team with the ball there soon scores, and a pass or carry earns the difference between where it
started and where it ended.

### 1. Get the data

`soccer_open_dataset` loads a match, `soccer_spadl` turns it into one row per action on a 105 x 68 m pitch, and
`soccer_xthreat_rate` adds `xt_value` to every completed pass, cross and carry. Totals favor whoever played extra time,
so minutes are needed too: they come from the lineups and the substitution events.


```python
from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl, soccer_xthreat_rate

MATCHES = [8649, 8650, 8651, 8652, 8655, 8656, 8657, 8658]  # quarter-finals to final, 2018
SHOOTOUT = 5  # StatsBomb's period number for a penalty shootout


def minutes_played(match):
    """One row per player who appeared: name, team, starting position and minutes on the pitch."""
    last_period = [p for p in match.metadata.periods if p.id != SHOOTOUT][-1]
    full_time = last_period.end_timestamp.total_seconds() / 60
    on = {p.player_id: 0.0 for team in match.metadata.teams for p in team.players if p.starting}
    off = {}
    for event in match.events:
        if event.event_name == "substitution":
            minute = (event.period.start_timestamp + event.timestamp).total_seconds() / 60
            off[event.player.player_id] = on[event.replacement_player.player_id] = minute
    return pl.DataFrame(
        {
            "player_id": p.player_id,
            "player": p.full_name.replace("''", "'"),
            "team": team.name,
            "starts": int(p.starting),
            "position": str(p.starting_position) if p.starting else None,
            "minutes": off.get(p.player_id, full_time) - on[p.player_id],
        }
        for team in match.metadata.teams
        for p in team.players
        if p.player_id in on
    )


matches = [soccer_open_dataset("statsbomb", match_id) for match_id in MATCHES]
minutes = pl.concat([minutes_played(match) for match in matches])
actions = pl.concat([soccer_xthreat_rate(soccer_spadl(match)) for match in matches]).filter(
    pl.col("period_id") != SHOOTOUT
)
print(f"{len(matches)} matches, {actions.height:,} actions, {minutes['player_id'].n_unique()} players")
```

    8 matches, 16,452 actions, 124 players


### 2. The list you were handed

Goals, sorted.


```python
is_goal = pl.col("type_name").str.starts_with("shot") & (pl.col("result_name") == "success")
players = (
    minutes.group_by("player_id", "player", "team")
    .agg(pl.col("minutes").sum(), position=pl.col("position").drop_nulls().mode().sort().first())
    .join(
        actions.group_by("player_id").agg(goals=is_goal.sum(), xt=pl.col("xt_value").sum()),
        on="player_id",
        how="left",
    )
    .with_columns(pl.col("goals", "xt").fill_null(0))
    .with_columns(xt_per_90=90 * pl.col("xt") / pl.col("minutes"))
)
players.sort("goals", "minutes", "player", descending=[True, False, False]).select(
    "player", "team", "position", pl.col("minutes").round(0), "goals"
).head(8)
```




    shape: (8, 5)
    ┌─────────────────────────────────┬─────────┬───────────────────────────┬─────────┬───────┐
    │ player                          ┆ team    ┆ position                  ┆ minutes ┆ goals │
    │ ---                             ┆ ---     ┆ ---                       ┆ ---     ┆ ---   │
    │ str                             ┆ str     ┆ str                       ┆ f64     ┆ u32   │
    ╞═════════════════════════════════╪═════════╪═══════════════════════════╪═════════╪═══════╡
    │ Antoine Griezmann               ┆ France  ┆ Center Attacking Midfield ┆ 291.0   ┆ 2     │
    │ Ivan Perišić                    ┆ Croatia ┆ Left Wing                 ┆ 295.0   ┆ 2     │
    │ Mario Mandžukić                 ┆ Croatia ┆ Striker                   ┆ 352.0   ┆ 2     │
    │ Renato Soares de Oliveira Augu… ┆ Brazil  ┆ null                      ┆ 23.0    ┆ 1     │
    │ Denis Cheryshev                 ┆ Russia  ┆ Left Wing                 ┆ 69.0    ┆ 1     │
    │ Mário Figueira Fernandes        ┆ Russia  ┆ Right Back                ┆ 131.0   ┆ 1     │
    │ Andrej Kramarić                 ┆ Croatia ┆ Center Attacking Midfield ┆ 142.0   ┆ 1     │
    │ Thomas Meunier                  ┆ Belgium ┆ Right Back                ┆ 192.0   ┆ 1     │
    └─────────────────────────────────┴─────────┴───────────────────────────┴─────────┴───────┘



Two goals in three matches tops the list, and it says nothing about how the ball got there.

### 3. Rank by threat created instead

xT per 90 minutes, for everyone with at least two full matches (180 minutes). Below that, one good run into the box
decides the rate.


```python
regulars = players.filter(pl.col("minutes") >= 180).sort("xt_per_90", descending=True)
regulars.select(
    "player", "team", "position", pl.col("minutes").round(0), "goals", pl.col("xt_per_90").round(3)
).head(8)
```




    shape: (8, 6)
    ┌──────────────────────┬─────────┬─────────────────────────┬─────────┬───────┬───────────┐
    │ player               ┆ team    ┆ position                ┆ minutes ┆ goals ┆ xt_per_90 │
    │ ---                  ┆ ---     ┆ ---                     ┆ ---     ┆ ---   ┆ ---       │
    │ str                  ┆ str     ┆ str                     ┆ f64     ┆ u32   ┆ f64       │
    ╞══════════════════════╪═════════╪═════════════════════════╪═════════╪═══════╪═══════════╡
    │ Eden Hazard          ┆ Belgium ┆ Left Wing               ┆ 289.0   ┆ 1     ┆ 0.202     │
    │ Šime Vrsaljko        ┆ Croatia ┆ Right Back              ┆ 334.0   ┆ 0     ┆ 0.172     │
    │ Kevin De Bruyne      ┆ Belgium ┆ Right Wing              ┆ 289.0   ┆ 1     ┆ 0.17      │
    │ Kylian Mbappé Lottin ┆ France  ┆ Right Wing              ┆ 285.0   ┆ 1     ┆ 0.157     │
    │ Ivan Rakitić         ┆ Croatia ┆ Left Attacking Midfield ┆ 362.0   ┆ 0     ┆ 0.155     │
    │ Raheem Sterling      ┆ England ┆ Left Forward            ┆ 213.0   ┆ 0     ┆ 0.151     │
    │ Benjamin Pavard      ┆ France  ┆ Right Back              ┆ 293.0   ┆ 0     ┆ 0.125     │
    │ Paul Pogba           ┆ France  ┆ Left Central Midfield   ┆ 293.0   ┆ 1     ┆ 0.124     │
    └──────────────────────┴─────────┴─────────────────────────┴─────────┴───────┴───────────┘



Eden Hazard first is no surprise. Second is a right-back with no goals: Šime Vrsaljko, ahead of Kevin De Bruyne. Before
putting him on the shortlist, check where his threat came from.

### 4. Check the find on the pitch

His ten most valuable passes and crosses. SPADL already uses meters on a 105 x 68 pitch with every team attacking to
the right, so shifting the origin to the center spot is all the conversion the drawing needs.


```python
name = regulars["player"][1]
best = (
    actions.filter(
        (pl.col("player_id") == regulars["player_id"][1]) & pl.col("type_name").is_in(["pass", "cross"])
    )
    .sort("xt_value", descending=True, nulls_last=True)
    .head(10)
)
ax = sdvplot.surface("soccer", color_updates=LIGHT)
for x0, y0, x1, y1 in best.select("start_x", "start_y", "end_x", "end_y").iter_rows():
    ax.annotate("", xy=(x1 - 52.5, y1 - 34), xytext=(x0 - 52.5, y0 - 34), zorder=10,
                arrowprops={"arrowstyle": "-|>", "color": "#c8102e", "lw": 2})
ax.set_title(f"{name}: his ten most dangerous passes and crosses, attacking right")
plt.show()
```



![png](13_soccer_intro_files/13_soccer_intro_39_0.png)



### 5. The chart for the meeting

One chart that holds both lists: threat created across, goals up, and names only on the players worth talking about.


```python
fig, ax = plt.subplots(figsize=(9, 5))
ax.scatter(regulars["xt_per_90"], regulars["goals"], s=45, color="#b8b8b8", zorder=2)
top = regulars.head(6)
ax.scatter(top["xt_per_90"], top["goals"], s=70, color="#c8102e", zorder=3)
for i, (player, team, xt, goals) in enumerate(top.select("player", "team", "xt_per_90", "goals").iter_rows()):
    height = 9 + 26 * (i % 5)  # stagger the names so neighbors don't collide
    ax.annotate(f"{player}\n{team}", (xt, goals), xytext=(0, height), textcoords="offset points", ha="center",
                fontsize=8, arrowprops={"arrowstyle": "-", "color": "#c8102e", "lw": 0.5})
ax.set_yticks(range(regulars["goals"].max() + 1))
ax.set_ylim(-0.3, regulars["goals"].max() + 0.6)
ax.set_xlabel("Expected Threat created per 90 minutes (passes, crosses and carries)")
ax.set_ylabel("Goals")
ax.set_title("Who moved the ball into danger? 2018 World Cup, quarter-finals to final", loc="left")
ax.spines[["top", "right"]].set_visible(False)
fig.text(0.01, -0.02, "Data: StatsBomb open data. Players with 180+ minutes.", fontsize=8, color="#666666")
plt.show()
```



![png](13_soccer_intro_files/13_soccer_intro_41_0.png)



**The answer:** scout Vrsaljko's role, not the scorers. Three caveats belong in the same email. It is three matches per
player, xT gives nothing for the pass that beats a press but goes sideways, and a full-back in a team that attacks down
his side gets more of these chances than one who doesn't. To run it on another tournament, swap the match ids: StatsBomb
lists them in its [open-data repository](https://github.com/statsbomb/open-data/tree/master/data/matches).

## Where to next

- Every function is documented under **Soccer → Reference** in the sidebar.
- Other event providers (Opta, Wyscout, Sportec and more) load through kloppy; pass the dataset to
  `soccer_events_to_frame(dataset)` or `soccer_spadl(dataset)`.
- [Soccer beyond ESPN](25_soccer_sources_intro.md): expected goals for MLS and the NWSL, transfer fees, and results back to
  the 1990s.
- In R, [worldfootballR](https://jaseziv.github.io/worldfootballR/) covers the European leagues.
