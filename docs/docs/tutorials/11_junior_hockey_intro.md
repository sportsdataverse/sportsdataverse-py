---
title: Junior & minor hockey tutorial
description: "Nineteen leagues, from the American Hockey League to Junior A, run on the same stats provider, HockeyTech."
sidebar_label: Junior & minor hockey
sidebar_position: 11
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/11_junior_hockey_intro.ipynb
---

# 🏒 Junior and minor pro hockey

> This page is the executed notebook [`11_junior_hockey_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/11_junior_hockey_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/11_junior_hockey_intro.ipynb) to run it yourself.

Nineteen leagues, from the American Hockey League to Junior A, run on the same stats provider, HockeyTech. So one set of
functions covers them all: learn it for one league and change the prefix for the next. No key needed.

The page ends with a [recipe](#recipe-buy-or-sell-at-the-trade-deadline): your junior team is fourth in January, and you have
to decide whether to trade the future for a run at the title.

## Setup

```sh
pip install sportsdataverse matplotlib
```

Replace `ohl` with any league code from the table below:

| You want | Use |
|---|---|
| Games and results | [`ohl_schedule`](../ohl/reference/additional.md#ohl_schedule) |
| The table | [`ohl_standings`](../ohl/reference/additional.md#ohl_standings) |
| Who leads the league | [`ohl_leaders`](../ohl/reference/additional.md#ohl_leaders) |
| Teams and rosters | [`ohl_teams`](../ohl/reference/additional.md#ohl_teams), [`ohl_team_roster`](../ohl/reference/additional.md#ohl_team_roster) |
| A player's career | [`ohl_player_stats`](../ohl/reference/additional.md#ohl_player_stats) |
| One game | [`ohl_game_summary`](../ohl/reference/additional.md#ohl_game_summary), [`ohl_pbp`](../ohl/reference/additional.md#ohl_pbp) |
| The list of seasons | [`ohl_season_id`](../ohl/reference/additional.md#ohl_season_id) |

| Level | League codes |
|---|---|
| Minor pro | `ahl`, `echl`, `sphl` |
| Major junior (Canadian Hockey League) | `ohl`, `whl`, `qmjhl` |
| Junior in the United States | `ushl` |
| Junior A and B in Canada | `bchl`, `ajhl`, `sjhl`, `mjhl`, `ojhl`, `cchl`, `nojhl`, `mhl`, `gojhl`, `vijhl`, `kijhl` |
| Memorial Cup, the major junior championship | `chl` |


```python
import matplotlib.pyplot as plt
import polars as pl
import sportsdataverse as sdv
from sportsdataverse.hockey import ahl, ohl, qmjhl, whl

SEASON = 2026  # the 2025-26 season
```

## Games

One row per game. Scores and dates come as text, so convert them when you need to count:


```python
schedule = ahl.ahl_schedule(season=SEASON).with_columns(pl.col("home_score", "away_score").cast(pl.Int64))
print(schedule.shape)
schedule.select(
    "game_id", pl.col("game_date").str.slice(0, 10), "away_team", "away_score", "home_team", "home_score"
).head()
```

    (1152, 12)





    shape: (5, 6)
    ┌─────────┬────────────┬───────────────────────┬────────────┬─────────────────────┬────────────┐
    │ game_id ┆ game_date  ┆ away_team             ┆ away_score ┆ home_team           ┆ home_score │
    │ ---     ┆ ---        ┆ ---                   ┆ ---        ┆ ---                 ┆ ---        │
    │ i64     ┆ str        ┆ str                   ┆ i64        ┆ str                 ┆ i64        │
    ╞═════════╪════════════╪═══════════════════════╪════════════╪═════════════════════╪════════════╡
    │ 1027781 ┆ 2025-10-10 ┆ Cleveland Monsters    ┆ 1          ┆ Utica Comets        ┆ 0          │
    │ 1027779 ┆ 2025-10-10 ┆ Toronto Marlies       ┆ 3          ┆ Rochester Americans ┆ 4          │
    │ 1027777 ┆ 2025-10-10 ┆ Laval Rocket          ┆ 1          ┆ Manitoba Moose      ┆ 4          │
    │ 1027780 ┆ 2025-10-10 ┆ Grand Rapids Griffins ┆ 4          ┆ Texas Stars         ┆ 3          │
    │ 1027775 ┆ 2025-10-10 ┆ Calgary Wranglers     ┆ 4          ┆ Colorado Eagles     ┆ 7          │
    └─────────┴────────────┴───────────────────────┴────────────┴─────────────────────┴────────────┘



Every meeting between two teams:


```python
pair = ["Hershey Bears", "Wilkes-Barre/Scranton Penguins"]
schedule.filter(pl.col("home_team").is_in(pair) & pl.col("away_team").is_in(pair)).select(
    pl.col("game_date").str.slice(0, 10), "away_team", "away_score", "home_team", "home_score", "game_status"
)
```




    shape: (10, 6)
    ┌────────────┬──────────────────────┬────────────┬──────────────────────┬────────────┬─────────────┐
    │ game_date  ┆ away_team            ┆ away_score ┆ home_team            ┆ home_score ┆ game_status │
    │ ---        ┆ ---                  ┆ ---        ┆ ---                  ┆ ---        ┆ ---         │
    │ str        ┆ str                  ┆ i64        ┆ str                  ┆ i64        ┆ str         │
    ╞════════════╪══════════════════════╪════════════╪══════════════════════╪════════════╪═════════════╡
    │ 2025-11-26 ┆ Wilkes-Barre/Scranto ┆ 6          ┆ Hershey Bears        ┆ 3          ┆ Final       │
    │            ┆ n Penguins           ┆            ┆                      ┆            ┆             │
    │ 2025-11-29 ┆ Wilkes-Barre/Scranto ┆ 2          ┆ Hershey Bears        ┆ 6          ┆ Final       │
    │            ┆ n Penguins           ┆            ┆                      ┆            ┆             │
    │ 2025-12-06 ┆ Wilkes-Barre/Scranto ┆ 4          ┆ Hershey Bears        ┆ 1          ┆ Final       │
    │            ┆ n Penguins           ┆            ┆                      ┆            ┆             │
    │ 2025-12-21 ┆ Hershey Bears        ┆ 1          ┆ Wilkes-Barre/Scranto ┆ 3          ┆ Final       │
    │            ┆                      ┆            ┆ n Penguins           ┆            ┆             │
    │ 2025-12-27 ┆ Hershey Bears        ┆ 2          ┆ Wilkes-Barre/Scranto ┆ 5          ┆ Final       │
    │            ┆                      ┆            ┆ n Penguins           ┆            ┆             │
    │ 2026-01-23 ┆ Wilkes-Barre/Scranto ┆ 4          ┆ Hershey Bears        ┆ 3          ┆ Final SO    │
    │            ┆ n Penguins           ┆            ┆                      ┆            ┆             │
    │ 2026-02-04 ┆ Hershey Bears        ┆ 1          ┆ Wilkes-Barre/Scranto ┆ 4          ┆ Final       │
    │            ┆                      ┆            ┆ n Penguins           ┆            ┆             │
    │ 2026-02-07 ┆ Wilkes-Barre/Scranto ┆ 4          ┆ Hershey Bears        ┆ 3          ┆ Final OT    │
    │            ┆ n Penguins           ┆            ┆                      ┆            ┆             │
    │ 2026-03-13 ┆ Hershey Bears        ┆ 4          ┆ Wilkes-Barre/Scranto ┆ 2          ┆ Final       │
    │            ┆                      ┆            ┆ n Penguins           ┆            ┆             │
    │ 2026-04-15 ┆ Hershey Bears        ┆ 5          ┆ Wilkes-Barre/Scranto ┆ 1          ┆ Final       │
    │            ┆                      ┆            ┆ n Penguins           ┆            ┆             │
    └────────────┴──────────────────────┴────────────┴──────────────────────┴────────────┴─────────────┘



## Standings and leaders


```python
table = ohl.ohl_standings(season=SEASON)
table.with_columns(pl.col("games_played", "wins", "goals_for", "goals_against").cast(pl.Int64)).select(
    "team", "games_played", "wins", "points", goal_difference=pl.col("goals_for") - pl.col("goals_against")
).sort("points", descending=True).head()
```




    shape: (5, 5)
    ┌──────────────────────────┬──────────────┬──────┬────────┬─────────────────┐
    │ team                     ┆ games_played ┆ wins ┆ points ┆ goal_difference │
    │ ---                      ┆ ---          ┆ ---  ┆ ---    ┆ ---             │
    │ str                      ┆ i64          ┆ i64  ┆ i64    ┆ i64             │
    ╞══════════════════════════╪══════════════╪══════╪════════╪═════════════════╡
    │ xyz - Brantford Bulldogs ┆ 68           ┆ 48   ┆ 106    ┆ 106             │
    │ xy - Kitchener Rangers   ┆ 68           ┆ 47   ┆ 101    ┆ 82              │
    │ x - Ottawa 67's          ┆ 68           ┆ 47   ┆ 100    ┆ 105             │
    │ xy - Barrie Colts        ┆ 68           ┆ 45   ┆ 99     ┆ 52              │
    │ xy - Windsor Spitfires   ┆ 68           ┆ 44   ┆ 97     ┆ 91              │
    └──────────────────────────┴──────────────┴──────┴────────┴─────────────────┘



[`qmjhl_leaders`](../qmjhl/reference/additional.md#qmjhl_leaders) holds several top lists in one table. `type_formatted` says
which one a row belongs to:


```python
leaders = qmjhl.qmjhl_leaders(season=SEASON)
leaders.filter(pl.col("type_formatted") == "Points").select(
    "rank", "name", "team_code", "position", points="stat_formatted"
)
```




    shape: (5, 5)
    ┌──────┬───────────────────┬───────────┬──────────┬────────┐
    │ rank ┆ name              ┆ team_code ┆ position ┆ points │
    │ ---  ┆ ---               ┆ ---       ┆ ---      ┆ ---    │
    │ i64  ┆ str               ┆ str       ┆ str      ┆ str    │
    ╞══════╪═══════════════════╪═══════════╪══════════╪════════╡
    │ 1    ┆ Maxim Massé       ┆ Chi       ┆ RW       ┆ 102    │
    │ 2    ┆ Philippe Veilleux ┆ VdO       ┆ LW       ┆ 96     │
    │ 3    ┆ Thomas Verdon     ┆ Rou       ┆ C        ┆ 95     │
    │ 4    ┆ Justin Larose     ┆ NFL       ┆ LW       ┆ 88     │
    │ 5    ┆ Félix Lacerte     ┆ Sha       ┆ RW       ┆ 86     │
    └──────┴───────────────────┴───────────┴──────────┴────────┘



## Teams and players

Find a team's id, then ask for its roster. The roster has about 45 columns, among them birth date, size, hometown and NHL draft
status:


```python
teams = whl.whl_teams(season=SEASON)
teams.select("team_id", "team_name", "team_code").head()
```




    shape: (5, 3)
    ┌─────────┬─────────────────────┬───────────┐
    │ team_id ┆ team_name           ┆ team_code │
    │ ---     ┆ ---                 ┆ ---       │
    │ i64     ┆ str                 ┆ str       │
    ╞═════════╪═════════════════════╪═══════════╡
    │ 201     ┆ Brandon Wheat Kings ┆ BDN       │
    │ 202     ┆ Calgary Hitmen      ┆ CGY       │
    │ 228     ┆ Edmonton Oil Kings  ┆ EDM       │
    │ 226     ┆ Everett Silvertips  ┆ EVT       │
    │ 203     ┆ Kamloops Blazers    ┆ KAM       │
    └─────────┴─────────────────────┴───────────┘




```python
team_id = teams.filter(pl.col("team_name") == "Everett Silvertips")["team_id"][0]
roster = whl.whl_team_roster(team_id=team_id, season=SEASON)
roster.select("player_id", "name", "position", "shoots", "birthdate", "height", "weight", "draft_status").head()
```




    shape: (5, 8)
    ┌───────────┬───────────────┬──────────┬────────┬────────────┬────────┬────────┬───────────────────┐
    │ player_id ┆ name          ┆ position ┆ shoots ┆ birthdate  ┆ height ┆ weight ┆ draft_status      │
    │ ---       ┆ ---           ┆ ---      ┆ ---    ┆ ---        ┆ ---    ┆ ---    ┆ ---               │
    │ i64       ┆ str           ┆ str      ┆ str    ┆ str        ┆ str    ┆ str    ┆ str               │
    ╞═══════════╪═══════════════╪══════════╪════════╪════════════╪════════╪════════╪═══════════════════╡
    │ 29233     ┆ Luke Vlooswyk ┆ D        ┆ R      ┆ 2007-01-09 ┆ 6'5    ┆ 210    ┆ 2025 by PHI, 2022 │
    │           ┆               ┆          ┆        ┆            ┆        ┆        ┆ by RD             │
    │ 29530     ┆ Kayd Ruedig   ┆ D        ┆ R      ┆ 2007-07-07 ┆ 5'11   ┆ 172    ┆ 2022 by Portland  │
    │ 29683     ┆ Landon DuPont ┆ D        ┆ R      ┆ 2009-05-28 ┆ 5'11   ┆ 183    ┆ 2024 by EVT       │
    │ 30059     ┆ Reid Nicol    ┆ C        ┆ L      ┆ 2010-02-04 ┆ 6'1    ┆ 201    ┆ 2025 by EVT       │
    │ 29026     ┆ Carter Bear   ┆ LW       ┆ L      ┆ 2006-11-04 ┆ 6'0    ┆ 177    ┆ 2025 by DET, 2021 │
    │           ┆               ┆          ┆        ┆            ┆        ┆        ┆ by EVT            │
    └───────────┴───────────────┴──────────┴────────┴────────────┴────────┴────────┴───────────────────┘



A player's career comes one row per season and team. Here is the QMJHL's leading scorer:


```python
top_scorer = leaders.filter(pl.col("type_formatted") == "Points")["player_id"][0]
qmjhl.qmjhl_player_stats(player_id=top_scorer).select(
    "season_name", "team_name", "stat_type", "games_played", "goals", "assists", "points"
)
```




    shape: (15, 7)
    ┌──────────────────────────┬─────────────┬───────────┬──────────────┬───────┬─────────┬────────┐
    │ season_name              ┆ team_name   ┆ stat_type ┆ games_played ┆ goals ┆ assists ┆ points │
    │ ---                      ┆ ---         ┆ ---       ┆ ---          ┆ ---   ┆ ---     ┆ ---    │
    │ str                      ┆ str         ┆ str       ┆ str          ┆ str   ┆ str     ┆ str    │
    ╞══════════════════════════╪═════════════╪═══════════╪══════════════╪═══════╪═════════╪════════╡
    │ 2025-26 | Regular Season ┆ Chicoutimi, ┆ regular   ┆ 63           ┆ 51    ┆ 51      ┆ 102    │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ 2024-25 | Regular Season ┆ Chicoutimi, ┆ regular   ┆ 47           ┆ 33    ┆ 26      ┆ 59     │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ 2023-24 | Regular Season ┆ Chicoutimi, ┆ regular   ┆ 67           ┆ 36    ┆ 39      ┆ 75     │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ 2022-23 | Regular Season ┆ Chicoutimi, ┆ regular   ┆ 65           ┆ 29    ┆ 33      ┆ 62     │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ Total                    ┆ null        ┆ regular   ┆ 242          ┆ 149   ┆ 149     ┆ 298    │
    │ …                        ┆ …           ┆ …         ┆ …            ┆ …     ┆ …       ┆ …      │
    │ 2026 | Playoffs          ┆ Chicoutimi, ┆ playoff   ┆ 20           ┆ 6     ┆ 18      ┆ 24     │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ 2025 | Playoffs          ┆ Chicoutimi, ┆ playoff   ┆ 11           ┆ 2     ┆ 6       ┆ 8      │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ 2024 | Playoffs          ┆ Chicoutimi, ┆ playoff   ┆ 8            ┆ 3     ┆ 3       ┆ 6      │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ 2023 | Playoffs          ┆ Chicoutimi, ┆ playoff   ┆ 5            ┆ 0     ┆ 1       ┆ 1      │
    │                          ┆ Saguenéens  ┆           ┆              ┆       ┆         ┆        │
    │ Total                    ┆ null        ┆ playoff   ┆ 44           ┆ 11    ┆ 28      ┆ 39     │
    └──────────────────────────┴─────────────┴───────────┴──────────────┴───────┴─────────┴────────┘



## One game

[`ohl_game_summary`](../ohl/reference/additional.md#ohl_game_summary) returns five tables in a dictionary: `game`, `goals`,
`penalties`, `shots_by_period` and `three_stars`.


```python
last_game = ohl.ohl_schedule(season=SEASON).sort("game_date")["game_id"][-1]
summary = ohl.ohl_game_summary(game_id=last_game)
summary["game"].select("date", "away_team", "away_score", "home_team", "home_score", "venue", "attendance")
```




    shape: (1, 7)
    ┌───────────┬─────────────────────┬────────────┬───────────┬────────────┬─────────────┬────────────┐
    │ date      ┆ away_team           ┆ away_score ┆ home_team ┆ home_score ┆ venue       ┆ attendance │
    │ ---       ┆ ---                 ┆ ---        ┆ ---       ┆ ---        ┆ ---         ┆ ---        │
    │ str       ┆ str                 ┆ i64        ┆ str       ┆ i64        ┆ str         ┆ str        │
    ╞═══════════╪═════════════════════╪════════════╪═══════════╪════════════╪═════════════╪════════════╡
    │ Sunday,   ┆ Peterborough Petes  ┆ 7          ┆ Oshawa    ┆ 3          ┆ Tribute     ┆ null       │
    │ March 22, ┆                     ┆            ┆ Generals  ┆            ┆ Communities ┆            │
    │ 2026      ┆                     ┆            ┆           ┆            ┆ Centre      ┆            │
    └───────────┴─────────────────────┴────────────┴───────────┴────────────┴─────────────┴────────────┘




```python
summary["goals"].select(
    "period_id",
    "time",
    "goal_scorer_team_code",
    "goal_scorer_first_name",
    "goal_scorer_last_name",
    "power_play",
    "empty_net",
)
```




    shape: (10, 7)
    ┌───────────┬───────┬─────────────────┬─────────────────┬─────────────────┬────────────┬───────────┐
    │ period_id ┆ time  ┆ goal_scorer_tea ┆ goal_scorer_fir ┆ goal_scorer_las ┆ power_play ┆ empty_net │
    │ ---       ┆ ---   ┆ m_code          ┆ st_name         ┆ t_name          ┆ ---        ┆ ---       │
    │ i64       ┆ str   ┆ ---             ┆ ---             ┆ ---             ┆ str        ┆ str       │
    │           ┆       ┆ str             ┆ str             ┆ str             ┆            ┆           │
    ╞═══════════╪═══════╪═════════════════╪═════════════════╪═════════════════╪════════════╪═══════════╡
    │ 1         ┆ 0:18  ┆ OSH             ┆ Onni            ┆ Kalto           ┆ 0          ┆ 0         │
    │ 1         ┆ 2:13  ┆ PBO             ┆ Brandt          ┆ Rooyakkers      ┆ 0          ┆ 0         │
    │ 1         ┆ 4:28  ┆ PBO             ┆ Brennan         ┆ Faulkner        ┆ 0          ┆ 0         │
    │ 1         ┆ 6:12  ┆ PBO             ┆ Leon            ┆ Kolarik         ┆ 0          ┆ 0         │
    │ 1         ┆ 6:53  ┆ PBO             ┆ Calum           ┆ Hartnell        ┆ 0          ┆ 0         │
    │ 1         ┆ 12:34 ┆ PBO             ┆ Matthew         ┆ Perreault       ┆ 0          ┆ 0         │
    │ 3         ┆ 3:33  ┆ OSH             ┆ Rowen           ┆ Sang            ┆ 0          ┆ 0         │
    │ 3         ┆ 8:11  ┆ PBO             ┆ Kieron          ┆ Walton          ┆ 1          ┆ 0         │
    │ 3         ┆ 17:05 ┆ OSH             ┆ Harrison        ┆ Franssen        ┆ 0          ┆ 0         │
    │ 3         ┆ 17:26 ┆ PBO             ┆ Brennan         ┆ Faulkner        ┆ 0          ┆ 0         │
    └───────────┴───────┴─────────────────┴─────────────────┴─────────────────┴────────────┴───────────┘




```python
summary["three_stars"].select("first_name", "last_name", "jersey_number")
```




    shape: (3, 3)
    ┌────────────┬────────────┬───────────────┐
    │ first_name ┆ last_name  ┆ jersey_number │
    │ ---        ┆ ---        ┆ ---           │
    │ str        ┆ str        ┆ str           │
    ╞════════════╪════════════╪═══════════════╡
    │ Matthew    ┆ Perreault  ┆ 72            │
    │ Leo        ┆ Laschon    ┆ 86            │
    │ Brandt     ┆ Rooyakkers ┆ 20            │
    └────────────┴────────────┴───────────────┘



Play-by-play has shots, goals, hits, penalties and faceoffs, with coordinates for most of them. A goal also appears as the shot
that scored it, marked `is_goal_twin`, so count one or the other:


```python
ahl_game = schedule.sort("game_date")["game_id"][-1]
plays = ahl.ahl_pbp(game_id=ahl_game)
plays.group_by("event").agg(plays=pl.len()).sort("plays", descending=True)
```




    shape: (4, 2)
    ┌───────────────┬───────┐
    │ event         ┆ plays │
    │ ---           ┆ ---   │
    │ str           ┆ u32   │
    ╞═══════════════╪═══════╡
    │ shot          ┆ 65    │
    │ penalty       ┆ 9     │
    │ goal          ┆ 6     │
    │ goalie_change ┆ 4     │
    └───────────────┴───────┘




```python
plays.filter((pl.col("event") == "goal") & ~pl.col("is_goal_twin")).select(
    "period_of_game", "time_of_period", "player_name_first", "player_name_last", "x_coord", "y_coord"
)
```




    shape: (6, 6)
    ┌────────────────┬────────────────┬───────────────────┬──────────────────┬────────────┬────────────┐
    │ period_of_game ┆ time_of_period ┆ player_name_first ┆ player_name_last ┆ x_coord    ┆ y_coord    │
    │ ---            ┆ ---            ┆ ---               ┆ ---              ┆ ---        ┆ ---        │
    │ str            ┆ str            ┆ str               ┆ str              ┆ f64        ┆ f64        │
    ╞════════════════╪════════════════╪═══════════════════╪══════════════════╪════════════╪════════════╡
    │ 1              ┆ 0:54           ┆ Dakota            ┆ Mermis           ┆ -77.0      ┆ -1.983333  │
    │ 1              ┆ 9:43           ┆ Vinzenz           ┆ Rohrer           ┆ 71.666667  ┆ 18.133333  │
    │ 2              ┆ 1:46           ┆ Vinni             ┆ Lettieri         ┆ -71.0      ┆ -28.333333 │
    │ 3              ┆ 7:06           ┆ Jacob             ┆ Quillan          ┆ -88.0      ┆ -6.516667  │
    │ 3              ┆ 8:47           ┆ Owen              ┆ Beck             ┆ 74.333333  ┆ -6.516667  │
    │ 3              ┆ 19:53          ┆ Michael           ┆ Pezzetta         ┆ -61.666667 ┆ -4.816667  │
    └────────────────┴────────────────┴───────────────────┴──────────────────┴────────────┴────────────┘



Every league also has `_game_shifts`, `_player_toi` and `_game_corsi`, but these leagues publish few or no shifts, so the tables
come back empty or nearly so. For ice time and shot attempts by player, use the PWHL, which does publish them: see the
[PWHL tour](10_pwhl_intro.md).

## Any league, same code

The functions are also on the top-level package, so a loop can go through the leagues by name. How home teams did last season:


```python
rows = []
for league in ["echl", "sphl", "ushl", "bchl", "mjhl"]:
    played = getattr(sdv, f"{league}_schedule")(season=SEASON).filter(pl.col("game_status").str.starts_with("Final"))
    home, away = played["home_score"].cast(pl.Int64), played["away_score"].cast(pl.Int64)
    rows.append(
        {
            "league": league.upper(),
            "games": len(played),
            "goals_a_game": round((home + away).mean(), 2),
            "home_wins": f"{(home > away).mean():.0%}",
        }
    )
pl.DataFrame(rows)
```




    shape: (5, 4)
    ┌────────┬───────┬──────────────┬───────────┐
    │ league ┆ games ┆ goals_a_game ┆ home_wins │
    │ ---    ┆ ---   ┆ ---          ┆ ---       │
    │ str    ┆ i64   ┆ f64          ┆ str       │
    ╞════════╪═══════╪══════════════╪═══════════╡
    │ ECHL   ┆ 1080  ┆ 6.06         ┆ 51%       │
    │ SPHL   ┆ 290   ┆ 5.39         ┆ 52%       │
    │ USHL   ┆ 496   ┆ 6.63         ┆ 50%       │
    │ BCHL   ┆ 540   ┆ 7.29         ┆ 52%       │
    │ MJHL   ┆ 377   ┆ 6.93         ┆ 56%       │
    └────────┴───────┴──────────────┴───────────┘



Two leagues give less detail than the rest. The USHL and the MJHL publish goals, penalties and goalie changes but no shots or
coordinates, and the MJHL's game summary is closed, so `mjhl_game_summary` returns empty tables.

## Recipe: buy or sell at the trade deadline?

**The brief:** you run a major junior team. It is January 10, the trade deadline, and you are fourth in the league. Buying means
giving up teenagers and draft picks for a 19-year-old who leaves in May. It only pays if you can win the title. How often does a
team in your position do that?

### 1. Get the data

[`ohl_season_id`](../ohl/reference/additional.md#ohl_season_id) lists every season with its type, because the regular season and
the playoffs have separate ids. Take eight seasons of all three major junior leagues, leaving out the two the pandemic cut.


```python
LEAGUES = {"OHL": ohl, "WHL": whl, "QMJHL": qmjhl}
YEARS = [2017, 2018, 2019, 2022, 2023, 2024, 2025, 2026]


def season_list(league, module):
    seasons = getattr(module, f"{league.lower()}_season_id")()
    return seasons.filter(
        pl.col("season_yr").is_in(YEARS)
        & (
            ((pl.col("game_type_label") == "regular") & pl.col("season_name").str.contains("Regular"))
            | (pl.col("game_type_label") == "playoffs")
        )
    ).select("season_id", pl.col("season_yr").cast(pl.Int64), "season_name", "game_type_label")


season_ids = pl.concat(
    [season_list(name, module).with_columns(league=pl.lit(name)) for name, module in LEAGUES.items()]
)
season_ids.group_by("league", "game_type_label").agg(seasons=pl.len()).sort("league", "game_type_label")
```




    shape: (6, 3)
    ┌────────┬─────────────────┬─────────┐
    │ league ┆ game_type_label ┆ seasons │
    │ ---    ┆ ---             ┆ ---     │
    │ str    ┆ str             ┆ u32     │
    ╞════════╪═════════════════╪═════════╡
    │ OHL    ┆ playoffs        ┆ 8       │
    │ OHL    ┆ regular         ┆ 8       │
    │ QMJHL  ┆ playoffs        ┆ 8       │
    │ QMJHL  ┆ regular         ┆ 8       │
    │ WHL    ┆ playoffs        ┆ 8       │
    │ WHL    ┆ regular         ┆ 8       │
    └────────┴─────────────────┴─────────┘




```python
def results(label):
    parts = []
    for league, season_id, year in (
        season_ids.filter(pl.col("game_type_label") == label).select("league", "season_id", "season_yr").iter_rows()
    ):
        games = getattr(LEAGUES[league], f"{league.lower()}_schedule")(season_id=season_id)
        parts.append(
            games.filter(pl.col("game_status").str.starts_with("Final")).select(
                "game_id",
                "home_team",
                "away_team",
                pl.col("home_score", "away_score").cast(pl.Int64),
                "game_status",
                league=pl.lit(league),
                year=pl.lit(year),
                date=pl.col("game_date").str.slice(0, 10).str.to_date(),
            )
        )
    return pl.concat(parts)


regular = results("regular")
regular.group_by("league").agg(games=pl.len()).sort("league")
```




    shape: (3, 2)
    ┌────────┬───────┐
    │ league ┆ games │
    │ ---    ┆ ---   │
    │ str    ┆ u32   │
    ╞════════╪═══════╡
    │ OHL    ┆ 5445  │
    │ QMJHL  ┆ 4828  │
    │ WHL    ┆ 6106  │
    └────────┴───────┘




```python
playoffs = results("playoffs")
playoffs.group_by("league").agg(games=pl.len()).sort("league")
```




    shape: (3, 2)
    ┌────────┬───────┐
    │ league ┆ games │
    │ ---    ┆ ---   │
    │ str    ┆ u32   │
    ╞════════╪═══════╡
    │ OHL    ┆ 626   │
    │ QMJHL  ┆ 596   │
    │ WHL    ┆ 633   │
    └────────┴───────┘



### 2. Who went all the way?

A team's playoff run is the number of series it won. Count wins against each opponent: whoever has more won the series.


```python
def by_team(games):
    home = games.select(
        "league", "year", "date", team="home_team", opponent="away_team", goals="home_score", against="away_score"
    )
    away = games.select(
        "league", "year", "date", team="away_team", opponent="home_team", goals="away_score", against="home_score"
    )
    return pl.concat([home, away]).with_columns(won=pl.col("goals") > pl.col("against"))


series = (
    by_team(playoffs)
    .group_by("league", "year", "team", "opponent")
    .agg(wins=pl.col("won").sum(), losses=(~pl.col("won")).sum())
)
runs = series.group_by("league", "year", "team").agg(series_won=(pl.col("wins") > pl.col("losses")).sum())
champions = runs.filter(pl.col("series_won") == pl.col("series_won").max().over("league", "year"))
champions.sort("year", "league").pivot("league", index="year", values="team")
```




    shape: (8, 4)
    ┌──────┬────────────────────┬───────────────────────────┬───────────────────────┐
    │ year ┆ OHL                ┆ QMJHL                     ┆ WHL                   │
    │ ---  ┆ ---                ┆ ---                       ┆ ---                   │
    │ i32  ┆ str                ┆ str                       ┆ str                   │
    ╞══════╪════════════════════╪═══════════════════════════╪═══════════════════════╡
    │ 2017 ┆ Erie Otters        ┆ Saint John, Sea Dogs      ┆ Seattle Thunderbirds  │
    │ 2018 ┆ Hamilton Bulldogs  ┆ Acadie-Bathurst, Titan    ┆ Swift Current Broncos │
    │ 2019 ┆ Guelph Storm       ┆ Rouyn-Noranda, Huskies    ┆ Prince Albert Raiders │
    │ 2022 ┆ Hamilton Bulldogs  ┆ Shawinigan, Cataractes    ┆ Edmonton Oil Kings    │
    │ 2023 ┆ Peterborough Petes ┆ Québec, Remparts          ┆ Seattle Thunderbirds  │
    │ 2024 ┆ London Knights     ┆ Drummondville, Voltigeurs ┆ Moose Jaw Warriors    │
    │ 2025 ┆ London Knights     ┆ Moncton, Wildcats         ┆ Medicine Hat Tigers   │
    │ 2026 ┆ Kitchener Rangers  ┆ Chicoutimi, Saguenéens    ┆ Everett Silvertips    │
    └──────┴────────────────────┴───────────────────────────┴───────────────────────┘



### 3. The table on deadline day

Rebuild every league's standings as they stood on January 10, and rank the teams two ways: by share of games won, and by goal
difference per game. Goal difference also splits teams with the same share of wins.


```python
deadline = (
    by_team(regular.filter(pl.col("date") <= pl.date(pl.col("year"), 1, 10)))
    .group_by("league", "year", "team")
    .agg(games=pl.len(), win_share=pl.col("won").mean(), goal_difference=(pl.col("goals") - pl.col("against")).mean())
    .sort("goal_difference", "win_share", "team", descending=[True, True, False])
    .with_columns(
        rank_wins=pl.col("win_share").rank("ordinal", descending=True).over("league", "year"),
        rank_goals=pl.col("goal_difference").rank("ordinal", descending=True).over("league", "year"),
    )
    .join(runs, on=["league", "year", "team"], how="left")
    .with_columns(
        pl.col("series_won").fill_null(0),
        title=pl.col("series_won") == pl.col("series_won").max().over("league", "year"),
    )
)
deadline.filter(pl.col("title")).select("year", "league", "team", "rank_wins", "rank_goals").sort("year", "league")
```




    shape: (24, 5)
    ┌──────┬────────┬────────────────────────┬───────────┬────────────┐
    │ year ┆ league ┆ team                   ┆ rank_wins ┆ rank_goals │
    │ ---  ┆ ---    ┆ ---                    ┆ ---       ┆ ---        │
    │ i32  ┆ str    ┆ str                    ┆ u32       ┆ u32        │
    ╞══════╪════════╪════════════════════════╪═══════════╪════════════╡
    │ 2017 ┆ OHL    ┆ Erie Otters            ┆ 2         ┆ 1          │
    │ 2017 ┆ QMJHL  ┆ Saint John, Sea Dogs   ┆ 2         ┆ 2          │
    │ 2017 ┆ WHL    ┆ Seattle Thunderbirds   ┆ 10        ┆ 11         │
    │ 2018 ┆ OHL    ┆ Hamilton Bulldogs      ┆ 4         ┆ 5          │
    │ 2018 ┆ QMJHL  ┆ Acadie-Bathurst, Titan ┆ 9         ┆ 4          │
    │ …    ┆ …      ┆ …                      ┆ …         ┆ …          │
    │ 2025 ┆ QMJHL  ┆ Moncton, Wildcats      ┆ 1         ┆ 1          │
    │ 2025 ┆ WHL    ┆ Medicine Hat Tigers    ┆ 5         ┆ 3          │
    │ 2026 ┆ OHL    ┆ Kitchener Rangers      ┆ 5         ┆ 6          │
    │ 2026 ┆ QMJHL  ┆ Chicoutimi, Saguenéens ┆ 2         ┆ 1          │
    │ 2026 ┆ WHL    ┆ Everett Silvertips     ┆ 1         ┆ 3          │
    └──────┴────────┴────────────────────────┴───────────┴────────────┘



### 4. How far back is too far?

First, the chance of a title by place in the table. Places 7 and below are lumped together:


```python
deadline.with_columns(place=pl.col("rank_wins").clip(1, 7)).group_by("place").agg(
    teams=pl.len(), titles=pl.col("title").sum(), chance=pl.col("title").mean().round(2)
).sort("place")
```




    shape: (7, 4)
    ┌───────┬───────┬────────┬────────┐
    │ place ┆ teams ┆ titles ┆ chance │
    │ ---   ┆ ---   ┆ ---    ┆ ---    │
    │ u32   ┆ u32   ┆ u32    ┆ f64    │
    ╞═══════╪═══════╪════════╪════════╡
    │ 1     ┆ 24    ┆ 7      ┆ 0.3    │
    │ 2     ┆ 24    ┆ 5      ┆ 0.21   │
    │ 3     ┆ 24    ┆ 1      ┆ 0.04   │
    │ 4     ┆ 24    ┆ 3      ┆ 0.12   │
    │ 5     ┆ 24    ┆ 2      ┆ 0.08   │
    │ 6     ┆ 24    ┆ 1      ┆ 0.04   │
    │ 7     ┆ 341   ┆ 5      ┆ 0.02   │
    └───────┴───────┴────────┴────────┘



Places hide how close the race is. The gap to the best team, in goal difference per game, says more:


```python
BANDS = ["within half a goal", "half a goal to 1.5", "more than 1.5"]
race = deadline.with_columns(
    behind=pl.col("goal_difference").max().over("league", "year") - pl.col("goal_difference")
).with_columns(
    gap=pl.when(pl.col("behind") < 0.5)
    .then(pl.lit(BANDS[0]))
    .when(pl.col("behind") < 1.5)
    .then(pl.lit(BANDS[1]))
    .otherwise(pl.lit(BANDS[2])),
    period=pl.when(pl.col("year") <= 2022).then(pl.lit("2017 to 2022")).otherwise(pl.lit("2023 to 2026")),
)


def title_chance(*by):
    return (
        race.group_by(*by)
        .agg(teams=pl.len(), titles=pl.col("title").sum(), chance=pl.col("title").mean().round(3))
        .sort(*by[:-1], pl.col("gap").replace_strict(BANDS, range(3)))
    )


chances = title_chance("gap")
chances
```




    shape: (3, 4)
    ┌────────────────────┬───────┬────────┬────────┐
    │ gap                ┆ teams ┆ titles ┆ chance │
    │ ---                ┆ ---   ┆ ---    ┆ ---    │
    │ str                ┆ u32   ┆ u32    ┆ f64    │
    ╞════════════════════╪═══════╪════════╪════════╡
    │ within half a goal ┆ 60    ┆ 13     ┆ 0.22   │
    │ half a goal to 1.5 ┆ 105   ┆ 9      ┆ 0.087  │
    │ more than 1.5      ┆ 320   ┆ 2      ┆ 0.009  │
    └────────────────────┴───────┴────────┴────────┘



Does it hold up? Split the seasons in half and look at each on its own:


```python
title_chance("period", "gap")
```




    shape: (6, 5)
    ┌──────────────┬────────────────────┬───────┬────────┬────────┐
    │ period       ┆ gap                ┆ teams ┆ titles ┆ chance │
    │ ---          ┆ ---                ┆ ---   ┆ ---    ┆ ---    │
    │ str          ┆ str                ┆ u32   ┆ u32    ┆ f64    │
    ╞══════════════╪════════════════════╪═══════╪════════╪════════╡
    │ 2017 to 2022 ┆ within half a goal ┆ 30    ┆ 5      ┆ 0.172  │
    │ 2017 to 2022 ┆ half a goal to 1.5 ┆ 54    ┆ 5      ┆ 0.094  │
    │ 2017 to 2022 ┆ more than 1.5      ┆ 160   ┆ 2      ┆ 0.018  │
    │ 2023 to 2026 ┆ within half a goal ┆ 30    ┆ 8      ┆ 0.267  │
    │ 2023 to 2026 ┆ half a goal to 1.5 ┆ 51    ┆ 4      ┆ 0.078  │
    │ 2023 to 2026 ┆ more than 1.5      ┆ 160   ┆ 0      ┆ 0.0    │
    └──────────────┴────────────────────┴───────┴────────┴────────┘



### 5. The chart for the owner


```python
fig, ax = plt.subplots(figsize=(8, 4))
bars = ax.bar(chances["gap"], 100 * chances["chance"], color=["#1b7f4b", "#e0a526", "#b5b5b5"], width=0.6)
labels = [f"{t} of {n} teams" for t, n in chances.select("titles", "teams").iter_rows()]
ax.bar_label(bars, labels, padding=4)
ax.set_ylim(0, 27)
ax.set_ylabel("won the league title (%)")
ax.set_xlabel("goal difference per game behind the best team on January 10")
ax.set_title("Buy when you are close to the best team; otherwise sell", loc="left", weight="bold")
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](11_junior_hockey_intro_files/11_junior_hockey_intro_42_0.png)



Now put your own league through it. This is the OHL at the 2026 deadline:


```python
race.filter((pl.col("league") == "OHL") & (pl.col("year") == 2026)).sort("behind").select(
    "team", "rank_wins", pl.col("goal_difference", "behind").round(2), "gap", "series_won"
).head(8)
```




    shape: (8, 6)
    ┌────────────────────┬───────────┬─────────────────┬────────┬────────────────────┬────────────┐
    │ team               ┆ rank_wins ┆ goal_difference ┆ behind ┆ gap                ┆ series_won │
    │ ---                ┆ ---       ┆ ---             ┆ ---    ┆ ---                ┆ ---        │
    │ str                ┆ u32       ┆ f64             ┆ f64    ┆ str                ┆ u32        │
    ╞════════════════════╪═══════════╪═════════════════╪════════╪════════════════════╪════════════╡
    │ Brantford Bulldogs ┆ 2         ┆ 1.74            ┆ 0.0    ┆ within half a goal ┆ 2          │
    │ Windsor Spitfires  ┆ 4         ┆ 1.6             ┆ 0.14   ┆ within half a goal ┆ 2          │
    │ Ottawa 67's        ┆ 1         ┆ 1.32            ┆ 0.42   ┆ within half a goal ┆ 1          │
    │ Flint Firebirds    ┆ 3         ┆ 1.07            ┆ 0.67   ┆ half a goal to 1.5 ┆ 1          │
    │ Soo Greyhounds     ┆ 6         ┆ 0.8             ┆ 0.94   ┆ half a goal to 1.5 ┆ 1          │
    │ Kitchener Rangers  ┆ 5         ┆ 0.78            ┆ 0.97   ┆ half a goal to 1.5 ┆ 4          │
    │ Barrie Colts       ┆ 7         ┆ 0.48            ┆ 1.27   ┆ half a goal to 1.5 ┆ 3          │
    │ London Knights     ┆ 9         ┆ 0.29            ┆ 1.45   ┆ half a goal to 1.5 ┆ 0          │
    └────────────────────┴───────────┴─────────────────┴────────┴────────────────────┴────────────┘



**The answer:** fourth place by itself is no reason to buy. Check the gap. Teams within half a goal a game of the best team won
the title 22% of the time, 13 of the 24 champions. Between half a goal and 1.5 back it was 9%, and further back it was 2 teams out
of 320. So buy if you are within half a goal, stand pat or make a small move in the middle, and sell beyond 1.5. Even the best
bet loses about three times in four, so never price a deal as if the title were likely. These are 24 titles, so read the
percentages as rough, and they describe teams as they stood before their trades.

To use it this winter, set `SEASON` to the current season, take the schedule up to today, and read off the `gap` column.

## Where to next

- The women's pro league, with shifts and shot quality: the [PWHL tour](10_pwhl_intro.md)
- The league these players are aiming for: the [NHL tour](07_nhl_intro.md)
- Every league has its own reference page, for example [OHL](../ohl/reference/additional.md),
  [AHL](../ahl/reference/additional.md) and [USHL](../ushl/reference/additional.md)
- Each league uses a public key from its own website. If one changes before we catch up, set `SDV_OHL_API_KEY` (or
  `SDV_<LEAGUE>_API_KEY`) to the new one
