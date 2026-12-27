---
title: NHL tutorial
description: "Box scores, shifts and play-by-play with expected goals from the SportsDataverse releases, the NHL's own live feeds, and puck and player tracking from NHL EDGE. No key needed."
sidebar_label: NHL
sidebar_position: 9
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/07_nhl_intro.ipynb
---

# 🏒 NHL

> This page is the executed notebook [`07_nhl_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/07_nhl_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/07_nhl_intro.ipynb) to run it yourself.

Box scores, shifts and play-by-play with expected goals from the SportsDataverse releases, the NHL's own live feeds, and puck
and player tracking from NHL EDGE. No key needed.

If you know the R package [fastRhockey](https://fastRhockey.sportsdataverse.org), the names will look familiar. The page ends
with a [recipe](#recipe-is-the-hot-goalie-for-real): a goalie has been unbeatable for 20 games, so should you trade for him?

## Setup

```sh
pip install "sportsdataverse[sdvplot,sportypy]" matplotlib
```

The extras are only for the shot map.

| You want | Use |
|---|---|
| A season of games, box scores or plays | [`load_nhl_schedule`](../nhl/reference/loaders/other.md#load_nhl_schedule), [`load_nhl_team_box`](../nhl/reference/additional/sportsdataverse-data-releases.md#load_nhl_team_box), [`load_nhl_player_box`](../nhl/reference/additional/sportsdataverse-data-releases.md#load_nhl_player_box), [`load_nhl_pbp`](../nhl/reference/loaders/pbp.md#load_nhl_pbp) |
| Scores and standings right now | [`nhl_web_schedule`](../nhl/reference/nhl_api_web/web.md#nhl_web_schedule), [`nhl_standings`](../nhl/reference/nhl_api_web/other.md#nhl_standings) |
| One game, live | [`nhl_boxscore`](../nhl/reference/nhl_api_web/other.md#nhl_boxscore), [`nhl_web_pbp`](../nhl/reference/nhl_api_web/web.md#nhl_web_pbp) |
| One team or player | [`nhl_roster`](../nhl/reference/nhl_api_web/other.md#nhl_roster), [`nhl_club_stats`](../nhl/reference/nhl_api_web/club.md#nhl_club_stats), [`nhl_player_game_log`](../nhl/reference/nhl_api_web/player.md#nhl_player_game_log) |
| Skating and shot speed | [`nhl_edge_skater_speed_top_10`](../nhl/reference/nhl_edge/skater.md#nhl_edge_skater_speed_top_10) and the other [EDGE functions](../nhl/reference/nhl_edge.md) |
| League leaders and history | [`nhl_stats_rest_leaders_skaters`](../nhl/reference/nhl_stats_rest.md#nhl_stats_rest_leaders_skaters), [`nhl_records_franchise_team_totals`](../nhl/reference/nhl_records/franchise.md#nhl_records_franchise_team_totals) |

Seasons come in two forms. The release files take the year a season ends, so 2026 is 2025-26. The NHL's own feeds want both
years: 20252026.


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import nhl

SEASON = 2026
NHL_SEASON = 20252026
```

## Teams and players over a season

[`load_nhl_team_box`](../nhl/reference/additional/sportsdataverse-data-releases.md#load_nhl_team_box) has one row per team per game. Game ids carry the kind of
game in the fifth and sixth digits: 02 is the regular season, 03 the playoffs.


```python
team_box = nhl.load_nhl_team_box([SEASON]).filter(pl.col("game_id") // 10000 % 100 == 2)
team_box.group_by("team_abbrev").agg(
    games=pl.len(),
    goals=pl.col("goals").mean().round(2),
    goals_against=pl.col("goals_against").mean().round(2),
    shots=pl.col("shots_on_goal").mean().round(1),
    hits=pl.col("hits").mean().round(1),
).sort("goals", descending=True).head()
```




    shape: (5, 6)
    ┌─────────────┬───────┬───────┬───────────────┬───────┬──────┐
    │ team_abbrev ┆ games ┆ goals ┆ goals_against ┆ shots ┆ hits │
    │ ---         ┆ ---   ┆ ---   ┆ ---           ┆ ---   ┆ ---  │
    │ str         ┆ u32   ┆ f64   ┆ f64           ┆ f64   ┆ f64  │
    ╞═════════════╪═══════╪═══════╪═══════════════╪═══════╪══════╡
    │ COL         ┆ 82    ┆ 3.68  ┆ 2.24          ┆ 33.7  ┆ 16.6 │
    │ CAR         ┆ 82    ┆ 3.61  ┆ 2.72          ┆ 32.2  ┆ 19.9 │
    │ PIT         ┆ 82    ┆ 3.57  ┆ 2.96          ┆ 28.6  ┆ 17.6 │
    │ TBL         ┆ 82    ┆ 3.54  ┆ 2.61          ┆ 28.1  ┆ 20.0 │
    │ BUF         ┆ 82    ┆ 3.51  ┆ 2.7           ┆ 28.1  ┆ 19.2 │
    └─────────────┴───────┴───────┴───────────────┴───────┴──────┘




```python
player_box = nhl.load_nhl_player_box([SEASON]).filter(pl.col("game_id") // 10000 % 100 == 2)
player_box.group_by("player_id", "player_name", "position").agg(
    games=pl.len(),
    goals=pl.col("goals").sum(),
    assists=pl.col("assists").sum(),
    points=pl.col("points").sum(),
).drop("player_id").sort("points", descending=True).head()
```




    shape: (5, 6)
    ┌──────────────┬──────────┬───────┬───────┬─────────┬────────┐
    │ player_name  ┆ position ┆ games ┆ goals ┆ assists ┆ points │
    │ ---          ┆ ---      ┆ ---   ┆ ---   ┆ ---     ┆ ---    │
    │ str          ┆ str      ┆ u32   ┆ i64   ┆ i64     ┆ i64    │
    ╞══════════════╪══════════╪═══════╪═══════╪═════════╪════════╡
    │ C. McDavid   ┆ C        ┆ 82    ┆ 48    ┆ 90      ┆ 138    │
    │ N. Kucherov  ┆ R        ┆ 77    ┆ 44    ┆ 86      ┆ 130    │
    │ N. MacKinnon ┆ C        ┆ 80    ┆ 53    ┆ 74      ┆ 127    │
    │ M. Celebrini ┆ C        ┆ 82    ┆ 45    ┆ 70      ┆ 115    │
    │ M. Scheifele ┆ C        ┆ 82    ┆ 36    ┆ 67      ┆ 103    │
    └──────────────┴──────────┴───────┴───────┴─────────┴────────┘



## Every play of a season

Over a million rows, one per event, with `xg` on every unblocked shot: the chance that an average shooter scores from there.
The players who scored most above it, leaving out empty nets:


```python
pbp = nhl.load_nhl_pbp([SEASON])
print(pbp.shape)
shots = pbp.filter(
    pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "GOAL"])
    & (pl.col("season_type") == "R")
    & (pl.col("period_type") != "SHOOTOUT")
    & (pl.col("empty_net") == False)
)
shots.group_by("event_player_1_name").agg(
    shots=pl.len(),
    goals=(pl.col("event_type") == "GOAL").sum(),
    expected=pl.col("xg").sum().round(1),
).with_columns(above=(pl.col("goals") - pl.col("expected")).round(1)).sort("above", descending=True).head()
```

    (1100073, 94)





    shape: (5, 5)
    ┌─────────────────────┬───────┬───────┬──────────┬───────┐
    │ event_player_1_name ┆ shots ┆ goals ┆ expected ┆ above │
    │ ---                 ┆ ---   ┆ ---   ┆ ---      ┆ ---   │
    │ str                 ┆ u32   ┆ u32   ┆ f64      ┆ f64   │
    ╞═════════════════════╪═══════╪═══════╪══════════╪═══════╡
    │ Morgan Geekie       ┆ 271   ┆ 38    ┆ 23.1     ┆ 14.9  │
    │ Anthony Mantha      ┆ 209   ┆ 32    ┆ 17.3     ┆ 14.7  │
    │ Cole Caufield       ┆ 386   ┆ 51    ┆ 36.9     ┆ 14.1  │
    │ Filip Forsberg      ┆ 385   ┆ 37    ┆ 24.6     ┆ 12.4  │
    │ Nikita Kucherov     ┆ 364   ┆ 37    ┆ 25.3     ┆ 11.7  │
    └─────────────────────┴───────┴───────┴──────────┴───────┘



### A shot map

`x_fixed` and `y_fixed` are feet from center ice, turned so that the home team always attacks to the right. That is the frame
[sdvplot](https://sdvplot.sportsdataverse.org/) draws its rink in. Here is the night Carolina won the 2026 Stanley Cup in
Las Vegas:


```python
import sdvplot

final = pbp.filter(
    (pl.col("game_id") == 2025030416) & pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "GOAL"])
).drop_nulls(["x_fixed", "y_fixed"])

ax = sdvplot.surface("nhl")
for team, color in zip(["VGK", "CAR"], sdvplot.team_colors("nhl", ["VGK", "CAR"])):
    own = final.filter(pl.col("event_team_abbr") == team)
    goals = own.filter(pl.col("event_type") == "GOAL")
    ax.scatter(own["x_fixed"], own["y_fixed"], s=18, color=color, alpha=0.6, zorder=10, label=f"{team} shots")
    ax.scatter(goals["x_fixed"], goals["y_fixed"], s=160, marker="*", color=color, edgecolor="black", zorder=11)
ax.set_title("Carolina 3, Vegas 0: shots and goals (stars), June 15, 2026")
ax.legend(loc="upper center", ncol=2, bbox_to_anchor=(0.5, 0))
plt.show()
```



![png](07_nhl_intro_files/07_nhl_intro_9_0.png)



## Live from the NHL

These functions ask the league when you call them. [`nhl_web_schedule`](../nhl/reference/nhl_api_web/web.md#nhl_web_schedule)
takes any day; leave the date out for today.


```python
nhl.nhl_web_schedule(date="2026-06-14").select(
    "id", "game_state", "away_team_abbrev", "away_team_score", "home_team_abbrev", "home_team_score"
).head()
```




    shape: (1, 6)
    ┌────────────┬────────────┬──────────────────┬─────────────────┬─────────────────┬─────────────────┐
    │ id         ┆ game_state ┆ away_team_abbrev ┆ away_team_score ┆ home_team_abbre ┆ home_team_score │
    │ ---        ┆ ---        ┆ ---              ┆ ---             ┆ v               ┆ ---             │
    │ i64        ┆ str        ┆ str              ┆ i64             ┆ ---             ┆ i64             │
    │            ┆            ┆                  ┆                 ┆ str             ┆                 │
    ╞════════════╪════════════╪══════════════════╪═════════════════╪═════════════════╪═════════════════╡
    │ 2025030416 ┆ OFF        ┆ CAR              ┆ 3               ┆ VGK             ┆ 0               │
    └────────────┴────────────┴──────────────────┴─────────────────┴─────────────────┴─────────────────┘



[`nhl_standings`](../nhl/reference/nhl_api_web/other.md#nhl_standings) gives the table as it stood on a date, with the last ten
games:


```python
nhl.nhl_standings(date="2026-04-10").select(
    "team_name_default", "division_name", "games_played", "wins", "losses", "ot_losses", "points", "l10_wins"
).sort("points", descending=True).head()
```




    shape: (5, 8)
    ┌───────────────────┬───────────────┬──────────────┬──────┬────────┬───────────┬────────┬──────────┐
    │ team_name_default ┆ division_name ┆ games_played ┆ wins ┆ losses ┆ ot_losses ┆ points ┆ l10_wins │
    │ ---               ┆ ---           ┆ ---          ┆ ---  ┆ ---    ┆ ---       ┆ ---    ┆ ---      │
    │ str               ┆ str           ┆ i64          ┆ i64  ┆ i64    ┆ i64       ┆ i64    ┆ i64      │
    ╞═══════════════════╪═══════════════╪══════════════╪══════╪════════╪═══════════╪════════╪══════════╡
    │ Colorado          ┆ Central       ┆ 78           ┆ 52   ┆ 16     ┆ 10        ┆ 114    ┆ 7        │
    │ Avalanche         ┆               ┆              ┆      ┆        ┆           ┆        ┆          │
    │ Carolina          ┆ Metropolitan  ┆ 79           ┆ 51   ┆ 22     ┆ 6         ┆ 108    ┆ 7        │
    │ Hurricanes        ┆               ┆              ┆      ┆        ┆           ┆        ┆          │
    │ Dallas Stars      ┆ Central       ┆ 79           ┆ 47   ┆ 20     ┆ 12        ┆ 106    ┆ 4        │
    │ Buffalo Sabres    ┆ Atlantic      ┆ 80           ┆ 49   ┆ 23     ┆ 8         ┆ 106    ┆ 5        │
    │ Montréal          ┆ Atlantic      ┆ 79           ┆ 47   ┆ 22     ┆ 10        ┆ 104    ┆ 9        │
    │ Canadiens         ┆               ┆              ┆      ┆        ┆           ┆        ┆          │
    └───────────────────┴───────────────┴──────────────┴──────┴────────┴───────────┴────────┴──────────┘



One game takes the id from the schedule:


```python
nhl.nhl_boxscore(game_id=2025030416).filter(pl.col("position") != "G").select(
    "name_default", "home_away", "position", "goals", "assists", "points", "sog", "toi"
).sort("points", descending=True).head()
```




    shape: (5, 8)
    ┌──────────────┬───────────┬──────────┬───────┬─────────┬────────┬─────┬───────┐
    │ name_default ┆ home_away ┆ position ┆ goals ┆ assists ┆ points ┆ sog ┆ toi   │
    │ ---          ┆ ---       ┆ ---      ┆ ---   ┆ ---     ┆ ---    ┆ --- ┆ ---   │
    │ str          ┆ str       ┆ str      ┆ f64   ┆ f64     ┆ f64    ┆ f64 ┆ str   │
    ╞══════════════╪═══════════╪══════════╪═══════╪═════════╪════════╪═════╪═══════╡
    │ J. Blake     ┆ away      ┆ R        ┆ 1.0   ┆ 1.0     ┆ 2.0    ┆ 3.0 ┆ 14:32 │
    │ L. Stankoven ┆ away      ┆ C        ┆ 0.0   ┆ 1.0     ┆ 1.0    ┆ 1.0 ┆ 16:15 │
    │ N. Ehlers    ┆ away      ┆ L        ┆ 1.0   ┆ 0.0     ┆ 1.0    ┆ 3.0 ┆ 15:28 │
    │ T. Hall      ┆ away      ┆ L        ┆ 1.0   ┆ 0.0     ┆ 1.0    ┆ 2.0 ┆ 14:38 │
    │ J. Slavin    ┆ away      ┆ D        ┆ 0.0   ┆ 1.0     ┆ 1.0    ┆ 0.0 ┆ 22:31 │
    └──────────────┴───────────┴──────────┴───────┴─────────┴────────┴─────┴───────┘




```python
nhl.nhl_web_pbp(game_id=2025030416).filter(pl.col("type_desc_key") == "goal").select(
    "period_descriptor_number",
    "time_in_period",
    "details_scoring_player_id",
    "details_away_score",
    "details_home_score",
)
```




    shape: (3, 5)
    ┌────────────────────┬────────────────┬────────────────────┬───────────────────┬───────────────────┐
    │ period_descriptor_ ┆ time_in_period ┆ details_scoring_pl ┆ details_away_scor ┆ details_home_scor │
    │ number             ┆ ---            ┆ ayer_id            ┆ e                 ┆ e                 │
    │ ---                ┆ str            ┆ ---                ┆ ---               ┆ ---               │
    │ i64                ┆                ┆ i64                ┆ f64               ┆ f64               │
    ╞════════════════════╪════════════════╪════════════════════╪═══════════════════╪═══════════════════╡
    │ 1                  ┆ 03:47          ┆ 8475791            ┆ 1.0               ┆ 0.0               │
    │ 2                  ┆ 13:31          ┆ 8482809            ┆ 2.0               ┆ 0.0               │
    │ 3                  ┆ 18:52          ┆ 8477940            ┆ 3.0               ┆ 0.0               │
    └────────────────────┴────────────────┴────────────────────┴───────────────────┴───────────────────┘



Team functions take the three-letter code. [`nhl_club_stats`](../nhl/reference/nhl_api_web/club.md#nhl_club_stats) returns two
tables, `skaters` and `goalies`:


```python
nhl.nhl_roster(team="CAR", season=NHL_SEASON).select(
    "id", "first_name_default", "last_name_default", "sweater_number", "position_code"
).head()
```




    shape: (5, 5)
    ┌─────────┬────────────────────┬───────────────────┬────────────────┬───────────────┐
    │ id      ┆ first_name_default ┆ last_name_default ┆ sweater_number ┆ position_code │
    │ ---     ┆ ---                ┆ ---               ┆ ---            ┆ ---           │
    │ i64     ┆ str                ┆ str               ┆ i64            ┆ str           │
    ╞═════════╪════════════════════╪═══════════════════╪════════════════╪═══════════════╡
    │ 8478427 ┆ Sebastian          ┆ Aho               ┆ 20             ┆ C             │
    │ 8482809 ┆ Jackson            ┆ Blake             ┆ 53             ┆ R             │
    │ 8477478 ┆ William            ┆ Carrier           ┆ 28             ┆ L             │
    │ 8475235 ┆ Nicolas            ┆ Deslauriers       ┆ 44             ┆ L             │
    │ 8477940 ┆ Nikolaj            ┆ Ehlers            ┆ 27             ┆ L             │
    └─────────┴────────────────────┴───────────────────┴────────────────┴───────────────┘




```python
nhl.nhl_club_stats(team="CAR", season=NHL_SEASON)["skaters"].select(
    "first_name_default", "last_name_default", "games_played", "goals", "assists", "points"
).sort("points", descending=True).head()
```




    shape: (5, 6)
    ┌────────────────────┬───────────────────┬──────────────┬───────┬─────────┬────────┐
    │ first_name_default ┆ last_name_default ┆ games_played ┆ goals ┆ assists ┆ points │
    │ ---                ┆ ---               ┆ ---          ┆ ---   ┆ ---     ┆ ---    │
    │ str                ┆ str               ┆ i64          ┆ i64   ┆ i64     ┆ i64    │
    ╞════════════════════╪═══════════════════╪══════════════╪═══════╪═════════╪════════╡
    │ Sebastian          ┆ Aho               ┆ 79           ┆ 27    ┆ 53      ┆ 80     │
    │ Nikolaj            ┆ Ehlers            ┆ 82           ┆ 26    ┆ 45      ┆ 71     │
    │ Andrei             ┆ Svechnikov        ┆ 79           ┆ 31    ┆ 39      ┆ 70     │
    │ Seth               ┆ Jarvis            ┆ 71           ┆ 32    ┆ 34      ┆ 66     │
    │ Jackson            ┆ Blake             ┆ 81           ┆ 22    ┆ 31      ┆ 53     │
    └────────────────────┴───────────────────┴──────────────┴───────┴─────────┴────────┘



Player functions take the id from the roster. Connor McDavid is 8478402:


```python
nhl.nhl_player_game_log(player_id=8478402, season=NHL_SEASON).select(
    "game_date", "opponent_abbrev", "goals", "assists", "points", "shots", "toi"
).head()
```




    shape: (5, 7)
    ┌────────────┬─────────────────┬───────┬─────────┬────────┬───────┬───────┐
    │ game_date  ┆ opponent_abbrev ┆ goals ┆ assists ┆ points ┆ shots ┆ toi   │
    │ ---        ┆ ---             ┆ ---   ┆ ---     ┆ ---    ┆ ---   ┆ ---   │
    │ str        ┆ str             ┆ i64   ┆ i64     ┆ i64    ┆ i64   ┆ str   │
    ╞════════════╪═════════════════╪═══════╪═════════╪════════╪═══════╪═══════╡
    │ 2026-04-16 ┆ VAN             ┆ 0     ┆ 4       ┆ 4      ┆ 3     ┆ 18:16 │
    │ 2026-04-13 ┆ COL             ┆ 1     ┆ 0       ┆ 1      ┆ 5     ┆ 27:55 │
    │ 2026-04-11 ┆ LAK             ┆ 0     ┆ 0       ┆ 0      ┆ 1     ┆ 26:50 │
    │ 2026-04-08 ┆ SJS             ┆ 3     ┆ 2       ┆ 5      ┆ 8     ┆ 21:10 │
    │ 2026-04-07 ┆ UTA             ┆ 1     ┆ 1       ┆ 2      ┆ 4     ┆ 22:05 │
    └────────────┴─────────────────┴───────┴─────────┴────────┴───────┴───────┘



[`nhl_club_schedule_season`](../nhl/reference/nhl_api_web/club.md#nhl_club_schedule_season) has a team's whole schedule,
[`nhl_player_landing`](../nhl/reference/nhl_api_web/player.md#nhl_player_landing) a player's bio and career, and
[`nhl_draft_picks`](../nhl/reference/nhl_api_web/draft.md#nhl_draft_picks) the draft, round by round.

### Speed, from NHL EDGE

EDGE tracks every player and the puck. The fastest skaters of the season, in miles per hour:


```python
nhl.nhl_edge_skater_speed_top_10(positions="all", sort_by="max", season=NHL_SEASON).select(
    "player_first_name_default", "player_last_name_default", "player_team_abbrev", "max_speed_imperial", "bursts_over22"
).head()
```




    shape: (5, 5)
    ┌────────────────────┬────────────────────┬────────────────────┬───────────────────┬───────────────┐
    │ player_first_name_ ┆ player_last_name_d ┆ player_team_abbrev ┆ max_speed_imperia ┆ bursts_over22 │
    │ default            ┆ efault             ┆ ---                ┆ l                 ┆ ---           │
    │ ---                ┆ ---                ┆ str                ┆ ---               ┆ i64           │
    │ str                ┆ str                ┆                    ┆ f64               ┆               │
    ╞════════════════════╪════════════════════╪════════════════════╪═══════════════════╪═══════════════╡
    │ Beck               ┆ Malenstyn          ┆ BUF                ┆ 24.9389           ┆ 14            │
    │ Nathan             ┆ MacKinnon          ┆ COL                ┆ 24.7795           ┆ 45            │
    │ Connor             ┆ McDavid            ┆ EDM                ┆ 24.6119           ┆ 151           │
    │ Logan              ┆ Cooley             ┆ UTA                ┆ 24.3765           ┆ 33            │
    │ Jake               ┆ Sanderson          ┆ OTT                ┆ 24.3656           ┆ 31            │
    └────────────────────┴────────────────────┴────────────────────┴───────────────────┴───────────────┘



And how one player compares with the league. A percentile of 0.99 means faster than 99% of the league.


```python
nhl.nhl_edge_skater_skating_speed_detail(player_id=8478402, season=NHL_SEASON).select(
    top_speed="skating_speed_details_max_skating_speed_imperial",
    league_average="skating_speed_details_max_skating_speed_league_avg_imperial",
    percentile="skating_speed_details_max_skating_speed_percentile",
    bursts_over_22="skating_speed_details_bursts_over22_value",
)
```




    shape: (1, 4)
    ┌───────────┬────────────────┬────────────┬────────────────┐
    │ top_speed ┆ league_average ┆ percentile ┆ bursts_over_22 │
    │ ---       ┆ ---            ┆ ---        ┆ ---            │
    │ f64       ┆ f64            ┆ f64        ┆ i64            │
    ╞═══════════╪════════════════╪════════════╪════════════════╡
    │ 24.6119   ┆ 22.1684        ┆ 0.9967     ┆ 151            │
    └───────────┴────────────────┴────────────┴────────────────┘



### Leaders and history

The stats API answers questions with a filter in `cayenneExp`, and the records API goes back to 1917.


```python
nhl.nhl_stats_rest_leaders_skaters(attribute="goals", cayenneExp=f"season={NHL_SEASON} and gameType=2").select(
    "player_full_name", "player_position_code", "team_tri_code", "goals"
).head()
```




    shape: (5, 4)
    ┌───────────────────┬──────────────────────┬───────────────┬───────┐
    │ player_full_name  ┆ player_position_code ┆ team_tri_code ┆ goals │
    │ ---               ┆ ---                  ┆ ---           ┆ ---   │
    │ str               ┆ str                  ┆ str           ┆ i64   │
    ╞═══════════════════╪══════════════════════╪═══════════════╪═══════╡
    │ Nathan MacKinnon  ┆ C                    ┆ COL           ┆ 53    │
    │ Cole Caufield     ┆ R                    ┆ MTL           ┆ 51    │
    │ Connor McDavid    ┆ C                    ┆ EDM           ┆ 48    │
    │ Macklin Celebrini ┆ C                    ┆ SJS           ┆ 45    │
    │ Jason Robertson   ┆ L                    ┆ DAL           ┆ 45    │
    └───────────────────┴──────────────────────┴───────────────┴───────┘




```python
franchises = nhl.nhl_records_franchises().select(franchise_id="id", franchise="full_name")
nhl.nhl_records_franchise_team_totals().filter(pl.col("game_type_id") == 2).join(franchises, on="franchise_id").select(
    "franchise", "games_played", "wins", "losses", "points"
).sort("wins", descending=True).head()
```




    shape: (5, 5)
    ┌─────────────────────┬──────────────┬────────┬────────┬────────┐
    │ franchise           ┆ games_played ┆ wins   ┆ losses ┆ points │
    │ ---                 ┆ ---          ┆ ---    ┆ ---    ┆ ---    │
    │ str                 ┆ f64          ┆ f64    ┆ f64    ┆ f64    │
    ╞═════════════════════╪══════════════╪════════╪════════╪════════╡
    │ Montréal Canadiens  ┆ 7234.0       ┆ 3662.0 ┆ 2499.0 ┆ 8397.0 │
    │ Boston Bruins       ┆ 7072.0       ┆ 3501.0 ┆ 2543.0 ┆ 8030.0 │
    │ New York Rangers    ┆ 7007.0       ┆ 3128.0 ┆ 2876.0 ┆ 7259.0 │
    │ Toronto Maple Leafs ┆ 6964.0       ┆ 3119.0 ┆ 2846.0 ┆ 7237.0 │
    │ Detroit Red Wings   ┆ 6739.0       ┆ 3092.0 ┆ 2639.0 ┆ 7192.0 │
    └─────────────────────┴──────────────┴────────┴────────┴────────┘



### ESPN

The [`espn_nhl_*`](../nhl/reference/site.md) functions work as they do for every other league, which helps when you cover
several sports. ESPN has its own game and player ids, so don't mix them with the NHL's.


```python
nhl.espn_nhl_scoreboard(dates="20260614").select(
    "game_id", "away_display_name", "away_score", "home_display_name", "home_score", "status_type_detail"
)
```




    shape: (1, 6)
    ┌───────────┬────────────────────┬────────────┬───────────────────┬────────────┬───────────────────┐
    │ game_id   ┆ away_display_name  ┆ away_score ┆ home_display_name ┆ home_score ┆ status_type_detai │
    │ ---       ┆ ---                ┆ ---        ┆ ---               ┆ ---        ┆ l                 │
    │ i64       ┆ str                ┆ str        ┆ str               ┆ str        ┆ ---               │
    │           ┆                    ┆            ┆                   ┆            ┆ str               │
    ╞═══════════╪════════════════════╪════════════╪═══════════════════╪════════════╪═══════════════════╡
    │ 401874176 ┆ Carolina           ┆ 3          ┆ Vegas Golden      ┆ 0          ┆ Final             │
    │           ┆ Hurricanes         ┆            ┆ Knights           ┆            ┆                   │
    └───────────┴────────────────────┴────────────┴───────────────────┴────────────┴───────────────────┘



## Recipe: is the hot goalie for real?

**The brief:** it is midwinter, your team needs a goalie, and one of them has been unbeatable through his first 20 games. His
price has gone up to match. How much of that form should you expect in the games you would be paying for?

### 1. Get the data

Every unblocked shot of eleven seasons, with the goalie who faced it. One season at a time keeps memory use low.


```python
SEASONS = range(2016, 2027)
COLUMNS = ["season", "game_id", "game_date", "event_type", "event_goalie_id", "event_goalie_name", "xg"]

shots = pl.concat(
    [
        nhl.load_nhl_pbp([season])
        .filter(
            pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "GOAL"])
            & (pl.col("season_type") == "R")
            & (pl.col("period_type") != "SHOOTOUT")
            & (pl.col("empty_net") == False)
        )
        .select(COLUMNS)
        .drop_nulls(["event_goalie_id", "xg"])
        for season in SEASONS
    ]
)
games = (
    shots.group_by("season", "event_goalie_id", "game_id")
    .agg(
        goalie=pl.col("event_goalie_name").first(),
        date=pl.col("game_date").first(),
        shots=pl.len(),
        on_goal=(pl.col("event_type") != "MISSED_SHOT").sum(),
        goals=(pl.col("event_type") == "GOAL").sum(),
        expected=pl.col("xg").sum(),
    )
    .sort("date")
    .with_columns(
        game=pl.int_range(1, pl.len() + 1).over("season", "event_goalie_id"),
        played=pl.len().over("season", "event_goalie_id"),
    )
    .filter(pl.col("played") >= 35)
)
print(f"{len(shots):,} shots")
```

    1,132,919 shots


Split each goalie's season after game 20. Only goalies with at least 35 games count, so the second part has at least 15.


```python
def summarize(part):
    return part.group_by("season", "event_goalie_id").agg(
        goalie=pl.col("goalie").first(),
        save_pct=1 - pl.col("goals").sum() / pl.col("on_goal").sum(),
        danger=100 * pl.col("expected").sum() / pl.col("shots").sum(),
        saved=100 * (pl.col("expected").sum() - pl.col("goals").sum()) / pl.col("shots").sum(),
    )


halves = summarize(games.filter(pl.col("game") <= 20)).join(
    summarize(games.filter(pl.col("game") > 20)).drop("goalie"), on=["season", "event_goalie_id"], suffix="_rest"
)
len(halves)
```




    387



`danger` is the average shot he faced, in expected goals per 100 shots. `saved` is how many goals per 100 shots he stopped
beyond what those shots usually produce.

### 2. The list you were handed

The best save percentages through 20 games in 2025-26, and what came next:


```python
halves.filter(pl.col("season") == str(NHL_SEASON)).sort("save_pct", descending=True).select(
    "goalie",
    pl.col("save_pct", "save_pct_rest").round(3),
    pl.col("danger", "saved", "saved_rest").round(1),
).head(8)
```




    shape: (8, 6)
    ┌────────────────────┬──────────┬───────────────┬────────┬───────┬────────────┐
    │ goalie             ┆ save_pct ┆ save_pct_rest ┆ danger ┆ saved ┆ saved_rest │
    │ ---                ┆ ---      ┆ ---           ┆ ---    ┆ ---   ┆ ---        │
    │ str                ┆ f64      ┆ f64           ┆ f64    ┆ f64   ┆ f64        │
    ╞════════════════════╪══════════╪═══════════════╪════════╪═══════╪════════════╡
    │ Scott Wedgewood    ┆ 0.919    ┆ 0.923         ┆ 6.2    ┆ 0.8   ┆ 1.7        │
    │ Andrei Vasilevskiy ┆ 0.918    ┆ 0.907         ┆ 6.9    ┆ 1.3   ┆ 1.0        │
    │ Logan Thompson     ┆ 0.917    ┆ 0.91          ┆ 7.1    ┆ 1.9   ┆ 1.3        │
    │ Darcy Kuemper      ┆ 0.915    ┆ 0.877         ┆ 6.8    ┆ 1.1   ┆ -1.2       │
    │ Dan Vladar         ┆ 0.914    ┆ 0.903         ┆ 6.6    ┆ 1.1   ┆ 0.2        │
    │ Spencer Knight     ┆ 0.913    ┆ 0.895         ┆ 6.6    ┆ 1.0   ┆ 0.2        │
    │ Jesper Wallstedt   ┆ 0.913    ┆ 0.917         ┆ 6.3    ┆ 0.5   ┆ 1.3        │
    │ Jeremy Swayman     ┆ 0.913    ┆ 0.905         ┆ 7.1    ┆ 1.5   ┆ 1.2        │
    └────────────────────┴──────────┴───────────────┴────────┴───────┴────────────┘



Save percentage mixes the goalie with the team in front of him. Some of these goalies had it easier than others, which is
what `danger` shows.

### 3. What carries over?

Compare every goalie with the others in the same season, because scoring has gone up over the years. Then ask how well each
number from the first 20 games lines up with the same number afterwards. 1 is perfect, 0 is no better than chance.


```python
METRICS = ["save_pct", "danger", "saved"]
centered = halves.with_columns(
    (pl.col(name) - pl.col(name).mean().over("season")).alias(name) for name in METRICS + [f"{m}_rest" for m in METRICS]
)
pl.concat(
    [centered.select(number=pl.lit(name), carries_over=pl.corr(name, f"{name}_rest").round(2)) for name in METRICS]
)
```




    shape: (3, 2)
    ┌──────────┬──────────────┐
    │ number   ┆ carries_over │
    │ ---      ┆ ---          │
    │ str      ┆ f64          │
    ╞══════════╪══════════════╡
    │ save_pct ┆ 0.23         │
    │ danger   ┆ 0.49         │
    │ saved    ┆ 0.15         │
    └──────────┴──────────────┘



The shots he faces carry over best, and those belong to the team. What the goalie adds carries over least. So a hot start
says more about his defense than it does about him, and you would not be trading for the defense.

### 4. A rule, and a test of it

How much of a goalie's lead over the league is left after game 20? Fit it on the seasons up to 2021-22 and test it on the
four since.


```python
fit = centered.filter(pl.col("season") <= "20212022")
kept = (fit["save_pct"] * fit["save_pct_rest"]).sum() / (fit["save_pct"] ** 2).sum()
print(f"keep {kept:.0%} of the lead")

centered.filter(pl.col("season") > "20212022").select(
    goalies=pl.len(),
    miss_if_it_lasts=(1000 * (pl.col("save_pct") - pl.col("save_pct_rest")).abs().mean()).round(1),
    miss_with_the_rule=(1000 * (kept * pl.col("save_pct") - pl.col("save_pct_rest")).abs().mean()).round(1),
)
```

    keep 13% of the lead





    shape: (1, 3)
    ┌─────────┬──────────────────┬────────────────────┐
    │ goalies ┆ miss_if_it_lasts ┆ miss_with_the_rule │
    │ ---     ┆ ---              ┆ ---                │
    │ u32     ┆ f64              ┆ f64                │
    ╞═════════╪══════════════════╪════════════════════╡
    │ 152     ┆ 11.8             ┆ 10.6               │
    └─────────┴──────────────────┴────────────────────┘



The misses are in points of save percentage, so 10 is the difference between .910 and .900.

### 5. The chart

The five best starts of each season, 55 goalies in all.


```python
hot = halves.filter(pl.col("save_pct").rank("ordinal", descending=True).over("season") <= 5)
league = halves["save_pct_rest"].mean()
hot.select(pl.col("save_pct", "save_pct_rest").mean().round(3), league=pl.lit(round(league, 3)))
```




    shape: (1, 3)
    ┌──────────┬───────────────┬────────┐
    │ save_pct ┆ save_pct_rest ┆ league │
    │ ---      ┆ ---           ┆ ---    │
    │ f64      ┆ f64           ┆ f64    │
    ╞══════════╪═══════════════╪════════╡
    │ 0.928    ┆ 0.913         ┆ 0.908  │
    └──────────┴───────────────┴────────┘




```python
fig, ax = plt.subplots(figsize=(6, 6))
for before, after in hot.select("save_pct", "save_pct_rest").iter_rows():
    ax.plot([0, 1], [before, after], color="#9aa5b1", alpha=0.5, linewidth=1)
means = [hot["save_pct"].mean(), hot["save_pct_rest"].mean()]
ax.plot([0, 1], means, color="#b2182b", linewidth=3, marker="o")
ax.axhline(league, color="black", linestyle="--", linewidth=1)
ax.text(1.04, league, "average\nstarter", va="top")
for x, value, side in [(-0.04, means[0], "right"), (1.04, means[1], "left")]:
    ax.text(x, value, f"{value:.3f}".lstrip("0"), color="#b2182b", weight="bold", ha=side, va="bottom")
ax.set_xticks([0, 1], ["First 20 games", "Rest of the season"])
ax.set_xlim(-0.25, 1.35)
ax.yaxis.set_major_formatter(lambda value, _: f"{value:.3f}".lstrip("0"))
ax.set_ylabel("Save percentage")
ax.set_title(
    "A hot start is mostly gone by spring\nThe five best save percentages through 20 games, 2016 to 2026", loc="left"
)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](07_nhl_intro_files/07_nhl_intro_43_0.png)



**The answer:** pay for an above-average goalie, not for a .928 one. The best starters lost about three quarters of their lead
over the league, falling from .928 to .913 when the average starter was at .908. Kuemper dropped to .877 in 2025-26, while
Wedgewood got better, and their first 20 games looked much the same.

Keep two limits in mind. The rule only cuts the typical miss from 11.8 points to 10.6, so any single goalie can still
surprise you in either direction. And goalies who lost the job before game 35 are not in the table, so the real drop is
probably a little bigger.

To check this season's names, load the current season alone, stop at game 20, and keep between an eighth and a
quarter of each goalie's lead.

## Where to next

- The [PWHL tour](10_pwhl_intro.md) and the [minor and junior leagues tour](11_junior_hockey_intro.md) cover more hockey.
- Every NHL function: [release files](../nhl/reference/loaders.md), [the NHL's web feed](../nhl/reference/nhl_api_web.md),
  [EDGE](../nhl/reference/nhl_edge.md), [stats](../nhl/reference/nhl_stats_rest.md),
  [records](../nhl/reference/nhl_records.md) and [ESPN](../nhl/reference/site.md).
- In R, use [fastRhockey](https://fastRhockey.sportsdataverse.org).
