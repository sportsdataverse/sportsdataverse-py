---
title: CFB tutorial
description: "Play-by-play with expected points, schedules, rosters and opponent-adjusted ratings for whole seasons, plus live scores, polls and standings from ESPN. No key needed."
sidebar_label: CFB
sidebar_position: 7
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/02_cfb_intro.ipynb
---

# 🏈 College football

> This page is the executed notebook [`02_cfb_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/02_cfb_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/02_cfb_intro.ipynb) to run it yourself.

Play-by-play with expected points, schedules, rosters and opponent-adjusted ratings for whole seasons, plus live scores,
polls and standings from ESPN. No key needed.

The page ends with a [recipe](#recipe-whose-record-is-too-good-to-last): find the ten-win teams whose record won't last,
and check the method against what happened a year later.

## Setup

```sh
pip install "sportsdataverse[all]"
```

| You want | Use |
|---|---|
| Every game of a season | [`load_cfb_schedule`](../cfb/reference/loaders/schedule.md#load_cfb_schedule) |
| Every play, with EPA and win probability | [`load_cfb_pbp`](../cfb/reference/loaders/pbp.md#load_cfb_pbp) |
| Opponent-adjusted team ratings | [`load_cfb_ratings`](../cfb/reference/loaders/other.md#load_cfb_ratings) |
| Rosters and team details | [`load_cfb_rosters`](../cfb/reference/loaders/rosters.md#load_cfb_rosters), [`load_cfb_team_info`](../cfb/reference/loaders/team.md#load_cfb_team_info) |
| Sportsbook lines since 2006 | [`load_cfb_betting_lines`](../cfb/reference/additional/sportsdataverse-data-releases.md#load_cfb_betting_lines) |
| Scores, polls and standings right now | [`espn_cfb_scoreboard`](../cfb/reference/site/other.md#espn_cfb_scoreboard), [`espn_cfb_rankings`](../cfb/reference/site/other.md#espn_cfb_rankings), [`espn_cfb_standings`](../cfb/reference/site/other.md#espn_cfb_standings) |
| One game processed from scratch, live or finished | [`CFBPlayProcess`](../cfb/reference/additional/highlights.md#CFBPlayProcess) |


```python
import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse import cfb

SEASON = 2025
```

## A season of games

One row per game, from the FBS down to Division III.


```python
schedule = cfb.load_cfb_schedule(seasons=[SEASON])
fbs = schedule.filter((pl.col("home_division") == "fbs") & (pl.col("completed") == True))
print(f"{schedule.height:,} games, {fbs.height} of them at an FBS stadium")
fbs.select("week", "away_team", "away_points", "home_points", "home_team", "home_conference").head()
```

    3,831 games, 934 of them at an FBS stadium





    shape: (5, 6)
    ┌──────┬────────────────────────┬─────────────┬─────────────┬───────────────┬─────────────────┐
    │ week ┆ away_team              ┆ away_points ┆ home_points ┆ home_team     ┆ home_conference │
    │ ---  ┆ ---                    ┆ ---         ┆ ---         ┆ ---           ┆ ---             │
    │ i64  ┆ str                    ┆ i64         ┆ i64         ┆ str           ┆ str             │
    ╞══════╪════════════════════════╪═════════════╪═════════════╪═══════════════╪═════════════════╡
    │ 1    ┆ Alabama                ┆ 17          ┆ 31          ┆ Florida State ┆ ACC             │
    │ 1    ┆ Alabama A&M            ┆ 7           ┆ 52          ┆ Arkansas      ┆ SEC             │
    │ 1    ┆ Auburn                 ┆ 38          ┆ 24          ┆ Baylor        ┆ Big 12          │
    │ 1    ┆ Long Island University ┆ 0           ┆ 55          ┆ Florida       ┆ SEC             │
    │ 1    ┆ Marshall               ┆ 7           ┆ 45          ┆ Georgia       ┆ SEC             │
    └──────┴────────────────────────┴─────────────┴─────────────┴───────────────┴─────────────────┘



The highest-scoring games, and the average margin inside and outside conference play:


```python
points = fbs.with_columns(
    total=pl.col("home_points") + pl.col("away_points"),
    margin=(pl.col("home_points") - pl.col("away_points")).abs(),
)
points.sort("total", descending=True).select("week", "away_team", "away_points", "home_points", "home_team").head()
```




    shape: (5, 5)
    ┌──────┬───────────────┬─────────────┬─────────────┬─────────────────┐
    │ week ┆ away_team     ┆ away_points ┆ home_points ┆ home_team       │
    │ ---  ┆ ---           ┆ ---         ┆ ---         ┆ ---             │
    │ i64  ┆ str           ┆ i64         ┆ i64         ┆ str             │
    ╞══════╪═══════════════╪═════════════╪═════════════╪═════════════════╡
    │ 5    ┆ Marshall      ┆ 51          ┆ 54          ┆ Louisiana       │
    │ 7    ┆ Air Force     ┆ 48          ┆ 51          ┆ UNLV            │
    │ 7    ┆ South Florida ┆ 63          ┆ 36          ┆ North Texas     │
    │ 13   ┆ Kansas State  ┆ 47          ┆ 51          ┆ Utah            │
    │ 1    ┆ North Texas   ┆ 49          ┆ 47          ┆ San Diego State │
    └──────┴───────────────┴─────────────┴─────────────┴─────────────────┘




```python
points.group_by("conference_game").agg(
    games=pl.len(), average_margin=pl.col("margin").mean().round(1), average_total=pl.col("total").mean().round(1)
)
```




    shape: (2, 4)
    ┌─────────────────┬───────┬────────────────┬───────────────┐
    │ conference_game ┆ games ┆ average_margin ┆ average_total │
    │ ---             ┆ ---   ┆ ---            ┆ ---           │
    │ bool            ┆ u32   ┆ f64            ┆ f64           │
    ╞═════════════════╪═══════╪════════════════╪═══════════════╡
    │ false           ┆ 387   ┆ 23.7           ┆ 52.5          │
    │ true            ┆ 547   ┆ 15.3           ┆ 53.1          │
    └─────────────────┴───────┴────────────────┴───────────────┘



One team's season, from its own side:


```python
team = "Indiana"
at_home = pl.col("home_team") == team
schedule.filter(at_home | (pl.col("away_team") == team)).sort("start_date").select(
    "week",
    opponent=pl.when(at_home).then("away_team").otherwise("home_team"),
    scored=pl.when(at_home).then("home_points").otherwise("away_points"),
    allowed=pl.when(at_home).then("away_points").otherwise("home_points"),
)
```




    shape: (16, 4)
    ┌──────┬────────────────┬────────┬─────────┐
    │ week ┆ opponent       ┆ scored ┆ allowed │
    │ ---  ┆ ---            ┆ ---    ┆ ---     │
    │ i64  ┆ str            ┆ i64    ┆ i64     │
    ╞══════╪════════════════╪════════╪═════════╡
    │ 1    ┆ Old Dominion   ┆ 27     ┆ 14      │
    │ 2    ┆ Kennesaw State ┆ 56     ┆ 9       │
    │ 3    ┆ Indiana State  ┆ 73     ┆ 0       │
    │ 4    ┆ Illinois       ┆ 63     ┆ 10      │
    │ 5    ┆ Iowa           ┆ 20     ┆ 15      │
    │ …    ┆ …              ┆ …      ┆ …       │
    │ 14   ┆ Purdue         ┆ 56     ┆ 3       │
    │ 15   ┆ Ohio State     ┆ 13     ┆ 10      │
    │ 1    ┆ Alabama        ┆ 38     ┆ 3       │
    │ 1    ┆ Oregon         ┆ 56     ┆ 22      │
    │ 1    ┆ Miami          ┆ 27     ┆ 21      │
    └──────┴────────────────┴────────┴─────────┘



## Every play

`load_cfb_pbp` is the big one: over 600 columns per play. `EPA` is how many points the play was worth compared with what
an average team would expect in the same spot.


```python
pbp = cfb.load_cfb_pbp(seasons=[SEASON])
print(pbp.shape)
pbp.select("game_id", "start.pos_team.name", "start.down", "start.distance", "type.text", "EPA", "wpa").head()
```

    (166352, 639)





    shape: (5, 7)
    ┌───────────┬────────────────┬────────────┬────────────────┬───────────────┬───────────┬───────────┐
    │ game_id   ┆ start.pos_team ┆ start.down ┆ start.distance ┆ type.text     ┆ EPA       ┆ wpa       │
    │ ---       ┆ .name          ┆ ---        ┆ ---            ┆ ---           ┆ ---       ┆ ---       │
    │ i64       ┆ ---            ┆ i64        ┆ i64            ┆ str           ┆ f64       ┆ f64       │
    │           ┆ str            ┆            ┆                ┆               ┆           ┆           │
    ╞═══════════╪════════════════╪════════════╪════════════════╪═══════════════╪═══════════╪═══════════╡
    │ 401767509 ┆ North Dakota   ┆ 1          ┆ 10             ┆ Kickoff       ┆ 0.948658  ┆ 0.005188  │
    │           ┆ State          ┆            ┆                ┆               ┆           ┆           │
    │ 401767509 ┆ North Dakota   ┆ 1          ┆ 10             ┆ Rush          ┆ 0.787058  ┆ 0.004371  │
    │           ┆ State          ┆            ┆                ┆               ┆           ┆           │
    │ 401767509 ┆ North Dakota   ┆ 1          ┆ 10             ┆ Pass          ┆ -0.654822 ┆ -0.005324 │
    │           ┆ State          ┆            ┆                ┆ Incompletion  ┆           ┆           │
    │ 401767509 ┆ North Dakota   ┆ 2          ┆ 10             ┆ Pass          ┆ -1.033469 ┆ -0.007168 │
    │           ┆ State          ┆            ┆                ┆ Incompletion  ┆           ┆           │
    │ 401767509 ┆ North Dakota   ┆ 3          ┆ 10             ┆ Rush          ┆ 0.553297  ┆ 0.007967  │
    │           ┆ State          ┆            ┆                ┆               ┆           ┆           │
    └───────────┴────────────────┴────────────┴────────────────┴───────────────┴───────────┴───────────┘




```python
snaps = pbp.filter((pl.col("play") == True) & pl.col("EPA").is_not_null())
snaps.group_by(offense="start.pos_team.name").agg(plays=pl.len(), epa_per_play=pl.col("EPA").mean().round(3)).filter(
    pl.col("plays") >= 500
).sort("epa_per_play", descending=True).head(10)
```




    shape: (10, 3)
    ┌────────────────────┬───────┬──────────────┐
    │ offense            ┆ plays ┆ epa_per_play │
    │ ---                ┆ ---   ┆ ---          │
    │ str                ┆ u32   ┆ f64          │
    ╞════════════════════╪═══════╪══════════════╡
    │ Vanderbilt         ┆ 909   ┆ 0.29         │
    │ North Texas        ┆ 1109  ┆ 0.217        │
    │ North Dakota State ┆ 894   ┆ 0.216        │
    │ Notre Dame         ┆ 835   ┆ 0.215        │
    │ Navy               ┆ 938   ┆ 0.208        │
    │ Utah               ┆ 1060  ┆ 0.206        │
    │ UConn              ┆ 998   ┆ 0.205        │
    │ Indiana            ┆ 1181  ┆ 0.201        │
    │ Air Force          ┆ 933   ┆ 0.196        │
    │ USC                ┆ 951   ┆ 0.194        │
    └────────────────────┴───────┴──────────────┘



The same frame has player names, so a rushing table can say how much the carries helped, not only how far they went:


```python
snaps.filter((pl.col("rush") == True) & pl.col("rusher_player_name").is_not_null()).group_by(
    "rusher_player_name", "start.pos_team.name"
).agg(carries=pl.len(), yards=pl.col("statYardage").sum(), epa_per_carry=pl.col("EPA").mean().round(3)).filter(
    pl.col("carries") >= 100
).sort("yards", descending=True).head(10)
```




    shape: (10, 5)
    ┌────────────────────┬─────────────────────┬─────────┬───────┬───────────────┐
    │ rusher_player_name ┆ start.pos_team.name ┆ carries ┆ yards ┆ epa_per_carry │
    │ ---                ┆ ---                 ┆ ---     ┆ ---   ┆ ---           │
    │ str                ┆ str                 ┆ u32     ┆ i64   ┆ f64           │
    ╞════════════════════╪═════════════════════╪═════════╪═══════╪═══════════════╡
    │ Cam Cook           ┆ Jacksonville State  ┆ 293     ┆ 1660  ┆ 0.113         │
    │ Ahmad Hardy        ┆ Missouri            ┆ 252     ┆ 1641  ┆ 0.19          │
    │ Kewan Lacy         ┆ Ole Miss            ┆ 306     ┆ 1603  ┆ 0.087         │
    │ Emmett Johnson     ┆ Nebraska            ┆ 249     ┆ 1447  ┆ 0.122         │
    │ Sieh Bangura       ┆ Ohio                ┆ 246     ┆ 1425  ┆ 0.177         │
    │ Caleb Hawkins      ┆ North Texas         ┆ 231     ┆ 1424  ┆ 0.195         │
    │ Jeremiyah Love     ┆ Notre Dame          ┆ 199     ┆ 1372  ┆ 0.217         │
    │ Wayne Knight       ┆ James Madison       ┆ 206     ┆ 1341  ┆ 0.19          │
    │ Lucky Sutton       ┆ San Diego State     ┆ 256     ┆ 1335  ┆ 0.133         │
    │ Evan Dickens       ┆ Liberty             ┆ 228     ┆ 1325  ┆ 0.137         │
    └────────────────────┴─────────────────────┴─────────┴───────┴───────────────┘



### A win probability chart

`home_wp_before` is the home team's chance of winning before each play. The colors come from
[sdvplot](https://sdvplot.sportsdataverse.org/).


```python
import sdvplot

wp = pbp.filter((pl.col("homeTeamAbbrev") == "ND") & (pl.col("awayTeamAbbrev") == "TA&M")).sort("game_play_number")
wp = wp.drop_nulls("home_wp_before")
home_color, away_color = sdvplot.team_colors("cfb", ["Notre Dame", "Texas A&M"])
x, y = wp["game_play_number"].to_numpy(), wp["home_wp_before"].to_numpy()

fig, ax = plt.subplots(figsize=(9, 4))
ax.fill_between(x, 0.5, y, where=y >= 0.5, interpolate=True, color=home_color, label="Notre Dame")
ax.fill_between(x, 0.5, y, where=y < 0.5, interpolate=True, color=away_color, label="Texas A&M")
ax.set_ylim(0, 1)
ax.set_xlabel("Play number")
ax.set_ylabel("Notre Dame's chance of winning")
ax.set_title(f"Texas A&M at Notre Dame, {SEASON}", loc="left")
ax.legend(frameon=False)
plt.show()
```



![png](02_cfb_intro_files/02_cfb_intro_16_0.png)



## Ratings

`adj_net` is expected points added per play, offense minus defense, adjusted for who each team played. Ratings use ESPN's
team ids, so join the names from the schedule.


```python
names = schedule.select(team_id="home_id", team="home_team").unique("team_id")
cfb.load_cfb_ratings(seasons=[SEASON]).join(names, on="team_id").sort("net_rank").select(
    "net_rank", "team", pl.col("adj_net", "adj_off_epa", "adj_def_epa").round(3), "games"
).head(10)
```




    shape: (10, 6)
    ┌──────────┬────────────┬─────────┬─────────────┬─────────────┬───────┐
    │ net_rank ┆ team       ┆ adj_net ┆ adj_off_epa ┆ adj_def_epa ┆ games │
    │ ---      ┆ ---        ┆ ---     ┆ ---         ┆ ---         ┆ ---   │
    │ i64      ┆ str        ┆ f64     ┆ f64         ┆ f64         ┆ i64   │
    ╞══════════╪════════════╪═════════╪═════════════╪═════════════╪═══════╡
    │ 1        ┆ Notre Dame ┆ 0.614   ┆ 0.331       ┆ -0.283      ┆ 12    │
    │ 2        ┆ Ohio State ┆ 0.531   ┆ 0.177       ┆ -0.354      ┆ 13    │
    │ 3        ┆ Texas Tech ┆ 0.522   ┆ 0.051       ┆ -0.471      ┆ 13    │
    │ 4        ┆ Indiana    ┆ 0.497   ┆ 0.253       ┆ -0.244      ┆ 15    │
    │ 5        ┆ Oregon     ┆ 0.453   ┆ 0.288       ┆ -0.166      ┆ 14    │
    │ 6        ┆ Miami      ┆ 0.437   ┆ 0.169       ┆ -0.268      ┆ 15    │
    │ 7        ┆ Texas A&M  ┆ 0.378   ┆ 0.209       ┆ -0.168      ┆ 12    │
    │ 8        ┆ Washington ┆ 0.376   ┆ 0.184       ┆ -0.192      ┆ 12    │
    │ 9        ┆ Vanderbilt ┆ 0.368   ┆ 0.38        ┆ 0.012       ┆ 12    │
    │ 10       ┆ Utah       ┆ 0.367   ┆ 0.248       ┆ -0.119      ┆ 12    │
    └──────────┴────────────┴─────────┴─────────────┴─────────────┴───────┘



## Rosters and teams


```python
rosters = cfb.load_cfb_rosters(seasons=[SEASON])
rosters.filter(pl.col("team_location") == "Indiana").group_by("position").agg(players=pl.len()).sort(
    "players", descending=True
).head(8)
```




    shape: (8, 2)
    ┌───────────────────┬─────────┐
    │ position          ┆ players │
    │ ---               ┆ ---     │
    │ str               ┆ u32     │
    ╞═══════════════════╪═════════╡
    │ Defensive Back    ┆ 20      │
    │ Defensive Lineman ┆ 19      │
    │ Wide Receiver     ┆ 16      │
    │ Offensive Lineman ┆ 15      │
    │ Linebacker        ┆ 10      │
    │ Running Back      ┆ 7       │
    │ Place Kicker      ┆ 6       │
    │ Tight End         ┆ 5       │
    └───────────────────┴─────────┘



Where do the players come from?


```python
rosters.drop_nulls("cfbd_home_state").group_by(state="cfbd_home_state").agg(players=pl.len()).sort(
    "players", descending=True
).head(8)
```




    shape: (8, 2)
    ┌───────┬─────────┐
    │ state ┆ players │
    │ ---   ┆ ---     │
    │ str   ┆ u32     │
    ╞═══════╪═════════╡
    │ TX    ┆ 2911    │
    │ FL    ┆ 2275    │
    │ CA    ┆ 2024    │
    │ GA    ┆ 1888    │
    │ AL    ┆ 989     │
    │ OH    ┆ 963     │
    │ NC    ┆ 906     │
    │ LA    ┆ 878     │
    └───────┴─────────┘




```python
cfb.load_cfb_team_info(seasons=[SEASON]).filter(pl.col("classification") == "fbs").sort(
    "capacity", descending=True
).select("school", "conference", "venue_name", "city", "state", "capacity").head()
```




    shape: (5, 6)
    ┌────────────┬────────────┬──────────────────┬─────────────────┬───────┬──────────┐
    │ school     ┆ conference ┆ venue_name       ┆ city            ┆ state ┆ capacity │
    │ ---        ┆ ---        ┆ ---              ┆ ---             ┆ ---   ┆ ---      │
    │ str        ┆ str        ┆ str              ┆ str             ┆ str   ┆ i32      │
    ╞════════════╪════════════╪══════════════════╪═════════════════╪═══════╪══════════╡
    │ Michigan   ┆ Big Ten    ┆ Michigan Stadium ┆ Ann Arbor       ┆ MI    ┆ 107601   │
    │ Penn State ┆ Big Ten    ┆ Beaver Stadium   ┆ University Park ┆ PA    ┆ 106572   │
    │ Ohio State ┆ Big Ten    ┆ Ohio Stadium     ┆ Columbus        ┆ OH    ┆ 102780   │
    │ Texas A&M  ┆ SEC        ┆ Kyle Field       ┆ College Station ┆ TX    ┆ 102733   │
    │ Tennessee  ┆ SEC        ┆ Neyland Stadium  ┆ Knoxville       ┆ TN    ┆ 102455   │
    └────────────┴────────────┴──────────────────┴─────────────────┴───────┴──────────┘



## Betting lines

One row per book, game and side. The biggest favorites of the season, averaged over the books:


```python
lines = cfb.load_cfb_betting_lines()
lines.filter((pl.col("season") == SEASON) & (pl.col("market_type") == "spread")).group_by("game_desc", "abbr").agg(
    spread=pl.col("lines").mean().round(1), books=pl.col("book").n_unique()
).sort("spread").head()
```




    shape: (5, 4)
    ┌────────────────────────────────┬────────────┬────────┬───────┐
    │ game_desc                      ┆ abbr       ┆ spread ┆ books │
    │ ---                            ┆ ---        ┆ ---    ┆ ---   │
    │ str                            ┆ str        ┆ f64    ┆ u32   │
    ╞════════════════════════════════╪════════════╪════════╪═══════╡
    │ Bethune-Cookman@Miami          ┆ Miami      ┆ -54.5  ┆ 1     │
    │ Arkansas-Pine Bluff@Texas Tech ┆ Texas Tech ┆ -54.5  ┆ 1     │
    │ Samford@Texas A&M              ┆ Texas A&M  ┆ -54.2  ┆ 3     │
    │ Grambling@Ohio State           ┆ Ohio State ┆ -53.5  ┆ 2     │
    │ Samford@Baylor                 ┆ Baylor     ┆ -52.0  ┆ 3     │
    └────────────────────────────────┴────────────┴────────┴───────┘



## Live from ESPN

These ask ESPN when you call them. `dates` takes a day as `YYYYMMDD`; leave it out for this week.


```python
cfb.espn_cfb_scoreboard(dates=20251129).select(
    "away_display_name", "away_score", "home_score", "home_display_name", "status_type_description"
).head()
```




    shape: (5, 5)
    ┌────────────────────────┬────────────┬────────────┬───────────────────────┬───────────────────────┐
    │ away_display_name      ┆ away_score ┆ home_score ┆ home_display_name     ┆ status_type_descripti │
    │ ---                    ┆ ---        ┆ ---        ┆ ---                   ┆ on                    │
    │ str                    ┆ str        ┆ str        ┆ str                   ┆ ---                   │
    │                        ┆            ┆            ┆                       ┆ str                   │
    ╞════════════════════════╪════════════╪════════════╪═══════════════════════╪═══════════════════════╡
    │ Ohio State Buckeyes    ┆ 27         ┆ 9          ┆ Michigan Wolverines   ┆ Final                 │
    │ Texas Tech Red Raiders ┆ 49         ┆ 0          ┆ West Virginia         ┆ Final                 │
    │                        ┆            ┆            ┆ Mountaineers          ┆                       │
    │ Oregon Ducks           ┆ 26         ┆ 14         ┆ Washington Huskies    ┆ Final                 │
    │ LSU Tigers             ┆ 13         ┆ 17         ┆ Oklahoma Sooners      ┆ Final                 │
    │ Notre Dame Fighting    ┆ 49         ┆ 20         ┆ Stanford Cardinal     ┆ Final                 │
    │ Irish                  ┆            ┆            ┆                       ┆                       │
    └────────────────────────┴────────────┴────────────┴───────────────────────┴───────────────────────┘




```python
polls = cfb.espn_cfb_rankings()
polls.select("poll_name", "rank", "previous_rank", "team_location", "record_summary").head()
```




    shape: (5, 5)
    ┌────────────────────────────┬──────┬───────────────┬───────────────┬────────────────┐
    │ poll_name                  ┆ rank ┆ previous_rank ┆ team_location ┆ record_summary │
    │ ---                        ┆ ---  ┆ ---           ┆ ---           ┆ ---            │
    │ str                        ┆ i64  ┆ i64           ┆ str           ┆ str            │
    ╞════════════════════════════╪══════╪═══════════════╪═══════════════╪════════════════╡
    │ Playoff Committee Rankings ┆ 1    ┆ 1             ┆ Georgia       ┆ 12-1           │
    │ Playoff Committee Rankings ┆ 2    ┆ 2             ┆ Utah          ┆ 13-0           │
    │ Playoff Committee Rankings ┆ 3    ┆ 4             ┆ Notre Dame    ┆ 11-1           │
    │ Playoff Committee Rankings ┆ 4    ┆ 7             ┆ Wake Forest   ┆ 12-1           │
    │ Playoff Committee Rankings ┆ 5    ┆ 3             ┆ Texas         ┆ 10-3           │
    └────────────────────────────┴──────┴───────────────┴───────────────┴────────────────┘




```python
cfb.espn_cfb_standings(season=2025, params={"seasontype": 2}).select(
    "group_name", "team_display_name", "overall", "vs. conf.", "point_differential"
).head()
```




    shape: (5, 5)
    ┌─────────────────────┬────────────────────────┬─────────┬───────────┬────────────────────┐
    │ group_name          ┆ team_display_name      ┆ overall ┆ vs. conf. ┆ point_differential │
    │ ---                 ┆ ---                    ┆ ---     ┆ ---       ┆ ---                │
    │ str                 ┆ str                    ┆ str     ┆ str       ┆ f64                │
    ╞═════════════════════╪════════════════════════╪═════════╪═══════════╪════════════════════╡
    │ American Conference ┆ Tulane Green Wave      ┆ null    ┆ null      ┆ -16.0              │
    │ American Conference ┆ North Texas Mean Green ┆ null    ┆ null      ┆ 1.0                │
    │ American Conference ┆ Navy Midshipmen        ┆ null    ┆ null      ┆ -39.0              │
    │ American Conference ┆ South Florida Bulls    ┆ null    ┆ null      ┆ -8.0               │
    │ American Conference ┆ East Carolina Pirates  ┆ null    ┆ null      ┆ 0.0                │
    └─────────────────────┴────────────────────────┴─────────┴───────────┴────────────────────┘



[`espn_cfb_teams`](../cfb/reference/additional/espn.md#espn_cfb_teams) has the `team_id` that the team functions want, such as
[`espn_cfb_team_roster`](../cfb/reference/site/team.md#espn_cfb_team_roster) and
[`espn_cfb_team_schedule`](../cfb/reference/site/team.md#espn_cfb_team_schedule).
[`espn_cfb_leaders`](../cfb/reference/web.md#espn_cfb_leaders) has the season's statistical leaders.

### Who was involved in each play

[`espn_cfb_play_participants`](../cfb/reference/additional/espn.md#espn_cfb_play_participants) names everyone ESPN credits on a
play. Here is the national championship game of the 2024 season, Ohio State against Notre Dame:


```python
credits = cfb.espn_cfb_play_participants(game_id=401677192, resolve_missing=False)
credits.filter(pl.col("passer_player_name").is_not_null() | pl.col("rusher_player_name").is_not_null()).select(
    "play_id", "passer_player_name", "receiver_player_name", "rusher_player_name"
).head()
```




    shape: (5, 4)
    ┌────────────────────┬────────────────────┬──────────────────────┬────────────────────┐
    │ play_id            ┆ passer_player_name ┆ receiver_player_name ┆ rusher_player_name │
    │ ---                ┆ ---                ┆ ---                  ┆ ---                │
    │ i64                ┆ str                ┆ str                  ┆ str                │
    ╞════════════════════╪════════════════════╪══════════════════════╪════════════════════╡
    │ 401677192101854401 ┆ null               ┆ null                 ┆ Jeremiyah Love     │
    │ 401677192101857801 ┆ null               ┆ null                 ┆ Riley Leonard      │
    │ 401677192101865101 ┆ null               ┆ null                 ┆ Riley Leonard      │
    │ 401677192101868601 ┆ Riley Leonard      ┆ Kris Mitchell        ┆ null               │
    │ 401677192101869101 ┆ Riley Leonard      ┆ Kris Mitchell        ┆ null               │
    └────────────────────┴────────────────────┴──────────────────────┴────────────────────┘



### One game, processed

`CFBPlayProcess` runs the same pipeline that builds the season files on a single game. It works while the game is being
played.


```python
game = cfb.CFBPlayProcess(gameId=401677192)
game.espn_cfb_pbp()
plays = pl.DataFrame(game.run_processing_pipeline()["plays"], infer_schema_length=None)
plays.select("period", "clock.displayValue", "start.down", "start.distance", "text", "EPA").head()
```




    shape: (5, 6)
    ┌────────┬────────────────────┬────────────┬────────────────┬──────────────────────────┬───────────┐
    │ period ┆ clock.displayValue ┆ start.down ┆ start.distance ┆ text                     ┆ EPA       │
    │ ---    ┆ ---                ┆ ---        ┆ ---            ┆ ---                      ┆ ---       │
    │ i64    ┆ str                ┆ i64        ┆ i64            ┆ str                      ┆ f64       │
    ╞════════╪════════════════════╪════════════╪════════════════╪══════════════════════════╪═══════════╡
    │ 1      ┆ 15:00              ┆ 1          ┆ 10             ┆ Jayden Fielding kickoff  ┆ 0.026331  │
    │        ┆                    ┆            ┆                ┆ for 65…                  ┆           │
    │ 1      ┆ 14:55              ┆ 1          ┆ 10             ┆ Jeremiyah Love run for a ┆ -1.005492 │
    │        ┆                    ┆            ┆                ┆ loss …                   ┆           │
    │ 1      ┆ 14:21              ┆ 2          ┆ 11             ┆ Riley Leonard run for 8  ┆ 0.819286  │
    │        ┆                    ┆            ┆                ┆ yds to…                  ┆           │
    │ 1      ┆ 13:48              ┆ 3          ┆ 3              ┆ Riley Leonard run for 4  ┆ 1.240943  │
    │        ┆                    ┆            ┆                ┆ yds to…                  ┆           │
    │ 1      ┆ 13:13              ┆ 1          ┆ 10             ┆ Riley Leonard pass       ┆ -0.68575  │
    │        ┆                    ┆            ┆                ┆ incomplete …             ┆           │
    └────────┴────────────────────┴────────────┴────────────────┴──────────────────────────┴───────────┘



### Pages from stats.ncaa.org

`parse_cfb_ncaa_pbp` and `cfb_ncaa_box` read pages you have already saved from stats.ncaa.org, which covers every
division. The site blocks fast visitors, so they don't download anything themselves:

```python
plays = cfb.parse_cfb_ncaa_pbp(html, contest_id=6081276)
```

## Recipe: whose record is too good to last?

**The brief:** it is August 2026 and a preseason magazine is picking its top 25. Several teams won at least ten games last year.
Which of those records should nobody trust?

The idea is old and simple. Winning by three touchdowns tells you a team is good. Winning by three points tells you much
less. A team that lives on close wins looks better in the standings than it is.

### 1. Get the data

Every regular season since 2014, turned into one row per team and game.


```python
history = cfb.load_cfb_schedule(seasons=list(range(2014, 2027))).filter(
    (pl.col("season_type") == "regular") & (pl.col("completed") == True)
)


def games_of(side, other):
    return history.filter(pl.col(f"{side}_division") == "fbs").select(
        "season", team=f"{side}_team", scored=f"{side}_points", allowed=f"{other}_points"
    )


team_games = pl.concat([games_of("home", "away"), games_of("away", "home")]).with_columns(
    margin=pl.col("scored") - pl.col("allowed")
)
print(f"{team_games.height:,} team games")
```

    20,173 team games


### 2. The list you were handed

Everyone with at least ten wins in 2025.


```python
won, close = pl.col("margin") > 0, pl.col("margin").abs() <= 8
records = team_games.group_by("season", "team").agg(
    games=pl.len(),
    wins=won.sum().cast(pl.Int64),  # signed, so a drop can be negative
    close_games=close.sum(),
    close_wins=(won & close).sum(),
    scored=pl.col("scored").sum(),
    allowed=pl.col("allowed").sum(),
)
ten_wins = records.filter((pl.col("season") == 2025) & (pl.col("wins") >= 10)).sort(
    "wins", "team", descending=[True, False]
)
ten_wins.select("team", "wins", "games", "close_games", "close_wins")
```




    shape: (21, 5)
    ┌───────────────┬──────┬───────┬─────────────┬────────────┐
    │ team          ┆ wins ┆ games ┆ close_games ┆ close_wins │
    │ ---           ┆ ---  ┆ ---   ┆ ---         ┆ ---        │
    │ str           ┆ i64  ┆ u32   ┆ u32         ┆ u32        │
    ╞═══════════════╪══════╪═══════╪═════════════╪════════════╡
    │ Indiana       ┆ 13   ┆ 13    ┆ 3           ┆ 3          │
    │ Georgia       ┆ 12   ┆ 13    ┆ 5           ┆ 4          │
    │ James Madison ┆ 12   ┆ 13    ┆ 2           ┆ 2          │
    │ Ohio State    ┆ 12   ┆ 13    ┆ 2           ┆ 1          │
    │ Texas Tech    ┆ 12   ┆ 13    ┆ 1           ┆ 0          │
    │ …             ┆ …    ┆ …     ┆ …           ┆ …          │
    │ Oklahoma      ┆ 10   ┆ 12    ┆ 5           ┆ 4          │
    │ UNLV          ┆ 10   ┆ 13    ┆ 6           ┆ 5          │
    │ Utah          ┆ 10   ┆ 12    ┆ 2           ┆ 1          │
    │ Vanderbilt    ┆ 10   ┆ 12    ┆ 4           ┆ 3          │
    │ Virginia      ┆ 10   ┆ 13    ┆ 7           ┆ 4          │
    └───────────────┴──────┴───────┴─────────────┴────────────┘



Some of these teams went unbeaten in games decided by one score. To put a number on that, ask how many games a team with
those points scored and allowed usually wins. The formula is the one Bill James wrote for baseball, with 2.37 as the
exponent commonly used for football.


```python
records = records.with_columns(
    expected=pl.col("games") / (1 + (pl.col("allowed") / pl.col("scored")) ** 2.37)
).with_columns(extra=pl.col("wins") - pl.col("expected"))

suspects = records.filter((pl.col("season") == 2025) & (pl.col("wins") >= 10)).sort("extra", descending=True)
suspects.select("team", "wins", "close_games", "close_wins", pl.col("expected", "extra").round(1)).head(6)
```




    shape: (6, 6)
    ┌────────────────┬──────┬─────────────┬────────────┬──────────┬───────┐
    │ team           ┆ wins ┆ close_games ┆ close_wins ┆ expected ┆ extra │
    │ ---            ┆ ---  ┆ ---         ┆ ---        ┆ ---      ┆ ---   │
    │ str            ┆ i64  ┆ u32         ┆ u32        ┆ f64      ┆ f64   │
    ╞════════════════╪══════╪═════════════╪════════════╪══════════╪═══════╡
    │ Navy           ┆ 10   ┆ 5           ┆ 5          ┆ 7.3      ┆ 2.7   │
    │ Tulane         ┆ 11   ┆ 5           ┆ 5          ┆ 8.4      ┆ 2.6   │
    │ Kennesaw State ┆ 10   ┆ 7           ┆ 6          ┆ 7.7      ┆ 2.3   │
    │ UNLV           ┆ 10   ┆ 6           ┆ 5          ┆ 8.2      ┆ 1.8   │
    │ Texas A&M      ┆ 11   ┆ 4           ┆ 4          ┆ 9.2      ┆ 1.8   │
    │ Ole Miss       ┆ 11   ┆ 6           ┆ 5          ┆ 9.7      ┆ 1.3   │
    └────────────────┴──────┴─────────────┴────────────┴──────────┴───────┘



### 3. Does it work?

A clever number is worth nothing until it has been tested. Take every team that won at least nine games from 2014 to
2024, leave out the shortened 2020 season, and see what each did the next year.


```python
following = records.select("team", season=pl.col("season") - 1, next_wins="wins")
tested = (
    records.join(following, on=["season", "team"])
    .filter((pl.col("wins") >= 9) & (pl.col("season") < 2025) & ~pl.col("season").is_in([2019, 2020]))
    .with_columns(
        group=pl.when(pl.col("extra") < 0)
        .then(pl.lit("1. fewer than expected"))
        .when(pl.col("extra") < 1)
        .then(pl.lit("2. up to one extra"))
        .when(pl.col("extra") < 2)
        .then(pl.lit("3. one to two extra"))
        .otherwise(pl.lit("4. more than two extra"))
    )
)
test = (
    tested.group_by("group")
    .agg(teams=pl.len(), wins=pl.col("wins").mean(), next_wins=pl.col("next_wins").mean())
    .sort("group")
)
test.with_columns(pl.col("wins", "next_wins").round(1))
```




    shape: (4, 4)
    ┌────────────────────────┬───────┬──────┬───────────┐
    │ group                  ┆ teams ┆ wins ┆ next_wins │
    │ ---                    ┆ ---   ┆ ---  ┆ ---       │
    │ str                    ┆ u32   ┆ f64  ┆ f64       │
    ╞════════════════════════╪═══════╪══════╪═══════════╡
    │ 1. fewer than expected ┆ 86    ┆ 9.7  ┆ 9.0       │
    │ 2. up to one extra     ┆ 102   ┆ 10.2 ┆ 8.2       │
    │ 3. one to two extra    ┆ 68    ┆ 10.3 ┆ 7.7       │
    │ 4. more than two extra ┆ 22    ┆ 11.1 ┆ 7.4       │
    └────────────────────────┴───────┴──────┴───────────┘



The more wins a team had beyond its points, the further it fell. The group with the best records went on to have the worst
ones. (Every group drops a little: good seasons are hard to repeat.)

### 4. The chart

Now the 2025 teams, and what happened to them in 2026.


```python
result = suspects.join(records.filter(pl.col("season") == 2026).select("team", now="wins"), on="team")
flagged = pl.col("extra") >= 1.5
rows = result.sort("extra")

fig, ax = plt.subplots(figsize=(9, 6.5))
colors = rows.select(pl.when(flagged).then(pl.lit("#c8102e")).otherwise(pl.lit("#aaaaaa"))).to_series().to_list()
ax.hlines(rows["team"], rows["now"], rows["wins"], color=colors, lw=2, alpha=0.5)
ax.scatter(rows["wins"], rows["team"], facecolor="white", edgecolor=colors, s=60, zorder=3)
ax.scatter(rows["now"], rows["team"], color=colors, s=60, zorder=3)
ax.set_xlabel("Regular season wins: 2025 (open circle) and 2026 (filled)")
ax.set_title("The five records with the most luck in them all fell", loc="left")
ax.spines[["top", "right"]].set_visible(False)
ax.margins(y=0.03)
plt.show()

result.select(warned=flagged, team="team", change=pl.col("now") - pl.col("wins")).group_by("warned").agg(
    teams=pl.len(), average_change=pl.col("change").mean().round(1)
)
```



![png](02_cfb_intro_files/02_cfb_intro_46_0.png)






    shape: (2, 3)
    ┌────────┬───────┬────────────────┐
    │ warned ┆ teams ┆ average_change │
    │ ---    ┆ ---   ┆ ---            │
    │ bool   ┆ u32   ┆ f64            │
    ╞════════╪═══════╪════════════════╡
    │ false  ┆ 16    ┆ -1.7           │
    │ true   ┆ 5     ┆ -4.6           │
    └────────┴───────┴────────────────┘



**The answer:** don't trust Navy, Tulane, Kennesaw State, UNLV or Texas A&M. All five had at least 1.5 more wins than
their points deserved, and all five won fewer games in 2026.

It is a nudge, not a verdict. Vanderbilt fell just as hard with no warning, because players graduate and coaches leave and
this method knows about neither. Use it to choose which teams to read up on. Here is the same list for next August:


```python
records.filter((pl.col("season") == 2026) & (pl.col("wins") >= 10)).sort("extra", descending=True).select(
    "team", "wins", "close_games", "close_wins", pl.col("expected", "extra").round(1)
).head()
```




    shape: (5, 6)
    ┌─────────────┬──────┬─────────────┬────────────┬──────────┬───────┐
    │ team        ┆ wins ┆ close_games ┆ close_wins ┆ expected ┆ extra │
    │ ---         ┆ ---  ┆ ---         ┆ ---        ┆ ---      ┆ ---   │
    │ str         ┆ i64  ┆ u32         ┆ u32        ┆ f64      ┆ f64   │
    ╞═════════════╪══════╪═════════════╪════════════╪══════════╪═══════╡
    │ UTSA        ┆ 11   ┆ 7           ┆ 7          ┆ 7.6      ┆ 3.4   │
    │ Utah        ┆ 13   ┆ 5           ┆ 5          ┆ 10.7     ┆ 2.3   │
    │ Boise State ┆ 11   ┆ 5           ┆ 3          ┆ 9.3      ┆ 1.7   │
    │ Toledo      ┆ 11   ┆ 5           ┆ 5          ┆ 9.6      ┆ 1.4   │
    │ Texas Tech  ┆ 11   ┆ 4           ┆ 3          ┆ 9.6      ┆ 1.4   │
    └─────────────┴──────┴─────────────┴────────────┴──────────┴───────┘



## Where to next

- [All college football functions](../cfb/index.md)
- [NFL tutorial](../tutorials/03_nfl_intro.md): the same play-by-play ideas on Sundays
- [Betting odds tutorial](../tutorials/12_odds_intro.md): live lines
- [Recruiting tutorial](../tutorials/30_recruiting_intro.md): how much of winning is decided by talent
- [Yahoo and Fox tutorial](../tutorials/29_yahoo_fox_intro.md): 100 season stats for every team in one call
- In R, use [cfbfastR](https://cfbfastR.sportsdataverse.org)
