---
title: Other ESPN leagues tutorial
description: "ESPN covers more leagues than the big ones. This page tours seven of them: college baseball and softball, men's and women's college hockey, and pro football in the UFL, the old XFL and Canada's CFL."
sidebar_label: Other ESPN leagues
sidebar_position: 14
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/15_other_espn_leagues_intro.ipynb
---

# ⚾ College baseball, softball and spring football

> This page is the executed notebook [`15_other_espn_leagues_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/15_other_espn_leagues_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/15_other_espn_leagues_intro.ipynb) to run it yourself.

ESPN covers more leagues than the big ones. This page tours seven of them: college baseball and softball, men's and women's
college hockey, and pro football in the UFL, the old XFL and Canada's CFL. No key needed.

They all share one set of function names, so what you learn on one league works on the next. The page ends with a
[recipe](#recipe-when-is-a-lead-safe): six games to stream, one crew, and a rule for when to leave a blowout.

## Setup

```sh
pip install sportsdataverse matplotlib
```

Every league is a module with the same functions. Put the league's short name where it says `{lg}`:

| You want | Use | Example |
|---|---|---|
| Games on a day | `espn_{lg}_scoreboard` | [`espn_college_baseball_scoreboard`](../college_baseball/reference/site/other.md#espn_college_baseball_scoreboard) |
| Polls | `espn_{lg}_rankings` | [`espn_college_softball_rankings`](../college_softball/reference/site/other.md#espn_college_softball_rankings) |
| Standings | `espn_{lg}_standings` | [`espn_ufl_standings`](../ufl/reference/site/other.md#espn_ufl_standings) |
| Teams and their ids | `espn_{lg}_teams_site` | [`espn_cfl_teams_site`](../cfl/reference/site/team.md#espn_cfl_teams_site) |
| One team's games | `espn_{lg}_team_schedule` | [`espn_ufl_team_schedule`](../ufl/reference/site/team.md#espn_ufl_team_schedule) |
| One team's players today | `espn_{lg}_team_roster` | [`espn_mch_team_roster`](../mch/reference/site/team.md#espn_mch_team_roster) |
| News | `espn_{lg}_news` | [`espn_ufl_news`](../ufl/reference/site/other.md#espn_ufl_news) |

Baseball and softball live in `sportsdataverse.baseball`, the UFL, XFL and CFL in `sportsdataverse.football`, and college hockey
in `sportsdataverse.hockey` as `mch` (men) and `wch` (women).


```python
import datetime as dt
from concurrent.futures import ThreadPoolExecutor

import matplotlib.pyplot as plt
import polars as pl
from sportsdataverse.baseball import college_baseball, college_softball
from sportsdataverse.football import cfl, ufl, xfl
from sportsdataverse.hockey import mch, wch

SEASON = 2026
```

## College baseball

A scoreboard takes one day, written as `YYYYMMDD`. The night Oklahoma won the 2026 College World Series:


```python
score = ["away_display_name", "away_score", "home_display_name", "home_score"]
college_baseball.espn_college_baseball_scoreboard(dates="20260622").select("note", *score)
```




    shape: (1, 5)
    ┌─────────────────────┬───────────────────┬────────────┬──────────────────────────┬────────────┐
    │ note                ┆ away_display_name ┆ away_score ┆ home_display_name        ┆ home_score │
    │ ---                 ┆ ---               ┆ ---        ┆ ---                      ┆ ---        │
    │ str                 ┆ str               ┆ str        ┆ str                      ┆ str        │
    ╞═════════════════════╪═══════════════════╪════════════╪══════════════════════════╪════════════╡
    │ Men's College World ┆ Oklahoma Sooners  ┆ 13         ┆ North Carolina Tar Heels ┆ 2          │
    │ Series Cha…         ┆                   ┆            ┆                          ┆            │
    └─────────────────────┴───────────────────┴────────────┴──────────────────────────┴────────────┘



Rankings are the latest poll. Teams that got votes but no ranking have an empty `rank`, so drop those:


```python
poll = ["poll_date", "rank", "team_location", "team_name", "record_summary"]
college_baseball.espn_college_baseball_rankings().drop_nulls("rank").sort("rank").select(
    pl.col("poll_date").str.slice(0, 10), *poll[1:]
).head()
```




    shape: (5, 5)
    ┌────────────┬──────┬────────────────┬────────────────┬────────────────┐
    │ poll_date  ┆ rank ┆ team_location  ┆ team_name      ┆ record_summary │
    │ ---        ┆ ---  ┆ ---            ┆ ---            ┆ ---            │
    │ str        ┆ i64  ┆ str            ┆ str            ┆ str            │
    ╞════════════╪══════╪════════════════╪════════════════╪════════════════╡
    │ 2026-06-23 ┆ 1    ┆ Oklahoma       ┆ Sooners        ┆ 43-23          │
    │ 2026-05-25 ┆ 1    ┆ UCLA           ┆ Bruins         ┆ 0-0            │
    │ 2026-06-23 ┆ 2    ┆ North Carolina ┆ Tar Heels      ┆ 54-14-1        │
    │ 2026-05-25 ┆ 2    ┆ Georgia Tech   ┆ Yellow Jackets ┆ 0-0            │
    │ 2026-06-23 ┆ 3    ┆ Georgia        ┆ Bulldogs       ┆ 53-14          │
    └────────────┴──────┴────────────────┴────────────────┴────────────────┘



And standings carry runs for and against. ESPN calls runs points here, as it does in every sport:


```python
table = college_baseball.espn_college_baseball_standings(season=SEASON)
table.sort("wins", "win_percent", descending=True).select(
    "team_display_name", "wins", "losses", runs="points_for", allowed="points_against"
).head()
```




    shape: (5, 5)
    ┌──────────────────────────────┬──────┬────────┬───────┬─────────┐
    │ team_display_name            ┆ wins ┆ losses ┆ runs  ┆ allowed │
    │ ---                          ┆ ---  ┆ ---    ┆ ---   ┆ ---     │
    │ str                          ┆ f64  ┆ f64    ┆ f64   ┆ f64     │
    ╞══════════════════════════════╪══════╪════════╪═══════╪═════════╡
    │ UCLA Bruins                  ┆ 51.0 ┆ 6.0    ┆ 463.0 ┆ 214.0   │
    │ Georgia Tech Yellow Jackets  ┆ 48.0 ┆ 9.0    ┆ 616.0 ┆ 273.0   │
    │ Georgia Bulldogs             ┆ 46.0 ┆ 12.0   ┆ 541.0 ┆ 291.0   │
    │ Jacksonville State Gamecocks ┆ 46.0 ┆ 13.0   ┆ 431.0 ┆ 247.0   │
    │ North Carolina Tar Heels     ┆ 45.0 ┆ 11.0   ┆ 479.0 ┆ 240.0   │
    └──────────────────────────────┴──────┴────────┴───────┴─────────┘



Anything about one team starts with its id. Find it by name, then ask for the schedule:


```python
teams = college_baseball.espn_college_baseball_teams_site(limit=1000)
teams.filter(pl.col("team_location") == "Texas").select("team_id", "team_display_name", "team_abbreviation")
```




    shape: (1, 3)
    ┌─────────┬───────────────────┬───────────────────┐
    │ team_id ┆ team_display_name ┆ team_abbreviation │
    │ ---     ┆ ---               ┆ ---               │
    │ i64     ┆ str               ┆ str               │
    ╞═════════╪═══════════════════╪═══════════════════╡
    │ 126     ┆ Texas Longhorns   ┆ TEX               │
    └─────────┴───────────────────┴───────────────────┘




```python
college_baseball.espn_college_baseball_team_schedule(team_id=126, season=SEASON).select(
    pl.col("date").str.slice(0, 10), "name"
).tail()
```




    shape: (5, 2)
    ┌────────────┬─────────────────────────────────┐
    │ date       ┆ name                            │
    │ ---        ┆ ---                             │
    │ str        ┆ str                             │
    ╞════════════╪═════════════════════════════════╡
    │ 2026-05-16 ┆ Missouri Tigers at Texas Longh… │
    │ 2026-05-22 ┆ Arkansas Razorbacks at Texas L… │
    │ 2026-05-29 ┆ Holy Cross Crusaders at Texas … │
    │ 2026-05-30 ┆ Texas Longhorns at Tarleton St… │
    │ 2026-05-31 ┆ Texas Longhorns at UC Santa Ba… │
    └────────────┴─────────────────────────────────┘



Pitch-by-pitch isn't on ESPN for most college games. The [college baseball pages](../college_baseball/index.md) also cover the
NCAA's own play-by-play.

## College softball


```python
college_softball.espn_college_softball_rankings().drop_nulls("rank").sort("rank").select(
    pl.col("poll_date").str.slice(0, 10), *poll[1:]
).head()
```




    shape: (5, 5)
    ┌────────────┬──────┬───────────────┬──────────────┬────────────────┐
    │ poll_date  ┆ rank ┆ team_location ┆ team_name    ┆ record_summary │
    │ ---        ┆ ---  ┆ ---           ┆ ---          ┆ ---            │
    │ str        ┆ i64  ┆ str           ┆ str          ┆ str            │
    ╞════════════╪══════╪═══════════════╪══════════════╪════════════════╡
    │ 2026-06-09 ┆ 1    ┆ Texas         ┆ Longhorns    ┆ 53-12          │
    │ 2026-05-14 ┆ 1    ┆ Alabama       ┆ Crimson Tide ┆ 0-0            │
    │ 2026-06-09 ┆ 2    ┆ Texas Tech    ┆ Red Raiders  ┆ 61-10          │
    │ 2026-05-14 ┆ 2    ┆ Texas         ┆ Longhorns    ┆ 0-0            │
    │ 2026-06-09 ┆ 3    ┆ Alabama       ┆ Crimson Tide ┆ 56-9           │
    └────────────┴──────┴───────────────┴──────────────┴────────────────┘



ESPN dates a game by the day it starts in the eastern United States. The night Texas won the 2026 title was June 4 there:


```python
college_softball.espn_college_softball_scoreboard(dates="20260604").select("note", *score)
```




    shape: (1, 5)
    ┌───────────────────────┬───────────────────┬────────────┬────────────────────────┬────────────┐
    │ note                  ┆ away_display_name ┆ away_score ┆ home_display_name      ┆ home_score │
    │ ---                   ┆ ---               ┆ ---        ┆ ---                    ┆ ---        │
    │ str                   ┆ str               ┆ str        ┆ str                    ┆ str        │
    ╞═══════════════════════╪═══════════════════╪════════════╪════════════════════════╪════════════╡
    │ Women's College World ┆ Texas Longhorns   ┆ 4          ┆ Texas Tech Red Raiders ┆ 1          │
    │ Series C…             ┆                   ┆            ┆                        ┆            │
    └───────────────────────┴───────────────────┴────────────┴────────────────────────┴────────────┘



## College hockey

The men's and women's polls side by side:


```python
men, women = (
    league.drop_nulls("rank")
    .sort("rank")
    .select("rank", pl.col("team_location").alias(name), pl.col("record_summary").alias(f"{name}_record"))
    .head()
    for league, name in [(mch.espn_mch_rankings(), "men"), (wch.espn_wch_rankings(), "women")]
)
men.join(women, on="rank")
```




    shape: (5, 5)
    ┌──────┬──────────────────┬────────────┬──────────────┬──────────────┐
    │ rank ┆ men              ┆ men_record ┆ women        ┆ women_record │
    │ ---  ┆ ---              ┆ ---        ┆ ---          ┆ ---          │
    │ i64  ┆ str              ┆ str        ┆ str          ┆ str          │
    ╞══════╪══════════════════╪════════════╪══════════════╪══════════════╡
    │ 1    ┆ Providence       ┆ 14-2       ┆ Ohio State   ┆ 17-1         │
    │ 2    ┆ Wisconsin        ┆ 14-2-2     ┆ Wisconsin    ┆ 18-2         │
    │ 3    ┆ Michigan         ┆ 13-4       ┆ Clarkson     ┆ 19-3         │
    │ 4    ┆ Minnesota Duluth ┆ 13-4-3     ┆ Minnesota    ┆ 16-4         │
    │ 5    ┆ Dartmouth        ┆ 10-1-1     ┆ Northeastern ┆ 15-2-2       │
    └──────┴──────────────────┴────────────┴──────────────┴──────────────┘



A roster is always the current one. Boston University is team 104:


```python
mch.espn_mch_team_roster(team_id=104).select("jersey", "full_name", "position_name", "display_height").head()
```




    shape: (5, 4)
    ┌────────┬─────────────────┬───────────────┬────────────────┐
    │ jersey ┆ full_name       ┆ position_name ┆ display_height │
    │ ---    ┆ ---             ┆ ---           ┆ ---            │
    │ str    ┆ str             ┆ str           ┆ str            │
    ╞════════╪═════════════════╪═══════════════╪════════════════╡
    │ 3      ┆ Tristan Amonte  ┆ Forward       ┆ 6' 0"          │
    │ 11     ┆ Kamil Bednarik  ┆ Forward       ┆ 6' 1"          │
    │ 62     ┆ Mathieu Caron   ┆ Goaltender    ┆ 6' 0"          │
    │ 22     ┆ Aiden Celebrini ┆ Defense       ┆ 6' 1"          │
    │ 10     ┆ Brehdan Engum   ┆ Defense       ┆ 6' 3"          │
    └────────┴─────────────────┴───────────────┴────────────────┘



Standings and championship games are on the [European and college hockey tour](17_european_college_hockey_intro.md).

## Spring football

The UFL plays from March to June. It is the one league here that takes a whole month at once. June 2026 was the playoffs and the
final:


```python
ufl.espn_ufl_scoreboard(dates="202606").select(pl.col("date").str.slice(0, 10), *score)
```




    shape: (3, 5)
    ┌────────────┬───────────────────┬────────────┬───────────────────────┬────────────┐
    │ date       ┆ away_display_name ┆ away_score ┆ home_display_name     ┆ home_score │
    │ ---        ┆ ---               ┆ ---        ┆ ---                   ┆ ---        │
    │ str        ┆ str               ┆ str        ┆ str                   ┆ str        │
    ╞════════════╪═══════════════════╪════════════╪═══════════════════════╪════════════╡
    │ 2026-06-07 ┆ DC Defenders      ┆ 28         ┆ Orlando Storm         ┆ 22         │
    │ 2026-06-07 ┆ Louisville Kings  ┆ 29         ┆ St. Louis Battlehawks ┆ 20         │
    │ 2026-06-13 ┆ DC Defenders      ┆ 20         ┆ Louisville Kings      ┆ 27         │
    └────────────┴───────────────────┴────────────┴───────────────────────┴────────────┘




```python
ufl.espn_ufl_standings(season=SEASON).sort("wins", descending=True).select(
    "team_display_name", "wins", "losses", "points_for", "points_against"
)
```




    shape: (8, 5)
    ┌───────────────────────┬──────┬────────┬────────────┬────────────────┐
    │ team_display_name     ┆ wins ┆ losses ┆ points_for ┆ points_against │
    │ ---                   ┆ ---  ┆ ---    ┆ ---        ┆ ---            │
    │ str                   ┆ f64  ┆ f64    ┆ f64        ┆ f64            │
    ╞═══════════════════════╪══════╪════════╪════════════╪════════════════╡
    │ Orlando Storm         ┆ 8.0  ┆ 2.0    ┆ 232.0      ┆ 186.0          │
    │ St. Louis Battlehawks ┆ 6.0  ┆ 4.0    ┆ 212.0      ┆ 197.0          │
    │ Louisville Kings      ┆ 6.0  ┆ 4.0    ┆ 265.0      ┆ 219.0          │
    │ DC Defenders          ┆ 5.0  ┆ 5.0    ┆ 281.0      ┆ 224.0          │
    │ Houston Gamblers      ┆ 4.0  ┆ 6.0    ┆ 189.0      ┆ 236.0          │
    │ Birmingham Stallions  ┆ 4.0  ┆ 6.0    ┆ 190.0      ┆ 229.0          │
    │ Dallas Renegades      ┆ 4.0  ┆ 6.0    ┆ 224.0      ┆ 259.0          │
    │ Columbus Aviators     ┆ 3.0  ┆ 7.0    ┆ 216.0      ┆ 259.0          │
    └───────────────────────┴──────┴────────┴────────────┴────────────────┘



St. Louis is team 112651:


```python
ufl.espn_ufl_team_schedule(team_id=112651, season=SEASON).select(
    pl.col("date").str.slice(0, 10), "week_text", "name"
).head()
```




    shape: (5, 3)
    ┌────────────┬───────────┬─────────────────────────────────┐
    │ date       ┆ week_text ┆ name                            │
    │ ---        ┆ ---       ┆ ---                             │
    │ str        ┆ str       ┆ str                             │
    ╞════════════╪═══════════╪═════════════════════════════════╡
    │ 2026-03-28 ┆ Week 1    ┆ DC Defenders at St. Louis Batt… │
    │ 2026-04-08 ┆ Week 2    ┆ St. Louis Battlehawks at Dalla… │
    │ 2026-04-12 ┆ Week 3    ┆ Birmingham Stallions at St. Lo… │
    │ 2026-04-18 ┆ Week 4    ┆ St. Louis Battlehawks at DC De… │
    │ 2026-04-25 ┆ Week 5    ┆ St. Louis Battlehawks at Orlan… │
    └────────────┴───────────┴─────────────────────────────────┘



The XFL merged into the UFL after 2023, and its games are still there. Its last final:


```python
xfl.espn_xfl_scoreboard(dates="20230513").select(pl.col("date").str.slice(0, 10), *score)
```




    shape: (1, 5)
    ┌────────────┬─────────────────────┬────────────┬───────────────────┬────────────┐
    │ date       ┆ away_display_name   ┆ away_score ┆ home_display_name ┆ home_score │
    │ ---        ┆ ---                 ┆ ---        ┆ ---               ┆ ---        │
    │ str        ┆ str                 ┆ str        ┆ str               ┆ str        │
    ╞════════════╪═════════════════════╪════════════╪═══════════════════╪════════════╡
    │ 2023-05-14 ┆ Arlington Renegades ┆ 35         ┆ D.C. Defenders    ┆ 26         │
    └────────────┴─────────────────────┴────────────┴───────────────────┴────────────┘



For the CFL, ESPN lists the nine teams but returns no games or standings, so this is as far as it goes:


```python
cfl.espn_cfl_teams_site().select("team_id", "team_display_name", "team_abbreviation")
```




    shape: (9, 3)
    ┌─────────┬──────────────────────────┬───────────────────┐
    │ team_id ┆ team_display_name        ┆ team_abbreviation │
    │ ---     ┆ ---                      ┆ ---               │
    │ i64     ┆ str                      ┆ str               │
    ╞═════════╪══════════════════════════╪═══════════════════╡
    │ 79      ┆ BC Lions                 ┆ BCL               │
    │ 80      ┆ Calgary Stampeders       ┆ CSP               │
    │ 81      ┆ Edmonton Elks            ┆ EES               │
    │ 82      ┆ Hamilton Tiger-Cats      ┆ HTC               │
    │ 83      ┆ Montreal Alouettes       ┆ MTA               │
    │ 87      ┆ Ottawa Red Blacks        ┆ ORB               │
    │ 84      ┆ Saskatchewan Roughriders ┆ SRR               │
    │ 85      ┆ Toronto Argonauts        ┆ TAT               │
    │ 86      ┆ Winnipeg Blue Bombers    ┆ WBB               │
    └─────────┴──────────────────────────┴───────────────────┘



ESPN has no play-by-play for the UFL either.

## Any league, today

Because the names match, one loop asks every league what is on:


```python
today = f"{dt.datetime.now(dt.timezone(dt.timedelta(hours=-5))):%Y%m%d}"
boards = {
    "college baseball": college_baseball.espn_college_baseball_scoreboard,
    "college softball": college_softball.espn_college_softball_scoreboard,
    "men's college hockey": mch.espn_mch_scoreboard,
    "women's college hockey": wch.espn_wch_scoreboard,
    "UFL": ufl.espn_ufl_scoreboard,
}
pl.DataFrame({"league": list(boards), "games_today": [len(board(dates=today)) for board in boards.values()]})
```




    shape: (5, 2)
    ┌────────────────────────┬─────────────┐
    │ league                 ┆ games_today │
    │ ---                    ┆ ---         │
    │ str                    ┆ i64         │
    ╞════════════════════════╪═════════════╡
    │ college baseball       ┆ 0           │
    │ college softball       ┆ 0           │
    │ men's college hockey   ┆ 0           │
    │ women's college hockey ┆ 0           │
    │ UFL                    ┆ 0           │
    └────────────────────────┴─────────────┘



And the news works the same way:


```python
ufl.espn_ufl_news().select(pl.col("published").str.slice(0, 10), "headline").head(3)
```




    shape: (3, 2)
    ┌────────────┬─────────────────────────────────┐
    │ published  ┆ headline                        │
    │ ---        ┆ ---                             │
    │ str        ┆ str                             │
    ╞════════════╪═════════════════════════════════╡
    │ 2026-11-19 ┆ Former Vandy QB, Heisman Troph… │
    │ 2026-09-23 ┆ UFL moving to Rhode Island, Co… │
    │ 2026-06-13 ┆ Challenges remain, but UFL tou… │
    └────────────┴─────────────────────────────────┘



## Recipe: when is a lead safe?

**The brief:** you run a small streaming crew for a college conference. Six baseball games start on Saturday afternoon, and you
have one good camera team. Once a game is decided, you want to move them to a closer one. Move too early and you miss the
comeback everybody talks about. When is a lead safe?

### 1. Get the data

The scoreboard has the runs of every inning, for the games that report them. They sit deeper than the table goes, so ask for the
raw answer with `return_parsed=False`. One request per day, four at a time:


```python
def innings(scoreboard, first_day, last_day):
    days = [first_day + dt.timedelta(days=n) for n in range((last_day - first_day).days + 1)]

    def one_day(day):
        found = []
        for event in scoreboard(dates=f"{day:%Y%m%d}", limit=300, return_parsed=False).get("events", []):
            game = event["competitions"][0]
            sides = {side["homeAway"]: side for side in game["competitors"]}
            runs = {
                name: [int(inning.get("value") or 0) for inning in side.get("linescores", [])]
                for name, side in sides.items()
            }
            finals = {name: int(side.get("score") or 0) for name, side in sides.items()}
            complete = all(runs[name] and sum(runs[name]) == finals[name] for name in finals)
            if game["status"]["type"]["name"] == "STATUS_FINAL" and complete and finals["home"] != finals["away"]:
                found.append({"game_id": event["id"], "date": day, "home": runs["home"], "away": runs["away"]})
        return found

    with ThreadPoolExecutor(4) as pool:
        return [game for day in pool.map(one_day, days) for game in day]


baseball = innings(college_baseball.espn_college_baseball_scoreboard, dt.date(2026, 2, 13), dt.date(2026, 6, 22))
print(len(baseball), "baseball games with a full line score")
```

    1392 baseball games with a full line score


### 2. Look at the score after every inning

One row per game and inning: who was ahead, by how much, and whether they still won.


```python
def leads(games, length):
    rows = []
    for game in games:
        home_won = sum(game["home"]) > sum(game["away"])
        for inning in range(1, min(length, len(game["home"]) + 1)):
            margin = sum(game["home"][:inning]) - sum(game["away"][:inning])
            if margin:
                rows.append((game["game_id"], game["date"], inning, abs(margin), (margin > 0) == home_won))
    return pl.DataFrame(rows, schema=["game_id", "date", "inning", "lead", "held"], orient="row")


spring = leads(baseball, length=9)
spring.head(4)
```




    shape: (4, 5)
    ┌───────────┬────────────┬────────┬──────┬───────┐
    │ game_id   ┆ date       ┆ inning ┆ lead ┆ held  │
    │ ---       ┆ ---        ┆ ---    ┆ ---  ┆ ---   │
    │ str       ┆ date       ┆ i64    ┆ i64  ┆ bool  │
    ╞═══════════╪════════════╪════════╪══════╪═══════╡
    │ 401852666 ┆ 2026-02-13 ┆ 2      ┆ 2    ┆ false │
    │ 401852666 ┆ 2026-02-13 ┆ 4      ┆ 5    ┆ true  │
    │ 401852666 ┆ 2026-02-13 ┆ 5      ┆ 5    ┆ true  │
    │ 401852666 ┆ 2026-02-13 ┆ 6      ┆ 5    ┆ true  │
    └───────────┴────────────┴────────┴──────┴───────┘



### 3. How often does the other team come back?

Use the games up to the end of April to find the rule, and keep the rest of the season to test it.


```python
split = dt.date(2026, 5, 1)
lost = (
    spring.filter(pl.col("date") < split)
    .with_columns(pl.col("lead").clip(upper_bound=8))
    .group_by("lead", "inning")
    .agg(comeback=(100 * (1 - pl.col("held").mean())).round(0))
    .pivot("inning", index="lead", values="comeback", sort_columns=True)
    .sort("lead")
)
lost
```




    shape: (8, 9)
    ┌──────┬──────┬──────┬──────┬───┬──────┬──────┬──────┬──────┐
    │ lead ┆ 1    ┆ 2    ┆ 3    ┆ … ┆ 5    ┆ 6    ┆ 7    ┆ 8    │
    │ ---  ┆ ---  ┆ ---  ┆ ---  ┆   ┆ ---  ┆ ---  ┆ ---  ┆ ---  │
    │ i64  ┆ f64  ┆ f64  ┆ f64  ┆   ┆ f64  ┆ f64  ┆ f64  ┆ f64  │
    ╞══════╪══════╪══════╪══════╪═══╪══════╪══════╪══════╪══════╡
    │ 1    ┆ 38.0 ┆ 33.0 ┆ 37.0 ┆ … ┆ 33.0 ┆ 31.0 ┆ 25.0 ┆ 19.0 │
    │ 2    ┆ 31.0 ┆ 28.0 ┆ 22.0 ┆ … ┆ 20.0 ┆ 13.0 ┆ 12.0 ┆ 6.0  │
    │ 3    ┆ 17.0 ┆ 16.0 ┆ 6.0  ┆ … ┆ 15.0 ┆ 3.0  ┆ 10.0 ┆ 2.0  │
    │ 4    ┆ 0.0  ┆ 11.0 ┆ 10.0 ┆ … ┆ 7.0  ┆ 6.0  ┆ 2.0  ┆ 0.0  │
    │ 5    ┆ 0.0  ┆ 9.0  ┆ 12.0 ┆ … ┆ 6.0  ┆ 4.0  ┆ 0.0  ┆ 2.0  │
    │ 6    ┆ 0.0  ┆ 0.0  ┆ 6.0  ┆ … ┆ 0.0  ┆ 3.0  ┆ 0.0  ┆ 0.0  │
    │ 7    ┆ null ┆ 0.0  ┆ 0.0  ┆ … ┆ 0.0  ┆ 0.0  ┆ 0.0  ┆ 0.0  │
    │ 8    ┆ 0.0  ┆ 0.0  ┆ 0.0  ┆ … ┆ 0.0  ┆ 0.0  ┆ 0.0  ┆ 0.0  │
    └──────┴──────┴──────┴──────┴───┴──────┴──────┴──────┴──────┘



Read down a column: with a one-run lead after the first inning, about four games in ten still flip. The interesting line runs
diagonally. As innings run out, a smaller lead does the job. In short:

> **Leave when the lead is at least the number of innings left, plus two.**

Three runs after the eighth, four after the seventh, five after the sixth, and so on.

### 4. Test it on games the rule has never seen

The rival is a rule people use without thinking: five runs is safe. For each rule, take the first inning when it says go, and see
if you missed a comeback.


```python
def first_call(table, length, says_go):
    return (
        table.filter(says_go(pl.col("lead"), length - pl.col("inning")))
        .sort("game_id", "inning")
        .unique("game_id", keep="first")
    )


rules = {"innings left + 2": lambda lead, left: lead >= left + 2, "five runs": lambda lead, left: lead >= 5}


def report(table, length):
    rows = []
    for name, rule in rules.items():
        calls = first_call(table, length, rule)
        rows.append(
            {
                "rule": name,
                "games": table["game_id"].n_unique(),
                "times_you_left": len(calls),
                "comebacks_missed": int((~calls["held"]).sum()),
                "missed_percent": round(100 * (1 - calls["held"].mean()), 1),
                "innings_left": round((length - calls["inning"]).mean(), 1),
            }
        )
    return pl.DataFrame(rows)


report(spring.filter(pl.col("date") >= split), length=9)
```




    shape: (2, 6)
    ┌──────────────────┬───────┬────────────────┬──────────────────┬────────────────┬──────────────┐
    │ rule             ┆ games ┆ times_you_left ┆ comebacks_missed ┆ missed_percent ┆ innings_left │
    │ ---              ┆ ---   ┆ ---            ┆ ---              ┆ ---            ┆ ---          │
    │ str              ┆ i64   ┆ i64            ┆ i64              ┆ f64            ┆ f64          │
    ╞══════════════════╪═══════╪════════════════╪══════════════════╪════════════════╪══════════════╡
    │ innings left + 2 ┆ 901   ┆ 631            ┆ 11               ┆ 1.7            ┆ 2.9          │
    │ five runs        ┆ 901   ┆ 491            ┆ 20               ┆ 4.1            ┆ 4.5          │
    └──────────────────┴───────┴────────────────┴──────────────────┴────────────────┴──────────────┘



Softball is the harder test. It is another sport with seven innings, and the rule was not made for it:


```python
softball = innings(college_softball.espn_college_softball_scoreboard, dt.date(2026, 2, 5), dt.date(2026, 6, 5))
report(leads(softball, length=7), length=7)
```




    shape: (2, 6)
    ┌──────────────────┬───────┬────────────────┬──────────────────┬────────────────┬──────────────┐
    │ rule             ┆ games ┆ times_you_left ┆ comebacks_missed ┆ missed_percent ┆ innings_left │
    │ ---              ┆ ---   ┆ ---            ┆ ---              ┆ ---            ┆ ---          │
    │ str              ┆ i64   ┆ i64            ┆ i64              ┆ f64            ┆ f64          │
    ╞══════════════════╪═══════╪════════════════╪══════════════════╪════════════════╪══════════════╡
    │ innings left + 2 ┆ 622   ┆ 444            ┆ 9                ┆ 2.0            ┆ 2.5          │
    │ five runs        ┆ 622   ┆ 351            ┆ 8                ┆ 2.3            ┆ 3.2          │
    └──────────────────┴───────┴────────────────┴──────────────────┴────────────────┴──────────────┘



### 5. The chart


```python
grid = (
    spring.with_columns(pl.col("lead").clip(upper_bound=9))
    .group_by("lead", "inning")
    .agg(comeback=100 * (1 - pl.col("held").mean()))
    .pivot("inning", index="lead", values="comeback", sort_columns=True)
    .sort("lead")
    .drop("lead")
    .to_numpy()
)
fig, ax = plt.subplots(figsize=(8, 5))
ax.imshow(grid, cmap="Oranges", vmin=0, vmax=45, origin="lower", aspect="auto")
for (lead, inning), chance in [((i, j), grid[i, j]) for i in range(9) for j in range(8)]:
    ax.text(inning, lead, f"{chance:.0f}%", ha="center", va="center", color="white" if chance > 28 else "#3a2a1c")
edge = [9 - inning + 2 - 1.5 for inning in range(1, 9)]
ax.stairs(edge, [n - 0.5 for n in range(9)], baseline=None, color="#1b4f8f", linewidth=3)
ax.text(5, 7.5, "safe to leave", color="#1b4f8f", weight="bold", ha="center", va="center")
ax.set_ylim(-0.5, 8.5)
ax.set_xticks(range(8), range(1, 9))
ax.set_yticks(range(9), [*range(1, 9), "9+"])
ax.set_xlabel("after inning")
ax.set_ylabel("lead in runs")
ax.set_title(
    "A lead is safe at innings left plus two\nHow often the trailing team came back, college baseball 2026",
    loc="left",
    weight="bold",
)
ax.spines[:].set_visible(False)
plt.show()
```



![png](15_other_espn_leagues_intro_files/15_other_espn_leagues_intro_45_0.png)



**The answer:** a lead is safe when it is at least the innings left plus two. In May and June, that rule released the crew in 631 of
901 games, with about three innings to go, and missed 11 comebacks. That is one in 57. The five-run habit missed one in 25,
because five runs after the second inning is nothing special. It also made you wait in close late games: three runs with one inning
left is safe, and five runs never says so.

On a Saturday with six games, expect to leave about four of them early, and to regret it about once in 14 Saturdays. In softball the
two rules miss about as often, but the new one makes the call in more games.

Two cautions. ESPN has inning scores for only about a quarter of the season's games, mostly the ones on television, so
smaller conferences may swing more. And the rule only looks at the score: with the bases loaded, wait for the inning to end. To
check it on your own league, pass another league's scoreboard to `innings()` and its length to `leads()`.

## Where to next

- The NCAA's own play-by-play and run expectancy for [college baseball](../college_baseball/index.md) and
  [college softball](../college_softball/index.md).
- More hockey in the [European and college hockey tour](17_european_college_hockey_intro.md), and college football in
  [its own tour](02_cfb_intro.md).
- [Golf](23_golf_intro.md) and [lacrosse](24_lacrosse_intro.md) have tours too.
- The same ESPN functions for [soccer](13_soccer_intro.md) and [cricket](14_cricket_intro.md).
- How the shared functions are made: [the code generator](../architecture/codegen.md).
