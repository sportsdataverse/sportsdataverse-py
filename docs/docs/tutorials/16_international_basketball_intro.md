---
title: International basketball tutorial
description: "The NBA is one league. This page covers four others: the EuroLeague, Super League Basketball in Britain, the NBL in Australia and Spain's Liga Endesa."
sidebar_label: International basketball
sidebar_position: 16
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/16_international_basketball_intro.ipynb
---

# 🏀 EuroLeague, British, Australian and Spanish basketball

> This page is the executed notebook [`16_international_basketball_intro.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/16_international_basketball_intro.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/16_international_basketball_intro.ipynb) to run it yourself.

The NBA is one league. This page covers four others: the EuroLeague, Super League Basketball in Britain, the NBL in Australia and
Spain's Liga Endesa. No key needed, and the same package covers dozens more. Run it on your own computer: the site behind the British
games refuses most cloud servers. On a server, set `GENIUS_PROXY`.

It ends with a [recipe](#recipe-how-much-can-you-lose-by) for a question every European coach has faced: you are losing on the
road, the game is gone, and every point still matters. How much can you lose by and still win the pair of games at home?

## Setup

```sh
pip install "sportsdataverse[sdvplot,sportypy]"
```

The two extras are only for the shot chart: [sdvplot](https://sdvplot.sportsdataverse.org/) and the court it draws on.

| You want | Use |
|---|---|
| EuroLeague and EuroCup games | [`euroleague_games`](../euroleague/reference/euroleague/other.md#euroleague_games) |
| The EuroLeague table after any round | [`euroleague_standings`](../euroleague/reference/euroleague/other.md#euroleague_standings) |
| Every shot of a EuroLeague game | [`euroleague_game_points`](../euroleague/reference/euroleague/game.md#euroleague_game_points) |
| British games, box scores and shots | [`slb_schedule`](../genius/reference/additional/genius-sports-livestats-7.md#slb_schedule), [`slb_player_box`](../genius/reference/additional/genius-sports-livestats-7.md#slb_player_box), [`slb_shots`](../genius/reference/additional/genius-sports-livestats-7.md#slb_shots) |
| The Australian table and games | [`nbl_rosetta_standings`](../nbl_au/reference/nbl_rosetta/other.md#nbl_rosetta_standings), [`nbl_rosetta_matches`](../nbl_au/reference/nbl_rosetta/other.md#nbl_rosetta_matches) |
| The Spanish table and games | [`acb_standings`](../acb/reference/acb/other.md#acb_standings), [`acb_calendar`](../acb/reference/acb/other-2.md#acb_calendar) |

**Watch the season.** The EuroLeague names a season by the year it starts, so 2025-26 is `E2025`. The other three use the year it
ends, so the same season is `2026`.


```python
import matplotlib.pyplot as plt
import polars as pl
import sdvplot
from sportsdataverse.basketball import acb, genius, nbl_au
from sportsdataverse.basketball import euroleague as el

SEASON = 2026
EUROLEAGUE_SEASON = f"E{SEASON - 1}"
```

## EuroLeague

One request returns a whole season of games. Swap the `E` for a `U` to get the EuroCup. The Final Four of 2025-26:


```python
games = el.euroleague_games("E", EUROLEAGUE_SEASON)
games.filter(pl.col("phase_type_code") == "FF").sort("utc_date").select(
    pl.col("utc_date").str.slice(0, 10).alias("date"),
    "game_code",
    "local_club_name",
    "local_score",
    "road_club_name",
    "road_score",
)
```




    shape: (3, 6)
    ┌────────────┬───────────┬────────────────────┬─────────────┬─────────────────┬────────────┐
    │ date       ┆ game_code ┆ local_club_name    ┆ local_score ┆ road_club_name  ┆ road_score │
    │ ---        ┆ ---       ┆ ---                ┆ ---         ┆ ---             ┆ ---        │
    │ str        ┆ str       ┆ str                ┆ i64         ┆ str             ┆ i64        │
    ╞════════════╪═══════════╪════════════════════╪═════════════╪═════════════════╪════════════╡
    │ 2026-05-22 ┆ 404       ┆ Olympiacos Piraeus ┆ 79          ┆ Fenerbahce Beko ┆ 61         │
    │            ┆           ┆                    ┆             ┆ Istanbul        ┆            │
    │ 2026-05-22 ┆ 405       ┆ Valencia Basket    ┆ 90          ┆ Real Madrid     ┆ 105        │
    │ 2026-05-24 ┆ 406       ┆ Olympiacos Piraeus ┆ 92          ┆ Real Madrid     ┆ 85         │
    └────────────┴───────────┴────────────────────┴─────────────┴─────────────────┴────────────┘



EuroLeague dates (`utc_date`) are UTC. The table takes a round number, so you can see how it stood at any point. Round 38 was the last:


```python
table = el.euroleague_standings("E", EUROLEAGUE_SEASON, "38")
table.select(
    "position", "club_editorial_name", "games_won", "games_lost", "points_difference", "home_record", "away_record"
).head(10)
```




    shape: (10, 7)
    ┌──────────┬─────────────────┬───────────┬────────────┬────────────────┬─────────────┬─────────────┐
    │ position ┆ club_editorial_ ┆ games_won ┆ games_lost ┆ points_differe ┆ home_record ┆ away_record │
    │ ---      ┆ name            ┆ ---       ┆ ---        ┆ nce            ┆ ---         ┆ ---         │
    │ i64      ┆ ---             ┆ i64       ┆ i64        ┆ ---            ┆ str         ┆ str         │
    │          ┆ str             ┆           ┆            ┆ str            ┆             ┆             │
    ╞══════════╪═════════════════╪═══════════╪════════════╪════════════════╪═════════════╪═════════════╡
    │ 1        ┆ Olympiacos      ┆ 26        ┆ 12         ┆ +262           ┆ 16-3        ┆ 10-9        │
    │ 2        ┆ Valencia        ┆ 25        ┆ 13         ┆ +175           ┆ 16-3        ┆ 9-10        │
    │ 3        ┆ Real            ┆ 24        ┆ 14         ┆ +186           ┆ 18-1        ┆ 6-13        │
    │ 4        ┆ Fenerbahce      ┆ 24        ┆ 14         ┆ +53            ┆ 14-5        ┆ 10-9        │
    │ 5        ┆ Zalgiris        ┆ 23        ┆ 15         ┆ +179           ┆ 14-5        ┆ 9-10        │
    │ 6        ┆ Hapoel Tel Aviv ┆ 23        ┆ 15         ┆ +118           ┆ 13-6        ┆ 10-9        │
    │ 7        ┆ Panathinaikos   ┆ 22        ┆ 16         ┆ +86            ┆ 13-6        ┆ 9-10        │
    │ 8        ┆ Monaco          ┆ 22        ┆ 16         ┆ +135           ┆ 14-5        ┆ 8-11        │
    │ 9        ┆ Barcelona       ┆ 21        ┆ 17         ┆ +20            ┆ 12-7        ┆ 9-10        │
    │ 10       ┆ Crvena Zvezda   ┆ 21        ┆ 17         ┆ +42            ┆ 13-6        ┆ 8-11        │
    └──────────┴─────────────────┴───────────┴────────────┴────────────────┴─────────────┴─────────────┘



### A shot chart

[`euroleague_game_points`](../euroleague/reference/euroleague/game.md#euroleague_game_points) has a row for every shot and every free
throw that went in. This is the final, game 406. The coordinates are in centimeters from the basket, and
[`court_coords`](https://sdvplot.sportsdataverse.org/docs/reference/court_coords) turns them into the meters of the court:


```python
final = el.euroleague_game_points("406", EUROLEAGUE_SEASON)
shots = final.filter(pl.col("id_action").str.contains("FG")).with_columns(made=pl.col("points") > 0)
shots = sdvplot.court_coords(shots, x="coord_x", y="coord_y", provider="euroleague")

fig, axes = plt.subplots(1, 2, figsize=(10, 5.4))
for ax, (team, name, color) in zip(axes, [("OLY", "Olympiacos", "#d3122e"), ("MAD", "Real Madrid", "#4b2e83")]):
    mine = shots.filter(pl.col("team") == team)
    sdvplot.surface("fiba", ax=ax, display_range="defense")
    hit, miss = mine.filter(pl.col("made") == True), mine.filter(pl.col("made") == False)
    ax.scatter(miss["court_x"], miss["court_y"], s=38, facecolor="white", edgecolor=color, zorder=20)
    ax.scatter(hit["court_x"], hit["court_y"], s=38, color=color, zorder=21)
    ax.set_title(f"{name}: {len(hit)} of {len(mine)}", loc="left", weight="bold")
fig.suptitle("Every shot of the 2026 EuroLeague final (filled = made)", x=0.01, ha="left", weight="bold")
plt.tight_layout()
plt.show()
```



![png](16_international_basketball_intro_files/16_international_basketball_intro_8_0.png)



**One trap in this table:** the `fastbreak`, `second_chance` and `points_off_turnover` flags are only set on made shots and free throws. Use
them to count points. A shooting percentage made from them is always 100.

## Super League Basketball

British games come from Genius Sports, which runs the live stats for many leagues. The last games of the 2025-26 season:


```python
schedule = genius.slb_schedule(season=SEASON).filter(pl.col("status") == "COMPLETE")
schedule.select("match_id", "date_time", "home_team_name", "home_score", "away_team_name", "away_score").tail()
```




    shape: (5, 6)
    ┌──────────┬───────────────┬────────────────────┬────────────┬──────────────────┬────────────┐
    │ match_id ┆ date_time     ┆ home_team_name     ┆ home_score ┆ away_team_name   ┆ away_score │
    │ ---      ┆ ---           ┆ ---                ┆ ---        ┆ ---              ┆ ---        │
    │ i64      ┆ str           ┆ str                ┆ i64        ┆ str              ┆ i64        │
    ╞══════════╪═══════════════╪════════════════════╪════════════╪══════════════════╪════════════╡
    │ 2702674  ┆ Apr 24, 2026, ┆ Newcastle Eagles   ┆ 86         ┆ Leicester Riders ┆ 94         │
    │          ┆ 7:30 PM       ┆                    ┆            ┆                  ┆            │
    │ 2702676  ┆ Apr 25, 2026, ┆ Surrey 89ers       ┆ 62         ┆ London Lions     ┆ 86         │
    │          ┆ 6:00 PM       ┆                    ┆            ┆                  ┆            │
    │ 2702675  ┆ Apr 26, 2026, ┆ Bristol Flyers     ┆ 94         ┆ Newcastle Eagles ┆ 75         │
    │          ┆ 3:00 PM       ┆                    ┆            ┆                  ┆            │
    │ 2702677  ┆ Apr 26, 2026, ┆ B. Braun Sheffield ┆ 74         ┆ Manchester       ┆ 82         │
    │          ┆ 4:00 PM       ┆ Sharks             ┆            ┆ Basketball       ┆            │
    │ 2702678  ┆ Apr 26, 2026, ┆ Cheshire Phoenix   ┆ 98         ┆ Leicester Riders ┆ 77         │
    │          ┆ 5:30 PM       ┆                    ┆            ┆                  ┆            │
    └──────────┴───────────────┴────────────────────┴────────────┴──────────────────┴────────────┘



`date_time` is local time. Any `match_id` opens the box score:


```python
box = genius.slb_player_box(2702678)
box.sort("points", descending=True).select(
    "name",
    "minutes",
    "points",
    "rebounds_total",
    "assists",
    "field_goals_made",
    "field_goals_attempted",
    "plus_minus_points",
).head()
```




    shape: (5, 8)
    ┌─────────────┬─────────┬────────┬─────────────┬─────────┬─────────────┬─────────────┬─────────────┐
    │ name        ┆ minutes ┆ points ┆ rebounds_to ┆ assists ┆ field_goals ┆ field_goals ┆ plus_minus_ │
    │ ---         ┆ ---     ┆ ---    ┆ tal         ┆ ---     ┆ _made       ┆ _attempted  ┆ points      │
    │ str         ┆ str     ┆ i64    ┆ ---         ┆ i64     ┆ ---         ┆ ---         ┆ ---         │
    │             ┆         ┆        ┆ i64         ┆         ┆ i64         ┆ i64         ┆ i64         │
    ╞═════════════╪═════════╪════════╪═════════════╪═════════╪═════════════╪═════════════╪═════════════╡
    │ L. Rideau   ┆ 30:50   ┆ 18     ┆ 4           ┆ 7       ┆ 7           ┆ 12          ┆ 28          │
    │ S. White    ┆ 26:48   ┆ 18     ┆ 11          ┆ 3       ┆ 7           ┆ 14          ┆ 27          │
    │ F.          ┆ 32:48   ┆ 16     ┆ 14          ┆ 2       ┆ 6           ┆ 12          ┆ 20          │
    │ Policelli   ┆         ┆        ┆             ┆         ┆             ┆             ┆             │
    │ X. Bledson  ┆ 31:48   ┆ 16     ┆ 5           ┆ 1       ┆ 6           ┆ 15          ┆ -8          │
    │ T. Cameron  ┆ 19:45   ┆ 15     ┆ 4           ┆ 3       ┆ 6           ┆ 9           ┆ 28          │
    └─────────────┴─────────┴────────┴─────────────┴─────────┴─────────────┴─────────────┴─────────────┘



Genius gives no player id. `pno` only counts inside one game, so to add up a season match on name, team and shirt number.

And the shots, with where on the floor and what kind:


```python
genius.slb_shots(2702678).group_by("action_type", "sub_type").agg(shots=pl.len(), made=pl.col("result").sum()).sort(
    "shots", descending=True
).head(6)
```




    shape: (6, 4)
    ┌─────────────┬──────────────┬───────┬──────┐
    │ action_type ┆ sub_type     ┆ shots ┆ made │
    │ ---         ┆ ---          ┆ ---   ┆ ---  │
    │ str         ┆ str          ┆ u32   ┆ i64  │
    ╞═════════════╪══════════════╪═══════╪══════╡
    │ 3pt         ┆ jumpshot     ┆ 56    ┆ 20   │
    │ 2pt         ┆ jumpshot     ┆ 45    ┆ 9    │
    │ 2pt         ┆ layup        ┆ 37    ┆ 23   │
    │ 2pt         ┆ tipinlayup   ┆ 9     ┆ 6    │
    │ 2pt         ┆ dunk         ┆ 4     ┆ 3    │
    │ 2pt         ┆ reverselayup ┆ 3     ┆ 2    │
    └─────────────┴──────────────┴───────┴──────┘



The same six functions exist for 13 Genius leagues: `_competitions`, `_schedule`, `_team_box`, `_player_box`, `_pbp` and
`_shots`. Change `slb` to `wbbl` (British women), `esake` (Greece), `bal` (Africa) or `nznbl` (New Zealand). The last two play
inside one calendar year, so 2025 is `2025`. The [guide](../guides/families/international-basketball.md) lists all 13.

## NBL Australia


```python
nbl_au.nbl_rosetta_standings(SEASON).sort("position").select(
    "position", "team_name", "won", "lost", "points_for", "points_against", "streak"
)
```




    shape: (10, 7)
    ┌──────────┬──────────────────────────────┬─────┬──────┬────────────┬────────────────┬────────┐
    │ position ┆ team_name                    ┆ won ┆ lost ┆ points_for ┆ points_against ┆ streak │
    │ ---      ┆ ---                          ┆ --- ┆ ---  ┆ ---        ┆ ---            ┆ ---    │
    │ i64      ┆ str                          ┆ i64 ┆ i64  ┆ i64        ┆ i64            ┆ i64    │
    ╞══════════╪══════════════════════════════╪═════╪══════╪════════════╪════════════════╪════════╡
    │ 1        ┆ Sydney Kings                 ┆ 24  ┆ 9    ┆ 3276       ┆ 2879           ┆ 11     │
    │ 2        ┆ Adelaide 36ers               ┆ 23  ┆ 10   ┆ 3042       ┆ 2890           ┆ 0      │
    │ 3        ┆ South East Melbourne Phoenix ┆ 22  ┆ 11   ┆ 3324       ┆ 3061           ┆ 0      │
    │ 4        ┆ Perth Wildcats               ┆ 21  ┆ 12   ┆ 2996       ┆ 2840           ┆ 1      │
    │ 5        ┆ Melbourne United             ┆ 20  ┆ 13   ┆ 3041       ┆ 2905           ┆ 1      │
    │ 6        ┆ Tasmania JackJumpers         ┆ 14  ┆ 19   ┆ 2873       ┆ 2884           ┆ 0      │
    │ 7        ┆ NZ Breakers                  ┆ 13  ┆ 20   ┆ 3022       ┆ 3058           ┆ 1      │
    │ 8        ┆ Illawarra Hawks              ┆ 13  ┆ 20   ┆ 3074       ┆ 3205           ┆ 2      │
    │ 9        ┆ Cairns Taipans               ┆ 9   ┆ 24   ┆ 2754       ┆ 3194           ┆ 0      │
    │ 10       ┆ Brisbane Bullets             ┆ 6   ┆ 27   ┆ 2710       ┆ 3196           ┆ 0      │
    └──────────┴──────────────────────────────┴─────┴──────┴────────────┴────────────────┴────────┘



[`nbl_rosetta_matches`](../nbl_au/reference/nbl_rosetta/other.md#nbl_rosetta_matches) goes back to 1979, the league's first season.
`streak` is a length; the last letter of `last_5` says if it is wins or losses. Add `org="wnbl"` for the women's league or
`org="nbl1"` for the second tier.

## Liga Endesa

The Spanish calendar has every game of a season in one request. `start` is UTC, not local time:


```python
spain = acb.acb_calendar(season=SEASON).filter(pl.col("status") == "FINALIZED")
spain.sort("start").select("start", "home_team", "home_score", "away_team", "away_score").tail()
```




    shape: (5, 5)
    ┌─────────────────────┬─────────────────┬────────────┬─────────────────┬────────────┐
    │ start               ┆ home_team       ┆ home_score ┆ away_team       ┆ away_score │
    │ ---                 ┆ ---             ┆ ---        ┆ ---             ┆ ---        │
    │ datetime[μs]        ┆ str             ┆ i64        ┆ str             ┆ i64        │
    ╞═════════════════════╪═════════════════╪════════════╪═════════════════╪════════════╡
    │ 2026-06-14 18:00:00 ┆ Asisa Joventut  ┆ 75         ┆ Valencia Basket ┆ 87         │
    │ 2026-06-18 18:00:00 ┆ Valencia Basket ┆ 112        ┆ Barça           ┆ 113        │
    │ 2026-06-20 18:00:00 ┆ Valencia Basket ┆ 102        ┆ Barça           ┆ 75         │
    │ 2026-06-22 18:00:00 ┆ Barça           ┆ 80         ┆ Valencia Basket ┆ 88         │
    │ 2026-06-24 18:00:00 ┆ Barça           ┆ 84         ┆ Valencia Basket ┆ 108        │
    └─────────────────────┴─────────────────┴────────────┴─────────────────┴────────────┘



And the table:


```python
acb.acb_standings(season=SEASON).sort("position").select(
    "position", "team", "wins", "losses", "win_pct", "plus_minus"
).head()
```




    shape: (5, 6)
    ┌──────────┬─────────────────┬──────┬────────┬───────────┬────────────┐
    │ position ┆ team            ┆ wins ┆ losses ┆ win_pct   ┆ plus_minus │
    │ ---      ┆ ---             ┆ ---  ┆ ---    ┆ ---       ┆ ---        │
    │ i64      ┆ str             ┆ i64  ┆ i64    ┆ f64       ┆ i64        │
    ╞══════════╪═════════════════╪══════╪════════╪═══════════╪════════════╡
    │ 1        ┆ Real Madrid     ┆ 26   ┆ 8      ┆ 76.470588 ┆ 254        │
    │ 2        ┆ Valencia Basket ┆ 25   ┆ 9      ┆ 73.529412 ┆ 389        │
    │ 3        ┆ Kosner Baskonia ┆ 25   ┆ 9      ┆ 73.529412 ┆ 227        │
    │ 4        ┆ UCAM Murcia     ┆ 25   ┆ 9      ┆ 73.529412 ┆ 237        │
    │ 5        ┆ Barça           ┆ 24   ┆ 10     ┆ 70.588235 ┆ 231        │
    └──────────┴─────────────────┴──────┴────────┴───────────┴────────────┘



## Recipe: how much can you lose by?

**The brief:** you coach a EuroLeague team. You are on the road, down 12 with two minutes left, and the game is gone. You could empty
the bench. But you play the same team again at home, and if the two of you finish level in the table, the total score of the two
games decides who goes first. How hard should you fight for those last points?

### 1. Do ties really happen?

Take every season of the current format, one request each. Leave out 2019-20, which was never finished, and the three Russian
clubs in 2021-22, whose results were struck from the table. The table itself is just a count of wins:


```python
seasons = pl.concat(
    [
        el.euroleague_games("E", f"E{year}").with_columns(season=pl.lit(year + 1))
        for year in range(2016, 2026)
        if year != 2019
    ],
    how="diagonal_relaxed",
).filter((pl.col("phase_type_code") == "RS") & (pl.col("played") == True))
russian = pl.any_horizontal(pl.col("local_club_code", "road_club_code").is_in(["CSK", "DYR", "UNK"]))
seasons = seasons.filter(~((pl.col("season") == 2022) & russian))

wins = (
    seasons.select(
        "season",
        team=pl.when(pl.col("local_score") > pl.col("road_score")).then("local_club_code").otherwise("road_club_code"),
    )
    .group_by("season", "team")
    .len("wins")
)
ties = wins.with_columns(level=pl.len().over("season", "wins") > 1)
ties.group_by("season").agg(teams=pl.len(), level_with_someone=pl.col("level").sum()).sort("season")
```




    shape: (9, 3)
    ┌────────┬───────┬────────────────────┐
    │ season ┆ teams ┆ level_with_someone │
    │ ---    ┆ ---   ┆ ---                │
    │ i32    ┆ u32   ┆ u32                │
    ╞════════╪═══════╪════════════════════╡
    │ 2017   ┆ 16    ┆ 10                 │
    │ 2018   ┆ 16    ┆ 10                 │
    │ 2019   ┆ 16    ┆ 6                  │
    │ 2021   ┆ 18    ┆ 7                  │
    │ 2022   ┆ 15    ┆ 7                  │
    │ 2023   ┆ 18    ┆ 13                 │
    │ 2024   ┆ 18    ┆ 10                 │
    │ 2025   ┆ 18    ┆ 5                  │
    │ 2026   ┆ 20    ┆ 10                 │
    └────────┴───────┴────────────────────┘



Half of all teams finish level with somebody. Between teams that are level, their
[games against each other](https://en.wikipedia.org/wiki/2025%E2%80%9326_EuroLeague_regular_season) come first: wins, then the total score.
Points scored in overtime don't count.

### 2. Pair up the games

The data already knows the overtime rule: `local_standings_score` is the score after 40 minutes. Match each game with its return
game:


```python
legs = seasons.select(
    "season",
    "utc_date",
    host="local_club_code",
    guest="road_club_code",
    margin=pl.col("local_standings_score") - pl.col("road_standings_score"),
)
doubles = legs.join(
    legs, left_on=["season", "host", "guest"], right_on=["season", "guest", "host"], suffix="_return"
).filter(pl.col("utc_date") < pl.col("utc_date_return"))
print(len(doubles), "pairs of games")
```

    1267 pairs of games


Now the times it decided something: two teams with the same number of wins, one game each, and nothing left but the total score.


```python
level_pairs = wins.filter(pl.len().over("season", "wins") == 2)
decided = (
    doubles.join(level_pairs, left_on=["season", "host"], right_on=["season", "team"])
    .join(level_pairs, left_on=["season", "guest", "wins"], right_on=["season", "team", "wins"])
    .filter((pl.col("margin") > 0) == (pl.col("margin_return") > 0))
    .with_columns(difference=(pl.col("margin") - pl.col("margin_return")).abs())
)
decided.sort("difference", "season").select("season", "host", "guest", "wins", "margin", "margin_return", "difference")
```




    shape: (11, 7)
    ┌────────┬──────┬───────┬──────┬────────┬───────────────┬────────────┐
    │ season ┆ host ┆ guest ┆ wins ┆ margin ┆ margin_return ┆ difference │
    │ ---    ┆ ---  ┆ ---   ┆ ---  ┆ ---    ┆ ---           ┆ ---        │
    │ i32    ┆ str  ┆ str   ┆ u32  ┆ i64    ┆ i64           ┆ i64        │
    ╞════════╪══════╪═══════╪══════╪════════╪═══════════════╪════════════╡
    │ 2023   ┆ PAR  ┆ TEL   ┆ 20   ┆ 8      ┆ 9             ┆ 1          │
    │ 2026   ┆ MCO  ┆ PAN   ┆ 22   ┆ 8      ┆ 10            ┆ 2          │
    │ 2025   ┆ MUN  ┆ PRS   ┆ 19   ┆ 2      ┆ 5             ┆ 3          │
    │ 2023   ┆ IST  ┆ RED   ┆ 17   ┆ 13     ┆ 19            ┆ 6          │
    │ 2018   ┆ KHI  ┆ BAS   ┆ 16   ┆ 1      ┆ 10            ┆ 9          │
    │ …      ┆ …    ┆ …     ┆ …    ┆ …      ┆ …             ┆ …          │
    │ 2024   ┆ ZAL  ┆ PAM   ┆ 14   ┆ -15    ┆ -5            ┆ 10         │
    │ 2026   ┆ RED  ┆ BAR   ┆ 21   ┆ -10    ┆ 0             ┆ 10         │
    │ 2023   ┆ ZAL  ┆ ULK   ┆ 19   ┆ 20     ┆ 8             ┆ 12         │
    │ 2024   ┆ VIR  ┆ IST   ┆ 17   ┆ 12     ┆ 24            ┆ 12         │
    │ 2024   ┆ TEL  ┆ ULK   ┆ 20   ┆ 5      ┆ 35            ┆ 30         │
    └────────┴──────┴───────┴──────┴────────┴───────────────┴────────────┘



In 2023, Partizan and Maccabi both won 20 games. Partizan won their home game by 8 and Maccabi won theirs by 9. One basket the other
way, in either game, and they swap places.

### 3. What a road loss costs

Take every team that lost on the road first, group them by how much, and see what happened at home:


```python
pairs = doubles.filter(pl.col("margin") > 0).select(
    "season",
    lost_by="margin",
    won_return=pl.col("margin_return") > 0,
    won_pair=pl.col("margin_return") > pl.col("margin"),
)
groups = [(1, 2), (3, 5), (6, 9), (10, 14), (15, 19), (20, 60)]
pl.concat(
    [
        pairs.filter(pl.col("lost_by").is_between(low, high)).select(
            lost_by=pl.lit(f"{low} to {high}"),
            pairs=pl.len(),
            won_the_return=(100 * pl.col("won_return").mean()).round(0),
            won_the_pair=(100 * pl.col("won_pair").mean()).round(0),
        )
        for low, high in groups
    ]
)
```




    shape: (6, 4)
    ┌──────────┬───────┬────────────────┬──────────────┐
    │ lost_by  ┆ pairs ┆ won_the_return ┆ won_the_pair │
    │ ---      ┆ ---   ┆ ---            ┆ ---          │
    │ str      ┆ u32   ┆ f64            ┆ f64          │
    ╞══════════╪═══════╪════════════════╪══════════════╡
    │ 1 to 2   ┆ 97    ┆ 74.0           ┆ 66.0         │
    │ 3 to 5   ┆ 121   ┆ 60.0           ┆ 50.0         │
    │ 6 to 9   ┆ 171   ┆ 57.0           ┆ 37.0         │
    │ 10 to 14 ┆ 145   ┆ 49.0           ┆ 19.0         │
    │ 15 to 19 ┆ 95    ┆ 48.0           ┆ 13.0         │
    │ 20 to 60 ┆ 122   ┆ 45.0           ┆ 2.0          │
    └──────────┴───────┴────────────────┴──────────────┘



Even a team that was blown out wins the return at home 45% of the time. It almost never wins it by enough. That is what the last two
minutes on the road are about.

### 4. Is it the same every year?

Draw the curve for the first five seasons and the last five. Each point covers losses within two points of it, so the line isn't
all noise:


```python
def curve(rows):
    return [100 * rows.filter((pl.col("lost_by") - n).abs() <= 2)["won_pair"].mean() for n in range(1, 26)]


fig, ax = plt.subplots(figsize=(8, 4.8))
for name, rows, color in [
    ("2017 to 2021", pairs.filter(pl.col("season") <= 2021), "#b9c2cb"),
    ("2022 to 2026", pairs.filter(pl.col("season") > 2021), "#7d8b99"),
    ("all nine seasons", pairs, "#e35205"),
]:
    ax.plot(range(1, 26), curve(rows), color=color, linewidth=3 if color == "#e35205" else 1.8, label=name)
ax.set_xlabel("points you lost by on the road")
ax.set_xticks([1, 5, 10, 15, 20, 25])
ax.set_yticks([0, 25, 50, 75], ["0%", "25%", "50%", "75%"])
ax.set_ylim(0, 80)
ax.set_title(
    "Every point you save on the road counts, up to about 20\nChance of winning the two games on total score, EuroLeague",
    loc="left",
    weight="bold",
)
ax.legend(frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.show()
```



![png](16_international_basketball_intro_files/16_international_basketball_intro_30_0.png)



### 5. Price the last two minutes


```python
chance = dict(zip(range(1, 26), curve(pairs)))
pl.DataFrame(
    [
        {
            "down": down,
            "cut_it_to": down - 5,
            "chance_before": round(chance[down]),
            "chance_after": round(chance[down - 5]),
        }
        for down in (8, 12, 16, 20, 25)
    ]
)
```




    shape: (5, 4)
    ┌──────┬───────────┬───────────────┬──────────────┐
    │ down ┆ cut_it_to ┆ chance_before ┆ chance_after │
    │ ---  ┆ ---       ┆ ---           ┆ ---          │
    │ i64  ┆ i64       ┆ i64           ┆ i64          │
    ╞══════╪═══════════╪═══════════════╪══════════════╡
    │ 8    ┆ 3         ┆ 36            ┆ 57           │
    │ 12   ┆ 7         ┆ 19            ┆ 39           │
    │ 16   ┆ 11        ┆ 13            ┆ 23           │
    │ 20   ┆ 15        ┆ 6             ┆ 16           │
    │ 25   ┆ 20        ┆ 0             ┆ 6            │
    └──────┴───────────┴───────────────┴──────────────┘



**The answer:** keep your starters in. At 12 down, you win the pair 19% of the time. Cut it to 7 and that doubles to 39%.
Between 1 and 15 points, each point you save is worth a little over three percentage points. From about 20 down it is worth
very little, so that is the time to rest people. The coach on the other bench should read the same table: up 7 at home, the game
isn't over either.

Keep the size of the prize in mind. In nine seasons, 11 pairs of level teams were split by total score, about one a season,
and three of the 11 by three points or fewer. When three or more teams are level, the same rule runs on all the games
between them, which this table doesn't cover.

The EuroCup and many European leagues also play everyone home and away. Swap `"E"` for `"U"` to check the EuroCup, and read
its tie-break rule first.

## Where to next

- [Italy, Germany, Korea, Canada and more](27_basketball_leagues_intro.md) have a tour of their own. The [international basketball
  guide](../guides/families/international-basketball.md) lists every league, from Japan and China to Poland, Serbia and Argentina.
- EuroLeague play-by-play and box scores: [`euroleague_game_pbp`](../euroleague/reference/euroleague/game.md#euroleague_game_pbp) and
  [`euroleague_game_boxscore`](../euroleague/reference/euroleague/game.md#euroleague_game_boxscore).
- Closer to home: the [NBA](04_nba_intro.md), the [WNBA](08_wnba_intro.md), and college basketball for [men](06_mbb_intro.md) and
  [women](05_wbb_intro.md).
