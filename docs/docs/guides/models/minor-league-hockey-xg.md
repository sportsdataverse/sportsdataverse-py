---
title: Minor-league hockey expected goals
sidebar_label: Minor-league hockey xG
sidebar_position: 9
description: "Expected goals for shots on goal in the AHL, OHL, QMJHL and ECHL, and how the model did against distance and angle."
---

# Minor-league hockey expected goals

How often does a shot like this beat the goalie? One model answers for four leagues: the AHL, OHL, QMJHL and ECHL. Their
feeds give a spot for every shot on goal, which is what the model needs.

## Use it

```python
import polars as pl
import sportsdataverse as sdv

games = sdv.ahl_schedule(season=2026).head(5)
plays = pl.concat([sdv.ahl_pbp(g) for g in games["game_id"]], how="diagonal_relaxed")
shots = sdv.ahl_shot_value(plays)
shots.sort("xg", descending=True).select("game_id", "shooter_id", "distance", "xg", "is_goal").head()
```

`ahl_shooter_games`, `ahl_team_games` and `ahl_goalie_games` add the shots up by player and team. The other leagues have the same functions
under their own names, such as `ohl_shot_value`.

## How it works

- **What it knows:** the shot's distance, angle and spot, the play before it and how long ago that was, how many skaters
  each side had, whether an extra attacker was on, whether a defenseman shot, overtime and the league.
- **One model, four leagues.** Fitted together it did better in every league than a model of that league alone.
- **Penalty shots** get 0.268 each, the share that went in over two seasons (93 of 347).
- **Goals into an empty net** late in a game get 0.989.

## How it did

It was fitted on the 2025 season and scored on 2026, against a formula on distance and angle fitted to each league alone.
The gain is in log loss, with its standard error from whole games. AUC is how often it gives a goal a higher chance than a
save: 0.5 is a coin flip.

| League | Gain in log loss (standard error) | AUC |
|---|---|---|
| AHL | 0.00660 (0.00047) | 0.723 |
| OHL | 0.00580 (0.00061) | 0.719 |
| QMJHL | 0.00857 (0.00069) | 0.762 |
| ECHL | 0.00575 (0.00048) | 0.735 |

The rule was to ship it only if it won by more than two standard errors in all four leagues. It won by at least nine.

## What to know before using it

- **Shots on goal only.** These feeds leave out missed and blocked shots. So this can't be compared with NHL expected goals,
  which count misses too, and there is no Corsi or Fenwick here.
- **The version that ships saw both seasons.** After the test it was fitted again on 2025 and 2026 together. The 2027 season
  is the first that can check it.
- **Rinks write down distance differently,** by one to two feet on average. Correcting for it didn't help in any league, so
  the spots are as recorded. `ahl_arena_adjusted_shots` has the corrected ones.
- **It doesn't see** traffic in front, the pass before the shot or who is in goal.

## Where it comes from

It is fitted on the leagues' own play-by-play by `tools/fit_hockeytech_xg.py`. The test's numbers are in the `shot_xg` entry
of `tools/models/model_ledger.json`, and the shipped model's inputs and seasons are in
`sportsdataverse/hockeytech/models/hockeytech_xg.card.json`.
