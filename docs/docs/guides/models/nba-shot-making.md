---
title: NBA shot making
sidebar_label: NBA shot making
sidebar_position: 6
description: "How often an average NBA player makes this shot: the model behind expected points per shot, and how it did against a zone table."
---

# NBA shot making

How often would an average player make this shot? The model answers from the play-by-play alone: where the shot was
taken and what kind it was. The answer times two or three is the shot's expected points, and a player's real points
minus those are his shot making.

## Use it

```python
import polars as pl
from sportsdataverse.nba import add_shot_make_prob, load_nba_stats_pbp

plays = add_shot_make_prob(load_nba_stats_pbp([2025]))
plays.filter(pl.col("xfg").is_not_null()).select("sub_type", "x_legacy", "y_legacy", "xfg").head()
```

`nba_shot_value` goes the whole way for the players you name: each shot's expected points, then each player's shot
making and shot selection. It asks stats.nba.com, which doesn't answer most cloud servers.

## How it works

- **What it knows:** the spot, its distance from the hoop, whether it was a two or a three, and the shot type the scorer
  wrote down ("Driving Layup Shot", "Pullup Jump shot").
- **What it doesn't:** the shooter, the defender, the shot clock and the score.
- **What it replaced:** a table with the league's make rate in each zone of the court.
- **Threes keep the zone table.** The model gained nothing there, so `nba_shot_value` gives a three its zone's make rate.
  `add_shot_make_prob` has no zone table to read and shows the model's own number for threes too.

## How it did

Every season from 2019 was scored by a model fitted on the three seasons before it. The comparison favors the table: it
is made from the very season it is scored on, so it knows that season's level and the model doesn't.

| Season | Shots | Log loss, zone table | Log loss, model | Gain | Level: predicted minus made |
|---|---|---|---|---|---|
| 2019 | 219,458 | 0.660 | 0.635 | 3.8% | +1.1 points |
| 2020 | 188,116 | 0.659 | 0.633 | 3.9% | +0.5 points |
| 2021 | 190,983 | 0.662 | 0.642 | 3.0% | -1.5 points |
| 2022 | 216,722 | 0.657 | 0.635 | 3.3% | -0.9 points |
| 2023 | 217,219 | 0.657 | 0.636 | 3.3% | -1.1 points |
| 2024 | 218,702 | 0.659 | 0.637 | 3.4% | -0.4 points |
| 2025 | 219,527 | 0.657 | 0.637 | 3.2% | -0.1 points |
| 2026 | 219,159 | 0.657 | 0.637 | 3.0% | -0.2 points |

The gain held in every season, with a 95% range from whole games that never came near zero. The shipped model is the one
that scored 2026, fitted on 2023 to 2025.

Nearly all of the gain is at the rim. In 2026 the model took 9.6% off the error on shots from 0 to 3 feet, 1.2% on longer
twos and nothing on threes.

## What to know before using it

- **It missed its own limit on level in three seasons.** The limit was one point of make rate either way. It missed in
  2019, 2021 and 2023, and shipped as an accepted exception. The league shoots better in some years, and a fitted model
  carries the level of the years it saw. Compare players inside a season, not across seasons.
- **The shot type is written down after the shot.** A "Running Dunk Shot" gets a chance above 90%. So the model already
  credits some of what the shooter did.
- **It doesn't see the defense.** An open layup and a contested one from the same spot get the same chance.
- **There is no WNBA model.** The same recipe failed there in 2016 to 2020 and in 2022, mostly on level, so nothing ships
  and WNBA shots use the zone table.

## Where it comes from

It is fitted on the NBA's play-by-play from the SportsDataverse releases by
`tools/models/nba_shot_value/train_shot_make.py`. The numbers on this page are in
`tools/models/nba_shot_value/shot_make_nba_holdout.json`, and the WNBA's in
`tools/models/nba_shot_value/shot_make_wnba_holdout.json`.
