---
title: NBA chance of playing
sidebar_label: NBA chance of playing
sidebar_position: 7
description: "Will this player play tonight? The chance behind the projected box scores, and how it did on two seasons it had not seen."
---

# NBA chance of playing

Will this player play in the next game? The model gives a chance to everyone in a team's rotation who isn't listed Out.
The projected box scores use it to share out the 240 minutes a team plays.

## Use it

```python
import polars as pl
from sportsdataverse.nba import nba_projected_box

box = nba_projected_box(2027)
box.select("player_name", "game_date", "play_prob", "proj_min", "proj_pts").tail(10)
```

`play_prob` is the chance of playing. The minutes and stats beside it are what to expect *if* he plays.

## How it works

- **What it knows:** which recent games he played, his status on the official injury report, days of rest, his minutes and
  how crowded the rotation is.
- **What it is:** 400 small decision trees on 23 inputs, fitted on the 2022 to 2024 regular seasons.
- **A player listed Out** gets 0 and no projected line.
- **Before a team files its report**, a player who was Out for the last game gets a fixed chance.

## How it did

The settings were picked on the seasons it was fitted on. The 2025 and 2026 seasons were then scored with them. The
simple guess is the share of the team's last ten games the player was in.

| Guess | Brier score, 2025 and 2026 |
|---|---|
| Share of the last ten games | 0.0949 |
| **Model** | 0.0769 |

## What to know before using it

- **The time of day matters.** The score above uses the last report before tip-off. From the report at 10 AM Eastern on
  game day the Brier score was 0.109, against 0.075 from the last one (2027 season to December 23).
- **It can't know a late scratch.** News after the last report isn't in it.
- **Those two seasons were scored twice.** Some 11 PM starts had been read as 11 AM, so the scores were worked out again
  after that was fixed. No setting changed.
- **They are used up.** The 2027 season is the next one that can test a change, once it is over.
- **Regular season only.** A team's first three games and a player's first game for a new team have no rows.
- **Blocks are not projected.** The projection did no better than the player's average.

## Where it comes from

It is fitted on the game logs and the official injury reports in the SportsDataverse releases by
`tools/models/nba_projected_box/train_play_chance.py`. The scores are in the `play_chance` entry of
`tools/models/model_ledger.json`, and the 10 AM comparison is in the notes at the top of
`sportsdataverse/nba/nba_projected_box.py`.
