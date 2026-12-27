---
title: Possession value
sidebar_label: Possession value
sidebar_position: 2
description: "Expected possession value for the NBA, WNBA and college basketball: the points a possession is still worth after each event."
---

# Possession value

How many points is this possession still worth? The model answers that after every event of a possession. The change
from one event to the next is what the event was worth: football's expected points added, for basketball. A steal, a
missed shot and a foul all get a number in points.

## Use it

```python
from sportsdataverse.wnba import wnba_epv_plays

plays = wnba_epv_plays(2026)
print(plays.select("description", "epv_before", "points", "epv_after", "epv_added").head(5))
```

`nba_epv_plays`, `mbb_epv_plays` and `wbb_epv_plays` do the same for the other leagues. Each has a `_player_games`, a
`_lineup_games` and a `_team_games` version that adds the plays up, such as `nba_epv_player_games(2026)`. All of them
start with the 2022 season and need XGBoost (`pip install "sportsdataverse[models]"`).

## How it works

- **What it knows:** how the possession began, the period and the clock, the score when it began, whether the team is in
  transition, the last event, free throws still to come and where the last shot was taken from.
- **What it predicts:** the points the offense scores from here to the end of the possession.
- **What an event is worth:** its points, plus the value after it, minus the value before it. When an event ends the
  possession, the value after it is how much better or worse than average the opponent's next possession starts. That is
  why a live-ball turnover costs more than a dead-ball one.

An average possession started at 1.15 points in the NBA, 1.03 in the WNBA, 1.03 in men's college basketball and 0.91 in
women's, over the seasons the models were fitted on (2022 to 2024).

## How it did

Scored on the 2026 season against two simpler guesses. *One number* is the average over all events. The *lookup table* is
the average for the same kind of start, last event, free throws to come, transition and part of the clock. The error is
the average squared miss.

| League | Games | Possessions | One number | Lookup table | Model | Model minus table (95% range) |
|---|---|---|---|---|---|---|
| NBA | 1,230 | 245,661 | 1.057 | 0.775 | 0.770 | -0.0052 (-0.0056 to -0.0048) |
| WNBA | 330 | 52,756 | 1.018 | 0.767 | 0.761 | -0.0059 (-0.0069 to -0.0050) |
| Men's college | 6,297 | 880,247 | 1.023 | 0.806 | 0.796 | -0.0096 (-0.0100 to -0.0092) |
| Women's college | 6,019 | 864,911 | 0.952 | 0.769 | 0.757 | -0.0116 (-0.0121 to -0.0112) |

Knowing the state of the possession removes a fifth to a little over a quarter of the error. A lookup table gets nearly
all of that. The model takes off another 0.7% in the NBA and up to 1.5% in the women's college game.

Its level was right to about a hundredth of a point:

| League | Predicted minus scored, 2026 | Calibration slope |
|---|---|---|
| NBA | -0.013 | 1.01 |
| WNBA | -0.004 | 1.01 |
| Men's college | -0.008 | 1.00 |
| Women's college | -0.008 | 1.02 |

The 2025 season came out the same way, but it was used to set the limits a model has to stay inside. For the NBA and the
women's college game, 2026 is the fairer test. For the other two it is not quite clean, as the last point below says.

## What to know before using it

- **It says little about how a possession will go when it starts.** At that moment the NBA model's error is 1.415
  against 1.427 for one number. Nearly all of what it knows comes later, from a miss, a foul or a free throw.
- **It doesn't see the court.** No defenders, no spacing and no open or contested shots. Every three counts the same
  until it goes in, wherever it came from.
- **It counts luck.** A made three is worth its three points, however lucky. Over a few games a player's total is mostly
  whether shots fell.
- **Passers and players who draw fouls get nothing**, because the plays the credit comes from don't name them. It goes
  to players such as the shooter, the rebounder, the fouler and whoever steals or blocks the ball.
- **The WNBA and college models also follow the season's scoring level**, from earlier dates only. That part was added
  after an earlier WNBA model had missed its limit in 2026. Without it, the WNBA's predictions would have been 0.029
  points low in 2026 and the men's college model's 0.031, past the men's limit of 0.02. The WNBA's limit was set wider
  than the others' after that miss (0.033 against 0.02), because its scoring moves more from year to year. With this
  part it is inside 0.02 too. The first clean test of this part is 2027.

## Where it comes from

The NBA and WNBA models read the leagues' own play-by-play and the college models stats.ncaa.org's, all from the
SportsDataverse releases. `tools/models/nba_epv/train_epv.py` fits and scores all four. The numbers on this page are in
`epv_nba_holdout.json` and its three siblings beside it.
