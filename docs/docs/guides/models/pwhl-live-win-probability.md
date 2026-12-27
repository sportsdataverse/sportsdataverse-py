---
title: PWHL live win probability
sidebar_label: PWHL live win probability
sidebar_position: 5
description: "Live win probability for the PWHL: why it uses the NHL model's numbers unchanged, and how that did on 162 games."
---

# PWHL live win probability

The PWHL has played too few games to learn a live win probability from scratch. The NHL has thousands. So the question was
whether to use the NHL's model as it is, adjust it to the PWHL, or fit a new one. Using it as it is came out as good as
anything else.

## Use it

```python
import polars as pl
from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_in_game_win_prob

plays = load_pwhl_pbp([2026])
game = plays.filter(pl.col("game_id") == plays["game_id"][0])
wp = pwhl_in_game_win_prob(game, pregame_home_prob=0.55)
print(wp.select("home_win_prob").tail(3))
```

It takes the plays as they are and works out the score, the skaters and the goalies on the ice from them. The pregame
chance is yours to bring, such as the one `pwhl_predict_games` gives.

## What goes in

The score, the time left, the difference in skaters, whether either goalie is pulled, and the pregame chance. That
last one counts for less as regulation runs out, then for a small fixed amount in overtime. The weights are the NHL
model's, fitted on 15,956 NHL games from 2011 to 2024.

## How it was chosen

The rule was written on December 26, 2026, before any model was scored: compare the candidates on the 187 games of
2023-24 and 2024-25, each game scored by a fit made without its plays (10-fold cross-validation, 10 times), and take the
simplest one within one standard error of the best. A game can still reach that fit indirectly, through the pregame
chances of later games, which are worked out once from the games before them. The test below is on later seasons and has no
such overlap. The log losses of the two plain guesses are there for scale. They were not candidates.

| Model | Log loss | Behind the best (standard error) |
|---|---|---|
| Refit, held close to the NHL's (the best) | 0.5145 | |
| **NHL model as it is (chosen)** | 0.5166 | 0.0022 (0.0058) |
| Refit freely | 0.5186 | 0.0041 (0.0062) |
| NHL model, stretched to fit | 0.5219 | 0.0074 (0.0052) |
| Score and time alone | 0.5280 | 0.0135 (0.0062) |
| Pregame chance, never updated | 0.6777 | 0.1632 (0.0216) |

"Held close" was tried at five strengths. The table has the best of them, and all five were within 0.003 of it.

## How it did

Scored once, on 162 later games: 2025-26, and 2026-27 through December 23, 2026 (28,458 plays).

| Model | Log loss | Brier score | NHL model minus this one, log loss (95% range) |
|---|---|---|---|
| **NHL model as it is** | 0.514 | 0.174 | |
| Score and time alone | 0.515 | 0.174 | -0.001 (-0.009 to 0.006) |
| Refit freely | 0.534 | 0.180 | -0.020 (-0.049 to 0.010) |
| Pregame chance, never updated | 0.674 | 0.241 | -0.160 (-0.207 to -0.110) |

It passed its three tests: better than the pregame chance, no worse than the score and time alone, and a calibration slope
(1.00) whose 95% range holds 1.

**Against a simpler model it is a tie.** One that knows only the score and the time, fitted on the PWHL, does as well on
these games. What the NHL model adds, the skaters, the goalies and the pregame chance, is too small to see in 162 games.
The refit held close to the NHL's, the best in the first table, scored 0.517 here, a tie too.

## What to know before using it

- **162 games is few.** The range on the calibration slope runs from 0.74 to 1.34, so the probabilities could be somewhat
  too bold or too cautious.
- **Home teams did better than it says.** Averaged over plays it gave the home team 58.5%, and 60.6% of plays came in
  games the home team won. The 95% range of that 2.1-point gap, from whole games, is -4.1 to 7.9, so it may be chance.
- **Overtime and shootouts are the weak spot.** There it said 51%, and 59% of the plays came in games the home team won.
  That is 663 plays from a few games, too few to correct for.
- **A shootout scores as tied overtime.** The last row of a shootout game is not 0 or 1.
- The two seasons it was scored on are now used up. The next test is on games after December 23, 2026.

## Where it comes from

PWHL and NHL play-by-play from the SportsDataverse releases. `tools/models/pwhl_prediction/train_pwhl_in_game_wp.py`
holds the rule, the choice and the test, and the numbers on this page are in `in_game_wp_pwhl_holdout.json` beside it.
