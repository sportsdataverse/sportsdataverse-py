---
title: Basketball live win probability
sidebar_label: Basketball live win probability
sidebar_position: 1
description: "Live win probability for the NBA, WNBA and college basketball: what goes in, how it did on a held-out season, and its limits."
---

# Basketball live win probability

After every play, how likely is the home team to win? Four models answer that, one each for the NBA, the WNBA, and men's
and women's college basketball. The NBA's is a short formula. The other three are gradient-boosted trees of one design.

## Use it

Give it one game's plays and the home team's chance before the game:

```python
import polars as pl
from sportsdataverse.nba import load_nba_pbp, nba_in_game_win_prob, ot_adjusted_seconds, win_prob_from_margin

plays = load_nba_pbp([2026])
game = plays.filter(pl.col("game_id") == plays["game_id"][0])
game = ot_adjusted_seconds(game)         # in overtime, count down the overtime clock
pregame = win_prob_from_margin(4.5)      # say the home team is favored by 4.5 points: 0.62
wp = nba_in_game_win_prob(game, pregame)
print(wp.select("sec_left", "score_diff", "home_win_prob").tail(3))
```

`wnba_in_game_win_prob`, `mbb_in_game_win_prob` and `wbb_in_game_win_prob` work the same way. Without
`ot_adjusted_seconds`, every overtime play counts as no time left. Some games have two halves, not four quarters: all men's
college games, women's college games before 2015-16 and WNBA games before 2006. Call it with `regulation_periods=2` for
those, or let `game_regulation_periods("wbb", season=2015)` say which it is. Everything the
models need comes with `pip install sportsdataverse`.

`score_win_prob(game, league="nba")` does it in one step, for any of the four leagues. It takes the pregame chance from
the game's betting line where there is one and handles overtime. It sets the last play to the result when the plays carry
their end-of-game row ("End Game" or "End Period" in `type_text`). Without that row the last play keeps the model's number.

`build_wnba_season_wp`, `build_mbb_season_wp` and `build_wbb_season_wp` score a whole season and work out the pregame
number themselves. The WNBA one counts every overtime play as no time left. For a college season
that number blends in a preseason projection. `pregame="weekly"` uses this season's games alone, as the builders did
through 0.2, and is far too sure of itself in the first weeks. Women's seasons through 2008 use it either way,
and women's 2009 has no season before it to project from.
The college team rating rows below are for `pregame="weekly"`. The projection isn't scored on this page.

## What goes in

**NBA:** the margin, the time left and the pregame chance. The formula has five fitted numbers. The lead counts for more as
the clock runs down, and the pregame chance for less. A bigger home lead never lowers the home team's chance.

**The other three:** those, the margin against the square root of the time left, and a possession mark. All but the time
left can push only one way, so a bigger home lead never lowers the home team's chance there either. The college models
work out who has the ball after each play. The WNBA model only reads whether the play belongs to the home team, so right
after a home basket it still says home. The NBA formula doesn't use possession.

| League | Fitted on | Held out |
|---|---|---|
| NBA | 2013 to 2023 and 2025 (7,136,402 plays, each game counted once) | 2026 |
| WNBA | 2021 to 2024 (377,343 plays) | 2025 |
| Men's college | 2022, 2023, 2025 (5,370,793 plays) | 2026 |
| Women's college | 2022, 2023, 2025 (5,069,311 plays) | 2026 |

## How it did

The plays of the held-out season, scored for each pregame number we could give them:

| League | Pregame number | Games | Brier score | Log loss | Calibration slope |
|---|---|---|---|---|---|
| NBA | Betting line | 1,321 | 0.144 | 0.433 | 0.95 |
| NBA | Team rating | 1,321 | 0.147 | 0.442 | 0.95 |
| NBA | Home court only | 1,321 | 0.163 | 0.479 | 1.08 |
| WNBA | Team rating | 312 | 0.155 | 0.459 | 0.94 |
| WNBA | Home court only | 312 | 0.164 | 0.483 | 0.92 |
| Men's college | Team rating | 6,275 | 0.120 | 0.367 | 0.96 |
| Men's college | Home court only | 6,275 | 0.132 | 0.399 | 0.99 |
| Women's college | Team rating | 6,011 | 0.101 | 0.313 | 1.00 |
| Women's college | Home court only | 6,011 | 0.120 | 0.364 | 1.12 |

The betting line was there for every NBA game. A team rating uses only earlier games, in
college those before the week of the game. About one college game in ten had no rating yet, and its row uses home court
instead. No score with a betting line is saved for the WNBA or college.

Don't compare one league's scores with another's: college has more mismatches, and those are easier to call.

**Against a plain formula.** For the college models we also scored a textbook formula that needs no fitting on plays: the
final margin is spread like a bell curve around the lead plus the points the favorite is still expected to gain.

| League | Pregame number | Brier score, model minus formula (95% range) | Log loss, model minus formula (95% range) |
|---|---|---|---|
| Men's college | Team rating | -0.0025 (-0.0033 to -0.0017) | -0.0196 (-0.0247 to -0.0149) |
| Men's college | Home court only | -0.0021 (-0.0029 to -0.0013) | -0.0127 (-0.0156 to -0.0098) |
| Women's college | Team rating | -0.0003 (-0.0010 to 0.0003) | -0.0076 (-0.0119 to -0.0041) |
| Women's college | Home court only | -0.0005 (-0.0007 to -0.0003) | -0.0033 (-0.0044 to -0.0023) |

The model wins, by little, and with a rating on the women's side its Brier score is a tie. **The pregame number is worth
more than the model.** In the men's game, going from home court to a team rating lowers the Brier score by 0.0123, about
five times what the model gains on the formula.

No such comparison is saved for the WNBA. There we only have the score of the model it replaced, with no 95% range: log
loss went from 0.553 to 0.484 (home court only).

**The NBA formula against the trees it replaced** (December 2026). The trees went by the pregame number alone when a team
started under about 17% or over about 91%: a 10% underdog up 25 with five minutes left still showed 15%. The formula
shows over 99%. Here each game counts once, so the log loss differs from the first table:

| Season | Games | Formula | Trees | Difference (two standard errors) |
|---|---|---|---|---|
| 2025-26 | 1,325 | 0.426 | 0.431 | -0.005 (0.009) |
| 2026-27 through late December | 478 | 0.443 | 0.446 | -0.003 (0.006) |
| 2023-24 | 1,320 | 0.424 | 0.435 | -0.011 (0.009) |

Neither model was fitted on these seasons. The formula missed two checks set before it was scored, and shipped as an
accepted exception:

- **2025-26 alone.** It had to rule out being worse by more than 0.002. It could only rule out 0.004.
- **Calibration on 399 games of 2023-24.** Its largest gap was 5.6 points, over the limit of 5. The trees passed at 3.0. A
  sample that small goes over the limit by chance alone most of the time. So the check now uses the whole season with the
  same limit, and starts each game from the betting line instead of a team rating. We made that change after the miss.

On calibration the two are level. The formula gains on lopsided starts and on log loss. The largest gap, in points:

| Season | Games | Formula | Trees |
|---|---|---|---|
| 2023-24 | 1,320 | 3.6 | 5.9 |
| 2025-26 | 1,325 | 3.8 | 3.3 |
| 2026-27 through late December | 478 | 10.1 | 7.8 |
| All three | 3,123 | 2.7 | 2.8 |

At 478 games a gap over 5 is about as likely as not by chance alone.

**By quarter**, NBA with the betting line:

| Quarter | Plays | Brier score |
|---|---|---|
| 1st | 151,800 | 0.192 |
| 2nd | 163,932 | 0.170 |
| 3rd | 158,329 | 0.136 |
| 4th | 161,378 | 0.082 |
| Overtime | 3,846 | 0.154 |

## What to know before using it

- **It doesn't see** fouls, timeouts, the bonus or who is on the floor. For the college models we tried the bonus and the
  timeouts left. They missed the gain our rule asked for, so they stayed out.
- **It is too sure of itself in NBA and women's college overtime.** The calibration slope there is 0.83, from 3,846
  plays, in the NBA with the betting line, and 0.71, from 18,699 plays, in the women's college game with a team rating.
  The men's college model is closer (0.90), and 431 plays are too few to say for the WNBA.
- **The men's college model missed one of its checks.** With a team rating, its average in the first half is further off
  than that of the model it replaced (0.011 against 0.007). Its Brier score was better, and it shipped as an accepted
  exception.
- **NBA home favorites win a little less often than it says.** On the 2025-26 plays where, with the betting line, it gave
  the home team 80% to 90% (85% on average), the home team won 81% of the time. The 95% range of that gap only just leaves
  out zero.
- **The WNBA model never opens above 80% or below 10%.** It was fitted on a weekly rating that is too sure of itself (its
  starts of 80% or more said 87.5% and won 81.0%), and its trees see thousands of plays but only one pregame number a
  game. Give it a good pregame number of 95% and it still opens at 80%. A formula like the NBA's, fitted on the ratings
  from `nba_rated_priors`, opens within 3 points of any start and did better on four past seasons (log loss 0.421 against
  0.430), though in three of them its largest calibration gap was a little bigger. We picked it after a first try failed,
  so it has to pass on the 2027 season before it replaces the model.
- **The `_in_game_win_prob` functions don't look up a pregame number.** Bring the best one you have.
  `nba_rated_priors(2026)` gives the NBA ratings used here, and `nba_rated_priors(2025, league_id="10")` the WNBA's.
- **They never read the result either.** After the last play the number is close to 0 or 1, not exactly there.
- **The men's college model learned 2022 from a faulty clock** that ran 10 to 20 minutes high. The refit our rule picked
  on the repaired clock did worse on 2026 with home court only and tied with a team rating, so the first fit stays.
- **The NBA's team rating saw these seasons.** Two of its settings were kept after a look at 2024 to 2026, so its row
  may be a little flattering.
- Each model has now been scored on its held-out season, so the next season is the first clean test of any change.

## Where it comes from

The plays are the ESPN play-by-play in the SportsDataverse releases. The fitting scripts are
`tools/models/nba_prediction/train_in_game_wp.py` and `tools/models/mbb_prediction/train_in_game_wp.py`, and the numbers
on this page are in the model cards beside each model (`sportsdataverse/nba/models/nba_in_game_wp.card.json` and its
three siblings) and in the `in_game_wp_*.json` reports beside the scripts.
