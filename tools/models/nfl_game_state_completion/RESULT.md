<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Expected completions for the NFL box: the situation alone fails, the play text passes](#expected-completions-for-the-nfl-box-the-situation-alone-fails-the-play-text-passes)
  - [The game situation alone: fails](#the-game-situation-alone-fails)
  - [With the words of the play text: passes](#with-the-words-of-the-play-text-passes)
  - [Read it with care](#read-it-with-care)
  - [Before it could ship](#before-it-could-ship)
  - [On our own ESPN plays: fails, and the box no longer needs it](#on-our-own-espn-plays-fails-and-the-box-no-longer-needs-it)
  - [For games in progress](#for-games-in-progress)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Expected completions for the NFL box: the situation alone fails, the play text passes

December 26, 2026. Rules: `PLAN.md` and `PLAN_PLAY_TEXT.md`, each committed before its scores. Read: nflverse's published
plays, 2006 to 2026 (sha256 in the result files). Nothing is shipped, refitted or changed.

## The game situation alone: fails

Tested on 2023 to 2025: 55,977 passes in 855 games. Chosen: the eight inputs with the season groups, 800 trees.

| Part of the rule | Result | |
|---|---|---|
| Beats last season's completion percentage, and a table by down and distance | log loss 0.6396 against 0.6484 and 0.6439 | yes |
| Honest in every slice within 2.5 points | overtime is 4.8 points low (300 passes); the next largest gap is 1.5 | no |
| Each season within 2 points | largest 1.1 | yes |
| Says more than plain completion percentage | agrees with nflverse's CPOE at 0.877 against 0.875; the difference, 0.002, could be zero (-0.002 to 0.005) | no |

The last line decides it. Between passers, the percentage this model expects differs by 1.3 points a game and 0.4 points a
season, so subtracting it changes almost nothing. The college box's CPOE comes from the same kind of model. We haven't
tested it here, but the same doubt applies.

## With the words of the play text: passes

The text says short or deep, the side, and who hit the passer, on caught and missed throws alike. Tested on 2026 through
December 25: 14,783 passes in 228 games. Chosen: with the hit, 800 trees (the largest number tried).

| Part of the rule | Result | |
|---|---|---|
| Beats all three rivals | log loss 0.6067 against 0.6524 (last season's percentage), 0.6453 (the first model) and 0.6150 (a table of the same words); every range below zero | yes |
| Honest in every slice of 1,000 passes within 2.5 points, 2023 to 2026 | largest 1.2; overall 0.3 low | yes |
| Each season within 2 points | largest 1.1 | yes |
| Agrees with nflverse's CPOE by 0.02 more than completion percentage | 0.921 against 0.879: 0.042 more (0.028 to 0.057), 459 passer games | yes |

## Read it with care

- **The words do most of the work.** CPOE from the table of eight percentages agrees with nflverse's nearly as well, 0.919 against
  0.921. The model is clearly better at the chance of a single pass, not at grading a game.
- **It isn't nflverse's CPOE.** Short covers everything up to 15 yards. Over a season the two agree at 0.86 (completion
  percentage: 0.82).
- **It describes a game, it doesn't forecast.** From one season to the next it repeats at 0.24, below completion percentage
  (0.30) and nflverse's CPOE (0.38). Few pairs (79), so don't lean on the order.
- **Overtime is still 4.1 points low** on 424 passes, too few to count under the second rule. That floor of 1,000 passes was
  added after the first part's overtime miss, and before these scores.
- **A hit isn't only bad luck.** Counting it means a passer isn't marked down for throws made under a hit, even when holding the ball
  caused it. nflverse's CPOE counts hits too.
- 2023 to 2025 were already seen by the first part. The two parts of the rule that use them (honest, steady) also hold on 2026 alone
  for the season as a whole: 0.2 points.

## Before it could ship

1. Compare with our own ESPN plays: done, it fails and is no longer needed (last section).
2. Saiem's yes: a new bundled model. Asked for on December 26, 2026, for games in progress only (last section).

ESPN's text has these words from week 8 of 2008 on. Earlier games would stay empty.

Used up for this question: 2023 to 2026 through December 25.

## On our own ESPN plays: fails, and the box no longer needs it

Rule: `PLAN_OWN_PLAYS.md`, written before any score. Numbers: `result_own_plays.json`, and `result_own_plays_first_run.json`
for the run before a fault in the script was corrected. Plays: `espn_nfl_pbp` as rebuilt December 26, 2026.

| Part of the rule | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|
| nflverse's throws found in ours (99.5%) | 99.98% | 99.94% | 99.97% | 99.96% |
| Same length, deep or not (99.5%) | **99.11%** | 99.62% | 99.90% | 99.88% |
| Same side, middle or not (99.5%) | **99.07%** | 99.55% | 99.92% | 99.86% |
| Chance within 2 points (99%) | **98.86%** | 99.45% | 99.73% | 99.75% |

- **Verdict: fail, on 2023 alone.** ESPN wrote 151 of that season's throws, 133 of them touchdowns, in its own words
  ("Harrison Bryant Pass From Deshaun Watson for 3 Yds"), without length or side. 2024 has 69, 2025 15 and 2026 17.
- The other parts pass: passer-game CPOE from the two sources correlates at 0.999, 98.3% of games are within 1 point, and
  on 2026 it agrees with nflverse's CPOE at 0.920 (completion percentage 0.879, the table 0.919).
- **The reason to ship it is gone.** The study began because our passing box had no CPOE. Since December 19 the published
  `espn_nfl_adv_passing` takes each throw's chance, with air yards, from our own play-by-play. On 15-throw passer games
  it agrees with nflverse's CPOE at 0.994 to 0.995 in 2023 to 2026 and is filled in every one; from 2006 to 2022 it is
  filled in 95% to 100%.
- **Recommendation: bundle nothing.** What is left for this model is a game in progress, before its air yards arrive.

## For games in progress

Built on December 26, 2026 at Saiem's request: `nfl_play_text_cpoe()` in the package, and `train.py` here. The bundled
model is the one tested on 2026 above, fitted on 2006 to 2025 and not refitted since. It never enters the box score or a
published file: a game gets CPOE from air yards once those arrive.

One change from the comparison above: a throw without a length is left out of a passer's estimate instead of scored. The
model met such rows almost only as incompletions, so it read ESPN's own touchdown wording as a 46% catch (they are caught 80%
to 93% of the time). It gives up nothing: on our own plays of 2026, 459 passer games of 15 or more throws, the estimate agrees
with nflverse's CPOE at 0.918 (0.920 before). Half of those games are within 2.5 points of nflverse's number, one in ten is
more than 6 points off, and the sign is the same in 86%.
