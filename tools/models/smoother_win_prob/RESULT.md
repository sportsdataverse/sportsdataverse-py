# Would a smoother win probability miss less in runs? The result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result_nfl.json`, `result_cfb.json` and, for the
second look below, `result_cfb_without_tries.json`. Nothing here ships and no default changes.

## Answer: yes for all four models, without scoring worse. But the gain is small

Correlation of the win probability's change on one play with its change on the next (a correct model promises zero), on
2013 to 2015 and 2026. Ranges are 95% over whole games.

| Model | Chosen | Today | Chosen's | Nearer zero by | Log loss, today | Change |
|---|---|---|---|---|---|---|
| NFL, no spread | averaged | -0.042 | -0.022 | 0.020 (0.017 to 0.023) | 0.4980 | -0.0000 (-0.0007 to 0.0006) |
| NFL, spread | carried, 0.9 | -0.063 | +0.029 | 0.034 (0.020 to 0.048) | 0.4658 | -0.0001 (-0.0002 to -0.0001) |
| College, no spread | carried, 0.9 | -0.093 | -0.002 | 0.092 (0.085 to 0.092) | 0.3973 | -0.0001 (-0.0001 to -0.0001) |
| College, spread | averaged | -0.075 | -0.070 | 0.005 (0.004 to 0.006) | 0.3278 | -0.0002 (-0.0005 to 0.0001) |

**The college rows flatter and hide.** See the second look: without a fault in the 2013 file they read -0.059 to +0.033,
and -0.040 to -0.033.

## A second look at college football, after the scores were seen

The 2013 college file files 6,132 extra-point tries as plays, with a down of -1. No other season has any, so no
model learned them, and each one makes a jump and a jump back. Scored again without those rows, same choices, same rule:

| Model | Today | Chosen's | Nearer zero by | Change in log loss | Passes |
|---|---|---|---|---|---|
| No spread, carried 0.9 | -0.059 | +0.033 | 0.027 (0.017 to 0.037) | -0.0001 (-0.0001 to -0.0001) | yes |
| Spread, averaged | -0.040 | -0.033 | 0.007 (0.006 to 0.009) | -0.0002 (-0.0005 to 0.0001) | yes |

This is the fairer reading. It was made after the first, so it is a check on it and not a second test.

## What it says

- **Noise is part of the cause, not all of it.** Averaging eight boosters, which only removes noise, takes away about half
  of the give-back in the NFL without the spread and a fifth or less in the two models with the spread. The
  rest is something else, and this study does not say what.
- **Carrying hides the give-back more than it cures it.** Moving only 90% of the way on every play adds about 0.09 to the
  correlation of any series. That turns -0.06 into +0.03: nearer zero, now on the other side. At 0.8 it is already +0.09 to +0.14.
  It also means a touchdown shows 90% of its effect at once and the rest over the next plays.
- **Stiffer trees did not help.** They read about the same or worse than today's, and never scored clearly better.
- **Log loss barely moves**, by 0.0002 at most for the chosen ones. Nobody watching a chart would see it in the score.
- All eight contenders are in the result files, and the direction held in every test season.

## If we wanted it

Averaging is the honest one to take to the next planned refit: it scores as well, and costs eight times the file and the
scoring time. Carrying is a display choice at best, and the numbers don't call for it. Neither is proposed as a change now.

## Limits

- The first study set 0.05 as the size that matters. The models with the spread, today, are at -0.063 in the NFL and
  -0.040 in college without the 2013 tries, so there is little to win in the first place.
- "Today" is this study's own fit of today's model on 2016 to 2022. It follows the published numbers of 2026 at 0.994 or
  better, with an average gap of 0.014 (college) to 0.026 (NFL).
- The NFL files are due to be rebuilt; the hashes of the ones read are in the result file.
- 2013 to 2015 and 2026 are now used up for this question in both leagues.
