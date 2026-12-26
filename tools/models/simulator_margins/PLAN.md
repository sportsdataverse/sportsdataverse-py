# Do season simulators need real margins? (ACC-2026-0201, item 3.4)

Written December 26, 2026, before any score below was computed.

The football season simulators draw each game's margin from a normal curve and round it. Real margins are lumpy: football
games end by 3 and 7 far more than by 2 or 9, and basketball games never end level. The basketball simulators draw only the
winner, except in the NBA Cup. This study asks two things: does a margin model that knows this beat the
rounded normal, and would the simulators' output move?

The NFL is left out: its files are being rebuilt today.

## Data

Released ESPN schedules (sha256 in `result.json`): college football (both teams in the top division), the NBA, the WNBA, and
men's and women's college basketball. Completed games with both scores; level basketball scores are errors and dropped.
In basketball, a team needs 10 games in the season, which leaves out visitors from lower divisions and exhibition sides.

- **Fit:** seasons 2004 to 2015 (2002 and 2003 only warm up the ratings).
- **Choose:** 2016 to 2019.
- **Test, scored once:** 2021 to 2025. 2020 is played through for the ratings and not scored. 2026 is not read.

## The expected margin

One rating per team, updated after each game by `k` times the miss, pulled a share `c` of the way to zero between seasons, plus a home
edge `h` on courts and fields that are not neutral. `k`, `c` and `h` are the values with the smallest squared miss on the fit
seasons. A game is always predicted from earlier dates. The spread is one number per bucket of
games played by the less-seen team (0-3, 4-7, 8-15, 16 and up), from the fit seasons, as in `cfb_simulations`.

## Models of the margin, given the expected margin and its spread

- **Today:** normal, rounded away from zero, as `_sample_margins` does.
- **Lumpy:** today's chance of each margin times a weight for its size, rescaled to one. The weight is how often
  that size happened on the fit seasons over how often today's curve expects it, pulled toward 1 by 20
  expected games, and refitted until it settles (10 rounds). Sizes above 60 share one weight.
- **Heavy tails:** Student's t in place of the normal, same variance, degrees of freedom from 4, 6, 8, 12, 20 and 40, picked on the
  fit seasons.
- **Lumpy with heavy tails:** both.

**Choice,** per league, on 2016 to 2019: the smallest log loss of the exact margin.

## Rule, on the test seasons, per league

Ranges are 95%, from 1,000 resamples of whole weeks.

1. **Better margins:** the chosen model's log loss of the exact margin is below today's, range included.
2. **The winner is no worse:** its log loss for the home win is above today's by at most 0.001, range included.
3. **It matters to a simulator:** the chance of a home win moves by 0.5 points or more on average, or the home win's log
   loss is better than today's, range included.

1 and 2 without 3 means: right about margins, not worth adding to a season simulator that reports wins. Only all three
would be a reason to change one. If today's model is chosen, that league fails.

Also reported: every model on the test seasons; the share of games decided by each of 1 to 10 points beside what today's curve
expects, since those would be the wrong numbers if someone quoted margins from a simulation.
