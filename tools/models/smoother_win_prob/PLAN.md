# Would a smoother win probability miss less in runs? (ACC-2026-0201, item 3.2, follow-up)

Written December 26, 2026, before any number below was computed.

`tools/models/football_error_runs` found that our football win probability gives back part of its last move: the
change on one play and the change on the next correlate at -0.05 to -0.08, where a correct model promises zero. One
reading is noise: two plays in a row are scored by a model that jumps a little from one input to the next. This
study asks if a smoother model of the same inputs takes that away without scoring worse.

## Data

The published plays: `nfl_model_pbp/nfl_pbp_train_<season>` and `espn_cfb_pbp/play_by_play_<season>`, 2013 to 2026,
as they stood on December 26, 2026 (sha256 in `result.json`; the NFL files are due to be rebuilt). Regulation only, and
quarter ends and timeouts are dropped, as in the study before. Tied games count as half a win when scoring
and are left out of fitting.

The published win probability of 2016 to 2025 was measured by the first study, so those seasons are not a test here.

- **Fit:** 2016 to 2022.
- **Choose:** 2023 to 2025.
- **Test, scored once:** 2013 to 2015 and 2026 (to December 25). 2013 to 2015 are older than the fit, which is fair for
  this question: nothing about a later season helps on them.

## Models

Four in all: each league, without and with the point spread. Every contender is fitted here on the fit seasons, with
the inputs our shipped models use. Nothing shipped is changed.

- **Today:** one booster with today's settings and number of trees.
- **Averaged:** the average, on the log-odds scale, of eight such boosters, each fitted on a random half of the games.
- **Stiff:** one booster with a leaf of at least 200 units of weight, half the learning rate and twice the trees.
- **Averaged and stiff:** both.
- **Carried:** today's booster, then `g` times this play's log-odds plus `1 - g` times the carried value of the play
  before, within a game, for `g` of 0.9, 0.8, 0.7 and 0.6. It only looks back. This one can hide a reversal by being
  slow, which is why it must also score as well.

**Choice**, per model, on 2023 to 2025: of the contenders whose log loss is at most 0.0005 above today's, the one whose
lag 1 correlation is nearest zero.

## Rule, on the test seasons, per model

The chosen contender passes if both hold. Ranges are 95% from 1,000 resamples of whole games.

1. **It misses less in runs:** the size of today's lag 1 correlation minus the size of the chosen one's is above zero,
   range included.
2. **It scores no worse:** its log loss minus today's has a range that ends at or below 0.001.

If the contender chosen is today's own, that model fails.

Also reported: every contender on the test seasons, for reading only; whether the correlation falls under 0.05, the
size the first study set as the one that matters; and how far this study's version of today's model is from the
published numbers of 2026.
