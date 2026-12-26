# Aging curves that fill in the seasons after players leave (ACC-2026-0201, item 3.3)

Written December 26, 2026, before any number below was computed.

Our aging curve (`build_aging_deltas`, behind `nba_career_trajectory`) averages the change of players seen at two ages
in a row. Players who decline leave, so their next change is never seen. Multiple imputation fills those seasons in
from a model of each player's career, several times over, and averages. This study asks which one gets closer to the
truth when the truth is known.

## Data

`nba_stats_player_season_stats`, regular seasons 1997 to 2026, as they stood on December 26, 2026 (sha256 in
`result.json`). A season counts with at least 300 minutes, as today. The value is today's box score value per 100
(`box_value_per100`), minus the league's average for the season weighted by minutes. The WNBA is left out: its released
season statistics with ages hold 2026 only.

This tests a method on seasons that are already known. Nothing is forecast, so there is no season to hold out, and it
says nothing about how well a curve predicts one player.

## Test: hide seasons we have, then see who finds them

1. **Players:** the 131 who played at least 300 minutes at every age from 24 to 34. Their average at each age, against
   age 24, is the truth.
2. **Who leaves:** a logistic model of not reaching 300 minutes the next season, from value, log of minutes, age and age
   squared, fitted on every player season from ages 24 to 33 before 2026. Its constant is moved until the average share
   gone by 34 equals the real one: the share of players with a counted season at 24, by 2016, who have none at 34.
3. **Hide:** draw who leaves and when, and drop everything after. 300 draws. Each starts from a resample of the 131
   players, whose own average is that draw's truth, so the ranges hold the luck of the players and of the leaving.
4. **Curves from what is left:**
   - **Today's:** average change between ages, weighted by the smaller of the two seasons' minutes, added up from 24.
   - **Today's, unweighted:** the same with players counted equally, as the truth counts them.
   - **Filled in:** 20 imputations from a cubic in age with a level for each player (Bayesian, flat priors on
     the curve), then the average of all players at each age. This is the version in the literature.
   - **Filled in, with a slope:** the same, and each player has a slope in age too.
   - **Those still playing:** the average of whoever is left, for scale.
5. **Miss:** root mean square error against the truth over ages 25 to 34.

## Rule

Filling in (the version with a level for each player) passes if its miss is smaller than that of today's curve **and**
of the unweighted one, each by a 95% range over the 300 draws that leaves out zero.

**Harder case, reported beside it and not part of the verdict:** the same, but who leaves depends on the season that will
never be seen (next year's value in place of this year's). Filling in assumes this doesn't happen.

## Also reported

Both curves on all players, ages 20 to 38: the peak age, and the loss from 27 to 34 with its range (Rubin's rules for the
filled-in curve, resampled players for today's). No curve in the package is changed.
