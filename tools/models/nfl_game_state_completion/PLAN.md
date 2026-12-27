# An NFL completion chance from the game situation alone

Written December 26, 2026, before any number below was computed.

The passing box on an NFL game page has expected completions, expected completion percentage and completion percentage
over expected (CPOE). All three are empty, because our NFL model needs the depth of the throw and ESPN gives none for
a pass that was not caught. College football solved this with a second model that reads only the situation: down,
distance, field position, score, clock, quarter, home or away, and whether it is a passing down. This study fits the
NFL twin and asks if it is good enough to fill those columns.

It is a weak model by nature. The college one ranks a completed pass above an incomplete one 56.7% of the time, against
76.4% with the depth of the throw. So the question is not only "does it beat a constant" but "is CPOE built on it
better than the plain completion percentage".

## Data

nflverse's published plays, `pbp/play_by_play_<season>.parquet`, 2006 to 2025 as they stood on December 26, 2026
(sha256 in `result_situation.json`). None of our own NFL files is read: they are being rebuilt today. There is no fallback to
them; a missing nflverse file stops the study.

Rows: every pass thrown (`play_type` "pass", `pass_attempt` 1, no sack, no two-point try), regular season and playoffs.
Spikes are left out, as nflfastR leaves them out. No receiver or throw depth is asked for, so the seasons 2006 to 2008,
where nflverse names no receiver on most incompletions, are whole here. Label: `complete_pass`.

What was looked at before writing this: row counts, missing values and the completion percentage of 2006, 2008, 2010,
2014 and 2018, which rises from 60% to 65%. No test season was looked at.

- **Choose:** 2018 to 2022, each season scored by a model fitted on the seasons before it.
- **Test, scored once:** 2023, 2024 and 2025, each scored by a model fitted on the seasons before it.

2026 is not read: it is not over.

## Models

Settings are the college model's: learning rate 0.025, depth 4, `gamma` 5, 80% of rows and columns, `min_child_weight`
6. Three contenders:

- **Situation:** the eight inputs, fitted on every season from 2006.
- **Situation and era:** the same plus the season groups our other NFL models use (up to 2013, 2014 to 2017, since 2018).
- **Recent:** the eight inputs, fitted on the last eight seasons only.

**Choice:** the contender and number of trees (50 to 800, in steps of 50) with the lowest log loss over 2018 to 2022.

Two plain rivals:

- **Constant:** the completion percentage of the season before.
- **Table:** the completion percentage by down and distance (1 to 2, 3 to 6, 7 to 9, 10, 11 to 15, 16 or more) in the five
  seasons before.

## Rule, on the test seasons

The model passes if all four hold. Ranges are 95% from 1,000 resamples of whole games.

1. **It beats both rivals:** its log loss minus the constant's, and minus the table's, each has a range below zero.
2. **It is honest:** in each tenth of its chances, and in each down, each quarter, home and away, and each fifth of the
   field, the chance and the outcome differ by at most 2.5 points; over all passes by at most 1.5.
3. **It is steady:** no single test season is off by more than 2 points overall.
4. **It earns its place in the box:** over games in which a passer threw at least 15 times, CPOE built on it agrees
   better with nflverse's own CPOE, which knows the depth of each throw, than the plain completion percentage does. The
   difference between the two correlations has a range above zero.

If 1 to 3 hold and 4 fails, the columns could be filled honestly but would tell a reader nothing that completion
percentage does not. That counts as a fail.

Also reported: how much the expected percentage differs between passers, by game and by season; the year-over-year
correlation of CPOE against completion percentage; and the ranking score (AUC).

## What a pass does not do

It changes no page and ships no model. The box is scored from ESPN's plays, so before anything ships the same model has
to be checked on our own rebuilt ESPN plays (clock in overtime, home team, distance at the goal line). Shipping is
Saiem's decision.
