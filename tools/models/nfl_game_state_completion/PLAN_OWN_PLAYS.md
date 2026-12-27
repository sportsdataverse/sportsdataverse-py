# Does the model read our own ESPN plays the same way?

Written December 26, 2026 (ET), before any chance below was computed on our plays.

`PLAN_PLAY_TEXT.md` was passed on nflverse's plays. In our box the model would read our own: `espn_nfl_pbp`, rebuilt and
published December 26. This checks that the inputs carry over. It is not a new test of the model: 2023 to 2026 are used up.

Known before writing this, from counts on the 2025 file as it was before the rebuild: 18,283 of nflverse's 18,287 throws are
in ours, and completion, length, side and hit are the same on 99.86% to 99.90% of them. The seconds differ on 5% (our
clock is the end of the play on touchdowns). No chance was computed.

## Data

- Seasons 2023 to 2026, games that both sources hold. Our play id is ESPN's game id followed by nflverse's `play_id`.
- **Our throws:** `pass_attempt`, no sack, no two-point try, no spike. nflverse's: the study's `passes()`.
- The chosen model, `words_and_hit` with 800 trees, fitted on nflverse's plays of the seasons before each season, as it would
  be shipped. Nothing is fitted on our plays.
- A passer's game on our side uses our throws, completions and passer. He is matched to the nflverse passer who shares
  most of his throws in that game.

## Rule

It carries over if all five hold.

1. **Same throws:** each season, at least 99.5% of nflverse's throws are in ours, and at most 0.5% of ours are not in nflverse's.
2. **Same facts:** each season, completion, deep, middle and hit are each the same on at least 99.5% of the shared throws.
3. **Same chance:** each season, the two chances differ by 0.3 points or less on average, and by 2 points or less on at
   least 99% of the shared throws.
4. **Same passer games:** over games with at least 15 throws on nflverse's side, CPOE from our plays and from nflverse's
   correlate at 0.99 or more and are within 1 point in at least 95% of games. A passer game we can't match counts as a miss.
5. **It still earns its place** on 2026: on our plays, CPOE agrees with nflverse's own CPOE by at least 0.02 more correlation
   than our completion percentage does.

The table of eight percentages, the simple alternative, is put through parts 4 and 5 as well, for comparison.

A pass ships nothing. If the final check of the rebuild replaces a file, the comparison is run again on the new one.

## Correction after the first run

The first run (`result_own_plays_first_run.json`) failed parts 1 to 4. Part of that was this script's own fault. It
dropped rows with `two_point_attempt`, but in our plays that flag sits on the touchdown throw before the try: all 324
such rows of 2023 to 2026 that count as a pass attempt are touchdown throws or interceptions returned for touchdowns, and
none is a throw on a try. The filter is removed. It was found by looking at the missing throws after seeing the result, so
both runs are kept. No limit of the rule changed.
