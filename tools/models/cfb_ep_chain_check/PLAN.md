# College expected points: a second estimate by counting

Written December 26, 2026, before any result below was computed. Results go in `RESULT.md`.

## Question

The shipped `ep_model` is a seven-class booster: the next score in the half is a touchdown, field goal or safety for
either side, or nothing. Its expected points (EP) are the point-weighted sum of the seven chances. A booster can carry
the wrong chances and still give the right sum. Does a different kind of estimate, built from play-to-play counts
alone, agree with it?

## The second estimate

An absorbing Markov chain (Goldner's construction, extended across possessions so that it estimates the same quantity
as the shipped model).

- A state is the situation before a scrimmage play: down (4), distance (1-3, 4-6, 7-9, 10, 11 or more), yards to the
  end zone (1-4, 5-10, then every 10) and time left in the half (over 15 minutes, 5 to 15, 2 to 5, under 2).
- From each play the chain moves to the next scrimmage play of the same half, with a flag for a change of possession,
  or ends in one of the seven outcomes: a score in between, or the end of the half.
- The seven chances of each state solve the linear system `A = K A + F swap(A) + R`: `K` keeps the ball, `F` gives it
  to the other team (which swaps "for" and "against"), `R` ends the chain.
- Score margin is not in the state. The shipped model's chances are averaged over the same plays, so both sides
  average over the same margins.

## Data

Published `espn_cfb_pbp`, 2014 to 2025, regulation only. Plays without a down, distance or yard line, kickoffs,
timeouts and conversion tries are not states. The shipped model was trained on these seasons, and the chain is counted
on them, so this is a check of structure, not a held-out score, and uses up no season. A half is left out when its
score ever goes down or moves by an amount no single score explains.

Third column: the next score that happened, averaged over the same plays. It needs no model and decides who is right.

## Ranges

Games are resampled 200 times. A state counts with 500 or more plays. A gap is real when it is outside the
simultaneous 95% range over all counted states (largest absolute standardized gap).

## Rules, fixed in advance

1. **Whole mix.** Averaged over all plays, no class differs by more than 0.010, and EP by no more than 0.10 points.
2. **EP by state.** States where EP differs by a real gap of more than 0.25 points hold at most 5% of plays.
3. **Mix by state.** States where any class differs by a real gap of more than 0.030 hold at most 5% of plays.
4. **Who is wrong.** The shipped model is at fault in a state only if it also misses what happened there by the same
   real margin (0.25 points, or 0.030 for a class). It has a structural fault if such states hold more than 5% of
   plays. If 2 or 3 fails and the shipped model still matches what happened, the chain's own assumption (that only the
   listed situation matters, not how the team got there) is what failed, and the write-up says so.

Reported either way: states with the right EP and the wrong mix (EP within 0.25, a class off by more than 0.030), the
same table by season group (2014-2017, 2018-2021, 2022-2025) and by time bucket, and the chain without the time bucket.

Nothing ships from this. A fault becomes a proposal for the next planned refit, which needs its own yes.
