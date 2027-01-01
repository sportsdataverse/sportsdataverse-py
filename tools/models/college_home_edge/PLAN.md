# The home edge in the college team ratings: plan

Written January 1, 2027, before any number below was computed on the seasons it is scored on. Saiem approved building and
comparing the fix on January 1, 2027. Nothing is published by this work.

## The fault

`adjust_efficiency` works in points per 100 possessions and takes `LeagueConstants.hfa` out of each game: +hfa for the home
team's net, -hfa for the away team's. `hfa` is fitted in points a game (2.93 men, 2.64 women, on 2024). A game has about 70
possessions, so the same edge per 100 possessions is larger. The men's was measured at 4.53 in `mbb_team_insights` (crowd-size
version). The ratings therefore leave part of the home edge in, and a team that has played more home than road games is
rated too high. The adjustment ledger uses the same number.

## The fix

A separate constant, `home_edge`, in points per 100 possessions, that only the ratings engine and the ledger read. `hfa` stays
what it is, in points, for everything that predicts a margin. Until Saiem decides, `home_edge` is unset and the engine does what it
does today.

## Measuring it

Per season and league, one row per game (home net efficiency on the two teams and a home indicator, 0 at neutral sites), ordinary least
squares. At a given edge its team effects are the engine's own fixed point, so this asks which edge leaves no home bias in the
engine's own misses. 
Ratings are linear in the edge at the fixed point, so a season is walked at two edges and read at any other by the straight line between
them; one season is walked at its own edge to check that.

The constant is the mean of the seasons 2012 to 2022 without 2021 (no crowds), each weighted by its games.
Every other season is described only.

## What is scored, on which seasons

2014 to 2022 without 2021, each season with an edge and a rating scale fitted only on the seasons before it (from 2012), with
`rating_ideas.py`'s walk: every game from ratings of the games before its date, preseason prior included. 2023 to 2026 are used up
for rating ideas and are not scored. The standing 2024 and 2025 gates of the test suite are run as they are.

The fix is a correction of units, so it has to show that the fault is real, that it goes away, and that it does no harm. Per league, all of:

1. **The fault is there today.** The home team's miss (actual less expected margin), on the two teams' difference in
   (home games - road games) / games so far, has a slope below 0 with its 95% range (clustered by date).
   The regression has an intercept and the rating gap in it: strong teams play more at home in the fall, and the gap's own scale is not
   what is being tested.
2. **It goes away.** With the fix the same slope is closer to 0, and its 95% range includes 0.
3. **No harm.** The log loss change has a 95% upper bound of at most +0.0005; no season is worse by more than 0.001; the average
   miss on a margin is at most 0.02 points worse.
4. **Gates.** Every existing gate of the ratings, projection and bracket tests passes with the fix on, at its present floor.

If one fails, say which, and change no floor.

## Seasons held back for other tests

- **Women's 2027 is not loaded at all.** Its regular season through January 31 is the one-time test of the women's `hfa` refit, scored
  on or after February 2, 2027, and nothing about the women's home edge ships before that. That test rebuilds the ratings with `hfa`
  in the engine, so `home_edge` has to stay unset for women until it has run.
- **Men's 2027 is used for one thing only:** how far the ratings move. Neither the edge nor any miss is measured on it.
- 2023 to 2026 get no forecast score here. Their edge per season is described, after the constant is set.

## Described, never chosen on

How far each team's rating and rank moves in every published season, and which teams move most; what the constant
against the season's own edge changes; what the fitted `em_scale`, `hfa` and `margin_sd` become; and what reads the ratings.
