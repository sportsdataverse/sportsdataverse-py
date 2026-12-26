# Little-used players in plus-minus ratings: the rule, written before any result

Written December 26, 2026, before any model below was fitted. Only column names, row counts and the share of rows
with ten known players had been read. ACC-2026-0201, idea C. Nothing here ships: a pass is a proposal for a later,
separate decision.

## The question

Watts, Pipping-Gamón and Wyner (2026, arXiv 2608.19454) leave little-used players out of an NBA plus-minus fit, then
add a flag for how many left-out players each side has on the floor. Against leaving them out silently, the flags cut the
miss on late-season game margins from 12.897 to 12.856 points and won 13 of 16 seasons. Our ratings do neither: every
player gets a column, and the ridge pulls a player with few possessions toward zero. So the question for us is whether
flags beat **what we ship**, not whether they beat silence.

## Three ways to treat a little-used player

Every fit is the shipped ridge on points per possession, offense and defense columns, with the league's shipped penalty
(`RAPM_PENALTY` for the NBA and WNBA; 1,000 and a home term for college).

- **Own column** (shipped): every player seen in the training games has one. Someone never seen counts as average.
- **Left out**: players under the line have no column. Their possessions stay in.
- **Flags**: as left out, plus ten columns: one to five left-out players on offense, one to five on defense. A player
  never seen in training counts as left out. The flags have their own penalty, a multiple of the players'.

A player is under the line when his share of his games' possessions, averaged over the training games he appeared in, is
below 10%, 20% or 30% (about 5, 10 and 15 minutes of an NBA game). The multiple is 0.5, 1, 2.2 or 5. Both are chosen
once for each league, by the lowest squared miss on game margins over the tuning seasons, for the flags. "Left out" gets the
line that suits it best, chosen the same way.

## Data and split

- NBA and WNBA: `nba_stats_possessions`, `wnba_stats_possessions`, regular season. College: `ncaa_mbb_possessions`,
  `ncaa_wbb_possessions`, Division I opponents, names linked with `link_floor_names`. Possessions with all ten players known.
- Seasons are named by the year they end. Tuning: NBA 2005 to 2010, WNBA 2003 to 2008, college 2011 to 2013. Scored once:
  NBA 2011 to 2025, WNBA 2009 to 2025, men's and women's college 2014 to 2025. 2026 is not read, so one season is left.
- Inside each season, games are ordered by date. The first three quarters train; the last quarter is predicted, using the
  players who were really on the floor. A date is never split.

## Measure and pass

The miss is the real minus the predicted home margin over a game's kept possessions. The gain is the mean squared miss of own columns
minus that of the flags. Ranges are 95%, from 2,000 resamples of whole games within season, seed 20261226. Each league is
judged alone and **passes** if all three hold:

1. the range of the pooled gain is above zero;
2. the flags are better in at least two thirds of the scored seasons;
3. the gain is at least 5% of what own columns gain over predicting the training average for everyone.

The third is the size worth taking a rating away from little-used players for. Also reported, outside the pass: flags against
left out (the paper's own comparison), left out against own columns, and the miss in points.

A fail closes the question for these seasons; nothing is adjusted and scored again.

## Added before any scored season was read

December 26, 2026, after the first tuning run in the NBA and WNBA. Both picked the smallest multiple, 0.5, the end of the list. So
the list now also holds 0.05, 0.1 and 0.2, for every league. The lines, seasons, measure and pass stay as they were.
