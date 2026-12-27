# When should a trailing college team foul? The rule, written before any result

Written December 26, 2026, before any win was joined to any foul. Only column names, play types and one game's plays had been
read. ACC-2026-0201, idea F. Nothing here ships: a pass is a proposal for a later, separate decision.

## The question

Sengupta (2025) compares the points a men's team is expected to score on a free-throw trip and on a normal possession, for one
season, and calls fouling right when the trip is worth less. That leaves out the clock, which is the reason teams do it. Here the
measure is winning: from the same score and time, do trailing teams that foul at once win more often than those that play
defense, and from what moment on?

## Data

- ESPN play-by-play (`espn_mbb_pbp`, `espn_wbb_pbp`), men and women apart. Seasons are named by the year they end.
- Setting the rule: men 2010 to 2023, women 2016 to 2023 (women played halves before 2015-16). Scored once: 2024 to 2026.
- Games with a missing final score, or whose plays do not end on it, are left out.

## One row

The leading team gains the ball in the last three minutes of regulation, 15 to 180 seconds left, ahead by 1 to 12, and the
next foul on the defense brings free throws: it has at least six fouls in the half (men) or four in the quarter (women).
Gaining the ball means the trailing team made a basket or its last free throw, lost the ball, or missed and the leader took the
defensive rebound.

- **Fouled at once:** the first thing recorded for the possession is a foul on the defense, within 8 seconds.
- **Played defense:** everything else.

A coach's choice can't be seen when the ball changes hands first, so two versions of "played defense" are scored:
**all** of them, and **only those still going after 8 seconds**. The first gives defense credit for quick steals on
possessions where a foul was coming, the second leaves out quick steals and quick baskets. The answer must hold in both.

## Rule

- A logistic regression of the trailing team's win on margin, time, their mix (margin over the root of the time left, margin
  times it), a mark for margins of 1 to 3, 4 to 6 and 7 to 9, how the ball was gained, and the pregame strength gap (a ridge of season
  margins, with the game itself taken out). Fouling enters alone and with margin, root time and their product. L2
  penalty 1 on standardized inputs.
- The rule says **foul** where the fitted effect of fouling is above zero, else **defend**. It is set on the setting seasons, on the
  "all" version.

## Test

On 2024 to 2026, the same regression without the foul terms, plus one foul effect where the rule says foul and one where it
says defend. Effects are given as average changes in win chance, over the rows of each side. Ranges are 95%, 500 resamples of whole games,
seed 20261226. For men and for women, the rule **passes** if in both versions

1. where it says foul, fouling raises the chance to win, range above zero; and
2. where it says defend, fouling lowers it, range below zero.

A side with fewer than 200 fouled or 200 not-fouled test rows can't be judged, and the rule then can't pass; the other side is still
reported. Also reported, outside the pass: points allowed and seconds used by each choice, how often teams foul on each side of the
rule, and the first moment the rule says foul at each margin.

## What this can't show

Teams choose when to foul. Two teams in the same spot can differ in ways the plays don't hold: who has the ball, foul
trouble, timeouts, a press already on. A pass says the pattern holds in new seasons, not that fouling causes it.
