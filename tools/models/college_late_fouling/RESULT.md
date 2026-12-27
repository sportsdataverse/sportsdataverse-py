# When should a trailing college team foul? The result

Rule set on December 26, 2026, on men 2010 to 2023 (188,641 possessions, 58,978 fouled at once) and women 2016 to 2023 (43,844 and
14,827), as `PLAN.md` says. Numbers: `result.json`. Nothing here ships.

## Answer: no rule comes out, and play-by-play alone can't give one

The fitted rule says "defend" at every margin and every moment, for men and women. A rule that never says foul can't pass, so **the test
seasons, 2024 to 2026, were not read** and stay clean for a better design. That is a departure from the plan in one respect: it
would still have reported the "defend" side.

## Why "never foul" is not advice

What stands beside a foul decides the sign. `PLAN.md` named two versions of "played defense"; on the setting seasons they disagree where
it matters. Change in the trailing team's win chance from fouling at once, in points, all margins from 1 to 12 together (95% range):

| Seconds left | Men, against all | Men, against those still going after 8 s | Women, against all | Women, still going |
|---|---|---|---|---|
| 15 to 29 | -1.5 (-2.0 to -1.0) | 0.2 (-0.3 to 0.7) | -1.5 (-2.3 to -0.8) | -0.3 (-1.3 to 0.5) |
| 30 to 59 | -0.2 (-0.6 to 0.2) | 0.5 (0.1 to 1.0) | -1.1 (-1.7 to -0.4) | -0.6 (-1.2 to 0.2) |
| 60 to 89 | -0.1 (-1.0 to 0.7) | 0.2 (-0.6 to 1.1) | -0.8 (-2.4 to 0.7) | -0.6 (-2.0 to 1.0) |
| 90 to 119 | -0.7 (-1.7 to 0.4) | -0.4 (-1.5 to 0.7) | -0.8 (-2.9 to 1.2) | -0.7 (-2.8 to 1.5) |
| 120 to 180 | -1.9 (-2.9 to -1.0) | -1.8 (-2.8 to -0.7) | -3.7 (-5.2 to -2.0) | -3.7 (-5.4 to -1.9) |

- **Late, a team trying to foul sometimes steals the ball first.** The first version books that steal as defense, so
  fouling looks bad; the second drops it, so fouling looks fair. The truth lies between, and the plays do not say where.
- **With more than two minutes left the two versions agree:** teams that foul at once win less often. Even that can be the kind of
  team that fouls then, not the foul.
- **The price of a foul:** fouled possessions give up 1.47 points for men against 1.01 when defending (women 1.54 and 0.91), and take 4 seconds
  against 20 (women 3 and 18).

## What would settle it

A mark for when the defense *starts trying* to foul (video or tracking), or a comparison of teams by their coach's habit instead of by single
possessions.

## Choices the plan left open

Only personal fouls count toward the bonus. A basket with a foul is a gain once the free throw is taken. An
offensive foul written after its own turnover is not read as a foul to stop the clock, but it counts toward the bonus. The strength ridge has penalty 2.

## Corrected after the first run

A review found that such a foul was not counted yet when the bonus was checked, and that a game was kept when its plays ended on the right
margin but the wrong score. Both were put right and the rule was set again on the same seasons. It still never says foul, and
no effect moved by more than 0.03 points. The first numbers stay in `result.json` under `first_run`.
