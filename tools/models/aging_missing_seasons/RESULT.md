# Aging curves that fill in the seasons after players leave: the result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result.json`. Nothing here ships, and
`nba_career_trajectory` is unchanged.

## Answer: fails, by a hair

Filling in misses the true curve by less than half as much as today's method. But the range of the difference from
today's just includes zero (-0.03 to 1.77), and the rule asked for one that doesn't.

Average miss over ages 25 to 34, in points of box score value per 100 (95% ranges over 300 draws):

| Curve | Miss | Error at 34 | Smaller miss for the filled-in curve? |
|---|---|---|---|
| Today's | 1.70 (0.57 to 2.84) | -2.8 | by 0.89 (**-0.03** to 1.77): not clear |
| Today's, players counted equally | 2.04 (1.01 to 3.29) | -3.4 | by 1.23 (0.33 to 2.04): yes |
| **Filled in** | **0.81** (0.29 to 1.63) | -0.8 | |
| Filled in, with a slope for each player | 1.00 (0.35 to 2.05) | -1.5 | |
| Those still playing | 2.27 (1.10 to 3.76) | +4.0 | |

The test: 131 NBA players with a counted season at every age from 24 to 34. Seasons were hidden from them as if they had
left the way other players leave (76% gone by 34, 75% in real life).

## What it says

- **Today's curve falls too fast.** Players leave after a bad season. Part of a bad season is bad luck, and the rebound
  that would have followed is never seen, so the averaged changes lean down. At 34 it is 2.8 points too low.
- **Averaging whoever is left errs the other way**, by 4 points: only the good ones are left.
- **When leaving also depends on the season nobody sees**, the order stays the same and the gap is again not clear:
  0.65 against 1.26, better by 0.61 (-0.25 to 1.58).

## The same curves on all 2,014 players, ages 20 to 38

| Curve | Peak age | Lost from 27 to 34 |
|---|---|---|
| Today's | 26 (25 to 27) | 7.6 (6.5 to 8.9) |
| Filled in | 27 | 4.4 (3.6 to 5.2) |
| Filled in, with a slope for each player | 26 | 6.7 (5.8 to 7.6) |

The peak is safe to quote: every method puts it at 26 or 27. The size of the decline is not. The two ways of filling in
disagree by more than their own ranges, so the answer depends on the shape assumed for players nobody saw.

## Limits

- The 131 players lasted, which is what makes their truth known. They may age differently from those who didn't.
- The value is a box score one, against the league average of each season. It says little about defense.
- One league. The WNBA's released season statistics with ages hold 2026 only.
- This checks an average curve, not a forecast for one player.

## What would change the answer

Not another run on these players: they are used up for this question, and the limit stays. A fair second test needs other
players, such as the WNBA's once its past seasons are released, or a rule for one player's next season.
