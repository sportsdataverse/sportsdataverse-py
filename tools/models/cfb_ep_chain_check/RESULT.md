# College expected points against a chain built from play counts: the result

Run December 26, 2026, with the rules in `PLAN.md` unchanged. 1,582,827 plays in 10,295 games, 2014 to 2025; 596
halves left out because their scores don't add up. 496 situations have 500 or more plays and hold 96.4% of all plays.
Numbers: `result.json` and `states.csv`. To repeat it:

    python tools/models/cfb_ep_chain_check/check.py --pbp-dir <play_by_play files> --out <folder>

## Answer

The shipped model has no structural fault. The chain disagrees with it, but where they disagree, what really happened
sides with the shipped model. **Nothing to change.**

| Averaged over all plays | Chain | Shipped model | What happened |
|---|---|---|---|
| Touchdown for | 0.417 | 0.402 | 0.407 |
| Touchdown against | 0.204 | 0.206 | 0.204 |
| Field goal for | 0.170 | 0.173 | 0.172 |
| Field goal against | 0.065 | 0.069 | 0.067 |
| Safety for | 0.003 | 0.003 | 0.003 |
| Safety against | 0.002 | 0.003 | 0.002 |
| No more scoring | 0.138 | 0.143 | 0.145 |
| Expected points | 1.805 | 1.684 | 1.740 |

| Rule | Limit | Chain against model | What happened against model |
|---|---|---|---|
| 1. Largest gap in a class, whole mix | 0.010 | 0.015, fails | 0.005 |
| 1. Gap in expected points, whole mix | 0.10 | 0.12, fails | 0.06 |
| 2. Plays in situations with a real gap over 0.25 points | 5% | 22.9%, fails | 0.6% |
| 3. Plays in situations with a real gap over 0.030 in a class | 5% | 27.5%, fails | 0.7% |

Rule 4 decides who is wrong. The last column is far under 5%, so the shipped model is not at fault. The chain's own
assumption is: that only down, distance, field position and time matter, not which teams are playing.

## What the chain gets wrong

- Its largest misses are third and fourth downs deep in a team's own end with more than 15 minutes left. On 4th and 11
  or more from the 71 to 80, the chain says -1.69, the model -2.49, and -2.36 happened.
- The gap grows with the time left (0.02 points under two minutes, 0.18 with more than 15 minutes). Every step of the
  chain starts again from an average team, so over a long half it forgets that a team in a bad spot is, on average, a
  worse team. This explanation fits the pattern but was not tested by itself.
- Leaving time out of the chain doesn't help: a gap of 0.11 points overall, and 22.5% of plays in situations with a
  real gap.

So a chain of this kind should not be used as a second opinion on expected points. Comparing with what happened, by
situation, is the better check, and it needs no model.

## Two small things about the shipped model

Neither is a fault under the rules. Both are for the next planned refit.

1. It runs slightly low: 0.06 points a play over all seasons, 0.01 in 2014 to 2017, 0.09 in 2018 to 2021 and 0.07 in
   2022 to 2025.
2. Four real gaps in expected points and eight in the mix hold 1% of plays. The clearest ones are second downs between
   the 11 and 30 in the last two minutes, and fourth and short near the goal line, where it expects more field goals
   and fewer touchdowns than there were (fourth and 1 to 3 from the 5 to 10: 0.51 field goals expected, 0.43 seen).

The right sum from the wrong mix, the worry behind this check, shows up in 0.3% of plays against what happened.

## Limits

The model was trained on these seasons, so this tests its structure, not how it does on new games. No season was used
up. The model's chances depend on the score margin and other inputs; the table averages over them.

## A play-by-play fault found on the way

Scoring the plays again with the shipped model gives the published `EP_start` to within 0.000002 on every play but
three. All three are penalties with 3 to go at the 3, published at 0.92 points, which looks like the value of an extra
point: games 400941799 and 400945277 (2017) and 401405144 (2022). The model gives 5.7 to 5.9.
