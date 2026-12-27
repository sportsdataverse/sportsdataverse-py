# One expected goals model for the NHL and the PWHL, or one each? The result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result.json`. Nothing here ships.

## Answer: one each. The joint model fails both halves of the rule

| Log loss per shot | Shots | One each | One for both, league marked | Change (95% range) | Asked for |
|---|---|---|---|---|---|
| PWHL | 19,528 | 0.25174 | 0.25173 | -0.00001 (-0.0014 to 0.0014) | range below zero: **no** |
| NHL | 272,044 | 0.28324 | 0.28340 | +0.00016 (0.00006 to 0.00025) | range ending by 0.0002: **no** |

In the PWHL it is a tie: 270,000 NHL shots add nothing that about 15,000 PWHL shots don't already say. The NHL loses a
little, though far too little for anyone to notice. There is no reason to join them.

## What it says

Reported beside the verdict, on the PWHL's shots (change against its own model):

| Model | Log loss | Change (95% range) | Goals for each one expected | Area under the curve |
|---|---|---|---|---|
| The PWHL's own | 0.25174 | | 1.00 | 0.712 |
| One for both, league marked | 0.25173 | -0.0000 (-0.0014 to 0.0014) | 0.99 | 0.715 |
| The NHL's, corrected by PWHL shots | 0.25201 | +0.0003 (-0.0013 to 0.0019) | 0.99 | 0.714 |
| One for both, no mark | 0.26613 | +0.0144 (0.0114 to 0.0174) | 0.80 | 0.669 |
| The NHL's as it is | 0.27718 | +0.0254 (0.0213 to 0.0297) | 0.75 | 0.646 |

- **Never use an NHL model on PWHL shots as it is.** It expects a third more goals than are scored, and it also ranks the
  shots worse. A joint model without the league's mark has the same fault, smaller.
- With the mark, or with a correction on top, the damage goes away and nothing is gained.
- **2027 alone**, from models fitted on 2024 to 2026: 1,588 PWHL shots, the joint model worse by 0.0023 (-0.0022 to
  0.0076). Too few to decide anything, as the plan said.
- Goals for each one expected move from season to season in both leagues, whichever model is used: 0.93 to 1.11 in the PWHL
  and 0.96 to 1.04 in the NHL.

## Limits

- Some of the gap between the leagues is the feeds, not the hockey. The PWHL's blocked shots sit farther from the net (50
  feet from the center line on average, against 66 in the NHL's), which looks like the spot of the shot against the
  spot of the block. And 2.9% of its goals carry the same second as the play before (0.07% in the NHL).
- These models use only what both feeds record. Our shipped NHL model has more inputs and is better than the one here.
- Twenty PWHL periods in 15 games were recorded the wrong way round, with most shots in the shooter's own half. They were
  turned around here; the released files still hold them as recorded. No NHL period needed it.
- 2024 to 2027 are now used up for this question.
