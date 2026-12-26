# Do season simulators need real margins? The result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result.json`. Nothing here ships and no
simulator changes.

## Answer: no league passes. Real margins are lumpy, but who wins hardly depends on it

Test seasons 2021 to 2025. The two-part model, lumpy with heavy tails, had the best score on 2016 to 2019 in every league, so
it is the one judged. Changes are its loss minus today's, with 95% ranges over whole weeks.

| League | Games | Exact margin, log loss: change | Winner, log loss: change | Home win chance moves by | Margins better | Winner no worse | Matters |
|---|---|---|---|---|---|---|---|
| College football | 3,944 | -0.135 (-0.152 to -0.120) | -0.0003 (-0.0007 to 0.0001) | 0.41 points | yes | yes | no |
| Men's college basketball | 26,712 | -0.009 (-0.012 to -0.007) | -0.0001 (-0.0002 to 0.0001) | 0.15 points | yes | yes | no |
| Women's college basketball | 25,533 | -0.014 (-0.016 to -0.012) | +0.0002 (0.0001 to 0.0004) | 0.32 points | yes | yes | no |
| NBA | 6,454 | -0.003 (-0.008 to 0.001) | +0.0016 (0.0011 to 0.0023) | 0.89 points | no | no | yes |
| WNBA | 1,285 | -0.010 (-0.021 to 0.002) | +0.0002 (-0.0002 to 0.0006) | 0.33 points | no | yes | no |

The three college leagues land on the outcome the plan named: right about margins, not worth adding to a simulator
that reports wins.

## Where it would matter: quoting a margin from a simulation

Share of test games decided by each margin, in percent, beside what today's rounded normal expects.

| Decided by | College football | Today expects | Men's college | Today expects | NBA | Today expects |
|---|---|---|---|---|---|---|
| 1 | 3.3 | 3.8 | 4.5 | 5.5 | 4.0 | 5.9 |
| 2 | 3.4 | 3.8 | 6.0 | 5.4 | 5.0 | 5.9 |
| 3 | 10.6 | 3.8 | 6.2 | 5.4 | 5.5 | 5.8 |
| 4 | 3.6 | 3.8 | 5.8 | 5.3 | 5.4 | 5.7 |
| 7 | 8.7 | 3.6 | 5.1 | 4.9 | 5.2 | 5.3 |
| 9 | 1.4 | 3.5 | 4.9 | 4.6 | 5.4 | 4.8 |
| 10 | 4.7 | 3.4 | 4.7 | 4.4 | 4.6 | 4.6 |

- **College football:** never quote "decided by exactly 3" or a chance of winning by a field goal from today's simulator: three-point
  games are almost three times as common as it draws, seven-point games more than twice. The lumpy weights get both close
  (10.1 and 8.0).
- **Basketball:** one-point games are over-drawn everywhere, by a fifth for college men, half in the NBA and 75% to 86% in the women's leagues.
  Other sizes are close.

## What else it says

- **Heavy tails do not earn their place.** Alone they make the winner's score slightly worse in all five leagues, and the
  range is clear of zero in three (NBA, men's and women's college).
- **Lumpy weights without heavy tails** were nearly tied in the choice and were not the ones judged. On the test seasons they move
  college football's home win chance by 0.94 points and men's college basketball's by 0.71, more than the half point the rule
  asks. Reading that as a pass would be choosing after the scores, so it is not one. The men's winner score is better
  by 0.0003 (0.00003 to 0.0006), which nobody would notice.
- **NBA margins have grown wider.** Looked up after the scores: the typical miss of the expected margin (root mean square) was 11.8
  points on 2004 to 2015, 12.7 on 2016 to 2019 and 14.0 on 2021 to 2025. The spread and the lumps fitted on the older years are out of
  date there. The other four leagues moved by a point or less. If an NBA simulator ever draws margins, its spread should
  come from recent seasons.

## Limits

- The expected margin comes from this study's own simple ratings, not from the simulators' ratings. A sharper expected margin would narrow
  the spread and make the lumps matter a little more.
- The weights are per size of margin, whoever is favored. They say nothing about totals or about spreads.
- The NFL is left out because its files were being rebuilt on the day.
- 2021 to 2025 are now used up for this question in all five leagues.
