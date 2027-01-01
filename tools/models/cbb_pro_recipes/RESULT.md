# College player rating recipes: results

Development scores, January 1, 2027, on the corrected possessions. Nothing published reads this folder.

Squared error of each floor's margin per 100 possessions, below zero is better, with a 95% range over whole games.
"Later" rates on games through February 1 and scores the rest of the season; "next" rates a season and scores the
next one. Seasons 2015 to 2020 and 2022, every setting chosen on earlier seasons only. These seasons are used up for
these recipes. 2023 to 2026 were never scored here.

| Recipe | Men, later | Men, next | Women, later | Women, next |
|---|---|---|---|---|
| SKILL against three-season RAPM | -4.22 | -4.03 | -9.08 | -3.67 |
| ROLE against three-season RAPM | -4.80 | -2.98 | -8.08 | -1.35 |
| The fixed mix against three-season RAPM | -6.98 | -5.62 | -12.68 | -3.89 |
| The fixed mix against the blended rating, refitted walk-forward | -0.27 (-0.73 to +0.17) | -0.59 (-0.90 to -0.27) | -1.60 (-2.09 to -1.11) | -0.47 (-0.87 to -0.08) |

"Next" scores 2016 to 2020 and 2022: a tuned recipe has no earlier pair of seasons to fit its carry-over factor on for 2015.
The mix is ROLE, MEMORY (SKILL on remembered stats), on/off and CHAIN. MEMORY takes SKILL's place by the rule written first: better
later in the season in both leagues (-0.16 and -0.20) and not clearly worse the next season (+0.03 and +0.11).

Beside the remodeled blend (`cbb_rating_remodel`), 2016 to 2020 and 2022, blend minus mix (`beside.py`):

| Score | Men | Women |
|---|---|---|
| Later, no home edge on neutral courts for the blend (decides) | -1.07 (-1.62 to -0.56) | -0.14 (-0.78 to +0.47) |
| Next, each with its own carry-over and newcomer level (decides) | +1.07 (+0.79 to +1.34) | +1.08 (+0.75 to +1.40) |
| Next, the blend's own scorer | +0.07 (-0.28 to +0.42) | +0.12 (-0.29 to +0.54) |
| The second row with threes at the rate known from earlier seasons | -2.52 (-2.76 to -2.28) | -2.44 (-2.73 to -2.14) |

The rule, written before the scores, asked for a clear lead later in the season in both leagues and no loss the next
season. Neither rating meets it against the other, so the remodeled blend stays the first candidate. The mix without remembered
stats gives the same answer.

With the blend as a fifth member the mix fails for men later in the season (+0.44, +0.05 to +0.86). It beats the blend the next
season on real results in both leagues, but is behind it with threes at their expected rate, so part of that lead comes from
three-point shooting that the expected rates don't explain.

Two faults found in review were fixed after the first scores, and every number above is from after the fix: expected threes in a new
season used a league rate of zero, and a version's first next-season factor was fitted on the season it scored.

`frozen.json` holds the mix's weights and settings as they stood after 2022.
