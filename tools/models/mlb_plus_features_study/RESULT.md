# Stuff+ and Command+ with new inputs: result

**Neither candidate meets the rule in [PLAN.md](PLAN.md). Nothing ships.** Stuff+ is far better than the shipped model
across the league, but fails the existing 15-pitcher check and narrowly misses on new pitchers. Command+ passes that
check's rank floor but not its mean, and does not clearly beat the shipped model.

Fitted on 2015-2022, chosen on 2023 ([selection.json](selection.json), committed before the 2024 file was downloaded),
scored on 2024 once ([result.json](result.json)). Correlations are Spearman, with 95% ranges from 2,000 resamples of
whole pitchers.

## 2024

| Stuff+ | Candidate | Shipped | Shipped inputs, 2015-2022 | Pitch type average |
|---|---|---|---|---|
| Existing check, 42 arsenals (floor 0.20) | **0.089, fails** | -0.221, fails | | |
| Existing check, mean (100 ± 0.5) | **99.21, fails** | 100.06 | | |
| League, 526 arsenals | 0.264 (0.177 to 0.347) | 0.048 (-0.035 to 0.132) | 0.124 (0.039 to 0.211) | 0.077 (0.002 to 0.157) |
| Candidate's league gain | | 0.216 (0.106 to 0.322) | 0.140 (0.033 to 0.247) | 0.187 (0.087 to 0.280) |
| New pitchers, 225 arsenals | **0.158 (-0.005 to 0.295)** | 0.004 (-0.124 to 0.121) | 0.179 (0.050 to 0.301) | -0.031 (-0.157 to 0.101) |
| Pitch error (RMSE) | 0.22329 | 0.22820 | 0.22331 | 0.22336 |

| Command+ | Candidate | Shipped | Shipped inputs, 2015-2022 | Pitch type and count average |
|---|---|---|---|---|
| Existing check, 42 arsenals (floor 0.04) | 0.165, passes | -0.060, fails | | |
| Existing check, mean (100 ± 0.5) | **100.63, fails** | 100.00 | | |
| Existing check, corner above middle | passes | | | |
| League, 526 arsenals | 0.221 (0.140 to 0.298) | 0.154 (0.072 to 0.240) | 0.221 (0.139 to 0.300) | 0.050 (-0.030 to 0.131) |
| Candidate's league gain | | **0.067 (-0.018 to 0.151)** | 0.001 (-0.029 to 0.029) | 0.171 (0.086 to 0.256) |
| New pitchers, 226 arsenals | 0.178 (0.030 to 0.318) | 0.055 (-0.083 to 0.195) | 0.178 (0.029 to 0.323) | -0.057 (-0.183 to 0.074) |
| Pitch error (RMSE) | 0.21944 | 0.22064 | 0.21975 | 0.22337 |

| Rule | Stuff+ | Command+ |
|---|---|---|
| a. Every existing check | no | no (mean) |
| b. League gain over shipped and average, both ranges above zero | yes | no (shipped) |
| c. Error below the average's | yes | yes |
| d. New pitchers, range above zero | no | yes |

Predicting one constant gives an error of 0.22335 (Stuff+ pitches), so the shipped Stuff+ predicts single pitches worse
than no model. The candidate's edge there is tiny too: one pitch's result is almost all chance.

## Outside the rule

- **Next season.** For 325 pitchers with 500 pitches in both years, the 2023 score against 2024 runs saved: Stuff+
  candidate 0.282 (0.172 to 0.381), shipped 0.010 (-0.097 to 0.112). 2023 runs saved: 0.244. The candidate's edge over
  that is 0.038 (-0.085 to 0.153), so not shown. Command+: 0.038, shipped 0.055, both below 2023 runs saved.
- **Within one pitch type**, Stuff+ candidate and shipped: four-seamers 0.30 and 0.08, cutters 0.33 and -0.07, sliders
  0.19 and 0.01, changeups 0.06 and -0.24; but sinkers 0.24 and 0.25, sweepers 0.06 and 0.23 (36 arsenals).
- **League mean on the scale**: 100.24 and 100.19.
- **Release point.** Without it the Stuff+ setup scored 0.324 on 2023 instead of 0.387, and 0.232 instead of 0.223 on
  that year's new pitchers. Some of its gain is recognising pitchers.
- Savant's table has 534 arsenals; eight knuckle curves are listed there as curveballs and do not match, as in the
  existing tests.

## Why the shipped models miss

1. **Not the sign.** The target is the batter's run value and the scale turns it round correctly.
2. **Not the recentring.** It moves every score by the same amount, so it cannot change a rank.
3. **Stuff+: the inputs.** Every one is measured against the pitcher's own season average, so every pitcher averages the
   same: under 0.004% of the variance of each is between pitchers, against 25% for raw speed and 35% for spin
   ([explain.json](explain.json)). The model cannot tell a 98 mph fastball from a 90 mph one. With seasons, label and
   size the same and only the inputs changed, 2023 rises from 0.110 to 0.344.
4. **Both: the training data.** 30 heavy-workload pitchers from one season. The same inputs on 2015-2022 take 2024 from
   0.048 to 0.124 for Stuff+ and from 0.154 to 0.221 for Command+.
5. **Command+: the inputs are not the problem.** Telling inside from outside added nothing (0.001 on 2024).
6. **The check itself is noisy.** Drawing 15 busy pitchers from 2023, a model at the candidate's level clears the 0.20
   Stuff+ floor 77% of the time, and one draw's correlation moves by about 0.15 (2023 is also the season it was chosen
   on, so 77% is generous). The check asks 15 regulars to average 100 as well. A Stuff+ that measures quality puts them
   off 100: they land within 0.5 in only 37% of draws. This describes the check. It does not excuse the misses.

## Limits

- 2024 was not untouched: the shipped models' scores on the 15 pitchers were known, and it was in the training data of the
  earlier refit ([refit.md](../mlb_pitching/refit.md)). This study has now used it. 2025 and 2026 were scored in that
  refit's reviews, so **2027 is the next clean season**.
- 2023 trained the shipped models, so their 2023 numbers in `selection.json` flatter them.
- New pitchers are those with no pitch in 2015-2023. The league rows include pitchers seen in training.
- The runs behind points 3 and 6 were made on 2023; `explain.py` was written after the result.

The boosters are not in the repository. `study.py` rebuilds them, and `selection.json` holds their digests.
