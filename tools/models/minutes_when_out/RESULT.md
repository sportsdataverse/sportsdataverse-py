# Who gets the minutes when a player is out? The result

Scored once on December 26, 2026, with the rule in `PLAN.md`. Numbers: `result.json`. Nothing here ships.

## Answer: likeness helps, but too little. Share the minutes by the room each teammate has

2023 to 2025, 1,606 cases, 14,542 teammates. Miss is the mean absolute error of a teammate's minutes.

| Forecast | Miss, minutes |
|---|---|
| Everyone gets his average of the last ten games | 7.705 |
| Plain: missing minutes shared by room left under 42 | 6.963 |
| Role: the same, tilted to teammates who play like the absent player | 6.930 |

| Check | Asked | Got | |
|---|---|---|---|
| Range of the gain | above zero | 0.033 (0.011 to 0.056) | yes |
| Better in each season | 3 of 3 | 0.020, 0.043, 0.035 | yes |
| Share of what plain gains over averages | 5% | 4.4% | **no** |

**The rule fails on size.** The tilt is real, and worth two seconds a player.

## What else it says

- **The plain share is the useful part.** Handing the missing minutes to teammates by room left under 42 (average minutes themselves
  play no part, *a* = 0, *b* = 1) cuts the miss by 0.74 minutes, about a tenth. Any minutes forecast that ignores who is out should start there.
- **The paper's finding repeats:** 0.81 more minutes for one standard deviation of likeness, beside 0.63 in the paper, and as in the paper
  it hardly helps a forecast.

## Limits

- First games of an absence only, listed on the official report, no overtime. Long absences, where a coach has settled on a
  replacement, are not covered.
- The plan shares out 240 less the teammates' averages. Those who average under 5 minutes or are not on the
  recent list also play, so slightly too much is handed out, in both forecasts alike.
- 2023 to 2025 are used up for this question. 2026 was not read.
