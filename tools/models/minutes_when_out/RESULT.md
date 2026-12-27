# Who gets the minutes when a player is out? The result

Scored on December 26, 2026, with the rule in `PLAN.md`, and once more after two corrections (below). Numbers: `result.json`. Nothing here ships.

## Answer: likeness helps, but too little. Share the minutes by the room each teammate has

2023 to 2025, 1,606 cases, 14,250 teammates. Miss is the mean absolute error of a teammate's minutes.

| Forecast | Miss, minutes |
|---|---|
| Everyone gets his average of the last ten games | 7.516 |
| Plain: missing minutes shared by room left under 42 | 6.714 |
| Role: the same, tilted to teammates who play like the absent player | 6.681 |

| Check | Asked | Got | |
|---|---|---|---|
| Range of the gain | above zero | 0.033 (0.010 to 0.057) | yes |
| Better in each season | 3 of 3 | 0.024, 0.038, 0.035 | yes |
| Share of what plain gains over averages | 5% | 4.1% | **no** |

**The rule fails on size.** The tilt is real, and worth two seconds a player.

## Corrected after the first score

A review found two places where the code did not do what `PLAN.md` says. Both were put right and the study was run again the same day, so
these seasons were scored twice. The plan, the grid and the pass rule did not change.

- Teammates listed as out for any reason are now left out. The first run left out only those out with an injury or illness, so 292 rows
  (rest, suspensions, G League), none of whom played, were forecast.
- An average above 42 is now held to 42. One row was touched.

The first run gave 7.705, 6.963 and 6.930, a gain of 0.033 (0.011 to 0.056) and 4.4%: the same tuning and the same answer. Its numbers
stay in `result.json` under `first_run`.

## What else it says

- **The plain share is the useful part.** Handing the missing minutes to teammates by room left under 42 (average minutes themselves
  play no part, *a* = 0, *b* = 1) cuts the miss by 0.80 minutes, about a tenth. Any minutes forecast that ignores who is out should start there.
- **The paper's finding repeats:** 0.84 more minutes for one standard deviation of likeness, beside 0.63 in the paper, and as in the paper
  it hardly helps a forecast.

## Limits

- "Still with the team" is read from the games: a player leaves when he first plays for someone else. No released file dates trades or
  releases in these seasons. So 46 of the 14,250 rows are players between two teams, and 98 are players who
  did not play again that season, some of them let go. Checked afterwards, with the same tuning: without the 46 the gain is 0.031
  (3.8% of what plain gains), and without all 144 it is 0.029 (0.004 to 0.056) and 3.3%. The answer is the same, and the two checks
  that pass still pass. Leaving them out uses what happened later, so this is a check and not a better score.
- First games of an absence only, listed on the official report, no overtime. Long absences, where a coach has settled on a
  replacement, are not covered.
- The plan shares out 240 less the teammates' averages. Those who average under 5 minutes or are not on the
  recent list also play, so slightly too much is handed out, in both forecasts alike.
- 2023 to 2025 are used up for this question. 2026 was not read.
