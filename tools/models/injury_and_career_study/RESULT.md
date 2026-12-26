# Injuries and career length: the result

Scored once on December 26, 2026, with the rules in `PLAN.md`. Numbers: `result.json`. Nothing here ships. To repeat it,
download the files named in the plan as `ir_`, `gl_`, `sc_`, `ro_`, `ni_` and `wr_<season>.parquet`, then:

    python tools/models/injury_and_career_study/study.py --data <folder> --test --out <file>

## Answer

| Question | Test seasons | Log loss, model | Log loss, baseline | Difference (standard error) | Worst tenth (limit 0.05) | Verdict |
|---|---|---|---|---|---|---|
| A. Back in the team's next game? (NBA) | 2024 to 2026 | 0.4011 | 0.4257 | -0.0247 (0.0021) | 0.060 | **Fails** on the size of its chances |
| B. Does past injury raise the risk? (NBA) | 2024 to 2026 | 0.0979 | 0.1002 | -0.0023 (0.0003) | no limit set | **Yes** |
| B. Does a heavy week raise it further? | 2024 to 2026 | 0.0979 | 0.0979 | +0.00006 (0.00002) | no limit set | **No** |
| C. Was this his last season? (NBA) | 2013 to 2024 | 0.3048 | 0.4485 | -0.1437 (0.0059) | 0.080 | **Fails** on the size of its chances |
| D. On the injury report, does he play? (NFL) | 2023 to 2025 | 0.2080 | 0.2223 | -0.0143 (0.0017) | 0.046 | **Passes** |

A and C rank players far better than their baselines, but the plan also asked that chances come true within 5 points in
every tenth, and they don't. They are not adopted, and the limit stays.

## A. When does an injured player come back?

- 16,400 missed games of 533 players. The chance of being back within five team games also beat its baseline (Brier score
  0.143 against 0.167, 3,445 absences), so two of the three rules hold.
- The miss is at the top: where the model says 61%, 67% came back. Players returned to the next game more often in the
  test seasons (20.7%) than in the fitting ones (17.9%), and the model has no way to know that.
- What moves it most: days since his last game, then the kind of injury, days until the next game, and his usual minutes.
- Counted over all eight seasons, not a forecast: the share back within five team games, by the injury first listed, for
  the 6,590 absences with five games left to play (`returns_by_injury.csv`, from `study.py --by-injury`).

| Listed as | Absences | Back within five |
|---|---|---|
| Illness | 745 | 95% |
| Management or recovery | 779 | 95% |
| Bruise | 639 | 85% |
| Concussion | 113 | 84% |
| Soreness | 2,111 | 80% |
| Sprain | 1,251 | 66% |
| Strain | 533 | 55% |
| Fracture | 121 | 23% |
| Tear | 50 | 18% |

Two groups are left out of this table: "surgery" (32, too few) and injuries the words don't place (216).

## B. Does a heavy workload come before an injury?

- Past injuries matter: more absences and missed games in the last year, or a recent return, raise the chance that an
  absence of three games or more starts next. It is still a small chance, 2.0% a game on average, and 2.9% in the
  model's highest tenth (3.8% happened).
- Minutes and games in the last seven days, minutes against his usual week, and games on consecutive days add nothing.
  The load model was a hair worse than history alone.
- How small an effect could hide: a rise in the odds of roughly 18% or a little more, for each standard deviation of load,
  would have been found four times in five. A smaller one could have been missed. If teams rest tired players, that
  hides some of any real effect too. This says load does not help a forecast, not that load is harmless.
- **As first planned**, load "passes" (-0.0011, standard error 0.0003), but for the wrong reason: that version counts the
  minutes of the game he was hurt in, and a player who leaves early has a short night. Don't quote it.

## C. How long do careers last?

- 6,258 player seasons of 1,569 players. Fewer minutes, a smaller share of the games, and age are what point to the end.
- The miss is in the middle: where the model says 24%, 32% were done, and where it says 15%, 21% were. Last seasons were more
  common in the test years (18.5%) than in the fitting ones (16.3%), most of all in 2018, 2019 and 2022 (22% to 26%).
  2018 was also the first season in which more than 500 players got into a game, and 2022 had the most, 605.
- A refit on recent seasons might fix this. Seasons to 2024 are used up, so a new test needs seasons not yet judged.

## D. He is on the injury report. Does he play?

- 15,782 listings of 2,170 players. Practice adds to the game status: a full practice on the last day helps, missing it hurts, and
  a player inactive the week before is less likely to play. Every tenth was within 0.046.
- This is the one that could be used. 2026 is left alone for a check before that. It would need its own decision, and the
  study does not show it beats a betting market or a beat reporter.
- Each row is the report as last edited, nearly always Wednesday to Saturday. The 2025 file has no edit times. "Inactive
  the week before" looks at the same team only, so it misses 15 players of 35,199 who had just changed teams.

## Used up

NBA 2024 to 2026 for A and B, NBA 2013 to 2024 for C, NFL 2023 to 2025 for D. Don't tune on them and score them again.

## Faults in the source files

- nflverse weekly rosters list nobody as inactive for 106 team weeks of 2019 (weeks 1 to 4 and 6) and 15 others up to
  2025.
- The nflverse injury file for 2024 has "Note" in place of a game status on six rows.
