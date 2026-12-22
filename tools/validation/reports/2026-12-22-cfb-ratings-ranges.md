# Do honest ranges on the college football ratings cover what happens?

Register: ACC-2026-0201, T1.2. Rules fixed beforehand in
[`2026-12-22-stabilization-and-conformal-prereg.md`](../specs/2026-12-22-stabilization-and-conformal-prereg.md). A study:
no `*_lower` / `*_upper` column is published.

## Result

**Neither range met the lines set beforehand, so neither is ready to propose.** The game range missed one of 14 checks, by 0.2
of a point. The season-end rating range is too narrow.

Coverage on 2024 and 2025, seasons neither the ranges nor the shipped constants saw:

| Range | Level | Pooled | 2024 | 2025 | By bucket | Verdict |
|---|---|---:|---:|---:|---|---|
| A, game margin | 80% | 81.9% | 80.8% | 82.9% | 79.9, 80.6, 80.1, **86.2** | not ready |
| A, game margin | 90% | 91.1% | 90.7% | 91.5% | 89.4, 90.1, 90.6, 94.0 | passes |
| B, season-end rating | 80% | **76.4%** | **74.3%** | 78.5% | 76.5, 77.7, 75.8, 75.6 | not ready |
| B, season-end rating | 90% | **86.9%** | 85.5% | 88.3% | 86.3, 88.2, 87.3, 85.8 | not ready |

Lines: within 3 points pooled, 5 in each season, 6 in each bucket. Buckets are games played by the team with fewer (A: 0-3,
4-5, 6-7, 8 or more) and weeks (B: 1-4, 5-8, 9-12, 13 on). Bold is a miss.

- **A misses on the safe side.** Late-season games landed inside the 80% range 86.2% of the time (385 games). It is wide: about 22
  points either way at 80% and 27 at 90%.
- **A adds little to what ships.** The normal range implied by the shipped `margin_sd` covered 81.9% and 90.8% on the same
  games, at the same width. Its early-season coverage is a little lower at 90% (87.2% against 89.4%).
- **B is too narrow because its calibration seasons were calmer.** Ratings moved less between a given week and the season's
  end in 2021-2023 than in 2024-2025. Seasons differ by more than their thousands of team-weeks suggest. The same recipe ran from 59% (2020, a short season) to 87% (2021
  and 2022) at the 80% level.
- **The agenda's version, calibrated on the previous season's week 9 onward, does not work for B.** At 80% it covered 57% overall and 24%
  in weeks 1-4, because early ratings are far noisier. For A it covered 80.4% and 91.2%, but 76.4% in the first games.

## What would have to change

For A there is little reason to publish a new column: the shipped spread already gives the same range. For B, a range needs
more calibration seasons, or a cut that treats a season as one observation. Either is a new rule, so it needs its own
pre-registration and seasons not used here; 2026 is the first.

## Notes

- A snapshot never counts a game played after it: its games played never exceed the schedule's through that week, in all 23,007
  team-weeks.
- When a test season runs a week longer than its calibration seasons, B uses the last calibration week. The pre-registration did not cover
  that case.
- `team_id` is an integer in `cfb_ratings_weekly` and text in `cfb_ratings`, in all 12 seasons, so joining the two
  published files as they are raises an error.

## Rerun

`uv run python -m tools.validation.cfb_ratings_conformal --data /tmp/conformal --write`. Inputs and the full coverage
table: `tests/fixtures/conformal/`.
