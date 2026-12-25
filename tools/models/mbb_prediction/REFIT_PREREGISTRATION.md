<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Pre-registration: women's conference prior target and the pregame temperature refit](#pre-registration-womens-conference-prior-target-and-the-pregame-temperature-refit)
  - [Why](#why)
  - [Candidates](#candidates)
  - [Seasons](#seasons)
  - [Rule, per league. The candidate ships only if all four hold](#rule-per-league-the-candidate-ships-only-if-all-four-hold)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Pre-registration: women's conference prior target and the pregame temperature refit

Written 2026-12-25, before any projection below was built. Code: `refit_pregame_calibration.py`.

## Why

`PRESEASON_PRIOR["mens"]` moved to the conference target on 2026-12-03, but the men's temperature `k` was
judged on the league-target blend the day before. The women's conference target also won
(`tests/fixtures/bb_college_season/preseason_prior_wbb.json`), and was held back because the women's `k`
(1.1603) was fit on the league-target blend. A target and its `k` have to move together.

## Candidates

| league | shipped | candidate |
|---|---|---|
| women | league target, `k` 1.1603 | conference target, `k` refit |
| men | conference target, `k` 1.0 | conference target, `k` refit |

`regression` and `weight` stay at 0.6 and 3 (women) and 0.8 and 4 (men): the training seasons pick the same
values for the women under either target. The second family of the first study (rating-uncertainty widening) is
not tried again: its training fit was exactly 0 in both leagues.

## Seasons

- **Fit:** 2015-2020 and 2022-2025, pooled log loss, as before.
- **Test, clean:** 2026-27, the games finished by the day of the build. No parameter or choice has used them.
- **Test, used before:** 2025-26. It was the test season of the first temperature study and part of the
  target comparison, so on its own it is a confirmation.

## Rule, per league. The candidate ships only if all four hold

- **R1:** over both test seasons, the change in log loss has an upper 95% bound below 0 (CR1 standard error by game date).
- **R2:** on 2026-27 alone, log loss falls, and Brier is not worse by more than 2 standard errors.
- **R3:** over both test seasons, the calibration slope moves toward 1, or is already within 0.05 of it.
- **R4:** in games where both teams have played 20 (2025-26), log loss is not worse by more than 2 standard errors.

A league that fails keeps what it ships today. Each test season is scored once. The season-simulation gates in
`tests/mbb/test_mbb_college_season.py` must also pass, unchanged, with the women's switch.
