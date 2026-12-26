<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL shot model compatibility captures](#nhl-shot-model-compatibility-captures)
  - [Reproduction](#reproduction)
  - [Which clients still need v1?](#which-clients-still-need-v1)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL shot model compatibility captures

These six tables record outputs **before** the default changed in #2070.
The source is sdv-py `0c1ebf346c89558f9608248990fa9c5784145e96`, captured
2026-12-26. The [input provenance](../README.md) covers the three games,
their shifts, the 81 players and both sets of local boosters. The v2
boosters are from the short training run. These checks detect regressions
in model selection, rates and downstream calculations. They do not measure
forecast quality.

## Reproduction

Run the parent revision with the committed `pbp_sample.parquet`,
`shifts_sample.parquet` and `sample_players.parquet`. For each model use its
own directory (`xg_models` for v1 and `xg_v2_models` for v2). Keep all output
columns and add `model` before concatenating v1 and v2 vertically.

| File stem | Call on the parent revision | Rows per model |
|---|---|---:|
| skater_rapm | `nhl_skater_rapm(pbp, shifts, **options)` | 75 |
| skater_war | `nhl_skater_war(pbp, shifts, **options)` | 76 |
| goalie_gsax | `nhl_goalie_gsax(pbp, shifts, **options)` | 6 |
| special_teams_value | `nhl_special_teams_value(pbp, shifts, **options)` | 67 |
| unit_ratings | `nhl_unit_ratings(pbp, shifts, min_toi=0.0, **options)` | 275 |
| shot_value | `nhl_shot_value(scored, xg_scored=True)` | 384 |

Here `options = dict(players=players, xg_model=model, model_dir=directory)`.
The old shot-value API requires scoring first using
`_impact_xg.score_shots(pbp, league="nhl", xg_scored=False, **options)`.
The test reads the saved outputs without regenerating them. Review any
changes to those baselines independently of the code being tested.

## Which clients still need v1?

| Caller | Selection and reason |
|---|---|
| Historical NHL impact and the MoneyPuck comparison in `test_nhl_player_impact_oracle.py` | Use `xg_model="v1"` to reproduce the original rates from raw plays. Use `xg_scored=True` on first-model release plays, which have no `x_on_goal`. |
| `tools/fit_nhl_replacement_level.py` and `tools/fit_nhl_special_teams_rates.py` | Both default to v1 for legacy calibration. Choose `--xg-model v2` for a second-model fit. Carry that choice through any precomputed stints, which cannot identify their scorer. |
| `tools/models/nhl_prediction/check_xg.py` | Calls the first scorer `nhl_xg` directly. |
| `tools/fit_nhl_shot_value.py` | Uses release scores unless given second-model boosters. Both paths pass their own scores through. |
| fastRhockey-nhl-data, reviewed at `d2230159d983` | `analytics_publish.build_impact` passes its explicit choice to all five impact functions and defaults to v1. `xg_v2_train` uses `nhl_xg` for the original shot labels. No publication is part of this check. |
| PWHL and HockeyTech | HockeyTech events carry their own probabilities. PWHL applies the PWHL constants to those scores. Only the NHL-shaped PWHL fallback borrows v1 boosters. |

The PWHL companion test compares six outputs on the five real 2025 games
against the same adapted plays with explicit PWHL rates. It shares a
coordinate fit within each comparison because solver results vary across
platforms.
