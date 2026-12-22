# MLB run-distribution counts

`counts.parquet` is written by `tools/fit_mlb_run_distribution_prior.py counts` from the `mlb_pbp`, `mlb_runners`
and `mlb_schedule` release assets of sportsdataverse-data (2015 to 2026, regular season, read 2026-12-22).

It holds plate appearances (`pa`) by `season`, `fold` (parity of `game_pk`), `base_state`, `outs` and `runs` (runs from the plate appearance to the end of its half-inning, 15 meaning 15 or more). The
bottom of the 9th and of extra innings is left out, because a walk-off cuts it short.

`tools/fit_mlb_run_distribution_prior.py report` and `tests/tools/test_fit_mlb_run_distribution_prior.py` derive
`_MLB_RUN_COUNTS` and `MLB_PRIOR_WEIGHT` of `sportsdataverse/mlb/_win_expectancy_model.py` from it.
