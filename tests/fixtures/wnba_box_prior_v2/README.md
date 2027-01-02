<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WNBA box prior v2 gate (NM-0407)](#wnba-box-prior-v2-gate-nm-0407)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WNBA box prior v2 gate (NM-0407)

What `tools/fit_box_prior_v2.py --league wnba` wrote for WNBA regular seasons 1997-2026, read by
`tests/tools/test_fit_wnba_current_impact.py`. Nothing is synthetic or edited. Seasons are calendar years;
`season` and `n` are Int64 (no player ids here). `meta.json` holds the input shas and the sha256 of each
stage input (`feat_{yr}`, `model_{yr}`) and of each committed file; `report.json` names the league,
padding and RAPM penalty of the run.

Inputs read on 2026-12-12: the `wnba_stats/possessions/parquet` files of wehoop-wnba-stats-data at
`8ec9d5f1a3` and the wehoop-wnba-stats-raw checkout at `2f3e73fbff` (`leaguegamelog/{yr}/regular-season{,_p}.json`,
`leaguedashplayerbiostats/{yr}/regular-season_totals.json`, `playerindex/2026.json`). That raw commit is the
first with a complete 2026 player log: before it, `regular-season_p.json` for 2026 stopped at July 22 (202 of
330 games). The first run, on the stale log, is not committed; its models and priors for 2006-2025 were
byte-identical to this run's, and only the 2026 season and the 1997-2005 leave-season-out models (which
train on 2026) moved.

| File | Rows | What |
|---|---:|---|
| `gate.parquet` | 696 | `gate` for every regular season 1998-2026: one row per season, split (`fold0..4`: five game-grouped folds; `chrono`: fit before the date by which 60% of the games were played, score the rest) and method, with the held-out `sse` and `n`, the REML penalties and prior weights. Methods: `rapm` (plain RAPM at the WNBA `RAPM_PENALTY`, the baseline: the WNBA has no adjusted-RAPM prior), `prior` (the box prior alone), `v2` (REML-shrunk toward the prior), `v2_fixed` (the prior at the fixed penalty). |
| `report.json` | | `report`: pooled MSE, paired differences against `rapm` (basis points; mean, SE, seasons, seasons the method wins), the REML penalties and prior weights per season. No long-window oracle block: there is no outside WNBA RAPM to compare with. |
| `team_log_repair_teams.parquet`, `team_log_repair_players.parquet` | 12, 121 | Team and player rows (`min`, `tov`) of six captured games (`leaguegamelog`, wehoop-wnba-stats-raw `main`, read 2027-01-02): two with zero team minutes (2000, 2003), two in overtime, two ordinary. For `_repair_team_logs`. |

**Known fault in this run (found 2027-01-02).** It read the team logs unrepaired. Team minutes are 0 in most 2000 games
and in every 2003 game, so those two seasons' rates, and the models trained on them, differ from the inputs the
publishing build applies the model to (player SD 0.12 to 0.26 per 100 a side from the inputs alone). `_logs` now repairs them as
that build does; the files above are kept as the record of the shipped fit until the next one.

Regenerate (local inputs; nothing reaches the Data API):

```sh
uv run --frozen python tools/fit_box_prior_v2.py panel OUT --league wnba --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_box_prior_v2.py prior OUT --league wnba
uv run --frozen python tools/fit_box_prior_v2.py gate OUT --league wnba --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_box_prior_v2.py report OUT --league wnba
```
