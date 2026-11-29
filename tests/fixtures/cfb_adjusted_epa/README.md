<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfb_adjusted_epa fixtures — provenance](#cfb_adjusted_epa-fixtures--provenance)
  - [`pre598_*.parquet` — expected output of the pre-#598 method](#pre598_parquet--expected-output-of-the-pre-598-method)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfb_adjusted_epa fixtures — provenance

| file | rows | source | notes |
|---|---|---|---|
| `fbs_plays_2026_wk1_4.parquet` | 22,779 | `cfbfastR-cfb-data` @ `8fca03a91` (2026-09-26): `cfb/pbp/parquet/play_by_play_2026.parquet` + `load_cfb_schedule(seasons=[2026])`, passed through that repo's own `cfb_data_build.summaries_input.prepare_plays_input` (FBS vs FBS, pass/rush, kneels dropped) | Down-selected to the columns `cfb_adjusted_epa_by_game` reads plus `wp_before` and `wp_before_naive` (14 in all). `period` and `pos_score_diff_start` were added 2026-11-25 from the same pinned source through the same `prepare_plays_input`; the other 12 columns came back identical. No `seasonType` (weeks 1-4 are all regular season; tests that need it add `seasonType=2`). Weeks 1-4, 185 games, 138 teams. `cfb_adjusted_epa` on it reproduced the published `cfb_team_summaries_2026` adjusted columns exactly (max abs diff 0) on sdv-py `80e287c57`, before the 2026-11-25 move to the score-margin rule. `pos_team_id` is Utf8 and `def_pos_team_id` Int64, as the build input ships them. |
| `army_2017_plays.parquet` | 1,445 | `cfbfastR-cfb-data` @ `5442e9047` (2026-10-28): `cfb/pbp/parquet/play_by_play_2017.parquet` + `cfb/cfb_schedules/parquet/cfb_schedules_2017.parquet`, through that repo's `cfb_data_build.summaries_input.prepare_plays_input` | Every pass/rush play with an `EPA` of Army's 12 FBS-vs-FBS games, down-selected to the 13 columns `cfb_adjusted_epa_by_game` reads (incl. `seasonType`). In week 10 at Air Force (`400934569`) Army ran 58 plays and no pass, so on the pass plays alone Army has a defensive game with no offensive play: the case `_adjust_games` dropped before it kept defense-only team-games. `pos_team_id` is Utf8 and `def_pos_team_id` Int64, as the build input ships them. |

Why this snapshot: on 2026-09-26 the live gameonpaper.com team board ranked
Utah State and Washington State 1st and 2nd by net adjusted EPA/play while
their raw net ranked 124th and 123rd. The test suite pins that regression.

## `pre598_*.parquet` — expected output of the pre-#598 method

| file | rows | input |
|---|---|---|
| `pre598_season_fbs2026.parquet` | 135 | `fbs_plays_2026_wk1_4.parquet` |
| `pre598_by_game_fbs2026.parquet` | 369 | `fbs_plays_2026_wk1_4.parquet` |
| `pre598_season_nfl_synthetic.parquet` | 6 | `_nfl_shaped_pbp()` in `tests/cfb/test_cfb_adjusted_epa.py` (300 rows, `wp_before` only) |
| `pre598_by_game_nfl_synthetic.parquet` | 30 | same |

Each is `cfb_adjusted_epa(frame)` / `cfb_adjusted_epa_by_game(frame)` with default
arguments, run on sdv-py `b05cb2112` (`bd1987493^`, the parent of #598) in its own
worktree and venv (same `uv.lock` as the commit that added these files). The tests
assert `method="pre598"` reproduces them to 1e-12; the observed gap is 0 to 1.1e-16,
the same last-ULP noise the pre-#598 code shows between two of its own runs
(polars' threaded group-by means).
