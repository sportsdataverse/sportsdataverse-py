<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Tag release loader fixtures](#tag-release-loader-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Tag release loader fixtures

The first three rows of real published sportsdataverse-data release assets, downloaded 2026-12-15 from
`https://github.com/sportsdataverse/sportsdataverse-data/releases/download/<tag>/<file>` and rewritten with
`pl.read_parquet(f).head(3).write_parquet(...)`, so every column and dtype is the producer's own (before the
loader's `id_int64` casts). Each file is `<tag>/<asset>`: the season-2026 asset (`*_2027` for the NBA tags, whose
assets are keyed by the season's end year), the season `tools/codegen/schemas/loader_schemas.yaml` was captured
from, or the tag's season-less file. `tests/release/test_tag_release_loaders.py` reads them. One exception to
`head(3)`: the `metric_curves_2026.parquet` files (`nfl_metric_curves`, `ncaa_{mbb,wbb}_metric_curves`) hold the first
league, team and player row, because the first three rows are league rows whose `team_id` is null and would not
exercise the loader's `team_id` cast.

The three `espn_nfl_adv_{player,position_group,team}_usage` files were downloaded again on 2026-12-21, after the
producer added the red-zone share, air-yard and team touch columns.

The two `*_stats_team_strength` files were downloaded on 2026-12-22 (the NBA one is `team_strength_2027.parquet`,
the 2026-27 season in progress).

The four `espn_*_team_power_index` files (season 2026) were downloaded on 2026-12-22.

The two `{mbb,wbb}_team_adjustment_ledger` files (season 2026) were built on 2026-12-22 from the published 2025-26
schedules and box scores with the producer's own call,
`{mbb,wbb}_adjustment_ledger(2026, main_group=True, team_names=True)`, before the tags' first publish.

The six `{mbb,wbb}_{adjusted_breakdowns,head_coaches,assistant_coaches}` files were cut on 2026-12-27 from the build that
was published that day.

The men's and women's college rolling windows, shot curves and percentiles and the NBA and WNBA percentiles (season 2026
for all, the NBA included) were downloaded on 2026-12-22.

The `espn_nfl_pbp`, `espn_nfl_adv_player_usage` and `espn_nfl_adv_position_group_usage` files (season 2026) were
downloaded again on 2026-12-27, after the NFL rebuild filled air yards from the NFL's charting and added `air_yards_source`.

The three `espn_cfb_adv_{player,position_group,team}_usage` files (season 2026) were downloaded again on 2026-12-29, after
the college football rebuild added air yards, red-zone shares and team touch columns.

The `nba_best_stretches` and `nba_college_to_pro` files were taken on 2026-12-25 from the files published that day.

The files of the 18 tags added for ACC-2026-0286 (`cfb_matchup_*`, `*_paper_index_games`, `espn_nfl_{adv_team,coaches,
futures,team_box}`, `espn_nhl_futures`, `*_stats_{gravity,leverage}`, `yahoo_*`, `ncaa_tournament_games`,
`ncaa_softball_groups`) were downloaded on 2026-12-24. `espn_nhl_futures/futures_2027.parquet` is the 2026-27 season, the
first one published, keyed by its end year.

The two `ncaa_{mbb,wbb}_blended_rating` files (season 2026) were downloaded on 2026-12-26, the day they were published.

The `ncaa_mfb_player_defense` file (season 2026) was downloaded on 2026-12-26, after every season was published.

The six `ncaa_{mbb,wbb}_{linescore,officials,team_stats}` files (season 2027, the only one published) were downloaded on
2026-12-26.

The four `nhl_edge_*` files (season 2026, the 2025-26 season) were downloaded on 2026-12-25, the day they were published.

The files of the 55 tags added on 2026-12-26 were downloaded that day: `espn_{cfb,mbb,wbb,nba,wnba,nhl,mlb}_coaches`,
`espn_{cfb,mbb,nba,wnba,mlb}_futures`, `espn_{cfb,mbb,wbb,nba,nfl,nhl}_event_odds`,
`espn_{nfl,nba,wnba,nhl,mlb}_{injuries,transactions}`, ten `nhl_*` tables, `nba_stats_game_{hustle,rotations}`,
`nba_timeout_habits`, `{nba,wnba}_game_{stints,units,on_off}`, `ncaa_baseball_crosswalk`, six `nfl_*` tables and
`espn_nfl_play_participants`. A `*_2027` file is the 2026-27 season, keyed by its end year. The three `nba_game_*` files
were downloaded again later that day, once their seasons after 2005-06 were published.

| Tags | Producer |
|---|---|
| `cfb_*`, `espn_cfb_adv_*` | cfbfastR-cfb-data |
| `nfl_*`, `espn_nfl_adv_*`, `espn_nfl_drives`, `espn_nfl_pbp`, `espn_nfl_play_participants`, `espn_nfl_player_box`, `espn_nfl_team_box` | nfl-data |
| `espn_nfl_depthcharts`, `espn_mlb_depthcharts` | cfbfastR-cfb-data (`python/espn_depthcharts_daily_snapshot.py`) |
| `espn_{nfl,nba,wnba,mbb}_team_power_index` | cfbfastR-cfb-data (`python/daily_snapshots.py espn_team_power_index`) |
| `espn_*_{coaches,event_odds,futures,injuries,transactions}`, `yahoo_*` | cfbfastR-cfb-data (`python/daily_snapshots.py`) |
| `mbb_team_adjustment_ledger` | hoopR-mbb-data |
| `wbb_team_adjustment_ledger` | wehoop-wbb-data |
| `{mbb,wbb}_{adjusted_breakdowns,head_coaches,assistant_coaches}` | sportsdataverse-data (`.github/workflows/college-tables.yml`) |
| `ncaa_mbb_{linescore,officials,team_stats}` | ncaa-mbb-hoops-data |
| `ncaa_wbb_{linescore,officials,team_stats}` | ncaa-wbb-hoops-data |
| `ncaa_{mbb,wbb}_blended_rating` | sportsdataverse-data (`.github/workflows/blended-rating.yml`) |
| `ncaa_mfb_player_defense` | ncaa-mfb-football-data |
| `espn_mens_college_basketball_{rolling_windows,percentiles}`, `ncaa_mbb_metric_curves` | hoopR-mbb-data |
| `espn_womens_college_basketball_{rolling_windows,percentiles}`, `ncaa_wbb_metric_curves` | wehoop-wbb-data |
| `espn_nba_percentiles` | hoopR-nba-data |
| `espn_wnba_percentiles` | wehoop-wnba-data |
| `nba_stats_*`, `nba_game_*`, `nba_timeout_habits` | hoopR-nba-stats-data |
| `wnba_stats_*` other than `wnba_stats_transactions`, `wnba_game_*` | wehoop-wnba-stats-data |
| `nbagl_stats_*`, `wnba_stats_transactions` | hoopR-nba-stats-data |
| `mlb_transactions` | baseballr-data |
| `pwhl_transactions`, `pwhl_injured_reserve` | fastRhockey-pwhl-data |
| `minor_hockey_transactions` | fastRhockey-nhl-data (`python/nhl_data_build/minor_transactions.py`) |
| `nfl_injuries`, `nfl_officials` | nfl-data |
| `nhl_edge_*` | fastRhockey-nhl-data (`python/nhl_data_build/analytics_publish.py --only edge`) |
| `nhl_*` other than `nhl_edge_*` | fastRhockey-nhl-data (`python/nhl_data_build/analytics_publish.py`) |
| `ncaa_mhockey_groups`, `ncaa_whockey_groups`, `ncaa_softball_crosswalk`, `ncaa_softball_groups`, `ncaa_baseball_crosswalk`, `ncaa_tournament_games` | sdv-reference-data |

The transactions, injury and officials files in the table above, and `wnba_stats_{injury_report,referee_assignments}`,
were downloaded on 2027-01-02, the day their tags were first published.

Refresh after a producer changes a schema: download the new asset, take `head(3)` again, and update
`tools/codegen/schemas/loader_schemas.yaml` in the same change.
