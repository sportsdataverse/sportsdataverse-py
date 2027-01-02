<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Release season floors](#release-season-floors)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Release season floors

`release_assets.json`: the `sportsdataverse/sportsdataverse-data` release listing
(`GET /repos/sportsdataverse/sportsdataverse-data/releases?per_page=100`, all five pages, captured 2026-12-22 UTC),
as `tag -> asset names`. Trimmed: only parquet assets with a year in the name, and only the first and last
season of each name family (488 tags, 1,316 names). Names are verbatim.
The eight published basketball percentile, rolling-window and shot-curve tags were added later that day,
and `espn_wnba_rosters` was re-captured after its 2002 to 2023 seasons were published.
The two `ncaa_{mbb,wbb}_blended_rating` tags were added on 2026-12-26, the day they were published,
and so was `ncaa_mfb_player_defense`. The 18 tags of the NHL ratings and pregame tables, the NBA rotations and hustle
tables and the NBA and WNBA stints, units and on/off tables were added the same day.
So were the six `ncaa_{mbb,wbb}_{linescore,officials,team_stats}` tags, whose only season is 2027.
The two `{mbb,wbb}_adjusted_breakdowns` tags were added on 2026-12-27, the day they were published.
`nba_stats_l2m` and `nba_stats_referee_assignments` were added on 2026-12-29, the day they were published.
`pwhl_team_ratings` and `pwhl_game_predictions` (published 2026-12-27) and `pwhl_upcoming_predictions` were added on
2026-12-30, the day the last was published. Its only season is 2027.
`cfb_matchup_line` was re-captured the same day, after its 2004 to 2014 seasons were published.
The twelve transactions, injury and officials tags (`{nba,nbagl,wnba}_stats_transactions`, `mlb_transactions`,
`minor_hockey_transactions`, `pwhl_{transactions,injured_reserve}`, `nfl_{injuries,officials}`,
`wnba_stats_{injury_report,referee_assignments}`, `nbagl_stats_referee_assignments`) were added on 2027-01-02, the day
they were published.
`wbb_crosswalk`'s schedule crosswalk was re-captured the same day, after its 2015 to 2020 seasons were published.

Used by `tests/release/test_release_season_floors.py`. When a release gains an earlier season, change that
loader's `min_season` in `tools/codegen/endpoints/releases.yaml` and re-capture that tag here.
