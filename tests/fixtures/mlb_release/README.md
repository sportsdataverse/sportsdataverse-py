<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [mlb_release fixtures](#mlb_release-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# mlb_release fixtures

`season_type_urls.json`: the asset URLs each MLB model-table loader reads per `season_type`
(`regular` reads `{stem}_{season}`, `postseason` reads `{stem}_postseason_{season}`, both under the
table's release tag on sportsdataverse-data). It is the R parity contract: sdv-py
`tests/mlb/test_mlb_loaders_season_type.py` asserts the `parquet_url` column and baseballr
`tests/testthat/test-mlb_model_loaders_season_type.R` asserts the `rds_url` column from a copy of this
file. Written by hand from the producer's stem layout (baseballr-data `python/mlb_model_publish`), not
captured from the network; edit both copies together.

`mlb_pbp_2025_three_games.parquet`, `mlb_schedule_2025_two_games.parquet`: real rows of the `mlb_pbp` and `mlb_schedules`
releases (2025). The plays are the first four plate appearances of games 778563 (regular season), 813047 (division
series) and 813027 (World Series); the schedule leaves the World Series game out on purpose.

`company_boxes_718399.json.gz`: game 718399 (Pirates at Nationals, 2023-04-29) as MLB.com's `feed/live`, ESPN's `summary`,
Yahoo's `playbookBoxscore` and Baseball Savant wrote it, captured 2026-12-23 and cut to the fields
`tools/validation/checks/boxscore_parity_mlb_milb.py` reads. Values are unchanged.

`mlb_feed_plays_charged.json.gz`: six real at-bats from MLB.com's `feed/live`, cut to the fields the box checks read. Values
are unchanged. An ordinary caught stealing (game 197153, 1989), one where the throw was dropped (196143, 1988), one with a
second runner moving up (746235, 2024), catcher's interference (745265, 2024), a shortstop's interference (746115, 2024) and
one that the feed lists twice (633578, 2021).
