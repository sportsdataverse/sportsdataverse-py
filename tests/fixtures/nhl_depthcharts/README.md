<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL depth-chart loader fixture](#nhl-depth-chart-loader-fixture)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL depth-chart loader fixture

`depthcharts_2027.parquet` is the [published NHL depth-chart asset](https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nhl_depthcharts/depthcharts_2027.parquet)
as of December 18, 2026 at 00:33:27 EST. The release URL updates daily.
This copy preserves all 4,169 rows across three snapshots, with 32 teams
and three groups per team on each date.

- December 16 had 1,391 rows.
- December 17 had 1,388 rows.
- December 18 had 1,390 rows.

SHA-256 `4ce7f85b8d1f7d4b451323d24530e8a8fa7fdf9b5c87cb67b20dc9f32a819841`.

`tests/nhl/test_nhl_depth_charts.py` reads this file offline and checks
the published columns, daily coverage, group membership and row keys.
