<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL depth-chart loader fixture](#nhl-depth-chart-loader-fixture)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL depth-chart loader fixture

`depthcharts_2027.parquet` (sha256 `28e8b273aa67d934ff05eceefc3867cad55ed7d3bb06cfa0bc3806365ae2fc0a`) is real output of cfbfastR-cfb-data's
`python/espn_depthcharts_daily_snapshot.py`: a build-only run with `SDV_DEPTHCHARTS_NHL=1` on 2026-12-15
(1,388 rows, 32 teams, nothing published), cut to the 86 rows of Boston (team 1) and Anaheim (team 25).
It stands in for the `espn_nhl_depthcharts` release asset, which does not exist until that switch is turned
on. Used by `tests/nhl/test_nhl_depth_charts.py`. After the first publish, replace it with rows of the
published asset and re-run `generate.py --loader-schemas`.
