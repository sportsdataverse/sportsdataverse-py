<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Savant leaderboard release fixtures](#savant-leaderboard-release-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Savant leaderboard release fixtures

`mlb_savant_fielding_run_value_{2016,2026}.parquet`: the first 2 rows of each variant of the same-named
assets of the `mlb_savant_fielding_run_value` release on sportsdataverse-data (captured from Baseball
Savant on 2026-12-16), every column kept. Savant added columns between the two seasons, so together they
exercise the union in `load_mlb_savant_leaderboard`.
