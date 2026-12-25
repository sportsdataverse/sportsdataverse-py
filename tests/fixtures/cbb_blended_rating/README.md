<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Blended college rating fixtures](#blended-college-rating-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Blended college rating fixtures

Real rows from the published men's stats.ncaa.org releases on `sportsdataverse-data`, captured 2026-12-25 by
`tools/models/cbb_blended_rating/capture_fixtures.py`. Read by `tests/tools/test_cbb_blended_rating.py`.

| File | Rows from | What it holds |
|---|---|---|
| `possessions_{season}.parquet` | `ncaa_mbb_possessions` | 2018 to 2020, the ten Big East teams' games against each other |
| `player_box_{season}.parquet` | `ncaa_mbb_player_box` | the same games |
| `schedule_{season}.parquet` | `ncaa_mbb_schedule` | the same games |
| `team_rosters_{season}.parquet` | `ncaa_mbb_team_rosters` | the same teams |
| `names_possessions_2013.parquet`, `names_rosters_2013.parquet` | the same releases | Missouri, Drake and Fordham: each lineup once per game. Two rosters misspell a starter, one lists players twice |
| `names_possessions_2019.parquet`, `names_rosters_2019.parquet` | the same releases | twelve teams with a player whose on-floor name the published crosswalk misses |

Only the columns the build reads are kept. The answer key for the 2019 names is
`tests/fixtures/ncaa_rapm/ncaa_mbb_name_changes.parquet`, which binds both spellings to one player id.
