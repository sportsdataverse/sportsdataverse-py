<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Source play-by-play release fixtures](#source-play-by-play-release-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Source play-by-play release fixtures

`<source>_<season>.parquet`: the first 6 rows of `play_by_play_<season>.parquet` in the `source_<source>_pbp` release of
sportsdataverse-data, every column kept, downloaded 2026-12-30:

- `espn_wbb_2004.parquet`: 16 columns, game 240580150.
- `espn_wbb_2026.parquet`: 21 columns, game 401804834. ESPN had added fields by then, so the two seasons together test how
  `load_source_pbp` combines columns.
- `espn_mbb_2003.parquet`: game 234000001. The release has no 2004 or 2005 file.

Used by `tests/test_source_pbp.py`.
