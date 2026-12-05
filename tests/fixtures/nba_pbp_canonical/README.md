<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nba_pbp_canonical fixtures](#nba_pbp_canonical-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nba_pbp_canonical fixtures

`nba_pbp_4games.parquet` holds four whole games, every column, taken unchanged from the `nba_stats_pbp`
release files of `hoopR-nba-stats-data` (`nba_stats/pbp/parquet/nba_play_by_play_{2026,2016,2001}.parquet`,
read 2026-12-05). They were chosen so each rule of `nba_pbp_canonical` has a real case:

| game_id | season | why |
|---|---|---|
| 0022500597 | 2026 | MIA-OKC: `Jovic` assists for `Jović`; Jalen (`Jal. Williams`) and Jaylin (`Jay. Williams`) Williams share `J. Williams`; Kenrich Williams assists with no row of his own; both challenge outcomes; a flagrant and a technical free throw |
| 0022500232 | 2026 | the "End of 4th Period" row posts 60-55 after a 112-123 final |
| 0021500002 | 2016 | CLE @ CHI opener: `"0"`/`"0"` on non-scoring rows, Short timeouts, `Butler` in descriptions for today's `Butler III` |
| 0020000376 | 2001 | ATL @ TOR, 78-72: every `action_type` padded with trailing spaces (one of 11 such 2001 games), `Official TV` timeouts |
