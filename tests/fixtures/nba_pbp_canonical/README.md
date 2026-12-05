<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nba_pbp_canonical fixtures](#nba_pbp_canonical-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nba_pbp_canonical fixtures

`nba_pbp_canonical.parquet` holds nine whole games, every column, taken unchanged from the `nba_stats_pbp`
release files of `hoopR-nba-stats-data` (`nba_stats/pbp/parquet/nba_play_by_play_{2026,2024,2016,2013,2001,1997}.parquet`,
read 2026-12-05). They were chosen so each rule of `nba_pbp_canonical` has a real case:

| game_id | season | why |
|---|---|---|
| 0022500597 | 2026 | MIA-OKC: `Jovic` assists for `Jović`; Jalen (`Jal. Williams`) and Jaylin (`Jay. Williams`) Williams share `J. Williams`; Kenrich Williams assists with no row of his own; both challenge outcomes; a flagrant and a technical free throw |
| 0022500232 | 2026 | the "End of 4th Period" row posts 60-55 after a 112-123 final (it lowers the score, so it is not read); an and-one's free throw ordered before its layup |
| 0021500002 | 2016 | CLE @ CHI opener: `"0"`/`"0"` on non-scoring rows, Short timeouts, `Butler` in descriptions for today's `Butler III` |
| 0020000376 | 2001 | ATL @ TOR, 78-72: `action_type` padded with trailing spaces on 397 of its 435 rows (one of 11 such 2001 games), `Official TV` timeouts |
| 0022301093 | 2024 | an Instant Replay "Support Ruling" restates a stale 108 after the free throw made it 109; the closing period row holds the schedule's 109-105 |
| 0021200924 | 2013 | PHX: Marcus (`Morris Sr.` today) and Markieff Morris are both `Morris` in the descriptions, so their 5 assists point to nobody (box: 2 and 3) |
| 0021201092 | 2013 | PHX weeks later: Marcus's own rows write `Morris Sr.`, so `Morris` is Markieff again (box: Markieff 2, Marcus 1); a jump ball reads `Jump Ball Morris vs. Hibbert` |
| 0029600021 | 1997 | `Simmons Bad Pass Turnover` with a blank `player_name` but his own `person_id` and `team_id`: a player's turnover, not a team's |
| 0029600879 | 1997 | one MIA row is marked `h` among CHA's 207, so the home team is the `location` mode |

`nba_possessions.parquet` holds the same nine games' rows of the `nba_stats_possessions` release
(`nba_stats/possessions/parquet/nba_possessions_{season}.parquet`) for `nba_pbp_possession_flags` (8 columns the older seasons lack dropped), from the same
build as the pbp rows: the two 2026 games come from hoopR-nba-stats-data `6b829afb`, the commit before the
2026-12-05 rebuild `96f0ee96` (which re-ordered rows in 1,168 games of 2026, 0022500232's 4:19 and-one among them),
since `nba_pbp_canonical.parquet` was
taken from that build. 0020000376 has only 4 possessions there, one per period: the producer does not strip the
padded `action_type`.

`wnba_pbp_one_game.parquet` + `wnba_possessions_one_game.parquet` hold WNBA game 1022500041 (2025) from the
published `wnba_stats_pbp` / `wnba_stats_possessions` releases (read 2026-12-05 through `load_wnba_stats_pbp(2025)`
/ `load_wnba_stats_possessions(2025)`): the WNBA pbp has no `possession_number`, so it pins the order-range join.
