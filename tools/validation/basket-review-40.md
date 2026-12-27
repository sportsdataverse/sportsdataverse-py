<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball release checks, December 27, 2026](#basketball-release-checks-december-27-2026)
  - [NBA scoring credits](#nba-scoring-credits)
  - [Men's and women's college basketball](#mens-and-womens-college-basketball)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball release checks, December 27, 2026

## NBA scoring credits

Run `python -m pytest tests/tools/test_nba_disputed_games.py` to replay
the [four archived finals](../../tests/fixtures/nba_disputes/README.md).
The disputed years remain 1997 and 2004. This replay on the same captured
inputs, before and after typing the comparison, produced identical findings
and release decisions.

| Comparison | Keys on each side | Exact | Different | Missing from one side |
| --- | ---: | ---: | ---: | ---: |
| Team points | 8 | 2 | 6 | 0 |
| Positive player points | 82 | 77 | 4 | 2 |

The player key includes the team. In game 0029600070, player 36 has seven
points on different teams in the two sources. Joining on player alone
would mask both missing keys. The new test also checks a recorded zero
for player 1002 against the same log with that row absent. A missing
scorer does not count as an exact zero.

Both the original and damaged comparisons returned review status.
Removing one final and duplicating a retained credit also triggered
the lost-key and readback controls. The v2 scoring changes agree with
the event trace. They do not establish corrected official totals.
Retain both release refusals until the [release checks](release-review-2026-12-27.md)
pass on corrected, independently verified assets.

The December 27 live check verified asset IDs and SHA-256 digests before
and after downloading the following Parquet files from
[sportsdataverse-data](https://github.com/sportsdataverse/sportsdataverse-data/releases).
Append the season to each stem, for example `nba_possessions_1997.parquet`.

| File stem | 1997 SHA-256 prefix | 2004 SHA-256 prefix |
| --- | --- | --- |
| `nba_possessions` | `e60de5f01de6` | `9b5e9931f500` |
| `nba_play_by_play` | `db91c53cc68e` | `b90fdd339180` |
| `team_game_logs` | `b29d4c683c56` | `b7b0ebd8cdd2` |
| `player_game_logs` | `fc4ab5d758ef` | `1a9e340cc801` |
| `nba_schedule` | `35bf861191e9` | `ec53b3996075` |

Possessions and play-by-play covered the same 1,261 games in 1997
and 1,272 games in 2004. Game logs omitted the 2004 All-Star game
`0030300001` on both sides. Live event ordering differs from the archived
slice. All 433 scoring events still agree with the independent NBA v2
trace and the same six team totals still differ across the [four disputed
finals](release-review-2026-12-27.md). Repeated v2 event
numbers or processed order indices must fail before aligning credits.

## Men's and women's college basketball

All six public tags now have Parquet releases. For each tag below, the
GitHub asset IDs and SHA-256 digests stayed stable across the check.
All 36 files matched their declared byte lengths and digests. Each file
matched the schema of its three-row sample from the
[draft readers](https://github.com/sportsdataverse/sportsdataverse-py/pull/2178)
at `283e564ebccd`. The draft remains with its owner.

| Tag | Years | Files | Rows | Columns | Null cells | First / last SHA-256 prefix |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| [`mbb_head_coaches`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_head_coaches) | 2010–2026 | 1 | 6,121 | 15 | 139 | `f5086c948006` |
| [`mbb_assistant_coaches`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_assistant_coaches) | 2013–2026 | 1 | 15,765 | 11 | 26,813 | `06822a5a51e6` |
| [`mbb_adjusted_breakdowns`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_adjusted_breakdowns) | 2005–2026 | 22 | 7,696 | 23 | 0 | `35b0657d7afd` / `7f16514bcfc8` |
| [`wbb_head_coaches`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wbb_head_coaches) | 2011–2026 | 1 | 5,685 | 15 | 196 | `84638b917f8d` |
| [`wbb_assistant_coaches`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wbb_assistant_coaches) | 2024–2026 | 1 | 3,671 | 11 | 6,977 | `fb3ebdf4a3c4` |
| [`wbb_adjusted_breakdowns`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wbb_adjusted_breakdowns) | 2017–2026 | 10 | 3,535 | 28 | 0 | `fbf30ed5dafe` / `7c5330d8ae35` |

Replaying every file through the draft readers returned the original
values, nulls and column types on both Polars and pandas. All keys were
unique and non-null by season and team, plus `stint_order` for head coaches
or `coach_order` for assistants. Requesting each adjusted season alongside
missing 2027 retained the published season and emitted one warning.
All four coaching readers credited Wikipedia under CC BY-SA 4.0.
