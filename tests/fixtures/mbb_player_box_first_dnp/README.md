# Player boxes whose first listed player didn't play (men's college)

ESPN game summaries (`site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/summary?event=<id>`),
read 2026-12-30 and cut to the parts the player box parser reads: the game header and `boxscore.players`, without the
`links`. Every value is unchanged.

| file | game | what |
|---|---|---|
| `401598912.json` | Alabama A&M at Florida A&M, Feb 26, 2024 | the first of 36 players listed for the first team didn't play |
| `401721722.json` | Harvard at Brown, Jan 18, 2025 | the same. ESPN also lists five women's players on each side as not playing |
| `401724704.json` | Texas A&M-San Antonio at Texas Southern, Nov 6, 2024 | ESPN has no stats and no names for the visitors: still skipped |

Used by `tests/mbb/test_mbb_player_box_first_dnp.py`.
