# NHL games for the shared play-by-play record

Thirteen real games, one gzipped JSON file each, captured 2026-12-26 from the league's public feeds. Read by
`tests/common/test_canon_nhl.py`.

| Key | Source | What is kept |
| --- | --- | --- |
| `pbp` | `api-web.nhle.com/v1/gamecenter/{id}/play-by-play` | the whole payload |
| `shifts` | `api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId={id}` | every row of `data` |
| `box` | `api-web.nhle.com/v1/gamecenter/{id}/boxscore` | `playerByGameStats` |
| `shots_by_period`, `linescore` | `api-web.nhle.com/v1/gamecenter/{id}/right-rail` | the two fields |
| `schedule` | `api-web.nhle.com/v1/score/{date}` | each team's id, abbreviation and score |

| Game | Why it is here |
| --- | --- |
| 2010020001 | 2010-11: no side in the feed, plays a second or two out of order |
| 2012020100 | four-on-four overtime and a shootout; the opening faceoff stands after the first period's end |
| 2014030133 | a playoff game decided in regulation |
| 2019030016 | the 2020 round robin: a playoff game type with a shootout; the side is named from the second period on, five shifts end at 00:00, and the chart lacks shifts of 19 skaters |
| 2022030311 | four overtimes |
| 2023020003 | a match penalty: five minutes in the plays, fifteen in the box |
| 2023020042 | a goal on a penalty shot, and five shifts listed twice |
| 2023020325 | three-on-three overtime, and three shifts listed twice |
| 2023020955 | a penalty shot lost before a shot (`failed-shot-attempt`); the chart lists the last two seconds of six shifts twice |
| 2025020900 | an ordinary game of 2025-26 |
| 2026020001 | 1-0 in overtime |
| 2026020530 | 2026-27, no rows in the shift chart; the box has one shot on goal fewer than the plays |
| 2026020550 | 2026-27, a shootout with a `failed-shot-attempt`, no rows in the shift chart |
