# ESPN plays under a team that is not in the game

Real `json/final/<game_id>.json` files, downloaded 2026-12-26 from the public raw repositories (`hoopR-mbb-raw`,
`wehoop-wbb-raw`, `wehoop-wnba-raw`, `hoopR-nba-raw`) and cut to what the play-by-play builder reads: the plays'
main keys, the header's teams and final score, and the box score's athlete ids and names. No value was changed.
Read by `tests/test_espn_basketball_wrong_teams.py` (NM-0873).

| File | Game | Plays with a wrong team | Their club | How it is known |
|---|---|---|---|---|
| `mbb_253510006` | Houston 62 at South Alabama 66, 2005-06 | 172 under 2758 | Houston (248) | the box score's players; Houston has no play of its own |
| `mbb_313342565` | Robert Morris-Springfield 61 at SIU Edwardsville 85, 2011-12 | 3 under 599 | Robert Morris-Springfield (3160) | a defensive rebound and a steal; the box score lists neither player |
| `mbb_330300189` | Akron 68 at Bowling Green 55, 2012-13 | 15 under 277 | Akron (2006) | the box score lists Pat Forsythe for Akron |
| `wbb_330650526` | Kennesaw State 47 at Florida Gulf Coast 73, 2012-13 | 25 under 36 | Kennesaw State (338) | rebounds and steals; the box score leaves Chantel Kennedy out |
| `wnba_230628004` | San Antonio 49 at Houston 64, 2003 | 14 under 15 | San Antonio (17) | the timeouts and team rebounds read "Utah", where the club played until 2002; San Antonio has none of its own |
| `nba_241227019` | New York 119 at Orlando 111, 2004-05 | 1 under 14 | nobody's | Eddie Jones played for Miami: a line of another game, kept as ESPN sent it |

ESPN's own running score gives a wrong team's points to the home side, so four of these five corrected games ended on
a wrong score before the fix (253510006 at 131-0). The official finals above are the header's.
