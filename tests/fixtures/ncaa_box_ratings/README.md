# College games ESPN has no team box for

Real rows cut from the public `sportsdataverse-data` releases on 2026-12-23, for
`tests/mbb/test_mbb_rating_sources.py`. No value was edited; only the columns the ratings read are kept.

| File | Release | Rows |
|---|---|---|
| `mbb_schedule_2017`, `mbb_team_box_2017` | `espn_mens_college_basketball_{schedules,team_boxscores}` | Eastern Washington's (`331`) 34 finals; the box has none of them, so it is empty |
| `ncaa_mbb_team_box_2017`, `ncaa_mbb_schedule_2017` | same names | the same 34 games |
| `wbb_schedule_{2012,2014}`, `wbb_team_box_{2012,2014}` | `espn_womens_college_basketball_{schedules,team_boxscores}` | every Albany (`399`) and LIU (`2341`) game, 63 a season; ESPN has a box for 8 and 6 of them |
| `ncaa_wbb_team_box_{2012,2014}`, `ncaa_wbb_schedule_{2012,2014}` | same names | the same games. Albany has no ESPN id here and LIU carries `112358` |
| `wbb_schedule_2010` | `espn_womens_college_basketball_schedules` | America East conference games, 86 |
| `wbb_schedule_2010_no_conference` | `espn_womens_college_basketball_schedules` | Texas A&M-Corpus Christi's (`357`) 35 games of 2009-10; ESPN gives the team no conference id |
