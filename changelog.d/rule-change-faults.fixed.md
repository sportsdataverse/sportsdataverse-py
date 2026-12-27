- **MBB, WBB:** the projected field and every simulated season take 76 teams from 2027 (12 opening
  games); they used 68 in every season. Men's fields are 65 from 2001 to 2010 and women's 64 through 2021. (#2138)
- **College baseball, softball:** `college_baseball_state()` reads regular-season games right. ESPN's
  rows there give the bases and outs before the play, not after it, and most states were wrong. (#2138)
- **HockeyTech:** a goal at the corner of the canvas, a placeholder in nine junior leagues, has no
  location, shot distance or angle. (#2138)
- **NFL:** `nfl_season_standings()` and `calculate_nfl_standings()` use the six divisions of 1999 to
  2001; seeds now match the real playoff fields of those seasons. (#2138)
- **CFB:** `cfb_playoff_seeds()` and `cfb_standings()` give the four best-ranked champions of 2024 the
  top four seeds. Every other season is seeded straight, as before. (#2138)
