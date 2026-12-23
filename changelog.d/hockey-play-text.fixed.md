- **NHL (ESPN):** `espn_nhl_pbp` reads 2009-10 to 2015-16, where nearly every game failed on an integer overflow, and
  the goals and penalties of 2002-03 and 2003-04; `sequenceNumber` is Int64. (#1889)
- **HockeyTech:** play-by-play keeps the visiting faceoff taker, the player hit and the goalie going out
  (`goalie_out_*`); PWHL player impact charges a penalty to the player who took it, not the one who served it. (#1889)
