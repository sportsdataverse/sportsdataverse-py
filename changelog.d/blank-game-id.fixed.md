- **NBA / WNBA / G League Stats:** the season endpoints that can be narrowed to one game (`leaguegamefinder`,
  `playergamestreakfinder`, `shotchartdetail`, `shotchartlineupdetail`, `teamdashlineups`, `videodetailsasset`) work
  again with their default blank game id, which means every game. Since #2263 they raised "GameID must be an integer of
  up to ten digits". The blank is now sent as is; it used to go out as ten zeros. (#0000)
