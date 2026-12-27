- **Genius basketball games:** a game whose scorer closed the last period but never the game is now read, when its
  newest play ends the last regulation period or an overtime at 0:00 and the score is not tied. (#2152)
- **Genius basketball, games that have just ended:** such a game can still change, and an overtime may still follow.
  Read it again later when its plays have no `game` / `end` row. (#2152)
- **Genius basketball schedules:** a schedule whose blocks name no team or competition (`LKL`) is read when the page's
  own competition field matches the one asked for. Every page with that field is now checked by it. (#2152)
- **Genius basketball schedules:** an empty team or venue name is null instead of an empty text. (#2152)
- **Atrium site 326 (Montenegro):** the site's year is the START year, so `season_end_year` is one more than before:
  "CKL 2026/27" had 2026 and now has 2027. Ask for it with `season=2027` and its `competition_id`. (#2152)
