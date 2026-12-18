- **MBB/WBB:** `parse_ncaa_bb_game_pbp` splits the mixed-case 2009-10 stats.ncaa.org rows at the event word; it left
  the whole text in `event_type` on ~95% of 2009-10 games. The split also parses more rows on 53 released 2011+ games,
  mostly accented names. (#1676)
