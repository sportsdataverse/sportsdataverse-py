- **CFB play-by-play:** `yds_punted` reads the punt distance only where "yards" follows it, so "punt for no gain" is
  0 and "punt for a 1ST down" is null; 184 distinct play texts change. (#1655)
- **CFB play-by-play:** a flag enforced after a kickoff touchback or fair catch moves the next snap off the 25 (47
  rows in 82 games), and 2025+ overtime rows keep ESPN's sequence, so a snap after a timeout shows it used. (#1655)
- **CFB play-by-play:** `fumble_player_name` reads past spaced yard lines, turns "Last,First" into "First Last", and
  names the carrier of ", fumbled," lines; a fumble after a return takes the returner's roster id. (#1655)
