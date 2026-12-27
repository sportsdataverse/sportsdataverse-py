- **ACB:** `acb_competition_editions`, `acb_competition_current`, `acb_competition_rounds` and `acb_competition_weeks`
  ask for the Liga Endesa (`competition_ids=[1]`) when no competition is given. The API answers an empty list without
  one, so they returned no rows. (#2084)
- **NBL (Australia):** a count sent as text with a decimal (`"5.0"`) is 5, not null. `is_home` is set when a match and a
  team name different ids of the same team; it was null. (#2084)
- **FIBA:** a count sent as text with a decimal (`"12.0"`) is an integer, so its column keeps its type. (#2084)
- **ACB:** the competition functions accept a competition id sent as text (`"1"`) instead of refusing the answer.
  (#2084)
- **VTB League:** `season_name` and `season_abbrev` are the English text; the site now sends them in two languages.
  (#2084)
- **VTB League:** a player listed twice with the id once as text is one player; an id of `"0"` is nobody; a game log
  finds the player's team when its number is sent as text, and never by a number that can't be read. (#2084)
- **KBL:** `kbl_score_track` and `kbl_game_leaders` no longer request the box score, which they don't use,
  so a fault in it doesn't stop them. (#2084)
- **Italian league:** a round that the site's list of rounds lacks is refused: nothing says which stage of the
  playoffs its games are from. (#2084)
- **Danish league:** a competition list under its older key is read, also beside an empty new key. (#2084)
- **B.LEAGUE:** an All-Star team is never given a club's id because of its name. (#2084)
- **International basketball:** a warning about odd values names a game only when every row is of that game. For a
  schedule it named the first one. (#2084)
