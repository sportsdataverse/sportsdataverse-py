- **CFB:** `parse_cfb_ncaa_pbp` no longer reads a school's state in brackets ("Miami (OH)", "LN(PA)23") as a tackler or
  a pass breakup, or a bracketed nickname ("Walker,Scott (Tre)") as the player. `cfb_ncaa_player_defense` puts a stop or
  recovery the page gives to the school on the `TEAM` row. (#2018)
