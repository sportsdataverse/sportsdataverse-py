- **Yahoo:** the returns tables of 77 Yahoo functions list the columns the live API sends, each with a
  description. (#1879)
- **SHL and Basketligaen:** `parse_shl_schedule` and `parse_sportality_schedule`, called on their own, give a null score
  for a game not played yet; they gave the text `N/A`. The wrapper functions already returned null. (#1879)
- **MLS and NWSL docs:** MLS half lengths are described as milliseconds, not seconds, and NWSL short names say what
  they name. (#1879)
- **Docs:** the returns tables of the ASA goals-added, MLS match and standings, and NWSL lineup functions show each
  table returned, and 12 more (soccer, NFL, NBL, SHL, Basketligaen and Savant) match the live response. (#1879)
- **KenPom:** the three position tables of `kenpom_game_plan` keep the team's own row, which was dropped, and give each
  national rank its own `_rk` column. (#1879)
