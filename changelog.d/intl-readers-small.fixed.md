- **German ProA:** a finished game is no longer refused because another game is being played at that moment. The site
  sends the live game's updates to every visitor, and the `proa_*` game functions now leave them out. (#2145)
- **Argentina:** `laliganacional_standings()` raises `NoDataError` for a phase that is a bracket, not `AssetFetchError`.
  (#2145)
- **Hungary:** `hunbasket_schedule()` reads the men's 2009-10 and the women's 2012-13, where a later stage holds games
  under a regular-season code. A game that two stages list comes once, and an unknown day is null, not in year 1.
  (#2145)
- **Hungary:** `hunbasket_player()` and `hunbasket_player_career()` read a player without a club or a career table
  (no career rows), and a birth year the site prints as `-000` is null. (#2145)
- **Basketball readers:** the `plk`, `cibacopa`, `kls`, `lnp` and `laliganacional` functions raise `TypeError` for a
  query in `params`, which they used to drop. (#2145)
- **FEB:** `feb_standings()` reads a table that marks a sanctioned club in a last column without a name, as in Segunda
  FEB and LF2 2020-21. (#2145)
