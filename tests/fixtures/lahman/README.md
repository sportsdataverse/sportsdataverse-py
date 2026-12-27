# Lahman Baseball Database fixtures

Excerpts of the 27 CSV files of the Lahman Baseball Database, 2025 edition, for `tests/tools/test_build_lahman.py`.
Each file keeps the source's header and a subset of its rows, byte for byte, then gzipped.

**The Lahman Baseball Database is copyright 1996-2025 by SABR, via generous donation from Sean Lahman, and licensed under
a [Creative Commons Attribution-ShareAlike 3.0 Unported License](https://creativecommons.org/licenses/by-sa/3.0/). These
excerpts are under that license, not this repository's.**

- Source: the comma-delimited version on <https://sabr.org/lahman-database/>, captured 2026-12-24, once, from the Box
  folder that page links to. That folder is for people: its robots.txt closes the download route, so don't script it.
- Nine whole teams, so that team totals can be checked against their players: Boston 1871, the Yankees and Pirates of
  1927, the 1943 Homestead Grays, the Dodgers and Yankees of 1981 (the split season), Seattle 2001, and the Dodgers and
  Blue Jays of 2025.
- Tables without a team hold the rows of a few players and managers (Ruth, Gehrig, Gibson, Clemente, Valenzuela, Ichiro,
  Ohtani and others). `AllstarFull` also has every row that lists more than one starting position.
- `People`, `TeamsFranchises`, `Parks` and `Schools` hold the rows the other files point to. `Parks` also has `WAV01`,
  whose `parkalias` ends in a space.
