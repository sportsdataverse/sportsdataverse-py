# The final test of the daily college rating

Written December 31, 2026 (points 1 to 5) and January 1, 2027 (what they are measured against), before any 2027 game
was scored. The settings are frozen on January 2, 2027. The test runs once, after the 2028 title games:
`run.py final`. Men and women are separate tests.

**Games.** 2027 from January 2 on, and all of 2028. Every seventh day both ratings are computed from the games before
that morning and scored on the next 28 days: squared error per possession of every ten-player stint's margin per 100
possessions.

**Against.** The published blended rating (`tools/models/cbb_blended_rating`) with its committed constants, computed as
of the same mornings. It is what readers see today.

The daily rating passes if all of these hold:

1. Its error is lower with all mornings pooled.
2. The 95% range of the difference lies wholly on the good side. It comes from drawing whole conferences again 10,000
   times within each season; a game counts half for each team's conference.
3. It is better in 2027 and in 2028, each by itself.
4. It is not measurably worse (range wholly on the bad side) for stints with a transfer, stints with a freshman, and
   the first four weeks of a season. 2027 has no first four weeks here, because the test starts in January.
5. A morning's rating is the same whether it is computed that day or later, within 0.0004. Every rating is a full
   rebuild from the games before the morning, and two tests hold it to that: one rewrites every later result, the other
   takes later games and players away. One thing may differ: about 1 in 350 names in the lineups is matched to its
   roster player only once more games are in. In the test both ratings use the matches of the whole season.

If one fails, the published blend stays.

`run.py final` takes no settings or output path. It reads the committed settings, wants a new folder of files from April
7, 2028 or later with both seasons running into April, and writes `result_{league}.json` here, which blocks a second run.
Commit that file whatever it says.

Seasons already read: 2013 to 2019 chose everything. 2020 to 2022 were read twice, and
scored again after the last fixes without a new choice. 2023 to 2026 were used up by
earlier ratings and are refused by `score`. No setting is fitted to another site's rating.
