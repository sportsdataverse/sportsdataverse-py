# NET site corrections (`net_site_corrections.csv`)

Division I games that the NCAA's own records place at a different site than ESPN's
`neutral_site` flag does. `net_formula_components()` applies them before it fits (the `blend`
method and every other function keep ESPN's flag). `net_site_corrections()` reads the file.

The NET's two parts each carry a home-court term, so a game counted as neutral when the NCAA
counts it as a home game moves both teams a little. With the 61 rows applied, the men's daily
ranking of 2023-12-05 goes from 89 to 126 teams on their exact official rank (of 362), and that of
2027-01-01 from 204 to 246 (of 365).

| Column | Meaning |
|---|---|
| `league` | `mens` or `womens`. |
| `season` | End year: `2024` is 2023-24. |
| `game_id` | ESPN game id. |
| `date` | Game date. |
| `site` | Where the NCAA places the game, relative to ESPN's home team: `home` (ESPN's home team is at home), `away` (ESPN's away team is the home team) or `neutral`. |
| `espn_site` | What ESPN's flag says: `home` or `neutral`. Kept so a later ESPN correction shows up as a row that no longer differs. |

## Where the rows come from

- Men, 2024 to 2027 (57 rows: 19, 9, 17 and 12 through 2026-12-31): the site of every Division I
  game in the NCAA box score data collected in [bchare/ncaabball](https://github.com/bchare/ncaabball),
  compared with ESPN's flag. Games were paired by the two teams, the date (one day of tolerance for
  late tip-offs) and the final score, never by name similarity alone.
- Women, 2027 (4 rows): four games ESPN lists as neutral that the team records on ncaa.com count
  as home games, found when those records and the ones built from ESPN disagreed.

Nothing here comes from stats.ncaa.org or Sports Reference.

## Coverage and weak spots

- Women's seasons before 2027 and men's before 2024 have no rows: nothing was compared there, which
  is not the same as no differences. The women's formula still reproduces those seasons closely
  (see `tests/fixtures/bb_college_season/README.md`).
- A game missing from the file is treated as ESPN flags it. The list is not needed for the formula
  to run.
- The 2027 rows stop at 2026-12-31. Later games of the season are not compared yet.

## Maintaining the list

Add a row when a team's home, road and neutral records built from ESPN disagree with the NCAA's
team sheet and the game is the reason. Keep the ESPN flag in `espn_site`. Remove a row only when
the NCAA's record changes, not when ESPN's does: a row whose `site` equals ESPN's new flag does no
harm. `tests/mbb/test_mbb_net_formula.py::test_site_corrections_are_what_the_ncaa_lists` checks
the file's shape, that every 2024, 2025 and 2027 men's row is a game in the committed schedules,
and that `espn_site` there is still what ESPN says.
