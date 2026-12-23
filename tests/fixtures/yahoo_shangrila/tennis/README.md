# Yahoo tennis responses

Real bodies of the five Yahoo tennis queries, captured 2026-12-23 from
`https://graphite-secure.sports.yahoo.com/v1/query/shangrila/<query>` (no key; the runtime's `Origin` and `Referer`).
Lists are cut to a few entries each; every value kept is as the call returned it. A by-date and a tournament file
keep, per event, the first match of each kind (final, forfeited or cancelled; one or two players a side; with and
without a tiebreak). The Wimbledon file also keeps every final.

| File | Call |
|---|---|
| `matches_by_date_20260701.json` | `yahoo_tennis_matches_by_date(tournament_id="65", season="2026", date="2026-07-01")` |
| `tournaments_by_date_20260701.json` | `yahoo_tennis_tournaments_by_date(date="2026-07-01")`, the same five matches |
| `tournaments_by_date_20261014.json` | `yahoo_tennis_tournaments_by_date(date="2026-10-14")`, eight tournaments |
| `tournament_wimbledon_2026.json` | `yahoo_tennis_tournament(tournament_id="65", season="2026")` |
| `tournament_wimbledon_2012.json` | the same with `season="2012"`: whole, and empty (Yahoo has no draw that old) |
| `tournaments_atp_2026.json` | `yahoo_tennis_tournaments(league_id="atp", season="2026")`, the first three events |
| `playbook_match_15753055.json` | `yahoo_playbook_tennis_match(game_id="ten.g.15753055")`, whole |
