# NCAA player careers fixtures

Real rows for the names of about 90 careers a league, seasons 2010 to 2027, read on December 31, 2026 from the
`sportsdataverse-data` releases. Every row that carries one of those names is kept, so namesakes are in here too.

| File | Release | Columns |
| --- | --- | --- |
| `{mbb,wbb}_team_rosters` | `ncaa_{mbb,wbb}_team_rosters` | what `link_player_careers` reads |
| `{mbb,wbb}_espn_ids` | `{mbb,wbb}_player_aliases`, source `ncaa` | season, NCAA id, ESPN id |
| `{mbb,wbb}_schools` | `ncaa_espn_team_crosswalk` | season, NCAA team id, lasting school id |
| `{mbb,wbb}_other_ids` | `{mbb,wbb}_player_crosswalk` | season, NCAA id, Fox and Yahoo ids |

The names are a sample of each kind of link, 12 players a league with three or more schools since 2022, pairs that
are only possible, and namesakes that are easy to confuse. The whole releases link the same rows the same way.
