# Television breaks ESPN logs as a team's timeout

ESPN game summaries from cfbfastR-cfb-raw (`cfb/json/raw/{game_id}.json`), captured 2026-12-30. Kept: the header, the
drives and the scoring plays. The real timeouts in the test come from Fox's play by play of the same games, which
numbers them ("Timeout #1 by LIB").

| game | why |
| --- | --- |
| 401520330 | Middle Tennessee at Liberty, 2023: 19 rows named "Timeout", 7 of them real |
| 401636900 | UCF at Iowa State, 2024: 24 rows, 9 real, one of them at 1:55 beside the two-minute timeout |
