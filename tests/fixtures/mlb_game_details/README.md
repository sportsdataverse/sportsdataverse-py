# mlb_game_details fixtures

Real MLB Stats API live feeds (`/v1.1/game/<game_pk>/feed/live`), cut to what `mlb_probables()`, `mlb_batting_orders()`
and `mlb_game_info()` read, captured in December 2026: five MLB games (`194722`, `413948`, `745282`, `775345`, `849851`)
and three minor-league ones (`228303` Single-A 2008, `816933` Triple-A 2026, `849167` Rookie 2026).

`schedule_2026-07-10.json` is five games of `/v1/schedule?sportId=11,12,14,16&date=2026-07-10&hydrate=team`, one of
them postponed.

`baseballr.json` is what baseballr's functions of the same names, and its `mlb_game_pks()`, returned for them.
