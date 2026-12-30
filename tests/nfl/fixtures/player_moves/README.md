# NFL transaction feeds

Rows of the `sportsdataverse-data` releases `espn_nfl_transactions` and `yahoo_nfl_transactions`
(`transactions_2026.parquet` of each, read December 30, 2026), unchanged:

- every row of October 1 to 14, 2026 for six clubs (ESPN ids 9, 10, 13, 15, 25, 29);
- a few single entries the tests name: Bo Melton, DeForest Buckner, Garrett Bradbury, Joey Aguilar.

`players.parquet` is the part of nflverse's `players.parquet` that holds the players named in them, cut to
the nine columns `nfl_player_moves` reads.

On the whole 2026 files the function gives 11,207 moves. Of the 538 players new to a club in weeks 3 to 16 of
nflverse's weekly rosters, it has the move of 99.4%; ESPN alone has 95.0% and Yahoo alone 95.9%.
