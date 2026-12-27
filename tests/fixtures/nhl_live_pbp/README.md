<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Live NHL play-by-play against the released files](#live-nhl-play-by-play-against-the-released-files)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Live NHL play-by-play against the released files

Read by `tests/nhl/test_nhl_live_pbp.py`, with the payloads and shift charts of `tests/fixtures/nhl_canon`.

| File | Source | Captured |
| --- | --- | --- |
| `released.parquet` | the rows of games 2010020001, 2012020100, 2023020042, 2025020900, 2026020001 and 2026020530 in `play_by_play_{season}.parquet` of the `nhl_pbp_full` release | 2026-12-26, before that evening's rebuild with the second shot model: `xg` is the first model's |
| `players.parquet` | `load_nhl_rosters`, the shooters of those games: `player_id`, `position_code`, `shoots_catches` | 2026-12-26 |
| `TH020530.HTM.gz`, `TV020530.HTM.gz` | `www.nhl.com/scores/htmlreports/20262027/T{H,V}020530.HTM`, the time-on-ice reports of a game whose shift chart is empty | 2026-12-26 |
| `live_2026020602.json.gz` | `pbp`: `api-web.nhle.com/v1/gamecenter/2026020602/play-by-play` with the game at 17:11 of the first period, without `tvBroadcasts` and `summary`. `shifts`: the rows of `api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId=2026020602` seconds later, eight fields of each; the last shift it lists ended at 06:51 | 2026-12-26, 7:44 PM ET |
