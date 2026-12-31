# MLB games for the shared play-by-play record

Six real games, one gzipped JSON file each: MLB's own live feed (`statsapi.mlb.com/api/v1.1/game/{id}/feed/live`), captured
2026-12-31. Read by `tests/common/test_canon_mlb.py`. The values are unchanged. Left out: the pitch tracking (`pitchData`, the
pitch type and the hot and cold zones), every section of `gameData` the record does not read, and the parts of the box score
that are not a batting, pitching or fielding total.

| Game | Why it is here |
| --- | --- |
| 155817 | Pirates at Cubs, 1968: the feed lists placeholders in place of the pitches |
| 632728 | Reds at Brewers, 2021: the pitcher changes during a plate appearance that ends in a walk |
| 661524 | Cleveland Guardians at Chicago White Sox, 2022: a dropped foul, an error that moves nobody |
| 718310 | Minnesota Twins at Chicago White Sox, 2023: 12 innings with a runner placed on second, a balk, wild pitches, and a strikeout whose batter was safe |
| 746942 | Blue Jays at Red Sox, 2024: suspended on June 26 and finished on August 26; one player is in both box scores |
| 750690 | Hartford at Reading, 2024 (Class AA): a triple play |
