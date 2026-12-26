# stats.ncaa.org play-by-play pages whose Score cell changes order within the page

Unmodified (line endings normalized to LF, gzipped) `https://stats.ncaa.org/contests/<id>/play_by_play` pages, taken
from the public raw bundles `ncaa-<lg>-hoops-raw/<lg>/raw/<season>/<id>.json.gz`.

| file | contest | captured | why |
|---|---|---|---|
| `pbp_1717225.html.gz` | WBB 2019, UNLV at Fresno St. (55-66) | 2026-08-14 | Made shots post the home team's score first, every other row the away team's. Read one way throughout, both teams top out at 66. |
| `pbp_859305.html.gz` | MBB 2011, Boston U. and Hartford (55-49) | 2026-08-05 | The reverse: made shots post the away team first, every other row the home team. Read one way throughout, both teams top out at 55. |

The third case, a page that is home-first on every row, is `../bigballr/html/pbp_1613299.html` (Illinois and Maryland
at Madison Square Garden, 78-67). Used by `tests/mbb/test_mbb_ncaa_score_order.py`.
