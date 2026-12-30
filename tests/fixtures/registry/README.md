# registry fixtures

`espn_passing_receiving_2025.json`: the column names of four published 2025 season files, and three passers from
each passing file (the first, middle and last by Detmer rank among those with an interception and a sack), copied as
published. Read by `tests/test_metric_registry.py`.

| key | read with | 2025 file |
| --- | --- | --- |
| `cfb.passing` | release `espn_cfb_passing` | `cfb_passing_2025.parquet` |
| `cfb.receiving` | release `espn_cfb_receiving` | `cfb_receiving_2025.parquet` |
| `nfl.passing` | `load_nfl_passing([2025])` | release `nfl_passing` |
| `nfl.receiving` | `load_nfl_receiving([2025])` | release `nfl_receiving` |

Read 2026-12-30.
