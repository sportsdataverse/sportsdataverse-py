# Open Wyscout match, with socceraction's own output

| File | What |
|---|---|
| `events_2058017.json` | Every event of the 2018 World Cup final (France 4-2 Croatia), from `events_World_Cup.json`. Unused fields are left out. |
| `matches_2058017.json` | The match, with its lineups, from `matches_World_Cup.json`. |
| `2058017_spadl.parquet` | socceraction 1.5.3 on those events: SPADL actions (`act_`), VAEP features (`f_`), targets (`y_`) and values for made-up chances (`v_`). |
| `2058017_atomic.parquet` | The same for atomic SPADL and Atomic-VAEP. |
| `2058017_minutes.parquet` | socceraction's minutes per player. |

The match has an own goal and a penalty, which is why it was picked.

Data: Pappalardo, L. and others, "A public data set of spatio-temporal match events in soccer competitions",
Scientific Data 6, 236 (2019), <https://doi.org/10.6084/m9.figshare.c.4415000>, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Downloaded December 26, 2026. The parquet files are written by `tools/models/freeze_socceraction_vaep_oracle.py`;
socceraction is MIT (c) 2019 KU Leuven Machine Learning Research Group.
