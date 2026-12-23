---
title: IDs and joins
sidebar_label: IDs and joins
sidebar_position: 3
description: "How player, team and game ids are typed in sportsdataverse-py and how to join frames from different sources safely."
---

# IDs and joins

Player, athlete, team and game ids are join keys, and a join is only as correct as
the dtype agreement on its two sides. This page sets out which dtype each part of
the package gives an id, where the exceptions are, and how to join safely.

## The rule: Int64 at the parser boundary

The ESPN, NHL and HockeyTech parsers emit every `id` / `*_id` column as `Int64`.
`*_ids` columns hold lists and are not ids. All three families go through one cast,
`_codegen_runtime._cast_ids_int64`, which is conservative:

- A column is converted only when every non-null value survives the cast. A String
  column with a value that is not an integer is left as it came, and the parser
  warns `SchemaDriftWarning` naming the column, so nothing is silently nulled or
  corrupted.
- A float-origin id goes straight to `Int64`, never through text, so it can never
  come out as `"123.0"`.
- Whitespace around a String id is stripped, and an empty string is null.
- An empty frame is cast too, so a result with no rows joins like one with rows.

A few ids are text by design and stay String: ESPN's `now_id` (`"1-44686270"`), the tennis
`event_id` (`"970-2026"`, a tournament and its year; `tournament_id` is the number), NHL
stats-rest `formatted_season_id` and the country `id`, and NFL.com gsis player ids
(`"00-0034796"`). MotoGP and World Rugby ids are long text ids. Compare text with text:
`pl.col("event_id") == "970-2026"`. With `return_as_pandas=True` the Int64 ids are pandas' nullable
`Int64`, or `int64[pyarrow]` for the Arrow-backed frames.

```python
from sportsdataverse.nba import espn_nba_game_rosters, espn_nba_scoreboard

games = espn_nba_scoreboard(dates="20240317")
roster = espn_nba_game_rosters(game_id=401585607)
print({c: str(games.schema[c]) for c in ("game_id", "home_id", "away_id")})
print({c: str(roster.schema[c]) for c in ("athlete_id", "team_id", "game_id")})
# {'game_id': 'Int64', 'home_id': 'Int64', 'away_id': 'Int64'}
# {'athlete_id': 'Int64', 'team_id': 'Int64', 'game_id': 'Int64'}
```

## The exceptions

### Check the release loader's ID types {#release-loaders-keep-their-published-dtypes}

Release loaders read Parquet files from GitHub Releases. Some return String
IDs where a live parser would emit Int64.

| Loader | String ID columns |
|---|---|
| `load_pwhl_pbp` | `team_id`, `player_team_id`, `home_team_id`, `away_team_id`, `game_season_id` |
| PWHL box scores | `player_id` |
| `load_wbb_rosters` | `athlete_id` |

The MBB, NBA and WNBA roster loaders normalize `athlete_id` to Int32. Their
game roster loaders and `load_wbb_game_rosters` normalize `game_id` to Int32.
When connecting providers, check which ID each side uses. For example, the
[NBA player crosswalk](recipes.md#match-nba-stats-players-to-espn) maps an
Int64 NBA Stats player ID to an Int32 ESPN athlete ID.

Joining one of those String columns to an Int64 column raises `SchemaError`. Cast
the release side first. An Int32 id (such as `team_id` in the NBA rosters or
`load_pwhl_xg_pbp`) joins an Int64 one as it is. Some loaders
already canonicalize their ids to Int64 at the loader boundary (the CFB loaders, for
example), so check the schema rather than assuming either way.

```python
import polars as pl
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_schedules

sched = load_pwhl_schedules([2025])            # Int64 ids
pbp = load_pwhl_pbp([2025])                    # release file: String team ids
print(sched.schema["home_team_id"], pbp.schema["team_id"])   # Int64 String

pbp = pbp.drop("home_team_id", "away_team_id")   # take the schedule's Int64 copies
pbp = pbp.with_columns(pl.col("team_id").cast(pl.Int64, strict=False))
home = pbp.join(sched.select("game_id", "home_team_id"), on="game_id").filter(
    pl.col("team_id") == pl.col("home_team_id")
)
```

### Play-by-play releases and join keys

Each loader reads the current season files from GitHub Releases when called.
The publisher controls refresh timing. A game can appear on the live scoreboard
before the next file update, and a reissued file can include corrections. Keep a
copy of the input files and the retrieval date for a reproducible analysis.

| Loader | First accepted season | Release and row grain |
|---|---|---|
| `load_mbb_pbp` | 2003 | [ESPN men's college basketball](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp), one event |
| `load_wbb_pbp` | 2004 | [ESPN women's college basketball](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_womens_college_basketball_pbp), one event |
| `load_cfb_pbp` | 2004 | [ESPN college football](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_pbp), one play record |
| `load_nfl_pbp` | 1999 | [nflverse](https://github.com/nflverse/nflverse-data/releases/tag/pbp), one play record including administrative events |
| `load_nfl_pbp` with `source="sdv"` | 1999 | [SportsDataverse NFL](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_model_pbp), one modeled play, excluding timeouts and administrative rows |

Use the **ending year** for college basketball (2025–26 is `2026`) and the
**starting year** for football. The earliest accepted year does not guarantee
coverage for every team or game.

- Join a schedule on `game_id` within the same league and source. For individual
  plays, use `game_id` and `play_id` together. Check uniqueness before a one-to-one
  join. Repeated events and missing actor IDs can occur in the published rows.
- The college loaders copy ESPN's `id` to an Int64 `play_id` when the file has
  only `id`. They preserve an existing `play_id`. CFB also fills missing season
  classifications from the schedule when available.
- NFL game IDs such as `2022_01_BUF_LA` and GSIS player IDs such as `00-0034857`
  are strings. Keep the leading zeros. The nflverse `id` column is distinct from
  `play_id`. Match the key dtypes before comparing the two releases, since
  nflverse can publish `play_id` as Float64 and SportsDataverse as Int64.

A multi-season request stacks rows in request order and fills columns absent
from some seasons with nulls. The default result is Polars. Call `.to_arrow()`
on it for an Arrow table or pass `return_as_pandas=True` for Arrow-backed
pandas columns that retain nullable integers.

With `seasons=[]` these loaders skip the download. College results have the
documented columns and zero rows. NFL returns zero rows and zero columns.
The college loaders warn and skip missing season files, returning the same
typed empty result if none resolve. An explicitly requested missing NFL file
raises `NoDataError`. When requesting every NFL season with `seasons=True`,
the latest season may still be unpublished and is skipped in that case.
Transport failures propagate.

### Name resolvers return raw ESPN strings

`find_team`, `find_athlete` and `find_event` return ESPN's own JSON record for the
match, a dict with camelCase keys, so `["id"]` is a string. Convert it with `int()`
before you compare it to, or join it against, a parser frame.

```python
from sportsdataverse import find_event, find_team

lakers = find_team("lakers", league="nba")
event = find_event(date="2024-03-17", league="nba", home="Orlando")
print(repr(lakers["id"]), repr(event["id"]))   # '13' '401585607'

team_id = int(lakers["id"])
game_id = int(event["id"])
```

### Soccer and cricket ESPN wrappers are still String

Not yet covered by the Int64 rule: the soccer leagues' `scoreboard`, `standings`,
`summary`, `teams_site` and `team_roster` wrappers, and the cricket leagues'
`scoreboard`, `standings` and `summary` wrappers. Codegen routes those to the soccer
and cricket parsers, which do not cast, so their ids are String. The same leagues'
other wrappers (`news`, `injuries`, ...) go through the common ESPN parsers and are
Int64.

```python
from sportsdataverse.soccer.epl import espn_epl_scoreboard

epl = espn_epl_scoreboard(dates="20241026")
print({c: str(epl.schema[c]) for c in ("event_id", "home_team_id", "away_team_id")})
# {'event_id': 'String', 'home_team_id': 'String', 'away_team_id': 'String'}
```

### Raw payloads are whatever the provider sent

A wrapper called with `raw=True` or `return_parsed=False` hands back the provider's
JSON, and some hand-written functions return dicts of lightly processed records. No
cast happens there. `espn_nba_pbp(game_id, return_parsed=False)["plays"]`, for example, is a list of
dicts whose `participants.0.athlete.id` arrives as a string.

## A worked join: shots to the game roster

This joins one NBA game's shooting plays to its game roster, so each shot carries
the shooter's name. The plays come from a raw payload (String ids), the roster from a
parser (Int64 ids), so the id is cast once at the boundary and the dtypes are
asserted before the join.

```python
import polars as pl
from sportsdataverse.nba import espn_nba_game_rosters, espn_nba_pbp

game_id = 401585607
plays = pl.from_dicts(espn_nba_pbp(game_id=game_id, return_parsed=False)["plays"], infer_schema_length=None)
roster = espn_nba_game_rosters(game_id=game_id)

shots = plays.filter(pl.col("shootingPlay") == True).select(
    "game_play_number",
    "text",
    "scoringPlay",
    pl.col("participants.0.athlete.id").cast(pl.Int64).alias("athlete_id"),
)

assert shots.schema["athlete_id"] == roster.schema["athlete_id"] == pl.Int64
shots = shots.join(
    roster.select("athlete_id", "athlete_display_name", "team_id"),
    on="athlete_id",
    how="left",
    validate="m:1",
)
assert shots["athlete_display_name"].null_count() == 0
print(shots.group_by("athlete_display_name").agg(pl.len().alias("shots")).sort("shots", descending=True).head(3))
```

`validate="m:1"` makes polars raise if the roster has two rows for one athlete, and
the null-count assertion catches a join that matched nothing, which is what a dtype
mismatch hidden by a cast to text looks like.

## Rules of thumb

- **Pick one dtype per id and cast at the boundary**, where the data enters your
  code, not in the middle of a pipeline.
- **Assert before you join**: `assert left.schema[key] == right.schema[key]`.
- **Never cast an id to text to make a join line up.** If you must have text, cast
  the integer (`pl.col("id").cast(pl.Int64).cast(pl.String)`), never a float, so you
  get `"123"` and not `"123.0"`; zero-padded source ids lose or gain leading zeros
  either way.
- **Stored frames**: if you persist parser output, keep the ids Int64 across every
  season. Concatenating an older String season with a new Int64 one through
  `pl.concat(how="diagonal_relaxed")` silently turns the column back into String. The
  [migration guide](migration-0-2-0.md#ids-are-int64-at-the-parser-boundary) has the
  producer checklist.
