---
title: ESPN Core v2 players tutorial
description: "ESPN's Core v2 API is the deep, athlete-keyed side of its data: a player's bio, career statistics, the games they appeared in, and their injury reports."
sidebar_label: ESPN Core v2 players
sidebar_position: 22
custom_edit_url: https://github.com/sportsdataverse/sportsdataverse-py/edit/main/examples/notebooks/22_espn_core_v2_players.ipynb
---

# 👤 ESPN Core v2 athletes with `sportsdataverse-py`

> This page is the executed notebook [`22_espn_core_v2_players.ipynb`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/examples/notebooks/22_espn_core_v2_players.ipynb): [download it](https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/examples/notebooks/22_espn_core_v2_players.ipynb) to run it yourself.

ESPN's Core v2 API is the deep, athlete-keyed side of its data: a player's bio, career statistics, the games they appeared in, and their injury reports. Almost every league that ESPN serves through Core v2 gets the same wrappers, named `espn_<league>_player_<what>`. Golf has only a few of them, lacrosse has none, and neither golf nor the ten leagues below has `player_injuries`.

In this tutorial you will look an athlete up, read their career stats and event log, and check injuries, mostly for the NBA with a glance at the NFL and NHL. 🏀🏈🏒

## 🧰 The toolbox

| Function | What it gives you |
|---|---|
| [`espn_nba_players_index`](../nba/reference/core/player.md#espn_nba_players_index) | A page of the league's athletes, as links |
| [`espn_nba_player_core`](../nba/reference/core/player.md#espn_nba_player_core) | One athlete's record: bio, position, team, jersey |
| [`espn_nba_player_statisticslog`](../nba/reference/core/player.md#espn_nba_player_statisticslog) | One link per season the athlete has statistics for |
| [`espn_nba_player_career_stats`](../nba/reference/core/player.md#espn_nba_player_career_stats) | Career totals by stat category (the parsed frame may be empty, [#1520](https://github.com/sportsdataverse/sportsdataverse-py/issues/1520): the career-stats cell prints its shape and reads the raw body) |
| [`espn_nba_player_eventlog`](../nba/reference/core/player.md#espn_nba_player_eventlog) | The games of a season, and whether the athlete played (the parsed frame may be empty, [#1520](https://github.com/sportsdataverse/sportsdataverse-py/issues/1520): read raw here) |
| [`espn_nba_player_injuries`](../nba/reference/core/player.md#espn_nba_player_injuries) | The injury reports ESPN lists for the athlete under one `season` |
| [`espn_nba_injuries`](../nba/reference/site.md#espn_nba_injuries) | The league's whole injuries feed (Site v2), every team |

Swap `nba` for another league prefix: `espn_nfl_player_core`, `espn_nhl_player_injuries`, and so on.

## 🔌 Setup

```sh
pip install sportsdataverse
```

No API key needed: Core v2 is public.


```python
import polars as pl

import sportsdataverse.nba as nba
import sportsdataverse.nfl as nfl
import sportsdataverse.nhl as nhl

import re

pl.Config.set_tbl_rows(10)
pl.Config.set_tbl_cols(8)
_ = pl.Config.set_fmt_str_lengths(50)
```

Core v2 is seasonal and some routes answer HTTP errors, so a small `safe()` helper prints a one-line skip instead of stopping the notebook, naming whether the answer was *nothing there* (`NoDataError`) or *the fetch failed* (`AssetFetchError`). 🛟 A second helper reads the ESPN athlete id out of an injuries-feed entry.


```python
from sportsdataverse.errors import AssetFetchError, NoDataError

def safe(label, thunk):
    try:
        out = thunk()
        print(f"✅ {label}")
        return out
    except (NoDataError, AssetFetchError) as e:
        print(f"\u23ed\ufe0f  {label}: {type(e).__name__}: {e}")
        return None


def athlete_id(entry):
    """The ESPN athlete id inside an injuries-feed entry (the id is in the player-card link)."""
    return re.search(r"/id/(\d+)", entry["athlete"]["links"][0]["href"]).group(1)
```

## 🔎 Athlete lookup

Core v2 keys everything by ESPN's athlete id, the same id the Site v2 pages and the [fantasy](20_espn_fantasy_intro.md) player universe use. [`espn_nba_players_index`](../nba/reference/core/player.md#espn_nba_players_index) lists athletes as links, one page at a time, with the id inside each link:


```python
index = safe("NBA athletes index", lambda: nba.espn_nba_players_index(limit=5))
index.with_columns(athlete_id=pl.col("$ref").str.extract(r"athletes/(\d+)")).select("athlete_id", "$ref") if index is not None else None
```

    ✅ NBA athletes index





    shape: (5, 2)
    ┌────────────┬─────────────────────────────────────────────────────┐
    │ athlete_id ┆ $ref                                                │
    │ ---        ┆ ---                                                 │
    │ str        ┆ str                                                 │
    ╞════════════╪═════════════════════════════════════════════════════╡
    │ 4431679    ┆ http://sports.core.api.espn.com/v2/sports/basketba… │
    │ 5142620    ┆ http://sports.core.api.espn.com/v2/sports/basketba… │
    │ 2991235    ┆ http://sports.core.api.espn.com/v2/sports/basketba… │
    │ 4066261    ┆ http://sports.core.api.espn.com/v2/sports/basketba… │
    │ 4684682    ┆ http://sports.core.api.espn.com/v2/sports/basketba… │
    └────────────┴─────────────────────────────────────────────────────┘



With an id, [`espn_nba_player_core`](../nba/reference/core/player.md#espn_nba_player_core) returns the athlete's record as one row. Here is Luka Dončić (ESPN's record spells it `Doncic`), ESPN athlete `3945274`:


```python
ATHLETE = 3945274
core = safe("NBA player core", lambda: nba.espn_nba_player_core(athlete_id=ATHLETE))
core.select("full_name", "position_abbreviation", "display_height", "display_weight", "age", "debut_year", "jersey") if core is not None else None
```

    ✅ NBA player core





    shape: (1, 7)
    ┌─────────────┬──────────────────────┬────────────────┬────────────────┬─────┬────────────┬────────┐
    │ full_name   ┆ position_abbreviatio ┆ display_height ┆ display_weight ┆ age ┆ debut_year ┆ jersey │
    │ ---         ┆ n                    ┆ ---            ┆ ---            ┆ --- ┆ ---        ┆ ---    │
    │ str         ┆ ---                  ┆ str            ┆ str            ┆ i64 ┆ i64        ┆ str    │
    │             ┆ str                  ┆                ┆                ┆     ┆            ┆        │
    ╞═════════════╪══════════════════════╪════════════════╪════════════════╪═════╪════════════╪════════╡
    │ Luka Doncic ┆ G                    ┆ 6' 8"          ┆ 230 lbs        ┆ 27  ┆ 2018       ┆ 77     │
    └─────────────┴──────────────────────┴────────────────┴────────────────┴─────┴────────────┴────────┘



## 📊 Career statistics and the event log

[`espn_nba_player_statisticslog`](../nba/reference/core/player.md#espn_nba_player_statisticslog) has one row per season the athlete has statistics for, each a link to that season's stat lines:


```python
statlog = safe("NBA statistics log", lambda: nba.espn_nba_player_statisticslog(athlete_id=ATHLETE))
f"{statlog.height} seasons with statistics" if statlog is not None else None
```

    ✅ NBA statistics log





    '9 seasons with statistics'



The parsed frames of `espn_nba_player_career_stats` and `espn_nba_player_eventlog` have been empty ([#1520](https://github.com/sportsdataverse/sportsdataverse-py/issues/1520)); the cell below prints their shapes now. If a parsed frame is empty, read the raw body (`return_parsed=False`) and flatten the part you need, as this tutorial does. Career stats are grouped by category; each stat has a name, a value and a display value:


```python
parsed_career = safe("NBA career stats (parsed)", lambda: nba.espn_nba_player_career_stats(athlete_id=ATHLETE))
parsed_log = safe("NBA event log (parsed)", lambda: nba.espn_nba_player_eventlog(athlete_id=ATHLETE))
print("parsed career stats:", parsed_career.shape if parsed_career is not None else None,
      "| parsed event log:", parsed_log.shape if parsed_log is not None else None)

career_raw = safe("NBA career stats", lambda: nba.espn_nba_player_career_stats(athlete_id=ATHLETE, return_parsed=False))
career = None
if career_raw is not None:
    career = pl.DataFrame([
        {"category": cat["name"], "stat": s["name"], "value": s["value"]}
        for cat in career_raw["splits"]["categories"] for s in cat["stats"]
    ])
career.filter(pl.col("stat").is_in(["avgPoints", "avgRebounds", "avgAssists", "gamesPlayed"])) if career is not None else None
```

    ✅ NBA career stats (parsed)
    ✅ NBA event log (parsed)
    parsed career stats: (0, 0) | parsed event log: (0, 0)


    ✅ NBA career stats





    shape: (4, 3)
    ┌───────────┬─────────────┬───────────┐
    │ category  ┆ stat        ┆ value     │
    │ ---       ┆ ---         ┆ ---       │
    │ str       ┆ str         ┆ f64       │
    ╞═══════════╪═════════════╪═══════════╡
    │ general   ┆ avgRebounds ┆ 8.441948  │
    │ general   ┆ gamesPlayed ┆ 534.0     │
    │ offensive ┆ avgPoints   ┆ 29.488764 │
    │ offensive ┆ avgAssists  ┆ 8.215356  │
    └───────────┴─────────────┴───────────┘



[`espn_nba_player_eventlog`](../nba/reference/core/player.md#espn_nba_player_eventlog) lists the current season's games for the athlete and whether they played; each item links the event and the athlete's stat line for it. A page holds 25 games: for a longer season, ask for the next page with `params={"page": 2}`, and read `events.pageCount` for how many there are:


```python
log_raw = safe("NBA event log", lambda: nba.espn_nba_player_eventlog(athlete_id=ATHLETE, return_parsed=False))
if log_raw is not None:
    items = log_raw["events"]["items"]
    log = pl.DataFrame({
        "event_id": [i["event"]["$ref"].split("/events/")[1].split("?")[0] for i in items],
        "played": [i["played"] for i in items],
    })
    print(f"{log.height} of {log_raw['events']['count']} games listed, {log['played'].sum()} played")
    display(log.tail(5))
```

    ✅ NBA event log
    20 of 20 games listed, 20 played



    shape: (5, 2)
    ┌───────────┬────────┐
    │ event_id  ┆ played │
    │ ---       ┆ ---    │
    │ str       ┆ bool   │
    ╞═══════════╪════════╡
    │ 401910044 ┆ true   │
    │ 401909333 ┆ true   │
    │ 401910051 ┆ true   │
    │ 401910064 ┆ true   │
    │ 401910081 ┆ true   │
    └───────────┴────────┘


## 🏥 Player injuries

[`espn_nba_player_injuries`](../nba/reference/core/player.md#espn_nba_player_injuries) needs a **`season`**: the year in Core v2's `seasons/{year}` paths. That is the year a season **ends** for the NBA and NHL (`2027` for 2026-27) and the year it starts for the NFL. ESPN lists reports only under the **current** season, normally just the latest report per athlete, so it is not a history. To keep one, snapshot the league feed on a schedule: `sportsdataverse.espn_snapshots.espn_injuries_snapshot` fetches the day's report for one or more leagues, stamped with an `as_of_date`, ready to append to what you collected before.

To get an athlete who has a report, read the league's injuries feed (`espn_nba_injuries`) raw. It carries the current season, and each entry has the athlete's id:


```python
feed = safe("NBA injuries feed", lambda: nba.espn_nba_injuries(return_parsed=False))
entries = [i for team in feed["injuries"] for i in team["injuries"]] if feed else []
nba_season = feed["season"]["year"] if feed else None
print(f"{len(entries)} players on the NBA injuries feed, season {nba_season}")
```

    ✅ NBA injuries feed
    96 players on the NBA injuries feed, season 2027



```python
if entries:
    # some feed entries carry no `details` (and then no per-athlete report): take the first one that does
    injured = next((e for e in entries if e.get("details")), entries[0])
    reports = safe("NBA player injuries", lambda: nba.espn_nba_player_injuries(athlete_id=athlete_id(injured), season=nba_season))
    print(injured["athlete"]["displayName"])
    cols = ["status", "date", "type_name", "details_type", "details_detail", "details_return_date"]
    display(reports.select([c for c in cols if c in reports.columns])) if reports is not None else None
```

    ✅ NBA player injuries
    Luguentz Dort



    shape: (1, 6)
    ┌────────────┬─────────────────┬─────────────────┬──────────────┬────────────────┬─────────────────┐
    │ status     ┆ date            ┆ type_name       ┆ details_type ┆ details_detail ┆ details_return_ │
    │ ---        ┆ ---             ┆ ---             ┆ ---          ┆ ---            ┆ date            │
    │ str        ┆ str             ┆ str             ┆ str          ┆ str            ┆ ---             │
    │            ┆                 ┆                 ┆              ┆                ┆ str             │
    ╞════════════╪═════════════════╪═════════════════╪══════════════╪════════════════╪═════════════════╡
    │ Day-To-Day ┆ 2026-12-05T07:0 ┆ INJURY_STATUS_D ┆ Shoulder     ┆ Bruise         ┆ 2026-12-08      │
    │            ┆ 0Z              ┆ AYTODAY         ┆              ┆                ┆                 │
    └────────────┴─────────────────┴─────────────────┴──────────────┴────────────────┴─────────────────┘


The same two calls work for the NFL and NHL. The football season is named by the year it starts, so the feed's `season` is the one to pass in each league:


```python
for label, mod, prefix in [("NFL", nfl, "nfl"), ("NHL", nhl, "nhl")]:
    feed_lg = safe(f"{label} injuries feed", lambda: getattr(mod, f"espn_{prefix}_injuries")(return_parsed=False))
    items_lg = [i for team in feed_lg["injuries"] for i in team["injuries"]] if feed_lg else []
    if not items_lg:
        continue
    first = next((e for e in items_lg if e.get("details")), items_lg[0])
    got = safe(f"{label} player injuries",
               lambda: getattr(mod, f"espn_{prefix}_player_injuries")(athlete_id=athlete_id(first), season=feed_lg["season"]["year"]))
    if got is not None:
        print(label, first["athlete"]["displayName"], f"({got.height} report(s))")
        display(got.select([c for c in ["status", "date", "details_type"] if c in got.columns]))
```

    ✅ NFL injuries feed
    ✅ NFL player injuries
    NFL Zaven Collins (1 report(s))



    shape: (1, 3)
    ┌──────────────┬───────────────────┬──────────────┐
    │ status       ┆ date              ┆ details_type │
    │ ---          ┆ ---               ┆ ---          │
    │ str          ┆ str               ┆ str          │
    ╞══════════════╪═══════════════════╪══════════════╡
    │ Questionable ┆ 2026-12-05T01:21Z ┆ Hip          │
    └──────────────┴───────────────────┴──────────────┘


    ✅ NHL injuries feed


    ✅ NHL player injuries
    NHL A.J. Greer (1 report(s))



    shape: (1, 3)
    ┌─────────────────┬───────────────────┬──────────────┐
    │ status          ┆ date              ┆ details_type │
    │ ---             ┆ ---               ┆ ---          │
    │ str             ┆ str               ┆ str          │
    ╞═════════════════╪═══════════════════╪══════════════╡
    │ Injured Reserve ┆ 2026-12-01T18:15Z ┆ Upper Body   │
    └─────────────────┴───────────────────┴──────────────┘


### ⚠️ Ten leagues have no `player_injuries` wrapper

ESPN's Core v2 injuries route answered HTTP 500 for every athlete tried in MLS, Liga MX, the Champions League, the Europa League, NWSL, the World Cup, the Women's World Cup, college baseball and college softball, and lists no athletes at all for the CFL (checked 2026-12-04/05; [sdv-py #1508](https://github.com/sportsdataverse/sportsdataverse-py/pull/1508)). Those ten leagues have **no** `espn_<league>_player_injuries`. Each still has an `espn_<league>_injuries` wrapper for the league's injuries feed, but that feed is not a safe substitute: on 2026-12-05 it answered HTTP 500 for college baseball and softball and returned no entries for the CFL and the soccer leagues. The cell below checks which wrappers the installed version has, then calls each feed and counts its entries, so the page shows today's answer:


```python
import importlib

leagues = [("football.cfl", "cfl"), ("baseball.college_baseball", "college_baseball"),
           ("baseball.college_softball", "college_softball"), ("soccer.mls", "mls"), ("soccer.ligamx", "ligamx"),
           ("soccer.ucl", "ucl"), ("soccer.uel", "uel"), ("soccer.nwsl", "nwsl"), ("soccer.wc", "wc"),
           ("soccer.wwc", "wwc"), ("nba", "nba")]  # nba is the control: it has both
rows = []
for module, prefix in leagues:
    mod = importlib.import_module(f"sportsdataverse.{module}")
    try:
        raw = getattr(mod, f"espn_{prefix}_injuries")(return_parsed=False)
        result = f"{sum(len(t['injuries']) for t in raw['injuries'])} entries"
    except (NoDataError, AssetFetchError) as e:
        code = re.search(r"HTTP \d+", str(e))
        result = f"{type(e).__name__} ({code.group(0) if code else 'no HTTP code'})"
    rows.append({"league": prefix,
                 "player_injuries": hasattr(mod, f"espn_{prefix}_player_injuries"),
                 "injuries feed": result})
with pl.Config(tbl_rows=len(rows)):
    display(pl.DataFrame(rows))
```


    shape: (11, 3)
    ┌──────────────────┬─────────────────┬────────────────────────────┐
    │ league           ┆ player_injuries ┆ injuries feed              │
    │ ---              ┆ ---             ┆ ---                        │
    │ str              ┆ bool            ┆ str                        │
    ╞══════════════════╪═════════════════╪════════════════════════════╡
    │ cfl              ┆ false           ┆ 0 entries                  │
    │ college_baseball ┆ false           ┆ AssetFetchError (HTTP 500) │
    │ college_softball ┆ false           ┆ AssetFetchError (HTTP 500) │
    │ mls              ┆ false           ┆ 0 entries                  │
    │ ligamx           ┆ false           ┆ 0 entries                  │
    │ ucl              ┆ false           ┆ 0 entries                  │
    │ uel              ┆ false           ┆ 0 entries                  │
    │ nwsl             ┆ false           ┆ 0 entries                  │
    │ wc               ┆ false           ┆ 0 entries                  │
    │ wwc              ┆ false           ┆ 0 entries                  │
    │ nba              ┆ true            ┆ 96 entries                 │
    └──────────────────┴─────────────────┴────────────────────────────┘


The generic soccer family `espn_soccer_player_injuries(league=...)` stays, but raises `AssetFetchError` for those soccer leagues because the route answers 500. A feed that returns no entries is not an error: check the count before you rely on it, and snapshot a feed that has entries (`sportsdataverse.espn_snapshots.espn_injuries_snapshot`) if you want a history.

## 🧭 Where next

- Every generated `espn_<league>_<endpoint>` wrapper takes `return_parsed=False` for the raw body and `return_as_pandas=True` for pandas.
- Frames from different leagues have different injury columns; stack them with `pl.concat(..., how="diagonal")`.
- Other Core v2 athlete wrappers: `espn_<league>_player_awards`, `_player_contracts`, `_player_records`, `_player_seasons`, `_player_notes` and `_player_vs_player`. The full list is on the [NBA Core v2 reference page](../nba/reference/core.md).
- For the newer ESPN leagues, see the [other ESPN leagues tutorial](15_other_espn_leagues_intro.md).
