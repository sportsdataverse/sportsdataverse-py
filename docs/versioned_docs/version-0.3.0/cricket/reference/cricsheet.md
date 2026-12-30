---
title: Cricket — Cricsheet ball-by-ball files and registers (cricsheet.org; open data, credit Cricsheet)
sidebar_label: Cricsheet ball-by-ball files and registers (cricsheet.org; open data, credit Cricsheet)
description: "Cricket — Cricsheet ball-by-ball files and registers (cricsheet.org; open data, credit Cricsheet) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Cricket — Cricsheet ball-by-ball files and registers (cricsheet.org; open data, credit Cricsheet)

`sportsdataverse.cricket` — 10 endpoints.

> **Note:** Data from Cricsheet (cricsheet.org), by Stephen Rushe, under the Open Data Commons Attribution License 1.0: use it freely and name the source.

> **Note:** A set of matches is one zip, downloaded whole on the first call. The last one is kept in memory for 15 minutes, so the five match functions cost one download between them, and so does a `match_id`. Requests from one process are spaced at least a second apart. Cricsheet answers many requests in a row with a waiting page: that raises `AssetFetchError`, and a few minutes' pause clears it.

> **Note:** Start with a small set: `cricsheet_deliveries` on every one-day international is 1.7 million rows and needs about 2 GB of memory.

> **Note:** With `return_parsed=False` the matches are a sequence that decodes each file as you reach it: `raw["items"][0]`, `len(raw["items"])`.

> **Note:** Match ids are Cricinfo's, and ESPN's event ids. Player ids are the register's: `cricsheet_people` maps them to Cricinfo's, which are ESPN's athlete ids, and to those of eleven other sites.

**See also** (this API family):

- [Cricsheet](https://cricsheet.org/) — ball-by-ball files, their format and the register
- [espn_cricket_scoreboard](https://py.sportsdataverse.org/docs/cricket/) — ESPN's scoreboards; its event ids are Cricsheet's match ids

## cricsheet_datasets

The sets of matches on offer, with the number of matches in each.

**Endpoint URL:** `GET https://cricsheet.org/downloads/`

**Valid URL:** [https://cricsheet.org/downloads/](https://cricsheet.org/downloads/)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cricsheet_datasets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `dataset` | String | Name of the set of matches, the `dataset` the match functions take. |
| `name` | String | Title of the set on Cricsheet's download page. |
| `group` | String | Kind of set: `recent`, `match type`, `club competition`, `event`, `year`, `country`, `club team` or `representative xi`. |
| `matches` | Int64 | Matches in the set. |
| `matches_female` | Int64 | Women's matches in the set. |
| `matches_male` | Int64 | Men's matches in the set. |
| `matches_withheld` | Int64 | Matches Cricsheet holds back from the set, such as those of the Afghanistan men's team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_datasets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_datasets-example}

```python
cricsheet_datasets()
```

## cricsheet_matches

Matches: teams, venue, toss, result, officials and players of the match.

**Endpoint URL:** `GET https://cricsheet.org/downloads/{dataset}_json.zip`

**Valid URL:** [https://cricsheet.org/downloads/mlc_json.zip](https://cricsheet.org/downloads/mlc_json.zip)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dataset` | `dataset` |  | `Y` |  | Set of matches, from ``cricsheet_datasets``: a competition (``ipl``, ``mlc``), a match type (``tests``, ``t20s``), a year, a country, a club, a window such as ``recently_added_7``, or ``all``. |
| `gender` | `gender` |  |  | `Y` | ``female`` or ``male`` for that half of the set; omitted, both. |
| `match_id` | `match_id` |  |  | `Y` | One match of the set; omitted, every match. |

### Returns {#cricsheet_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Cricinfo's id for the match, also ESPN's event id. |
| `season` | String | Season the match belongs to, such as `2026` or `2026/27`. |
| `match_date` | Date | First day the match was played on. |
| `last_date` | Date | Last day the match was played on. |
| `days_played` | Int64 | Number of days the match was played on. |
| `gender` | String | Whose match it is: `female` or `male`. |
| `match_type` | String | Kind of match: `Test`, `MDM` (multi-day), `ODI`, `ODM` (one-day), `T20` or `IT20` (T20 international). |
| `match_type_number` | Int64 | Number of the match among all of its type, such as the 2,404th Test. |
| `team_type` | String | Kind of teams: `international` or `club`. |
| `event` | String | Competition or series the match is part of. |
| `event_match_number` | Int64 | Number of the match within its competition or series. |
| `event_stage` | String | Stage of the competition, such as `Final`. |
| `event_group` | String | Group of the competition the match belongs to. |
| `event_sub_name` | String | Part of the competition the match belongs to, where it has a name of its own. |
| `team_1` | String | First team listed for the match. |
| `team_2` | String | Second team listed for the match. |
| `venue_id` | String | Register id of the venue. |
| `venue` | String | Name of the ground. |
| `city` | String | City the match was played in. |
| `overs` | Int64 | Overs each side was due to bat; null for a match without a limit. |
| `balls_per_over` | Int64 | Legal balls in an over, six in nearly every match. |
| `toss_winner` | String | Team that won the toss. |
| `toss_decision` | String | What the toss winner chose: `bat` or `field`. |
| `toss_uncontested` | Boolean | Whether the toss was awarded without being contested. |
| `winner` | String | Team that won; null for a tie, a draw or a match without a result. |
| `result` | String | Result of a match without an outright winner: `tie`, `draw` or `no result`. |
| `win_by_runs` | Int64 | Runs the winner won by; with `win_by_innings`, the runs beyond the innings. |
| `win_by_wickets` | Int64 | Wickets the winner had left. |
| `win_by_innings` | Int64 | `1` for a win by an innings and `win_by_runs` runs. |
| `method` | String | How an unusual result was reached, such as `D/L` for Duckworth-Lewis or `Awarded`. |
| `eliminator` | String | Team that won the super over after a tie. |
| `bowl_out_winner` | String | Team that won the bowl-out after a tie. |
| `player_of_match` | List | Names of the players of the match. |
| `player_of_match_ids` | List | Register ids of the players of the match, in the same order. |
| `umpires` | List | Names of the umpires on the field. |
| `umpire_ids` | List | Register ids of the umpires on the field, in the same order. |
| `tv_umpires` | List | Names of the television umpires. |
| `reserve_umpires` | List | Names of the reserve umpires. |
| `match_referees` | List | Names of the match referees. |
| `revision` | Int64 | Revision of Cricsheet's file for the match; it rises with each correction. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_matches-example}

```python
cricsheet_matches(dataset='mlc')
```

## cricsheet_match_players

The players named in each match, replacements included.

**Endpoint URL:** `GET https://cricsheet.org/downloads/{dataset}_json.zip`

**Valid URL:** [https://cricsheet.org/downloads/mlc_json.zip](https://cricsheet.org/downloads/mlc_json.zip)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dataset` | `dataset` |  | `Y` |  | Set of matches, from ``cricsheet_datasets``: a competition (``ipl``, ``mlc``), a match type (``tests``, ``t20s``), a year, a country, a club, a window such as ``recently_added_7``, or ``all``. |
| `gender` | `gender` |  |  | `Y` | ``female`` or ``male`` for that half of the set; omitted, both. |
| `match_id` | `match_id` |  |  | `Y` | One match of the set; omitted, every match. |

### Returns {#cricsheet_match_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Cricinfo's id for the match, also ESPN's event id. |
| `team` | String | Team the player was named in. |
| `opponent` | String | The other team in the match. |
| `player_id` | String | Register id of the player. |
| `player` | String | Name of the player in the match file. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_match_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_match_players-example}

```python
cricsheet_match_players(dataset='mlc')
```

## cricsheet_innings

Each innings' total, wickets, balls, extras and target.

**Endpoint URL:** `GET https://cricsheet.org/downloads/{dataset}_json.zip`

**Valid URL:** [https://cricsheet.org/downloads/mlc_json.zip](https://cricsheet.org/downloads/mlc_json.zip)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dataset` | `dataset` |  | `Y` |  | Set of matches, from ``cricsheet_datasets``: a competition (``ipl``, ``mlc``), a match type (``tests``, ``t20s``), a year, a country, a club, a window such as ``recently_added_7``, or ``all``. |
| `gender` | `gender` |  |  | `Y` | ``female`` or ``male`` for that half of the set; omitted, both. |
| `match_id` | `match_id` |  |  | `Y` | One match of the set; omitted, every match. |

### Returns {#cricsheet_innings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Cricinfo's id for the match, also ESPN's event id. |
| `innings` | Int64 | Number of the innings in the match, from 1, super overs included. |
| `batting_team` | String | Team batting in the innings. |
| `bowling_team` | String | Team bowling in the innings. |
| `super_over` | Boolean | Whether the innings is a super over. |
| `runs` | Int64 | Runs of the innings, extras and penalty runs included. |
| `wickets` | Int64 | Wickets that fell in the innings. |
| `balls` | Int64 | Legal balls bowled: every delivery but wides and no-balls. |
| `deliveries` | Int64 | Deliveries bowled, wides and no-balls included. |
| `runs_batter` | Int64 | Runs off the bat in the innings. |
| `runs_extras` | Int64 | Extras in the innings, without the penalty runs added before or after it. |
| `wides` | Int64 | Runs from wides. |
| `noballs` | Int64 | Runs from no-balls. |
| `byes` | Int64 | Runs from byes. |
| `legbyes` | Int64 | Runs from leg byes. |
| `penalty` | Int64 | Penalty runs given on a delivery. |
| `penalty_runs_before` | Int64 | Penalty runs the team started the innings with. |
| `penalty_runs_after` | Int64 | Penalty runs added once the innings was over. |
| `target_runs` | Int64 | Runs needed to win, for the side batting last in a limited-overs match. |
| `target_overs` | String | Overs to reach the target in, as text: `35.1` is 35 overs and one ball. |
| `declared` | Boolean | Whether the batting team declared. |
| `forfeited` | Boolean | Whether the innings was forfeited. |
| `absent_hurt` | List | Names of the players who did not bat because they were hurt. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_innings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_innings-example}

```python
cricsheet_innings(dataset='mlc')
```

## cricsheet_deliveries

Every ball: batter, bowler, runs, extras, reviews and the score after it.

**Endpoint URL:** `GET https://cricsheet.org/downloads/{dataset}_json.zip`

**Valid URL:** [https://cricsheet.org/downloads/mlc_json.zip](https://cricsheet.org/downloads/mlc_json.zip)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dataset` | `dataset` |  | `Y` |  | Set of matches, from ``cricsheet_datasets``: a competition (``ipl``, ``mlc``), a match type (``tests``, ``t20s``), a year, a country, a club, a window such as ``recently_added_7``, or ``all``. |
| `gender` | `gender` |  |  | `Y` | ``female`` or ``male`` for that half of the set; omitted, both. |
| `match_id` | `match_id` |  |  | `Y` | One match of the set; omitted, every match. |

### Returns {#cricsheet_deliveries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Cricinfo's id for the match, also ESPN's event id. |
| `innings` | Int64 | Number of the innings in the match, from 1, super overs included. |
| `batting_team` | String | Team batting in the innings. |
| `bowling_team` | String | Team bowling in the innings. |
| `super_over` | Boolean | Whether the innings is a super over. |
| `over` | Int64 | Over of the innings, counted from 0. |
| `delivery` | Int64 | Place of the delivery in its over, from 1, wides and no-balls included. |
| `ball` | String | Label of the ball, such as `0.1`; a wide or no-ball and its rebowl share one. |
| `batter` | String | Name of the batter facing. |
| `batter_id` | String | Register id of the batter facing. |
| `non_striker` | String | Name of the batter at the other end. |
| `non_striker_id` | String | Register id of the batter at the other end. |
| `bowler` | String | Name of the bowler. |
| `bowler_id` | String | Register id of the bowler. |
| `runs_batter` | Int64 | Runs off the bat from the delivery. |
| `runs_extras` | Int64 | Extras from the delivery. |
| `runs_total` | Int64 | All runs from the delivery. |
| `non_boundary` | Boolean | Whether a four or six was all run, without reaching the boundary. |
| `wides` | Int64 | Runs from wides. |
| `noballs` | Int64 | Runs from no-balls. |
| `byes` | Int64 | Runs from byes. |
| `legbyes` | Int64 | Runs from leg byes. |
| `penalty` | Int64 | Penalty runs given on a delivery. |
| `is_legal` | Boolean | Whether the delivery counts towards the over: not a wide or a no-ball. |
| `powerplay` | String | Powerplay the delivery is in: `mandatory`, `batting` or `fielding`; null outside one. |
| `wickets` | Int64 | Wickets that fell on the delivery. |
| `review_by` | String | Team that asked for a review of the delivery. |
| `review_batter` | String | Batter the review was about. |
| `review_decision` | String | Outcome of the review: `upheld`, `struck down` or, rarely, `technical failure`. |
| `review_umpires_call` | Boolean | Whether the review was struck down on umpire's call; null without a review. |
| `innings_balls` | Int64 | Legal balls of the innings so far, this delivery included. |
| `innings_runs` | Int64 | Runs of the innings so far, this delivery included. |
| `innings_wickets` | Int64 | Wickets of the innings so far, this delivery included. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_deliveries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_deliveries-example}

```python
cricsheet_deliveries(dataset='mlc', match_id=1528590)
```

## cricsheet_wickets

Each dismissal or retirement: how, off which ball, the bowler and the fielders.

**Endpoint URL:** `GET https://cricsheet.org/downloads/{dataset}_json.zip`

**Valid URL:** [https://cricsheet.org/downloads/mlc_json.zip](https://cricsheet.org/downloads/mlc_json.zip)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dataset` | `dataset` |  | `Y` |  | Set of matches, from ``cricsheet_datasets``: a competition (``ipl``, ``mlc``), a match type (``tests``, ``t20s``), a year, a country, a club, a window such as ``recently_added_7``, or ``all``. |
| `gender` | `gender` |  |  | `Y` | ``female`` or ``male`` for that half of the set; omitted, both. |
| `match_id` | `match_id` |  |  | `Y` | One match of the set; omitted, every match. |

### Returns {#cricsheet_wickets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Cricinfo's id for the match, also ESPN's event id. |
| `innings` | Int64 | Number of the innings in the match, from 1, super overs included. |
| `batting_team` | String | Team batting in the innings. |
| `bowling_team` | String | Team bowling in the innings. |
| `super_over` | Boolean | Whether the innings is a super over. |
| `over` | Int64 | Over of the innings, counted from 0. |
| `delivery` | Int64 | Place of the delivery in its over, from 1, wides and no-balls included. |
| `ball` | String | Label of the ball, such as `0.1`; a wide or no-ball and its rebowl share one. |
| `player_out` | String | Name of the batter who was out or retired. |
| `player_out_id` | String | Register id of the batter who was out or retired. |
| `kind` | String | How the batter left, such as `caught`, `run out` or `retired hurt`. |
| `is_wicket` | Boolean | Whether it counts as a wicket: `False` for a batter who retired hurt or not out. |
| `bowler` | String | Name of the bowler of the delivery. |
| `bowler_id` | String | Register id of the bowler of the delivery. |
| `bowler_credited` | Boolean | Whether the wicket is the bowler's, unlike a run out. |
| `fielders` | List | Names of the fielders involved, where the file names them. |
| `fielder_ids` | List | Register ids of the fielders involved, in the same order. |
| `substitute_fielder` | Boolean | Whether one of the fielders was a substitute. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_wickets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_wickets-example}

```python
cricsheet_wickets(dataset='mlc')
```

## cricsheet_people

The register of players and officials, with their ids on other sites.

**Endpoint URL:** `GET https://cricsheet.org/register/people.csv`

**Valid URL:** [https://cricsheet.org/register/people.csv](https://cricsheet.org/register/people.csv)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cricsheet_people-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `person_id` | String | Register id of the player or official, as in the match functions. |
| `name` | String | Name of the person as it is in the match files. |
| `unique_name` | String | Name of the person, made unique where two share one. |
| `cricinfo_id` | Int64 | Cricinfo's id for the person, also ESPN's athlete id. |
| `cricinfo_id_2` | Int64 | Second Cricinfo id, for a person who has two. |
| `cricinfo_id_3` | Int64 | Third Cricinfo id, for a person who has three. |
| `bcci_id` | String | Id on the Indian board's site (BCCI). |
| `bcci_id_2` | String | Second id on the Indian board's site (BCCI). |
| `bigbash_id` | String | Id on the Big Bash League's site. |
| `cricbuzz_id` | String | Id of the person on Cricbuzz. |
| `cricheroes_id` | String | Id of the person on CricHeroes. |
| `crichq_id` | String | Id of the person on CricHQ. |
| `cricingif_id` | String | Id of the person on Cricingif. |
| `cricketarchive_id` | String | Id of the person on CricketArchive. |
| `cricketarchive_id_2` | String | Second id of the person on CricketArchive. |
| `cricketworld_id` | String | Id of the person on Cricket World. |
| `nvplay_id` | String | Id of the person on NV Play. |
| `nvplay_id_2` | String | Second id of the person on NV Play. |
| `opta_id` | String | Id of the person in Opta's data. |
| `opta_id_2` | String | Second id of the person in Opta's data. |
| `pulse_id` | String | Id of the person in Pulse's data. |
| `pulse_id_2` | String | Second id of the person in Pulse's data. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_people-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_people-example}

```python
cricsheet_people()
```

## cricsheet_people_names

Other names that people in the register have appeared under.

**Endpoint URL:** `GET https://cricsheet.org/register/names.csv`

**Valid URL:** [https://cricsheet.org/register/names.csv](https://cricsheet.org/register/names.csv)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cricsheet_people_names-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `person_id` | String | Register id of the player or official, as in the match functions. |
| `name` | String | Another name the person has appeared under. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_people_names-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_people_names-example}

```python
cricsheet_people_names()
```

## cricsheet_venues

The register of venues, with their Cricinfo ids.

**Endpoint URL:** `GET https://cricsheet.org/register/venues.csv`

**Valid URL:** [https://cricsheet.org/register/venues.csv](https://cricsheet.org/register/venues.csv)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cricsheet_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `venue_id` | String | Register id of the venue. |
| `name` | String | Current name of the venue. |
| `unique_name` | String | Name of the venue, made unique where two share one. |
| `cricinfo_id` | Int64 | Cricinfo's id for the venue. |
| `cricinfo_id_2` | Int64 | Second Cricinfo id, for a venue that has two. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_venues-example}

```python
cricsheet_venues()
```

## cricsheet_venue_names

Other names that venues in the register have gone by.

**Endpoint URL:** `GET https://cricsheet.org/register/venue_names.csv`

**Valid URL:** [https://cricsheet.org/register/venue_names.csv](https://cricsheet.org/register/venue_names.csv)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cricsheet_venue_names-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `venue_id` | String | Register id of the venue. |
| `name` | String | Another name the venue has gone by. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#cricsheet_venue_names-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such set of matches, or no such match in it. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A `gender` other than `female` or `male`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a web page in place of the file. |

### Example {#cricsheet_venue_names-example}

```python
cricsheet_venue_names()
```
