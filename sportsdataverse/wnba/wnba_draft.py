"""ESPN WNBA draft picks scraper.

Single ESPN endpoint:
    site.web.api.espn.com/apis/site/v2/sports/basketball/wnba/draft?season={year}

ESPN ships the modern draft response with each pick inlined under
``picks[]``, carrying the rich athlete metadata (display name, height,
position id, college team, headshot, ESPN profile link) the older
``sports.core.api.espn.com`` ``/draft/rounds`` endpoint required a separate
``$ref`` resolution to fetch. This wrapper flattens that ``picks[]`` array
to a single polars DataFrame, one row per pick.

Team and position names are not on the pick itself: they come from the
payload's top-level ``teams[]`` and ``positions[]``, matched on ``teamId`` and
``position.id``.

Fields ESPN does not ship on the draft response (e.g. ``firstName`` /
``lastName``, ``weight``, ``age``, birth city / state, school id) come back
as ``None``. ``athlete_id`` is ESPN's draft-prospect id, not the player id the
rest of the WNBA functions use, so match players by name to look them up.
"""

from __future__ import annotations

import re
from typing import Any, Literal, overload
from collections.abc import Iterator as _Iterator

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _download_json
from sportsdataverse.dl_utils import download

_OUTPUT_COLUMNS: list[str] = [
    "season",
    "round_number",
    "pick_number",
    "overall_pick",
    "team_id",
    "team_abbreviation",
    "team_display_name",
    "athlete_id",
    "athlete_first_name",
    "athlete_last_name",
    "athlete_full_name",
    "athlete_display_name",
    "athlete_position_id",
    "athlete_position_name",
    "athlete_position_abbreviation",
    "athlete_height",
    "athlete_weight",
    "athlete_age",
    "athlete_birth_city",
    "athlete_birth_state",
    "headshot_href",
    "school_id",
    "school_name",
    "school_abbreviation",
    "link_web",
]


@overload
def espn_wnba_draft(
    season: int,
    *,
    raw: Literal[True],
    return_as_pandas: bool = ...,
    **kwargs: Any,
) -> dict[str, Any]: ...
@overload
def espn_wnba_draft(
    season: int,
    *,
    raw: Literal[False] = ...,
    return_as_pandas: Literal[True],
    **kwargs: Any,
) -> pd.DataFrame: ...
@overload
def espn_wnba_draft(
    season: int,
    *,
    raw: Literal[False] = ...,
    return_as_pandas: Literal[False] = ...,
    **kwargs: Any,
) -> pl.DataFrame: ...
def espn_wnba_draft(
    season: int,
    *,
    raw: bool = False,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame | dict[str, Any]:
    """Pull ESPN WNBA draft picks for a season.

    Args:
        season: Season year (e.g. ``2024`` for the 2024 WNBA Draft).
            Forwarded to ESPN as ``?season=YYYY``.
        raw: If True, returns the parsed JSON dict before any flattening.
        return_as_pandas: If True, returns a pandas DataFrame; otherwise
            polars.
        **kwargs: Forwarded to ``sportsdataverse.dl_utils.download``.

    Returns:
        Polars (or pandas) DataFrame with one row per draft pick.
        Documented columns: ``season``, ``round_number``, ``pick_number``,
        ``overall_pick``, ``team_id``, ``team_abbreviation``,
        ``team_display_name``, ``athlete_id``, ``athlete_first_name``,
        ``athlete_last_name``, ``athlete_full_name``,
        ``athlete_display_name``, ``athlete_position_id``,
        ``athlete_position_name``, ``athlete_position_abbreviation``,
        ``athlete_height``, ``athlete_weight``, ``athlete_age``,
        ``athlete_birth_city``, ``athlete_birth_state``, ``headshot_href``,
        ``school_id``, ``school_name``, ``school_abbreviation``,
        ``link_web``.

        ``school_name`` is the college (``"Oregon"``), not its nickname. ESPN
        lists a player drafted from outside US college basketball under a
        country or a club, and that is what ``school_name`` holds for them.

        Fields ESPN does not ship on the draft response (e.g.
        first / last name, weight, age, birth location, school id) come
        back as ``None``. ``athlete_id`` is ESPN's draft-prospect id, not the
        player id the rest of the WNBA functions use.

        If ``raw=True``, returns the raw response dict.

    Raises:
        ValueError: Two records for the same overall pick disagree on the
            team or athlete when flattening the response.
        sportsdataverse.errors.NoDataError: ESPN returned 404.
        requests.exceptions.RequestException: Other network failures after
            retries.

    Example:
        Pull a single draft year — one row per pick::

            from sportsdataverse.wnba import espn_wnba_draft
            draft = espn_wnba_draft(season=2024)
            print(draft.shape)
            draft.select(
                ["overall_pick", "round_number", "team_abbreviation", "athlete_display_name", "school_name"]
            ).head(12)

        First-round picks only::

            import polars as pl
            draft.filter(pl.col("round_number") == 1).head()

        Pandas round-trip — convenient for joining against your own roster table::

            draft_pd = espn_wnba_draft(season=2024, return_as_pandas=True)
            draft_pd[["overall_pick", "athlete_display_name", "school_name"]].head()

        See Also:
            * `wehoop`_ — R sister package; mirrors this surface
            * `nba_api`_ — alternative Python source for NBA/WNBA stats endpoints
            * `hoopR`_ — companion R package for men's basketball

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    url = f"https://site.web.api.espn.com/apis/site/v2/sports/basketball/wnba/draft?season={season}"
    payload: dict[str, Any] = _download_json(download, url, **kwargs)

    if raw:
        return payload

    rows = list(_iter_pick_rows(payload, season))

    if not rows:
        empty = pl.DataFrame(schema=_build_schema())
        return empty.to_pandas() if return_as_pandas else empty

    df = pl.DataFrame(rows, schema=_build_schema())
    return _as_pandas(df) if return_as_pandas else df


def _build_schema() -> dict[str, type[pl.DataType] | pl.DataType]:
    int_cols = {
        "season",
        "round_number",
        "pick_number",
        "overall_pick",
        "team_id",
        "athlete_id",
        "athlete_position_id",
        "athlete_age",
        "school_id",
    }
    float_cols = {"athlete_weight"}
    schema: dict[str, type[pl.DataType] | pl.DataType] = {}
    for col in _OUTPUT_COLUMNS:
        if col in int_cols:
            schema[col] = pl.Int64
        elif col in float_cols:
            schema[col] = pl.Float64
        else:
            schema[col] = pl.Utf8
    return schema


def _draft_picks(payload: dict[str, Any]) -> _Iterator[tuple[dict, dict]]:
    """Walk both ESPN shapes, retaining round metadata on overlapping selections."""
    rounds = payload.get("rounds")
    if isinstance(rounds, list):
        for rd in rounds:
            if not isinstance(rd, dict):
                continue
            for pick in rd.get("picks") or []:
                if isinstance(pick, dict):
                    yield rd, pick
    for pick in payload.get("picks") or []:
        if isinstance(pick, dict):
            yield {}, pick


def _selections(payload: dict[str, Any]) -> _Iterator[tuple[dict, dict]]:
    """Prefer the nested record when a flat list repeats it alongside extra picks."""
    by_number: dict[int, tuple[dict, dict]] = {}
    unnumbered: list[tuple[dict, dict]] = []
    for rd, pick in _draft_picks(payload):
        overall = _coerce_int(pick.get("overall") or pick.get("overallPick"))
        if overall is None or overall < 1:
            unnumbered.append((rd, pick))
            continue
        if overall in by_number:
            prior_round, prior = by_number[overall]
            by_number[overall] = prior_round, _merge_selection(overall, prior, pick)
            continue
        by_number[overall] = rd, pick
    for number in sorted(by_number):
        yield by_number[number]
    yield from unnumbered


def _merge_selection(number: int, prior: dict, pick: dict) -> dict:
    """A repeated selection cannot silently replace a team or athlete."""

    def identity(row: dict) -> tuple[int | None, int | None, int | None]:
        team = row.get("team")
        athlete = row.get("athlete")
        team_id = team.get("id") if isinstance(team, dict) else None
        athlete_id = athlete.get("id") if isinstance(athlete, dict) else None
        # Alternative IDs are a separate namespace. Compare like with like.
        alternative = athlete.get("alternativeId") if isinstance(athlete, dict) else None
        return _coerce_int(team_id or row.get("teamId")), _coerce_int(athlete_id), _coerce_int(alternative)

    for first, second in zip(identity(prior), identity(pick), strict=True):
        if first is not None and second is not None and first != second:
            raise ValueError(f"Conflicting team or athlete for overall pick {number}")
    # The nested round may carry only a pick number and team. Fill missing
    # fields from the supplemental record without modifying the raw payload.
    merged = {**pick, **{k: v for k, v in prior.items() if v is not None}}
    for key in ("team", "athlete"):
        if isinstance(prior.get(key), dict) and isinstance(pick.get(key), dict):
            merged[key] = {**pick[key], **{k: v for k, v in prior[key].items() if v is not None}}
    return merged


def _iter_pick_rows(payload: dict[str, Any], season: int) -> _Iterator[dict[str, Any]]:
    """Yield the live view of the same selections as the release parser."""
    teams = _by_id(payload.get("teams"))
    positions = _by_id(payload.get("positions"))
    for rd, pick in _selections(payload):
        round_no = _coerce_int(rd.get("number") or rd.get("round"))
        row = _pick_to_row(pick, season=season, round_default=round_no, teams=teams, positions=positions)
        if row is not None:
            yield row


def _pick_to_row(
    pick: Any,
    season: int,
    round_default: int | None = None,
    teams: dict[str, dict[str, Any]] | None = None,
    positions: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Flatten a single inlined ESPN pick dict to an output row.

    ``teams`` / ``positions`` are the payload's own tables, keyed by id. A value on the pick wins.
    """
    if not isinstance(pick, dict):
        return None

    athlete = pick.get("athlete") or {}
    if not isinstance(athlete, dict):
        athlete = {}
    position = athlete.get("position") or {}
    if not isinstance(position, dict):
        position = {}
    position = _with_lookup(position, positions or {}, position.get("id"))
    school = athlete.get("team") or {}
    if not isinstance(school, dict):
        school = {}
    headshot = athlete.get("headshot") or {}
    if not isinstance(headshot, dict):
        headshot = {}

    row: dict[str, Any] = dict.fromkeys(_OUTPUT_COLUMNS)
    row["season"] = int(season)
    row["round_number"] = _coerce_int(pick.get("round")) or round_default
    row["pick_number"] = _coerce_int(pick.get("pick"))
    row["overall_pick"] = _coerce_int(pick.get("overall") or pick.get("overallPick"))

    # Team id ships at the pick level on the modern endpoint; ``team`` may
    # also exist as a richer dict on some payloads.
    pick_team = pick.get("team")
    if not isinstance(pick_team, dict):
        pick_team = {}
    pick_team = _with_lookup(pick_team, teams or {}, pick_team.get("id") or pick.get("teamId"))
    row["team_id"] = _coerce_int(pick_team.get("id") or pick.get("teamId"))
    row["team_abbreviation"] = _stringify(pick_team.get("abbreviation"))
    row["team_display_name"] = _stringify(pick_team.get("displayName"))

    row["athlete_id"] = _coerce_int(athlete.get("id") or athlete.get("alternativeId"))
    row["athlete_first_name"] = _stringify(athlete.get("firstName"))
    row["athlete_last_name"] = _stringify(athlete.get("lastName"))
    row["athlete_full_name"] = _stringify(athlete.get("fullName"))
    row["athlete_display_name"] = _stringify(athlete.get("displayName"))
    row["athlete_position_id"] = _coerce_int(position.get("id"))
    row["athlete_position_name"] = _stringify(position.get("displayName") or position.get("name"))
    row["athlete_position_abbreviation"] = _stringify(position.get("abbreviation"))
    row["athlete_height"] = _stringify(athlete.get("displayHeight") or athlete.get("height"))
    row["athlete_weight"] = _coerce_float(athlete.get("weight"))
    row["athlete_age"] = _coerce_int(athlete.get("age"))

    birth = athlete.get("birthPlace")
    if not isinstance(birth, dict):
        birth = {}
    row["athlete_birth_city"] = _stringify(birth.get("city"))
    row["athlete_birth_state"] = _stringify(birth.get("state"))

    row["headshot_href"] = _stringify(headshot.get("href"))

    row["school_id"] = _coerce_int(school.get("id"))
    row["school_name"] = _stringify(school.get("displayName") or school.get("location") or school.get("name"))
    row["school_abbreviation"] = _stringify(school.get("abbreviation"))

    row["link_web"] = _stringify(athlete.get("link") or athlete.get("proLink"))

    return row


def _by_id(items: Any) -> dict[str, dict[str, Any]]:
    """Key a payload table (``teams[]`` / ``positions[]``) by its id as text."""
    if not isinstance(items, list):
        return {}
    return {str(it["id"]): it for it in items if isinstance(it, dict) and it.get("id") is not None}


def _with_lookup(inline: dict[str, Any], table: dict[str, dict[str, Any]], key: Any) -> dict[str, Any]:
    """``inline`` with the fields it lacks filled from ``table[key]``."""
    found = table.get(str(key)) if key is not None else None
    if not found:
        return inline
    return {**found, **{k: v for k, v in inline.items() if v is not None}}


def _coerce_int(v: Any) -> int | None:
    if v is None:
        return None
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    if isinstance(v, str):
        s = v.strip()
        if not s:
            return None
        try:
            return int(s)
        except ValueError:
            try:
                return int(float(s))
            except ValueError:
                return None
    return None


def _coerce_float(v: Any) -> float | None:
    if v is None:
        return None
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.strip()
        if not s:
            return None
        try:
            return float(s)
        except ValueError:
            return None
    return None


def _stringify(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, str):
        return v
    return str(v)


# --- wehoop-wnba-data release producer --------------------------------------
# Port of the script-local ``parse_one_pick`` in
# ``wehoop-wnba-data/R/espn_wnba_08_draft_creation.R``. Distinct lineage from
# the live ``espn_wnba_draft`` wrapper above: this consumes the stored
# ``wnba/draft/json/{year}.json`` payload and matches the released
# ``espn_wnba_draft`` parquet (the parity oracle).

_DRAFT_INT32_COLS: tuple[str, ...] = (
    "season",
    "round",
    "pick",
    "overall_pick",
    "athlete_id",
    "college_id",
    "team_id",
)

# parse_one_pick's tibble column order (35 columns).
_DRAFT_COLUMNS: tuple[str, ...] = (
    "season",
    "round",
    "round_display_name",
    "pick",
    "overall_pick",
    "pick_traded",
    "pick_notes",
    "athlete_id",
    "athlete_uid",
    "athlete_guid",
    "athlete_first_name",
    "athlete_last_name",
    "athlete_full_name",
    "athlete_display_name",
    "athlete_short_name",
    "athlete_height",
    "athlete_weight",
    "athlete_position_abbreviation",
    "athlete_position_name",
    "athlete_headshot_href",
    "college_id",
    "college_name",
    "college_short_name",
    "college_abbreviation",
    "team_id",
    "team_uid",
    "team_slug",
    "team_location",
    "team_name",
    "team_abbreviation",
    "team_display_name",
    "team_short_display_name",
    "team_color",
    "team_alternate_color",
    "team_logo",
)


def _safe_chr(x: Any) -> str | None:
    """R ``safe_chr``: NULL/empty -> NA; else as.character of the first element.

    Delegates to the one shared emulation (``_rel_chr``) rather than keeping a
    second copy: the two had drifted apart, each missing the other's fix (this
    one mishandled non-integer floats, that one mishandled bools).
    """
    from sportsdataverse.wbb.wbb_game_rosters import _rel_chr

    return _rel_chr(x)


def _first_non_blank(*vals: str | None) -> str | None:
    """R ``%|%`` chain: skip NULL/NA/empty-string values, else NA."""
    for v in vals:
        if v is not None and v != "":
            return v
    return None


def _safe_int(s: str | None) -> int | None:
    """R ``suppressWarnings(as.integer(<chr>))``: truncating parse, NA on failure."""
    if s is None:
        return None
    try:
        return int(s)
    except ValueError:
        try:
            return int(float(s))
        except ValueError:
            return None


def _college_of(athlete: dict[str, Any], pk: dict[str, Any]) -> dict[str, Any]:
    """The drafted player's college: the inline block, or its ``$ref`` id with ``athlete.team``'s names.

    The core API's prospect records name a college only by reference (``.../colleges/150?lang=en``).
    """
    college: dict[str, Any] = athlete.get("college") or pk.get("college") or {}
    ref_id = re.search(r"/colleges/(\d+)", college.get("$ref") or "")
    if ref_id:
        college = {"id": ref_id.group(1), **college}
    if _first_non_blank(_safe_chr(college.get("name")), _safe_chr(college.get("displayName"))) is None:
        college = {**college, **_college_from_team(athlete)}
    return college


def _college_from_team(athlete: dict[str, Any]) -> dict[str, Any]:
    """The drafted player's college, read from ``athlete.team``.

    ``leagueAffiliation`` marks a player who came from somewhere else (a country, a club, a high
    school); ESPN repeats that value in ``athlete.team``, so it is not a college.
    """
    prior = athlete.get("team")
    if not isinstance(prior, dict) or athlete.get("leagueAffiliation"):
        return {}
    return {
        "name": prior.get("location"),
        "shortName": prior.get("shortDisplayName"),
        "abbreviation": prior.get("abbreviation"),
    }


def _parse_one_pick(
    season: int,
    round_meta: dict[str, str | None],
    pk: dict[str, Any],
    teams: dict[str, dict[str, Any]],
    positions: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """One pick's 35-column row in the R ``parse_one_pick`` order.

    ``teams`` / ``positions`` are the payload's own tables, keyed by id. A value on the pick wins.
    """
    athlete: dict[str, Any] = pk.get("athlete") or {}
    team: dict[str, Any] = pk.get("team") or {}
    team = _with_lookup(team, teams, team.get("id") or pk.get("teamId"))
    college = _college_of(athlete, pk)
    position: dict[str, Any] = athlete.get("position") or {}
    position = _with_lookup(position, positions, position.get("id"))
    logos = team.get("logos") or []
    # R: team[["logo"]] %||% purrr::pluck(team, "logos", 1, "href") -- NULL-coalesce.
    logo = team.get("logo")
    if logo is None and logos:
        logo = (logos[0] or {}).get("href")
    return {
        "season": season,
        "round": _safe_int(_first_non_blank(_safe_chr(pk.get("round")), round_meta["round_number"])),
        "round_display_name": round_meta["round_display_name"],
        "pick": _safe_int(_safe_chr(pk.get("pick"))),
        "overall_pick": _safe_int(_first_non_blank(_safe_chr(pk.get("overall")), _safe_chr(pk.get("overallPick")))),
        "pick_traded": _safe_chr(pk.get("traded")),
        "pick_notes": _first_non_blank(
            _safe_chr(pk.get("notes")), _safe_chr(pk.get("note")), _safe_chr(pk.get("tradeNote"))
        ),
        "athlete_id": _safe_int(_safe_chr(athlete.get("id"))),
        "athlete_uid": _safe_chr(athlete.get("uid")),
        "athlete_guid": _safe_chr(athlete.get("guid")),
        "athlete_first_name": _safe_chr(athlete.get("firstName")),
        "athlete_last_name": _safe_chr(athlete.get("lastName")),
        "athlete_full_name": _first_non_blank(
            _safe_chr(athlete.get("fullName")), _safe_chr(athlete.get("displayName"))
        ),
        "athlete_display_name": _safe_chr(athlete.get("displayName")),
        "athlete_short_name": _safe_chr(athlete.get("shortName")),
        "athlete_height": _first_non_blank(_safe_chr(athlete.get("displayHeight")), _safe_chr(athlete.get("height"))),
        "athlete_weight": _first_non_blank(_safe_chr(athlete.get("displayWeight")), _safe_chr(athlete.get("weight"))),
        "athlete_position_abbreviation": _safe_chr(position.get("abbreviation")),
        "athlete_position_name": _safe_chr(position.get("displayName")),
        "athlete_headshot_href": _safe_chr((athlete.get("headshot") or {}).get("href")),
        "college_id": _safe_int(_safe_chr(college.get("id"))),
        "college_name": _first_non_blank(_safe_chr(college.get("name")), _safe_chr(college.get("displayName"))),
        "college_short_name": _safe_chr(college.get("shortName")),
        "college_abbreviation": _safe_chr(college.get("abbreviation")),
        "team_id": _safe_int(_first_non_blank(_safe_chr(team.get("id")), _safe_chr(pk.get("teamId")))),
        "team_uid": _safe_chr(team.get("uid")),
        "team_slug": _safe_chr(team.get("slug")),
        "team_location": _safe_chr(team.get("location")),
        "team_name": _safe_chr(team.get("name")),
        "team_abbreviation": _safe_chr(team.get("abbreviation")),
        "team_display_name": _safe_chr(team.get("displayName")),
        "team_short_display_name": _safe_chr(team.get("shortDisplayName")),
        "team_color": _safe_chr(team.get("color")),
        "team_alternate_color": _safe_chr(team.get("alternateColor")),
        "team_logo": _safe_chr(logo),
    }


def helper_wnba_draft(payload: dict, *, season: int) -> pl.DataFrame:
    """Parse one season's stored draft JSON into the released draft frame.

    Faithful polars port of the script-local ``parse_one_pick`` /
    ``build_season_draft`` parsers in
    ``wehoop-wnba-data/R/espn_wnba_08_draft_creation.R``. Handles both payload
    shapes: ``rounds[]`` of round objects each carrying ``picks[]``, and the
    modern flat top-level ``picks[]`` (where ``rounds`` is an integer count --
    the R ``is.list()`` guard skips it and ``round`` comes from each pick).
    Column set, order, and dtypes match the R-released ``espn_wnba_draft``
    parquet: Int32 ids/ordinals, String everything else, ``pick_traded`` as
    ``"TRUE"``/``"FALSE"`` (R ``as.character`` on a logical).

    ESPN puts only ids on a modern pick. The team and position names come from
    the payload's own ``teams[]`` and ``positions[]``, ``pick_notes`` from
    ``tradeNote``, and the college from ``athlete.team``. College columns are
    null for a player drafted from outside US college basketball. Columns ESPN
    does not ship (team slug and colors, and on a payload without the core API's
    prospect records ``college_id``, first and last name) stay null.

    Args:
        payload: The season's ``wnba/draft/json/{year}.json`` as a dict.
        season: Draft year the payload belongs to.

    Returns:
        pl.DataFrame: One row per pick, deduped and sorted by
        ``overall_pick``, ``round``, ``pick``. Empty (zero-column) frame when
        no picks parse -- season builders skip empty frames.

    Raises:
        ValueError: Two records for the same overall pick disagree on the
            team or athlete, or the payload names another draft year. ESPN
            answers the current draft when it doesn't recognize the season
            parameter, and every pick would then carry the wrong team.

    Example:
        Quick start::

            import json
            from sportsdataverse.wnba import helper_wnba_draft
            payload = json.load(open("2026.json", encoding="utf-8"))
            df = helper_wnba_draft(payload, season=2026)
            print(df.shape)

        Pipeline next step (one line)::

            df.select("overall_pick", "athlete_display_name", "team_id").head()

    See Also:
        * `wehoop`_ -- the R producer this ports; retained as the parity oracle.

    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    payload_year = _safe_int(_safe_chr(payload.get("year")))
    if payload_year is not None and payload_year != season:
        raise ValueError(f"draft payload is for {payload_year}, not {season}")
    teams = _by_id(payload.get("teams"))
    positions = _by_id(payload.get("positions"))
    pieces: list[dict[str, Any]] = []
    for rd, pick in _selections(payload):
        rmeta = {
            "round_number": _first_non_blank(_safe_chr(rd.get("number")), _safe_chr(rd.get("round"))),
            "round_display_name": _first_non_blank(_safe_chr(rd.get("displayName")), _safe_chr(rd.get("name"))),
        }
        pieces.append(_parse_one_pick(season, rmeta, pick, teams, positions))
    if not pieces:
        return pl.DataFrame()
    df = pl.DataFrame(
        {c: [row[c] for row in pieces] for c in _DRAFT_COLUMNS},
        schema={c: (pl.Int32 if c in _DRAFT_INT32_COLS else pl.Utf8) for c in _DRAFT_COLUMNS},
        strict=False,
    )
    # R: distinct() then arrange(across(any_of(c("overall_pick", "round", "pick")))).
    return df.unique(maintain_order=True, keep="first").sort(
        ["overall_pick", "round", "pick"], nulls_last=True, maintain_order=True
    )
