"""Roster talent composite for college football (T2.2 model ③, foundational).

Turns recruiting classes into a per-team-season talent composite + blue-chip ratio,
the 247Sports Team Talent Composite methodology (accumulate recent classes, weight by
recruit star rating) and Bud Elliott's blue-chip ratio (share of 4-5 star recruits).
Sourced from the 247 RDB recruit feed (``sports247_recruits``) — the ESPN Core-v2
recruits endpoint only returns ``$ref`` links, impractical to resolve per recruit.

``sports247_recruits`` is imported at module scope so tests can monkeypatch it.
"""

from __future__ import annotations

import os
import time
import warnings
from collections.abc import Callable

import pandas as pd
import polars as pl

from sportsdataverse.cfb.cfb_loaders import load_cfb_team_info
from sportsdataverse.cfb.cfb_projection_constants import get_constants
from sportsdataverse.cfb.cfb_schedule import most_recent_cfb_season
from sportsdataverse.cfb.sports247 import sports247_recruits

__all__ = ["blue_chip_ratio", "cfb_roster_talent", "load_recruit_classes"]

_RECRUIT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,  # ESPN team id -- the ecosystem's join key
    "team_id_247": pl.Utf8,  # 247's own team key; NOT interchangeable with the above
    "team": pl.Utf8,
    "recruit_id": pl.Utf8,
    "player_name": pl.Utf8,
    "stars": pl.Int64,
    "grade": pl.Float64,
    "position": pl.Utf8,
}

#: Recruits per class that count toward ``talent_composite``. The FBS limit on
#: initial counters is 25; 247 pages routinely list more (preferred walk-ons,
#: service-academy classes of 200), and counting them measures volume, not
#: talent. See the note in :func:`cfb_roster_talent`.
_MAX_CLASS_SIZE = 25

#: Diminishing-returns exponent on a recruit's rank within their class: the
#: i-th best signee contributes ``star_points * i**-_RANK_DECAY``.
#:
#: MEASURED, not chosen by taste. Swept 0.00-1.50 against Spearman(talent,
#: actual wins) on 2019/2021-2024 FBS, computed offline from the
#: cfbfastR-cfb-raw recruit store:
#:     decay  0.00   0.25   0.50   0.75   1.00   1.25   1.50
#:     rho   .2627  .2783  .2906  .2944  .2870  .2792  .2759
#: 0.75 is the peak. Over the same sweep Air Force -- 0.000 blue-chip ratio,
#: ~200 signees -- falls from 16th to 60th, so the curve fixes the volume
#: artifact and improves predictive validity at the same time.
_RANK_DECAY = 0.75

#: Recruits requested per RDB page. 500 EXCEEDS what 247 can serve inside the
#: client's 3s timeout, so every page raised curl(28) and the loop returned an
#: empty frame -- `cfb_roster_talent` had been yielding (0, 7) for every season.
#: Measured against the live feed:
#:     50 -> 50 rows   100 -> 100 rows   250 -> 250 rows   500 -> TIMEOUT
#: 250 is the largest measured-good size; it halves the request count versus
#: 100 while staying well inside the budget.
_PAGE_SIZE = 250


def _int_id(col: str) -> pl.Expr:
    """Integer-origin id -> Utf8 (never float->str, so a Float64 247 key becomes "71" not "71.0")."""
    return pl.col(col).cast(pl.Int64).cast(pl.Utf8)


def _env_num(name: str, default: float, cast: Callable[[str], float]) -> float:
    """Read a numeric override from the environment, ignoring unusable values."""
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        val = cast(raw)
    except (TypeError, ValueError):
        warnings.warn(f"{name}={raw!r} is not numeric; using {default}.", UserWarning, stacklevel=2)
        return default
    return val if val >= 0 else default


def _recruit_attempt(season: int, page: int) -> tuple[pl.DataFrame | None, Exception | None]:
    """Keep transport retries separate from normalization and schema checks."""
    try:
        return sports247_recruits(sport_key=1, year=season, page_size=_PAGE_SIZE, page=page), None
    except Exception as exc:  # noqa: BLE001 - transport errors vary by backend
        return None, exc


def _fetch_recruit_page(*, season: int, page: int) -> pl.DataFrame | None:
    """Fetch one RDB page, retrying the transient network failures.

    247 resets connections under sustained paging -- a full four-season load is
    60+ requests, and one `curl (56) Recv failure` partway through aborted the
    entire multi-minute fetch with nothing to show. Retry is bounded and the
    pacing is env-tunable rather than hardcoded, so the next person to hit a
    stricter rate limit can re-tune without editing code or going through a
    release:

        SDV_PY_247_RETRIES  attempts per page (default 3)
        SDV_PY_247_DELAY    seconds between pages (default 0.5)
        SDV_PY_247_BACKOFF  seconds added per failed attempt (default 2.0)

    Only the FETCH is retried. Normalization raises on genuine schema drift and
    must not be swallowed by a retry loop.
    """
    attempts = max(1, int(_env_num("SDV_PY_247_RETRIES", 3, int)))
    backoff = _env_num("SDV_PY_247_BACKOFF", 2.0, float)
    last: Exception | None = None
    for attempt in range(1, attempts + 1):
        result, last = _recruit_attempt(season, page)
        if last is None:
            return result
        if attempt < attempts:
            time.sleep(backoff * attempt)
    warnings.warn(
        f"247 recruit page {page} for {season} failed after {attempts} attempts "
        f"({type(last).__name__}). That season's class is incomplete.",
        UserWarning,
        stacklevel=2,
    )
    return None


def _normalize_recruit_page(raw: pl.DataFrame, season: int) -> pl.DataFrame:
    """Map one 247-RDB recruit page to the per-recruit contract.

    Uses the SIGNED institution (signing-day truth — what recruiting-class metrics
    like the blue-chip ratio count) with the committed institution as fallback;
    the RDB's ``committed_institution`` / ``current_institution`` drift with
    decommits and later transfers and systematically undercount signing classes.
    Recruits with neither (never signed/committed) are dropped.
    """
    if raw.height == 0:
        return pl.DataFrame(schema=_RECRUIT_SCHEMA)

    cols = set(raw.columns)
    # Per-recruit fields the feed always ships. Their absence IS schema drift.
    missing = {"key", "composite_star_rating", "composite_rating", "primary_position"} - cols
    if missing:
        # RAISE, do not return empty. This previously returned a well-formed
        # zero-row frame on any schema drift, so one renamed 247 column would
        # have produced an empty talent table forever -- no error, no warning,
        # and every downstream consumer silently getting nothing.
        raise ValueError(
            f"247 recruit page is missing required columns {sorted(missing)}; "
            f"got {sorted(raw.columns)[:12]}... The RDB schema has drifted -- "
            "update _normalize_recruit_page rather than letting talent silently "
            "return zero rows."
        )

    # The institution fields are NESTED objects, flattened by json_normalize into
    # `<prefix>_team_key` / `<prefix>_full_name`. An object that is null for
    # EVERY row on a page has nothing to expand, so the flattened columns are
    # absent and only a bare all-null `<prefix>` column survives. That is what a
    # page of entirely uncommitted recruits looks like -- ordinary data, not
    # drift. Requiring the flattened names unconditionally turned such a page
    # into a hard failure and took the whole loader down with it.
    key_cols = [f"{p}_institution_team_key" for p in ("signed", "committed") if f"{p}_institution_team_key" in cols]
    name_cols = [f"{p}_institution_full_name" for p in ("signed", "committed") if f"{p}_institution_full_name" in cols]
    if not key_cols or not name_cols:
        if cols & {"committed_institution", "signed_institution"}:
            # Present but unexpanded => no recruit on this page has a school.
            # Every row would be dropped below anyway; skip the page quietly.
            return pl.DataFrame(schema=_RECRUIT_SCHEMA)
        raise ValueError(
            "247 recruit page has no recognisable institution columns (neither "
            "flattened '<signed|committed>_institution_team_key'/'_full_name' nor "
            f"a nested 'committed_institution'); got {sorted(raw.columns)[:12]}... "
            "The RDB schema has drifted -- update _normalize_recruit_page rather "
            "than letting talent silently return zero rows."
        )
    # Signed beats committed: committed_* trails decommits and later transfers
    # and systematically undercounts signing classes.
    team_key = pl.coalesce(*(pl.col(c) for c in key_cols))
    team_name = pl.coalesce(*(pl.col(c) for c in name_cols))
    return (
        raw.select(
            pl.lit(season, dtype=pl.Int64).alias("season"),
            # Placeholder so a page frame is the SAME WIDTH as the empty-page
            # frame; `_add_espn_team_id` fills it once, in the loader. Without
            # this, concatenating an all-uncommitted page (which returns the
            # full schema) with a normal one raises ShapeError -- caught by the
            # cfbfastR-cfb-data producer, which normalizes page by page.
            pl.lit(None, dtype=pl.Utf8).alias("team_id"),
            team_key.cast(pl.Int64).cast(pl.Utf8).alias("team_id_247"),
            team_name.cast(pl.Utf8).alias("team"),
            _int_id("key").alias("recruit_id"),
            (
                pl.col("first_name").cast(pl.Utf8).fill_null("")
                + pl.lit(" ")
                + pl.col("last_name").cast(pl.Utf8).fill_null("")
            )
            .str.strip_chars()
            .alias("player_name")
            if {"first_name", "last_name"} <= set(raw.columns)
            else pl.lit(None, dtype=pl.Utf8).alias("player_name"),
            pl.col("composite_star_rating").cast(pl.Int64).alias("stars"),
            pl.col("composite_rating").cast(pl.Float64).alias("grade"),
            pl.col("primary_position").cast(pl.Utf8).alias("position"),
        ).drop_nulls(["team_id_247"])  # recruits without a signed/committed team don't count toward roster talent
    )


def _class_members(recruits: pl.DataFrame) -> pl.DataFrame:
    """Count an identified recruit once per school and class, retaining all anonymous rows."""
    if "recruit_id" not in recruits.columns:
        return recruits
    key = pl.struct("season", "team_id", "recruit_id")
    return recruits.filter(pl.col("recruit_id").is_null() | key.is_first_distinct())


def blue_chip_ratio(recruits: pl.DataFrame, *, window: int = 4, division: str = "fbs") -> pl.DataFrame:
    """Blue-chip ratio per team-season over a trailing window of recruiting classes.

    Bud Elliott's blue-chip ratio: the share of a roster's recruits rated at or above
    the division's blue-chip star floor (4+ stars for FBS). Each recruiting class
    contributes to the ``window`` seasons it is roster-eligible for, so the season-S
    ratio aggregates classes S-window+1 .. S.

    Args:
        recruits: Per-recruit frame from :func:`load_recruit_classes`
            (``season``, ``team_id``, ``recruit_id``, ``stars``, ...).
        window: Number of trailing recruiting classes eligible per season.
        division: Division slug for :func:`get_constants` (blue-chip star floor).

    Returns:
        Per ``(season, team_id)``: ``blue_chip_ratio`` (Float64), ``n_recruits``
        (Int64), ``n_blue_chip`` (Int64). Zero-row (typed) for empty input.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_roster_talent import blue_chip_ratio, load_recruit_classes
            bcr = blue_chip_ratio(load_recruit_classes([2020, 2021, 2022, 2023]))
            bcr.filter(pl.col("season") == 2023).sort("blue_chip_ratio", descending=True).head()

    See Also:
        * `recruitR`_ -- the R companion for CFB recruiting data.

    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """
    if recruits.height == 0:
        return pl.DataFrame(
            schema={
                "season": pl.Int64,
                "team_id": pl.Utf8,
                "blue_chip_ratio": pl.Float64,
                "n_recruits": pl.Int64,
                "n_blue_chip": pl.Int64,
            }
        )
    star_min = get_constants(division).blue_chip_star_min
    per_class = (
        _class_members(recruits)
        .group_by(["season", "team_id"])
        .agg(
            pl.len().cast(pl.Int64).alias("n_recruits"),
            (pl.col("stars") >= star_min).sum().cast(pl.Int64).alias("n_blue_chip"),
        )
    )
    # replicate each class row to the `window` seasons it is eligible for, then
    # re-aggregate per target season (no polars rolling over Int seasons)
    frames = [per_class.with_columns((pl.col("season") + off).alias("target_season")) for off in range(window)]
    return (
        pl.concat(frames)
        .group_by(["team_id", "target_season"])
        .agg(pl.col("n_recruits").sum(), pl.col("n_blue_chip").sum())
        .rename({"target_season": "season"})
        .with_columns((pl.col("n_blue_chip") / pl.col("n_recruits")).alias("blue_chip_ratio"))
        .select("season", "team_id", "blue_chip_ratio", "n_recruits", "n_blue_chip")
    )


_TALENT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "team": pl.Utf8,
    "talent_composite": pl.Float64,
    "talent_rank": pl.Int64,
    "blue_chip_ratio": pl.Float64,
    "n_recruits": pl.Int64,
}


def _class_points(
    recruits: pl.DataFrame, star_points: dict[int, float], max_class_size: int, rank_decay: float
) -> pl.DataFrame:
    pointed = _class_members(recruits).with_columns(
        pl.col("stars").replace_strict(star_points, default=0.0, return_dtype=pl.Float64).alias("star_points")
    )
    # DIMINISHING RETURNS BY RANK WITHIN THE CLASS.
    #
    # The i-th best signee contributes `star_points * i**-rank_decay`, so a
    # class's 30th man is worth a fraction of its 1st. A flat sum measured
    # class VOLUME instead of talent: on the live feed it ranked Air Force 7th
    # nationally off 200 signees at a 0.000 blue-chip ratio, and Washington
    # State 6th off 142 at 0.035 -- service academies and teams whose 247 pages
    # include preferred walk-ons out-accumulate a 20-man class of blue chips.
    #
    # `rank_decay` was CHOSEN BY MEASUREMENT, not taste: swept 0.00-1.50 against
    # Spearman(talent, actual wins) over 2019/2021-2024 FBS, which peaks at 0.75
    # (rho 0.2627 at decay 0, 0.2944 at 0.75, falling to 0.2759 by 1.50). Air
    # Force moves 16th -> 60th across that same sweep. See
    # dev/ notes; the sweep runs offline from the cfbfastR-cfb-raw recruit store.
    #
    # `max_class_size` is retained as a hard floor on top of the decay, but it
    # is now nearly redundant -- capped vs uncapped differed by 0.005 Spearman,
    # inside noise, because the decay already crushes the tail.
    ranked = pointed.with_columns(
        pl.col("star_points").rank("ordinal", descending=True).over(["season", "team_id"]).alias("class_rank")
    ).filter(pl.col("class_rank") <= max_class_size)
    return (
        ranked.with_columns(
            (pl.col("star_points") * pl.col("class_rank").cast(pl.Float64) ** (-rank_decay)).alias("_w")
        )
        .group_by(["season", "team_id"])
        .agg(
            pl.col("_w").sum().alias("class_points"),
            pl.col("team").drop_nulls().first().alias("team"),
        )
    )


def _season_talent(per_class: pl.DataFrame, weights: tuple[float, ...], season_list: list[int]) -> pl.DataFrame:
    weighted = pl.concat(
        [
            per_class.with_columns(
                (pl.col("season") + age).alias("target_season"),
                (pl.col("class_points") * weights[age]).alias("weighted_points"),
            )
            for age in range(len(weights))
        ]
    )
    return (
        weighted.filter(pl.col("target_season").is_in(season_list))
        .group_by(["target_season", "team_id"])
        .agg(
            pl.col("weighted_points").sum().alias("talent_composite"),
            pl.col("team").drop_nulls().first().alias("team"),
        )
        .rename({"target_season": "season"})
    )


def _with_247_composite(talent: pl.DataFrame, composite_247: pl.DataFrame) -> pl.DataFrame:
    required = {"season", "team_id", "talent_247"}
    if not required <= set(composite_247.columns):
        raise ValueError(f"composite_247 must carry columns {sorted(required)}")
    assert talent.schema["team_id"] == composite_247.schema["team_id"]
    assert talent.schema["season"] == composite_247.schema["season"]
    return (
        talent.join(
            composite_247.select("season", "team_id", "talent_247"),
            on=["season", "team_id"],
            how="left",
        )
        .with_columns(pl.coalesce(pl.col("talent_247"), pl.col("talent_composite")).alias("talent_composite"))
        .drop("talent_247")
    )


def cfb_roster_talent(
    seasons: int | list[int],
    *,
    division: str = "fbs",
    composite_247: pl.DataFrame | None = None,
    max_class_size: int = _MAX_CLASS_SIZE,
    rank_decay: float = _RANK_DECAY,
    recruits: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Team-talent composite per team-season (247 Team Talent Composite style).

    Talent is the class-recency-weighted sum of per-recruit star points over the
    trailing eligible recruiting classes (window = the length of the division's
    ``class_recency_weights``). When a 247 team-talent snapshot is supplied via
    ``composite_247``, its value overrides the derived composite for matched
    team-seasons (the derived value remains the fallback).

    Args:
        seasons: Target season or list of seasons to rate.
        division: Division slug for :func:`get_constants` (star points, weights).
        composite_247: Optional frame with ``season`` (Int64), ``team_id`` (Utf8),
            ``talent_247`` (Float64). Join-key dtypes are asserted.
        max_class_size: Top-N recruits per class that count toward
            ``talent_composite``, ranked by star points. Defaults to the FBS
            limit of 25 initial counters. Raise it only deliberately: an
            uncapped sum measures class VOLUME, which put Air Force 7th
            nationally on 200 signees at a 0.000 blue-chip ratio. Largely
            superseded by ``rank_decay``; retained as a hard floor.
        rank_decay: Diminishing-returns exponent on a recruit's rank within
            their class (see :data:`_RANK_DECAY`). 0.0 restores the flat sum.
            The default 0.75 was selected by sweeping against Spearman with
            actual wins, not chosen by taste.
        recruits: Pre-loaded per-recruit frame (the ``load_recruit_classes``
            contract). Supplying it SKIPS the 247 fetch entirely, which is what
            the cfbfastR-cfb-data producer does when compiling from the raw
            store: a class is immutable once signed, but the composite spans a
            4-season window, so fetching live re-pulled the same frozen classes
            once per target season (~20 min per call). Callers passing this own
            the frame's completeness.
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        Per ``(season, team_id)``: ``team`` (Utf8), ``talent_composite`` (Float64),
        ``talent_rank`` (Int64 dense rank desc within season), ``blue_chip_ratio``
        (Float64), ``n_recruits`` (Int64). Zero-row (typed) when no recruits load.

    Raises:
        ValueError: If ``composite_247`` is supplied without the documented schema.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_roster_talent import cfb_roster_talent
            tal = cfb_roster_talent(2023)
            tal.sort("talent_rank").head(10)

    See Also:
        * `247Sports Team Talent Composite`_ -- methodology reference.
        * `recruitR`_ -- the R companion for CFB recruiting data.

    .. _247Sports Team Talent Composite: https://247sports.com/season/2023-football/collegeteamtalentcomposite/
    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """
    consts = get_constants(division)
    weights = consts.class_recency_weights
    window = len(weights)
    season_list = [seasons] if isinstance(seasons, int) else list(seasons)
    class_years = list(range(min(season_list) - window + 1, max(season_list) + 1))
    if recruits is None:
        recruits = load_recruit_classes(class_years, division=division)
    if isinstance(recruits, pd.DataFrame):  # defensive; loader defaults to polars
        recruits = pl.from_pandas(recruits)
    if recruits.height == 0:
        empty = pl.DataFrame(schema=_TALENT_SCHEMA)
        return empty.to_pandas() if return_as_pandas else empty
    # Drop rows with no ESPN id: 247 covers far more schools than the FBS
    # crosswalk, and grouping them would mint a single bogus "team" holding
    # every unmapped school's recruits.
    recruits = recruits.filter(pl.col("team_id").is_not_null())
    per_class = _class_points(recruits, consts.star_points, max_class_size, rank_decay)
    talent = _season_talent(per_class, weights, season_list)
    bcr = blue_chip_ratio(recruits, window=window, division=division)
    assert talent.schema["team_id"] == bcr.schema["team_id"]
    talent = talent.join(
        bcr.select("season", "team_id", "blue_chip_ratio", "n_recruits"),
        on=["season", "team_id"],
        how="left",
    )
    if composite_247 is not None:
        talent = _with_247_composite(talent, composite_247)
    out = (
        talent.with_columns(
            pl.col("talent_composite").rank("dense", descending=True).over("season").cast(pl.Int64).alias("talent_rank")
        )
        .select(*_TALENT_SCHEMA)
        .sort("season", "talent_rank")
    )
    return out.to_pandas() if return_as_pandas else out


#: 247's name of a school -> the name ``load_cfb_team_info`` has, both normalized. Without these no class of
#: the school gets an id: Hawai'i was missing from every season of team talent.
_RECRUIT_TEAM_ALIASES = {
    "albany great danes": "ualbany great danes",
    "hawaii rainbow warriors": "hawai i rainbow warriors",
    "morgan state golden bears": "morgan state bears",
    "saint francis pa red flash": "saint francis red flash",
    "st thomas minnesota tommies": "st thomas mn tommies",
    "utrgv vaqueros": "ut rio grande valley vaqueros",
    "wayne state warriors": "wayne state mi warriors",
}


def _recruit_team_key(name: str | None) -> str:
    """Key of a 247 team name, as :func:`_espn_team_keys` has it."""
    from sportsdataverse.cfb.cfb_crosswalk import _norm_team

    key: str = _norm_team(name)
    return _RECRUIT_TEAM_ALIASES.get(key, key)


def _espn_team_keys(info: pl.DataFrame) -> pl.DataFrame:
    """``norm_key`` and ``_espn`` (the team id as text) of a season's ``load_cfb_team_info``."""
    from sportsdataverse.cfb.cfb_crosswalk import _norm_team

    espn = pl.col("team_id").cast(pl.Int64).cast(pl.Utf8).alias("_espn")
    school = pl.col("school").cast(pl.Utf8)
    keys = [info.select(school.alias("_raw"), espn)]
    if "mascot" in info.columns:
        full = school + pl.lit(" ") + pl.col("mascot").cast(pl.Utf8).fill_null("")
        # full name first: 247 ships "Michigan Wolverines", and school alone
        # ("Michigan") is ambiguous across a few schools that share a name
        keys.insert(0, info.select(full.str.strip_chars().alias("_raw"), espn))
    return (
        pl.concat(keys)
        .drop_nulls()
        .with_columns(pl.col("_raw").map_elements(_norm_team, return_dtype=pl.Utf8).alias("norm_key"))
        .select("norm_key", "_espn")
        .unique(subset=["norm_key"], keep="first", maintain_order=True)
    )


#: ``load_cfb_team_info`` starts here; usable recruit classes start a year earlier.
_TEAM_INFO_FLOOR = 2003
#: How far to look for a school the season's own table does not have.
_TEAM_INFO_SPAN = 4


def _team_table(season: int) -> pl.DataFrame | None:
    """A season's ``load_cfb_team_info``, or None when it has no schools."""
    info = load_cfb_team_info(season)
    if isinstance(info, pd.DataFrame):
        info = pl.from_pandas(info)
    return info if info is not None and info.height and "school" in info.columns else None


def _with_near_seasons(lookup: pl.DataFrame, wanted: set[str], season: int, found: int) -> pl.DataFrame:
    """``lookup`` of the season ``found`` plus the schools of ``wanted`` only a season near ``season`` has.

    A school that sat the season out (23 of them in 2020, UAB in 2015 and 2016) or had not started to play
    is missing from that season's table, and its whole class lost its id. The nearest season wins.
    """
    near = range(
        max(season - _TEAM_INFO_SPAN, _TEAM_INFO_FLOOR), min(season + _TEAM_INFO_SPAN, most_recent_cfb_season()) + 1
    )
    for probe in sorted(set(near) - {found}, key=lambda s: (abs(s - season), s)):
        if wanted <= set(lookup["norm_key"]):
            break
        info = _team_table(probe)
        if info is not None:
            lookup = pl.concat([lookup, _espn_team_keys(info)]).unique("norm_key", keep="first", maintain_order=True)
    return lookup


def _add_espn_team_id(recruits: pl.DataFrame) -> pl.DataFrame:
    """Attach the ESPN ``team_id`` alongside 247's ``team_id_247``.

    WHY THIS EXISTS. 247's ``committed_institution_team_key`` is 247's OWN team
    key, not an ESPN id, and publishing it as ``team_id`` invites a silent
    wrong answer: an inner join against any ESPN-keyed table (schedule,
    ratings, results) matches almost nothing and just drops rows. That is not
    hypothetical -- a talent-vs-wins sweep returned NEGATIVE Spearman
    (-0.15 to -0.20) until the keys were reconciled, and Air Force resolved to
    nothing at all.

    The bridge is the team NAME: 247 ships the full name with mascot
    ("Michigan Wolverines"), which is exactly the crosswalk's ``norm_key``
    shape. Unmatched teams keep a null ``team_id`` rather than being dropped --
    247 covers far more schools than the FBS crosswalk, and silently discarding
    them would understate nothing but would hide how much is unmapped.
    """
    if recruits.height == 0:
        return recruits.select(
            [pl.col(c).cast(t) for c, t in _RECRUIT_SCHEMA.items() if c in recruits.columns]
            + [pl.lit(None, dtype=t).alias(c) for c, t in _RECRUIT_SCHEMA.items() if c not in recruits.columns]
        ).select(list(_RECRUIT_SCHEMA))
    # Resolve against team_info, NOT the teams crosswalk. The crosswalk floors
    # at 2014 while usable recruit classes start in 2002, so keying off it made
    # every class before 2014 fail outright (SeasonNotFoundError) -- caught
    # publishing, where 2002-2016 all refused to build. team_info floors at
    # 2003 and carries `school` + `mascot`, which rebuild the same
    # "school mascot" shape 247 ships as the full team name.
    #: A signing class exists a year or more before its team table does, so the
    #: CURRENT class -- the one people most want -- has no same-season
    #: team_info. Walk back to the newest available table rather than failing:
    #: team identity is stable year to year, and 2026 recruits are real data.
    #: (Left unhandled this raised ColumnNotFoundError on an empty frame and
    #: took the whole 2026 class down.)
    _TEAM_INFO_LOOKBACK = 3
    season = max(int(recruits["season"].max()), _TEAM_INFO_FLOOR)
    info = None
    for back in range(_TEAM_INFO_LOOKBACK + 1):
        probe = season - back
        if probe < _TEAM_INFO_FLOOR:
            break
        info = _team_table(probe)
        if info is not None:
            break
    if info is None:
        warnings.warn(
            f"no team_info available within {_TEAM_INFO_LOOKBACK} seasons of {season}; "
            "recruit team_id will be null and talent will drop every team.",
            UserWarning,
            stacklevel=2,
        )
        return recruits.select(list(_RECRUIT_SCHEMA))

    wanted = {_recruit_team_key(t) for t in recruits["team"].unique()} - {""}
    lookup = _with_near_seasons(_espn_team_keys(info), wanted, season, probe)
    out = (
        recruits.with_columns(pl.col("team").map_elements(_recruit_team_key, return_dtype=pl.Utf8).alias("_k"))
        .join(lookup, left_on="_k", right_on="norm_key", how="left")
        .with_columns(pl.col("_espn").alias("team_id"))
        .drop("_k", "_espn")
    )
    return out.select(list(_RECRUIT_SCHEMA))


def load_recruit_classes(
    seasons: int | list[int], *, division: str = "fbs", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load recruiting classes as per-recruit rows from the 247 RDB feed.

    A request that exhausts its retries warns and omits that season, including
    any already downloaded pages. An empty page after a full page ends the class.

    Args:
        seasons: A single recruiting-class year or a list of them.
        division: Division slug (reserved for constant lookups downstream; the feed
            itself is queried for all of college football).
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per committed recruit: ``season`` (Int64), ``team_id`` (Utf8 — the 247
        committed-team key), ``team`` (Utf8 full name — the downstream name-join key,
        since the 247 recruit-team key differs from the 247 talent-composite key),
        ``recruit_id`` (Utf8), ``stars`` (Int64), ``grade`` (Float64 247 composite
        rating), ``position`` (Utf8). Zero-row (typed) when no data is available.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_roster_talent import load_recruit_classes
            rec = load_recruit_classes([2022, 2023])
            rec.group_by("team").len().sort("len", descending=True).head()

    See Also:
        * `247Sports Team Talent Composite`_ -- the methodology this feeds.
        * `recruitR`_ -- the R companion for CFB recruiting.

    .. _247Sports Team Talent Composite: https://247sports.com/season/2023-football/collegeteamtalentcomposite/
    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """

    season_list = [seasons] if isinstance(seasons, int) else list(seasons)
    frames: list[pl.DataFrame] = []
    for season in season_list:
        page = 1
        season_frames: list[pl.DataFrame] = []
        got = 0
        usable = 0
        while True:
            raw = _fetch_recruit_page(season=season, page=page)
            if raw is None:
                if got:
                    warnings.warn(
                        f"247 recruit page {page} unavailable for {season}. Omitting {got} earlier rows "
                        "to avoid reporting a partial recruiting class.",
                        UserWarning,
                        stacklevel=2,
                    )
                season_frames.clear()
                break
            if raw.height == 0:
                break
            norm = _normalize_recruit_page(raw, season)
            season_frames.append(norm)
            got += raw.height
            usable += norm.height
            if raw.height < _PAGE_SIZE:
                break
            page += 1
            time.sleep(_env_num("SDV_PY_247_DELAY", 0.5, float))
        frames.extend(season_frames)
        # A season that yields nothing is a FAILURE, not an empty class. Every
        # request timing out (which is what _PAGE_SIZE=500 caused) looked
        # identical to "247 has no recruits for 2023" -- so the whole talent
        # surface returned zero rows for years without a single complaint.
        if got == 0:
            warnings.warn(
                f"247 recruit feed returned no rows for {season}. Recruiting "
                "classes are never empty, so this is a fetch or schema failure "
                "-- talent metrics downstream will be silently absent. Check "
                f"connectivity and _PAGE_SIZE (currently {_PAGE_SIZE}; 500 "
                "exceeded the client timeout).",
                UserWarning,
                stacklevel=2,
            )
        elif usable == 0:
            # The feed answered, but not one row resolved to a school. Distinct
            # from the case above -- connectivity is fine, so the cause is in
            # the payload (e.g. every page's institution object unexpanded).
            # Counting raw rows alone would call this a success and hand back
            # an empty frame, which is the failure mode this module exists to
            # stop doing.
            warnings.warn(
                f"247 recruit feed returned {got} rows for {season} but none "
                "resolved to a committed or signed school, so this season "
                "contributes nothing to talent. Check whether the institution "
                "fields arrived unexpanded.",
                UserWarning,
                stacklevel=2,
            )
    out = pl.concat(frames) if frames else pl.DataFrame(schema=_RECRUIT_SCHEMA)
    out = _add_espn_team_id(out)
    return out.to_pandas() if return_as_pandas else out
