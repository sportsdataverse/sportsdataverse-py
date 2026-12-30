"""Conservative NCAA batter identity alignment for clipped scoreboard names."""

from __future__ import annotations

import polars as pl

from tools.validation.checks import boxscore_parity_sources as src

c = pl.col
_SIDE = ["game_id", "team_id"]
_KEY = [*_SIDE, "player_id"]
_PREFIX = [*_SIDE, "prefix"]
_WIDTH = 12


def _unambiguous(lines: pl.DataFrame) -> pl.DataFrame:
    """A 12-character token with one hyphen leaves 11 letters in the box key."""
    return lines.with_columns(prefix=c("player_id").str.slice(0, _WIDTH - 1)).filter(pl.len().over(_PREFIX) == 1)


def _roster(stats: pl.DataFrame, sides: pl.DataFrame) -> pl.DataFrame:
    """Check every raw batting line, even surnames removed from the official box."""
    batting = stats.select("contest_id", "category", "team_id", "name", "position", "number")
    batting = batting.filter(c("category") == "batting").rename({"contest_id": "game_id"})
    total = c("position").is_null() & c("number").is_null()
    schools = src._school_keys(batting.filter(total)).filter(c("team_id").cast(pl.String).str.strip_chars().ne(""))
    roster = (
        batting.filter(~total)
        .join(sides.select("game_id"), on="game_id", how="semi")
        .join(schools, on=_SIDE, how="left", validate="m:1")
        # A batter whose school is unknown could be a peer on either side.
        .filter(c("school").is_not_null().all().over("game_id"))
        .select("game_id", team_id="school", name="name")
        .join(sides, on=_SIDE, how="semi")
        .with_columns(name=src._fold(c("name")))
        .with_columns(player_id=src._surname(c("name")))
        .filter(c("player_id").is_not_null().all().over(_SIDE))
    )
    # Only a full given name and a longer, literally hyphenated family name
    # support the expansion. Other formats still count against uniqueness.
    return (
        _unambiguous(roster)
        .with_columns(family=c("name").str.extract(r"^[a-z]{2,} ([a-z]+-[a-z]+)$"))
        .filter(c("family").str.len_chars() > _WIDTH)
        .select(*_PREFIX, target="player_id", token=c("family").str.slice(0, _WIDTH))
    )


def _box_keys(frame: pl.DataFrame, sides: pl.DataFrame) -> pl.DataFrame:
    """A missing or noncanonical peer could hide a second occurrence of the prefix."""
    keys = frame.select(_KEY).join(sides, on=_SIDE, how="semi")
    return keys.filter(c("player_id").str.contains(r"^[a-z]+$").fill_null(False).all().over(_SIDE))


def _observed(tokens: pl.DataFrame, sides: pl.DataFrame) -> pl.DataFrame:
    """A clipped peer on an unassigned play could belong to either school in this contest."""
    plays = tokens.select("batter", "scoring_runners", game_id="contest_id", team_id="batting").join(
        sides.select("game_id"), on="game_id", how="semi"
    )
    assigned = c("team_id").str.strip_chars().ne("").fill_null(False)
    runners = c("scoring_runners")
    complete = runners.is_not_null() & ~runners.list.eval(src._surname(pl.element()).is_null()).list.any()
    # Check completeness on known sides, but keep every readable clue on unassigned plays.
    plays = plays.filter(~assigned | complete.all().over(_SIDE))
    names = pl.concat(
        [
            plays.select(*_SIDE, raw="batter"),
            plays.select(*_SIDE, raw="scoring_runners").explode("raw", empty_as_null=False),
        ]
    ).drop_nulls("raw")
    seen = names.select(*_SIDE, player_id=src._surname(c("raw")), token=c("raw").str.to_lowercase()).unique()
    loose = seen.filter(~assigned).select("game_id", prefix=c("player_id").str.slice(0, _WIDTH - 1))
    identified = seen.join(sides, on=_SIDE, how="semi")
    return _unambiguous(identified).join(loose, on=["game_id", "prefix"], how="anti")


def align(tokens: pl.DataFrame, stats: pl.DataFrame, rebuilt: pl.DataFrame, official: pl.DataFrame) -> pl.DataFrame:
    """Rename an isolated 12-character batter token without reading any official counts.

    The caller has already aligned school aliases and suffixes. Require the same
    spelling in scoring runners because those runs share the batter aggregate.
    """
    game_type = tokens.schema.get("contest_id")
    school_type = stats.schema.get("team_id")
    if (
        game_type is None
        or not (game_type == pl.String or game_type.is_integer())
        or school_type is None
        or not (school_type == pl.String or school_type.is_integer())
        or tokens.schema.get("batting") != pl.String
        or stats.schema.get("category") != pl.String
        or tokens.schema.get("batter") != pl.String
        or tokens.schema.get("scoring_runners") != pl.List(pl.String)
        or not {"contest_id", "team_id", "name", "category", "position", "number"}.issubset(stats.columns)
        or stats.schema["name"] != pl.String
        or stats.schema["contest_id"] != tokens.schema["contest_id"]
        or any(
            frame.is_empty()
            or frame.schema.get("game_id") != game_type
            or frame.schema.get("team_id") != pl.String
            or frame.schema.get("player_id") != pl.String
            for frame in (rebuilt, official)
        )
    ):
        return rebuilt
    candidates = (
        tokens.filter(
            (c("batter").str.len_chars() == _WIDTH) & c("batter").str.contains(r"^[A-Za-z]{2,}-[A-Za-z]{2,}$")
        )
        .select(game_id="contest_id", team_id="batting", token=c("batter").str.to_lowercase())
        .drop_nulls()
        .filter(c("game_id").cast(pl.String).str.strip_chars().ne("") & c("team_id").str.strip_chars().ne(""))
        .unique()
    )
    if candidates.is_empty():
        return rebuilt

    sides = candidates.select(_SIDE).unique()
    ours = _box_keys(rebuilt, sides)
    theirs = _box_keys(official, sides)
    mapping = (
        _observed(tokens, sides)
        .join(candidates, on=[*_SIDE, "token"], how="semi")
        .join(_roster(stats, sides), on=[*_PREFIX, "token"])
        .join(_unambiguous(ours), on=[*_PREFIX, "player_id"], how="semi")
        .join(_unambiguous(theirs).rename({"player_id": "target"}), on=[*_PREFIX, "target"], how="semi")
        .select(*_KEY, "target")
    )
    if mapping.is_empty():
        return rebuilt
    # Join keys alone so an unrelated "target" or "target_right" column can never supply a player ID.
    aligned = rebuilt.select(_KEY).join(mapping, on=_KEY, how="left", validate="m:1", maintain_order="left")
    return rebuilt.with_columns(aligned.select(player_id=pl.coalesce("target", "player_id"))["player_id"])
