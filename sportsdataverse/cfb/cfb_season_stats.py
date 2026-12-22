"""College football player and team stats added up from play-by-play.

:func:`calculate_cfb_player_stats` and :func:`calculate_cfb_team_stats` turn a frame of plays into passing,
rushing and receiving totals per season or per game, the college sibling of nflfastR's ``calculate_stats()``.
They take the plays rather than a list of seasons, so any subset you filter to (a month, third downs, the first
half) can be summed.

Both play-by-play releases work: :func:`~sportsdataverse.cfb.load_cfb_pbp` and
:func:`~sportsdataverse.cfb.load_cfb_pbp_r`. Pass the second through
:func:`~sportsdataverse.cfb.clean_cfb_pbp` first: its older files were built by earlier cfbfastR versions.

What counts:

* **A sack is not a carry.** College box scores count sacks as rushes, so an official rushing line is
  ``carries + sacks`` for ``rushing_yards + sack_yards``.
* **EPA** is summed over every play of its kind: ``passing_epa`` over attempts and sacks, ``rushing_epa`` over
  carries, ``receiving_epa`` over targets.
* **A first down** is a gain of the distance needed, or a touchdown; one given by a penalty is not counted.
* **A play ruled NO PLAY** is left out.

The totals are only as complete as the feed. Some games miss plays, and a play that names nobody counts for the team
but for no player. In 2023 the player lines add up to 98.6% of the completions, 99.3% of the passing touchdowns and
90% of the interceptions in ESPN's box scores: use those (:func:`~sportsdataverse.cfb.load_cfb_player_box`) for official
totals, and these for EPA and for any subset of plays.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, Union, overload

import polars as pl

if TYPE_CHECKING:  # pragma: no cover -- annotation-only import
    import pandas as pd

__all__ = ["calculate_cfb_player_stats", "calculate_cfb_team_stats"]

_FLAGS = ("rush", "pass", "completion", "pass_attempt", "target", "sack", "int", "pass_td", "rush_td")
_YARDS = ("yds_rushed", "yds_receiving", "yds_sacked")
REQUIRED_COLUMNS: tuple[str, ...] = ("season", "game_id", "week", "season_type", "pos_team", "def_pos_team", "EPA")

#: For each role: the name parsed from the text, then every (id, name) pair the frame may file the player under.
#: ESPN's release has one id per role; cfbfastR's files the passer under what became of the throw.
_ROLES: dict[str, tuple[str, tuple[tuple[str, str], ...]]] = {
    "passer": (
        "passer_player_name",
        (
            ("passer_player_id", "passer_player_name"),
            ("completion_player_id", "completion_player"),
            ("incompletion_player_id", "incompletion_player"),
            ("interception_thrown_player_id", "interception_thrown_player"),
            ("sack_taken_player_id", "sack_taken_player"),
        ),
    ),
    "rusher": (
        "rusher_player_name",
        (("rusher_player_id", "rusher_player_name"), ("rush_player_id", "rush_player")),
    ),
    "receiver": (
        "receiver_player_name",
        (
            ("receiver_player_id", "receiver_player_name"),
            ("reception_player_id", "reception_player"),
            ("target_player_id", "target_player"),
        ),
    ),
}
#: On "<receiver> 7 Yd pass from <passer>" cfbfastR's release has the two players the wrong way round, so each role
#: also looks at the other's pair.
_SWAPPED = {
    "passer": ("reception_player_id", "reception_player"),
    "receiver": ("completion_player_id", "completion_player"),
}
#: A parsed name that is a scrap of the sentence instead ("incomplete", ". Catch made by ...") is no name.
_NAME_RE = r"^\p{Lu}[^()]{0,39}$"
#: How the feed names a play it credits to no player: "TEAM", "Georgia TEAM".
_TEAM_RE = r"(?i)\bteam$"
#: One player's name in a sentence: "Drew Mestemaker", "D. Mestemaker", "M.Van Buren Jr.", "B.Epton, Jr.".
_NAMED = r"(\p{Lu}[\p{L}.'\x{2019}\-]*(?:,? \p{Lu}[\p{L}.'\x{2019}\-]*){0,3})"
#: Where each role is named, for the plays cfbfastR's parser misses: "Shotgun #17 D.Mestemaker pass complete deep right
#: to #4 C.Dorner caught at CLT00", and "D. Mestemaker pass to C. Dorner for 1 yd". Kneels are left alone: the box score
#: files those under the team.
_JERSEY = r"^(?:[^#]{0,30}#\d+ )?"
_TEXT_RE = {
    "passer": rf"{_JERSEY}{_NAMED} (?:pass |sacked )",
    "rusher": rf"{_JERSEY}{_NAMED} (?:rush|scramble|run for )",
    "receiver": rf"\bpass [a-z ]*\bto (?:#\d+ )?{_NAMED} (?:caught|thrown|for |broken)",
}
#: The share of a name's plays that must carry one id before its plays without an id are given it.
_ID_SHARE = 0.9
_SEASON_TYPES = ("regular", "postseason", "both")
_GAME_KEYS = ("game_id", "week", "season_type")


def _plays(pbp: pl.DataFrame, summary_level: str, season_type: str) -> pl.DataFrame:
    """The runs and dropbacks that stood, with 0/1 flags as booleans and yards and EPA as floats."""
    if summary_level not in ("season", "game"):
        raise ValueError(f"Invalid summary_level {summary_level!r}; expected 'season' or 'game'.")
    if season_type not in _SEASON_TYPES:
        raise ValueError(f"Invalid season_type {season_type!r}; expected 'regular', 'postseason' or 'both'.")
    distance = "start.distance" if "start.distance" in pbp.columns else "distance"
    missing = [c for c in (*REQUIRED_COLUMNS, *_FLAGS, *_YARDS, distance) if c not in pbp.columns]
    if missing:
        raise ValueError(f"College football play-by-play is missing: {', '.join(missing)}")
    # cfbfastR leaves a run or sack null when its text gives no yardage ("Kneel down by Lafayette")
    feed_gain = [pl.col(c).cast(pl.Float64) for c in ("yards_gained",) if c in pbp.columns]
    plays = pbp.with_columns(
        *[(pl.col(c).cast(pl.Float64) == 1).fill_null(False).alias(c) for c in _FLAGS],
        *[pl.coalesce(pl.col(c).cast(pl.Float64), *feed_gain).alias(c) for c in _YARDS],
        pl.col("EPA").cast(pl.Float64),
        pl.col("season", "week", "game_id").cast(pl.Int64),
        _distance=pl.col(distance).cast(pl.Float64),
        # cfbfastR's 2014-2022 files leave every bowl and playoff game blank, filed under week 1
        season_type=pl.when(pl.col("season_type").is_null() & (pl.col("week") == 1))
        .then(pl.lit("postseason"))
        .otherwise(pl.col("season_type").cast(pl.String)),
    ).filter(pl.col("rush") | pl.col("pass"))
    if season_type == "both":
        # the Senior Bowl and the like
        plays = plays.filter(pl.col("season_type").ne_missing("offseason"))
    else:
        plays = plays.filter(pl.col("season_type").is_in([season_type, f"spring_{season_type}"]))
    if "penalty_no_play" in plays.columns:
        plays = plays.filter(~pl.col("penalty_no_play").cast(pl.Boolean).fill_null(False))
    gain = pl.when(pl.col("rush")).then(pl.col("yds_rushed")).when(pl.col("completion")).then(pl.col("yds_receiving"))
    scored = pl.col("pass_td") | pl.col("rush_td")
    return plays.with_columns(_first_down=((gain >= pl.col("_distance")).fill_null(False) | scored))


def _side(plays: pl.DataFrame, side: str) -> tuple[pl.Expr, pl.Expr]:
    """The id (null where the frame has none) and the name of the team on one side of the ball."""
    team_id = pl.col(f"{side}_id") if f"{side}_id" in plays.columns else pl.lit(None)
    return team_id.cast(pl.Int64), pl.col(side).cast(pl.String)


def _count(flag: str) -> pl.Expr:
    return pl.col(flag).sum().cast(pl.Int64)


def _sum(value: str, flag: str) -> pl.Expr:
    return pl.col(value).filter(pl.col(flag)).sum()


#: The totals of each kind of play, over whichever rows are being added up.
_PASSING = {
    "completions": _count("completion"),
    "attempts": _count("pass_attempt"),
    "passing_yards": _sum("yds_receiving", "completion"),
    "passing_tds": _count("pass_td"),
    "interceptions": _count("int"),
    "sacks": _count("sack"),
    "sack_yards": _sum("yds_sacked", "sack"),
    "passing_first_downs": _sum("_first_down", "completion").cast(pl.Int64),
    "passing_epa": _sum("EPA", "pass"),
}
_RUSHING = {
    "carries": _count("rush"),
    "rushing_yards": _sum("yds_rushed", "rush"),
    "rushing_tds": _count("rush_td"),
    "rushing_first_downs": _sum("_first_down", "rush").cast(pl.Int64),
    "rushing_epa": _sum("EPA", "rush"),
}
_RECEIVING = {
    "receptions": _count("completion"),
    "targets": _count("target"),
    "receiving_yards": _sum("yds_receiving", "completion"),
    "receiving_tds": _count("pass_td"),
    "receiving_first_downs": _sum("_first_down", "completion").cast(pl.Int64),
    "receiving_epa": _sum("EPA", "target"),
}
#: Each player role: the plays it is credited on, and what is added up over them.
_ROLE_TOTALS = {"passer": ("pass", _PASSING), "rusher": ("rush", _RUSHING), "receiver": ("target", _RECEIVING)}


def _name_key(name: pl.Expr) -> pl.Expr:
    """A name as it is compared: ``"D.J. O'Neal Jr."`` and ``"DJ ONeal"`` are the same, and ``"J.Smith"`` is "j smith"."""
    return (
        name.str.to_lowercase()
        .str.replace(r"^([a-z])\.\s*([a-z'\-]{2,})", "${1} ${2}")
        .str.replace_all(r"[.,'\x{2019}\-]", "")
        .str.strip_chars()
        .str.replace(r"\s+(?:jr|sr|ii|iii|iv|v)$", "")
    )


def _credits(plays: pl.DataFrame, role: str) -> pl.DataFrame:
    """The plays a role is credited on, with the player's id and name where the frame has them."""
    parsed, pairs = _ROLES[role]
    known = [(i, n) for i, n in pairs if i in plays.columns and n in plays.columns]
    if parsed not in plays.columns and not known:
        raise ValueError(f"College football play-by-play is missing: {parsed}")
    text_name = pl.col(parsed).cast(pl.String) if parsed in plays.columns else pl.lit(None, pl.String)
    has_id = [(pl.col(i).cast(pl.Int64), pl.col(n).cast(pl.String)) for i, n in known]
    player_id = pl.coalesce([pl.lit(None, pl.Int64), *(i for i, _ in has_id)])
    feed_name = pl.coalesce([pl.lit(None, pl.String), *(pl.when(i.is_not_null()).then(n) for i, n in has_id)])
    swap = _SWAPPED.get(role)
    if swap and set(swap) <= set(plays.columns):
        other = pl.col(swap[1]).cast(pl.String)
        swapped = (_name_key(text_name) == _name_key(other)) & (_name_key(text_name) != _name_key(feed_name))
        player_id = pl.when(swapped).then(pl.col(swap[0]).cast(pl.Int64)).otherwise(player_id)
        feed_name = pl.when(swapped).then(other).otherwise(feed_name)
    team_id, team = _side(plays, "pos_team")
    opponent_id, opponent = _side(plays, "def_pos_team")
    name = pl.coalesce(feed_name, text_name).str.strip_chars()
    text = next((c for c in ("play_text", "text") if c in plays.columns), None)
    in_text = pl.col(text).cast(pl.String).str.extract(_TEXT_RE[role], 1) if text else pl.lit(None, pl.String)
    # "No Huddle-Shotgun Rhode Island rush middle" is the team's run, not a player's
    in_text = pl.when(~in_text.str.contains("Shotgun|Huddle|Kneel")).then(in_text)
    return (
        plays.filter(pl.col(_ROLE_TOTALS[role][0]))
        .with_columns(
            team_id=team_id,
            team=team,
            opponent_id=opponent_id,
            opponent=opponent,
            player_id=player_id,
            player_name=pl.coalesce(pl.when(name.str.contains(_NAME_RE)).then(name), in_text),
        )
        # ESPN files a play with no player, such as a kneel, under the team with the team's id made negative
        .filter(
            (pl.col("player_id") > 0).fill_null(True), ~pl.col("player_name").str.contains(_TEAM_RE).fill_null(False)
        )
        .with_columns(_name=_name_key(pl.col("player_name")))
        .with_columns(_initial=pl.col("_name").str.replace(r"^(\S)\S*", "${1}"))
    )


def _usual_id(plays: pl.DataFrame, name: str, who: list[str], share: float) -> pl.DataFrame:
    """The id each name carries on at least ``share`` of its plays that have one."""
    seen = plays.filter(pl.col("player_id").is_not_null() & pl.col(name).is_not_null())
    counts = seen.group_by(*who, name, "player_id").agg(_n=pl.len())
    counts = counts.with_columns(_share=pl.col("_n") / pl.col("_n").sum().over(*who, name))
    return counts.filter(pl.col("_share") >= share).select(*who, name, pl.col("player_id").alias(f"_id{name}"))


def _fill_player_ids(credits: dict[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    """Give a play with a name but no id the id that name has elsewhere on the same team that season.

    A full name is looked up over every role. An initial and a last name ("J. Smith") must fit one player only in the
    same role. A name two teammates share stays without an id.
    """
    who = ["season", "team"]
    columns = [*who, "_name", "_initial", "player_id"]
    by_name = _usual_id(pl.concat([d.select(columns) for d in credits.values()]), "_name", who, _ID_SHARE)
    filled = {}
    for role, plays in credits.items():
        by_initial = _usual_id(plays, "_initial", who, 1.0)
        abbreviated = pl.col("_name") == pl.col("_initial")
        filled[role] = (
            plays.join(by_name, on=[*who, "_name"], how="left")
            .join(by_initial, on=[*who, "_initial"], how="left")
            .with_columns(
                player_id=pl.coalesce("player_id", "_id_name", pl.when(abbreviated).then(pl.col("_id_initial")))
            )
            .with_columns(_player=pl.coalesce(pl.col("player_id").cast(pl.String), "_name"))
            .filter(pl.col("_player").is_not_null())
        )
    return filled


def _ratio(numerator: str, *denominator: str) -> pl.Expr:
    """``numerator`` over the sum of the ``denominator`` columns; null when that is zero."""
    total = pl.sum_horizontal(denominator)
    return pl.when(total > 0).then(pl.col(numerator) / total)


def _passer_rating() -> pl.Expr:
    """The NCAA's passing efficiency."""
    points = 8.4 * pl.col("passing_yards") + 330 * pl.col("passing_tds") + 100 * pl.col("completions")
    return pl.when(pl.col("attempts") > 0).then((points - 200 * pl.col("interceptions")) / pl.col("attempts"))


def _player_totals(credits: dict[str, pl.DataFrame], keys: list[str]) -> pl.DataFrame:
    """One row per player and key, with every role's totals side by side."""
    columns = list(dict.fromkeys([*keys, "game_id", "opponent_id", "opponent", "player_id", "player_name"]))
    everyone = pl.concat([d.select(columns) for d in credits.values()])
    # the season's usual spelling, so every game of a player has the same one
    who = ["season", "team", "_player"]
    names = everyone.drop_nulls("player_name").group_by(*who, "player_name").agg(_uses=pl.len())
    spelling = pl.col("player_name").sort_by("_uses", pl.col("player_name").str.len_chars(), "player_name").last()
    out = everyone.group_by(keys).agg(
        player_id=pl.col("player_id").first(),
        games=pl.col("game_id").n_unique().cast(pl.Int64),
        opponent_id=pl.col("opponent_id").first(),
        opponent=pl.col("opponent").first(),
    )
    out = out.join(names.group_by(who).agg(spelling), on=who, how="left", nulls_equal=True)
    for role, (_, totals) in _ROLE_TOTALS.items():
        added = credits[role].group_by(keys).agg(**totals)
        out = out.join(added, on=keys, how="left", nulls_equal=True)
    counts = [c for _, totals in _ROLE_TOTALS.values() for c in totals]
    return out.with_columns(pl.col(counts).fill_null(0))


@overload
def calculate_cfb_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def calculate_cfb_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[True],
) -> "pd.DataFrame": ...


def calculate_cfb_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = "season",
    season_type: str = "both",
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Add up passing, rushing and receiving stats for each college football player from play-by-play.

    A sack is not a carry here, unlike in a college box score: the official rushing line is ``carries + sacks``
    for ``rushing_yards + sack_yards``. A play the feed credits to the team and to no player, such as most kneels, is
    in :func:`sportsdataverse.cfb.calculate_cfb_team_stats` only.

    Args:
        pbp: Plays from :func:`sportsdataverse.cfb.load_cfb_pbp`, or from
            :func:`sportsdataverse.cfb.load_cfb_pbp_r` cleaned by :func:`sportsdataverse.cfb.clean_cfb_pbp`.
            Any subset of plays works.
        summary_level: ``"season"`` for one row per player, team and season, or ``"game"`` for one per game.
        season_type: ``"regular"``, ``"postseason"`` or ``"both"``. 2020's spring games count in the first two too,
            and all-star games in none.
        return_as_pandas: Return a pandas DataFrame instead of polars. Defaults to ``False``.

    Returns:
        One row per player, most productive by EPA first. A player with no id in the feed is keyed on the name and
        has a null ``player_id``.

    Raises:
        ValueError: If a needed column is missing, or ``summary_level`` or ``season_type`` is not one of the above.

    Example:
        Season leaders::

            import polars as pl
            from sportsdataverse.cfb import calculate_cfb_player_stats, load_cfb_pbp
            stats = calculate_cfb_player_stats(load_cfb_pbp([2023]))
            print(stats.sort("passing_yards", descending=True).head())

        Game logs from the regular season::

            logs = calculate_cfb_player_stats(load_cfb_pbp([2023]), summary_level="game", season_type="regular")

        Passers with 200 attempts (one line)::

            stats.filter(pl.col("attempts") >= 200).sort("passer_rating", descending=True).head()

        See Also:
            * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- the R package these plays follow
            * `nflfastR <https://www.nflfastr.com>`_ -- ``calculate_stats()``, the NFL function this is modeled on
    """
    plays = _plays(pbp, summary_level, season_type)
    credits = _fill_player_ids({role: _credits(plays, role) for role in _ROLES})
    game = list(_GAME_KEYS) if summary_level == "game" else []
    keys = ["season", *game, "team_id", "team", "_player"]
    against = ["opponent_id", "opponent"]
    out = _player_totals(credits, keys).with_columns(
        completion_pct=_ratio("completions", "attempts"),
        yards_per_attempt=_ratio("passing_yards", "attempts"),
        passer_rating=_passer_rating(),
        epa_per_dropback=_ratio("passing_epa", "attempts", "sacks"),
        yards_per_carry=_ratio("rushing_yards", "carries"),
        epa_per_carry=_ratio("rushing_epa", "carries"),
        yards_per_reception=_ratio("receiving_yards", "receptions"),
        epa_per_target=_ratio("receiving_epa", "targets"),
    )
    lead = ["season", *game, "team_id", "team", *(against if game else []), "player_id", "player_name"]
    skip = {"_player", *(["games"] if game else against)}
    out = out.select(*lead, *[c for c in out.columns if c not in lead and c not in skip])
    out = out.sort(
        pl.sum_horizontal("passing_epa", "rushing_epa", "receiving_epa"), *lead, descending=[True] + [False] * len(lead)
    )
    return out.to_pandas() if return_as_pandas else out


def _unit_totals(plays: pl.DataFrame, side: str, game: list[str]) -> pl.DataFrame:
    """Every scrimmage total for the team on one side of the ball, whether or not the feed names the players."""
    team_id, team = _side(plays, side)
    other_id, other = _side(plays, "def_pos_team" if side == "pos_team" else "pos_team")
    return (
        plays.with_columns(team_id=team_id, team=team, _other_id=other_id, _other=other)
        .filter(pl.col("team").is_not_null())
        .group_by("season", *game, "team_id", "team")
        .agg(
            games=pl.col("game_id").unique(),
            opponent_id=pl.col("_other_id").first(),
            opponent=pl.col("_other").first(),
            plays=pl.len().cast(pl.Int64),
            epa=pl.col("EPA").sum(),
            success_rate=(pl.col("EPA") > 0).mean(),
            **_PASSING,
            **_RUSHING,
        )
        .with_columns(
            total_yards=pl.col("passing_yards") + pl.col("rushing_yards") + pl.col("sack_yards"),
            yards_per_attempt=_ratio("passing_yards", "attempts"),
            yards_per_carry=_ratio("rushing_yards", "carries"),
            epa_per_play=_ratio("epa", "plays"),
            epa_per_dropback=_ratio("passing_epa", "attempts", "sacks"),
            epa_per_carry=_ratio("rushing_epa", "carries"),
        )
    )


@overload
def calculate_cfb_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def calculate_cfb_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[True],
) -> "pd.DataFrame": ...


def calculate_cfb_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = "season",
    season_type: str = "both",
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Add up each college football team's offense, and what its defense allowed, from play-by-play.

    Only runs and dropbacks count; kicks, punts and returns are left out. ``total_yards`` is passing plus rushing
    with sack losses taken off, as in a box score.

    Args:
        pbp: Plays from :func:`sportsdataverse.cfb.load_cfb_pbp`, or from
            :func:`sportsdataverse.cfb.load_cfb_pbp_r` cleaned by :func:`sportsdataverse.cfb.clean_cfb_pbp`.
            Any subset of plays works.
        summary_level: ``"season"`` for one row per team and season, or ``"game"`` for one per game.
        season_type: ``"regular"``, ``"postseason"`` or ``"both"``. 2020's spring games count in the first two too,
            and all-star games in none.
        return_as_pandas: Return a pandas DataFrame instead of polars. Defaults to ``False``.

    Returns:
        One row per team, best offense by EPA first. The offense's columns have plain names and the defense's end
        in ``_allowed``.

    Raises:
        ValueError: If a needed column is missing, or ``summary_level`` or ``season_type`` is not one of the above.

    Example:
        Season totals::

            import polars as pl
            from sportsdataverse.cfb import calculate_cfb_team_stats, load_cfb_pbp
            teams = calculate_cfb_team_stats(load_cfb_pbp([2023]))
            print(teams.select("team", "epa_per_play", "epa_per_play_allowed").head())

        Third downs only::

            pbp = load_cfb_pbp([2023])
            calculate_cfb_team_stats(pbp.filter(pl.col("start.down") == 3))

        Best defenses (one line)::

            teams.filter(pl.col("games") >= 10).sort("epa_per_play_allowed").head()

        See Also:
            * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- the R package these plays follow
            * `nflfastR <https://www.nflfastr.com>`_ -- ``calculate_stats()``, the NFL function this is modeled on
    """
    plays = _plays(pbp, summary_level, season_type)
    game = list(_GAME_KEYS) if summary_level == "game" else []
    keys = ["season", *game, "team_id", "team"]
    against = ["opponent_id", "opponent"]
    offense = _unit_totals(plays, "pos_team", game)
    defense = _unit_totals(plays, "def_pos_team", game)
    shared = ["games", *against]
    out = offense.join(defense, on=keys, how="full", coalesce=True, nulls_equal=True, suffix="_allowed")
    # with a subset of plays a team can have the ball in one game and defend in another
    played = pl.col("games").fill_null([]).list.set_union(pl.col("games_allowed").fill_null([]))
    out = out.with_columns(
        *[pl.coalesce(c, f"{c}_allowed").alias(c) for c in against], games=played.list.len().cast(pl.Int64)
    )
    skip = [f"{c}_allowed" for c in shared] + (["games"] if game else against)
    lead = keys + (against if game else [])
    out = (
        out.drop(skip)
        .select(*lead, pl.exclude(lead))
        .sort("epa", *lead, descending=[True] + [False] * len(lead), nulls_last=True)
    )
    return out.to_pandas() if return_as_pandas else out
