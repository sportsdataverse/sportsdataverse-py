"""Jersey numbers and positions for the CFB play-by-play actor slots.

:func:`add_actor_jersey_position` gives every actor slot ``{role}_player_name`` / ``{role}_player_id``
two more columns, ``{role}_player_jersey`` and ``{role}_player_position``, in three passes:

1. **Jersey from the play text.** The 2025+ vendor text names actors by jersey ("#12 K.Russell pass
   complete to #4 T.Smith"). A slot takes the jersey of the ``#N X.Surname`` token whose initial and
   surname match its name, whatever form the name is in (``K.Russell``, ``Kaidon Russell``,
   ``Russell,Kaidon``). Tokens that match with different jerseys leave it null.
2. **Id from the jersey.** A slot with a name and a jersey but no id takes the athlete on its team's
   roster (or box score) with that jersey and surname: the fair-catcher and onside kicker the
   participants feed leaves out. A key two athletes share on one team is left out.
3. **By athlete id.** A slot with an id and no text jersey takes the athlete's roster / box-score jersey
   (2025 ESPN-plain games, ``Last,First`` games). Its position is the play participant's
   ``position.$ref`` first and the roster's second, mapped to ESPN's abbreviation by
   :func:`sportsdataverse.football.positions.position_abbr`.

Jerseys are ``Utf8``, as the text and the roster write them ("0" and "00" stay apart), the dtype
``qb_hurry_player_jersey`` already had. Positions are ESPN abbreviations (``QB``, ``WR``, ``CB``, ...).

Example:
    Quick start::

        from sportsdataverse.cfb.cfb_actor_details import ACTOR_ROLES, add_actor_jersey_position, game_athletes
        athletes = game_athletes(roster=roster_rows, box=summary["boxscore"], participants=parts)
        play_df = add_actor_jersey_position(play_df, ACTOR_ROLES, athletes)
"""

from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from typing import Any
from collections.abc import Mapping

import polars as pl

from sportsdataverse.football.espn_text import ABBREVIATED_NAME
from sportsdataverse.football.positions import position_abbr

__all__ = ["ACTOR_ROLES", "add_actor_jersey_position", "game_athletes"]

#: Team columns: one play column, or several read in order (the first non-null), or None.
TeamCols = str | tuple[str, ...] | None

_TACKLER_TEAM: TeamCols = ("end.def_pos_team.id", "def_pos_team")

#: Actor slot prefix -> the play column holding that actor's team id (the team whose roster a jersey
#: is looked up on). A trailing ``2`` names the second slot: ``sack2`` is ``sack_player_name2`` /
#: ``sack_player_jersey2``. A new actor slot (tackler, penalized player, scorer) adds its prefix here.
ACTOR_ROLES: dict[str, TeamCols] = {
    "passer": "pos_team",
    "rusher": "pos_team",
    "receiver": "pos_team",
    # the team holding the ball when it came loose (a muffing returner's, not the offense's); null skips
    # the jersey -> id lookup
    "fumble": "fumbling_team",
    "sack": "def_pos_team",
    "sack2": "def_pos_team",
    "interception": "def_pos_team",
    "pass_breakup": "def_pos_team",
    "fumble_forced": "def_pos_team",
    "fumble_recovered": "fumble_recovery_team",
    "qb_hurry": "def_pos_team",
    "qb_hurry2": "def_pos_team",
    "fg_kicker": "kicking_team",
    "punter": "kicking_team",
    "kickoff": "kicking_team",
    "kickoff_return": "return_team",
    "punt_return": "punt_return_team",
    # the nflverse-named participant slots (cfb_player_slots). A tackler is on the team defending when the
    # play ends: the defense, but the throwing team on an interception return and the kicking team on a
    # kick return (end.def_pos_team.id), so a text-named return tackler (#1420) gets an id too
    "solo_tackle_1": _TACKLER_TEAM,
    "tackle_with_assist_1": _TACKLER_TEAM,
    "assist_tackle_1": _TACKLER_TEAM,
    "assist_tackle_2": _TACKLER_TEAM,
    "tackle_for_loss_1": _TACKLER_TEAM,
    "tackle_for_loss_2": _TACKLER_TEAM,
    "two_point_passer": "pos_team",
    "two_point_rusher": "pos_team",
    "two_point_receiver": "pos_team",
    "xp_kicker": "pos_team",
    # either team's player, so no jersey -> id lookup (a text-named penalized player keeps a null id)
    "penalty": None,
    "td": None,
    # the text's kick crew, "(H: #39 A.Ruggles, LS: #59 M.Allen)": kicking_team on a field goal; an extra
    # point rides the touchdown row, where kicking_team is null, so the team with the ball (a defensive
    # touchdown's crew then misses the lookup)
    "holder": ("kicking_team", "pos_team"),
    "long_snapper": ("kicking_team", "pos_team"),
}

#: "#12 K.Russell" in vendor text; group 1 the jersey, group 2 the name.
_TOKEN_RE = re.compile(r"#(\d{1,3}) (" + ABBREVIATED_NAME + r")")
#: The initials of an abbreviated name: "K.", "Ja.", "A.J. ", "DK.", "SamL." (ABBREVIATED_NAME's forms).
_INITIALS_RE = re.compile(r"(?:[A-Z]\.[A-Z]\.\s?|[A-Z]{2}\.|[A-Z][a-z]{1,3}[A-Z]\.|[A-Z][a-z]{0,4}\.)\s?(?=[A-Za-z])")
#: stats.ncaa.org's "Last,First" (no space after the comma, unlike "R.Aguirre, Jr.").
_LAST_FIRST_RE = re.compile(r"([^,]+),([A-Za-z].*)")
_POSITION_REF_RE = re.compile(r"/positions/(\d+)")

_ATHLETE_SCHEMA = {
    "athlete_id": pl.Int64,
    "team_id": pl.Int64,
    "jersey": pl.Utf8,
    "surname": pl.Utf8,
    "position": pl.Utf8,
    "priority": pl.Int8,
}


def _cols(role: str) -> tuple[str, str, str, str]:
    """``(name, id, jersey, position)`` columns of a slot prefix (``sack2`` -> ``sack_player_name2`` ...).

    Only a bare trailing ``2`` names the second family; ``assist_tackle_2`` is a slot of its own.
    """
    base, n = (role[:-1], "2") if role.endswith("2") and not role.endswith("_2") else (role, "")
    return (f"{base}_player_name{n}", f"{base}_player_id{n}", f"{base}_player_jersey{n}", f"{base}_player_position{n}")


def _fold(word: str) -> str:
    """ASCII-folded lowercase letters only: "Colón" -> "colon", a curly apostrophe dropped."""
    s = unicodedata.normalize("NFKD", word).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z]", "", s)


def _surname(last: Any) -> str | None:
    """The folded first word of a surname ("Abou Jaoude" -> "abou", "Russell Jr." -> "russell")."""
    words = str(last or "").split()
    return (_fold(words[0]) or None) if words else None


def _name_key(name: Any) -> tuple[str, str] | None:
    """``(first initial, surname)`` of a name in any of the three forms the feed writes.

    ``K.Russell`` / ``A.J. Brown`` (vendor), ``Kaidon Russell`` (ESPN-plain, participants) and
    ``Russell,Kaidon`` (stats.ncaa.org) all give ``("k", "russell")`` / ``("a", "brown")``.
    """
    s = str(name or "").strip()
    if not s:
        return None
    m = _LAST_FIRST_RE.fullmatch(s)
    if m:
        first, last = m[2], m[1]
    elif (m := _INITIALS_RE.match(s)) is not None:
        first, last = s, s[m.end() :]
    else:
        words = s.split()
        if len(words) < 2:
            return None
        first, last = words[0], " ".join(words[1:])
    initial, surname = _fold(first)[:1], _surname(last)
    return (initial, surname) if initial and surname else None


@lru_cache(maxsize=4096)
def _text_jerseys(text: str) -> dict[tuple[str, str], str | None]:
    """Name key -> jersey for every "#N X.Surname" in the text; ``None`` where one key has two jerseys."""
    out: dict[tuple[str, str], str | None] = {}
    for jersey, name in _TOKEN_RE.findall(text):
        key = _name_key(name)
        if key is not None:
            out[key] = jersey if out.get(key, jersey) == jersey else None
    return out


def _jersey_from_text(text: Any, name: Any) -> str | None:
    key = _name_key(name)
    return _text_jerseys(str(text)).get(key) if key is not None and text else None


def _rows(roster: Any) -> list[dict[str, Any]]:
    """A roster (row list / ``{"data": [...]}`` / DataFrame) as a list of dicts."""
    if roster is None:
        return []
    if hasattr(roster, "to_dicts"):
        rows = roster.to_dicts()
    elif hasattr(roster, "to_dict"):
        rows = roster.to_dict("records")
    elif isinstance(roster, dict):
        rows = roster.get("data") or []
    else:
        rows = roster
    return [r for r in rows if isinstance(r, dict)]


def _first(row: Mapping[str, Any], *keys: str) -> Any:
    return next((row[k] for k in keys if row.get(k) is not None), None)


def game_athletes(
    roster: Any = None, box: Mapping[str, Any] | None = None, participants: pl.DataFrame | None = None
) -> pl.DataFrame:
    """One row per (athlete, source) of a game: its team, jersey, surname and position.

    Args:
        roster: The game roster ``CFBPlayProcess`` reads (``_game_roster_entries``: ``athlete_id``,
            ``team_id``, ``full_name``, ``jersey``, ``position_href``), as rows, ``{"data": [...]}`` or a frame.
        box: The summary's ``boxscore`` (``players[].statistics[].athletes[].athlete``: id, jersey, lastName).
        participants: The wide participants frame (``espn_cfb_play_participants``); its
            ``{type}_player_id`` / ``{type}_position_id`` pairs give each participant's position.

    Returns:
        A frame of ``athlete_id`` (Int64), ``team_id`` (Int64), ``jersey`` (Utf8), ``surname`` (Utf8, folded
        first word), ``position`` (Utf8 abbreviation) and ``priority`` (Int8; participants 0, roster 1,
        box score 2, the order a position or jersey is taken in).
    """
    rows: list[dict[str, Any]] = []
    for r in _rows(roster):
        name = _first(r, "full_name", "athlete_display_name", "displayName") or ""
        ref = _first(r, "position_href", "position_ref")
        pos_id = _POSITION_REF_RE.search(str(ref)) if ref else None
        rows.append(
            {
                "athlete_id": _first(r, "athlete_id", "id"),
                "team_id": _first(r, "team_id", "teamId"),
                "jersey": r.get("jersey"),
                "surname": _surname(r.get("last_name") or " ".join(str(name).split()[1:])),
                "position": position_abbr(pos_id[1] if pos_id else r.get("position_id")),
                "priority": 1,
            }
        )
    for team in (box or {}).get("players") or []:
        team_id = (team.get("team") or {}).get("id")
        for stat in team.get("statistics") or []:
            for entry in stat.get("athletes") or []:
                a = entry.get("athlete") or {}
                rows.append(
                    {
                        "athlete_id": a.get("id"),
                        "team_id": team_id,
                        "jersey": a.get("jersey"),
                        "surname": _surname(a.get("lastName")),
                        "position": None,
                        "priority": 2,
                    }
                )
    for col in participants.columns if participants is not None else []:
        id_col = col.removesuffix("_position_id") + "_player_id"
        if col.endswith("_position_id") and id_col in participants.columns:  # type: ignore[union-attr]
            for aid, pid in participants.select(id_col, col).iter_rows():  # type: ignore[union-attr]
                rows.append({"athlete_id": aid, "position": position_abbr(pid), "priority": 0})
    if not rows:
        return pl.DataFrame(schema=_ATHLETE_SCHEMA)
    # every value as text first: ids arrive as ints from one source and numeric strings from another
    frame = pl.from_dicts(
        [{k: None if r.get(k) is None else str(r[k]) for k in _ATHLETE_SCHEMA} for r in rows],
        schema=dict.fromkeys(_ATHLETE_SCHEMA, pl.Utf8),
    )
    return (
        frame.with_columns(pl.col("jersey").str.strip_chars().replace("", None))
        .with_columns([pl.col(c).cast(t, strict=False) for c, t in _ATHLETE_SCHEMA.items()])
        .filter(pl.col("athlete_id").is_not_null())
    )


def _jersey_key(jersey: pl.Expr) -> pl.Expr:
    """Jersey as a lookup key: "07" and "7" meet, while "0" and "00" stay apart (an all-zero jersey is kept)."""
    stripped = jersey.str.strip_chars_start("0")
    return pl.when(stripped == "").then(jersey).otherwise(stripped)


def _assert_key_dtypes(left: pl.DataFrame, right: pl.DataFrame, keys: list[tuple[str, str]]) -> None:
    for lk, rk in keys:
        assert left.schema[lk] == right.schema[rk], f"join key {lk} {left.schema[lk]} != {rk} {right.schema[rk]}"


def add_actor_jersey_position(
    play_df: pl.DataFrame, roles: Mapping[str, TeamCols], athletes: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Add ``{role}_player_jersey`` and ``{role}_player_position`` for each actor slot, and fill ids from jerseys.

    Args:
        play_df: A CFB play frame with ``text`` and the slots' ``{role}_player_name`` / ``_id`` columns.
        roles: Slot prefix -> team-id column, or columns read in order (:data:`ACTOR_ROLES`). A role whose
            name column is absent is skipped; one whose team is ``None`` or absent gets jersey and position
            but no id fill.
        athletes: :func:`game_athletes` of the game. Without it only the text jersey is filled.

    Returns:
        ``play_df`` with the jersey (Utf8) and position (Utf8) columns, a jersey already present (the
        hurrier's) kept, and null ``{role}_player_id`` values filled where the text's jersey and surname
        match exactly one athlete on the role's team.
    """
    athletes = athletes if athletes is not None else pl.DataFrame(schema=_ATHLETE_SCHEMA)
    ranked = athletes.sort("priority")
    by_id = ranked.group_by("athlete_id", maintain_order=True).agg(
        pl.col("jersey").drop_nulls().first().alias("_roster_jersey"),
        pl.col("position").drop_nulls().first().alias("_roster_position"),
    )
    by_jersey = (
        athletes.drop_nulls(["team_id", "jersey", "surname"])
        .with_columns(_jkey=_jersey_key(pl.col("jersey")))
        .group_by("team_id", "_jkey", "surname")
        .agg(pl.col("athlete_id").unique())
        .filter(pl.col("athlete_id").list.len() == 1)
        .with_columns(pl.col("athlete_id").list.first().alias("_jersey_id"))
        .drop("athlete_id")
    )
    for role, team_col in roles.items():
        name_col, id_col, jersey_col, _ = _cols(role)
        if name_col not in play_df.columns or "text" not in play_df.columns:
            continue
        text_jersey = pl.struct(pl.col("text").alias("t"), pl.col(name_col).alias("n")).map_elements(
            lambda s: _jersey_from_text(s["t"], s["n"]), return_dtype=pl.Utf8
        )
        existing = pl.col(jersey_col).cast(pl.Utf8) if jersey_col in play_df.columns else pl.lit(None, pl.Utf8)
        play_df = play_df.with_columns(pl.coalesce(existing, text_jersey).alias(jersey_col))
        if id_col not in play_df.columns:
            play_df = play_df.with_columns(pl.lit(None, pl.Int64).alias(id_col))
        play_df = _fill_ids(play_df, role, team_col, by_jersey)
        play_df = _by_athlete_id(play_df, role, by_id)
    return play_df


def _fill_ids(play_df: pl.DataFrame, role: str, team_cols: TeamCols, by_jersey: pl.DataFrame) -> pl.DataFrame:
    """Pass 2: a null id from the role team's athlete with the text's jersey and surname."""
    name_col, id_col, jersey_col, _ = _cols(role)
    present = [c for c in ((team_cols,) if isinstance(team_cols, str) else team_cols or ()) if c in play_df.columns]
    if not present or by_jersey.height == 0:
        return play_df
    keyed = play_df.with_columns(
        _team=pl.coalesce([pl.col(c).cast(pl.Int64, strict=False) for c in present]),
        _jkey=_jersey_key(pl.col(jersey_col)),
        _surname=pl.col(name_col).map_elements(lambda n: (_name_key(n) or (None, None))[1], return_dtype=pl.Utf8),
    )
    keys = [("_team", "team_id"), ("_jkey", "_jkey"), ("_surname", "surname")]
    _assert_key_dtypes(keyed, by_jersey, keys)
    joined = keyed.join(
        by_jersey, left_on=[k for k, _ in keys], right_on=[k for _, k in keys], how="left", maintain_order="left"
    )
    return joined.with_columns(
        pl.coalesce(pl.col(id_col).cast(pl.Int64, strict=False), "_jersey_id").alias(id_col)
    ).drop("_team", "_jkey", "_surname", "_jersey_id")


def _by_athlete_id(play_df: pl.DataFrame, role: str, by_id: pl.DataFrame) -> pl.DataFrame:
    """Pass 3: the roster / box jersey where the text had none, and the position, by athlete id."""
    _, id_col, jersey_col, pos_col = _cols(role)
    keyed = play_df.with_columns(_aid=pl.col(id_col).cast(pl.Int64, strict=False))
    _assert_key_dtypes(keyed, by_id, [("_aid", "athlete_id")])
    joined = keyed.join(by_id, left_on="_aid", right_on="athlete_id", how="left", maintain_order="left")
    return joined.with_columns(
        pl.coalesce(jersey_col, "_roster_jersey").alias(jersey_col),
        pl.col("_roster_position").alias(pos_col),
    ).drop("_aid", "_roster_jersey", "_roster_position")
