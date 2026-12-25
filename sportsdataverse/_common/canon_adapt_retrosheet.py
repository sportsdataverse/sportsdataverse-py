"""Retrosheet's games and plays as the tables of the shared play-by-play record.

The map is data: ``data/canon/map_baseball_retrosheet.yaml`` says where each of Retrosheet's 184 play columns and 43 game
columns goes, or why it has no place. :func:`retrosheet_record` applies it. Pass its tables to
:func:`sportsdataverse._common.canon_record.make_record` for a full baseball record. No other baseball source is mapped
yet, so the baseball tables can still change.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties may
contact Retrosheet at "www.retrosheet.org".
"""

from __future__ import annotations

from functools import lru_cache
from importlib import resources
from typing import Any

import polars as pl
import yaml

__all__ = ["retrosheet_map", "retrosheet_record"]

_KEY = "retrosheet:"
_BASES = (1, 2, 3)
_POSITIONS = range(1, 10)
_HOME_PLATE = 4
_OUTS = 3
_EVENT = ["game_key", "event_key"]


@lru_cache(maxsize=1)
def retrosheet_map() -> dict[str, Any]:
    """The map file, read once."""
    path = resources.files("sportsdataverse._common") / "data" / "canon" / "map_baseball_retrosheet.yaml"
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def _key(column: str) -> pl.Expr:
    return pl.lit(_KEY) + pl.col(column)


def _flag(column: str) -> pl.Expr:
    return pl.col(column).fill_null(0) > 0


def _games(games: pl.DataFrame) -> pl.DataFrame:
    types = retrosheet_map()["season_types"]
    return games.select(
        game_key=_key("gid"),
        sport=pl.lit("baseball"),
        league=pl.lit("mlb"),
        season="season",
        season_type=pl.col("gametype").replace_strict(types, default="unknown", return_dtype=pl.Utf8),
        source_season_type="gametype",
        game_date="date",
        doubleheader_game="number",
        start_time_local="starttime",
        day_night="daynight",
        home_team_key=_key("hometeam"),
        away_team_key=_key("visteam"),
        venue_key=_key("site"),
        attendance="attendance",
        status=pl.lit("final"),
        scheduled_innings=pl.col("innings").fill_null(9),
        extra_inning_rule=pl.when(pl.col("tiebreaker") == 2).then(pl.lit("runner_on_2b")).otherwise(pl.lit("none")),
        designated_hitter="usedh",
        home_bats_first="htbf",
        home_final="hruns",
        away_final="vruns",
        final_source=pl.lit("retrosheet"),
        decided_by=pl.when(pl.col("forfeit").is_not_null()).then(pl.lit("forfeit")),
        resumed_date="suspend",
        duration_minutes="timeofgame",
        field_condition="fieldcond",
        precipitation="precip",
        sky="sky",
        temperature_f="temp",
        wind_direction="winddir",
        wind_mph="windspeed",
        has_box_official=pl.col("box").is_not_null(),
        sources=pl.concat_list(pl.lit("retrosheet")),
    )


def _long(games: pl.DataFrame, roles: dict[str, str], key: str) -> pl.DataFrame:
    """One row per game and role, from one column per role."""
    return (
        games.select("gid", *roles)
        .unpivot(index="gid", on=list(roles), variable_name="role", value_name="id")
        .drop_nulls("id")
        .select(game_key=_key("gid"), role=pl.col("role").replace(roles), **{key: _key("id")})
        .sort("game_key", "role")
    )


def _event_type(plays: pl.DataFrame) -> pl.DataFrame:
    """``event_family``, ``event_type`` and ``outcome``: the first of the map's rules that fits."""
    family, kind, outcome = (pl.lit(None, dtype=pl.Utf8) for _ in range(3))
    for rule in reversed(retrosheet_map()["event_rules"]):
        fits = pl.all_horizontal(pl.lit(True), *[_flag(c) for c in rule["when"]])
        if "text" in rule:
            fits &= pl.col("event").str.contains(rule["text"])
        family = pl.when(fits).then(pl.lit(rule["family"])).otherwise(family)
        kind = pl.when(fits).then(pl.lit(rule["type"])).otherwise(kind)
        outcome = pl.when(fits).then(pl.lit(rule.get("outcome"), dtype=pl.Utf8)).otherwise(outcome)
    return plays.with_columns(
        event_family=family.fill_null("unknown"), event_type=kind.fill_null("unknown"), outcome=outcome
    )


def _half() -> pl.Expr:
    return pl.when(pl.col("top_bot") == 1).then(pl.lit("bottom")).otherwise(pl.lit("top"))


def _half_inning_key() -> pl.Expr:
    return pl.concat_str("game_key", pl.col("inning"), _half(), separator=":")


def _events(plays: pl.DataFrame) -> pl.DataFrame:
    at_home = pl.col("vis_home") == 1
    return plays.select(
        "game_key",
        "event_key",
        event_seq=pl.int_range(1, pl.len() + 1).over("game_key"),
        source=pl.lit("retrosheet"),
        source_event_id=pl.col("pn").cast(pl.Utf8),
        source_type_text="event",
        period="inning",
        half=_half(),
        possession_key=_half_inning_key(),
        team_key=_key("batteam"),
        offense_team_key=_key("batteam"),
        event_family="event_family",
        event_type="event_type",
        outcome="outcome",
        points="runs",
        scoring_team_key=pl.when(pl.col("runs") > 0).then(_key("batteam")),
        home_score_before="score_h",
        away_score_before="score_v",
        home_score_after=pl.col("score_h") + pl.when(at_home).then("runs").otherwise(0),
        away_score_after=pl.col("score_v") + pl.when(at_home).then(0).otherwise("runs"),
    )


def _possessions(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per half inning, the batting team's turn. It ends on three outs or, short of them, with the game."""
    halves = plays.group_by("game_key", possession_key=_half_inning_key(), maintain_order=True).agg(
        team_key=_key("batteam").first(),
        opp_team_key=_key("pitteam").first(),
        start_event_key=pl.col("event_key").first(),
        end_event_key=pl.col("event_key").last(),
        start_period=pl.col("inning").first(),
        end_period=pl.col("inning").first(),
        outs=pl.col("outs_post").last(),
        points=pl.col("runs").sum(),
        n_events=pl.len(),
    )
    number = pl.int_range(1, pl.len() + 1).over("game_key")
    last = number == pl.len().over("game_key")
    return halves.with_columns(
        possession_seq=number,
        end_type=pl.when(pl.col("outs") == _OUTS).then(pl.lit("three_outs")).when(last).then(pl.lit("end_of_game")),
        method=pl.lit("structured"),
        definition=pl.lit("half_inning"),
    ).drop("outs")


def _baseball_plays(plays: pl.DataFrame) -> pl.DataFrame:
    trajectory = pl.col("hittype").replace_strict(retrosheet_map()["trajectories"], default=None, return_dtype=pl.Utf8)
    known = pl.when(_flag("ground")).then(pl.lit("ground_ball")).when(_flag("line")).then(pl.lit("line_drive"))
    return plays.select(
        *_EVENT,
        *[_key(f"br{b}_pre").alias(f"b{b}_before") for b in _BASES],
        *[_key(f"br{b}_post").alias(f"b{b}_after") for b in _BASES],
        outs_before="outs_pre",
        outs_after="outs_post",
        balls="balls",
        strikes="strikes",
        batting_order_slot="lp",
        bat_side="bathand",
        pitch_hand="pithand",
        is_pa=_flag("pa"),
        is_ab=_flag("ab"),
        in_play=_flag("bip"),
        bunt=_flag("bunt"),
        trajectory=pl.coalesce(trajectory, known.when(_flag("fly")).then(pl.lit("fly_ball"))),
        hit_location="loc",
        fielded_by=pl.when(_flag("firstf")).then("firstf"),
        fielding_sequence="fseq",
        rbi="rbi",
        team_unearned_runs="tur",
        account="pbp",
    )


def _fielder(position: int) -> pl.Expr:
    return pl.col("pitcher") if position == 1 else pl.col(f"f{position}")


def _participants(plays: pl.DataFrame) -> pl.DataFrame:
    """Batter, pitcher and catcher, and each fielder with a putout, an assist or an error."""
    happened = plays.filter(pl.col("event_family") != "substitution")
    sides = {"batter": ("batter", "batteam"), "pitcher": ("pitcher", "pitteam"), "catcher": ("f2", "pitteam")}
    position = {"batter": pl.col("bat_f"), "pitcher": pl.lit(1), "catcher": pl.lit(2)}
    frames = [
        happened.select(
            *_EVENT,
            role=pl.lit(role),
            player_key=_key(player),
            team_key=_key(team),
            position=position[role].cast(pl.Int64),
            count=pl.lit(1, dtype=pl.Int64),
        )
        for role, (player, team) in sides.items()
    ]
    for role, stem in (("putout", "po"), ("assist", "a"), ("error", "e")):
        frames += [
            happened.filter(_flag(f"{stem}{n}")).select(
                *_EVENT,
                role=pl.lit(role),
                player_key=pl.lit(_KEY) + _fielder(n),
                team_key=_key("pitteam"),
                position=pl.lit(n, dtype=pl.Int64),
                count=pl.col(f"{stem}{n}"),
            )
            for n in _POSITIONS
        ]
    # A putout nobody is named for: the account says only that there was an out.
    frames.append(
        happened.filter(_flag("po0")).select(
            *_EVENT,
            role=pl.lit("putout"),
            player_key=pl.lit(None, dtype=pl.Utf8),
            team_key=_key("pitteam"),
            position=pl.lit(None, dtype=pl.Int64),
            count=pl.col("po0"),
        )
    )
    out = (
        pl.concat(frames)
        .drop_nulls("team_key")
        .filter(pl.col("player_key").is_not_null() | (pl.col("role") == "putout"))
    )
    return out.sort("event_key", "role", "position", maintain_order=True).with_columns(
        slot=pl.int_range(1, pl.len() + 1).over("event_key", "role")
    )


def _movement(plays: pl.DataFrame, base: int) -> pl.DataFrame:
    """What became of the batter (``base`` 0) or of the runner on ``base``, on the plays where he moved or was out."""
    suffix = "_b" if base == 0 else str(base)
    runner = pl.col("batter") if base == 0 else pl.col(f"br{base}_pre")
    end = pl.when(pl.col(f"run{suffix}").is_not_null()).then(_HOME_PLATE)
    for reached in _BASES:
        end = end.when(pl.col(f"br{reached}_post") == runner).then(reached)
    place = "B" if base == 0 else str(base)
    # After the last out and the winning run the bases are empty in the source: only the event text has the advance.
    stated = pl.col("event").str.extract(rf"[.;]{place}-([123])").cast(pl.Int64)
    made_out = pl.col("outs_post") > pl.col("outs_pre")
    reason = pl.lit("play")
    for column, name in retrosheet_map()["steal_reasons"].get(base, {}).items():
        reason = pl.when(_flag(column)).then(pl.lit(name)).otherwise(reason)
    left_on = pl.concat_list("lob_id1", "lob_id2", "lob_id3").list.contains(runner).fill_null(False)
    took_part = _flag("pa") if base == 0 else pl.lit(True)
    pitcher = pl.col("pitcher") if base == 0 else pl.coalesce(pl.col(f"pr{base}_pre"), pl.col("pitcher"))
    scored = pl.col("end_base") == _HOME_PLATE
    return (
        plays.filter(runner.is_not_null() & took_part)
        .with_columns(end_base=end.otherwise(stated).cast(pl.Int64), left_on=left_on)
        .filter(pl.col("end_base").is_null() | (pl.col("end_base") != base))
        .filter(pl.col("end_base").is_not_null() | (made_out & ~pl.col("left_on")))
        .select(
            *_EVENT,
            runner_key=pl.lit(_KEY) + runner,
            start_base=pl.lit(base, dtype=pl.Int64),
            end_base="end_base",
            is_out=pl.col("end_base").is_null(),
            is_scoring=scored.fill_null(False),
            earned=pl.when(scored).then(~_flag(f"ur{suffix}")),
            rbi=pl.when(scored).then(_flag(f"rbi{suffix}")),
            responsible_pitcher_key=pl.lit(_KEY) + pl.coalesce(pl.col(f"prun{suffix}"), pitcher),
            movement_reason=reason,
            outs_made=pl.col("outs_post") - pl.col("outs_pre"),
            out_stated=pl.col("event").str.contains(rf"\({place}\)|{place}X|^(PO)?CS|^PO|;CS"),
        )
    )


def _movements(plays: pl.DataFrame) -> pl.DataFrame:
    """Every runner's movement, lead runner first.

    The source does not name everybody left on base when an inning ends. So where more runners look out than were, the
    ones the event text puts out are the ones who were.
    """
    out = pl.concat([_movement(plays, base) for base in (3, 2, 1, 0)]).sort("event_key", maintain_order=True)
    spare = pl.col("is_out").sum().over("event_key") > pl.col("outs_made")
    return (
        out.filter(~(spare & pl.col("is_out") & ~pl.col("out_stated")))
        .drop("outs_made", "out_stated")
        .with_columns(movement_seq=pl.int_range(1, pl.len() + 1).over("event_key"))
    )


def _pitches(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per pitch or throw to a base, on the play it came before.

    Retrosheet repeats the sequence so far when a play interrupts a plate appearance, so a play's own pitches are what
    its text adds to the one before it.
    """
    codes = retrosheet_map()["pitches"]
    modifiers = retrosheet_map()["modifiers"]
    half = ["game_key", "inning", "top_bot"]
    own = (
        plays.with_columns(turn=(pl.col("pa").cum_sum() - pl.col("pa")).over(half))
        .with_columns(before=pl.col("pitches").forward_fill().shift(1).over(*half, "turn").fill_null(""))
        .with_columns(
            own=pl.when(pl.col("pitches").str.starts_with(pl.col("before")))
            .then(pl.col("pitches").str.slice(pl.col("before").str.len_chars()))
            .otherwise("pitches")
        )
    )
    marks = "".join(modifiers)
    out = (
        own.select(*_EVENT, token=pl.col("own").str.extract_all(rf"[{marks}]*[^{marks}.]"))
        .explode("token")
        .drop_nulls("token")
        .with_columns(code=pl.col("token").str.slice(-1))
    )
    return out.select(
        *_EVENT,
        pitch_seq=pl.int_range(1, pl.len() + 1).over("event_key"),
        code="code",
        result=pl.col("code").replace_strict({c: r["result"] for c, r in codes.items()}, default="unknown"),
        is_pitch=pl.col("code").replace_strict({c: r.get("is_pitch", True) for c, r in codes.items()}, default=False),
        **{name: pl.col("token").str.contains(mark, literal=True) for mark, name in modifiers.items()},
    )


def _stints(plays: pl.DataFrame) -> pl.DataFrame:
    """Who held each place in the batting order and each position in the field, and over which events."""
    order = plays.select(
        *_EVENT,
        "event_seq",
        team_key=_key("batteam"),
        **{f"order {n}": pl.struct(player="l" + str(n), position="lf" + str(n)) for n in _POSITIONS},
    )
    field = plays.select(
        *_EVENT,
        "event_seq",
        team_key=_key("pitteam"),
        **{f"field {n}": pl.struct(player=_fielder(n), position=pl.lit(n, dtype=pl.Int64)) for n in _POSITIONS},
    )
    index = [*_EVENT, "event_seq", "team_key"]
    long = pl.concat([f.unpivot(index=index, variable_name="place", value_name="who") for f in (order, field)])
    long = long.unnest("who").drop_nulls("player").sort("game_key", "team_key", "place", "event_seq")
    place = ["game_key", "team_key", "place"]
    changed = pl.struct("player", "position").ne_missing(pl.struct("player", "position").shift(1).over(place))
    return (
        long.with_columns(stint=changed.cum_sum().over(place))
        .group_by(*place, "stint", maintain_order=True)
        .agg(
            pl.col("player", "position").first(),
            first_event_key=pl.col("event_key").first(),
            last_event_key=pl.col("event_key").last(),
        )
        .select(
            "game_key",
            "team_key",
            place=pl.col("place").str.head(5),
            slot=pl.col("place").str.tail(1).cast(pl.Int64),
            stint="stint",
            player_key=_key("player"),
            position="position",
            first_event_key="first_event_key",
            last_event_key="last_event_key",
        )
    )


def retrosheet_record(plays: pl.DataFrame, games: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """Retrosheet's rows as the tables of the shared play-by-play record.

    Args:
        plays: Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_plays`.
        games: Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_games`; only the games in ``plays`` are kept.

    Returns:
        dict[str, pl.DataFrame]: ``games``, ``game_officials``, ``game_decisions``, ``events`` (one row per plate
        appearance, base-running play or substitution), ``possessions`` (one row per half inning), ``baseball_plays``
        (the bases, outs, count and ball in play of each event), ``event_participants``, ``baseball_runner_movements``,
        ``baseball_pitches`` and ``baseball_lineup_stints``. Every id is text that starts with ``retrosheet:``.

    Example:
        Quick start::

            from sportsdataverse._common.canon_adapt_retrosheet import retrosheet_record
            record = retrosheet_record(load_mlb_retrosheet_plays(1975), load_mlb_retrosheet_games(1975))
    """
    plays = _event_type(plays.sort("gid", "pn")).with_columns(
        game_key=_key("gid"), event_key=pl.concat_str(_key("gid"), pl.col("pn"), separator=":")
    )
    plays = plays.with_columns(event_seq=pl.int_range(1, pl.len() + 1).over("game_key"))
    games = games.join(plays.select("gid").unique(), on="gid", how="semi")
    umpires = {f"ump{b}": b for b in ("home", "1b", "2b", "3b", "lf", "rf")}
    return {
        "games": _games(games),
        "game_officials": _long(games, {**umpires, "oscorer": "official_scorer"}, "official_key"),
        "game_decisions": _long(games, {"wp": "win", "lp": "loss", "save": "save"}, "player_key"),
        "events": _events(plays),
        "possessions": _possessions(plays),
        "baseball_plays": _baseball_plays(plays),
        "event_participants": _participants(plays),
        "baseball_runner_movements": _movements(plays),
        "baseball_pitches": _pitches(plays),
        "baseball_lineup_stints": _stints(plays),
    }
