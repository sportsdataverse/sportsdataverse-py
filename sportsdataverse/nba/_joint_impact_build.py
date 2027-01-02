"""One season of joint impact with every step, from the season's files and a pack of what the seasons before it say.

The settings and the forecasts are fitted once a year by ``tools/models/joint_impact/every_step.py``, whose ``pack``
stage writes a :class:`SeasonPack`. With it, :class:`SeasonBuild` rates the season on any day from files that are
refreshed nightly, without fitting anything again. The study and the published ratings run the same functions.

Private: the two publishing repositories pin a commit of this package, so nothing here keeps a stable signature.
"""

from __future__ import annotations

import datetime as dt
import io
import json
import pickle
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_box_prior import (
    BoxPriorModel,
    SeasonGram,
    apply_box_prior,
    box_prior_features,
    season_gram,
)
from sportsdataverse.nba.nba_joint_impact import (
    _DEF,
    _OFF,
    JointImpactParams,
    _equations,
    _moved,
    _rate,
    _roll,
)
from sportsdataverse.nba.nba_joint_impact_extras import (
    GOALTENDING_FEATURES,
    coached_seasons,
    free_throw_trip_points,
    game_decided,
    goaltending_rates,
)
from sportsdataverse.nba.nba_joint_impact_inputs import (
    HUSTLE_FIRST_SEASON,
    LUCK_SEASONS,
    free_throw_luck,
    three_point_luck,
    tracking_box_prior,
)
from sportsdataverse.nba.nba_joint_impact_steps import (
    FADING_PENALTY,
    adjusted_points,
    career_blend,
    combine_box_priors,
    fading_rapm,
    lineup_context,
    moved_seasons,
)
from sportsdataverse.nba.nba_player_positions import _position_to_num
from sportsdataverse.nba.nba_possessions import nba_raw_store_season_frame
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY
from sportsdataverse.nba.nba_stat_combine import StatCombiner
from sportsdataverse.nba.nba_stat_memory import STAT_EXPOSURE, _line_frame, player_stat_games
from sportsdataverse.nba.nba_stat_pace import PaceInputs, league_on_day
from sportsdataverse.nba.nba_stat_role import (
    SHOT_MIX_FEATURES,
    RoleInputs,
    schedule_adjusted_games,
    shot_mix_features,
    shot_mix_games,
)

#: Share of shooting luck taken out of the long-run target, and of the plus-minus the blend reads.
TARGET_LUCK = 0.75
#: Weight of a season against the one after it in the plus-minus of the blend, and how far projections move to it.
BLEND_DECAY, BLEND_WEIGHT = 0.6, 0.15
#: Seasons in the plus-minus of the blend, the rated one included.
BLEND_SEASONS = 8
#: The first preseason with play-by-play.
FIRST_PRESEASON = 2011
#: The first season with published game locations.
FIRST_TRAVEL_SEASON = 2002
SIDES = ["o_box_prior", "d_box_prior"]
#: The height in inches that :func:`lean_by_height` leaves as it is, about the league's average.
LEVEL_HEIGHT = {"00": 79.0, "10": 73.0}
#: The height and listed position everyone gets in a rating that reads neither: the values the per-stat forecasts
#: center on, so a player's role has nothing of them.
SAME_HEIGHT, SAME_POSITION = 79.0, 3.0
#: What the box prior reads of a player's body; a height-free pack's models have neither.
BODY_FEATURES = ("height_rel", "position_c")
#: The rookie settings that read height; 0 in a height-free pack.
HEIGHT_SETTINGS = ("entry_height_off", "entry_height_def")
#: The steps of the box prior, each a change from one version of it to another.
CHANGES: dict[str, tuple[str, str]] = {
    "line": ("line", "base"),
    "shot_mix": ("shot_mix", "line"),
    "target_luck": ("target_luck", "base"),
    "target_context": ("target_context", "base"),
    "target_playoffs": ("target_playoffs", "base"),
    "line_more": ("line_more", "line"),
    "goaltends": ("goaltends", "shot_mix"),
    "second_pass": ("second_pass", "base"),
}
#: Which features each version of the box prior reads: the season's own rates, or one of the two per-stat forecasts.
READS = {
    **dict.fromkeys(("base", "target_luck", "target_context", "target_playoffs", "second_pass"), "window"),
    **dict.fromkeys(("line", "shot_mix", "goaltends"), "line"),
    "line_more": "more",
}


def whole_ids(frame: pl.DataFrame) -> pl.DataFrame:
    """The frame with its game ids at ten characters."""
    return frame.with_columns(pl.col("game_id").cast(pl.Utf8).str.zfill(10))


#: The first season the WNBA played four quarters of 10 minutes, after two halves of 20.
WNBA_FIRST_QUARTERS_SEASON = 2006


def game_length(league_id: str, season: int) -> dict[str, int]:
    """How long a game is: the WNBA played two halves of 20 minutes through 2005, four quarters of 10 since."""
    if league_id == "00":
        return {"periods": 4, "period_seconds": 720}
    if season >= WNBA_FIRST_QUARTERS_SEASON:
        return {"periods": 4, "period_seconds": 600}
    return {"periods": 2, "period_seconds": 1200}


def numbered_plays(plays: pl.DataFrame, possessions: pl.DataFrame) -> pl.DataFrame:
    """The plays with the possession each belongs to, which the WNBA's file lacks: the first to end at or after it.

    On the NBA's files of 1998-99, 2015-16 and 2024-25 this gives every shot the number the file has.
    """
    if "possession_number" in plays.columns:
        return plays
    ends = possessions.select("game_id", "possession_number", at="end_order_index").sort("at")
    return (
        plays.with_row_index("_row")
        .sort("order_index")
        .join_asof(ends, left_on="order_index", right_on="at", by="game_id", strategy="forward", check_sortedness=False)
        .sort("_row")
        .drop("_row", "at")
    )


def game_days(logs: pl.DataFrame) -> pl.DataFrame:
    """``game_id`` and ``day`` of every game of the logs."""
    return logs.select("game_id", day=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date()).unique(
        "game_id", keep="first"
    )


def season_rows(
    possessions: pl.DataFrame, logs: pl.DataFrame, plays: Mapping[int, pl.DataFrame], season: int, league_id: str
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The possessions with everything the filter reads beside the points.

    Args:
        possessions: Every possession of the season, the preseason included, with :func:`whole_ids`.
        logs: The season's player game logs, with :func:`whole_ids`.
        plays: The season's plays and those of the three before it, by ending year.
        season: The season's ending year.
        league_id: ``"00"`` or ``"10"``.

    Returns:
        The regular season with the playoffs after it, and the preseason.
    """
    kind = pl.col("game_id").str.slice(0, 3)
    rows = game_decided(
        possessions.filter(kind.is_in([f"{league_id}2", f"{league_id}4"])), **game_length(league_id, season)
    )
    regular, penalty = kind == f"{league_id}2", RAPM_PENALTY[league_id]
    league, playoffs = lineup_context(rows.filter(regular), logs, penalty=penalty), rows.filter(~regular)
    if playoffs.height:
        last = league.select(pl.col("game_id").unique()).join(game_days(logs), on="game_id")["day"].max()
        league = pl.concat(
            [league, lineup_context(playoffs, logs, as_of=last, penalty=penalty)],
            how="diagonal_relaxed",
        )
    rows = free_throw_luck(three_point_luck(league, plays, season), plays, season)
    rows = free_throw_trip_points(rows, plays, season).with_columns(preseason=pl.lit(False))
    before = possessions.filter((kind == f"{league_id}1") & (pl.lit(season) >= FIRST_PRESEASON))
    return rows, before.with_columns(preseason=pl.lit(True))


def luck_gram(regular: pl.DataFrame) -> SeasonGram:
    """The sums of a regular season's plus-minus with most of the shooting luck taken out."""
    return season_gram(adjusted_points(regular, luck_share=TARGET_LUCK, free_throw_share=TARGET_LUCK))


def team_travel(locations: pl.DataFrame | None, logs: pl.DataFrame) -> pl.DataFrame | None:
    """How far each team came for each game: ``game_id``, ``team_id`` and ``travel_km``.

    The published file has ESPN's ids. A team's own ESPN team is the one that played on the same days most often.
    """
    if locations is None:
        return None
    espn = locations.filter(pl.col("season_type") == 2)
    espn = espn.select(pl.col("game_date").cast(pl.Date).alias("day"), espn="team_id", travel_km="travel_km")
    espn = espn.filter(pl.len().over("espn", "day") == 1)  # one misdated game of 2019-20 doubles a day
    games = logs.select(
        "game_id",
        pl.col("team_id").cast(pl.Int64),
        day=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),
    ).unique(["game_id", "team_id"])
    pairs = games.join(espn, on="day").group_by("team_id", "espn").len()
    pairs = pairs.filter(pl.col("len") == pl.col("len").max().over("team_id"))
    if not pairs.height == pairs["team_id"].n_unique() == pairs["espn"].n_unique() == games["team_id"].n_unique():
        raise ValueError("a team has no ESPN team of its own in the game locations")
    return (
        games.join(pairs.select("team_id", "espn"), on="team_id")
        .join(espn, on=["espn", "day"], validate="1:1")
        .select("game_id", "team_id", "travel_km")
    )


def game_tables(
    regular: pl.DataFrame,
    plays: pl.DataFrame,
    player_logs: pl.DataFrame,
    locations: pl.DataFrame | None,
    season: int,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """A season's player-games for the per-stat forecasts: the box stats and where the shots came from."""
    full = regular.drop_nulls([*_OFF, *_DEF]).with_columns(pl.lit(season, pl.Int64).alias("season"))
    games = player_stat_games(player_logs, full)
    return games, shot_mix_games(plays, player_logs, travel=team_travel(locations, player_logs))


def stat_line_on(
    games: pl.DataFrame,
    inputs: RoleInputs,
    combiner: StatCombiner,
    day: dt.date,
    season: int,
    *,
    known: dt.date | None = None,
) -> pl.DataFrame:
    """Every player's forecast box line on a day, from his games before it, or before the earlier day ``known``."""
    rows = inputs.seq.last_before(known or day)
    rate = combiner.predict(inputs.features(rows, (day - dt.date(1970, 1, 1)).days, season))
    return _line_frame(games, inputs.seq, rows, rate)


def extra_features(
    games: pl.DataFrame, mix: pl.DataFrame, static: pl.DataFrame, plays: pl.DataFrame, season: int, as_of: dt.date
) -> pl.DataFrame:
    """Where each player shoots from, how he scores and creates, and his goaltending, as of a day."""
    games = games.filter((pl.col("season") <= season) & (pl.col("game_date") < as_of))
    own = shot_mix_features(games, mix, static, as_of=as_of).select("player_id", *SHOT_MIX_FEATURES)
    calls = goaltending_rates(plays, games.filter(pl.col("season") == season))
    return own.join(calls, on="player_id", how="full", coalesce=True)


def with_extras(features: pl.DataFrame, extras: pl.DataFrame, season: int) -> pl.DataFrame:
    """The box prior's features with :func:`extra_features`, 0 for a player without any."""
    names = [*SHOT_MIX_FEATURES, *GOALTENDING_FEATURES]
    return features.join(extras, on="player_id", how="left", maintain_order="left").with_columns(
        pl.col(names).fill_null(0.0), pl.lit(season, pl.Int64).alias("season")
    )


def sides(prior: pl.DataFrame, season: int, names: list[str] | None = None) -> pl.DataFrame:
    """A prior of :func:`~sportsdataverse.nba.nba_box_prior.apply_box_prior` under the names the filter reads."""
    return prior.select(
        "player_id",
        pl.lit(season, pl.Int64).alias("season"),
        *(pl.col(a).alias(b) for a, b in zip(("o_prior", "d_prior"), names or SIDES, strict=True)),
    )


def box_with_steps(
    plain: pl.DataFrame, boxes: Mapping[str, pl.DataFrame], amounts: Mapping[str, float]
) -> pl.DataFrame:
    """The season's box prior and next season's, with an amount of each step.

    Args:
        plain: The published box prior, which the steps change.
        boxes: Every version of the box prior :data:`CHANGES` names, ``line_next`` and ``line_more_next`` from next
            season's forecasts, and ``tracking`` and ``trees`` where there are any.
        amounts: How much of each step to take; one of 0 needs no version of its own.

    Returns:
        ``plain`` with new values and ``o_box_next`` and ``d_box_next``.
    """
    pairs = {n: (boxes[a], boxes[b]) for n, (a, b) in CHANGES.items() if amounts.get(n)}
    if amounts.get("tracking"):
        pairs["tracking"] = (boxes["tracking"], plain)
    if amounts.get("trees"):
        pairs["trees"] = (boxes["trees"], boxes["trees"].with_columns(pl.lit(0.0).alias(c) for c in SIDES))
    now = combine_box_priors(plain, pairs, {n: float(amounts[n]) for n in pairs})
    # next season's: what a year does to the forecast stats, read by the same model
    more = float(amounts.get("line_more", 0.0))
    ahead = {n: (boxes[f"{n}_next"], boxes[n]) for n in ("line", "line_more")}
    then = combine_box_priors(now, ahead, {"line": 1.0 - more, "line_more": more})
    return now.with_columns(then[a].alias(a.replace("prior", "next")) for a in SIDES)


def lean_by_height(
    box: pl.DataFrame, players: pl.DataFrame, per_inch: Mapping[str, float], league_id: str
) -> pl.DataFrame:
    """The box prior with points for every inch a player is taller than :data:`LEVEL_HEIGHT`, fewer if he is shorter.

    Args:
        box: The season's box priors, and next season's if there are any.
        players: ``player_id`` and ``height_in``; a player without a height gets nothing.
        per_inch: The points on offense ``o`` and on defense ``d``.
        league_id: ``"00"`` or ``"10"``.

    Returns:
        ``box`` with new values.
    """
    if not any(per_inch.values()):
        return box
    tall = players.select(pl.col("player_id").cast(pl.Int64), _tall=pl.col("height_in") - LEVEL_HEIGHT[league_id])
    return (
        box.join(tall.unique("player_id"), on="player_id", how="left", maintain_order="left")
        .with_columns(
            pl.col(c) + per_inch[c[0]] * pl.col("_tall").fill_null(0.0) for c in box.columns if c[1:6] == "_box_"
        )
        .drop("_tall")
    )


_KEYS = ["player_id", "game_id", "game_date", "season", "team_id"]


def packed_games(games: pl.DataFrame) -> pl.DataFrame:
    """The player-games of finished seasons as whole numbers; :func:`unpacked_games` gives the same table back."""
    exposures = {f"{s}_n" for s in STAT_EXPOSURE}
    totals = [
        (pl.col(f"{s}_x") + pl.col(f"{s}_lg") * pl.col(f"{s}_n")).round().cast(pl.Int16).alias(s) for s in STAT_EXPOSURE
    ]
    return games.select(
        pl.col("player_id").cast(pl.Int32),
        pl.col("game_id").cast(pl.Int32),
        "game_date",
        pl.col("season").cast(pl.Int16),
        "team_id",
        *totals,
        *(pl.col(n).cast(pl.Int16) for n in sorted(exposures)),
    )


def unpacked_games(packed: pl.DataFrame) -> pl.DataFrame:
    """:func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` of finished seasons from :func:`packed_games`."""
    g = packed.with_columns(
        pl.col("player_id", "season", "team_id").cast(pl.Int64),
        pl.col("game_id").cast(pl.Utf8).str.zfill(10),
        pl.exclude(_KEYS).cast(pl.Float64),
    )
    days = g.group_by("season", "game_date").agg(pl.exclude("player_id", "game_id", "team_id").sum())
    days = days.sort("season", "game_date").select(
        "season",
        "game_date",
        *(
            (pl.col(s).cum_sum().over("season") / pl.col(f"{s}_n").cum_sum().over("season")).alias(f"{s}_lg")
            for s in STAT_EXPOSURE
        ),
    )
    return (
        g.join(days, on=["season", "game_date"], how="left")
        .select(
            *_KEYS,
            *((pl.col(s) - pl.col(f"{s}_lg") * pl.col(f"{s}_n")).alias(f"{s}_x") for s in STAT_EXPOSURE),
            *(f"{s}_n" for s in STAT_EXPOSURE),
            *(f"{s}_lg" for s in STAT_EXPOSURE),
        )
        .sort("player_id", "game_date", "game_id")
    )


def same_body(static: pl.DataFrame) -> pl.DataFrame:
    """``static`` with one height and one listed position for everyone.

    Heights are listed by teams and a listed position follows size, so a rating that should not tell players apart by
    their bodies reads this instead: roles are then padded with the league's average, not the position's, and the
    per-stat forecasts and the box prior see the same number for everyone.

    Args:
        static: ``player_id`` with ``height_in`` and ``position_num``, or either of them; other columns are kept.

    Returns:
        The same rows, ``height_in`` at :data:`SAME_HEIGHT` and ``position_num`` at :data:`SAME_POSITION`.

    Example:
        The raw store's player index, blind to size::

            static = same_body(player_index(index))
    """
    same = {"height_in": SAME_HEIGHT, "position_num": SAME_POSITION}
    return static.with_columns(pl.lit(v, pl.Float64).alias(n) for n, v in same.items() if n in static.columns)


@dataclass
class SeasonPack:
    """What rating a season needs from the seasons before it and from the fits.

    Attributes:
        season: The season's ending year.
        league_id: ``"00"`` or ``"10"``.
        learned: The season the per-stat forecasts were fitted for; they read only seasons before it.
        settings: The filter's settings.
        amounts: How much of each step of the box prior.
        blend: ``decay`` and ``weight`` of the blend.
        pad_poss: Possessions of a league-average player that the box prior's own rates are padded with.
        next_opening: The day the season after this one begins, or a guess of it: the projection is for that day.
        belief: What the filter believed after the season before.
        models: The box prior of each version, fitted on the seasons before.
        combiners: The per-stat forecasts, ``line`` and ``more``; empty where no step reads them.
        games: :func:`packed_games` of every season before.
        mix: The shot mix of those games.
        ages: ``player_id``, ``season``, ``age`` of those seasons.
        grams: The sums of the blend's earlier seasons.
        goal: The long-run rating the tracking correction learns from; None for a league without tracking.
        per_inch: What :func:`lean_by_height` adds on each side.
        season_games: The regular-season games the season is scheduled to have. With it, a newcomer's few-minutes
            term reads the possessions at the season's pace on a day in the middle of it; 0 leaves them as they are.
            A pack that has it can't be read by the code from before it.
        height_free: The rating reads nobody's height or listed position: everyone gets :func:`same_body`, the box
            prior starts from the pack's own ``base`` model and not from the published one, and the models have no
            :data:`BODY_FEATURES`. ``per_inch`` and :data:`HEIGHT_SETTINGS` have to be 0. A pack that has it can't be
            read by the code from before it.
        own_box_prior: The box prior starts from the pack's own ``base`` model and not from the published one, as in a
            height-free pack, but it still reads height and position. The published models are fitted once a year, so
            they can be older than the possessions. A pack that has it can't be read by the code from before it.
        priors: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior`` of the seasons before, from the pack's own
            box priors: what the tracking correction of a height-free or ``own_box_prior`` pack learns from.
    """

    season: int
    league_id: str
    learned: int
    settings: dict[str, float]
    amounts: dict[str, float]
    blend: dict[str, float]
    pad_poss: float
    next_opening: str
    belief: pl.DataFrame
    models: dict[str, BoxPriorModel]
    combiners: dict[str, StatCombiner]
    games: pl.DataFrame
    mix: pl.DataFrame
    ages: pl.DataFrame
    grams: dict[int, SeasonGram]
    goal: pl.DataFrame | None = None
    per_inch: dict[str, float] = field(default_factory=dict)
    season_games: int = 0
    height_free: bool = False
    own_box_prior: bool = False
    priors: pl.DataFrame | None = None

    _FRAMES = ("belief", "games", "mix", "ages", "goal", "priors")
    _WORDS = (
        *("season", "league_id", "learned", "settings", "amounts", "blend", "pad_poss", "next_opening", "per_inch"),
        *("season_games", "height_free", "own_box_prior"),
    )
    _OPTIONAL = ("height_free", "own_box_prior")

    @property
    def own_prior(self) -> bool:
        """The rating starts from the pack's own box prior, not from the published one."""
        return self.height_free or self.own_box_prior

    def __post_init__(self) -> None:
        if self.own_prior and self.amounts.get("tracking") and self.priors is None:
            raise ValueError(
                "a pack on its own box prior with the tracking correction needs the earlier seasons' priors"
            )
        if not self.height_free:
            return
        reads = sorted({n for m in self.models.values() for n in m.feature_names if n in BODY_FEATURES})
        reads += [n for n in HEIGHT_SETTINGS if self.settings.get(n)]
        reads += [f"per_inch {side}" for side, v in self.per_inch.items() if v]
        if reads:
            raise ValueError(f"a height-free pack reads height or position: {reads}")

    def save(self, path: Path) -> None:
        """Write one zip file.

        ``height_free`` and ``own_box_prior`` are written only when set, so earlier packages still read the others.
        """
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            words = {n: getattr(self, n) for n in self._WORDS if n not in self._OPTIONAL or getattr(self, n)}
            z.writestr("pack.json", json.dumps(words, indent=2))
            for name in self._FRAMES:
                if getattr(self, name) is not None:
                    part = io.BytesIO()
                    getattr(self, name).write_parquet(part, compression="zstd", compression_level=19)
                    z.writestr(f"{name}.parquet", part.getvalue())
            for year, g in self.grams.items():
                part = io.BytesIO()
                half = np.triu(g.gram).astype(np.int32)  # counts of possessions, the same on both sides
                if not np.array_equal(half + np.triu(half, 1).T, g.gram):
                    raise ValueError(f"the sums of {year} are not whole numbers")
                np.savez(part, pids=g.pids, gram=half, xty=g.xty, counts=g.counts, n=g.n, ysum=g.ysum)
                z.writestr(f"gram_{year}.npz", part.getvalue())
            z.writestr("models.pkl", pickle.dumps({"models": self.models, "combiners": self.combiners}))

    @classmethod
    def load(cls, path: Path) -> SeasonPack:
        """Read what :meth:`save` wrote. The models are pickled: read only a pack of your own, with the same lock file."""
        with zipfile.ZipFile(path) as z:
            names = set(z.namelist())
            words: dict[str, Any] = json.loads(z.read("pack.json"))
            frames = {
                n: pl.read_parquet(io.BytesIO(z.read(f"{n}.parquet"))) for n in cls._FRAMES if f"{n}.parquet" in names
            }
            grams = {}
            for name in sorted(n for n in names if n.startswith("gram_")):
                with np.load(io.BytesIO(z.read(name))) as g:
                    half = g["gram"]
                    grams[int(name[5:9])] = SeasonGram(
                        pids=g["pids"],
                        gram=(half + np.triu(half, 1).T).astype(np.float64),
                        xty=g["xty"],
                        counts=g["counts"],
                        n=int(g["n"]),
                        ysum=float(g["ysum"]),
                    )
            return cls(**words, **frames, **pickle.loads(z.read("models.pkl")), grams=grams)


@dataclass
class SeasonFiles:
    """The season's own files, as released or as the raw store has them.

    Attributes:
        possessions: Every possession of the season, the preseason included.
        logs: The raw store's ``leaguegamelog`` by player, regular season and playoffs.
        plays: Plays of the season and the three before it, by ending year.
        player_logs: Its regular season.
        team_logs: The same by team.
        bio: ``player_id``, ``season``, ``age`` of this season.
        static: ``player_id``, ``height_in``, ``position_num``, ``draft_pick``.
        coaches: Every run of games of a head coach.
        box_prior: The published box prior of this season and, for the tracking correction, the ones before.
        locations: The season's game locations.
        tracking: Tracking stats of this season and the ones before.
        hustle: Hustle stats of the same seasons.
    """

    possessions: pl.DataFrame
    logs: pl.DataFrame
    plays: dict[int, pl.DataFrame]
    player_logs: pl.DataFrame
    team_logs: pl.DataFrame
    bio: pl.DataFrame
    static: pl.DataFrame
    coaches: pl.DataFrame
    box_prior: pl.DataFrame
    locations: pl.DataFrame | None = None
    tracking: pl.DataFrame | None = None
    hustle: pl.DataFrame | None = None


#: The release prefix of each league, and the folder its raw store keeps.
NAMES = {"00": "nba", "10": "wnba"}


def season_files(
    season: int,
    league_id: str,
    *,
    read: Callable[[str, str], pl.DataFrame],
    raw: str,
    coaches: pl.DataFrame,
    box_prior: pl.DataFrame | None = None,
) -> SeasonFiles:
    """The season's files from the releases and the raw store.

    Args:
        season: The season's ending year.
        league_id: ``"00"`` or ``"10"``.
        read: ``read(tag, name)`` gives a release's parquet file.
        raw: The league's raw store, a checkout or its address.
        coaches: Every run of games of a head coach.
        box_prior: ``player_id``, ``o_box_prior`` and ``d_box_prior`` of this season. Default the published ones. With no
            rows, the season's box prior is made here.

    Returns:
        What :class:`SeasonBuild` reads.
    """
    league = NAMES[league_id]
    possessions = read(f"{league}_stats_possessions", f"{league}_possessions_{season}.parquet")
    plays = {}
    for y in range(max(1997, season - LUCK_SEASONS), season + 1):
        plays[y] = read(f"{league}_stats_pbp", f"{league}_play_by_play_{y}.parquet")
        if "possession_number" not in plays[y].columns:
            own = possessions
            if y != season:
                own = read(f"{league}_stats_possessions", f"{league}_possessions_{y}.parquet")
            plays[y] = numbered_plays(plays[y], own)

    def store(endpoint: str, variant: str | None, *, missing: bool = False) -> pl.DataFrame:
        frame = nba_raw_store_season_frame(endpoint, season, variant, raw_store_dir=raw)
        if frame is None:
            if missing:
                return pl.DataFrame()
            raise FileNotFoundError(f"{endpoint}/{season}/{variant or ''} is not in the raw store {raw}")
        return frame.with_columns(pl.col("^(player|team|person)_id$").cast(pl.Int64))

    def priors(y: int) -> pl.DataFrame:
        if y == season and box_prior is not None:
            return box_prior.select(pl.lit(y, pl.Int64).alias("season"), pl.col("player_id").cast(pl.Int64), *SIDES)
        frame = read(f"{league}_player_impact", f"{league}_player_impact_{y}.parquet")
        frame = frame.filter(pl.col("season_type") == "Regular Season")
        return frame.select(pl.col("season", "player_id").cast(pl.Int64), *SIDES)

    tracked = range(HUSTLE_FIRST_SEASON, season + 1) if league_id == "00" else range(0)

    def every(tag: str, name: str) -> pl.DataFrame | None:
        return pl.concat([read(tag, name.format(y)) for y in tracked], how="diagonal_relaxed") if tracked else None

    player_logs, playoffs = (
        store("leaguegamelog", "regular-season_p"),
        store("leaguegamelog", "playoffs_p", missing=True),
    )
    bio, index = store("leaguedashplayerbiostats", "regular-season_totals"), store("playerindex", None)
    return SeasonFiles(
        possessions=possessions,
        logs=pl.concat([player_logs, playoffs], how="diagonal_relaxed") if playoffs.height else player_logs,
        plays=plays,
        player_logs=player_logs,
        team_logs=store("leaguegamelog", "regular-season"),
        bio=bio.select("player_id", pl.lit(season, pl.Int64).alias("season"), pl.col("age").cast(pl.Float64)).unique(
            "player_id", keep="first", maintain_order=True
        ),
        static=player_index(index),
        coaches=coaches,
        box_prior=pl.concat([priors(y) for y in tracked or (season,)], how="vertical_relaxed"),
        locations=None
        if season < FIRST_TRAVEL_SEASON
        else read("game_locations", f"{league}_game_locations_{season}.parquet"),
        tracking=every("nba_tracking_value", "nba_tracking_value_{}.parquet"),
        hustle=every("nba_stats_hustle", "leaguehustlestatsplayer_regular-season_totals_{}.parquet"),
    )


def player_index(index: pl.DataFrame) -> pl.DataFrame:
    """``player_id``, ``height_in``, ``position_num`` and ``draft_pick`` from the raw store's ``playerindex``."""
    feet = pl.col("height").cast(pl.Utf8).str.extract_groups(r"^(\d+)-(\d+)$").struct
    pick = pl.col("draft_number").cast(pl.Float64, strict=False)
    return index.select(
        pl.col("person_id").cast(pl.Int64).alias("player_id"),
        height_in=12.0 * feet.field("1").cast(pl.Float64) + feet.field("2").cast(pl.Float64),
        position_num=pl.col("position").map_elements(_position_to_num, return_dtype=pl.Float64),
        draft_pick=pl.when(pick > 0).then(pick),
    ).unique("player_id", keep="first", maintain_order=True)


def season_ages(ages: pl.DataFrame, players: pl.DataFrame) -> pl.DataFrame:
    """Every (player, season) of ``players`` with an age: his own, else the nearest known season's and the years between."""
    have = ages.rename({"season": "s0", "age": "a0"})
    near = (
        players.join(have, on="player_id", how="left")
        .with_columns((pl.col("season") - pl.col("s0")).abs().alias("gap"))
        .sort("gap", "s0", "player_id")
        .group_by("player_id", "season", maintain_order=True)
        .first()
    )
    return near.select("player_id", "season", age=pl.col("a0") + (pl.col("season") - pl.col("s0")))


class SeasonBuild:
    """A season's ratings on any day of it.

    Args:
        pack: What the seasons before say.
        files: The season's files. Games after the day asked for are not read.

    Example:
        Last night's ratings::

            build = SeasonBuild(SeasonPack.load(path), files)
            ratings, belief = build.on()
    """

    def __init__(self, pack: SeasonPack, files: SeasonFiles) -> None:
        self.pack, s = pack, pack.season
        self.params = JointImpactParams(**pack.settings)
        files.possessions, files.logs = whole_ids(files.possessions), whole_ids(files.logs)
        if pack.height_free:
            files = replace(files, static=same_body(files.static))  # a copy: the caller's files keep their bodies
        self.files = files
        self.days = game_days(files.logs)
        self.regular = pl.col("game_id").str.starts_with(f"{pack.league_id}2")
        counted = files.possessions.filter(
            pl.col("game_id").str.slice(0, 3).is_in([f"{pack.league_id}{k}" for k in "24"])
        )
        if undated := sorted(set(counted["game_id"].unique()) - set(self.days["game_id"])):
            raise ValueError(f"{len(undated)} games have possessions but no game log yet: {undated[:5]}")
        own = files.possessions.filter(self.regular)
        now, mix = game_tables(own, files.plays[s], files.player_logs, files.locations, s)
        self.games = pl.concat([unpacked_games(pack.games), now]).sort("player_id", "game_date", "game_id")
        self.mix = pl.concat([pack.mix, mix], how="vertical_relaxed")
        who = pl.concat([own[c] for c in (*_OFF, *_DEF)]).drop_nulls().cast(pl.Int64).unique().alias("player_id")
        players = who.to_frame().with_columns(pl.lit(s, pl.Int64).alias("season"))
        known = pl.concat([pack.ages, files.bio.select(pl.col("player_id", "season").cast(pl.Int64), "age")])
        self.ages = pl.concat([pack.ages, season_ages(known, players)])
        self.players = (
            files.static.select("player_id", "height_in", "draft_pick")
            .join(moved_seasons(self.games), on="player_id", how="left")
            .join(coached_seasons(self.games, files.coaches), on="player_id", how="left")
        )
        self.adjusted = schedule_adjusted_games(self.games, self.mix) if pack.combiners else self.games
        self._inputs: dict[str, RoleInputs] = {}

    def inputs(self, kind: str) -> RoleInputs:
        """What a per-stat forecast reads, made once."""
        if kind not in self._inputs:
            bio, at = self.ages.join(self.files.static, on="player_id", how="left"), self.pack.learned
            if kind == "line":
                self._inputs[kind] = RoleInputs(self.adjusted, bio, self.mix, season=at)
            else:
                self._inputs[kind] = PaceInputs(
                    league_on_day(self.adjusted), bio, self.mix, self.files.coaches, season=at
                )
        return self._inputs[kind]

    def on(self, day: dt.date | None = None, *, keep: bool = False) -> tuple[pl.DataFrame, pl.DataFrame]:
        """The ratings after the games of ``day`` and the belief behind them.

        Args:
            day: The last day read. Default the last one of the files.
            keep: Hold on to what the per-stat forecasts read, for another day; otherwise one is in memory at a time.

        Returns:
            As :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season`.
        """
        s, lid = self.pack.season, self.pack.league_id
        through = self.days if day is None else self.days.filter(pl.col("day") <= day)
        f = self.files
        before = pl.col("game_id").str.starts_with(f"{lid}1")  # the logs have no preseason: it is over by opening night
        dated = pl.col("game_id").is_in(through["game_id"].to_list())
        played = f.possessions.filter(before | dated)
        plays = f.plays | {s: whole_ids(f.plays[s]).join(through, on="game_id", how="semi")}
        rows, preseason = season_rows(played, f.logs, plays, s, lid)
        eq = _equations(pl.concat([rows, preseason], how="diagonal_relaxed"))
        if eq is None:
            raise ValueError(f"no possession of {s} has a full lineup")
        regular = rows.filter(self.regular)
        box = self.box(regular, plays[s], whole=day is None, keep=keep)
        box = lean_by_height(box, self.players, self.pack.per_inch, lid)
        state = _roll(self.pack.belief, s, self.params, _moved(self.players, s, self.params))
        ratings, belief = _rate(eq, box, self.ages, s, state, self.params, self.players, self.played(through))
        fading = fading_rapm(
            self.pack.grams | {s: luck_gram(regular)},
            s,
            decay=self.pack.blend["decay"],
            penalty=FADING_PENALTY * RAPM_PENALTY[lid] / RAPM_PENALTY["00"],
        )
        blended = career_blend(ratings, fading, box, weight=self.pack.blend["weight"])
        return blended.select(ratings.columns), belief

    def played(self, through: pl.DataFrame) -> float:
        """The share of the season's scheduled regular-season games among ``through``; 1 if the pack has no count."""
        scheduled = self.pack.season_games
        if not scheduled:
            return 1.0
        done = through.filter(self.regular)["game_id"].n_unique()
        return min(max(done, 1) / scheduled, 1.0)

    def box(self, regular: pl.DataFrame, plays: pl.DataFrame, *, whole: bool, keep: bool) -> pl.DataFrame:
        """The season's box prior with every step, from the regular season's possessions so far."""
        s, f, pack = self.pack.season, self.files, self.pack
        ids = pl.col("player_id", "season").cast(pl.Int64)
        plain = f.box_prior.filter(pl.col("season") == s).select(ids, *SIDES)
        # A build that leaves the season's box prior out gets ours; so does a pack on its own box prior (a height-free
        # one always is: the published prior reads height and position).
        ready = whole and not plain.is_empty() and not pack.own_prior
        if ready and not pack.amounts:
            return plain
        boxes = self._versions(regular, plays, keep=keep)
        plain = plain if ready else boxes["base"]
        amounts = dict(pack.amounts)
        if not amounts:
            return plain
        if not amounts.get("tracking") or f.tracking is None or f.hustle is None or pack.goal is None or not whole:
            amounts.pop("tracking", None)  # the season's totals say nothing of a day in the middle of it
        else:
            before = pack.priors if pack.own_prior else f.box_prior.filter(pl.col("season") < s)
            assert before is not None
            every = pl.concat([before.select(ids, *SIDES), plain], how="vertical_relaxed")
            tracked = tracking_box_prior(every, f.tracking, f.hustle, pack.goal, s)
            boxes["tracking"] = tracked.select("player_id", "season", *SIDES)
        return box_with_steps(plain, boxes, amounts)

    def _versions(self, regular: pl.DataFrame, plays: pl.DataFrame, *, keep: bool) -> dict[str, pl.DataFrame]:
        """Every version of the box prior, and the ones of next season's forecasts."""
        s, f, pack = self.pack.season, self.files, self.pack
        games = regular["game_id"].unique().to_list()
        logs, teams = (whole_ids(x).filter(pl.col("game_id").is_in(games)) for x in (f.player_logs, f.team_logs))
        rows = regular.drop_nulls(["points", *_OFF, *_DEF])
        last: dt.date = self.days.filter(pl.col("game_id").is_in(games))["day"].max()
        bio = self.ages.filter(pl.col("season") == s).join(
            f.static.select("player_id", "height_in", "position_num"), on="player_id", how="left"
        )
        features = {"window": box_prior_features(logs, teams, rows, bio, pad_poss=pack.pad_poss)}
        if not pack.combiners:
            return {"base": sides(apply_box_prior(features["window"], pack.models["base"]), s)}
        older = bio.with_columns(pl.col("age") + 1)
        known = last + dt.timedelta(days=1)
        extras = extra_features(self.games, self.mix, f.static, plays, s, known)
        for kind in ("line", "more"):
            inputs = self.inputs(kind)
            for suffix, day, year, who in (
                ("", known, s, bio),
                ("_next", dt.date.fromisoformat(pack.next_opening), s + 1, older),
            ):
                line = stat_line_on(self.adjusted, inputs, pack.combiners[kind], day, year, known=known)
                made = box_prior_features(logs, teams, rows, who, pad_poss=pack.pad_poss, line=line)
                features[f"{kind}{suffix}"] = with_extras(made, extras, s)
            if not keep:
                self._inputs.clear()
        out = {}
        for name, model in pack.models.items():
            out[name] = sides(apply_box_prior(features[READS[name]], model), s)
            if name in ("line", "line_more"):
                out[f"{name}_next"] = sides(apply_box_prior(features[f"{READS[name]}_next"], model), s)
        return out
