"""One season of stats.ncaa.org releases as arrays, for the remodeled college ratings.

:func:`season_arrays` takes what ``cbb_blended_rating`` already builds (stints that know their game, box rows, people)
and adds three things the remodel uses: whether the game was on a neutral court, every three-point attempt with the
shooter's make chance from his other games, and each player's height. Its seasons are built with the links of
``link_player_careers``, so a person keeps one id across seasons and schools.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import TypeAlias

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating.data import Season

Array: TypeAlias = np.ndarray
Ints: TypeAlias = np.ndarray
Flags: TypeAlias = np.ndarray

#: Attempts at the league's rate mixed into a shooter's own three-point rate.
THREE_PAD = 300.0


@dataclass
class Stints:
    """One season. Players and teams are positions in ``people`` and ``teams``; stint arrays share one row order."""

    season: int
    people: np.ndarray  #: person ids, sorted; the same person keeps his id across seasons
    team: Ints
    teams: list[str]
    freshman: Flags
    height: Array  #: z score within the season, 0 when unknown
    height_feb: Array  #: the same against those who had played by February 1
    seen: Flags  #: played by February 1
    off: Ints  #: stints x 5
    dfn: Ints
    off_team: Ints
    def_team: Ints
    side: Array  #: +1 when the home team has the ball, -1 when the road team has
    edge: Array  #: ``side``, and 0 on a neutral court
    n: Array  #: possessions
    pts: Array
    threes: Array  #: three-pointers made
    chance_feb: Array  #: three-pointers the shooters' other games through February 1 would have made
    chance_all: Array  #: the same from all their other games of the season
    early: Flags  #: played through February 1
    game: Ints
    floor: Ints  #: one number per ten players on the floor in a game, both ends together
    box: pl.DataFrame


def cutoff(season: int) -> date:
    """Ratings in progress are tested as of February 1."""
    return date(season, 2, 1)


def three_point_chances(threes: pl.DataFrame, pad: float = THREE_PAD) -> pl.DataFrame:
    """Made threes and the shooters' chances, added up per possession.

    Args:
        threes: one row per attempt of every season: ``season, contest_id, poss_num, person_id, game_date,
            made``.
            A missing ``person_id`` is an unknown shooter, who gets the league's rate.
        pad: attempts at the league's rate mixed in.

    Returns:
        ``season, contest_id, poss_num, threes, chance_feb, chance_all``. A chance never uses the game it is for. It
        reads the shooter's earlier seasons and this season's other games: through February 1 for ``chance_feb``
        (nothing later can leak into a rating as of that day), all of them for ``chance_all``.
    """
    early = pl.col("game_date") <= pl.date(pl.col("season"), 2, 1)
    made = pl.col("made").cast(pl.Float64)
    rows = threes.with_columns(early.alias("early"), made.alias("made")).with_columns(
        pl.col("made").mean().over("season").alias("level_all"),
        pl.col("made").filter(pl.col("early")).mean().over("season").alias("level_feb"),
    )
    out = rows
    for name in ("feb", "all"):
        use = pl.col("early") if name == "feb" else pl.lit(True)
        over = pl.col("made") - pl.col(f"level_{name}")
        #: Earlier seasons always count whole, each against its own season's level.
        game = (
            rows.filter(pl.col("person_id").is_not_null())
            .group_by("person_id", "season", "contest_id")
            .agg(
                over.filter(use).sum().alias("g_over"),
                use.cast(pl.Float64).sum().alias("g_n") if name == "feb" else pl.len().cast(pl.Float64).alias("g_n"),
                (pl.col("made") - pl.col("level_all")).sum().alias("w_over"),
                pl.len().cast(pl.Float64).alias("w_n"),
            )
        )
        season = (
            game.group_by("person_id", "season")
            .agg(pl.col("g_over", "g_n", "w_over", "w_n").sum().name.prefix("s_"))
            .sort("person_id", "season")
            .with_columns(
                (pl.col("s_w_over").cum_sum().over("person_id") - pl.col("s_w_over")).alias("p_over"),
                (pl.col("s_w_n").cum_sum().over("person_id") - pl.col("s_w_n")).alias("p_n"),
            )
        )
        rate = game.join(season, on=["person_id", "season"]).select(
            "person_id",
            "season",
            "contest_id",
            (
                (pl.col("p_over") + pl.col("s_g_over") - pl.col("g_over"))
                / (pl.col("p_n") + pl.col("s_g_n") - pl.col("g_n") + pad)
            ).alias(f"own_{name}"),
        )
        out = out.join(rate, on=["person_id", "season", "contest_id"], how="left").with_columns(
            (pl.col(f"level_{name}") + pl.col(f"own_{name}").fill_null(0.0)).alias(f"chance_{name}")
        )
    return out.group_by("season", "contest_id", "poss_num").agg(
        pl.col("made").sum().alias("threes"), pl.col("chance_feb").sum(), pl.col("chance_all").sum()
    )


def _heights(inches: Array, among: Flags) -> Array:
    """Heights as z scores against the players ``among``, 0 when unknown."""
    known = inches[among & np.isfinite(inches)]
    spread = float(known.std()) if len(known) else 0.0
    out: Array = np.nan_to_num((inches - known.mean()) / spread) if spread > 0 else np.zeros(len(inches))
    return out


def season_arrays(
    season: Season,
    *,
    heights: pl.DataFrame,
    neutral: pl.DataFrame,
    chances: pl.DataFrame,
) -> Stints:
    """Turn a :class:`Season` built with ``keep_possessions=True`` into :class:`Stints`.

    Args:
        season: the season.
        heights: ``person_id, inches``.
        neutral: ``contest_id, neutral``. A game missing here counts as a home game.
        chances: :func:`three_point_chances` rows of this season.
    """
    people = season.people.join(
        heights.unique("person_id", keep="first", maintain_order=True), on="person_id", how="left"
    ).sort("person_id")
    st = (
        season.stints.with_row_index("row")
        .join(neutral.unique("contest_id"), on="contest_id", how="left")
        .with_columns(pl.col("neutral").fill_null(False))
        .sort("row")
    )
    shots = (
        st.select("row", "contest_id", pl.col("poss_nums").alias("poss_num"))
        .explode("poss_num", empty_as_null=False)
        .join(chances, on=["contest_id", "poss_num"], how="left")
        .group_by("row")
        .agg(pl.col("threes", "chance_feb", "chance_all").fill_null(0.0).sum())
        .sort("row")
    )
    if shots.height != st.height:
        raise ValueError(f"{season.season}: {st.height} stints but shots for {shots.height}")
    names = people["person_id"].to_list()
    at = {p: i for i, p in enumerate(names)}
    teams = sorted(set(people["team"]) | set(st["off_team"]) | set(st["def_team"]))
    team_at = {t: i for i, t in enumerate(teams)}

    def five(column: str) -> Ints:
        flat = st[column].explode(empty_as_null=False).to_list()
        return np.fromiter((at[p] for p in flat), np.int64, len(flat)).reshape(-1, 5)

    inches = people["inches"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    off, dfn = five("off_ids"), five("def_ids")
    early = (st["game_date"] <= cutoff(season.season)).to_numpy()
    boxed = season.box.filter((pl.col("game_date") <= cutoff(season.season)) & (pl.col("minutes") > 0))["person_id"]
    seen = np.isin(names, boxed.drop_nulls().unique().to_list())
    seen[np.r_[off[early].ravel(), dfn[early].ravel()]] = True
    side = np.where(st["is_home_offense"].to_numpy(), 1.0, -1.0)
    return Stints(
        season=season.season,
        people=np.array(names),
        team=np.array([team_at[t] for t in people["team"]], dtype=np.int64),
        teams=teams,
        freshman=people["freshman"].to_numpy().astype(bool),
        height=_heights(inches, np.ones(len(inches), dtype=bool)),
        height_feb=_heights(inches, seen),
        seen=seen,
        off=off,
        dfn=dfn,
        off_team=np.array([team_at[t] for t in st["off_team"]], dtype=np.int64),
        def_team=np.array([team_at[t] for t in st["def_team"]], dtype=np.int64),
        side=side,
        edge=np.where(st["neutral"].to_numpy(), 0.0, side),
        n=st["n_poss"].to_numpy().astype(np.float64),
        pts=st["pts"].to_numpy().astype(np.float64),
        threes=shots["threes"].to_numpy().astype(np.float64),
        chance_feb=shots["chance_feb"].to_numpy().astype(np.float64),
        chance_all=shots["chance_all"].to_numpy().astype(np.float64),
        early=early,
        game=st["contest_id"].rank("dense").to_numpy().astype(np.int64) - 1,
        floor=st["floor"].to_numpy().astype(np.int64),
        box=season.box,
    )
