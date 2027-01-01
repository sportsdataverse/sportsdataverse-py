"""A player's role and the schedule, for the combined box stat forecasts. NBA only and off by default.

:mod:`~sportsdataverse.nba.nba_stat_combine` forecasts each box stat from a player's own history of it. Two things
are added here. Where his shots come from says what kind of player he is, and a rookie center with three games
should be pulled toward centers who shoot like him rather than toward the league. And a game at home, without rest
or against a team that gives up rebounds isn't the same evidence as any other.

1. :func:`shot_mix_games` -- per player-game: home court, rest, travel, opponent, and where his shots came from.
2. :func:`schedule_adjusted_games` -- the games table with home court, rest, travel and the opponent taken out.
3. :class:`RoleInputs` -- :class:`~sportsdataverse.nba.nba_stat_combine.CombineInputs` with what the role says to
   expect, the player's form against that, and his free throws. ``fit_stat_combiner`` and ``combined_stat_line``
   take it as they are.
4. :func:`shot_mix_features` -- the same shares over a window, as more columns for the box prior.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
from collections.abc import Mapping

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_stat_combine import FIRST_SEASON, NBA_STAT_DECAY, NBA_STAT_KALMAN, CombineInputs
from sportsdataverse.nba.nba_stat_memory import STAT_EXPOSURE, GameSequence, StatMemory, stat_state

#: Counts per player-game that describe a role: shots by place and kind, free throws and the box counts beside them.
SHOT_MIX_COUNTS: list[str] = [
    *("shots", "threes", "rim", "short_mid", "long_mid", "putbacks", "hooks", "corner_threes"),
    *("made_twos", "assisted_twos", "made_threes", "assisted_threes"),
    *("ftm", "fta", "fga", "ast", "oreb", "dreb", "tov", "blk"),
]

#: Each share: what is counted, out of what, and how much of the listed position's average is mixed in. A priori.
_SHARES: dict[str, tuple[dict[str, float], dict[str, float], float]] = {
    "share_threes": ({"threes": 1.0}, {"shots": 1.0}, 80.0),
    "share_rim": ({"rim": 1.0}, {"shots": 1.0}, 80.0),
    "share_short_mid": ({"short_mid": 1.0}, {"shots": 1.0}, 80.0),
    "share_long_mid": ({"long_mid": 1.0}, {"shots": 1.0}, 80.0),
    "share_putbacks": ({"putbacks": 1.0}, {"shots": 1.0}, 80.0),
    "share_hooks": ({"hooks": 1.0}, {"shots": 1.0}, 80.0),
    "share_corner_threes": ({"corner_threes": 1.0}, {"threes": 1.0}, 60.0),
    "share_assisted_twos": ({"assisted_twos": 1.0}, {"made_twos": 1.0}, 40.0),
    "share_assisted_threes": ({"assisted_threes": 1.0}, {"made_threes": 1.0}, 40.0),
    "free_throw_rate": ({"fta": 1.0}, {"fga": 1.0}, 80.0),
    "pass_share": ({"ast": 1.0}, {"ast": 1.0, "fga": 1.0}, 100.0),
    "offensive_rebound_share": ({"oreb": 1.0}, {"oreb": 1.0, "dreb": 1.0}, 60.0),
    "usage": ({"fga": 1.0, "fta": 0.44, "tov": 1.0}, {"off_poss": 1.0}, 300.0),
    "block_rate": ({"blk": 1.0}, {"off_poss": 1.0}, 600.0),
}

#: Columns of :func:`shot_mix_features`, to append to ``BOX_PRIOR_FEATURES``. The box line has threes and blocks already.
SHOT_MIX_FEATURES: list[str] = [c for c in _SHARES if c not in ("share_threes", "block_rate")]

#: Days after which a game counts half in the running shot mix. A priori.
SHOT_MIX_HALF_LIFE: float = 365.0

#: Player-games of an average opponent mixed into what an opponent has allowed so far, per stat. Chosen from a grid on
#: the seasons through 2002-03, where 100 was the lowest tried.
OPPONENT_PAD: dict[str, float] = {
    **dict.fromkeys(STAT_EXPOSURE, 100.0),
    "oreb": 300.0,
    "stl": 300.0,
    "fg3_pct": 1000.0,
    "mpg": 10000.0,
}

#: How many times more a player's own form is padded when it is measured against his role instead of the league.
ROLE_PADS: tuple[float, ...] = (1.0, 2.0, 4.0, 8.0, 16.0, 32.0)

#: What each schedule column is on average, in thousands of km for travel. A game without one counts as average.
_SCHEDULE: dict[str, float] = {
    "home": 0.5,
    "back_to_back": 0.2,
    "opponent_back_to_back": 0.2,
    "travel": 0.9,
    "opponent_travel": 0.9,
}

_ROLE_RIDGE = 0.003
_CHUNK = 50000
_COLUMNS = [*SHOT_MIX_COUNTS, "off_poss"]
_FREE_THROWS = StatMemory("kalman", 25.0, drift=5.502e-07, season=8.618e-05, team=1.938e-07)


def _game_id() -> pl.Expr:
    return pl.col("game_id").cast(pl.Utf8).str.zfill(10)


def shot_mix_games(
    plays: pl.DataFrame, player_logs: pl.DataFrame, *, travel: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Home court, rest, travel, opponent and shot places of every player-game.

    Args:
        plays: Play-by-play rows with ``game_id``, ``person_id``, ``is_field_goal``, ``is_made_shot``, ``shot_value``,
            ``shot_distance``, ``y_legacy``, ``is_assisted``, ``is_putback``, ``is_tip`` and ``sub_type``
            (:func:`~sportsdataverse.nba.nba_loaders_extra.load_nba_stats_pbp`).
        player_logs: Player game logs of the same games: ``game_id``, ``game_date``, ``matchup``, ``player_id``,
            ``team_id`` and the box counts. Rest is read from the games given, so give whole seasons.
        travel: One row per team and game with ``game_id``, ``team_id`` (NBA ids) and ``travel_km``, the distance from
            the team's game before: :func:`~sportsdataverse.nba.nba_rest_travel.team_game_rest_travel` from 2017-18 on.
            Without it, or for a game it lacks, travel is null.

    Returns:
        One row per row of ``player_logs``: ``player_id`` (Int64), ``game_id`` (Utf8), ``opponent_id`` (Int64),
        ``home``, ``back_to_back``, ``opponent_back_to_back``, ``travel`` and ``opponent_travel`` (thousands of km) and
        :data:`SHOT_MIX_COUNTS` (Float64).

    Example:
        A season's games::

            mix = shot_mix_games(load_nba_stats_pbp([2025]), logs)
    """

    def yes(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Boolean).fill_null(False)

    three, far = pl.col("shot_value") == 3, pl.col("shot_distance").cast(pl.Float64)
    counts = {
        "shots": pl.lit(True),
        "threes": three,
        "rim": ~three & (far <= 4),
        "short_mid": ~three & (far > 4) & (far <= 14),
        "long_mid": ~three & (far > 14),
        "putbacks": yes("is_putback") | yes("is_tip"),
        "hooks": pl.col("sub_type").str.to_lowercase().str.contains("hook", literal=True),
        "corner_threes": three & (pl.col("y_legacy") < 92.5),
        "made_twos": yes("is_made_shot") & ~three,
        "assisted_twos": yes("is_assisted") & ~three,
        "made_threes": yes("is_made_shot") & three,
        "assisted_threes": yes("is_assisted") & three,
    }
    shots = (
        plays.filter(yes("is_field_goal") & (pl.col("person_id") > 0))
        .select(_game_id(), pl.col("person_id").cast(pl.Int64).alias("player_id"), **counts)
        .group_by("game_id", "player_id")
        .agg(pl.col(list(counts)).sum().cast(pl.Float64))
    )
    box = [c for c in SHOT_MIX_COUNTS if c not in counts]
    logs = player_logs.select(
        _game_id(),
        pl.col("player_id", "team_id").cast(pl.Int64),
        pl.col("matchup").str.contains(" vs. ", literal=True).cast(pl.Float64).alias("home"),
        pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date().alias("day"),
        pl.col(box).cast(pl.Float64),
    )
    teams = (
        logs.select("game_id", "team_id", "home", "day")
        .unique(["game_id", "team_id"])
        .sort("team_id", "day")
        .with_columns(
            back_to_back=((pl.col("day") - pl.col("day").shift(1).over("team_id")).dt.total_days() == 1)
            .fill_null(False)
            .cast(pl.Float64)
        )
    )
    if travel is None:
        teams = teams.with_columns(travel=pl.lit(None, pl.Float64))
    else:
        trips = travel.select(_game_id(), pl.col("team_id").cast(pl.Int64), travel=pl.col("travel_km") / 1000.0)
        teams = teams.join(trips, on=["game_id", "team_id"], how="left", validate="1:1")
    other = teams.select(
        "game_id", opponent_id="team_id", opponent_back_to_back="back_to_back", opponent_travel="travel"
    )
    teams = (
        teams.join(other, on="game_id")
        .filter(pl.col("opponent_id") != pl.col("team_id"))
        .select("game_id", "team_id", "opponent_id", *(c for c in _SCHEDULE if c != "home"))
    )
    return (
        logs.join(teams, on=["game_id", "team_id"], how="left", maintain_order="left", validate="m:1")
        .join(shots, on=["game_id", "player_id"], how="left", maintain_order="left")
        .with_columns(pl.col(SHOT_MIX_COUNTS).fill_null(0.0))
        .select("player_id", "game_id", "opponent_id", *_SCHEDULE, *SHOT_MIX_COUNTS)
    )


def _aligned(games: pl.DataFrame, mix: pl.DataFrame) -> pl.DataFrame:
    """The rows of ``mix`` in the order of ``games``, null where a game has none."""
    return games.select("player_id", _game_id()).join(
        mix, on=["player_id", "game_id"], how="left", maintain_order="left", validate="m:1"
    )


def _earlier_days(x: np.ndarray, n: np.ndarray, key: pl.Series, day: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Sums of ``x`` and ``n`` over the same key's rows on earlier days."""
    rows = pl.DataFrame({"key": key, "day": day, "x": x, "n": n})
    so_far = (
        rows.group_by("key", "day")
        .agg(pl.col("x", "n").sum())
        .sort("key", "day")
        .with_columns((pl.col(c).cum_sum().over("key") - pl.col(c)).alias(f"{c}_before") for c in ("x", "n"))
    )
    at = rows.select("key", "day").join(so_far, on=["key", "day"], how="left", maintain_order="left", nulls_equal=True)
    return at["x_before"].to_numpy(), at["n_before"].to_numpy()


def _only_kalman(memories: Mapping[str, StatMemory]) -> None:
    """A decaying average's padding grows with time, so its state alone doesn't give the rate the code here reads."""
    other = sorted(s for s, m in memories.items() if m.form != "kalman")
    if other:
        raise ValueError(f"kalman needs a Kalman filter for every stat; {other} have another form")


def schedule_adjusted_games(
    games: pl.DataFrame,
    mix: pl.DataFrame,
    *,
    kalman: Mapping[str, StatMemory] = NBA_STAT_KALMAN,
    opponent_pad: Mapping[str, float] = OPPONENT_PAD,
    warm_up: int = 4,
) -> pl.DataFrame:
    """The games table with home court, both teams' rest and travel, and the opponent taken out of every total.

    Each game is compared with what the player's earlier games said to expect. What is left is explained by home
    court, back-to-backs and travel, with effects from earlier seasons, and by the opponent, with what it allowed on
    earlier days of the season. Both are taken out, and once more with the cleaned totals as the history.

    Args:
        games: :func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` output.
        mix: :func:`shot_mix_games` of the same games. A game it lacks is left as it is.
        kalman: The filter per stat, for what a player's history says. ``kalman`` memories only, not decaying averages.
        opponent_pad: :data:`OPPONENT_PAD`, in player-games of the average exposure over ``games``.
        warm_up: The first seasons of the table share one set of effects, because they have no earlier ones.

    Returns:
        ``games`` with new ``{stat}_x``.

    Raises:
        ValueError: If ``kalman`` holds a decaying average.

    Example:
        Before the combiner::

            inputs = RoleInputs(schedule_adjusted_games(games, mix), bio, mix, season=2026)
    """
    _only_kalman(kalman)
    seq = GameSequence(games)
    at = _aligned(games, mix)
    design = np.column_stack([at[c].fill_null(usual).to_numpy() - usual for c, usual in _SCHEDULE.items()])
    key = at.select(pl.struct("opponent_id", season=pl.Series(seq.season)).rank("dense").alias("key"))["key"]
    known = at["opponent_id"].is_not_null().to_numpy()
    again = np.r_[False, seq.pid[1:] == seq.pid[:-1]] if seq.pid.size else np.zeros(0, dtype=bool)
    seasons = np.unique(seq.season)
    new = {}
    for s in STAT_EXPOSURE:
        x, n = (games[f"{s}_{k}"].to_numpy().astype(np.float64) for k in "xn")
        pad = opponent_pad[s] * (float(n[n > 0].mean()) if (n > 0).any() else 1.0)
        clean = x.copy()
        for _ in range(2):
            sx, sn = stat_state(seq, clean, n, kalman[s])
            rate = np.divide(sx, sn, out=np.zeros(len(sx)), where=sn > 0)
            miss = x - n * np.where(again, np.r_[0.0, rate[:-1]], 0.0) if len(x) else x
            effect = np.zeros(len(x))
            for i, y in enumerate(seasons):
                rows = seq.season == y
                learn = again & (n > 0) & (seq.season < y if i >= warm_up else seq.season <= seasons[:warm_up][-1])
                left = (design[learn] * n[learn][:, None]).T @ design[learn]
                effect[rows] = design[rows] @ (np.linalg.pinv(left) @ (design[learn].T @ miss[learn]))
            allowed, seen = _earlier_days(
                np.where(again & known, miss - n * effect, 0.0), np.where(again & known, n, 0.0), key, seq.day
            )
            clean = x - n * (effect + np.where(known, allowed / (seen + pad), 0.0))
        new[f"{s}_x"] = clean
    return games.with_columns(pl.Series(c, v) for c, v in new.items())


def _share_matrix(totals: np.ndarray, pad_to: np.ndarray, league: np.ndarray, names: list[str]) -> np.ndarray:
    """Shares of ``totals``, each padded with the share in ``pad_to`` and less the share in ``league``."""
    column = {c: i for i, c in enumerate(_COLUMNS)}

    def total(source: np.ndarray, of: Mapping[str, float]) -> np.ndarray:
        sums: np.ndarray = np.asarray(sum(k * source[:, column[c]] for c, k in of.items()), dtype=np.float64)
        return sums

    out = []
    for name in names:
        part, whole, pad = _SHARES[name]
        usual = total(pad_to, part) / np.maximum(total(pad_to, whole), 1.0)
        share = (total(totals, part) + pad * usual) / (total(totals, whole) + pad)
        out.append(share - total(league, part) / np.maximum(total(league, whole), 1.0))
    shares: np.ndarray = np.column_stack(out)
    return shares


def _quadratic(x: np.ndarray) -> np.ndarray:
    i, j = np.triu_indices(x.shape[1])
    columns: np.ndarray = np.column_stack([np.ones(len(x)), x, x[:, i] * x[:, j]])
    return columns


class RoleInputs(CombineInputs):
    """What a combiner reads, with a player's role beside his own history.

    The role is where his shots come from, what he does besides shooting, his height and his listed position, over the
    past year. A regression on the seasons before ``season`` says what players like that do in each stat. His own form
    is then also followed as the distance from that, so a player with few games is pulled toward his role.

    Five columns are added to each stat's features: the free throw rate, years under 27 and over 29, what the role says,
    and the role plus the player's form against it.

    Args:
        games: :func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` output, or
            :func:`schedule_adjusted_games` of it.
        bio: One row per player and season with ``player_id``, ``season``, ``age``, ``height_in`` and ``position_num``
            (1 to 5).
        mix: :func:`shot_mix_games` of the same games.
        season: The roles are learned from the seasons before this one. A combiner can be fitted for it or a later one.
        first: The first season roles are learned from.
        decay: The decaying average per stat.
        kalman: The Kalman filter per stat, not a decaying average.

    Raises:
        ValueError: If no season before ``season`` can be learned from, or ``kalman`` holds another form.

    Example:
        A line with roles::

            inputs = RoleInputs(schedule_adjusted_games(games, mix), bio, mix, season=2026)
            line = combined_stat_line(inputs, fit_stat_combiner(inputs, 2026), dt.date(2026, 1, 15), 2026)
    """

    def __init__(
        self,
        games: pl.DataFrame,
        bio: pl.DataFrame,
        mix: pl.DataFrame,
        *,
        season: int,
        first: int = FIRST_SEASON - 2,
        decay: Mapping[str, StatMemory] = NBA_STAT_DECAY,
        kalman: Mapping[str, StatMemory] = NBA_STAT_KALMAN,
    ) -> None:
        _only_kalman(kalman)
        super().__init__(games, bio, decay=decay, kalman=kalman)
        self.learned_before = season
        seq = self.seq
        counts = _aligned(games, mix).select(pl.col(SHOT_MIX_COUNTS).cast(pl.Float64).fill_null(0.0)).to_numpy()
        totals = np.column_stack([counts, games["pts_n"].to_numpy()])
        fade = StatMemory("decay", 0.0, half_life=SHOT_MIX_HALF_LIFE)
        zero = np.zeros(len(totals))
        self._mix = np.column_stack([stat_state(seq, c, zero, fade)[0] for c in totals.T])
        facts = ["position_num", "height_in"]
        known = (
            bio.select(pl.col("player_id", "season").cast(pl.Int64), pl.col(facts).cast(pl.Float64))
            .sort("season")
            .with_columns(pl.col(facts).forward_fill().over("player_id"))
        )
        body = (  # as of each game's season, never a later one
            pl.DataFrame({"i": np.arange(seq.pid.size), "player_id": seq.pid, "season": seq.season})
            .with_columns(pl.col("player_id", "season").cast(pl.Int64))
            .sort("season")
            .join_asof(known, on="season", by="player_id", strategy="backward", check_sortedness=False)
            .sort("i")
        )
        self._listed = body["position_num"].fill_null(3.0).to_numpy()
        self._height = body["height_in"].fill_null(79.0).to_numpy()
        self._position = np.clip(np.round(self._listed), 1, 5).astype(np.int64) - 1
        self._years = np.unique(seq.season)
        self._usual = np.zeros((len(self._years), 5, totals.shape[1]))
        np.add.at(self._usual, (np.searchsorted(self._years, seq.season), self._position), totals)
        made, tried = (totals[:, _COLUMNS.index(c)] for c in ("ftm", "fta"))
        early = seq.season < season
        league = made[early].sum() / max(tried[early].sum(), 1.0)
        self._free_throws = stat_state(seq, made - league * tried, tried, _FREE_THROWS)
        self._learn_roles(first, season, kalman)

    def _role(
        self, rows: np.ndarray, day: np.ndarray, season: np.ndarray, *, entry: np.ndarray | None = None
    ) -> np.ndarray:
        """The role at ``day`` from ``rows``; players at ``entry`` have no game yet and get their position's."""
        keep = 0.5 ** ((day - self.seq.day[rows]) / SHOT_MIX_HALF_LIFE)
        if entry is not None:
            keep = np.where(entry, 0.0, keep)
        before = np.maximum(np.searchsorted(self._years, season) - 1, 0)
        usual = self._usual[before, self._position[rows]]
        league = self._usual.sum(axis=1)[before]
        shares = _share_matrix(self._mix[rows] * keep[:, None], usual, league, list(_SHARES))
        role: np.ndarray = np.column_stack([shares, (self._height[rows] - 79.0) / 3.5, self._listed[rows] - 3.0])
        return role

    def _expected(self, role: np.ndarray, coef: np.ndarray) -> np.ndarray:
        parts = [_quadratic(role[i : i + _CHUNK]) @ coef for i in range(0, max(len(role), 1), _CHUNK)]
        expected: np.ndarray = np.concatenate(parts)
        return expected

    def _learn_roles(self, first: int, season: int, kalman: Mapping[str, StatMemory]) -> None:
        seq = self.seq
        every = np.arange(seq.pid.size)
        again = np.r_[False, seq.pid[1:] == seq.pid[:-1]] if seq.pid.size else np.zeros(0, dtype=bool)
        learn = np.flatnonzero(again & (seq.season >= first) & (seq.season < season))
        if not learn.size:
            raise ValueError(f"no games from {first} to the season before {season} to learn roles from")
        role = self._role(np.where(again, every - 1, every), seq.day, seq.season, entry=~again)
        pairs = np.triu_indices(role.shape[1])
        size = 1 + role.shape[1] + len(pairs[0])
        # the rows are the same for stats with the same exposure, so their sums are taken once
        left: dict[str, np.ndarray] = {}
        self._coef: dict[str, np.ndarray] = {}
        self._against: dict[str, tuple[np.ndarray, np.ndarray]] = {}
        for s, (_, exposure) in STAT_EXPOSURE.items():
            n, x = self._n[s], self._x[s]
            right, system = np.zeros(size), np.zeros((size, size))
            for i in range(0, len(learn), _CHUNK):
                rows = learn[i : i + _CHUNK]
                q = _quadratic(role[rows])
                right += q.T @ x[rows]
                if exposure not in left:
                    system += (q * n[rows][:, None]).T @ q
            system = left.setdefault(exposure, system)
            penalty = _ROLE_RIDGE * np.diag(system).copy()
            penalty[0] = 0.0
            coef = np.linalg.lstsq(system + np.diag(penalty), right, rcond=None)[0]
            expected = self._expected(role, coef)
            best = np.inf
            for more in ROLE_PADS:
                state = stat_state(seq, x - n * expected, n, dataclasses.replace(kalman[s], pad=kalman[s].pad * more))
                rate = (state[0] / np.maximum(state[1], 1e-9))[learn - 1] + expected[learn]
                some = n[learn] > 0
                error = float(
                    (n[learn] * (np.divide(x[learn], n[learn], out=rate.copy(), where=some) - rate) ** 2).sum()
                )
                if error < best:
                    best, self._against[s] = error, state
            self._coef[s] = coef

    def features(self, rows: np.ndarray, day: np.ndarray | int, season: np.ndarray | int) -> dict[str, np.ndarray]:
        """Each stat's feature matrix at ``day``: :meth:`CombineInputs.features` and the five columns of the role."""
        out: dict[str, np.ndarray] = super().features(rows, day, season)
        days, seasons = np.broadcast_to(np.asarray(day), rows.shape), np.broadcast_to(np.asarray(season), rows.shape)
        role = self._role(rows, days, seasons)
        born, _ = self._person(rows, seasons)
        age = seasons - born
        made = self._free_throws[0][rows] / self._free_throws[1][rows]
        for s, x in out.items():
            expected = self._expected(role, self._coef[s])
            own = self._against[s][0][rows] / np.maximum(self._against[s][1][rows], 1e-9)
            out[s] = np.column_stack(
                [x, made, np.maximum(27 - age, 0), np.maximum(age - 29, 0), expected, expected + own]
            )
        return out


def shot_mix_features(
    games: pl.DataFrame, mix: pl.DataFrame, bio: pl.DataFrame, *, as_of: dt.date | None = None, days: int = 365
) -> pl.DataFrame:
    """Where each player's shots came from over a window, for the box prior.

    Args:
        games: :func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` output.
        mix: :func:`shot_mix_games` of the same games.
        bio: ``player_id`` and ``position_num``, one row per player.
        as_of: Only games in the ``days`` before this date count. Default every game of ``games``, so give one season.
        days: Length of that window.

    Returns:
        ``player_id`` and :data:`SHOT_MIX_FEATURES`, each padded with the listed position's share and centered on the
        league.

    Example:
        A box prior that reads them::

            from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FEATURES, apply_box_prior, train_box_prior
            by_season = [
                shot_mix_features(games.filter(pl.col("season") == y), mix, bio).with_columns(season=pl.lit(y, pl.Int64))
                for y in panel["season"].unique()
            ]
            panel = panel.join(pl.concat(by_season), on=["player_id", "season"])
            model = train_box_prior(panel, season=2026, features=[*BOX_PRIOR_FEATURES, *SHOT_MIX_FEATURES])
            features = features.join(shot_mix_features(games, mix, bio, as_of=dt.date(2026, 1, 15)), on="player_id")
            prior = apply_box_prior(features, model)
    """
    if as_of is not None:
        games = games.filter((pl.col("game_date") < as_of) & (pl.col("game_date") >= as_of - dt.timedelta(days=days)))
    rows = games.select("player_id", _game_id(), off_poss="pts_n").join(mix, on=["player_id", "game_id"], how="left")
    rows = rows.group_by("player_id").agg(pl.col(_COLUMNS).cast(pl.Float64).sum()).sort("player_id")
    at = rows.join(
        bio.select(pl.col("player_id").cast(pl.Int64), "position_num"),
        on="player_id",
        how="left",
        maintain_order="left",
        validate="1:1",
    )
    position = (
        np.clip(np.round(at["position_num"].cast(pl.Float64).fill_null(3.0).to_numpy()), 1, 5).astype(np.int64) - 1
    )
    totals = at.select(_COLUMNS).to_numpy()
    usual = np.zeros((5, totals.shape[1]))
    np.add.at(usual, position, totals)
    shares = _share_matrix(totals, usual[position], np.zeros_like(totals), SHOT_MIX_FEATURES)
    weight = totals[:, -1]
    shares -= weight @ shares / max(weight.sum(), 1.0)
    return pl.DataFrame({"player_id": rows["player_id"], **{c: shares[:, i] for i, c in enumerate(SHOT_MIX_FEATURES)}})
