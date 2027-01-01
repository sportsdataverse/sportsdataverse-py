"""Player efficiency rating, win shares, Oliver ratings and Game Score from season box totals, for college.

Published formulas (Hollinger's PER; Oliver's offensive and defensive ratings; win shares from them), with 40-minute
games and the college season's own averages. They describe a season; none of them makes a prediction claim.
"""

from __future__ import annotations

import polars as pl

COUNTS = ("min", "pts", "fgm", "fga", "x3pm", "ftm", "fta", "orb", "drb", "ast", "tov", "stl", "blk", "pf")
GAME_MINUTES = 40.0
POINTS_PER_WIN = (
    0.32  #: of a game's average score, the pro constant; women's teams of 2025 averaged 18.0 shares for 16.5 wins
)


def box_metrics(players: pl.DataFrame, teams: pl.DataFrame, opponents: pl.DataFrame) -> pl.DataFrame:
    """One row per player with ``per``, ``ortg``, ``drtg``, ``ows``, ``dws``, ``ws``, ``ws_per_40`` and ``game_score``.

    Args:
        players: Season totals: ``team``, an id and :data:`COUNTS`.
        teams: The same totals by ``team``.
        opponents: The totals of each team's opponents, by ``team``.

    Returns:
        ``players`` with the metric columns added. Players without a minute are dropped.

    Example:
        ``box_metrics(players, teams, opponents).sort("ws", descending=True)``
    """
    t = teams.select("team", *[pl.col(c).cast(pl.Float64).alias(f"t_{c}") for c in COUNTS])
    o = opponents.select("team", *[pl.col(c).cast(pl.Float64).alias(f"o_{c}") for c in COUNTS])
    c = pl.col
    league = t.join(o, on="team").with_columns(
        _possessions("t", "o").alias("t_poss"), _possessions("o", "t").alias("o_poss")
    )
    league = league.with_columns(
        pace=GAME_MINUTES * (c("t_poss") + c("o_poss")) / (2 * (c("t_min") / 5)), games=c("t_min") / (5 * GAME_MINUTES)
    )
    lg = {k: float(league[f"t_{k}"].sum()) for k in COUNTS}
    lg_poss = float(league["t_poss"].sum())
    lg_pace = GAME_MINUTES * lg_poss / (lg["min"] / 5)
    lg_ppp, lg_ppg = lg["pts"] / lg_poss, lg["pts"] / float(league["games"].sum())

    factor = 2 / 3 - (0.5 * lg["ast"] / lg["fgm"]) / (2 * lg["fgm"] / lg["ftm"])
    vop = lg["pts"] / (lg["fga"] - lg["orb"] + lg["tov"] + 0.44 * lg["fta"])
    drb = lg["drb"] / (lg["orb"] + lg["drb"])
    x = players.with_columns(c(k).cast(pl.Float64) for k in COUNTS).filter(c("min") > 0).join(league, on="team")
    assisted = c("t_ast") / c("t_fgm")
    x = x.with_columns(
        raw=(
            c("x3pm")
            + 2 / 3 * c("ast")
            + (2 - factor * assisted) * c("fgm")
            + c("ftm") * 0.5 * (1 + (1 - assisted) + 2 / 3 * assisted)
            - vop * c("tov")
            - vop * drb * (c("fga") - c("fgm"))
            - vop * 0.44 * (0.44 + 0.56 * drb) * (c("fta") - c("ftm"))
            + vop * (1 - drb) * c("drb")
            + vop * drb * c("orb")
            + vop * c("stl")
            + vop * drb * c("blk")
            - c("pf") * (lg["ftm"] / lg["pf"] - 0.44 * lg["fta"] / lg["pf"] * vop)
        )
        / c("min")
        * lg_pace
        / c("pace")
    )
    average = float((x["raw"] * x["min"]).sum() / x["min"].sum())
    x = _oliver(x).with_columns(
        per=c("raw") * 15 / average,
        game_score=c("pts") + 0.4 * c("fgm") - 0.7 * c("fga") - 0.4 * (c("fta") - c("ftm")) + 0.7 * c("orb") + 0.3 * c("drb")
        + c("stl") + 0.7 * c("ast") + 0.7 * c("blk") - 0.4 * c("pf") - c("tov"),
    )  # fmt: skip
    per_win = POINTS_PER_WIN * lg_ppg * c("pace") / lg_pace
    x = x.with_columns(
        ows=(c("pprod") - 0.92 * lg_ppp * c("tot_poss")) / per_win,
        dws=c("min") / c("t_min") * c("o_poss") * (1.08 * lg_ppp - c("drtg") / 100) / per_win,
    )
    x = x.with_columns(ws=c("ows") + c("dws")).with_columns(ws_per_40=40 * c("ws") / c("min"))
    return x.select(*players.columns, "per", "ortg", "drtg", "ows", "dws", "ws", "ws_per_40", "game_score")


def _possessions(a: str, b: str) -> pl.Expr:
    """Basketball-Reference's possession estimate, averaged over the two sides."""

    def one(s: str, r: str) -> pl.Expr:
        c = lambda k: pl.col(f"{s}_{k}")  # noqa: E731
        d = lambda k: pl.col(f"{r}_{k}")  # noqa: E731
        return c("fga") + 0.4 * c("fta") - 1.07 * c("orb") / (c("orb") + d("drb")) * (c("fga") - c("fgm")) + c("tov")

    return 0.5 * (one(a, b) + one(b, a))


def _safe(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    return pl.when(b != 0).then(a / b).otherwise(0.0)


def _oliver(x: pl.DataFrame) -> pl.DataFrame:
    """Oliver's individual offensive and defensive ratings, points produced and possessions used."""
    c = pl.col
    share = c("min") / (c("t_min") / 5)
    q_ast = share * 1.14 * (c("t_ast") - c("ast")) / c("t_fgm") + (
        (c("t_ast") / c("t_min") * c("min") * 5 - c("ast")) / (c("t_fgm") / c("t_min") * c("min") * 5 - c("fgm"))
    ) * (1 - share)
    fg_part = c("fgm") * (1 - 0.5 * _safe(c("pts") - c("ftm"), 2 * c("fga")) * q_ast)
    ast_part = 0.5 * (c("t_pts") - c("t_ftm") - (c("pts") - c("ftm"))) / (2 * (c("t_fga") - c("fga"))) * c("ast")
    ft_part = (1 - (1 - _safe(c("ftm"), c("fta"))) ** 2) * 0.4 * c("fta")
    t_scoring = c("t_fgm") + (1 - (1 - c("t_ftm") / c("t_fta")) ** 2) * 0.4 * c("t_fta")
    t_orb = c("t_orb") / (c("t_orb") + c("o_drb"))
    t_play = t_scoring / (c("t_fga") + 0.4 * c("t_fta") + c("t_tov"))
    orb_weight = (1 - t_orb) * t_play / ((1 - t_orb) * t_play + t_orb * (1 - t_play))
    orb_part = c("orb") * orb_weight * t_play
    kept = 1 - c("t_orb") / t_scoring * orb_weight * t_play
    sc_poss = (fg_part + ast_part + ft_part) * kept + orb_part
    missed = (c("fga") - c("fgm")) * (1 - 1.07 * t_orb) + (1 - _safe(c("ftm"), c("fta"))) ** 2 * 0.4 * c("fta")
    produced_fg = 2 * (c("fgm") + 0.5 * c("x3pm")) * (1 - 0.5 * _safe(c("pts") - c("ftm"), 2 * c("fga")) * q_ast)
    others = (c("t_fgm") - c("fgm") + 0.5 * (c("t_x3pm") - c("x3pm"))) / (c("t_fgm") - c("fgm"))
    produced_ast = 2 * others * ast_part
    produced_orb = orb_part * c("t_pts") / t_scoring
    x = x.with_columns(
        tot_poss=sc_poss + missed + c("tov"), pprod=(produced_fg + produced_ast + c("ftm")) * kept + produced_orb
    )
    dor = c("o_orb") / (c("o_orb") + c("t_drb"))
    dfg = c("o_fgm") / c("o_fga")
    weight = dfg * (1 - dor) / (dfg * (1 - dor) + (1 - dfg) * dor)
    stops = c("stl") + c("blk") * weight * (1 - 1.07 * dor) + c("drb") * (1 - weight)
    stops2 = (
        (c("o_fga") - c("o_fgm") - c("t_blk")) / c("t_min") * weight * (1 - 1.07 * dor)
        + (c("o_tov") - c("t_stl")) / c("t_min")
    ) * c("min") + c("pf") / c("t_pf") * 0.4 * c("o_fta") * (1 - c("o_ftm") / c("o_fta")) ** 2
    stop_rate = (stops + stops2) * c("t_min") / (c("o_poss") * c("min"))
    team_def = 100 * c("o_pts") / c("o_poss")
    per_score = c("o_pts") / (c("o_fgm") + (1 - (1 - c("o_ftm") / c("o_fta")) ** 2) * 0.4 * c("o_fta"))
    return x.with_columns(
        ortg=100 * _safe(c("pprod"), c("tot_poss")),
        drtg=team_def + 0.2 * (100 * per_score * (1 - stop_rate) - team_def),
    )


def season_totals(box: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Player, team and opponent season totals from a published ``player_box`` season, for :func:`box_metrics`.

    Example:
        ``box_metrics(*season_totals(load_ncaa_wbb_player_box([2025])))``
    """
    names = {"mins": "min", "tpm": "x3pm"}
    b = box.rename(names).with_columns(pl.col(c).fill_null(0.0) for c in COUNTS)
    b = b.with_columns(other=pl.when(pl.col("team") == pl.col("home")).then("away").otherwise("home"))
    sums = [pl.col(c).sum() for c in COUNTS]
    players = b.group_by("team", "player_id", "clean_name").agg(*sums)
    return players, b.group_by("team").agg(*sums), b.group_by(pl.col("other").alias("team")).agg(*sums)
