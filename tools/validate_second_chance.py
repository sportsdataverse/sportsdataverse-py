"""Score the second-chance stats against their pre-registered validation gates (identities I1-I7, bands below).

One league-season per run: the internal identities I1-I7 (all four leagues), the NBA / WNBA team and player
``sc_pts`` against stats.nba.com's misc measure (``pts_2_nd_chance``), and the diagnostics D2. Reads the season's
pbp / team box / player box from ``--data-dir`` (``{league}_pbp_{season}.parquet``, ``{league}_team_boxscore_...``,
``{league}_player_boxscore_...``) or the loaders, and the stats and crosswalk assets through the loaders. Writes one
JSON report. The bands are the spec's; nothing here tunes them.

    uv run python tools/validate_second_chance.py --league wnba --season 2024 --data-dir DIR --out out.json
"""

from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path

import polars as pl

from sportsdataverse.basketball.espn_order_repairs import _sort_in_play_order
from sportsdataverse.nba.nba_game_page import shot_coordinates
from sportsdataverse.nba.nba_game_splits import team_game_splits
from sportsdataverse.nba.nba_game_story import _games as _story_games
from sportsdataverse.nba.nba_second_chance import _games as _sc_games
from sportsdataverse.nba.nba_game_story import _second_chance as _story_second_chance
from sportsdataverse.nba.nba_game_story import _team_rows as _story_team_rows
from sportsdataverse.nba.nba_second_chance import (
    SC_COUNTS,
    player_second_chance_box,
    player_second_chance_season,
    second_chance_plays,
    team_second_chance_box,
    team_second_chance_season,
)

EVENT = ("sc_fga", "sc_fgm", "sc_fg3a", "sc_fg3m", "sc_fta", "sc_ftm", "sc_fg_pts", "sc_ft_pts", "sc_ast")
#: spec 6.2 / 6.3 bands
TEAM_BANDS = {
    "nba": {"total_pct": 0.25, "mean_per_team_game": 0.05, "max_team_season": 15, "playoffs_total_pct": 0.5},
    "wnba": {"total_pct": 0.5, "mean_per_team_game": 0.05, "max_team_season": 12, "playoffs_total_pct": 1.0},
}
PLAYER_BANDS = {
    "coverage": 0.995,
    "total_pct": 0.5,
    "within_share": 0.97,
    "pearson": 0.995,
    "max_abs": 15,
    "playoffs_total_pct": 1.0,
    "playoffs_pearson": 0.99,
}
I2_RESIDUAL_MAX, I3_SHARE_MAX = 0.001, 0.005


def _frames(lg: str, season: int, data_dir: Path | None) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """The season's pbp, team box and player box."""
    if data_dir is not None and (data_dir / f"{lg}_pbp_{season}.parquet").exists():
        return tuple(
            pl.read_parquet(data_dir / f"{lg}_{k}_{season}.parquet")
            for k in ("pbp", "team_boxscore", "player_boxscore")
        )  # type: ignore[return-value]
    import importlib

    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_loaders")
    return tuple(getattr(mod, f"load_{lg}_{k}")([season]) for k in ("pbp", "team_boxscore", "player_boxscore"))  # type: ignore[return-value]


def _pct(ours: float, theirs: float) -> float:
    return 100.0 * (ours - theirs) / theirs if theirs else math.nan


def internal(lg: str, pbp: pl.DataFrame, tb: pl.DataFrame, pb: pl.DataFrame, run_splits: bool) -> dict:
    """I1-I7 and D2 on one league-season."""
    t0 = time.time()
    team = team_second_chance_box(pbp, league=lg)
    players = player_second_chance_box(pbp, pb, league=lg)
    plays = second_chance_plays(pbp, league=lg)
    secs = time.time() - t0
    out: dict = {"team_games": team.height, "games": team["game_id"].n_unique(), "seconds": round(secs, 1)}
    # I1: the game story's own count (team-box sides) against the team box
    rows = _story_team_rows(tb, lg)
    story = _story_second_chance(pbp, _story_games(rows, pbp, lg, None))
    j = team.with_columns(pl.col("game_id", "team_id").cast(pl.Int64)).join(
        story, on=["game_id", "team_id"], how="inner"
    )
    bad = j.filter(pl.col("sc_pts").cast(pl.Float64) != pl.col("second_chance_points"))
    out["I1"] = {"story_rows": story.height, "compared": j.height, "mismatch": bad.height, "pass": bad.height == 0}
    # I2: player sums against the team, residual plays over counted FG + FT plays
    sums = players.group_by("game_id", "team_id").agg(pl.col(EVENT).sum())
    k = team.join(sums, on=["game_id", "team_id"], how="left", suffix="_p").fill_null(0)
    resid = {c: int((k[c] - k[f"{c}_p"]).abs().sum()) for c in EVENT}
    counted = int(team["sc_fga"].sum() + team["sc_fta"].sum())
    resid_plays = resid["sc_fga"] + resid["sc_fta"] + resid["sc_ast"]
    out["I2"] = {
        "residual_by_count": resid,
        "residual_plays": resid_plays,
        "counted_fg_ft_plays": counted,
        "share": resid_plays / counted if counted else 0.0,
        "team_games_with_residual": int(
            k.filter(pl.any_horizontal([pl.col(c) != pl.col(f"{c}_p") for c in EVENT])).height
        ),
        "pass": (resid_plays / counted if counted else 0.0) <= I2_RESIDUAL_MAX,
    }
    # I3: event points against the running high
    ident = bool((team["sc_fg_pts"] + team["sc_ft_pts"] + team["sc_pts_unattributed"] == team["sc_pts"]).all())
    unat = team.filter(pl.col("sc_pts_unattributed") != 0)
    out["I3"] = {
        "identity": ident,
        "team_games_nonzero": unat.height,
        "share": unat.height / team.height if team.height else 0.0,
        "listed": unat.select("game_id", "team_id", "sc_pts", "sc_pts_unattributed").rows(),
        "pass": ident and (unat.height / team.height if team.height else 0.0) <= I3_SHARE_MAX,
    }
    # I4: orderings, and against the box
    order = (
        (pl.col("sc_fgm") > pl.col("sc_fga"))
        | (pl.col("sc_fg3m") > pl.col("sc_fg3a"))
        | (pl.col("sc_fg3a") > pl.col("sc_fga"))
        | (pl.col("sc_fg3m") > pl.col("sc_fgm"))
        | (pl.col("sc_ftm") > pl.col("sc_fta"))
        | (pl.col("sc_fg_pts") != 2 * pl.col("sc_fgm") + pl.col("sc_fg3m"))
        | (pl.col("sc_ft_pts") != pl.col("sc_ftm"))
    )
    box = tb.select(
        pl.col("game_id", "team_id").cast(pl.Int32),
        pl.col("field_goals_attempted").alias("fga"),
        pl.col("field_goals_made").alias("fgm"),
        pl.col("assists").alias("ast"),
    ).unique(["game_id", "team_id"])
    tbox = team.join(box, on=["game_id", "team_id"], how="inner")
    over_box = tbox.filter(
        (pl.col("sc_fga") > pl.col("fga")) | (pl.col("sc_fgm") > pl.col("fgm")) | (pl.col("sc_ast") > pl.col("ast"))
    )
    pbox = pb.select(
        pl.col("game_id", "athlete_id", "team_id").cast(pl.Int32),
        pl.col("field_goals_attempted").alias("fga"),
        pl.col("field_goals_made").alias("fgm"),
        pl.col("assists").alias("ast"),
    ).unique(["game_id", "athlete_id", "team_id"])
    pjoin = players.join(pbox, on=["game_id", "athlete_id", "team_id"], how="inner")
    p_over = pjoin.filter(
        (pl.col("sc_fga") > pl.col("fga")) | (pl.col("sc_fgm") > pl.col("fgm")) | (pl.col("sc_ast") > pl.col("ast"))
    )
    # the existing splits' whole-game player counts, by player_game_splits' rules (first athlete of a counted
    # field goal; the passer of a made field goal whose text credits an assist)
    tagged = _sc_games(pbp)
    shot = (pl.col("_fga") == True) & (pl.col("_heave_miss") == False)
    pkey = ["game_id", "team_id", "athlete_id"]
    whole = (
        tagged.filter(shot & pl.col("athlete_id_1").is_not_null())
        .group_by(
            pl.col("game_id").cast(pl.Int32),
            pl.col("_team").alias("team_id"),
            pl.col("athlete_id_1").cast(pl.Int32).alias("athlete_id"),
        )
        .agg(pl.len().alias("fga"), (pl.col("_made") == True).sum().alias("fgm"))
        .join(
            tagged.filter(
                shot
                & (pl.col("_made") == True)
                & pl.col("text").fill_null("").str.contains("(?i)assist")
                & pl.col("athlete_id_2").is_not_null()
            )
            .group_by(
                pl.col("game_id").cast(pl.Int32),
                pl.col("_team").alias("team_id"),
                pl.col("athlete_id_2").cast(pl.Int32).alias("athlete_id"),
            )
            .agg(pl.len().alias("assists")),
            on=pkey,
            how="full",
            coalesce=True,
        )
        .fill_null(0)
    )
    pw = players.join(whole, on=pkey, how="left").fill_null(0)
    p_split_over = pw.filter(
        (pl.col("sc_fga") > pl.col("fga")) | (pl.col("sc_fgm") > pl.col("fgm")) | (pl.col("sc_ast") > pl.col("assists"))
    )
    out["I4"] = {
        # sc_ast <= sc_fgm is a team ordering: a player's assists are passes, not the player's own makes
        "team_order_violations": team.filter(order | (pl.col("sc_ast") > pl.col("sc_fgm"))).height,
        "player_order_violations": players.filter(order.fill_null(False)).height,
        "player_over_splits": p_split_over.height,
        "player_over_splits_listed": p_split_over.select("game_id", "athlete_id").rows()[:20],
    }
    # diagnostic, not gated: against ESPN's own box (a feed that logs a play twice exceeds it)
    out["D_over_espn_box"] = {
        "team": over_box.height,
        "team_listed": over_box.select("game_id", "team_id").rows()[:20],
        "player": p_over.height,
        "player_listed": p_over.select("game_id", "athlete_id").rows()[:20],
    }
    # I5: the opponent mirror
    mirror = team.join(team, left_on=["game_id", "opp_team_id"], right_on=["game_id", "team_id"], suffix="_o")
    mism = sum(int((mirror[f"opp_{c}"] != mirror[f"{c}_o"]).sum()) for c in ("sc_poss", *SC_COUNTS))
    out["I5"] = {"mismatch": mism, "pass": mism == 0 and mirror.height == team.height}
    # I6: flags against the possession splits
    flagged_off = plays.filter((pl.col("sc_play_pts") > 0) & (pl.col("is_second_chance_play") == False)).height
    poss = (
        plays.filter(pl.col("possession_number").is_not_null())
        .group_by("game_id", "possession_number")
        .agg(pl.col("offense_team_id").first(), pl.col("is_second_chance_possession").first())
        .group_by(pl.col("game_id").cast(pl.Int32), pl.col("offense_team_id").alias("team_id"))
        .agg((pl.col("is_second_chance_possession") == True).sum().alias("n"))
    )
    pj = team.join(poss, on=["game_id", "team_id"], how="left").fill_null(0)
    out["I6"] = {
        "counted_points_unflagged": flagged_off,
        "flag_possessions_ne_sc_poss": int((pj["n"] != pj["sc_poss"]).sum()),
    }
    if run_splits:
        s_rows = []
        for _, one in _sort_in_play_order(pbp).group_by("game_id", maintain_order=True):
            one = shot_coordinates(one) if {"coordinate_x_raw", "coordinate_y_raw"} <= set(one.columns) else one
            s = team_game_splits(one, league=lg)
            s_rows.append(
                s.select(
                    "game_id",
                    "team_id",
                    "second_chance_poss",
                    "second_chance_pts",
                    "sc_poss",
                    "sc_pts",
                    "fga",
                    "fgm",
                    "assisted_fgm",
                )
            )
        sp = pl.concat(s_rows)
        sj = team.join(sp, on=["game_id", "team_id"], how="inner", suffix="_s")
        over = sj.filter(pl.col("sc_pts") > pl.col("second_chance_pts"))
        over_unlisted = over.join(unat.select("game_id", "team_id"), on=["game_id", "team_id"], how="anti")
        out["I6"].update(
            {
                "splits_compared": sj.height,
                "sc_poss_ne_second_chance_poss": int((sj["sc_poss"] != sj["second_chance_poss"]).sum()),
                "splits_sc_columns_ne_box": int(
                    ((sj["sc_poss"] != sj["sc_poss_s"]) | (sj["sc_pts"] != sj["sc_pts_s"])).sum()
                ),
                "sc_pts_over_second_chance_pts": over.height,
                "sc_pts_over_unlisted": over_unlisted.height,
            }
        )
        out["I6_over_unlisted_listed"] = over_unlisted.select(
            "game_id", "team_id", "sc_pts", "second_chance_pts", "sc_pts_unattributed"
        ).rows()
        t_split_over = sj.filter(
            (pl.col("sc_fga") > pl.col("fga"))
            | (pl.col("sc_fgm") > pl.col("fgm"))
            | (pl.col("sc_ast") > pl.col("assisted_fgm"))
        )
        out["I4"]["team_over_splits"] = t_split_over.height
    out["I4"]["pass"] = not any(v for kk, v in out["I4"].items() if kk.endswith(("violations", "over_splits")))
    # sc_pts above the whole-possession points is excused on a team-game I3 lists (gate I6)
    excused = ("splits_compared", "sc_pts_over_second_chance_pts")
    out["I6"]["pass"] = all(v == 0 for kk, v in out["I6"].items() if kk not in excused)
    # I7: season sums
    keys = tb.select(
        pl.col("game_id", "team_id").cast(pl.Int32), pl.col("season", "season_type").cast(pl.Int64)
    ).unique(["game_id", "team_id"])
    tg = team.join(keys, on=["game_id", "team_id"], how="left")
    ts = team_second_chance_season(tg)
    dnp = pl.col("did_not_play").fill_null(False) if "did_not_play" in pb.columns else pl.lit(False)
    pkeys = pb.select(
        pl.col("game_id", "athlete_id", "team_id").cast(pl.Int32),
        pl.col("season", "season_type").cast(pl.Int64),
        (dnp == False).alias("played"),
    ).unique(["game_id", "athlete_id", "team_id"])
    pg = players.join(pkeys, on=["game_id", "athlete_id", "team_id"], how="left")
    ps = player_second_chance_season(pg)
    i7 = all(int(ts[c].sum()) == int(tg[c].sum()) for c in ("sc_poss", *SC_COUNTS)) and all(
        int(ps[c].sum()) == int(pg[c].sum()) for c in SC_COUNTS
    )
    out["I7"] = {"pass": i7 and int(ts["games"].sum()) == tg.height and int(ps["games"].sum()) == pg.height}
    # D2: league means per team-game, and technical free-throw points (pros)
    out["D2_means_per_team_game"] = {c: round(float(team[c].mean() or 0.0), 3) for c in ("sc_poss", *SC_COUNTS)}
    tech = plays.filter(
        (pl.col("sc_play_pts") == 1)
        & (pl.col("type_text").fill_null("") + " " + pl.col("text").fill_null("")).str.contains("(?i)technical")
    )
    out["D2_technical_ft_points"] = tech.height
    out["_team"], out["_players"], out["_tg"], out["_pg"] = team, players, tg, pg
    return out


def _cup_final(team_games: pl.DataFrame, stats_gp: dict[str, int], name: dict[int, str]) -> list[int]:
    """The cup final: of the only two teams whose game count exceeds stats' gp by one, their highest-id meeting."""
    n = team_games.filter(pl.col("season_type") == 2).group_by("team_id").agg(pl.len().alias("n"))
    over = [int(t) for t, k in n.iter_rows() if name.get(int(t)) in stats_gp and k == stats_gp[name[int(t)]] + 1]
    if len(over) != 2:
        return []
    g = team_games.filter((pl.col("season_type") == 2) & pl.col("team_id").is_in(over))
    both = g.group_by("game_id").agg(pl.col("team_id").n_unique().alias("k")).filter(pl.col("k") == 2)
    # the two teams meet in the regular season too; the cup final's id is minted apart, after the schedule's
    return [int(both["game_id"].max())] if both.height else []


def external(lg: str, season: int, tb: pl.DataFrame, res: dict) -> dict:
    """Team and player sc_pts against stats.nba.com's misc measure (NBA / WNBA)."""
    if lg == "nba":
        from sportsdataverse.nba.nba_loaders import load_nba_player_crosswalk as crosswalk
        from sportsdataverse.nba.nba_loaders_extra import load_nba_stats_leaguedash as leaguedash

        pid = "nba_player_id"
    else:
        from sportsdataverse.wnba.wnba_loaders import load_wnba_player_crosswalk as crosswalk
        from sportsdataverse.wnba.wnba_loaders_extra import load_wnba_stats_leaguedash as leaguedash

        pid = "wnba_player_id"
    st = leaguedash("team_stats_misc", season)
    sp = leaguedash("player_stats_misc", season)
    if "per_mode" in st.columns:
        st, sp = st.filter(pl.col("per_mode") == "Totals"), sp.filter(pl.col("per_mode") == "Totals")
    name = dict(tb.select(pl.col("team_id").cast(pl.Int32), pl.col("team_display_name")).unique("team_id").iter_rows())
    tg, pg = res["_tg"], res["_pg"]
    out: dict = {}
    reg_gp = dict(st.filter(pl.col("season_type") == "Regular Season").select("team_name", "gp").iter_rows())
    cup = _cup_final(tg, reg_gp, name)
    stats_names = set(st["team_name"].to_list())
    allstar = sorted({int(t) for t in tg["team_id"].unique().to_list() if name.get(int(t)) not in stats_names})
    allstar_games = tg.filter(pl.col("team_id").is_in(allstar))["game_id"].unique().to_list()
    out["left_out"] = {"cup_final": cup, "all_star_teams": allstar, "all_star_games": allstar_games}
    drop = pl.col("game_id").is_in([*cup, *allstar_games])
    for st_type, label in ((2, "Regular Season"), (3, "Playoffs")):
        ours = (
            tg.filter((pl.col("season_type") == st_type) & (drop == False))
            .group_by("team_id")
            .agg(pl.len().alias("games"), pl.col("sc_pts").sum())
            .with_columns(pl.col("team_id").replace_strict(name, default=None).alias("team_name"))
        )
        theirs = st.filter(pl.col("season_type") == label).select("team_name", "gp", "pts_2_nd_chance")
        j = ours.join(theirs, on="team_name", how="full", coalesce=True)
        unmatched = j.filter(pl.col("sc_pts").is_null() | pl.col("pts_2_nd_chance").is_null()).height
        j = j.fill_null(0)
        diff = j["sc_pts"] - j["pts_2_nd_chance"]
        tot_o, tot_s, n = float(j["sc_pts"].sum()), float(j["pts_2_nd_chance"].sum()), int(j["games"].sum())
        out[f"team_{label}"] = {
            "team_seasons": j.height,
            "unmatched": unmatched,
            "team_games_ours": n,
            "team_games_stats_gp": int(j["gp"].sum()),
            "points_ours": tot_o,
            "points_stats": tot_s,
            "total_pct": round(_pct(tot_o, tot_s), 4),
            "mean_diff_per_team_game": round((tot_o - tot_s) / n, 4) if n else math.nan,
            "max_team_season_abs_diff": float(diff.abs().max() or 0.0),
        }
        # players: our season sums over teams, through the crosswalk, full outer join
        xw = crosswalk(season).select(
            pl.col("espn_athlete_id").cast(pl.Int32).alias("athlete_id"), pl.col(pid).cast(pl.Int64).alias("player_id")
        )
        xw = xw.drop_nulls().unique()
        mine = (
            # the players who played, as stats lists them (a boxed did-not-play row is not a player-season)
            pg.filter((pl.col("season_type") == st_type) & (drop == False) & (pl.col("played") == True))
            .group_by("athlete_id")
            .agg(pl.col("sc_pts").sum())
            .join(xw, on="athlete_id", how="left")
        )
        dup = mine.filter(pl.col("athlete_id").is_duplicated()).height
        mapped = mine.filter(pl.col("player_id").is_not_null())
        cover = float(mapped["sc_pts"].sum()) / float(mine["sc_pts"].sum()) if mine["sc_pts"].sum() else 1.0
        ours_p = mapped.group_by("player_id").agg(pl.col("sc_pts").sum())
        theirs_p = (
            sp.filter(pl.col("season_type") == label)
            .group_by(pl.col("player_id").cast(pl.Int64))
            .agg(pl.col("pts_2_nd_chance").sum())
        )
        pj = ours_p.join(theirs_p, on="player_id", how="full", coalesce=True).fill_null(0)
        d = (pj["sc_pts"] - pj["pts_2_nd_chance"]).abs()
        tol = pl.max_horizontal(pl.lit(2.0), 0.05 * pl.col("pts_2_nd_chance"))
        within = pj.with_columns(d.alias("d")).filter(pl.col("d") <= tol).height
        corr = pj.select(pl.corr("sc_pts", "pts_2_nd_chance")).item()
        po, ps_ = float(pj["sc_pts"].sum()), float(pj["pts_2_nd_chance"].sum())
        out[f"player_{label}"] = {
            "players_compared": pj.height,
            "crosswalk_duplicate_rows": dup,
            "coverage": round(cover, 5),
            "points_ours": po,
            "points_stats": ps_,
            "total_pct": round(_pct(po, ps_), 4),
            "mean_abs_diff": round(float(d.mean() or 0.0), 3),
            "within_max2_5pct": round(within / pj.height, 4) if pj.height else math.nan,
            "within_2": round(float((d <= 2).mean() or 0.0), 4),
            "pearson": round(float(corr), 5) if corr is not None else math.nan,
            "max_abs_diff": float(d.max() or 0.0),
            "worst": pj.with_columns(d.alias("d")).sort("d", descending=True).head(5).rows(),
        }
    b = TEAM_BANDS[lg]
    r, p = out["team_Regular Season"], out["team_Playoffs"]
    out["team_gate"] = {
        "total": abs(r["total_pct"]) <= b["total_pct"],
        "mean": abs(r["mean_diff_per_team_game"]) <= b["mean_per_team_game"],
        "max_team_season": r["max_team_season_abs_diff"] <= b["max_team_season"],
        "playoffs_total": abs(p["total_pct"]) <= b["playoffs_total_pct"],
    }
    pr, pp = out["player_Regular Season"], out["player_Playoffs"]
    out["player_gate"] = {
        "coverage": pr["coverage"] >= PLAYER_BANDS["coverage"],
        "total": abs(pr["total_pct"]) <= PLAYER_BANDS["total_pct"],
        "within": pr["within_max2_5pct"] >= PLAYER_BANDS["within_share"],
        "pearson": pr["pearson"] >= PLAYER_BANDS["pearson"],
        "max_abs": pr["max_abs_diff"] <= PLAYER_BANDS["max_abs"],
        "playoffs_total": abs(pp["total_pct"]) <= PLAYER_BANDS["playoffs_total_pct"],
        "playoffs_pearson": pp["pearson"] >= PLAYER_BANDS["playoffs_pearson"],
    }
    return out


def main() -> None:
    """Run one league-season and write the JSON report."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--league", required=True, choices=["nba", "wnba", "mbb", "wbb"])
    ap.add_argument("--season", type=int, required=True)
    ap.add_argument("--data-dir", type=Path)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--splits", action="store_true", help="also run team_game_splits on every game (I6, slow)")
    a = ap.parse_args()
    pbp, tb, pb = _frames(a.league, a.season, a.data_dir)
    res = internal(a.league, pbp, tb, pb, a.splits)
    report = {k: v for k, v in res.items() if not k.startswith("_")}
    if a.league in ("nba", "wnba"):
        report["external"] = external(a.league, a.season, tb, res)
    report["league"], report["season"] = a.league, a.season
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: v.get("pass") for k, v in report.items() if isinstance(v, dict) and "pass" in v}))


if __name__ == "__main__":
    main()
