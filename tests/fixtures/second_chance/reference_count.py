"""Reference second-chance count for the fixture games, written from the spec's rules (not from the module).

A plain row-by-row walk over each game's plays in ``game_play_number`` order, sharing no code with
``sportsdataverse.nba.nba_second_chance`` or ``nba_game_splits``. It wrote ``hand_counts.yaml`` (and the
coverage list in the README) before the module was run on these games. Run from the repo root:

    uv run python tests/fixtures/second_chance/reference_count.py
"""

from __future__ import annotations

import math
import re
from pathlib import Path

import polars as pl
import yaml

HERE = Path(__file__).resolve().parent
GAMES = [
    ("nba", 401616465),
    ("nba", 401703371),
    ("wnba", 401620350),
    ("wnba", 401620226),
    ("mbb", 401721104),
    ("mbb", 401700195),
    ("wbb", 401724564),
    ("wbb", 401718040),
    ("wbb", 401700493),
]
COUNTS = ("sc_fga", "sc_fgm", "sc_fg3a", "sc_fg3m", "sc_fta", "sc_ftm", "sc_fg_pts", "sc_ft_pts", "sc_ast")


def _kind(r: dict) -> str | None:
    """The shot kind of a play: a field-goal attempt, a free throw or a technical free throw."""
    t, x = r["type_text"] or "", r["text"] or ""
    if re.search(r"(?i)free ?throw", t):  # by its play type: some college feeds mark no free throw a shooting play
        return "tech" if re.search(r"(?i)technical", t) or re.search(r"(?i)technical", x) else "ft"
    return "fga" if r["shooting_play"] else None


def _three(r: dict) -> bool:
    """A three: points_attempted 3 (or "three point" in the text); on a play without it, the text and the spot."""
    x = r["text"] or ""
    if re.search(r"(?i)three point", x):
        return True
    if r.get("points_attempted") is not None:
        return r["points_attempted"] == 3
    if re.search(r"(?i)two point", x):
        return False
    if re.search(r"\b(2[4-9]|[3-9]\d)-foot", x):
        return True
    across, out = r.get("coordinate_x_raw"), r.get("coordinate_y_raw")  # feet, the hoop at (25, 0)
    if across is None or out is None or min(across, out) < -1000 or out >= 70:  # 70 feet out: the wrong basket
        return False
    return abs(across - 25) >= 22 or math.hypot(across - 25, out) >= 23.75


def walk(pbp: pl.DataFrame) -> tuple[dict, dict, dict]:
    """Team counts, player counts and the coverage cases of one game."""
    rows = pbp.sort("game_play_number", maintain_order=True).to_dicts()
    home, away = rows[0]["home_team_id"], rows[0]["away_team_id"]
    kinds = [_kind(r) for r in rows]
    clock = [
        r.get("start_quarter_seconds_remaining")
        if r.get("start_quarter_seconds_remaining") is not None
        else r.get("start_period_seconds_remaining")
        for r in rows
    ]
    team = {t: dict.fromkeys((*COUNTS, "sc_pts", "sc_poss"), 0) for t in (home, away)}
    players: dict[tuple[int, int], dict] = {}
    cover: dict[str, list[int]] = {}
    offense = period = None
    orebs = 0
    poss_has_oreb = False
    hs = as_ = hi_h = hi_a = 0
    last_shot: str | None = None
    sc_make_by: int | None = None  # the shooter of the offense's last window field goal, when it was made
    rebounder: int | None = None  # the last offensive rebounder, until the offense's next field-goal attempt
    for i, r in enumerate(rows):
        t, x = (r["type_text"] or ""), (r["text"] or "")
        hs = r["home_score"] if r["home_score"] is not None else hs
        as_ = r["away_score"] if r["away_score"] is not None else as_
        rise_h, rise_a = max(hs - hi_h, 0), max(as_ - hi_a, 0)
        hi_h, hi_a = max(hi_h, hs), max(hi_a, as_)
        k = kinds[i]
        tov = bool(re.search(r"(?i)turnover", t)) or t == "Traveling"
        reb = bool(re.search(r"(?i)rebound", t))
        names = (k == "fga" or k == "ft" or tov or reb) and r["team_id"] in (home, away)
        prev_shot = last_shot
        if offense is not None and r["period_number"] != period:  # a possession ends with its period
            if poss_has_oreb:
                team[offense]["sc_poss"] += 1
            offense, orebs, poss_has_oreb = None, 0, False
        window_before = orebs >= 1  # the window opens after the first offensive rebound row
        if names and (r["team_id"] != offense or r["period_number"] != period):
            if offense is not None and poss_has_oreb:
                team[offense]["sc_poss"] += 1
            offense, period, orebs, poss_has_oreb, window_before = r["team_id"], r["period_number"], 0, False, False
        elif names and reb:
            nxt = next((j for j in range(i + 1, len(rows)) if kinds[j] is not None), None)
            dead = prev_shot == "ft" and nxt is not None and kinds[nxt] in ("ft", "tech") and clock[nxt] == clock[i]
            if clock[i] is not None and clock[i] > 0 and prev_shot != "tech" and not dead:
                orebs += 1
                poss_has_oreb = True
                rebounder = r["athlete_id_1"]
                if orebs == 2:
                    cover.setdefault("two_or_more_orebs", []).append(r["game_play_number"])
                if r["athlete_id_1"] is None or "team" in x.lower():
                    cover.setdefault("team_oreb", []).append(r["game_play_number"])
                if prev_shot == "ft":
                    cover.setdefault("missed_last_ft_oreb", []).append(r["game_play_number"])
            elif dead:
                cover.setdefault("dead_ball_reb_between_fts", []).append(r["game_play_number"])
            elif clock[i] is not None and clock[i] <= 0:
                cover.setdefault("reb_at_zero", []).append(r["game_play_number"])
        if k is not None:
            last_shot = k
        if offense is None or not window_before:
            continue
        own_rise = rise_h if offense == home else rise_a
        team[offense]["sc_pts"] += own_rise
        if r["team_id"] != offense or k not in ("fga", "ft", "tech"):
            continue
        made = bool(r["scoring_play"])
        heave = k == "fga" and not made and bool(re.search(r"(?i)\bheave\b", t) or re.search(r"(?i)\bheave\b", x))
        add: dict[str, int] = {}
        if k == "fga":
            rebounder = None
            sc_make_by = r["athlete_id_1"] if r["scoring_play"] else None
        if k == "fga" and not heave:
            three = _three(r)
            add = {"sc_fga": 1, "sc_fgm": int(made), "sc_fg3a": int(three), "sc_fg3m": int(three and made)}
            add["sc_fg_pts"] = (3 if three else 2) if made else 0
            if made and re.search(r"(?i)tip|putback", t + " " + x):
                cover.setdefault("putback_or_tip_make", []).append(r["game_play_number"])
            if r["period_number"] > r["_regulation"]:
                cover.setdefault("sc_play_in_ot", []).append(r["game_play_number"])
        elif k in ("ft", "tech"):
            add = {"sc_fta": 1, "sc_ftm": int(made), "sc_ft_pts": int(made)}
            if rebounder is not None and r["athlete_id_1"] == rebounder:
                cover.setdefault("ft_by_offensive_rebounder", []).append(r["game_play_number"])
            if made and prev_shot == "fga" and sc_make_by == r["athlete_id_1"]:
                cover.setdefault("and_one_ft", []).append(r["game_play_number"])
        for c, v in add.items():
            team[offense][c] += v
        if r["athlete_id_1"] is not None:
            p = players.setdefault((offense, r["athlete_id_1"]), dict.fromkeys(COUNTS, 0))
            for c, v in add.items():
                p[c] += v
        if k == "fga" and made and re.search(r"(?i)assist", x) and r["athlete_id_2"] is not None:
            team[offense]["sc_ast"] += 1
            players.setdefault((offense, r["athlete_id_2"]), dict.fromkeys(COUNTS, 0))["sc_ast"] += 1
            cover.setdefault("assisted_sc_make", []).append(r["game_play_number"])
    if offense is not None and poss_has_oreb:
        team[offense]["sc_poss"] += 1
    return team, players, cover


def main() -> None:
    """Write ``hand_counts.yaml``."""
    out: dict = {}
    for lg, gid in GAMES:
        pbp = pl.read_parquet(HERE / f"{lg}_{gid}_pbp.parquet")
        pbp = pbp.with_columns(pl.lit(2 if lg == "mbb" else 4).alias("_regulation"))  # WBB plays quarters
        team, players, cover = walk(pbp)
        out[f"{lg}_{gid}"] = {
            "teams": {int(t): {k: int(v) for k, v in c.items()} for t, c in team.items()},
            "players": {
                f"{int(t)}_{int(a)}": {k: int(v) for k, v in c.items() if v}
                for (t, a), c in sorted(players.items())
                if any(c.values())
            },
            "coverage": dict(sorted(cover.items())),
        }
    (HERE / "hand_counts.yaml").write_text(yaml.safe_dump(out, sort_keys=False), encoding="utf-8")


if __name__ == "__main__":
    main()
