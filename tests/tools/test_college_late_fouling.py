"""``tools/models/college_late_fouling/study.py``: reading plays, finding possessions, the rule and its test."""

import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from tools.models.college_late_fouling import study as f

TEXTS = {
    "Foul on Zion Richardson.": "foul", "Technical Foul on Joe Duffy.": "technical", "Maurice Bolden Turnover.": "turnover",
    "Leo DeBruhl made Free Throw.": "free_made", "Leo DeBruhl missed Free Throw.": "free_missed",
    "Chicago St Deadball Team Rebound.": "dead", "Joe Duffy Defensive Rebound.": "defensive",
    "Kobe Young Offensive Rebound.": "offensive", "Joe Duffy Steal.": "steal", "Joe Duffy Block.": "block",
    "Cal State Fullerton  Timeout": "timeout", "Gary Flowers made Two Point Jumper.": "made",
    "Joe Duffy missed Two Point Layup.": "missed", "End of Game": "end", "End Game": "end", None: "other",
}  # fmt: skip


def test_plays_are_named_by_their_text() -> None:
    d = f.classify(pl.DataFrame({"text": list(TEXTS), "clock_display_value": ["1:49"] * len(TEXTS)}))
    assert d["kind"].to_list() == list(TEXTS.values())
    assert d["player"][0] == "Zion Richardson" and d["player"][2] == "Maurice Bolden"
    assert set(d["left"]) == {109.0}


def _play(kind: str, home: bool | None, left: float, margin: int, player: str = "x") -> dict[str, Any]:
    return {"kind": kind, "home": home, "left": left, "margin": margin, "player": player}


BONUS = [_play("foul", False, 600.0, 5) for _ in range(6)]
END = _play("end", None, 0.0, 5)


def _one(*plays: dict[str, Any]) -> dict[str, Any]:
    rows = f.possessions([*BONUS, *plays], 6)
    assert len(rows) == 1
    return rows[0]


def test_a_foul_right_after_a_basket() -> None:
    row = _one(
        _play("made", False, 60.0, 4), _play("timeout", False, 60.0, 4), _play("foul", False, 55.0, 4),
        _play("free_made", True, 55.0, 5), _play("free_missed", True, 55.0, 5), _play("defensive", False, 54.0, 5), END,
    )  # fmt: skip
    assert row["fouled"] and row["margin"] == 4 and row["leader_home"] and row["gained"] == "score"
    assert row["points"] == 1 and row["used"] == 6.0


def test_defense_that_gets_a_stop() -> None:
    row = _one(
        _play("missed", False, 80.0, 3), _play("defensive", True, 79.0, 3), _play("missed", True, 52.0, 3),
        _play("defensive", False, 50.0, 3), END,
    )  # fmt: skip
    assert not row["fouled"] and row["going"] and row["points"] == 0 and row["used"] == 29.0 and row["gained"] == "miss"


def test_a_late_foul_is_not_at_once() -> None:
    row = _one(_play("turnover", False, 60.0, 3), _play("foul", False, 51.0, 3), _play("free_made", True, 51.0, 4), END)
    assert not row["fouled"] and row["going"] and row["points"] == 1


def test_an_offensive_foul_written_after_its_turnover_is_not_a_foul_to_stop_the_clock() -> None:
    same = _play("foul", False, 60.0, 3, "Al Bo")
    row = _one(_play("turnover", False, 60.0, 3, "Al Bo"), same, _play("made", True, 40.0, 5), END)
    assert not row["fouled"] and row["points"] == 2


def test_an_offensive_foul_written_after_its_turnover_counts_toward_the_bonus() -> None:
    late = [
        _play("turnover", False, 60.0, 3, "Al Bo"),
        _play("foul", False, 60.0, 3, "Al Bo"),
        _play("made", True, 40.0, 5),
        END,
    ]
    assert len(f.possessions([*BONUS[:5], *late], 6)) == 1
    assert f.possessions([*BONUS[:4], *late], 6) == []


def test_and_one_waits_for_the_free_throw() -> None:
    row = _one(
        _play("made", False, 60.0, 4), _play("foul", True, 60.0, 4), _play("free_made", False, 60.0, 3),
        _play("made", True, 40.0, 5), END,
    )  # fmt: skip
    assert row["margin"] == 3 and row["left"] == 60.0


def test_no_bonus_no_row() -> None:
    plays = [_play("made", False, 60.0, 4), _play("foul", False, 55.0, 4), END]
    assert f.possessions([*BONUS[:5], *plays], 6) == []
    assert f.possessions([*BONUS, _play("made", False, 60.0, 13), END], 6) == []
    assert f.possessions([*BONUS, _play("made", False, 14.0, 3), END], 6) == []


def test_strength_leaves_the_game_itself_out() -> None:
    d = pl.DataFrame(
        {"game_id": [1, 2, 3, 4], "home_id": [1, 2, 3, 1], "away_id": [2, 3, 1, 3], "neutral": [False, True, False, False],
         "final": [10, 4, -6, 8]}
    )  # fmt: skip
    changed = d.with_columns(final=pl.when(pl.col("game_id") == 1).then(-40).otherwise(pl.col("final")))
    a, b = (dict(f.strength(x).iter_rows()) for x in (d, changed))
    assert a[1] == pytest.approx(b[1]) and a[4] != pytest.approx(b[4])


def _rows(n: int = 12_000, help_late: float = 1.0) -> pl.DataFrame:
    """Fouling helps under a minute and hurts before."""
    rng = np.random.default_rng(5)
    margin, left = rng.integers(1, 13, n), rng.integers(15, 181, n).astype(float)
    fouled = rng.random(n) < 0.4
    push = np.where(left < 60, help_late, -1.0)
    p = 1 / (1 + np.exp(-(0.3 - 0.3 * margin + push * fouled)))
    return pl.DataFrame(
        {"game_id": np.arange(n) // 3, "margin": margin, "left": left, "gained": rng.choice(["score", "miss", "turnover"], n),
         "fouled": fouled, "going": True, "gap": rng.normal(0, 8, n), "won": rng.random(n) < p}
    )  # fmt: skip


def test_the_rule_finds_when_fouling_starts_to_help() -> None:
    rows = _rows()
    x = np.column_stack([f.base(rows), f.foul_terms(rows, rows["fouled"].to_numpy())])
    beta = f.fit(x, rows["won"].cast(pl.Float64).to_numpy())
    moment = f.first_moments(beta)["3"]
    assert moment[0] == 15 and 45 < moment[1] < 110
    other = _rows().with_columns(game_id=pl.col("game_id") + 1)
    out = f.test(other, f.says_foul(beta, other), draws=30)
    assert out["foul"]["range"][0] > 0 > out["defend"]["range"][1]


def test_fit_matches_a_plain_logistic_regression() -> None:
    from sklearn.linear_model import LogisticRegression

    rows = _rows(3000)
    x, y = f.base(rows), rows["won"].cast(pl.Float64).to_numpy()
    z = (x - x.mean(axis=0)) / x.std(axis=0)
    want = LogisticRegression(C=1.0, tol=1e-10, max_iter=2000).fit(z, y).predict_proba(z)[:, 1]
    assert np.allclose(f.chance(f.fit(x, y), x), want, atol=1e-5)


def test_pass_needs_both_sides_in_both_versions() -> None:
    good = {"foul": {"range": [0.01, 0.03]}, "defend": {"range": [-0.03, -0.01]}}
    for side in good.values():
        side |= {"fouled": 500, "not_fouled": 500}  # type: ignore[assignment]
    flat = {**good, "defend": {**good["defend"], "range": [-0.03, 0.01]}}
    thin = {**good, "defend": {**good["defend"], "fouled": 199}}
    assert f.judge({"all": good, "still_going": good})["passes"]
    assert not f.judge({"all": good, "still_going": flat})["passes"]
    assert not f.judge({"all": good, "still_going": thin})["passes"]


def test_a_rule_that_never_says_foul_leaves_the_test_seasons_unread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "result.json"
    out.write_text(json.dumps({"rule": {"mbb": {"says_foul_seconds_left": {"1": [], "2": []}, "coefficients": []}}}))
    monkeypatch.setattr(f, "read", lambda *_: pytest.fail("the test seasons were read"))
    monkeypatch.setattr("sys.argv", ["study.py", "score", "--league", "mbb", "--out", str(out)])
    with pytest.raises(SystemExit, match="stay unread"):
        f.main()


def test_by_time_finds_the_stretch_where_fouling_helps() -> None:
    out = f.by_time(_rows())
    assert list(out) == ["15 to 29", "30 to 59", "60 to 89", "90 to 119", "120 to 180"]
    assert out["30 to 59"]["effect"] > 0 > out["90 to 119"]["effect"]
    assert sum(v["fouled"] + v["not_fouled"] for v in out.values()) == 12_000


def test_a_game_counts_only_when_its_plays_end_on_the_final_score(monkeypatch: pytest.MonkeyPatch) -> None:
    import sportsdataverse.mbb as mbb

    texts = ["Al Bo made Two Point Layup.", "Foul on Al Bo.", "Cy Do made Free Throw.", "End of Game"]
    away = {"text": texts, "team_id": [2, 2, 1, None], "home_score": [64, 64, 65, 65], "away_score": [60] * 4}
    base = {"order_index": range(6, 10), "clock_display_value": ["1:00", "0:55", "0:55", "0:00"], **away}
    fouls = {"text": ["Foul on Al Bo."] * 6, "team_id": [2] * 6, "home_score": [64] * 6, "away_score": [58] * 6}
    early = {"order_index": range(6), "clock_display_value": ["9:00"] * 6, **fouls}
    game = pl.concat([pl.DataFrame(early), pl.DataFrame(base)]).with_columns(home_team_id=1, period_number=2)
    plays = pl.concat([game.with_columns(game_id=pl.lit(g)) for g in (1, 2)])
    schedule = pl.DataFrame(
        {"game_id": [1, 2], "home_id": 1, "away_id": 2, "home_score": [65, 70], "away_score": [60, 65]}
    )
    schedule = schedule.with_columns(neutral_site=pl.lit(False), status_type_completed=pl.lit(True))
    monkeypatch.setattr(mbb, "load_mbb_pbp", lambda _: plays)
    monkeypatch.setattr(mbb, "load_mbb_schedule", lambda _: schedule)
    rows = f.prepare("mbb", 2019)
    assert rows["game_id"].to_list() == [1]  # game 2 ends five apart too, on another score
    assert rows["fouled"].item() and rows["points"].item() == 1
