"""Exercise the published 2027 snapshot and corrupt copies only for negative controls."""

import hashlib
import json
import shutil
from pathlib import Path

import polars as pl
import pytest

from tools.verified_nba_release import load

CAPTURE = Path(__file__).parents[1] / "fixtures" / "nba_stamp"
CARD = "nba_player_impact_card.json"


def test_december_release():
    rows, games, players = load(CAPTURE, 2027, published=True)
    assert (rows.height, games.height, players.height) == (85433, 434, 501)
    assert games["game_date"].max() == "2026-12-21"


def test_explicit_retained_replay_keeps_the_card_and_other_digests_mandatory(tmp_path):
    name = "nba_possessions_2027.parquet"
    saved = CAPTURE / name
    for filename in (CARD, "nba_schedule_2027.parquet", "nba_player_impact_2027.parquet"):
        shutil.copyfile(CAPTURE / filename, tmp_path / filename)
    with pytest.raises(ValueError, match="require a published fit"):
        load(tmp_path, 2027, retained_possessions=saved)
    with pytest.raises(ValueError, match="Unverified or changed file: nba_possessions_2027"):
        load(tmp_path, 2027, published=True, retained_possessions=CAPTURE / "nba_schedule_2027.parquet")
    expected = load(CAPTURE, 2027, published=True)
    actual = load(tmp_path, 2027, published=True, retained_possessions=saved)
    for observed, reference in zip(actual, expected, strict=True):
        assert observed.equals(reference)
    assert not (tmp_path / name).exists()
    shutil.copyfile(saved, tmp_path / "nba_schedule_2027.parquet")
    with pytest.raises(ValueError, match="Unverified or changed file: nba_schedule_2027"):
        load(tmp_path, 2027, published=True, retained_possessions=saved)


@pytest.mark.parametrize(
    "change,reason",
    [
        ("local", "released possessions"),
        ("cutoff", "cutoff"),
        ("hash", "Unverified"),
        ("partial", "Missing or duplicate possessions"),
        ("score", "score"),
        ("defense", "scheduled opponents"),
        ("missing", "player set"),
        ("counts", "off_poss"),
    ],
)
def test_stale_and_inconsistent_snapshots(tmp_path, change, reason):
    shutil.copytree(CAPTURE, tmp_path, dirs_exist_ok=True)
    card = json.loads((tmp_path / CARD).read_bytes())
    info = next(s["alignment"] for s in card["seasons"] if s["season"] == 2027)
    if change == "local":
        info["fit_source"] = "local-replay"
    elif change == "cutoff":
        info["cutoff"] = "2026-12-20"
    elif change == "hash":
        (tmp_path / "nba_schedule_2027.parquet").write_bytes(b"")
    else:
        stem = "possessions" if change in ("partial", "score", "defense") else "player_impact"
        path = tmp_path / f"nba_{stem}_2027.parquet"
        df = pl.read_parquet(path.read_bytes())
        if change in ("partial", "missing"):
            df = df.slice(1)
        elif change == "defense":
            df = df.with_columns(
                defense_team_id=pl.when(pl.int_range(pl.len()) == 0)
                .then("offense_team_id")
                .otherwise("defense_team_id")
            )
        elif change == "score":
            df = df.with_columns(pl.col("points").shift(1, fill_value=0))
        else:
            df = df.with_columns(pl.col("off_poss").reverse())
        df.write_parquet(path)
        # A consistent hash alone cannot establish game or player coverage.
        info["sha256"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    (tmp_path / CARD).write_text(json.dumps(card), encoding="utf8")
    with pytest.raises(ValueError, match=reason):
        load(tmp_path, 2027, published=True)
