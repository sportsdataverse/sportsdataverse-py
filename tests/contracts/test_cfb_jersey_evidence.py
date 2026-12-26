"""CFB #415. Published 2009 rows and raw/participant/roster projections from cfbfastR-cfb-raw@79d8134d45."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import DefaultOddsWarning
from tools.validation.football_drift import _cfb_evidence, _jersey_match, _reconcile, identities


def _store(root: Path, folder: str, game: int, data: dict) -> None:
    path = root / folder / f"{game}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf8")


def test_jersey_match_requires_full_replay_and_preserves_original_observation(tmp_path: Path) -> None:
    game = 292480221
    fixture = Path(__file__).parents[1] / "cfb/fixtures/player_ids/numeric_292480221.json.gz"
    raw = json.loads(gzip.decompress(fixture.read_bytes()))
    roster = raw.pop("roster")
    _store(tmp_path, "json/raw", game, raw)
    _store(tmp_path, "game_rosters/json", game, {"game_id": game, "data": roster})
    release = tmp_path / "espn_cfb_model_pbp"
    release.mkdir()
    pl.DataFrame(
        {
            "game_id": [game, game],
            "id": [292480221003, 292480221004],
            "text": [
                "- 6 pass incomplete.",
                "- 6 pass complete to - 8 for 4 yards to the YngSt 28, tackled by Jovani Chappel and Max Gruder.",
            ],
            "pass": [True, True],
            "passer_player_id": [None, None],
            "passer_player_name": [None, None],
        },
        schema_overrides={"passer_player_name": pl.String, "passer_player_id": pl.Int64},
    ).write_parquet(release / "model_pbp_2009.parquet")
    with pytest.warns(DefaultOddsWarning, match=r"^CFB game 292480221: no pregame spread is available"):
        rows = list(identities(tmp_path, tmp_path, college_only=True, reparse=True))
    assert len(rows) == 3 and rows[-1]["count"] == 2
    for entry in rows[:-1]:
        assert entry["released_name"] is None and entry["participant_id"] is None
        assert entry["raw_text"] == [entry["source"]]
        assert entry["jersey_match"] == {
            "status": "exact",
            "token": "6",
            "offense": "2754",
            "roster_ids": ["169492"],
            "passing_box_ids": ["169492"],
            "athlete_id": "169492",
            "name": "Brandon Summers",
        }
    # A jersey and box alone do not prove attribution if this exact play
    # does not survive the current parse.
    replay = _cfb_evidence(tmp_path, game)
    missing = _jersey_match({**rows[0], "current": []}, replay)
    assert missing["reason"] == "unmatched play" and "name" not in missing

    # A valid file header cannot authorize rows for a different game.
    _store(tmp_path, "game_rosters/json", game, {"game_id": game, "data": [{**roster[0], "game_id": 283342348}]})
    with pytest.raises(ValueError, match="Wrong roster capture"):
        _cfb_evidence(tmp_path, game)


@pytest.mark.parametrize(
    ("game", "play", "text", "offense", "participant", "jersey", "roster", "token", "status"),
    [
        (
            400950579,
            400950579103944921,
            "- 8 pass complete to Isaiah Gable for a loss of 12 yards to the EWash 41",
            16,
            4276507,
            "8",
            [(4028213, "Caelan Barnes"), (4248902, "Tristan Meyer")],
            "8",
            "ambiguous",
        ),
        (
            401249031,
            401249031103868507,
            "- 1q pass incomplete",
            21,
            4708731,
            "1",
            [(4361518, "Kobe Smith")],
            "1q",
            "absent",
        ),
    ],
)
def test_provider_id_never_falls_back_to_an_unrelated_jersey(
    tmp_path: Path,
    game: int,
    play: int,
    text: str,
    offense: int,
    participant: int,
    jersey: str,
    roster: list[tuple[int, str]],
    token: str,
    status: str,
) -> None:
    raw_play = {"id": str(play), "text": text, "start": {"team": {"id": str(offense)}}}
    _store(tmp_path, "json/raw", game, {"header": {"id": str(game)}, "drives": {"previous": [{"plays": [raw_play]}]}})
    _store(
        tmp_path,
        "play_participants/json",
        game,
        {"game_id": game, "data": [{"play_id": play, "passer_player_id": str(participant)}]},
    )
    _store(
        tmp_path,
        "game_rosters/json",
        game,
        {
            "game_id": game,
            "data": [
                {"team_id": offense, "athlete_id": identifier, "jersey": jersey, "full_name": name}
                for identifier, name in roster
            ],
        },
    )
    evidence = _cfb_evidence(tmp_path, game)
    row = {
        "id": play,
        "source": text,
        "participant_id": participant,
        "current": [{"id": play, "text": text, "passer_player_id": participant, "passer_player_name": None}],
    }
    row.update(_reconcile(row, evidence))
    assert row["captured_ids"] == [str(participant)]
    result = _jersey_match(row, evidence)
    assert (result["token"], result["status"]) == (token, status)
    assert result["roster_ids"] == (["4028213", "4248902"] if token == "8" else [])
    assert "name" not in result and "athlete_id" not in result
