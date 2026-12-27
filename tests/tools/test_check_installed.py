"""Check actual resource paths and report the missing path precisely."""

from pathlib import Path
import shutil

import pytest

from tools.check_installed import RESOURCES, basketball_exports, check_files


def test_wheel_resources(tmp_path):
    root = Path(__file__).resolve().parents[2] / "sportsdataverse"
    for item in RESOURCES:
        path = tmp_path / item
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / item, path)
    check_files(tmp_path)
    (tmp_path / RESOURCES[-1]).unlink()
    with pytest.raises(FileNotFoundError, match="espn_summary"):
        check_files(tmp_path)


def test_basketball_root_winners_and_discovery(monkeypatch):
    import sportsdataverse as sdv
    from sportsdataverse.basketball import plk

    bindings = basketball_exports(sdv)
    assert bindings["parse_plk_games"] == ["sportsdataverse.basketball.plk.plk_parsers", "parse_plk_games"]
    monkeypatch.setattr(sdv, "parse_plk_games", sdv.parse_plk_box_players)
    with pytest.raises(RuntimeError, match="parse_plk_games is shadowed"):
        basketball_exports(sdv)
    monkeypatch.setattr(sdv, "parse_plk_games", plk.parse_plk_games)
    monkeypatch.setattr(plk, "__all__", plk.__all__[:-1])
    with pytest.raises(RuntimeError, match="plk exports differ"):
        basketball_exports(sdv)
