"""The public names referenced by typed callers must stay bound to the original loaders."""

from importlib import import_module

import pytest


@pytest.mark.parametrize(
    ("league", "name"),
    [
        ("cfb", "load_cfb_game_rosters"),
        ("cfb", "load_cfb_schedule"),
        ("nfl", "load_nfl_draft_picks"),
        ("nfl", "load_nfl_schedule"),
    ],
)
def test_football_loader_export(league: str, name: str) -> None:
    package = import_module(f"sportsdataverse.{league}")
    loaders = import_module(f"sportsdataverse.{league}.{league}_loaders")
    assert getattr(package, name) is getattr(loaders, name)
