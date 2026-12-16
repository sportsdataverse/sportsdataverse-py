"""Every caller of load_nfl_player_stats names its seasons: the loader's ``None`` is the current season only."""

from importlib import import_module

import polars as pl
import pytest


class _Asked(Exception):
    """Carries the seasons a caller asked the loader for."""


@pytest.mark.parametrize(
    "module, call, seasons",
    [
        ("nfl_player_props", lambda m: m.nfl_player_props(2023), [2023]),
        ("nfl_player_props", lambda m: m.nfl_player_props([2022, 2023, 2023]), [2022, 2023]),
        # no 2027 schedule, so no 2027 stats file is asked for
        ("nfl_player_props", lambda m: m.nfl_player_props([2023, 2027]), [2023]),
        ("nfl_projection", lambda m: m.nfl_player_projection([2021, 2022, 2022, 2023], 2023), [2021, 2022]),
        ("nfl_usage_projection", lambda m: m.nfl_usage_projection([2021, 2022, 2022, 2023], 2023), [2021, 2022]),
    ],
)
def test_a_past_season_is_asked_for_by_name_and_once(monkeypatch, module, call, seasons):
    """They called the loader bare, got 2026 only, filtered it to the past seasons and returned an empty frame. A
    repeated season would double every total, and one at or past the target may not be published yet."""

    def loader(seasons=None, **kwargs):
        raise _Asked(seasons)

    mod = import_module(f"sportsdataverse.nfl.{module}")  # nfl re-exports functions under the modules' names
    monkeypatch.setattr(mod, "load_nfl_player_stats", loader)
    if module == "nfl_player_props":
        published = pl.DataFrame({"season": [2022, 2023]})
        monkeypatch.setattr(mod, "load_nfl_schedule", lambda s: published.filter(pl.col("season").is_in(s)))
    with pytest.raises(_Asked) as asked:
        call(mod)
    assert asked.value.args[0] == seasons


def test_the_projection_rosters_stop_before_the_target(monkeypatch):
    """The target season's roster file may not exist yet, and the leakage split would drop it anyway."""
    mod = import_module("sportsdataverse.nfl.nfl_projection")

    def rosters(seasons=None, **kwargs):
        raise _Asked(seasons)

    monkeypatch.setattr(mod, "load_nfl_player_stats", lambda **kwargs: pl.DataFrame({"season": [2022]}))
    monkeypatch.setattr(mod, "load_nfl_rosters", rosters)
    with pytest.raises(_Asked) as asked:
        mod.nfl_player_projection([2021, 2022, 2022, 2023], 2023)
    assert asked.value.args[0] == [2021, 2022]
