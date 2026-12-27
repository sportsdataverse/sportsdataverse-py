"""The Next Gen Stats trends routes of api.nfl.com, on trimmed real answers (``tests/fixtures/nfl_ngs_trends/``)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import sportsdataverse.nfl as nfl
from sportsdataverse.errors import NoDataError
from sportsdataverse.nfl import nfl_api_runtime
from sportsdataverse.nfl import nfl_ngs_trends_parsers as P
from tests.conftest import skip_if_no_live

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_ngs_trends"
HEADERS = {"Authorization": "Bearer test"}


def _load(name: str) -> dict[str, Any]:
    return json.loads((FIX / f"{name}.json").read_text(encoding="utf-8"))


def _frame(name: str) -> pl.DataFrame:
    return getattr(P, f"parse_nfl_ngs_trends_{name}")(_load(name))


class _Reply:
    status_code = 200

    def __init__(self, body: Any) -> None:
        self.text = json.dumps(body)
        self.content = self.text.encode()

    def json(self) -> Any:
        return json.loads(self.text)


@pytest.fixture
def asked(monkeypatch: pytest.MonkeyPatch):
    """Answer every request with ``asked.body`` and keep what was sent."""

    class _Asked:
        body: Any = None
        calls: list[dict[str, Any]] = []

    _Asked.calls = []

    def download(**kwargs: Any) -> _Reply:
        _Asked.calls.append(kwargs)
        return _Reply(_Asked.body)

    monkeypatch.setattr(nfl_api_runtime, "download", download)
    return _Asked


@pytest.mark.parametrize("team_id", [610, "610", "0610"])
def test_a_team_id_is_sent_with_its_leading_zero(asked, team_id):
    asked.body = _load("team_games")
    df = nfl.nfl_ngs_trends_team_games(team_id=team_id, headers=HEADERS, cache_ttl=3600)
    assert asked.calls[0]["params"] == {"teamId": "0610"}, "no season is asked for when none is given"
    assert asked.calls[0]["cache_ttl"] == 0, "a runtime-only source keeps nothing on disk"
    assert df["team_id"].unique().to_list() == ["0610"]


def test_an_empty_answer_is_no_data(asked):
    asked.body = {}
    with pytest.raises(NoDataError, match="season=2017.*start in 2018"):
        nfl.nfl_ngs_trends_league_tendencies(season=2017, headers=HEADERS)
    with pytest.raises(NoDataError, match="the season in progress"):
        nfl.nfl_ngs_trends_playoff_odds(headers=HEADERS)


def test_the_staff_who_wrote_an_insight_are_not_returned(asked):
    """The field names are the feed's own; the values here are made up."""
    body = _load("insights")
    for blurb in body["blurbs"]:
        blurb.update(createdBy="someone", updatedBy="someone else")
    asked.body = body
    raw = nfl.nfl_ngs_trends_insights(season=2023, headers=HEADERS, return_parsed=False)
    assert raw == _load("insights")


def test_a_metric_the_route_does_not_have_is_refused_before_a_request(asked):
    with pytest.raises(ValueError, match="metric must be one of"):
        nfl.nfl_ngs_trends_metric_teams(metric="tempo", headers=HEADERS)
    assert asked.calls == []


def test_league_changes_are_differences_of_the_yearly_frequencies():
    """``summary`` counts percentage points between the seasons it names; the yearly rates are in the same answer."""
    raw = _load("league_changes")
    rates = {(t["metric"], t["season"]): t["frequency"] for t in _load("league_tendencies")["tendencies"]}
    df = P.parse_nfl_ngs_trends_league_changes(raw)
    checked = 0
    for row in df.iter_rows(named=True):
        now = rates.get((row["metric"], raw["season"]))
        for column, start in (
            ("one_year_change", raw["yoyStartSeason"]),
            ("three_year_change", raw["threeYearStartSeason"]),
            ("five_year_change", raw["fiveYearStartSeason"]),
            ("since_first_season_change", raw["ngsHistoryStartSeason"]),
        ):
            then = rates.get((row["metric"], start))
            if now is not None and then is not None:
                assert row[column] == pytest.approx((now - then) * 100, abs=0.051), (row["metric"], column)
                checked += 1
    assert checked >= 4


def test_net_epa_is_offense_less_defense_and_a_bye_is_kept():
    df = _frame("weekly_epa")
    played = df.filter(pl.col("net_epa").is_not_null())
    assert played.height > 0
    gap = played.select((pl.col("offense_epa") - pl.col("defense_epa") - pl.col("net_epa")).abs().max()).item()
    assert gap < 0.011
    assert df.filter(pl.col("opponent").is_null()).height > 0, "a bye week is a row with no game"


def test_a_frequency_is_plays_over_eligible_plays():
    df = _frame("team_tendencies").filter(pl.col("eligible_play_count") > 0)
    assert df.height > 0
    gap = (pl.col("play_count") / pl.col("eligible_play_count") - pl.col("frequency")).abs().max()
    assert df.select(gap).item() < 0.00051


@skip_if_no_live
def test_live_every_route_answers_with_its_documented_columns():
    import yaml

    spec = Path(__file__).resolve().parents[2] / "tools" / "codegen" / "endpoints" / "nfl_ngs_trends.yaml"
    headers = nfl.nfl_headers_gen()
    for endpoint in yaml.safe_load(spec.read_text(encoding="utf-8"))["endpoints"]:
        df = getattr(nfl, f"nfl_ngs_trends_{endpoint['short']}")(**endpoint["example_args"], headers=headers)
        assert df.height > 0, endpoint["short"]
        assert df.schema == _frame(endpoint["short"]).schema, endpoint["short"]
