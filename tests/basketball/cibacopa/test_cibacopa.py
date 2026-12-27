"""Offline tests for the CIBACOPA (``cibacopa``) flat-API family, on the real bodies in ``tests/fixtures/cibacopa``."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any, List

import polars as pl
import pytest
import requests
import yaml
from requests.adapters import HTTPAdapter

import sportsdataverse.basketball.cibacopa as pkg
from sportsdataverse import dl_utils
from sportsdataverse.basketball import basketball_runtime
from sportsdataverse.basketball.cibacopa import cibacopa_parsers as P
from sportsdataverse.basketball.cibacopa import cibacopa_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

ROOT = Path(__file__).parents[3]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_cibacopa as gen  # noqa: E402

SHORTS = sorted(P.SCHEMAS)


def _parser(short: str) -> Any:
    return getattr(P, f"parse_cibacopa_{short}")


def test_games():
    df = P.parse_cibacopa_games(gen.fixture("games"))
    assert df.height == df["game_id"].n_unique() == 262 and df["season"].unique().to_list() == [2026]
    assert all(f"/CIBA/{i}/" in u for i, u in df.select("game_id", "livestats_url").iter_rows())
    row = df.filter(pl.col("game_id") == 2814188).row(0, named=True)
    assert (row["home_team_id"], row["home_score"], row["away_score"]) == ("astros-de-jalisco", 107, 74)
    assert str(row["tipoff_local"]) == "2026-02-17 20:15:00"
    academy = df.filter(pl.col("home_team_id").str.starts_with("academia-"))
    assert academy.height == 2 and academy["season_id"].unique().to_list() == [15]


def test_teams_cover_the_schedule():
    teams = P.parse_cibacopa_teams(gen.fixture("teams"))
    games = P.parse_cibacopa_games(gen.fixture("games"))
    assert teams.height == teams["team_id"].n_unique() == 19
    assert set(games["home_team_id"]) | set(games["away_team_id"]) <= set(teams["team_id"])


def test_standings():
    df = P.parse_cibacopa_standings(gen.fixture("standings"))
    assert df["position"].to_list() == list(range(1, 12)) and df["season_id"].unique().to_list() == [13]
    assert (df["wins"] + df["losses"] == df["games"]).all() and df["points_for"].sum() == df["points_against"].sum()
    assert df["win_percentage"].is_sorted(descending=True) and df["streak"].min() < 0


def test_players():
    df = P.parse_cibacopa_players(gen.fixture("players"))
    assert df.height == df["player_id"].n_unique() == 336 and df["is_active"].all()
    assert df["height_cm"].drop_nulls().median() > 185 and df["height_cm"].null_count() == 97  # 0 on the site is null


@pytest.mark.parametrize("short", SHORTS)
@pytest.mark.parametrize("bad", [{}, [], None, "x", 7, [1, 2], {"rows": []}, {"rows": {}}, {"rows": {"entries": 1}}])
def test_empty_or_malformed_input_is_the_typed_zero_row_frame(short, bad):
    df = _parser(short)(bad)
    assert df.height == 0 and dict(df.schema) == P.SCHEMAS[short]


@pytest.mark.parametrize("short", SHORTS)
def test_frames_match_the_schema_in_polars_and_pandas(short):
    import pandas as pd

    df = _parser(short)(gen.fixture(short))
    assert df.height and dict(df.schema) == P.SCHEMAS[short]
    out = _parser(short)(gen.fixture(short), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and list(out.columns) == list(P.SCHEMAS[short])
    doc = _parser(short).__doc__ or ""
    assert all(part in doc for part in ("Args:", "Returns:", "Example:", "::"))


def test_schemas_and_descriptions_cover_every_column():
    notes = yaml.safe_load(gen.NOTES.read_text(encoding="utf-8"))
    manual = yaml.safe_load((ROOT / "tools/codegen/manual_column_descriptions.yaml").read_text(encoding="utf-8"))
    for short, columns in P.SCHEMAS.items():
        path = ROOT / "tools/codegen/schemas/native/cibacopa" / f"{short}.yaml"
        schema = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert [c["name"] for c in schema["columns"]] == list(columns)
        assert set(notes[f"cibacopa_{short}"]) == set(columns)
        assert manual[f"cibacopa_{short}"] == notes[f"cibacopa_{short}"]


def test_the_wrapper_module_is_the_rendered_yaml(tmp_path):
    import generate
    import spec

    api = spec.load_flat_api(ROOT / "tools/codegen/endpoints/cibacopa.yaml", {})
    out = tmp_path / f"{api.module}.py"
    out.write_text(generate.render_flat_module(api, league_prefix="cibacopa"), encoding="utf-8", newline="\n")
    generate._ruff_format_dir(tmp_path)
    live = (ROOT / "sportsdataverse/basketball/cibacopa/cibacopa.py").read_text(encoding="utf-8")
    assert live == out.read_text(encoding="utf-8")
    assert set(re.findall(r"^def (cibacopa_\w+)\(", live, re.M)) == {f"cibacopa_{s}" for s in SHORTS}


class Site(HTTPAdapter):
    def __init__(self, status: int, body: Any) -> None:
        super().__init__()
        self.status, self.body = status, body
        self.urls: List[str] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        self.urls.append(str(request.url))
        resp = requests.Response()
        resp.status_code, resp._content = self.status, json.dumps(self.body).encode("utf-8")
        resp.url, resp.request, resp.encoding = str(request.url), request, "utf-8"
        return resp


@pytest.fixture
def site(monkeypatch):
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, *a, **k: None)
    monkeypatch.setattr(dl_utils.time, "sleep", lambda s: None)

    def install(status: int, body: Any) -> Site:
        adapter = Site(status, body)
        session = basketball_runtime.PoliteSession()
        session.mount("https://", adapter)
        monkeypatch.setattr(R, "SESSION", session)
        return adapter

    return install


def test_the_game_list_is_asked_for_whole(site):
    adapter = site(200, [{"id": 5, "date": "2026-02-14"}])
    assert pkg.cibacopa_games()["game_id"].to_list() == [5]
    assert adapter.urls == ["https://cibacopa.mx/api/public/games?limit=5000"]
    site(200, [{"id": i} for i in range(R.GAMES_LIMIT)])
    with pytest.raises(AssetFetchError, match="limit"):
        pkg.cibacopa_games()


def test_a_query_is_refused_not_dropped(site):
    adapter = site(200, [])
    with pytest.raises(TypeError, match="page"):
        pkg.cibacopa_teams(params={"page": 2})
    assert adapter.urls == []


@pytest.mark.parametrize(
    "status,body,error",
    [(404, {}, NoDataError), (403, {}, AssetFetchError), (200, [], NoDataError), (200, {"a": 1}, AssetFetchError)],
)
def test_wrong_answers(site, status, body, error):
    adapter = site(status, body)
    with pytest.raises(error):
        pkg.cibacopa_teams()
    assert adapter.urls == ["https://cibacopa.mx/api/public/teams"]
