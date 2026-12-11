"""releases.yaml ``season_types``: validation, rendering and the manifest's own entries."""

from __future__ import annotations

import inspect

import pytest

from tools.codegen import generate, spec

_LOADERS = spec.load_releases(generate.ENDPOINTS / "releases.yaml").loaders
_BASES = spec.load_releases(generate.ENDPOINTS / "releases.yaml").bases


def _raw(**kw):
    return {"fn": "load_x", "url": "t/x_{season}.parquet", **kw}


@pytest.mark.parametrize(
    "raw, match",
    [
        (_raw(url="t/x.parquet", season_types={"postseason": "t/x_post.parquet"}), "per-season url"),
        (_raw(season_types={"regular": "t/x_r_{season}.parquet"}), "must not name 'regular'"),
        (_raw(season_types={"post-season": "t/x_p_{season}.parquet"}), "not an identifier"),
        (_raw(season_types={"postseason": "t/x_p.parquet"}), "same season token"),
        (_raw(season_types={"postseason": "t/x_p_{season + 1}.parquet"}), "same season token"),
        (_raw(season_types={"postseason": "t/x_p_{season}_{season + 1}.parquet"}), "same season token"),
        (_raw(season_types={True: "t/x_p_{season}.parquet"}), "not an identifier"),
        (_raw(season_types={"postseason": None}), "same season token"),
        (_raw(deprecated_for="load_y", season_types={"postseason": "t/x_p_{season}.parquet"}), "deprecated or stub"),
        (_raw(stub=True, season_types={"postseason": "t/x_p_{season}.parquet"}), "deprecated or stub"),
    ],
)
def test_invalid_season_types_rejected(raw, match):
    with pytest.raises(ValueError, match=match):
        spec._season_types(raw)


def test_absent_season_types_is_empty():
    assert spec._season_types(_raw()) == {}


def test_rendered_loader_routes_each_season_type():
    ld = spec.Loader(
        fn="load_x",
        league="mlb",
        base="b",
        url="t/x_{season}.parquet",
        tag="t",
        min_season=2015,
        season_types={"postseason": "t/x_postseason_{season}.parquet"},
    )
    src = generate.render_loader_module("mlb", [ld], {"b": "https://h/"})
    assert 'def load_x(seasons, return_as_pandas: bool = False, *, season_type: str = "regular"):' in src
    assert "if season_type == 'postseason':" in src
    assert 'f"https://h/t/x_postseason_{season}.parquet"' in src
    assert "if season_type not in ('regular', 'postseason'):" in src
    ns: dict = {}
    exec(compile(src, "<rendered>", "exec"), ns)  # the rendered module is valid Python
    seen: list[str] = []
    ns["_read_release_parquet"] = lambda url: seen.append(url)  # every season 404s
    with pytest.warns(UserWarning, match=r"no data for season\(s\) \[2016\] \(season_type='postseason'; skipped\)"):
        ns["load_x"](2016, season_type="postseason")
    assert seen == ["https://h/t/x_postseason_2016.parquet"]
    doc = generate._build_loader_docstring(ld)
    assert "season_type: one of ``'regular'``, ``'postseason'`` (keyword only)" in doc
    assert "``'postseason'`` -> ``x_postseason_{season}.parquet``." in doc
    assert "ValueError: if ``season_type`` is not one of the choices above." in doc


def test_loader_without_season_types_keeps_its_signature():
    ld = spec.Loader(fn="load_y", league="mlb", base="b", url="t/y_{season}.parquet", tag="t")
    src = generate.render_loader_module("mlb", [ld], {"b": "https://h/"})
    assert "def load_y(seasons, return_as_pandas: bool = False):" in src
    assert "season_type" not in src


def test_manifest_season_types_are_the_mlb_postseason_stems():
    typed = {ld.fn: ld for ld in _LOADERS if ld.season_types}
    assert sorted(typed) == sorted(
        [
            "load_mlb_catcher_framing",
            "load_mlb_command_plus",
            "load_mlb_expected_hr",
            "load_mlb_expected_stats",
            "load_mlb_oaa",
            "load_mlb_oaa_direction",
            "load_mlb_stuff_plus",
            "load_mlb_xera",
        ]
    )
    for ld in typed.values():
        assert list(ld.season_types) == ["postseason"]
        assert ld.season_types["postseason"] == ld.url.replace("_{season}", "_postseason_{season}")


def test_generated_mlb_loaders_expose_the_keyword():
    import sportsdataverse.mlb.mlb_loaders as ml

    for ld in _LOADERS:
        if ld.league != "mlb" or ld.stub:
            continue
        params = inspect.signature(getattr(ml, ld.fn)).parameters
        if ld.season_types:
            assert params["season_type"].kind is inspect.Parameter.KEYWORD_ONLY
            assert params["season_type"].default == "regular"
        else:
            assert "season_type" not in params
