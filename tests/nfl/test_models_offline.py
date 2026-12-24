"""Offline model availability for `enrich_nfl_pbp` (C-M15; ledger gate offline-model-tests).

The wheel does not ship three of the boosters the default enrichment uses: `xyac_model.ubj` (xYAC) and the
nfl4th `fd_model.ubj` / `wp_model.ubj` (fourth-down step); they download on first use. Offline with an
empty cache, the owner's ruling is WARN (one warning per missing artifact) plus a strict mode that RAISES
(task 4.6: `strict=True` / `SDV_PY_MODELS_STRICT=1`, which the producer cron turns on). Before 4.6 xYAC warned
once but the fourth-down step emitted nothing and returned all-null `go_wp` / `fg_wp` / `punt_wp` (the audit
measured 0/163 on 2012_01_ATL_KC), and there was no strict mode.

Input: one real nflverse game (`tests/nfl/fixtures/nflverse/2022_01_BUF_LA_full.parquet`, every column of
the nflverse-data `play_by_play_2022` release rows for that game; README there). The model cache is an
empty temp dir and `dl_utils.download` raises, so no test here can reach the network or the user's cache.
"""

from __future__ import annotations

import warnings
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

import sportsdataverse.dl_utils as dl_utils
from sportsdataverse.nfl import ep_wp, nfl_fourth_down
from sportsdataverse.nfl.config import get_config

GAME = Path(__file__).resolve().parent / "fixtures" / "nflverse" / "2022_01_BUF_LA_full.parquet"
DOWNLOADED = ("xyac_model.ubj", "fd_model.ubj", "wp_model.ubj")
# Upstream model outputs the release frame already carries; dropped so every value below is ours.
_MODEL_OUTPUTS = (
    "xyac_epa",
    "xyac_mean_yardage",
    "xyac_median_yardage",
    "xyac_success",
    "xyac_fd",
    "go_wp",
    "fg_wp",
    "punt_wp",
    "go_boost",
    "first_down_prob",
    "wp_succeed",
    "wp_fail",
)


@pytest.fixture
def offline(monkeypatch, tmp_path):
    """Empty model cache + a download that raises (records the URLs it was asked for)."""
    calls: list[str] = []

    def _no_network(url, *args, **kwargs):
        calls.append(url)
        raise ConnectionError(f"offline test: refused {url}")

    monkeypatch.setattr(get_config(), "cache_dir", tmp_path)
    monkeypatch.setattr(dl_utils, "download", _no_network)
    monkeypatch.setattr(get_config(), "verbose", False)
    monkeypatch.setattr(nfl_fourth_down, "_WARNED_MISSING", set())
    monkeypatch.delenv("SDV_PY_MODELS_STRICT", raising=False)
    ep_wp._load_model.cache_clear()
    yield calls
    ep_wp._load_model.cache_clear()


def _game() -> pl.DataFrame:
    df = pl.read_parquet(GAME)
    return df.drop([c for c in _MODEL_OUTPUTS if c in df.columns])


def _enrich_recording(df: pl.DataFrame):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = ep_wp.enrich_nfl_pbp(df)
    return out, [str(w.message) for w in caught]


def _naming(messages: list[str], artifact: str) -> list[str]:
    return [m for m in messages if artifact in m]


def test_offline_xyac_warns_once_and_no_model_is_reached(offline):
    out, messages = _enrich_recording(_game())
    assert set(offline) and all(u.endswith(DOWNLOADED) for u in offline), offline
    assert any(u.endswith("xyac_model.ubj") for u in offline)
    assert len(_naming(messages, "xyac_model.ubj")) == 1, messages
    fourth = out.filter(pl.col("down") == 4)
    assert fourth.height == 8
    # The documented degrade path: the decision columns exist and are null, never a crash.
    assert fourth["go_wp"].null_count() == fourth.height
    print("OFFLINE_XYAC_WARNS_ONCE_OK", len(offline), "download attempts refused")


@pytest.mark.parametrize("artifact", ["fd_model.ubj", "wp_model.ubj"])
def test_offline_fourth_down_warns_once_per_missing_model(offline, artifact):
    _, messages = _enrich_recording(_game())
    assert len(_naming(messages, artifact)) == 1, f"{artifact}: {messages}"


@pytest.mark.parametrize("how", ["env", "kwarg"])
def test_offline_strict_mode_raises(offline, monkeypatch, how):
    if how == "env":
        monkeypatch.setenv("SDV_PY_MODELS_STRICT", "1")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            ep_wp.enrich_nfl_pbp(_game(), **({"strict": True} if how == "kwarg" else {}))
    except Exception as exc:  # noqa: BLE001 - any raise naming the missing model satisfies the contract
        assert any(a in str(exc) for a in DOWNLOADED), exc
        return
    raise AssertionError("strict mode returned a frame with a missing model")


@pytest.mark.parametrize("artifact", ["fd_model.ubj", "wp_model.ubj"])
def test_offline_strict_fourth_down_names_its_model(offline, monkeypatch, artifact):
    """With xYAC present, strict mode still refuses the fourth-down step, naming the nfl4th model."""
    monkeypatch.setattr(ep_wp, "calculate_xyac", lambda raw, models_dir=None: raw)
    calls_before = list(offline)
    with pytest.raises(FileNotFoundError, match="fd_model.ubj"):
        ep_wp.enrich_nfl_pbp(_game(), strict=True)
    assert any(u.endswith("fd_model.ubj") for u in offline[len(calls_before) :])
    # the ESPN path and direct get_4th_down_probs callers read the env flag through _try_load
    monkeypatch.setenv("SDV_PY_MODELS_STRICT", "1")
    with pytest.raises(FileNotFoundError, match=artifact):
        nfl_fourth_down._try_load(artifact)


def test_offline_strict_xyac_names_its_model(offline):
    """Strict mode refuses the xYAC step on its own (the fourth-down step off)."""
    with pytest.raises(FileNotFoundError, match="xyac_model.ubj"):
        ep_wp.enrich_nfl_pbp(_game(), strict=True, add_fourth_down=False)


ESPN_SUMMARY = Path(__file__).resolve().parent / "fixtures" / "summary_401872922.json"


def _espn_process(monkeypatch):
    """The ESPN path (``NFLPlayProcess``) on a real committed summary, every request refused."""
    import json

    import sportsdataverse.nfl.nfl_pbp as nfl_pbp

    def _no_network(*a, **k):
        raise AssertionError("network call on the offline ESPN path")

    monkeypatch.setattr(nfl_pbp, "download", _no_network)
    proc = nfl_pbp.NFLPlayProcess(gameId=401872922, join_participants=False)
    proc.espn_nfl_pbp(summary=json.loads(ESPN_SUMMARY.read_text(encoding="utf-8")))
    return proc


def test_espn_path_strict_env_raises_on_missing_fourth_down_model(offline, monkeypatch):
    """SDV_PY_MODELS_STRICT=1 reaches NFLPlayProcess: its fourth-down step re-raises instead of nulling."""
    proc = _espn_process(monkeypatch)
    monkeypatch.setenv("SDV_PY_MODELS_STRICT", "1")
    with pytest.raises(FileNotFoundError, match="fd_model.ubj"):
        proc.run_processing_pipeline()


def test_espn_path_strict_env_raises_on_missing_xpass_model(offline, monkeypatch):
    """The bundled xpass booster cannot go missing in the wheel, so its absence is simulated at the call."""
    import sportsdataverse.nfl.nfl_pbp as nfl_pbp

    def _missing(*a, **k):
        raise FileNotFoundError("NFL model 'xpass_model.ubj' not found")

    proc = _espn_process(monkeypatch)
    monkeypatch.setattr(nfl_pbp, "calculate_xpass", _missing)
    monkeypatch.setenv("SDV_PY_MODELS_STRICT", "1")
    with pytest.raises(FileNotFoundError, match="xpass_model.ubj"):
        proc.run_processing_pipeline()


def _missing_xpass(*a, **k):
    raise FileNotFoundError("NFL model 'xpass_model.ubj' not found")


@pytest.mark.parametrize("keep_prior", [True, False])
def test_enrich_missing_xpass_strict_raises_else_warns_and_nulls(offline, monkeypatch, keep_prior):
    """The bundled xpass booster cannot go missing in the wheel, so its absence is simulated at the call."""
    monkeypatch.setattr(ep_wp, "calculate_xpass", _missing_xpass)
    game = _game()
    if keep_prior:
        assert all(game[c].null_count() < game.height for c in ("xpass", "pass_oe"))
    else:
        game = game.drop(["xpass", "pass_oe"])
    with pytest.raises(FileNotFoundError, match="xpass_model.ubj"):
        ep_wp.enrich_nfl_pbp(game, strict=True, add_fourth_down=False)
    out, messages = _enrich_recording(game)
    assert len([m for m in messages if "skipping xpass step" in m]) == 1, messages
    assert out["xpass"].null_count() == out.height and out["pass_oe"].null_count() == out.height


def _only_fd_model(name, *a, **k):
    if name == "fd_model.ubj":
        return object()
    raise FileNotFoundError(f"Could not obtain '{name}' (offline test)")


def test_strict_fourth_down_names_a_missing_wp_model(offline, monkeypatch):
    """fd_model resolves but the nfl4th wp_model does not: strict refuses up front, naming wp_model.ubj."""
    with monkeypatch.context() as m:  # undone before the fixture clears the real loader's cache
        m.setattr(ep_wp, "_load_model", _only_fd_model)
        with pytest.raises(FileNotFoundError, match="wp_model.ubj"):
            ep_wp._add_fourth_down_decisions(_game(), strict=True)


def test_strict_fourth_down_lets_a_scoring_error_through(offline, monkeypatch):
    """Both models resolve but scoring fails (a card mismatch, a corrupt booster): strict raises, else warns."""

    def _card_mismatch(frame):
        raise ValueError("wp_model.ubj was trained with spread_time_decay_exponent=-3.0")

    with monkeypatch.context() as m:  # undone before the fixture clears the real loader's cache
        m.setattr(ep_wp, "_load_model", lambda name, *a, **k: object())
        m.setattr(nfl_fourth_down, "get_4th_down_probs", _card_mismatch)
        with pytest.raises(ValueError, match="spread_time_decay_exponent"):
            ep_wp._add_fourth_down_decisions(_game(), strict=True)
        with pytest.warns(RuntimeWarning, match="skipping 4th-down decision step"):
            out = ep_wp._add_fourth_down_decisions(_game())
    assert out["go_wp"].null_count() == out.height


def test_download_on_demand_models_come_from_the_nfl_model_artifacts_bundle():
    """The fourth-down pair left the frozen nfl_4th_down_models tag for the bundle nfl-data publishes."""
    for name in DOWNLOADED:
        assert ep_wp._MODEL_URLS[name].endswith(f"/releases/download/nfl_model_artifacts/{name}"), name


@pytest.mark.parametrize("artifact", ["fd_model.ubj", "wp_model.ubj"])
def test_a_copy_cached_from_the_old_tag_is_never_read(offline, tmp_path, artifact):
    """Before the repoint the pair cached at <cache>/models/<name>; that copy is the frozen tag's booster."""
    stale = tmp_path / "models" / artifact
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"the nfl_4th_down_models booster")  # loading it would raise an XGBoostError
    assert ep_wp._model_cache_path(artifact) == tmp_path / "models" / "nfl_model_artifacts" / artifact
    with pytest.raises(FileNotFoundError, match="nfl_model_artifacts"):
        ep_wp._load_model(artifact)
    assert offline == [ep_wp._MODEL_URLS[artifact]]  # it went to the bundle instead
    assert not nfl_fourth_down._on_disk(artifact)


def test_a_downloaded_model_is_cached_under_its_tag(offline, tmp_path, monkeypatch):
    import xgboost

    booster = xgboost.train({"objective": "binary:logistic"}, xgboost.DMatrix([[0.0], [1.0]], label=[0, 1]), 1)
    body = bytes(booster.save_raw("ubj"))
    monkeypatch.setattr(dl_utils, "download", lambda url, *a, **k: SimpleNamespace(status_code=200, content=body))
    ep_wp._load_model("wp_model.ubj")
    assert (tmp_path / "models" / "nfl_model_artifacts" / "wp_model.ubj").read_bytes() == body
    assert not (tmp_path / "models" / "wp_model.ubj").exists()
    assert nfl_fourth_down._on_disk("wp_model.ubj")


def _serve_a_booster(monkeypatch) -> bytes:
    """Answer every model download with a small real booster; returns its bytes."""
    import xgboost

    booster = xgboost.train({"objective": "binary:logistic"}, xgboost.DMatrix([[0.0], [1.0]], label=[0, 1]), 1)
    body = bytes(booster.save_raw("ubj"))
    monkeypatch.setattr(dl_utils, "download", lambda url, *a, **k: SimpleNamespace(status_code=200, content=body))
    return body


def test_two_workers_downloading_one_model_both_load_it(offline, tmp_path, monkeypatch):
    """NM-0273: nfl-data's two spawned workers fetched fd_model / wp_model into one cache at once.

    They shared ``<name>.tmp``, so the second writer truncated the first's file and renamed it away: one
    worker loaded a 0-byte booster, the other's ``os.replace`` found no temp file, and the first game each
    worker scored published null go/fg WP. The overlap is forced here: the first loader's rename runs a
    whole second, uncached loader (another process's ``_load_model``) before it lands, and the first
    loader's temp file must come through that untouched.
    """
    import os

    import xgboost

    body = _serve_a_booster(monkeypatch)
    real_replace, second, temps, first_temp_after = os.replace, [], [], []

    def _replace_after_a_second_worker(src, dst):
        temps.append(Path(src))
        if not second:  # only the first loader's rename yields to the second worker
            second.append(None)  # set before the call: the second loader's own rename must not recurse
            second[0] = ep_wp._load_model_cached.__wrapped__("wp_model.ubj", None)
            # snapshot, asserted outside: the loader under test swallows what this hook raises
            first_temp_after.append(temps[0].read_bytes() if temps[0].exists() else None)
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _replace_after_a_second_worker)
    first = ep_wp._load_model_cached.__wrapped__("wp_model.ubj", None)
    assert isinstance(first, xgboost.Booster) and isinstance(second[0], xgboost.Booster)
    # a shared temp name would have been truncated, rewritten and renamed away by the second worker
    assert first_temp_after == [body]
    assert len(temps) == 2 and temps[0] != temps[1]
    cache = tmp_path / "models" / "nfl_model_artifacts"
    assert (cache / "wp_model.ubj").read_bytes() == body
    if os.name == "posix":  # mkstemp makes 0600; the cache keeps the mode open() gave
        assert (cache / "wp_model.ubj").stat().st_mode & 0o777 == 0o644
    assert sorted(p.name for p in cache.iterdir()) == ["wp_model.ubj"]  # no temp file left behind


@pytest.mark.parametrize("dest_exists", [True, False])
def test_a_refused_rename_loads_the_model_another_worker_placed(offline, tmp_path, monkeypatch, dest_exists):
    """Windows refuses ``os.replace`` onto a file another worker is reading; that file is a whole model.

    With no model at the destination the refusal is a real failure and surfaces as ``FileNotFoundError``.
    """
    import os

    import xgboost

    body = _serve_a_booster(monkeypatch)
    cache = tmp_path / "models" / "nfl_model_artifacts"
    replaced = []

    def _sharing_violation(src, dst):
        replaced.append(dst)
        if dest_exists:  # the other worker's rename landed first and it is reading the model now
            Path(dst).write_bytes(body)
        raise PermissionError(13, "The process cannot access the file because it is being used", str(dst))

    monkeypatch.setattr(os, "replace", _sharing_violation)
    if dest_exists:
        assert isinstance(ep_wp._load_model_cached.__wrapped__("wp_model.ubj", None), xgboost.Booster)
    else:
        with pytest.raises(FileNotFoundError, match="being used"):
            ep_wp._load_model_cached.__wrapped__("wp_model.ubj", None)
    assert len(replaced) == 1  # it downloaded and tried the rename, not a cache hit
    assert [p.name for p in cache.iterdir()] == (["wp_model.ubj"] if dest_exists else [])  # no temp file left


def test_model_cache_uses_live_config(monkeypatch, tmp_path):
    monkeypatch.setattr(get_config(), "cache_dir", tmp_path)
    assert ep_wp._model_cache_dir() == tmp_path / "models"
    monkeypatch.setattr(get_config(), "cache_dir", None)
    with pytest.raises(TypeError, match="cache_dir"):
        ep_wp._model_cache_dir()
