from pathlib import Path

import pytest

from tools.pillow_status import resolution_report, tomllib


def test_both_pillow_paths_are_checked_against_alert_161():
    # GitHub response projection on 2026-12-23. Do not pin the live lock to affected versions.
    alert = {
        "state": "open",
        "dependency": {"package": {"name": "pillow"}},
        "security_vulnerability": {"first_patched_version": None, "vulnerable_version_range": "<= 13.0.0"},
    }
    with (Path(__file__).resolve().parents[2] / "uv.lock").open("rb") as stream:
        packages = tomllib.load(stream)["package"]
    report = resolution_report(alert, packages)
    assert not report["alert_fixed_and_lock_clear"]
    assert {p["version"] for p in report["resolutions"]} == {p["version"] for p in packages if p["name"] == "pillow"}
    assert report["first_patch"] is None
    captured = [dict(name="pillow", version=v) for v in ("12.3.0", "13.0.0")]
    assert not resolution_report(dict(alert, state="fixed"), captured)["alert_fixed_and_lock_clear"]
    with pytest.raises(ValueError):
        resolution_report(alert, [])


def test_wheel_compatibility_is_independent_of_alert_status():
    # PyPI release JSON on December 24, projected to x64 Windows and manylinux wheels.
    import json

    from tools.pillow_status import wheel_matrix

    captures = json.loads((Path(__file__).parents[1] / "fixtures/ci/pillow-wheels.json").read_bytes())
    older = wheel_matrix(captures["12.3.0"])
    newer = wheel_matrix(captures["13.0.0"])
    assert all(older["3.10"].values())
    assert not any(newer["3.10"].values())
    assert all(newer["3.13"].values())
    with pytest.raises(ValueError, match="unexpected Pillow wheel"):
        wheel_matrix(dict(captures["13.0.0"], urls=captures["12.3.0"]["urls"]))
