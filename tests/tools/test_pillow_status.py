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
