"""Report alert 161 against each locked Pillow resolution. Never change the lock."""

from __future__ import annotations

import json
from pathlib import Path

from packaging.specifiers import SpecifierSet

try:
    import tomllib
except ImportError:
    import tomli as tomllib

if __package__:
    from .main_checks import api
else:
    from main_checks import api


def resolution_report(alert, packages):
    if alert["dependency"]["package"]["name"].lower() != "pillow":
        raise ValueError("unexpected dependency for alert 161")
    advisory = alert["security_vulnerability"]
    affected = SpecifierSet(advisory["vulnerable_version_range"])
    paths = [
        {
            "version": package["version"],
            "markers": package.get("resolution-markers", []),
            "affected": affected.contains(package["version"], prereleases=True),
        }
        for package in packages
        if package["name"].lower() == "pillow"
    ]
    if not paths:
        raise ValueError("missing Pillow resolution")
    return {
        "state": alert["state"],
        "first_patch": (advisory["first_patched_version"] or {}).get("identifier"),
        "resolutions": paths,
        "alert_fixed_and_lock_clear": alert["state"] == "fixed" and not any(path["affected"] for path in paths),
    }


if __name__ == "__main__":
    with Path(__file__).resolve().parents[1].joinpath("uv.lock").open("rb") as stream:
        lock = tomllib.load(stream)
    report = resolution_report(api("dependabot/alerts/161"), lock["package"])
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["alert_fixed_and_lock_clear"] else 1)
