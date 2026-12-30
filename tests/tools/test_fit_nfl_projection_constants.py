"""The rewritten NFL fitting scripts give the constants that ship, from the committed fixtures."""

from __future__ import annotations

import pytest

from tools.models.nfl_prediction import fit_props
from tools.models.nfl_projection import fit_constants


@pytest.mark.parametrize("fit", ["availability", "fantasy", "draft"])
def test_projection_constants_come_out_again(fit: str, capsys: pytest.CaptureFixture[str]) -> None:
    assert fit_constants.main([fit]) == 0, capsys.readouterr().out


def test_prop_constants_come_out_again(capsys: pytest.CaptureFixture[str]) -> None:
    assert fit_props.main(["priors", "kappas"]) == 0, capsys.readouterr().out


def test_the_check_can_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fit_constants.nfl_availability, "AVAIL_RECAL", (0.2, 0.7))
    assert fit_constants.main(["availability"]) == 1
