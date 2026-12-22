"""Schema-selected basketball captures for the offline PR comparison."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from . import (
    gen_aba,
    gen_cba,
    gen_easl,
    gen_fiba,
    gen_kbl,
    gen_kzs,
    gen_scb,
    gen_sportpress,
    gen_tbf,
    gen_vtb,
    gen_wjbl,
)
from .gen_soccer_common import ROOT

FIXTURES = ROOT / "tests" / "fixtures"


@dataclass(frozen=True)
class Capture:
    label: str
    path: Path
    request: dict[str, Any] | None = None
    transform: str = ""


def cases() -> Iterator[Capture]:
    """Use the generator selections, including request stamps and full game bodies."""
    for short, aba in gen_aba.ENDPOINTS.items():
        fixture = aba[3]
        transform = "aba_rows" if fixture.request is not None else ""
        yield Capture(f"aba.{short}", gen_aba.FIXTURES / fixture.name, fixture.request, transform)
    for short, vtb in gen_vtb.INFOBASKET.items():
        for rel, ctx in vtb[3]:
            yield Capture(f"vtb_infobasket.{short}", FIXTURES / "vtb_infobasket" / rel, ctx, "items")
    for short, gdap in gen_fiba.GDAP.items():
        for name in gdap["fixtures"]:
            yield Capture(f"fiba_gdap.{short}", FIXTURES / "fiba_gdap" / name)
    for short, sportpress in gen_sportpress.ENDPOINTS.items():
        src = sportpress[3]
        yield Capture(f"sportpress.{short}", gen_sportpress.fixture_path(src), src[2], "data")
    for short in gen_cba.ENDPOINTS:
        req = {"schedule_id": gen_cba.GAME_ID} if short in gen_cba.STAMPED else None
        yield Capture(f"cba.{short}", gen_cba.fixture_path(short), req, "cba_pages" if short == "pbp" else "")
    for short, tbf in gen_tbf.ENDPOINTS.items():
        yield Capture(f"tbf.{short}", tbf[2].path, tbf[2].request)
    for short, scb in gen_scb.ENDPOINTS.items():
        yield Capture(f"scb.{short}", gen_scb.FIXTURES / scb[3], scb[4], "scb_request")
    for short, wjbl in gen_wjbl.ENDPOINTS.items():
        for rel in wjbl[2]:
            yield Capture(f"wjbl.{short}", gen_wjbl.FIXTURES / rel)
    for short, easl in gen_easl.ENDPOINTS.items():
        for rel, request in easl[2]:
            yield Capture(f"easl.{short}", gen_easl.FIXTURES / rel, request, "items")
    for short, kbl in gen_kbl.ENDPOINTS.items():
        for rel, request in kbl[2]:
            yield Capture(f"kbl.{short}", gen_kbl.FIXTURES / rel, request, "items")
    for short, kzs in gen_kzs.ENDPOINTS.items():
        for rel, request in kzs[2]:
            yield Capture(f"kzs.{short}", gen_kzs.FIXTURES / rel, request, "kzs_envelope")
