<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Pillow dependency follow-up](#pillow-dependency-follow-up)
  - [Where the package is installed](#where-the-package-is-installed)
  - [Recheck and validate](#recheck-and-validate)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Pillow dependency follow-up

Dependabot [alert 161](https://github.com/sportsdataverse/sportsdataverse-py/security/dependabot/161)
covers ImageMath integer division and modulo. On December 22, 2026 GitHub listed no
patched release and PyPI listed 13.0.0 as latest. Keep the alert open and retain
both Python resolution branches until a compatible patch exists.

## Where the package is installed

- The PDF extra and test environment include pdfplumber. These environments can
  receive external documents. Keep PDF parsing separate from image rendering.
- The sportypy and sdvplot extras pull in plotting libraries. Treat downloaded
  logos and user-supplied images as external inputs. The all extra includes both paths.
- The library has no direct Python call to Pillow's ImageMath evaluator in this
  revision. This does not rule out use by an optional dependency or caller.

## Recheck and validate

Run `python tools/pillow_status.py` from an authenticated maintainer checkout.
It lists every resolution and its environment markers. Exit 1 keeps the follow-up
open until GitHub marks the alert fixed and every locked version falls outside
the affected range. A listed patch alone does not prove install compatibility.

For the original alert and the two dependency trees run

```sh
gh api repos/{owner}/{repo}/dependabot/alerts/161 --jq '[.state,.security_vulnerability.first_patched_version]'
uv tree --frozen --invert --package pillow --all-groups --depth 3
uv tree --frozen --python 3.10 --invert --package pillow --all-groups --depth 3
```

When GitHub names the first fixed release, the report checks that version on
PyPI. It lists non-yanked CPython wheels compatible with the initial release of
each minor from 3.10 through 3.15 on x86-64 Windows and manylinux through glibc
2.39. This preflight cannot verify a downstream lock or replace install tests.
Check later fixes and backports separately if any lane lacks a wheel.

After a compatible fix is listed, review the isolated Pillow lock update for
Python 3.10 and newer separately. Verify the frozen all-extras install, installed
3.10 wheel, real captured PDF extraction, plotting smoke tests, and both offline
CI jobs. Verify the alert state on main before recording a resolution. If there
is no supported 3.10 build, document that gap and seek a separate compatibility
decision. Do not drop the floor or dismiss the alert.
