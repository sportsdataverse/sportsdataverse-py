<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Reviewing merged work](#reviewing-merged-work)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Reviewing merged work

Use a sibling directory for worktrees. Keep captures, wheels, logs, caches and audit reports outside the source checkout. For example, in PowerShell use a new temporary directory for each run.

```powershell
$run = New-Item -ItemType Directory -Path (Join-Path $env:TEMP ([guid]::NewGuid().ToString()))
$env:PYTHONPYCACHEPREFIX = Join-Path $run.FullName 'bytecode'
python tools/worktree_audit.py 1826 1799 > (Join-Path $run.FullName 'review.json')
uv build --wheel --out-dir (Join-Path $run.FullName 'wheels')
```

The audit reads Git and GitHub for the given PRs. Run it in the canonical checkout after fetching main. A missing head, a fork, a different tip, a squash or cherry-pick, an active dependency, ignored data or local edits require manual review. An empty blocker list is only a review candidate. Check submodules, local tracking settings and any external consumers too.

Before separately approved cleanup, save the report and recovery references outside the tree. Recheck branch tips, ancestry, open PRs and the entire worktree status immediately before acting. If anything has changed, stop. Never infer a branch's contents from its name. Keep release artifacts tied to the exact commit, locked dependencies and capture hashes.
