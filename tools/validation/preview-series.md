<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Rehearse independent pull requests](#rehearse-independent-pull-requests)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Rehearse independent pull requests

Run from the repository root with a full Git checkout and trusted local commits.
Fetch the desired heads and record their full IDs from GitHub before starting.
Choose a new directory outside the checkout. Use the heads in review order.

```sh
git fetch origin main
git fetch origin pull/2055/head pull/2056/head
python -m tools.preview_series --base "$BASE_SHA" --out ../candidate "$FIRST_SHA" "$SECOND_SHA" > ../candidate.json
```

Keep the JSON manifest next to the results. It records the resolved base, each
head and its merge base, and the affected paths. The tool uses a private index.
The export has no Git metadata. It excludes local edits and never updates branches.
Use independent heads targeting the same base branch. A stacked series would
repeat ancestor changes. Overlapping or invalid patches may fail even if GitHub
could combine them. Investigate the overlap before retrying with a fresh directory.

Use the same locked environment for both profiles. From the original checkout,
use the exported candidate's launcher and captured inputs for both revisions.
An older launcher can silently miss newly added panels. The strict flag stops
a rehearsal when the source inventory cannot be joined.

```sh
python ../candidate/tools/pr_data_diff.py profile --require-source-plan --src ../base --out ../before
python ../candidate/tools/pr_data_diff.py profile --require-source-plan --src ../candidate --out ../after
python ../candidate/tools/pr_data_diff.py diff --base ../before --head ../after --md ../summary.md --full ../details.md
(cd ../candidate && python tools/codegen/generate.py --check)
```

Review the uncovered targets and run the affected provider suites from the export.
Record each head link beside the profile comparison since the export lacks a SHA.
After clearance and integration, fetch main and run
`python -m tools.main_checks --contains "$MERGE_SHA"`. Link the resulting revision
and both job logs. Record offline and whole-game pass and skip counts separately.
An earlier verified push remains historical evidence when a newer run is cancelled.
