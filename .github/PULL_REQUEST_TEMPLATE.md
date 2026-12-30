<!-- DOCTOC SKIP -->
## Summary

<!--
Brief explanation of WHAT this PR changes and WHY. Aim for 1-3 sentences in
plain English. Avoid implementation details — those live in the diff.
-->

## Changes

<!-- Bullet list of the substantive changes. -->

-

## Type of change

- [ ] Bug fix (non-breaking)
- [ ] New feature (non-breaking)
- [ ] Breaking change (existing API surface changes)
- [ ] Documentation only
- [ ] Test only
- [ ] Refactor (no behavior change)
- [ ] Tooling / CI / packaging

## Test plan

<!--
How did you verify this works? Bullet list of commands run / scenarios
exercised. Live tests should be gated by SDV_PY_LIVE_TESTS=1 (stats.nba.com /
stats.wnba.com live tests by SDV_PY_NBA_STATS_LIVE=1 instead); offline
tests should pass without it.
-->

- [ ] `uv run pytest tests/<scope>/` passes offline
- [ ] `SDV_PY_LIVE_TESTS=1 uv run pytest tests/<scope>/` passes (if data-touching)
- [ ] `SDV_PY_NBA_STATS_LIVE=1 uv run pytest tests/<scope>/` passes from a residential IP (if it touches `nba_stats` / `wnba_stats` / `nbagl_stats`)
- [ ] `uv run mypy` passes (new typed modules appended to the `[tool.mypy] files` ratchet; run it bare, since a path bypasses that list)
- [ ] `uv run --frozen ruff check --no-fix sportsdataverse/ tests/ tools/` passes

## Breaking changes

<!-- If "Breaking change" is checked above, describe the migration path. Otherwise: "None." -->

## Documentation

- [ ] Changelog fragment added (`changelog.d/<slug>.<group>.md`; see `changelog.d/README.md`)
- [ ] Docstring(s) updated
- [ ] CLAUDE.md / copilot-instructions.md updated (only if a convention or pattern changes)

## Checklist

- [ ] My code follows the project's [code standards](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/CONTRIBUTING.md#code-standards-for-new-modules).
- [ ] I have NOT included AI agents (Claude, Copilot, GPT, etc.) as commit co-authors.
- [ ] I have searched existing PRs to confirm this isn't a duplicate.
