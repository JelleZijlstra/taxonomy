# Review and validation options

Read this file for filtered review, detailed lint diagnostics, or an explanation of the
user's interactive application workflow. Generation remains read-only; interactive
editing and application require the user's explicit authorization.

## Virtual lint diagnostics

Prefer the complete-proposal snapshot check, including Article/ItemFile creation:

```bash
CLIRM_READONLY=1 /Users/jelle/py/venvs/taxonomy314/bin/python \
  scripts/apply_recommendations.py recs/manifests/<file>.jsonl \
  --review --review-manual --simulate-apply --dry-run
```

`--simulate-apply` uses SQLite's backup API to read a consistent snapshot, including
committed WAL data. A separate process applies the manifest and the same automatic
cleanup used after real application to that disposable database. New CEs are visible to
reverse queries, related Names are linted, and structured fixes can create Names. It
retains the normal bounded retry scheduling and runs one final non-mutating pass over
all affected/discovered objects so earlier, now-resolved messages are omitted.

The caller and source database remain read-only. Only the child process enables writes,
against its private snapshot; network access, external file writes and interactive input
are blocked. Article/ItemFile intake runs on private file copies, and PDF text
extraction and indexing use temporary stores. Existing source files remain available
read-only. The snapshot and private files are deleted afterward, including on failure.
No library or intake files are moved. File replacement and discard actions
(`replace_article_file` and `move_to_not_cataloged`) remain unsupported; use ordinary
virtual lint for those manifests. Edits to existing Article metadata are supported.
Application/editing flags and `--skip-invalid` cannot be combined with this mode.

Read `SIMULATION_SUMMARY` for applied structured fixes, created objects, final
diagnostic counts, execution failures and the cleanup limit. `SIMULATION_ISSUES`
contains the final unresolved findings. `SIMULATION_INCOMPLETE` lists skipped offline
checks and blocked operations. Exit zero means the simulation completed, not that every
lint check passed; execution failures, blocked operations and reaching the cleanup limit
produce a nonzero exit. Manual-review rows still require decisions. Snapshot-created IDs
are temporary and must not be copied into recommendations.

The snapshot reflects the database at its start. Concurrent real application can make
guards stale in a later run; do not bypass those guards or replay an already applied
campaign merely to reconstruct an obsolete before-state.

Use `--virtual-lint` to inspect the full lint process. Its `VIRTUAL_LINT_AUTOFIXABLE`,
`VIRTUAL_AUTOFIX_SIMULATED`, and `VIRTUAL_AUTOFIX_DEFERRED` findings are derived lint
work and must not be duplicated as manifest edits. Investigate `VIRTUAL_LINT_ISSUES`
with snapshot simulation before classifying dependent findings as manifest errors or
manual decisions. In-memory database queries may not see newly proposed objects, so
identify graph limitations rather than weakening source evidence.

## Review and application modes

Static review keeps one summary row per recommendation and adds indented, untruncated
details: generic creation fields and match guards, schema-v2 guarded operations, Article
and Taxon creation fields, Location and type-locality changes, coverage guards and
members, and the evidence attached to every `manual_review` row. To limit the review to
particular actions, repeat `--review-action`:

```bash
python scripts/apply_recommendations.py recs/manifests/<file>.jsonl --review \
    --review-action manual_review
```

For a manifest containing unresolved rows or actionable rows with important review
caveats, inspect their complete notes with:

```bash
python scripts/apply_recommendations.py recs/manifests/<file>.jsonl --review-manual
```

To make an explicit decision on every row, use the interactive review mode:

```bash
python scripts/apply_recommendations.py recs/manifests/<file>.jsonl --review-each
```

It visits rows in manifest order. `yes` queues the row for application, `no` skips it,
and `edit` opens the affected existing object and skips the automated row. Direct
editing is unavailable for `create_object` rows. After the final choice, the selected
rows are rebuilt and validated together before any automated write; this preserves
object-reference dependencies and accounts for changes made in editors.

Operation flags may be combined. Static `--review` and `--review-manual` output runs
first, followed by requested virtual lint and `--dry-run`, then `--apply` or
`--review-each`, post-apply cleanup, and finally `--edit-manual`. For example,
`--review-manual --review-each --edit-manual` prints the complete unresolved notes,
reviews every row interactively, applies the accepted subset, and then opens all
manual-review objects. Only `--apply` and `--review-each` are incompatible because they
respectively mean applying every row and selecting individual rows.

To work through unresolved rows interactively after validating the complete manifest,
print each full manual-review note and open its database object editor:

```bash
python scripts/apply_recommendations.py recs/manifests/<file>.jsonl --edit-manual
```
