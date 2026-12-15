# Review and validation options

Read this file for filtered review, detailed lint diagnostics, or an explanation of the
user's interactive application workflow. Generation remains read-only; interactive
editing and application require the user's explicit authorization.

## Snapshot and virtual lint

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
No library or intake files are moved. For manifests containing `replace_article_file` or
`move_to_not_cataloged`, run full-manifest review and dry run with
`--virtual-lint-issues-only`. For a mixed bundle, also simulate a supported subset if it
preserves all dependencies and the proposed state being tested. Identify which rows and
interactions the snapshot did not cover. Application/editing flags and `--skip-invalid`
cannot be combined with simulation.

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

Use `--virtual-lint` to inspect autofixes and summaries omitted by the issues-only mode.
Treat `VIRTUAL_LINT_AUTOFIXABLE`, `VIRTUAL_AUTOFIX_SIMULATED`, and
`VIRTUAL_AUTOFIX_DEFERRED` as automatic cleanup work. Use the snapshot, where supported,
to confirm which fixes run and which `VIRTUAL_LINT_ISSUES` persist. In-memory queries
may miss proposed records and field changes. Verify suspected graph artifacts against
the projected state before deciding whether a change is needed.

## Resolve lint findings

1. Save the full validation output for the manifest revision. Review the complete
   `SIMULATION_ISSUES` or `VIRTUAL_LINT_ISSUES` output, including findings on related
   and newly created records. Check `SIMULATION_SUMMARY`, `SIMULATION_ERROR`, and
   `SIMULATION_INCOMPLETE` or `VIRTUAL_LINT_INCOMPLETE` for coverage gaps. Diagnose
   execution failures, blocked operations, and cleanup limits and retry where feasible.
2. Trace each residual finding to its lint rule, proposed record, and relevant evidence.
   Compare with live read-only state when needed to distinguish a pre-existing finding
   from a regression or a newly applicable rule. Fix the underlying data with guarded,
   source-backed changes wherever the task permits. Group shared causes while tracking
   every affected record. Use lint ignores only for documented exceptions supported by
   the rule and the evidence. Keep ordinary autofixes out of the manifest.
3. Check which skipped or resource-limited lints apply to the proposed records. Run
   focused, non-mutating checks when the resource is available. Use the proposed values
   and dependencies, including for records that have no live ID yet. Record which checks
   ran, any equivalent direct source verification, and specific access or tooling
   limits. Fix supported findings from this pass as well.
4. Rerun review, dry run and the applicable lint passes after the final edits. Confirm
   that fixes cleared the relevant diagnostics and investigate newly surfaced issues. In
   the coverage ledger, give every residual finding a record ID or manifest ref, lint
   code or message, evidence checked, and a disposition. For anything unresolved, give
   the specific blocker and next useful check. Use `manual_review` for an actual pending
   decision. Document substantiated pre-existing findings outside scope,
   source-supported uncertainty, and verified lint or projection defects so they remain
   visible. Report applicable unrun checks and execution failures separately.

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

A complete `--apply` run moves the manifest into `recs/manifests/archive/` after any
requested cleanup and manual editing, preserving its relative path under
`recs/manifests/`. The applicator prints the new path and uses a numbered filename if
needed to preserve an existing archive entry. The manifest stays in the active queue
after a failed or interrupted run or if any invalid rows were skipped.
`--no-edit-manual` leaves open decisions in the archived file after successful
application. Use `--keep-manifest` to leave a completed file in the active queue.
Dry-run-only, review, simulation, and edit-only commands leave the manifest in place.

To work through unresolved rows interactively after validating the complete manifest,
print each full manual-review note and open its database object editor:

```bash
python scripts/apply_recommendations.py recs/manifests/<file>.jsonl --edit-manual
```
