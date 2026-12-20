---
name: clean-staging
description:
  Clean up taxonomy staging by reconciling pending and obsolete recommendation manifests
  and MDD changefiles, preparing add-article recommendations for unclaimed rec-staging
  files, clearing obsolete staging subdirectories, and recommending which untracked
  repository files to stage, store, or remove. Give a decision per file. Use for a
  staging backlog or any requested subset of these queues.
---

# Clean taxonomy staging

Work through all four queues unless the user narrows the scope. For an audit or preview,
report proposed dispositions only. For cleanup, retire verified obsolete artifacts,
prepare outstanding recommendations, clear unused subdirectories in the selected queues
and recommend how to handle untracked files. Keep live database access read-only
throughout. Never apply recommendations, install library files, commit or push as part
of cleanup.

## Take a baseline

From the taxonomy checkout root, run the [inventory helper](scripts/inventory.py). It
prints JSON to stdout and makes no changes. Use a fresh output path for each scan.

```bash
export CLIRM_READONLY=1
PY=/Users/jelle/py/venvs/taxonomy314/bin/python
snapshot=$(mktemp)
PYTHONPATH=. "$PY" skills/clean-staging/scripts/inventory.py > "$snapshot"
git status --short
git diff --cached --name-status
```

Check that the scan succeeded. Inspect warnings, missing roots, skipped links and
unreadable or malformed inputs before concluding coverage. The helper inventories files
recursively, skipping the top-level archives in both proposal queues, and lists
individual nonignored untracked paths. It counts JSONL actions and compares candidate
file claims by relative path under the configured `new_path`, size and SHA-256. Inspect
`other_claims` for missing inputs and other roots. The counts and matches say nothing
about validity or whether a proposal is still pending.

Keep a per-path ledger for a cleanup in a unique `recs/reports/clean_staging_<run>/`
directory. Include original paths, evidence, decisions, destinations and remaining
questions. On a recheck, start from the previous report as well as the live inventory.
Account for files that left the queue. An archive path alone does not establish which
rows were accepted. Check related reports, generating scripts and prior chats when
needed to identify ownership or successors. Leave ongoing campaigns and files changing
under you in place. Recheck paths, hashes and ownership before acting. Avoid following
symlinks, overwriting destinations or moving whole directories with unexamined contents.

## Reconcile manifests first

1. Examine every file under `recs/manifests/` outside `archive/`, including nested
   folders. Separate executable proposals, manual queues, validation output, coverage
   ledgers, raw imports and scratch files by content. Check empty files and sidecars
   against their campaign. An archived manifest may still contain review notes.
2. For each candidate proposal, use the repository applicator to review and plan it
   against live data. If planning fails, isolate the cause and check the remaining rows
   independently, preserving dependencies.

   ```bash
   "$PY" scripts/apply_recommendations.py "$manifest" --review --review-manual --dry-run
   ```

   Record line numbers for pending, satisfied, superseded, blocked and manual work.
   Count checks and no-ops separately. A successful plan can contain pending writes. A
   stale guard, skipped row, missing source, network failure or newer filename cannot
   establish completion. Follow redirects and compare intended changes with current
   fields, tags and evidence. Verify creations by identity, installed file hashes and
   any ItemFile backing and page ranges. Preserve intervening improvements.

3. Keep useful pending manifests active. Compare overlaps across campaigns by targets,
   dependencies and intended effects. For partial or conflicting proposals, reconcile
   each difference. Use [generate-recommendations](../generate-recommendations/SKILL.md)
   for a fresh retry-safe follow-up when needed. Map outstanding rows to their
   replacements, including dependencies and every unresolved manual decision with its
   source locators. Preserve original manifests. Keep blocked work visible.
4. Retire a file only when all work is accounted for and any replacements have passed
   full validation. Move verified finished, temporary or superseded files into
   `recs/manifests/archive/`, preserving relative subpaths and bytes. Use a unique
   destination on collision and verify the moved hash. Retire companion files only after
   verifying their association and checking for independent work or active references.
   Record old and new paths. Leave unrelated or uncertain items alone.

## Reconcile MDD changefiles

Check every active file under `recs/changefiles/`, including nested directories. For
each proposal, compare it with the live species sheet using dry-run mode only.

```bash
"$PY" scripts/mdd_taxa.py --changefile "$changefile" --dry-run
```

Record pending, already applied, stale and manual entries by taxon ID and column. Check
overlapping proposals and any required citations together. A changed value can reflect a
partial edit. Keep unresolved, skipped, malformed or unverifiable files active. Never
write to MDD during cleanup.

For a consistent comparison across files, the first live dry run's fresh backup
`mdd_species.csv` can supply `--input-csv` for the remaining dry runs in that scan.
Record snapshot time and verify each dry-run summary against the row ledger. Distinguish
stale edits needing reconciliation from explicit manual rows. If a later proposal
preserves an earlier edit, state the order and warn against replaying the older value.

During cleanup, retire fully satisfied or demonstrably superseded changefiles to
`recs/changefiles/archive/` using the same safeguards as for manifests. If you find
older changefiles elsewhere, identify pending work and check references before
relocating it. Put any replacement changefiles in `recs/changefiles/`. Report the
remaining queue separately from manifests.

## Reconcile intake against the remaining queue

Refresh the inventory after manifest changes. Include nested PDFs, supplements and other
files under `config.get_options().new_path / "rec-staging"`. For each file, identify one
disposition.

- **Finder metadata.** Exclude `.DS_Store` from publication intake. Handle it only under
  the child-directory rule below.
- **Already covered.** Confirm the exact file object in a valid active `create_article`,
  `create_item_file`, `attach_article_file`, `replace_article_file` or
  `move_to_not_cataloged` row. Record manifest, line and action. Leave it in place. A
  mention in evidence, an archived row or a fileless Article does not consume it.
- **Conflict.** Investigate multiple claims, different bytes, missing sources and
  duplicate hashes across paths. Check path aliases and the actual configured root
  (`new_path` by default, or `downloads`). Check active work for the same publication
  under other names. Repair stale proposals through the reconciliation workflow. Avoid
  competing rows and preserve unresolved inputs.
- **Unclaimed.** Use [add-article](../add-article/SKILL.md) on each remaining source in
  place. Actually prepare the guarded recommendations, including the source survey and
  companion changes. Check the live catalog and managed files first, especially for
  leftovers from partial application. Handle whole volumes as ItemFiles and link
  supplements to their parents. For an existing record, check the
  [Article file actions](../generate-recommendations/references/models/article.md). For
  verified duplicates or rejects, propose checksum-guarded `move_to_not_cataloged`.
  Leave any unsupported or unidentified file in place with the specific obstacle and
  next step. Never directly move or delete intake sources. The only metadata exception
  is a lone regular `.DS_Store` in a removable child directory as described below.

Validate every new or replacement manifest with the complete review, dry run, simulation
and lint workflow in generate-recommendations. Check dependencies and conflicts together
before retiring predecessors. Report skipped or incomplete checks.

## Clear unused staging subdirectories

Aim to leave only standard directories and those still needed. Use the inventory's
`directories` list, including empty folders, under `recs/manifests/`,
`recs/changefiles/` and the configured `rec-staging/`. Keep the roots, both top-level
proposal archives and their entire contents, and other established infrastructure. Stay
within the requested queues. Record the disposition of each child directory, including
why any remain.

- Resolve contents first. Archive finished proposals and their verified sidecars as
  above. Put new proposals at the queue root by default. Check references, generators,
  library cleanup registrations and ongoing work before retiring a directory. Never
  flatten active campaigns, break source paths or move or delete intake sources to clear
  a folder. Identify directories that can clear after application and library cleanup.
- **During cleanup, delete unused empty child directories and those containing only
  `.DS_Store`.** Work deepest first so parents can qualify after their children are
  gone. Recheck containment, each path component for symlinks, ownership and all entries
  including hidden ones immediately before acting. If the sole remaining entry is a
  regular, non-symlink `.DS_Store`, delete that file by exact path and record it. Then
  remove the empty directory with `rmdir`. Repeat for eligible parents up to but
  excluding the root. Never use recursive deletion or wildcard removal. Preserve all
  other hidden files. Leave changed, unreadable, linked, mounted, referenced or
  uncertain paths in place. Report blockers and verify removals with the final
  inventory. In a preview or recheck, give recommendations only.

## Recommend what to do with untracked repository files

This queue is advisory by default, even for a full cleanup. Leave the index, untracked
paths and ignore rules untouched unless the user explicitly asks to carry out particular
actions. This does not prevent retiring verified obsolete manifests or writing new
intake recommendations in the ignored recommendation directories.

Review individual paths from `git ls-files --others --exclude-standard -z`. Inspect
contents, tracked neighbors, references, generators, sensitive data and current work.
Group related outputs after checking for exceptions. Give a recommendation, reason and
any proposed destination for every path.

- **Stage** durable additions such as maintained scripts, tests and documentation.
  Identify files that belong together and any changes needed before staging.
- **Move** one-off generators to `recs/scripts/`, reports to `recs/reports/` and other
  useful scratch material to an ignored dump such as
  `recs/reports/clean_staging_<run>/dump/<original-relative-path>`. Check for broken
  references and verify proposed destinations with `git check-ignore`.
- **Remove** only demonstrably expendable copies or reproducible outputs. Explain how to
  recover them. **Keep or investigate** ambiguous files and ongoing work.

If explicitly asked to execute a subset, recheck those exact paths, preserve unrelated
index entries and edits, verify moves and record restoration paths. Avoid bulk staging,
blanket cleanup and broad ignore rules. Report executed actions separately.

## Verify and hand off

Repeat the inventory and compare it with the baseline, including new files and
directories. Recheck the index and working tree. Explain differences and reconcile
totals for each queue. Leave application to the user.

Write a short decision report in the run directory. Lead with the active counts and what
the user should do first. Use the following two separate tables in review order, one
linked row per file, even for overlapping alternatives and non-executable output.
Include both queues in the report and final reply unless the user narrowed the scope.
Say when a queue is empty or unverified. Keep the detailed ledger and logs behind links.

| Active manifest | Recommendation                                     | What to decide                                                            |
| --------------- | -------------------------------------------------- | ------------------------------------------------------------------------- |
| Linked filename | Review and apply / keep for research / hold / skip | Intended effect, relevant lines, dependencies, validation and any blocker |

| Active MDD changefile | Recommendation                                  | Pending | Applied | Stale | Manual | What to decide                                            |
| --------------------- | ----------------------------------------------- | ------- | ------- | ----- | ------ | --------------------------------------------------------- |
| Linked filename       | Review together / reconcile first / hold / skip | Count   | Count   | Count | Count  | Taxa, columns, lines, citation dependencies and conflicts |

Give one clear recommendation per row. Identify which overlapping file to use and which
to skip. A passing dry run alone is insufficient to recommend all rows. Link per-cell
details and report failed or skipped checks separately from zero counts.

Follow with a separate **Archived or superseded** table giving each former filename,
destination, decision and evidence, including unresolved rows and their successors. On
rechecks, make the current report easy to find from the earlier report and mark obsolete
guidance as historical. Finish with intake coverage, directory dispositions, Git
recommendations and validation gaps. Distinguish executed changes from proposals.
