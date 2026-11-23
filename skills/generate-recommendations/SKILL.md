---
name: generate-recommendations
description:
  Generate evidence-bearing, reviewable JSONL recommendations for taxonomy database
  changes, with guarded snapshots and a dry-run-first applicator. Use when Codex is
  asked to audit data and produce executable recommendations for fields, tags,
  Locations, type localities, merges, or another repeatable database correction without
  directly changing the database.
---

# Generate Recommendations

Produce evidence-bearing JSONL for the user to review and apply. Use
`scripts/apply_recommendations.py` as the single review, validation, and application
entry point. Keep database access read-only with `CLIRM_READONLY=1`; do not run
`--apply` or interactive editing/application modes while generating recommendations.

## Load only relevant references

Read the model references for records being created, changed, or used as dependencies.
General model semantics and conventions remain in `docs/`.

| Model                                         | Read when                                                                |
| --------------------------------------------- | ------------------------------------------------------------------------ |
| [Article](references/models/article.md)       | Creating, renaming or moving Articles; author refs and source intake.    |
| [Collection](references/models/collection.md) | Merging collections and updating dependent specimen identifiers.         |
| [Person](references/models/person.md)         | Merging people or selectively reassigning references.                    |
| [Region](references/models/region.md)         | Merging/deleting regions or defining geographic campaign scope.          |
| [ItemFile](references/models/item-file.md)    | Retaining whole journal volumes or issues.                               |
| [Location](references/models/location.md)     | Editing, renaming, merging, or geographically reconciling Locations.     |
| [Name](references/models/name.md)             | Enriching Names, retaining source evidence, or changing type localities. |
| [Taxon](references/models/taxon.md)           | Synonymizing taxa through the model's merge semantics.                   |

Read [manifest format](references/manifest-format.md) when writing generic actions,
values, refs, or guards. Read [review options](references/review-and-validation.md) for
filtered review and lint diagnostics, and
[extending actions](references/extending-actions.md) only when an applicator change is
needed. Prefer specialized actions when they provide required multi-object validation or
domain semantics.

Keep model-specific rules in `references/models/<model>.md`, with lowercase, hyphenated
filenames and a loading condition in this index. Keep shared mechanics in the shared
references; avoid duplicating them in model files.

## Workflow

1. Inventory the complete requested scope before extended research. Record selection
   criteria and object IDs, then inspect live state and relevant `docs/` conventions.
   Refresh snapshots for successive batches to incorporate the user's intervening work.
2. Start with stored evidence. Reopen sources when quotations are ambiguous, incomplete,
   conflicting, or lack necessary context. Research specific uncertainties that could
   change a recommendation. Include straightforward, source-backed companion changes
   within the user's scope; document dependencies or unresolved cases explicitly.
3. Review straightforward cases across the full inventory before spending substantial
   time on difficult ones. Maintain a coverage ledger: recommended change, reviewed with
   no change needed, reviewed but deferred, or not yet reviewed. Give each deferral its
   evidence, unresolved question, and useful next step. Resolve routine choices from
   existing instructions; ask only for a material policy decision that remains open.
   Reserve `manual_review` for a concrete unresolved decision or source comparison. When
   the evidence supports retaining uncertainty, record that conclusion, the missing
   information, and sources checked in the ledger and relevant row evidence; do not
   create a recurring manual review solely for an unknown accession, repository, or
   identity. Preserve genuine conflicts and unexamined concrete literature leads as open
   questions. Report retain-uncertainty dispositions separately from corrections that
   actually resolve the missing information.
4. Put one-off, database-dependent generators in `recs/scripts/` and new JSONL manifests
   in `recs/manifests/`. Both are intentionally untracked. Never rewrite an applied
   manifest. For partial application, build a new retry-safe follow-up from current
   database and filesystem state; retain the old manifest. If the user interrupted
   manual review, account for every remaining review item in the follow-up: resolve it
   with guarded changes, record that current data already settles it, document a
   supported retain-uncertainty conclusion, or repeat a concrete unresolved review row.
   Carry forward the exact Article names/IDs and pages. Do not assume that applying the
   actionable rows also resolved their manual-review notes.
5. Give every row its schema version, action, confidence, reason, evidence, and IDs,
   labels, old values, or match guards sufficient to reject stale or ambiguous state.
   Reuse records only after checking relevant context, not just their labels. Preserve
   idempotence and validate the complete manifest before handoff. Account for every
   staged intake file as described in the Article reference.
6. Run review, dry run, and complete-proposal autofix simulation using the repository's
   interpreter, including manifests that create Articles and ItemFiles:

   ```bash
   CLIRM_READONLY=1 /Users/jelle/py/venvs/taxonomy314/bin/python \
     scripts/apply_recommendations.py recs/manifests/<file>.jsonl \
     --review --review-manual --simulate-apply --dry-run
   ```

   `--review-manual` exposes unresolved rows and actionable review caveats.
   `--simulate-apply` applies the manifest and noninteractive lint autofixes only to a
   disposable SQLite snapshot. SQL queries see proposed rows and newly materialized
   Names; a final non-mutating pass reports residual `SIMULATION_ISSUES`. The live
   database remains read-only. Report the summary, unresolved findings, cleanup-limit or
   execution failures, and `SIMULATION_INCOMPLETE` resource checks. Simulation is
   offline and does not settle source judgments or manual-review rows.

   Run the final complete-proposal validation after the last manifest edit. If resolving
   findings changes the proposal, rerun it before handoff; an earlier clean result does
   not cover the edited bundle. Check interactions between changed fields and existing
   tags rather than reviewing each correction only in isolation.

   Article/ItemFile intake runs on private copies of the files, with PDF extraction and
   indexing confined to the temporary workspace. File replacement and discard actions
   (`replace_article_file`, `move_to_not_cataloged`) are not supported; for bundles
   containing those actions, use `--virtual-lint-issues-only` and disclose its graph
   limitations. This in-memory mode also remains useful for a quick preliminary check.
   Do not treat its dependent diagnostics as manual problems when snapshot autofixes
   resolve them. Do not turn simulated or deferred autofixes into duplicate manifest
   edits. Run focused tests, Ruff, formatting, and mypy for implementation work.

7. Hand off the manifest, a compact review table, coverage counts, and the remaining
   queue with reasons. Distinguish affected records from action rows and created
   dependencies, and current counts from prospective counts. Report the exact review,
   dry-run, and virtual-lint results. Leave application to the user.

For a campaign delivered in batches, provide a unified final manifest of outstanding
recommendations and validate the combined proposal, including cross-batch dependencies
and duplicate actions. Refresh it against live state if earlier batches were applied;
preserve those applied manifests unchanged and identify them in the coverage ledger.

## Evidence rules

Preserve existing database comments verbatim when they already establish the evidence.
Add or revise comment text only to contribute evidence, correct an error, or clarify a
material ambiguity. Keep procedural rationale and explanations of the proposed change in
the manifest's `reason`, `evidence`, or `review_note` fields. For example, changing a
PublicationDate from `1822-04-06` to `<1822-04-06` does not require appending an
explanation of upper bounds to an adequate source citation.

Every `*Detail` tag must quote its cited source directly. Put paraphrases, normalized
interpretations, and uncertainty in structured fields, non-Detail comments, or row
evidence. Do not invent identifiers, locations, coordinates, or source relationships to
increase completeness. `manual_review` is a valid outcome; an unreviewed record is not
evidence that a case is difficult. Continue through the authorized scope rather than
stopping after one batch or one difficult source.

## Avoiding common mistakes

- Use `DefinitionDetail` only for modern phylogenetic definitions.
- Do not add the `Interpreted*` tags unless explicitly asked to do so.
