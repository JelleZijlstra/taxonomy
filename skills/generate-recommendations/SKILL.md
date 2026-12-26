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

| Model                                         | Read when                                                                                                                                                                                                                                                                                                                                                                                         |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Article](references/models/article.md)       | Creating, renaming or moving Articles, correcting managed PDF media types, [attaching a PDF](references/models/article.md#attaching-the-first-pdf-to-a-reference-article), [reassigning one author](references/models/article.md#reassigning-one-author), [assembling a separately issued part](references/models/article.md#assembling-a-separately-issued-part), author refs and source intake. |
| [Collection](references/models/collection.md) | Merging collections and updating dependent specimen identifiers.                                                                                                                                                                                                                                                                                                                                  |
| [Person](references/models/person.md)         | Merging people or selectively reassigning references.                                                                                                                                                                                                                                                                                                                                             |
| [Region](references/models/region.md)         | Merging/deleting regions or defining geographic campaign scope.                                                                                                                                                                                                                                                                                                                                   |
| [ItemFile](references/models/item-file.md)    | Retaining whole journal volumes or issues.                                                                                                                                                                                                                                                                                                                                                        |
| [Location](references/models/location.md)     | Editing, renaming, merging, or geographically reconciling Locations.                                                                                                                                                                                                                                                                                                                              |
| [Name](references/models/name.md)             | Enriching Names, retaining source evidence, or changing type localities.                                                                                                                                                                                                                                                                                                                          |
| [Taxon](references/models/taxon.md)           | Synonymizing taxa through the model's merge semantics.                                                                                                                                                                                                                                                                                                                                            |

For empty folders in the launcher library, use
[library folder recommendations](references/library-folders.md).

Read [manifest format](references/manifest-format.md) when writing generic actions,
values, refs, or guards. Follow
[lint review and resolution](references/review-and-validation.md#resolve-lint-findings)
for every manifest. Read [extending actions](references/extending-actions.md) only when
an applicator change is needed. Prefer specialized actions when they provide required
multi-object validation or domain semantics.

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
   for the user in `recs/manifests/`. Both are intentionally untracked. Move temporary
   and superseded manifests into `recs/manifests/archive/` when finished with them.
   Before archiving a superseded manifest, verify that its outstanding work is covered
   by the replacement and validate that replacement. Preserve archived files and report
   the final active paths. The applicator archives a manifest after a complete `--apply`
   run. Open manual-review notes may stay in the archived manifest. Never rewrite an
   applied manifest. For partial application, build a new retry-safe follow-up from
   current database and filesystem state. If the user interrupted manual review, account
   for every remaining review item in the follow-up: resolve it with guarded changes,
   record that current data already settles it, document a supported retain-uncertainty
   conclusion, or repeat a concrete unresolved review row. Carry forward the exact
   Article names/IDs and pages. Do not assume that applying the actionable rows also
   resolved their manual-review notes.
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

   Investigate every residual lint finding on the proposed and affected records. Follow
   the lint rule and source evidence to fix all supported issues within scope, including
   companion and dependency changes. Account for each remaining finding and incomplete
   check. Use the documented virtual-lint fallback for unsupported actions and targeted
   read-only checks for applicable resources skipped by offline simulation. Rerun
   complete-proposal validation after the last manifest edit and verify that the
   intended fixes cleared their diagnostics. Check changed fields and existing tags
   together. Run focused tests, Ruff, formatting, and mypy for implementation work.

7. Hand off the manifest, a compact review table, coverage counts, and the remaining
   queue with reasons. Distinguish affected records from action rows and created
   dependencies, and current counts from prospective counts. Report review and dry-run
   results, the lint mode and summary, and the disposition of every remaining finding
   and any applicable check left incomplete. Leave application to the user.

For a campaign delivered in batches, provide a unified final manifest of outstanding
recommendations and validate the combined proposal, including cross-batch dependencies
and duplicate actions. Refresh it against live state if earlier batches were applied;
archive the superseded batches and give their archive paths in the coverage ledger.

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
