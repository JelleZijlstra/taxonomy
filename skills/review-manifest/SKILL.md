---
name: review-manifest
description:
  Review an unapplied, partially applied, or fully applied taxonomy recommendation
  manifest. Account for residual lint, verify Detail quotations against the cited pages,
  and stage fixes and obvious related changes.
---

# Review Manifest

Start with the JSONL, its review notes, and any available validation, application, or
lint output. Determine which rows are pending and which have taken effect using the
output and current records. Review applied rows against live records, resolving targets
by model and ID and following redirects. Review pending rows together using the
[complete-proposal simulation](../generate-recommendations/references/review-and-validation.md#snapshot-and-virtual-lint).
For partial application, simulate the pending work against the current database and
carry forward its dependencies. Include records created or changed by actual or
simulated cleanup, such as Names created from ClassificationEntries (CEs).

Keep the original JSONL intact and use `CLIRM_READONLY=1` for live database access.
Preserve intervening user edits and check other active manifests for fixes already
staged.

## Account for every residual lint finding

Review lint for the full set of affected records, including those that need no further
edits. For applied work, run
`obj.general_lint(LintConfig(autofix=False, interactive=False))` and consume all
results. For pending work, read the final simulation diagnostics, investigate execution
failures, and check applicable lints skipped by simulation. Reconcile these findings
with earlier output and manual-review notes. A finding already cleared by a user edit
can be closed with live evidence.

Fix every straightforward finding in the reviewed proposal. Check the rule and the
source when the fix depends on their meaning. For example, an empty collector field can
call for the printed collector's name or for a source-backed `NoCollector` tag. Apply
the same evidence standard to newly surfaced findings.

Keep a review ledger under `recs/reports/`. Give **each outstanding finding** a note
keyed to its model, live ID or manifest ref, and lint code or message. State what is
wrong, what evidence was checked, and the specific reason it could not be resolved.
Several findings can share an explanation if every affected record and diagnostic is
listed. Use a `manual_review` row for a concrete decision that still needs the user. An
`IgnoreLint` requires evidence that the rule has a legitimate exception in this case.

## Verify Detail tags against the cited text

Check every Detail tag introduced or changed by the manifest or its cleanup, including
copies transferred between CEs and Names. For each one, open the cited work at the
printed page, plate or figure and compare the tag with the passage for that taxon. Use
OCR to locate text and check the transcription against the page image where available.
Record the source and locator so the comparison can be repeated.

The text of a Detail tag must quote the cited source directly in its original language.
Preserve its wording, spelling, numbers, qualifiers and symbols. Replace paraphrases,
translations, silently corrected spellings and combined passages presented as one
quotation with verified excerpts. Put interpretations in structured fields or row
evidence. Check the originating CE and mapped Name together so cleanup cannot restore an
inaccurate quotation. If the passage cannot be verified, record the exact tag, source,
locator and obstacle as an open item.
[Name and CE evidence conventions](../generate-recommendations/references/models/name.md#detail-and-type-evidence)

## Include obvious related corrections and additions

Follow the proposed and applied changes through their immediate database relationships
and the source passages under review. Put every clear, source-supported companion edit
in the same reviewed proposal, including missing records. For example, when a lectotype
changes, check whether its specimen link still points to a paralectotype. When an
Article's publication date changes, check Names citing it. A naming act visible on the
page being verified warrants checking for a missing Name and its original citation.
Record a specific lead separately when it requires broader investigation.

## Validate and hand off

Use [generate-recommendations](../generate-recommendations/SKILL.md) to stage any
changes in a new guarded JSONL in `recs/manifests/` from current values. For an
unapplied manifest, produce a complete revision that carries forward valid pending rows
and incorporates the review fixes. For a fully or partially applied manifest, produce a
follow-up with supported pending work and any newly identified fixes. Run the
[review, dry run and complete-proposal simulation](../generate-recommendations/references/review-and-validation.md#snapshot-and-virtual-lint)
on the complete proposal. Compare final diagnostics with the ledger, verify each staged
fix clears its finding, and repeat if validation uncovers more. Run applicable checks
skipped by offline simulation where possible and identify any checks still incomplete.

Hand off the reviewed manifest or follow-up and the ledger. Account for findings already
cleared, fixes verified in simulation, and findings still open with notes. Report the
number of Detail tags verified and identify any unverified tags and any companion
changes. If the review requires no changes to the pending work and surfaces no new
actions, hand off the findings and link the existing manifest.
