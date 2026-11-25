---
name: itemfile-campaign
description: >-
  Run a target-Name-driven literature campaign: locate and download whole volumes or
  issues as ItemFiles, catalog Articles demonstrably needed to fill database gaps, and
  extract original-citation and source-backed Name data into reviewed, unapplied
  recommendations. Use for batches of BHL or other online volumes selected to fill
  missing citations or Detail/type data, including campaigns focused on a taxonomic
  group. Broader discovery of relevant Articles is an optional, explicitly requested
  mode.
---

# ItemFile campaign

Use target Names and demonstrated database gaps to select volumes and Articles, then
extract the needed data. Deliver staged files, guarded native recommendation JSONL, and
a coverage ledger. Keep database access read-only with `CLIRM_READONLY=1`; leave
application and catalog file moves to the user.

This skill owns campaign orchestration. Use [add-article](../add-article/SKILL.md) for
source acquisition, ItemFile/Article creation, and companion extraction, and
[generate-recommendations](../generate-recommendations/SKILL.md) for guards, evidence,
validation, and delivery. Read those skills before preparing recommendations. Load
[ingest-classification](../ingest-classification/SKILL.md) when CE work is requested;
the focused publication-comparison exception in section 4 also uses that skill.
Classification ingestion is not a default campaign deliverable, and occurrences require
a separate explicit request.

## 1. Select targets and define scope

Start from the user's Names, input file, or taxonomic/data-gap criteria. If no
individual Names are supplied, inventory promising live Names with missing
`original_citation` or required source data in the requested group. Record IDs, current
citations, relevant gaps, and selection reasons. Prefer targets whose citations can
identify an accessible volume; cluster targets sharing a volume to avoid redundant
downloads.

For campaigns looking for new scans, use the
[missing ItemFile inventory](../../notes/itemfile-campaign/README.md) to shortlist
volumes with authority-linked Names that lack an original citation. From the repository
root, regenerate the local CSV with
`CLIRM_READONLY=1 python notes/itemfile-campaign/generate_inventory.py` and filter it
with `python notes/itemfile-campaign/pick_items.py`. For example, use
`--order Rodentia --missing-citation` to find volumes with authority-linked rodent Names
that lack an original citation. Pass `--broad` to the generator when you also want scans
with other Name associations. Check the resulting targets against live data, existing
library copies, intake, and prior campaign ledgers before downloading.

Choose the Article-selection mode and state it in the ledger. These selection rules also
govern campaign cataloging performed through `add-article`:

- **Database gaps (default):** Add an Article only when inspected evidence demonstrates
  its use for a concrete database gap or correction. Record the affected record IDs (or
  justified proposed records), the missing or disputed data, and the relevant passage.
  Examples include a missing `original_citation`, type or Detail data, or evidence
  needed to resolve a specific publication-priority question. A necessary bibliographic
  parent also qualifies through its documented dependency. Additional gaps discovered in
  the volume may qualify even when unrelated to the initial target Names. General
  taxonomic relevance, a new description, or membership in a high-coverage group alone
  is insufficient; do not invent new database work just to justify cataloging a paper.
- **Broader discovery (opt-in):** When explicitly requested, also trawl for other
  relevant Articles within the user's stated taxonomic/topic scope. These may include
  papers without new descriptions and papers on low-coverage tetrapod groups, even
  without a demonstrated current database gap. Record their relevance separately from
  gap-driven additions. A request for a full campaign or complete volume surveys does
  not by itself enable this mode.

The default is based on demonstrated utility, not the presence of a new description: a
paper without original acts can qualify by supplying needed type or other evidence.
Article selection and extraction scope remain distinct. Once a paper is selected, cover
all original nomenclatural acts in scope within it, including taxa other than those that
motivated its selection. Broader discovery does not enable classification or occurrence
ingestion by default.

Surface the expected scale when the inventory reveals substantially more work than the
target-Name count suggests; continue the authorized scope without imposing an approval
pause.

Honor the requested number of distinct ItemFiles, counting multiple target Names or
Articles in one volume only once. On continuation, consult previous ledgers and current
database state to avoid presenting already completed volumes as new work. Use bounded
batches when useful, but do not impose an unrequested pilot, approval pause, or fixed
number of agents. Account for the entire requested scope.

### Establish shared conventions before scaling extraction

Use a small, representative end-to-end slice of the authorized work to check the shared
generator and native schema before repeating its patterns across volumes. Include the
different record/action types actually needed, with difficult cases such as author
homonyms, variant Names, or competing publications when present. This is an internal
preflight, not a reduced-scope pilot or a separate delivery checkpoint.

Establish shared handling of:

- Existing and proposed Article, ItemFile, and Person identities, duplicate detection,
  stable refs, and dependency ordering. Resolve author variants and homonyms early;
  preserve full printed names, use the model's initial formatting, and distinguish
  source-only identities from independently checked biographies.
- Printed pages, physical PDF positions, and source links. Keep first-act locators and
  quotation spans distinct; verify that typed page links refer to the pages allowed by
  their fields. Apply issue/date and title conventions consistently.
- Name status and group-specific fields/tags, including whether a target's current
  nomenclatural status permits an original citation. Establish CE scope separately under
  section 4; do not generate CEs merely to make extraction visible to lint.
- Which proposed actions the current simulator supports. Plan separate checks for
  unsupported file actions before the final run, and disclose their validation limits.

Use native review/planning and focused virtual lint or a small disposable simulation
where needed to test these patterns. When using authorized parallel agents, share the
same conventions, identity registry, and generator helpers; assign ownership of shared
records. Integrate an early slice from each distinct extraction pattern so systematic
errors are corrected once in the shared generator, before they spread.

## 2. Locate and stage the volumes

Use stored citations and `docs/finding-citations.md` to identify each target publication
and its containing volume or issue. Search BHL or another stable primary repository.
Verify the actual scanned item, edition, contents, and target pages; a search hit or a
matching year is insufficient. Record the landing/acquisition URLs and BHL item/page IDs
where available. Prioritize volumes containing several useful original descriptions.

Check existing ItemFiles and Articles read-only before downloading or proposing records.
Reuse verified existing backing files and catalog records. Stage all downloaded files in
`~/Desktop/PDFs/rec-staging/` by default, following the
[add-article intake guidance](../add-article/SKILL.md#2-establish-source-identity).
Download each needed whole volume once and preserve wrappers, blanks, indexes, plates,
and other pages. Follow the skill's file identity, checksum, duplicate, and
intake-closure rules. Do not split out separate Article PDFs. If the source is
incomplete or inaccessible, record the specific gap and continue with other candidates.
Do not substitute a different work or claim the requested count was reached.

## 3. Survey each volume and catalog Articles within the selected mode

Inspect contents and indexes and search the body for candidates, including short
communications and reviews. In default mode, check candidates against database gaps
before undertaking full cataloging and companion extraction; general-interest hits
outside that scope do not require exhaustive reading or catalog metadata. In broader
discovery mode, also survey the requested topics for relevant papers. Use OCR for
discovery, then verify qualifying passages and Article boundaries against page images.

Maintain an Article ledger for each ItemFile: title, exact existing or proposed catalog
name, ID/ref, printed pages, physical PDF range, auxiliary ranges, and status (existing,
proposed, unresolved, or excluded with reason). For every proposed Article, include its
demonstrated database need, necessary dependency, or opt-in discovery rationale.
Distinguish printed page numbers, BHL page IDs, and one-based PDF positions. Account for
qualifying publications, including ones unrelated to the initial targets. Brief
exclusion notes suffice for inspected candidates that do not qualify.

Use `add-article` to prepare each missing extensionless ItemFile-backed Article and any
bibliographic dependencies. Reuse and, where supported, enrich existing Articles. Attach
detached plates with auxiliary ranges. Contributions published in installments on
different dates are distinct Articles, not one Article assembled from discontinuous
ranges. Verify each paper's authors and publication date independently of the volume's
title-page year; retain unresolved date evidence rather than guessing release order.
Look for issue numbers and precise publication dates in issue headers, wrappers,
contents, and publication notices, and include them when supported by that internal
evidence, following `add-article`'s date-evidence guidance.

## 4. Extract source-backed data

Follow
[add-article's companion extraction rule](../add-article/SKILL.md#7-review-related-names-and-write-companion-recommendations)
and the shared
[Name evidence rules](../generate-recommendations/references/models/name.md#detail-and-type-evidence).
Inventory all new names and other original nomenclatural acts in scope across each
paper, including legends. For each, reuse the existing Name where identifiable, set or
correct its original citation when established, and complete supported Detail and
derived data. An already correct citation does not mean the accompanying data are
complete. Direct guarded Name updates suffice; omitting full classification work is not
a reason to defer readable original descriptions.

Do not create CEs by default. A request for full volume surveys, Article cataloging, or
companion Name extraction does not request classification ingestion. Keep the complete
original-act inventory and unmapped-name evidence in source ledgers, with direct Name
recommendations where identity is established and explicit dispositions otherwise. Do
not turn every act, contextual mention, or unmapped name into a CE, or build genus and
higher-rank scaffolding simply to organize that inventory. Preserve existing CEs and
reuse them when relevant.

Use the maintained Name required-field and lint policy referenced by `add-article` to
assess the final proposed state with its Article attached. Keep quotations separate from
interpretation, and add source-specific absence tags only after source inspection. Do
not maintain a second list of required fields here. If an extraction obligation escapes
lint, fix or report the missing lint rule.

Apply `add-article`'s companion extraction to all selected papers. Include supported
changes for other database-relevant passages even when the paper contains no original
acts or was selected in broader discovery mode. Record the affected records and page
locators. When full classification is requested, use `ingest-classification` for
source-faithful coverage and reconciliation. Create occurrences only when explicitly
asked.

Before deferring a source question, follow concrete references in stored evidence and
the paper, checking the existing library first. Compare relevant earlier usages and
later type discussions with the original account under the shared Name evidence rules.
Record what was inspected and any specific source that remains unavailable.

The default has a focused exception: when several publications genuinely compete as the
original citation, record ClassificationEntries for the inspected early usages needed to
resolve that question, including relevant notices, abstracts, full accounts, and nomina
nuda. A known reprint or later mention of an already established original does not by
itself trigger this exception. Record the concrete publication question that warrants
each CE set; include only necessary source-supported parents. Reuse existing CEs where
present. Preserve each source's spelling and availability, and distinguish an
unavailable act from the later available Name. This focused CE work is required even
when full classification ingestion is not requested: retaining the competing usages lets
lint reconsider priority after publication dates are corrected. Follow the
[Article coverage tagging rule](../ingest-classification/SKILL.md#mark-partial-article-coverage)
for affected Articles. Choose the original citation and spelling from the earliest
available act supported by the evidence. An earlier nomen nudum does not establish
priority. Keep unresolved publication order explicit and retain the date-comparison
lint.

For genuine uncertainty, supply the supported fields and defer only the unresolved part.
Use manual-review rows for a concrete unresolved decision or source comparison. When
retaining uncertainty is the supported conclusion, record the missing information and
reason in the ledger rather than repeatedly asking the user to review an unknown
accession or repository. Follow the shared recommendation skill's disposition rules.
Every manual-review note about a candidate citation must include its exact Article
catalog name, ID or bundle ref, relevant page, and concrete unresolved question; include
competing Articles when known. Unmapped new names also need an explicit disposition. Do
not silently omit them or invent identities or relationships to finish the batch.

## 5. Integrate, validate, and deliver

Produce one unified native manifest per batch under `recs/manifests/`, with any one-off
generator under `recs/scripts/`. Use stable typed refs for ItemFiles, Articles, and
dependent data, without predicting IDs. Follow `generate-recommendations` for guarded,
retry-safe rows and cross-batch integration. Preserve applied manifests unchanged;
refresh live state before preparing follow-ups and account for every outstanding manual
review, including ones the user stopped reviewing.

Validate in increasing scope. Use cheap schema/planning checks and focused lint on
changed records while extraction is underway. Audit the combined proposal for shared
identities, duplicate/conflicting changes, refs, page links, Name-status compatibility,
Article-selection evidence, CE scope, and intake closure before running the expensive
complete simulation. Include classification review and reconciliation only when CEs are
proposed. Do not defer author reconciliation or other campaign-wide metadata audits
until after that run.

Once the integrated bundle is stable, run native review, manual review, dry run, and
complete-proposal snapshot simulation as specified by the shared skills. The simulation
supports Article/ItemFile intake using private file copies. If it exposes problems,
collect the full diagnostic set, group shared causes, and batch corrections across all
affected records before rerunning. Check corrected subsets cheaply first. Do not rerun
the whole snapshot after each small formatting fix or each agent's individual update.
Reserve a final combined run for the stabilized revision; further runs need a new
change, failure, or unresolved concern that warrants them. Do not relax final validation
to save a run.

Keep full logs as artifacts and inspect compact summaries and changed diagnostics in
context. Track which findings were fixed, are ordinary autofixes, or remain supported
uncertainties/resource limits, so unchanged findings are not researched repeatedly.
Resolve actionable diagnostics; do not add duplicate autofix rows or lint ignores to
make extraction appear complete. For unsupported actions, record exactly which checks
were performed and which rows were excluded from simulation; identify the validated
manifest revision and any derived subset.

Maintain separate coverage counts for:

- ItemFiles selected, downloaded/reused, surveyed, and still incomplete;
- qualifying Articles existing, proposed, or unresolved, separating demonstrated
  database needs/dependencies from opt-in discovery additions;
- original acts inventoried and Names enriched, already complete, or deferred; and
- classification coverage, if requested, separately from original-name extraction.

For review follow-ups, separately count evidence-backed corrections, cases closed with a
retain-uncertainty recommendation, and still-open questions, including newly discovered
ones. Closing a review row does not mean the missing information has been found.

A clean lint result validates modeled data constraints; the survey and original-act
ledger establish which sources and names were actually reviewed. Audit those ledgers
against the proposal so no readable original act is left as an unexplained deferral.
Close the intake set using `add-article` so every staged file has a recorded
disposition.

Hand off the manifest, readable review, ledger, exact validation results, and remaining
queue with source gaps and next steps. For a campaign delivered in multiple batches,
also provide a unified final manifest of outstanding recommendations, refreshed against
live state and validated together. State precisely what remains unreviewed and that
nothing was applied.
