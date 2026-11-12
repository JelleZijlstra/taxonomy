---
name: itemfile-campaign
description: >-
  Run a target-Name-driven literature campaign: locate and download whole volumes or
  issues as ItemFiles, survey them for relevant Articles, and extract original-citation
  and source-backed Name data into reviewed, unapplied recommendations. Use for batches
  of BHL or other online volumes selected to fill missing citations or Detail/type data,
  including campaigns focused on a taxonomic group.
---

# ItemFile campaign

Use target Names to find promising volumes, then catalog the relevant papers and extract
their data. Deliver staged files, guarded native recommendation JSONL, and a coverage
ledger. Keep database access read-only with `CLIRM_READONLY=1`; leave application and
catalog file moves to the user.

This skill owns campaign orchestration. Use [add-article](../add-article/SKILL.md) for
source acquisition, ItemFile/Article creation, and companion extraction, and
[generate-recommendations](../generate-recommendations/SKILL.md) for guards, evidence,
validation, and delivery. Read those skills before preparing recommendations. Load
[ingest-classification](../ingest-classification/SKILL.md) when CE work is requested;
full classification ingestion is optional, and occurrences require a separate explicit
request.

## 1. Select targets and define scope

Start from the user's Names, input file, or taxonomic/data-gap criteria. If no
individual Names are supplied, inventory promising live Names with missing
`original_citation` or required source data in the requested group. Record IDs, current
citations, relevant gaps, and selection reasons. Prefer targets whose citations can
identify an accessible volume; cluster targets sharing a volume to avoid redundant
downloads.

Distinguish selection scope from extraction scope. A focus on extant bats or mammals
normally prioritizes which volumes to acquire. Unless the user narrows the survey, the
default relevant-Article scope is anything known to be directly relevant to the database
(e.g., because there is a missing original_citation in the Article), plus anything
relevant to the taxonomy, nomenclature, interrelationships, or geographic distribution
of any high-coverage taxon, such as a mammal, turtle, or any fossil tetrapod. State this
scope in the ledger before surveying. Within it, cover all original nomenclatural acts
in selected papers, including taxa other than those that motivated acquisition.

Honor the requested number of distinct ItemFiles, counting multiple target Names or
Articles in one volume only once. On continuation, consult previous ledgers and current
database state to avoid presenting already completed volumes as new work. Use bounded
batches when useful, but do not impose an unrequested pilot, approval pause, or fixed
number of agents. Account for the entire requested scope.

## 2. Locate and stage the volumes

Use stored citations and `docs/finding-citations.md` to identify each target publication
and its containing volume or issue. Search BHL or another stable primary repository.
Verify the actual scanned item, edition, contents, and target pages; a search hit or a
matching year is insufficient. Record the landing/acquisition URLs and BHL item/page IDs
where available. Prioritize volumes containing several useful original descriptions.

Check existing ItemFiles and Articles read-only before downloading or proposing records.
Reuse verified existing backing files and catalog records. Download each needed whole
volume once into the intake location prescribed by `add-article`; preserve wrappers,
blanks, indexes, plates, and other pages. Follow its file identity, checksum, duplicate,
and intake-closure rules. Do not split out separate Article PDFs. If the source is
incomplete or inaccessible, record the specific gap and continue with other candidates;
do not substitute a different work or claim the requested count was reached.

## 3. Survey each volume and catalog its relevant Articles

Inspect contents, indexes, and body, including short communications and reviews
containing nomenclatural acts. Use OCR for discovery, then verify relevant passages and
Article boundaries against page images.

Maintain an Article ledger for each ItemFile: title, exact existing or proposed catalog
name, ID/ref, printed pages, physical PDF range, auxiliary ranges, and status (existing,
proposed, unresolved, or excluded with reason). Distinguish printed page numbers, BHL
page IDs, and one-based PDF positions. Account for every relevant publication
discovered, including ones unrelated to the original target Names.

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

Use the maintained Name required-field and lint policy referenced by `add-article` to
assess the final proposed state with its Article attached. Keep quotations separate from
interpretation, and add source-specific absence tags only after source inspection. Do
not maintain a second list of required fields here. If an extraction obligation escapes
lint, fix or report the missing lint rule.

Papers without original acts in scope may be cataloged without immediate extraction.
Flag passages directly relevant to tracked data, such as type-locality, type-specimen,
repository, or nomenclatural discussions, with affected Names and page locators. When
full classification is requested, use `ingest-classification` for source-faithful
coverage and reconciliation. Even then, create occurrences only when explicitly asked.

Before deferring a source question, follow concrete references in stored evidence and
the paper, checking the existing library first. Compare relevant earlier usages and
later type discussions with the original account under the shared Name evidence rules.
Record what was inspected and any specific source that remains unavailable.

When several publications compete as the original citation, record ClassificationEntries
for all inspected early usages, including notices, abstracts, full accounts, and nomina
nuda. Reuse existing CEs where present. Preserve each source's spelling and
availability, and distinguish an unavailable act from the later available Name. This
focused CE work is required even when full classification ingestion is not requested:
retaining the competing usages lets lint reconsider priority after publication dates are
corrected. Choose the original citation and spelling from the earliest available act
supported by the evidence; an earlier nomen nudum does not establish priority. Leave
unresolved publication order explicit rather than suppressing a valid date-comparison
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

Run native review, manual review, dry run, and complete-proposal snapshot simulation as
specified by the shared skills. The simulation supports Article/ItemFile intake using
private file copies. Include classification review and reconciliation when CEs are
proposed. Resolve actionable diagnostics; report unresolved evidence, unavailable
checks, ordinary autofixes, and simulation limitations distinctly. Do not add duplicate
autofix rows or lint ignores to make extraction appear complete.

Maintain separate coverage counts for:

- ItemFiles selected, downloaded/reused, surveyed, and still incomplete;
- relevant Articles existing, proposed, or unresolved;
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
