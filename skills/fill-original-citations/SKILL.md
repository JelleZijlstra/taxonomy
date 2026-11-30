---
name: fill-original-citations
description: >-
  Resolve missing original citations for a defined scope of taxonomy Names, such as all
  Names under a taxon. Verify and stage original citations, use recovered sources to
  fill other database gaps, record source links, or document unsuccessful searches.
  Account for every in-scope Name.
---

# Fill original citations

Use [generate-recommendations](../generate-recommendations/SKILL.md) for read-only
database access, guarded JSONL, and validation. Keep `CLIRM_READONLY=1` and leave
application to the user.

## Inventory the scope

Resolve the user's scope against live taxonomy records and preserve the complete list by
Name ID before searching. For a taxon-wide request, start with `Taxon.all_names()` to
include Names of the taxon and its descendants, including synonyms. Apply limits on
rank, age, and status only when the requested scope calls for them. For example, use the
valid base Names of extant species when the request specifies currently valid extant
species. Record the filters and reconcile prior work by Name ID.

For each Name, record its original spelling, authority, year, locator, citation group,
`verbatim_citation`, `StructuredVerbatimCitation`, existing links, search history, and
any cataloged original citation. Use one coverage outcome per Name, in this order.
Preserve any supporting evidence that overlaps the outcomes.

1. **Original citation.** The Name has `original_citation` pointing to the Article that
   contains the original act or usage represented by that record.
2. **Source link.** The Name has an `AuthorityPageLink` to its original page or a
   `StructuredVerbatimCitation.url` that identifies the cited article, issue, or volume.
   Structured metadata without a URL remains a lead. Flag links known to point to the
   wrong edition, a different act, or a generic catalog page.
3. **Search documented.** A dated `OriginalCitationSearch` describes an unsuccessful
   search for the original source. Use existing applicable search history for the
   coverage count. Reopen those cases when the user asks for a further search or a
   concrete new lead is available.

Keep outstanding Names visible in the ledger. Record which outcomes were already present
and which depend on recommendations. Review the existing evidence first. Verify
preexisting citations and links when auditing them is in scope or evidence calls their
identity into question.

## Follow the evidence and stage the strongest outcome

Group outstanding Names by work and printing or issue as applicable. For large batches,
record the work identity, sources checked, access status, and next lead once per work
and link that record from the per-Name ledger so the search can resume. Check the
existing library, ItemFiles, earlier manifests, and stored citation evidence before
acquiring new files. Use [Finding citations](../../docs/finding-citations.md) to choose
appropriate catalogs and repositories. Follow concrete leads in later treatments. Search
original-language titles and spelling variants, and distinguish printed locators from
scan positions. Verify the name-bearing passage and the publication identity before
assigning a citation. When a notice, separate printing, reprint, or later account is a
plausible competitor, compare the relevant passages and publication evidence.

As soon as the evidence establishes or corrects bibliographic details, compare them with
`verbatim_citation` and `StructuredVerbatimCitation`. Stage supported edits in the same
manifest, including for link-only, search-only, and still-open Names. Preserve the
provenance of displaced values and keep the work's page range distinct from the Name's
`page_described`. When removing a spurious structured field, check how
`parse_citations.parse_citation()` interprets the proposed text and verify in the
cleanup simulation that the erroneous value does not return.

- **Original act verified.** Reuse a matching Article or stage one under
  [add-article](../add-article/SKILL.md). For work organized around whole volumes or
  issues, use [itemfile-campaign](../itemfile-campaign/SKILL.md) for acquisition, source
  surveys, and comparison of competing publications. Stage the citation and supported
  corrections to spelling, authorship, date and pagination, alongside relevant quoted
  Detail tags and derived data. Follow the
  [Name evidence rules](../generate-recommendations/references/models/name.md) and
  preserve the provenance of the displaced verbatim citation and search history. When
  attaching the Article, retire the incompatible `StructuredVerbatimCitation` tag and
  retain its useful bibliographic evidence and any verified authority page.
- **Source located.** When the campaign can establish the original page without
  attaching an Article, use `AuthorityPageLink` with the correct printed locator.
  Confirm the link after verifying the name-bearing page. Use
  `StructuredVerbatimCitation.url` for an exact bibliographic match when page-level
  verification or a stable page URL is unavailable. A secondary citation or a series
  homepage can guide the search and belongs in the evidence.
- **Search unsuccessful.** Stage `TypeTag.OriginalCitationSearch(date, comment)` once
  you have established the best-supported work identity, checked relevant holdings and
  copies, and followed concrete leads that are available to check. Use the actual search
  date in `YYYY-MM-DD` format. Identify the sought printing, the catalogs, archives, and
  copies checked, and the specific barrier to verification. Distinguish a restricted
  scan, a copy missing the relevant pages, a print-only holding, and a search that
  turned up no copy. Record the best remaining lead if one exists. If a concrete lead
  remains available to check or the identity or priority of the original publication is
  still in doubt, keep the Name open and record the specific next check. Continue
  through the rest of the scope.

An exact article or volume that can be read online may supply useful evidence even when
its PDF is unavailable. Use the record type supported by the repository and disclose any
file-access limitation. Preserve a distinct decision for an unread original even when a
later printing is readily available. Respect the Name model's citation rules for
informal or otherwise exceptional records. Keep any in-scope exception visible with its
reason.

## Follow up on related Names

Once the exact work and relevant edition or issue are established, look for other live
Names citing that work, including outside the original scope and when the work is
inaccessible. Reuse the bibliographic and search evidence. Confirm each Name's match to
the work, its locator, and its existing and pending evidence before staging an edit.
Apply the same evidence and search criteria to each Name, including before adding a
search tag based on work shared across Names.

Whenever you verify a citation, check what else the accessible source can fill in the
live database. Survey the complete paper, including tables, footnotes, and plates, for
other original acts and evidence such as type designations, specimen and locality
details, spelling, authorship, dates, and etymology. Reconcile the findings by Name ID
against live records and pending recommendations, including Names whose citations are
already attached but whose source-backed data are incomplete.

When the paper is in an accessible ItemFile, including a bound scan containing multiple
volumes, inspect the whole file's contents and indexes and use text search to find other
papers that can fill concrete database gaps. Follow the gap-driven workflow in
[itemfile-campaign](../itemfile-campaign/SKILL.md). Verify the relevant passages and
stage the backed Articles, original citations, and supported companion data for those
Names, including Names outside the original taxon or list. When the source can be read
only in part, record what the accessible material establishes and what still needs
inspection. Extend discovery to neighboring issues, journals, publishers, or other
holdings when the user requests a broader campaign.

## Reconcile and deliver

Refresh the live snapshots before finalizing. Match the full scope list against the
ledger and the projected state after applying the recommendations. Each Name ID should
appear once in the coverage totals, with an original citation, a qualifying source link,
a documented search, or an explicitly outstanding disposition. Report live and projected
counts by outcome, and list every outstanding ID with its next check. Report Names
accounted for separately from original citations verified in the campaign. Record
whether the name-bearing passage was read when reporting source links.

Deliver the guarded manifest, the per-Name ledger with source evidence, and validation
results. Include companion findings by Name ID and their source and disposition. Run
native review, dry run, and complete-proposal snapshot simulation according to
[generate-recommendations](../generate-recommendations/SKILL.md). Record any incomplete
checks, and disclose that the staged recommendations are unapplied.

Give one handoff listing the campaign's manifests and their status. Prefer one active
manifest for compatible outstanding recommendations. List separate prerequisites and
dependent manifests in application order, and distinguish them from optional actions.
Reconcile earlier manifests against live state, active and archived files, and any
replacement before calling them applied or superseded. Keep any outstanding work visible
and apply the archive rules in
[generate-recommendations](../generate-recommendations/SKILL.md).
