---
name: ingest-classification
description: >-
  Transcribe a taxonomic classification and, only when explicitly requested,
  source-backed occurrences into native, reviewable recommendation JSONL. Use for
  ClassificationEntry ingestion, classification tables or checklists, source-local
  hierarchy validation, reconciliation reports, occurrence extraction, and coverage
  assertions in the taxonomy repository.
---

# Ingest a classification

Keep transcription, reconciliation, validation, and database mutation separate. The
deliverable is native recommendation rows in one manifest, not a CE sidecar.

## Author from the source

For a small source, write schema-version 2 rows directly. For a repeated or complex
source, use the pure types in `taxonomy.applicator.classification`:
`ClassificationBundleBuilder`, `ClassificationDraft`, `OccurrenceDraft`,
`LocationDraft`, and `DraftEvidence`. Put one-off extractors in `recs/scripts/` and
manifests in `recs/manifests/`.

Resolve a repository Article and cached text with `scripts/article_info.py`. Render PDF
pages when columns, typography, tables, or printed pages matter. Use the exact Article
name/ref and preserve source spelling. Do not add unprinted higher taxa merely to make
the hierarchy complete.

By default, ingest the paper's main classification, including its taxonomic accounts and
synonymies, rather than every name mentioned in discussion, legends, plates, indexes, or
comparative tables. Read those other sections for evidence relevant to the main
classification; ingest their additional name usages only when the requested scope calls
for them. State the selected scope in the coverage report.

For a whole-paper Detail/type-data campaign, read the whole paper and cover all new
names, taxon account/section headings, and associated formal synonymies, not just the
target Names. Reuse and enrich existing CEs where appropriate.

When full classification ingestion is explicitly deferred in an
Article/original-citation campaign, follow
[add-article's companion extraction rule](../add-article/SKILL.md#7-review-related-names-and-write-companion-recommendations):
all original nomenclatural acts in scope still need citation, Detail, and supported
derived data. This can use direct Name recommendations without CEs. A limited CE
ingestion must retain the source-supported parents and state partial coverage; it must
not turn omitted classification work into a manual-review blocker for readable new-name
accounts.

Preserve printed subgenera, rank markers, ligatures, and mixed capitalization in
`CE.name`: `Blarina (Cryptotis) squamipes`, `Perameles macroura var. torosus`,
`Lepus Washingtonii`, and names containing `æ` or `œ`. Recording the rank separately
does not justify deleting `var.` from the name. Entirely capitalized headings may be
normalized (`RODENTIA` → `Rodentia`). Expand unambiguous abbreviated generic names
(`L. europaeus` → `Lepus europaeus`), retaining the printed form in the source snapshot.
Keep corrected-name handling separate from this transcription.

Ingest occurrences only when the user explicitly requests occurrence ingestion. A
request for a full classification ingestion does not include `OccurrenceRecord`
creation. Historical identifications may have changed, making occurrence reconciliation
more work than the records justify. Continue extracting source-backed type-locality and
specimen evidence for CEs and Names within scope; that evidence does not require
separate occurrence records.

Each ClassificationEntry must have:

- one source name and Rank;
- a precise source-page locator, using the repository's page syntax;
- its Article ref;
- a typed source-local parent ref only when supported by the source;
- a source-only `raw_data` snapshot; and
- source-page evidence.

Within one Article, combine repeated usages of the same name and treatment into one CE,
preserving their locators and source snapshots. Prefer the principal account; an
abbreviation, question mark, or parenthetical variation alone does not require another
CE. Retain a separate entry when it records a genuine spelling, distinct cited usage, or
materially different identification. Page lists and ranges are allowed when supported,
but generally prefer using a single page pointing to the main place where the name is
discussed. Keep different synonym citations, attributions, qualified identifications,
and publication installments separate. When supplementary usages are in scope, combine
matching text, legend, and table usages instead of creating redundant CEs. Use the
parser in `taxonomy/db/models/name/page.py` for Roman numerals, plates, and raw
locators.

Supply verified `PageLink` tags for each retained locator when a page URL is available,
including legends and foldouts within scope. Preserve each quotation's own `page` and,
where available, `page_link`, which may differ from the CE's naming page. Record an
unavailable link explicitly in the review rather than adding an unexplained ignore.

Source evidence is quotation-sensitive. Every tag whose name ends in `Detail` must be a
direct quotation from the cited source, with only transcription-level normalization. CE
`type_locality` and `TypeSpecimenData` must follow the same rule because materialization
copies them to Name `LocationDetail` and `SpecimenDetail` tags. In the builder, the
corresponding arguments are deliberately named `type_locality_quote`,
`type_specimen_data_quote`, and `etymology_detail_quote`. Put paraphrase or inference in
recommendation evidence, structured data, or a non-Detail comment instead.

When extracting or correcting Detail/type evidence, read the shared
[Name evidence rules](../generate-recommendations/references/models/name.md#detail-and-type-evidence)
for quotation selection, tag semantics, source discrepancies, and companion repairs to
already-transferred Name tags.

For each original nomenclatural act, inspect the whole account, distribution section,
and relevant legends before completing its source data. Transcribe locality, material,
and stated etymology wherever they occur. `TypeSpecimenData` includes the described
fossils or other material, collectors, and repositories even without an explicit type
designation; do not infer a holotype or other type fixation from that alone.

If the source provides no relevant information after that review, add the argument-free
CE tag `NoLocation`, `NoSpecimen`, or `NoEtymology` as appropriate. These tags are only
needed when the CE represents an original citation; this is an authoring recommendation,
not a lint requirement. They describe absence of information in this source, not an
unread passage, missing scan pages, or lack of a formal type designation. Lint transfers
them to the Name with the CE Article as `source`, and transfers matching Name absence
tags back to the CE.

Give the full main classification within the selected scope, including higher taxa used
in headers. For an accepted species, create an entry for the genus even if there is no
explicit header, and for an accepted subspecies, create an entry for the species too.
These parents are implicit in the accepted source combination; do not import a modern
higher classification. Names appearing only in synonymies take the appropriate synonym
rank and belong beneath the source's accepted account. Do not create an accepted genus
or species parent solely from a historical synonym's combination.

Use `normalized_name` concepts only for abbreviations or nonstandard presentation, not
to correct spelling, modernize a combination, or choose synonymy. Database
reconciliation belongs in `mapped_name`, not the source snapshot. Let corrected-name
inference remove rank markers and normalize ligatures/casing for matching; use a
`NormalizedName` tag only when needed, without replacing the printed `CE.name`.

When a source uses an incidental mistaken spelling for the same treatment, use
`AuxiliaryName` if appropriate: its parent is the principal CE of the same rank, and its
mapped Name represents the misspelling. For example, a plate's mistaken spelling can be
auxiliary to the text account. Preserve the printed spelling; do not use this tag to
collapse a distinct nominal name or a different attribution.

When occurrence ingestion is explicitly requested, nested occurrences are convenient in
the draft builder but lower to separate OccurrenceRecord `create_object` rows. Preserve
verbatim locality in `locality_text`. Record one Voucher tag per cited specimen and use
typed Collection refs. Every occurrence must have either a justified Location ID/ref or
a LocationHint that makes the unresolved state explicit. Set its reconciled Taxon
explicitly when the CE mapping supports one; do not make the applicator infer a Taxon
from source layout. Use ObservationKind only with an observation basis and
SpecimenDetail only with voucher evidence.

## Mark partial Article coverage

When a CE ingestion leaves an Article's main classification incomplete, include
`ArticleTag.PartialClassification` in the same manifest. Assess the combined coverage of
existing and proposed CEs across the Article, including when the request covers only a
clade, page range, or set of original names. Lint treats an Article with any CEs as
fully covered unless the Article has this tag.

- For an existing Article, use a guarded schema-version 2 `update_object` with an `add`
  change on `tags` and the serialized tag as its `value`. Use the exact Article ID and
  label. Reuse an existing `PartialClassification` tag if present.
- For a new Article, include the serialized tag in `create_article`'s `article.tags`
  alongside any other reviewed tags. For either action, generate the payload with
  `ArticleTag.PartialClassification(comment="…").serialize()`, briefly describing the
  scope covered.
- If the combined CEs now cover the full main classification, remove any existing
  `PartialClassification` tag with a guarded update using its exact stored value.

Keep the `check_coverage` row for reporting the selected scope. It does not set the
Article tag.

## Native row model

- Use `create_object` with an explicit persisted-field `match` for each new CE,
  occurrence, Location, or ordinary Name.
- Use `update_object` with guarded `set`, `add`, and `remove` changes for an existing
  object that needs enrichment.
- Use typed `{model, ref}` values for proposed objects and guarded `{model, id, label}`
  values for persisted objects. Refs may appear in structured ADT tag arguments.
- For a largely uncovered group, add a `Materialize` tag to faithful CEs. Cleanup maps
  an unambiguous existing Name first; otherwise it creates a Taxon/base Name for an
  accepted entry or a synonym Name on the parent Taxon, then removes the tag. A root
  accepted CE must give the nearest existing ancestor as `parent_taxon_id`; descendants
  derive placement from their CE parents. Use explicit `create_taxon` only for an anchor
  or another Taxon graph that cannot be derived from the source classification.
- When ingesting an older mammal paper, normally propose only new `ClassificationEntry`
  objects (and `OccurrenceRecord` objects only when occurrence ingestion was explicitly
  requested), not ordinary `Name` objects. Once the CEs exist, classification lint maps
  existing Names or creates missing combinations and misspellings. Use `Materialize`
  only on accepted CEs that need taxon materialization; it is not necessary solely for a
  name combination or misspelling.
- If a source-root CE belongs beneath a Taxon materialized from a different Article in
  the same manifest, use `MaterializeParent` (or the builder's `materialize_parent`)
  instead of inventing a cross-Article source parent. It is a reconciliation
  instruction: cleanup waits for the referenced CE's mapped Taxon, while both Articles
  retain their faithful source-local trees.
- Carry a directly quoted etymology in the CE `EtymologyDetail` tag. It is copied to the
  mapped Name with the CE Article as its source during cleanup.
- Mark a CE that is the original nomenclatural act with `OriginalCitation` (or pass
  `original_citation=True` to the builder). Materialization sets the CE Article as the
  new Name's original citation and uses the CE authority to select the exact act authors
  from the Article, including an explicitly attributed author subset.
- For an accepted later combination whose original Name is also absent, add
  `MaterializeBaseName` (or pass `materialize_base_name` to the builder) with the
  original spelling, original page, and optional original rank. If the original
  description Article exists, reference it and derive the authors and Code date from it.
  Otherwise leave `original_citation` blank and provide `verbatim_citation`,
  `citation_group`, and ordered `authors`; do not create a metadata-only Article merely
  to fill the field. The combination Name always inherits the CE Article's Code date.
  Cleanup atomically creates the accepted Taxon, the original base Name, and a separate
  name-combination Name sourced to the CE Article; the CE maps to the combination Name.
  Do not combine this instruction with `OriginalCitation`.
- `ClassificationBundleBuilder.article()` accepts either an Article ref produced by the
  manifest or a guarded `article_id` plus `article_label` for an existing Article.
- Use `check_coverage` to report complete/partial source scope. It never deletes.

The builder validates same-Article parents, cycles, duplicates, species/genus agreement,
page syntax, duplicate occurrence identities, and explicit Location resolution. Treat
failures as transcription problems, not invitations to weaken the checks. Lower drafts
deterministically: keep stable refs and source order, and require the same drafts plus
reconciliation snapshot to produce byte-identical JSONL. An existing exact match with
equivalent complete values is already applied; partial, conflicting, or ambiguous
matches require an explicit guarded update or manual review rather than implicit
enrichment.

## Review

Run without database writes:

```bash
CLIRM_READONLY=1 \
/Users/jelle/py/venvs/taxonomy314/bin/python \
  scripts/apply_recommendations.py MANIFEST \
  --review-classification --review-reconciliation --review-manual \
  --virtual-lint-issues-only --dry-run
```

Database read-only mode does not imply offline mode. API lookups such as Crossref,
GeoNames, or Nominatim are allowed when useful and may populate `urlcache`; preserve
their returned provenance and never turn a fuzzy lookup into an unsupported mapping.

Verify every name, Rank, page, source parent, locality, basis, tag, and quote against
the rendered PDF, not OCR alone, including specimen numbers, sex symbols, and dates. In
particular, search every emitted `*Detail`, CE type locality, and `TypeSpecimenData`
back to the source page before handoff. Verify the projected Article tag against the
combined CE coverage. Review ambiguous and unrecognized reconciliation candidates
explicitly. Autofixable lint findings may remain for the optional post-apply cleanup;
unresolved non-autofixable findings need correction or review. Account for every
remaining finding as expected automatic cleanup, a demonstrated virtual-state
limitation, a justified exemption, or an explicit unresolved decision with evidence and
a next step. Verify the projected final objects before calling a finding a simulation
artifact. A successful dry run does not by itself establish clean lint; report
unavailable resource checks separately.

Before handoff, audit synonym ranks and parents, redundant caption/table entries,
omitted subgenera or rank markers, altered source spellings, unjustified additional type
quotations, misuse of `SourceDetail`, and unsupported Name relationships or homonym
mappings. Separate database mistakes from discrepancies in the source, and state what
remains unreviewed. For complete-proposal autofix simulation and its file-intake
limitations, follow
[generate-recommendations](../generate-recommendations/SKILL.md#workflow).

Never run `--apply` without explicit authorization. If authorized, the generalized
`--edit-applied` option performs formatting and `edit_until_clean()` after the entire
selected plan succeeds. It is required for `Materialize` tags because persistent object
creation is deliberately a deferred, non-virtual-safe structured lint fix.

The database has high coverage only for some groups. Check the relevant Taxon's
inherited coverage (`get_coverage()` / `is_high_coverage()`) and existing Name
candidates instead of inferring coverage from broad labels such as "not a mammal".
Outside covered groups, where no appropriate Name exists and expansion is outside scope,
add an `IgnoreLint("mapped_name", comment="...")` explaining why the mapping is
intentionally unresolved. Missing mappings inside covered groups need reconciliation or
explicit review, not a blanket exemption.

When adding names with authorities in the original source, the default lint autofix will
often not fill in mapped names if the author is not spelled exactly as in the source. In
those cases, include the mapped name in the proposal if the correspondence is clear,
with evidence for the match. Preserve the source authority rather than rewriting it to
satisfy inference. Identical spelling alone does not establish identity when
attribution, date, or nomenclatural history differs.

Prefer retaining a supported `mapped_name` and letting the specific lints expose
remaining discrepancies. Do not clear the mapping or suppress mapping inference merely
to avoid a date, spelling, authority, or availability finding. In particular, an
incorrect subsequent spelling recorded from a later source can still be the right
mapping for an earlier CE: retain the mapping and let Name lint redate it to the earlier
usage, or propose a source-backed correction if automatic cleanup cannot do so.

A misidentification or disagreement over species boundaries does not by itself make a
mapping unsuitable. Preserve the source's identification and normally retain the
corresponding Name; suppress a candidate when it represents a genuinely unrelated name
or taxon, not merely a different circumscription of the species. Keep unresolved
discrepancies visible through the relevant lints and explain them in the review rather
than replacing them with blanket mapping exemptions.

When adding entries from synonymies, sometimes the source will cite later usages of a
name. It is fine to map those to an earlier usage of the same nominal name in the same
combination. Prefer a `ReferencedUsage` tag when the cited usage already has a CE;
distinguish the author's own identification from a citation of somebody else's
identification. Do not create a new misidentification Name for a cited historical usage.
Reuse the exact earlier CE, or ingest the earlier paper with the same coverage standards
when needed and within scope; otherwise record the dependency and add an explained
`IgnoreLint("needs_referenced_usage")` when necessary. Preserve the printed citation and
date in either case. Keep distinct cited usages and identifications separate as CEs even
when they map to the same Name. Do not conflate unrelated homonyms or distinct nominal
names merely because the combinations match.

Routine earlier combinations and ordinary spelling materialization belong to lint
cleanup. Do not force uncertain relationships to satisfy lint: deliberate corrections,
nominate-form labels such as `typicus`, and uncertain synonym identities do not by
themselves justify `IncorrectSubsequentSpellingOf`.

When adding an informal taxon (e.g., a vernacular-language group, or a name of the form
`Genus sp.`), add the `Informal` tag to indicate that no mapped name is necessary.
