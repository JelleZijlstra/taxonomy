---
name: review-potential-citations
description: >-
  Review Names and candidate Articles from the taxonomy database's
  find_potential_citations() command. Verify original citations in the sources, stage
  Name corrections and Article-specific ignore tags, and survey confirmed papers for
  additional missed citations.
---

# Review potential citations

Work from the taxonomy repository root. Use
[generate-recommendations](../generate-recommendations/SKILL.md) for read-only database
access, guarded JSONL, and validation. Read its Name reference and manifest format
before building the recommendations. Leave application to the user.

## 1. Record the candidate inventory

Choose a fresh path and run the [exporter](../../scripts/potential_citations.py):

```bash
mkdir -p recs/data
CLIRM_READONLY=1 /Users/jelle/py/venvs/taxonomy314/bin/python \
  -m scripts.potential_citations recs/data/potential_citations_YYYYMMDD.jsonl
```

The exporter calls `find_potential_citations(fix=False)` with its default aggressive
matching and records one row per Name, with the Name ID, each candidate Article ID and
catalog name, and its match reasons. The shell command defaults to interactive fixing
when called directly. Use an inventory from a successful run and record any user scope
filters and both the Name and Name–Article pair counts. Preserve the raw inventory and
track a disposition for every in-scope pair, including when a Name has multiple
candidates. Group work by Article so that each source can be read once.

## 2. Verify each candidate

Recheck the Name and Article in the live database before proposing changes. Open the
cataloged source at the cited pages and inspect the relevant text, plates and captions
as needed. Verify the printed locator, the act or usage represented by the Name record,
and its publication. Compare stored citations, authority links, and concrete competing
sources when needed to distinguish first publication, a later use, and a different work
from the same author or year. Use match reasons to guide the comparison and verify OCR
against page images.

- **Confirmed.** Set the Name's `original_citation` to the verified Article with an
  expected old value of `null`. Check the original spelling and combination in
  `original_name`, `page_described`, authorship, date, and nomenclatural status against
  the source. Bundle supported corrections and relevant verbatim Detail tags with the
  citation. Follow the Name reference for type and locality evidence and preserve useful
  existing provenance.
- **Disproved.** Recommend adding `TypeTag.IgnorePotentialCitationFrom(article=article)`
  to this Name's `type_tags`, using the exact candidate Article. Serialize with the
  model's `.serialize()` and give the inspected pages and reason for rejection in the
  evidence. Make a separate determination for each candidate, even if another Article is
  confirmed for the same Name. When a Name has both outcomes, include both changes in
  its guarded `update_object` row.
- **Unresolved.** Record the specific evidence or comparison still needed and use
  `manual_review` for a concrete pending decision. An inaccessible source, inconclusive
  pages, or a failed OCR search leaves the suggestion open.
- **Already resolved.** Record intervening changes that settle the case and omit stale
  actions. Use the refreshed state for any remaining source-backed corrections.

## 3. Survey confirmed papers for other missed citations

Once any candidate in a paper is confirmed, survey the rest of the paper, including
tables, notes, plates and captions, for additional original acts. Check them against the
database by spelling, authorship, date, and context, including Names absent from the
inventory. Stage supported missing `original_citation` links and companion Name changes
in the same manifest. Record unmatched acts for review after checking for variants and
synonyms. Deduplicate work by Name and record the pages reviewed, any gaps in access,
and the disposition of additional leads.

Validate the full manifest using the review, dry-run and simulation workflow in
generate-recommendations. Deliver the raw inventory, validated manifest, and coverage
ledger with candidate outcomes, additional Names found through paper surveys, and
unresolved leads.
