# Library duplicate rules and guarded merges

The Article lints `dupe_journal_title_pages`, `dupe_journal_author_pages`, and
`dupe_thesis` report candidates for review. They do not merge records automatically.

- `dupe_journal_title_pages` requires the same journal name, volume, normalized title,
  ordered resolved authors, and either start or end page. Series and issue may differ.
- `dupe_journal_author_pages` requires the same journal name, volume, ordered resolved
  authors, and both page boundaries. Issues must agree unless one is absent. PartialPage
  records are excluded from this rule.
- `dupe_thesis` requires the same normalized title, ordered resolved authors, and year;
  month/day precision and institution differences do not prevent a match.

All three exclude invalid records, alternative versions, incomplete works, in-press
records, and missing or anonymous authors. Title normalization preserves leading numbers
so numbered installments remain distinct. Thesis year ranges remain distinct from a
single year. Normal `IgnoreLint` tags can suppress reviewed false positives.

## Manifest actions

The schema-version 2 actions `merge_article` and `merge_item_file` are available through
`scripts/apply_recommendations.py`. They require bibliographic review establishing that
the records describe the same work and identical primary file identities. A matching
checksum alone is insufficient: distinct works may share pages or scans.

Provide `object` and `target` ID/label snapshots, confidence, reason, evidence, and
`guard` from `taxonomy.applicator.library_merge.snapshot(source, target)`. The guard
contains all modeled fields and each primary file's SHA-256, size, and media type, plus
an empty `references` mapping. Planning rejects stale metadata or files, invalid
survivors, alternative Article versions, and overlapping mutations. Stage edits to merge
participants separately.

Application calls the model's merge method, retains the source redirect and file
history, and leaves references for ordinary redirect lint. Article merges transfer DOI
when missing and preserve source tags/URLs, but do not generally transfer scalar
metadata. ItemFile merges fill missing scalar fields and preserve tags and alternative
URLs. Choose the survivor accordingly and document remaining scalar differences.
ItemFile page ranges remain valid because the primary files are identical. A retry is
skipped when the expected merged metadata still matches; later edits require review.

Use `--review --review-manual --simulate-apply --dry-run` with the canonical runner.
Simulation writes only to a disposable SQLite snapshot; no library files are removed.
Check both the summary and remaining diagnostics, since offline PDF/network checks may
be incomplete. Generation and review do not authorize application to the live database.
