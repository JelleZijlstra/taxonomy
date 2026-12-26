# Article recommendations

Read this file when generating Article recommendations or referencing an Article's
authors from other rows. General Article semantics remain in
[docs/article.md](../../../../docs/article.md).

## Guarded library placement recommendations

Use the schema-version 2 `relocate_article` action in `scripts/apply_recommendations.py`
to rename an existing Article, change its folder, or do both together. A combined action
avoids intermediate placements. For example:

```json
{
  "schema_version": 2,
  "action": "relocate_article",
  "confidence": "high",
  "reason": "The reviewed paper concerns France.",
  "evidence": [{ "kind": "source", "text": "The paper's title specifies France." }],
  "object": { "model": "Article", "id": 123, "label": "Mammalia Europe.pdf" },
  "match": {
    "name": "Mammalia Europe.pdf",
    "path": "Mammalia/Inter-group/Europe",
    "kind": "electronic"
  },
  "values": {
    "name": "Mammalia France.pdf",
    "path": "Mammalia/Inter-group/Europe/France"
  }
}
```

Both `match` and `values` require the name and path, even when only one changes. Paths
may be null for unfiled Articles; otherwise they must be relative folder paths. The kind
guard is an `ArticleKind` member name. For a verified launcher, add `match.launcher`
with its `catalog_uuid` and its actual `folder` (null for the root). The catalog path
and launcher folder may differ after a Finder move. The guarded action checks launcher
identity at the source and destination, then reconciles the catalog path and the
observed launcher in the same action. The action rejects stale state, unsafe paths,
invalid new filenames, changes to existing file extensions, conflicting names, and
interacting placement mutations of the same Article. An electronic Article missing an
extension may gain `.pdf` (with the same basename) after its local content is verified
as a readable, nonempty PDF during planning and again before application. This does not
change the managed file's media type. Companion `update_object` rows may change
bibliographic fields (title, year, volume, issue, series, pages, authors, CitationGroup
and tags), but not name, path, kind, type or parent. Rename chains and swaps are
rejected because old names remain reserved for redirects. Separate manual-review rows
are allowed.

Application updates the launcher using its stable Article ID, creates destination
directories as necessary, and preserves the old Article name as a redirect. It does not
move or replace immutable document content. Launcher ownership conflicts fail without
overwriting another Article's launcher. On launcher failure, the original metadata is
restored; a retry reconciles any same-ID launcher left by an interruption. Retries also
repair a missing old-name redirect after metadata has reached its final state. Static
review uses the manifest alone. Dry-run verifies guarded launchers read-only. Snapshot
simulation uses private database and launcher paths.

Use `--review --review-manual --simulate-apply --dry-run` to validate a complete
manifest before separately choosing to apply it. Prefer this action over generic
`set_field` changes to Article names or paths, which do not maintain launchers or
old-name redirects.

## Correcting a PDF registered as generic binary data

Use schema-version 2 `correct_article_pdf_media_type` for an existing electronic `.pdf`
Article whose primary managed file is incorrectly registered as
`application/octet-stream`. Its `match` requires `file_id`, `sha256`, `size_bytes`, and
`media_type: "application/octet-stream"`; `values` must be exactly
`{"media_type": "application/pdf"}`. Use the ordinary guarded Article ID/label, reason
and source evidence fields.

The action verifies every PDF page and the checksum before planning and application. It
supports only exclusively owned files without archive versions, backup receipts, reading
backings or pending library operations. Reject other cases for separate review, and do
not combine this action with another mutation of the same Article. Application records
the old and new media types in library history in the same transaction as the
correction, preserving the file ID and bytes. The ordinary immutable-identity trigger is
checked, temporarily removed inside the locked transaction, and restored before commit;
rollback restores it on failure. The repair registers the verified local file through
the existing source registry; ordinary cache lookup behavior is unchanged.

Review and dry-run make no changes. Complete-proposal simulation applies the repair only
in its private database and validates normal PDF access through the shared read-only
cache. Do not substitute an unsupported direct field edit or replacement of the source
PDF.

## Attaching a multi-PDF reading copy

Use the schema-version 2 `attach_article_pdf_backing` action when a reference Article is
dispersed across one or more managed scans. The Article must have no primary PDF,
ItemFile tag, or existing explicit backing. Guard each source by its Article or ItemFile
ID, exact label, and managed SHA-256:

```json
{
  "schema_version": 2,
  "action": "attach_article_pdf_backing",
  "confidence": "high",
  "reason": "Reconstruct the installment from the bound scans.",
  "evidence": [
    { "kind": "source", "text": "Record the collation and scanned page evidence." }
  ],
  "object": { "model": "Article", "id": 123, "label": "Example (part i)" },
  "match": { "backing": null },
  "values": {
    "sources": {
      "I": {
        "model": "Article",
        "id": 124,
        "label": "Example (1).pdf",
        "sha256": "<64 lowercase hex digits>"
      },
      "II": {
        "model": "ItemFile",
        "id": 125,
        "label": "Example (2).pdf",
        "sha256": "<64 lowercase hex digits>"
      }
    },
    "segments": [
      {
        "source": "I",
        "start_page": 23,
        "end_page": 24,
        "locator": "Pl. I-4 and letterpress"
      },
      { "source": "II", "start_page": 53, "end_page": 53, "locator": "Pl. II-11" }
    ]
  }
}
```

Order the segments for reading. Page boundaries are physical, inclusive, and one-based.
Each source must be used, and the same physical page cannot occur twice. Planning
verifies the file identities and page counts. It may need temporary copies of archived
PDFs when locally verified page counts are unavailable. An identical binding can be
retried. Application installs the backing and updates the launcher and search index.
Record gaps in a separate manual-review row when a scan lacks material that can be
independently documented.

## Assembling a separately issued part

Use schema-version 2 `assemble_article_part` for a bibliographic PART reconstructed from
existing Article or ItemFile PDFs. Identify the part by exact Article ID and label or,
for a new part, by a unique ref and extensionless label. Use an existing root BOOK as
`fields.parent`. Use the complete typed field set `title`, `author_tags`, `parent`,
`year`, `start_page`, `end_page`, `pages`, `url`, `doi`, and `tags` inside
`values.fields`. Put the full contents, including plate labels and uncertainty, in
`pages`. Leave individual page fields null for a collective extent. Supply `values.path`
and the ordered `values.sources` and `values.segments` described above, using persisted
scan IDs, labels and hashes. Document the collation and the identity of each component.

Use `taxonomy.applicator.article_assembly.snapshot(part)` as `match.part` (null for
creation). Populate `match.components` with `article_assembly.component(source)` for
each reviewed single-plate PART to redirect, or an empty list. Each must have the same
`pl. ` locator in both page fields, be a part or a separately filed electronic copy and
have no DOI or active children. Never include a bound volume or a citation spanning more
than the destination part. The component guard covers its fields, primary file, bound
selection, aliases, direct Names and CEs.

The operation verifies the parent, byline, part title, folder, sources, ranges and
launcher destination. It installs the reading selection with a history receipt,
redirects the components and their incoming aliases directly, retains separately owned
files as secondaries and refreshes the launcher and index. The old IDs retain their
metadata and file records. Ordinary references remain on the redirects for normal
reference lint. Do not combine with other mutations of these Articles. Identical retries
check the bindings and redirects and can finish launcher and index work. Review the
entire proposal with snapshot simulation before handoff.

## Filing an existing chapter against its parent's PDF

Use the schema-version-2 `file_article_part` action for an existing, unfiled `physical`
or `reference` chapter. Review the exact opening and closing pages in the parent's
preferred PDF and choose an existing subject folder. The action converts the chapter to
kind `part`, binds the selected pages to that exact PDF, and writes the chapter's own
`.taxonomy` launcher. The chapter keeps its Article ID, name, and bibliographic
metadata. No new PDF is needed.

Set `object` to the existing Article ID and exact current name. The `match` fields are
`kind`, `parent_id`, `parent_name`, and `parent_sha256`. The `values` fields are `path`,
`start_page`, and `end_page`. Use a safe relative folder and one-based, inclusive
physical PDF positions. Put the printed-to-PDF mapping and any excluded blank or divider
pages in `evidence`. The action guards against existing chapter backing, a changed
preferred parent PDF, and destination launcher collisions. The single bound range
supplies PDF access. Adding a separate `PartLocation` would duplicate it.

For an already filed `part` with no PDF backing or range tag, use the same action with
`match.kind` set to `part`, `match.type` set to its current `CHAPTER` or `PART`
publication type, and `match.path` set to its current folder. Set `values.path` to that
same folder. This binds the reviewed pages, verifies or restores the existing launcher
in place, and replaces the part's search index with its selected pages.

## Consolidating copies of the same publication

Use the schema-version-2 `consolidate_article_copy` action to consolidate a reviewed
standalone copy into the preferred Article. An `alternative_version` can be consolidated
into the Article it already points to. Set `object` and `target` to their exact ID and
name, and populate `guard` with
`taxonomy.applicator.library_merge.snapshot(source, target)`. The source must have a
managed primary file. The survivor can have a managed primary file or a managed PDF
selection, such as pages from an ItemFile. The guard records the selection's backing
file and page ranges. Evidence should establish the shared publication, including any
proof-to-final pagination change. A common DOI can accompany evidence from the title,
byline, venue, and the copies' publication or proof statements.

The preferred Article retains its citation and preferred file. The source becomes a
redirect and retains its historical fields and file. Its file associations are available
from the preferred Article's `open_secondary` command. In the Article shell,
`consolidate_copy` asks for confirmation and uses the same operation. The normal library
`check()` can retire the redundant source launcher after verifying the preferred
launcher.

## Creation

`create_article` (schema version 1) creates an Article, optionally creates its ordinary
CitationGroup, and creates unchecked Persons for its authors. It can install a staged
file or use verified ItemFile page ranges; readable PDFs receive text extraction and
search indexing. A no-copy BOOK parent is also supported.

When the user requests cataloging a work without a copy, set `article.kind` to
`"no_copy"`, omit both `file` and `article.backing`, and use an extensionless name.
Verify the citation from independent bibliographic evidence. Normal type, parent, DOI
and duplicate checks apply. Supplements require files. Only BOOK rows may omit both the
backing and the explicit kind.

For a web citation without a file, use `article.type` of `WEB`, `article.kind` of
`reference`, an extensionless name and an HTTP(S) URL in `article.fields.url`. Use
`undated` when the source gives no publication date. Keep access dates in evidence.

For a chapter held as part of an existing book, use `CHAPTER`, kind `part`, and an
`article.parent` with the exact book ID and name. Omit `file` and `article.backing`.
When the parent has a PDF, provide its reviewed `article.parent_sha256` and one
serialized `PartLocation` in `article.tags` with the same parent and inclusive,
one-based PDF pages relative to the parent selection. Intake validates and binds the
pages, then omits the redundant tag. Keep printed page numbers in the chapter fields.
For a parent without a PDF, omit both the hash and the page selection.

Use the [add-article skill](../../../add-article/SKILL.md) to research and generate this
action. It owns a checksum- and size-guarded file move, so do not emulate it with
generic `create_object`. Static review does not access the database or network; planning
expands DOI metadata and validates the database, CitationGroup, existing library folder,
staged PDF, and final destination. Explicit Article metadata overrides CrossRef. The
user must authorize `--apply`; generators and skills must not apply the row themselves.

Omit `file.destination_folder` or leave it blank to use the same folder validator as
`fix_folders()`. For standalone and ItemFile-backed Articles, the applicator uses the
sole suggested folder when there is one and the library root otherwise. An explicit
`file.destination_folder` must be an existing catalog folder. A retry of an Article with
an inferred folder uses its stored path.

For a confirmed proof followed by the final PDF of the same publication, set
`article.supersedes` to the existing Article's exact `id` and `name`. The DOI must agree
unless the sole earlier Article is an electronic journal proof with no DOI and
`start_page="in press"`. In that case supply `article.superseded_sha256` from the
current primary PDF. Keep the same name, title, year, existing authors and journal. Give
explicit numeric start and end pages and any verified volume, issue and DOI. This path
skips DOI expansion and still checks DOI collisions.

Intake applies final bibliographic fields and refreshes the search index on the existing
Article. Its launcher keeps the same name and catalog identity, and the previous PDF is
accessible through `open_secondary`. An explicit destination folder moves that launcher.
If the final Article already exists under the requested name, intake retains its primary
PDF and redirects reviewed earlier copies to it, preserving their files as secondaries.
With multiple earlier copies and no existing final record, the first listed Article
keeps its ID.

## Attaching the first PDF to a reference Article

Use schema-version 1 `attach_article_file` for an existing, unfiled reference or no-copy
Article with a verified standalone PDF. It checks the Article ID and its exact
extensionless name and kind, the absence of PDF backing, and the staged file's checksum,
size and readability. For a no-copy Article, set `article.kind` to `"no_copy"`. If
omitted, the kind guard defaults to `"reference"`.

```json
{
  "schema_version": 1,
  "action": "attach_article_file",
  "confidence": "high",
  "reason": "Give the existing citation a verified electronic copy.",
  "evidence": [
    { "kind": "source", "text": "Verified printed pages and PDF sequence." }
  ],
  "article": {
    "id": 63176,
    "name": "Kansas Saw Rock Blancan (Hibbard 1953)",
    "path": null
  },
  "destination_folder": "Inter-group/North America/USA/Kansas/Neogene",
  "file": {
    "source_root": "new_path",
    "source_path": "rec-staging/Kansas Saw Rock Blancan (Hibbard 1953).pdf",
    "sha256": "<64 lowercase hex digits>",
    "size": 12345
  }
}
```

Application installs the managed file and changes the same Article to `electronic` with
a `.pdf` filename and the chosen existing catalog folder. The Article ID and
bibliographic data are preserved. A redirect keeps the old name resolvable. Application
writes the launcher and refreshes full-text indexing. Retries reconcile the launcher,
redirect, and search index against the installed bytes. The intake copy stays available
for the library's verified archive cleanup. Use `--review --dry-run --simulate-apply`
before application.

## Reassigning one author

Use schema version 2 `update_object` with the `replace_author` operation on
`Article.author_tags` to separate two people whose papers have been assigned to one
Person. Provide the complete ordered byline in both snapshots. Only one position may
change. The planner rejects duplicate authors, changes in length and bylines that match
neither snapshot. The executor rechecks the byline before writing.

For example, this change replaces the second author with a Person created earlier in the
manifest.

```json
{
  "operation": "replace_author",
  "field": "author_tags",
  "old_value": [
    [2, 10],
    [2, 11],
    [2, 12]
  ],
  "new_value": [
    [2, 10],
    {
      "tag": "Author",
      "arguments": {
        "person": { "model": "Person", "ref": "field_author", "label": "Nguyễn" }
      }
    },
    [2, 12]
  ]
}
```

Check any Names attributed to the work separately. For two records of the same
individual, see [Person merges](person.md).

## Author references

A `create_article` recommendation can declare a `ref` on an author, alongside either
name fields or an existing `person` ID/name guard:

```json
{ "family_name": "Yang", "given_names": "Rongsheng", "ref": "author:yang" }
```

Later rows can reference that Person as `{"model": "Person", "ref": "author:yang"}`.
Article intake owns the author's creation or reuse; do not also emit a `create_object`
Person row for that author. The ref identifies the same author during virtual review,
application, and reuse of an already installed Article. Article and author refs share
one namespace and must be unique within the manifest.

## Intake disposition

If a campaign stages files in an intake directory, finish with a checksum-backed
disposition for every campaign-created file. Creation actions must consume cataloged
sources; rejected, duplicate, superseded, or extraction-only files must use
`move_to_not_cataloged` when supported. Re-inventory after authorized application so a
later intake scan cannot rediscover leftovers. The add-article skill describes the
file-action schemas and intake audit.

## Replacing an incomplete or corrupt PDF

`replace_article_file` (schema version 1) replaces the bytes of an existing electronic
PDF Article without creating a duplicate Article or changing its bibliographic fields.
Stage a newly downloaded replacement in `~/Desktop/PDFs/rec-staging/` by default,
following the
[add-article intake guidance](../../../add-article/SKILL.md#2-establish-source-identity).
Visually verify the complete replacement and include the original file's SHA-256 and
byte size as stale-state guards:

```json
{
  "schema_version": 1,
  "action": "replace_article_file",
  "confidence": "high",
  "reason": "The installed PDF omits a source page; the replacement includes the complete paper.",
  "evidence": [
    {
      "kind": "source",
      "text": "Record acquisition URL, source pagination, and image verification here."
    }
  ],
  "article": { "id": 123, "name": "Example.pdf", "path": "Mammalia" },
  "old_file": { "sha256": "<old sha256>", "size": 12345 },
  "file": {
    "source_root": "new_path",
    "source_path": "rec-staging/Example-complete.pdf",
    "sha256": "<replacement sha256>",
    "size": 23456
  }
}
```

The Article's exact ID, filename, path, electronic-PDF kind, installed bytes and staged
bytes are checked before application. A completed retry can use the installed
replacement. Paths must remain within the configured roots, and conflicting file
destinations or simultaneous Article field mutations are rejected. Review and dry-run
perform no filesystem or database writes.

On explicit application, the verified replacement becomes the preferred file and the old
PDF becomes a secondary file on the same Article. The action refreshes the PDF text and
search index. Archive and intake cleanup follow the managed library workflow. Record
each campaign-created intake file's disposition as usual.

## ItemFile-backed Articles

`create_article` also accepts `article.backing` instead of a top-level `file`. Use an
extensionless Article name. The action creates `ArticleKind.reference` with an
`ArticleTag.ItemFile` and infers a folder for its launcher. Bibliographic metadata,
authors, CitationGroup, Article refs, and parent rules otherwise work as usual.

```json
{
  "schema_version": 1,
  "action": "create_article",
  "confidence": "high",
  "reason": "The volume contains the verified paper and its plate.",
  "evidence": [
    {
      "kind": "source",
      "text": "Record BHL item/page URLs and verified printed-to-PDF page mapping."
    }
  ],
  "article": {
    "ref": "paper",
    "name": "Mammalia-example",
    "type": "JOURNAL",
    "fields": {
      "title": "Example paper",
      "year": "1900",
      "volume": "12",
      "start_page": "25",
      "end_page": "30"
    },
    "authors": [{ "family_name": "Example", "given_names": "Ada" }],
    "citation_group": { "id": 123, "name": "Journal name" },
    "backing": {
      "item_file": { "model": "ItemFile", "ref": "volume" },
      "start_page": 41,
      "end_page": 46,
      "auxiliary_ranges": [{ "start_page": 201, "end_page": 202 }]
    }
  }
}
```

The ItemFile target is either a typed manifest-local ref declared by `create_item_file`
(`item_file.ref`) or an existing `{"id": 123, "filename": "Exact volume.pdf"}` guard. A
typed ref may include a `label` matching the ItemFile filename. Primary and auxiliary
ranges are inclusive, one-based physical PDF positions, not printed pagination or BHL
page IDs. Ranges must be nonoverlapping and within the verified PDF. Auxiliary pages are
indexed after the primary text, in physical-page order, and are intended for plates or
supporting material, not separately published installments. Omit `auxiliary_ranges` when
there are none. Do not duplicate backing tags in `article.tags`.

Planning checks ItemFile identity, metadata compatibility and PDF ranges and snapshots
its bytes. Application verifies the installed backing still matches before creating or
indexing the Article. A bundled ItemFile is installed first regardless of manifest row
order. The Article's `ref` can then be used in Name fields and structured tags through
the generic schema-v2 actions. Static review, virtual lint, dry run and retries work for
the combined bundle; staging and review do not install files or write database records.
