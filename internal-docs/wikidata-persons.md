# Wikidata links and Person comparisons

`PersonTag.Wikidata(text="Q42")` stores an identity link on the canonical Person. It
supplements the existing Wikipedia (`Wiki`) tag. Aliases and redirects obtain their
effective identifiers through their target; the report also examines links stored on
aliases and redirects without moving or rewriting them.

## Read-only report

From the repository root, using the project's Python environment:

```sh
CLIRM_READONLY=1 python -m scripts.wikidata_person_report --limit 10
CLIRM_READONLY=1 python -m scripts.wikidata_person_report --person-id 5 --person-id 8
CLIRM_READONLY=1 python -m scripts.wikidata_person_report --output recs/manifests/wikidata_people.jsonl
```

The default output is `recs/manifests/wikidata_people.jsonl`. Without a limit or Person
selection, the report examines all canonical identities with a Wikidata or Wikipedia
tag, including tags on their aliases and redirects. A selected alias selects the
complete canonical identity. `--limit` caps identities fetched, not API requests.
Requests are rate-limited to one per second; a full run can be slow.

The command forces `CLIRM_READONLY=1` before importing database models. It writes only
the report and external responses in the separate URL cache. New successful responses
expire after 365 days plus up to 30 days of per-key jitter. Missing items and unlinked
pages expire after one day. HTTP/API failures are not cached as missing data.

Each JSONL row contains:

- The canonical Person and the original source rows, with their current tags and
  compared fields.
- Wikipedia page properties, redirects, page revision information, and retrieval time;
  item IDs are obtained from `wikibase_item`, without name searches.
- Full Wikidata entity responses, including labels, aliases, sitelinks, all ranks,
  references, qualifiers, statement IDs, item revision, and retrieval time.
- Comparisons for birth, death, ORCID, and Open Library author ID. BHL creator and
  Bionomia statements are included as discovery evidence.
- Issues, request errors, and a candidate QID when no blocking issue was found.

This is **review evidence, not an executable recommendation manifest**. A candidate QID
is not a confirmed identity or permission to import facts. Check the underlying sources
before accepting a change. `compared` means the comparisons completed without a blocking
issue, not that every value has independent source validation. `review` indicates
uncertainty or disagreement. `error` means the row is incomplete; the command still
writes the results and exits with status 1. Explicitly selected people without links
receive `no_links` rows.

Duplicate detection considers all stored identifiers and all items resolved within the
run. With selection or a limit, unresolved Wikipedia links outside the selected scope
may still conceal duplicates. It never merges people.

## Comparison rules and lints

Deprecated statements remain in the snapshot but do not participate in comparisons. All
other statements participate, even when one has preferred rank. An item must have a
non-deprecated human (`Q5`) instance-of statement before its personal fields are
compared. Additional classifications such as national hero do not invalidate that
statement. This requirement is waived when the Person uses the `organization` naming
convention or has an explicit `wikidata_entity_type` exception (described below).
Organizations bypass the human-only check in both lints and the report. Disambiguation
pages, section links, section redirects, and version-specific URLs require identity
review.

Birth and death compare **years only**: `1877` and `1877-03-28` both mean `1877`.
Multiple statements giving the same year are not a conflict. Missing dates, including
unknown/no-value statements, do not disagree with a locally stored year. Gregorian and
Julian dates use the year as stated, without calendar conversion; BCE years use a minus
sign. Qualifiers describing calendar notation (including Brandt's "specified date of
both Julian and Gregorian calendar") do not hide the year. Approximate, disputed, or
otherwise qualified years may match an existing local year, but are not automatically
imported. Coarser-than-year precision and unsupported calendars remain review evidence.

The `wikidata_profile` lint requires both `NETWORK` and `SLOW` resources. It fills empty
birth/death fields with a single unambiguous year when ordinary or structured autofix is
enabled. It never writes month/day precision or replaces an existing conflicting year.
It also adds an ORCID tag when none is stored and Wikidata has a single valid,
unqualified ORCID. Existing ORCIDs are never replaced. Missing items, redirects,
uncertain years, and ORCID disagreements remain diagnostics. Non-human entity warnings
have the separate `wikidata_entity_type` label. Multiple stored Wikidata identities must
be resolved before this lint can import facts. The report itself stays read-only even
when its comparisons identify an available lint autofix.

## Primary and additional Open Library identifiers

`ol_id` is the primary Open Library author record. Additional records are stored as
`PersonTag.OpenLibrary(text="OL123A")`. `Person.get_ol_ids()` and Open Library author
lookup recognize both the primary ID and the extra tags.

When Wikidata supplies a single valid author ID and there is no competing local ID,
`wikidata_profile` autofills an empty `ol_id`. When there are several candidates and no
primary, it emits author-page links so you can inspect the records and set `ol_id` to
the one with the most data. It does not choose a primary by identifier order, Wikidata
rank, or a guessed completeness score.

Once a primary is set, the lint adds missing Wikidata IDs as extra `OpenLibrary` tags
and preserves the primary, even if Wikidata does not list it. Already retained extra IDs
no longer cause a repeated multiple-ID warning. `openlibrary_tags` removes an extra tag
when its ID is also the primary (for example, after you change which record is primary).
The `subject named as` qualifier (P1810) does not block autofill; invalid IDs and other
qualifiers remain review cases. Open Library links accompany choice/review messages and
addition fixes.

The offline `duplicate_openlibrary` lint flags author IDs shared by different canonical
people, checking both primary IDs and extra tags. It links to the shared author page for
review and does not automatically merge people.

Offline lint validates Wikidata and extra Open Library ID syntax, flags multiple
Wikidata IDs and Wikidata tags on aliases/redirects, and detects duplicate QIDs on
canonical people.

## Entity-type exceptions

The `wikidata_entity_type` lint checks whether a linked item is an individual human. It
checks existing Wikidata tags, or resolves Wikipedia links when no tag has been added
yet. The human-only check is not applied to `organization` records. It has the same
`NETWORK` and `SLOW` resource requirements as the other Wikidata lints.

For a deity, mythological figure, fictional character, or another intentionally
non-human identity, add a narrowly scoped exception with an explanatory comment:

```python
PersonTag.IgnoreLint("wikidata_entity_type", comment="Hindu deity")
```

This suppresses only the entity-type warning. Wikipedia-to-Wikidata inference, profile
comparisons and their autofixes, and the read-only report remain active. Ambiguous
Wikipedia links, missing items, and conflicting identity links are still checked. The
type exception is retained while the non-human finding applies, and when network/slow
resources are unavailable or type evaluation fails. If the item later passes the type
check, normal unused-ignore cleanup can remove the exception.

Without an exception, a non-human item is reported by `wikidata_entity_type`, and link
inference/profile imports wait for review instead of repeating the warning under their
own labels. Use this exception rather than ignoring all of `wikidata_from_wikipedia` or
`wikidata_profile`.

`NamingConvention.mononym` (formerly `ancient`, still enum value 7) describes a
single-name structure for historical or modern people. It does not classify the person
as religious, mythological, fictional, or historical and does not waive the Wikidata
type check. No new entity-category tags are required for these exceptions.

The separate `wikidata_from_wikipedia` lint also requires `NETWORK` and `SLOW`. For a
canonical Person with Wikipedia links but no Wikidata tag, it proposes an add-tag fix
and applies it when ordinary or structured autofix is enabled. Every Wikipedia link must
resolve without an identity-review flag, and all linked items must be individual humans
resolving to the same QID (following item redirects), with the human-only requirement
waived for `organization` records and reviewed `wikidata_entity_type` exceptions.
Missing pages/items, ambiguous links, conflicting QIDs, and API failures do not produce
a fix. Existing Wikidata tags, aliases, and redirects are left alone. It preserves the
Wikipedia tags and does not import dates or other personal data; biography discrepancies
remain the responsibility of `wikidata_profile`.

API references: [Wikibase API](https://www.mediawiki.org/wiki/Wikibase/API),
[Wikipedia page properties](https://www.mediawiki.org/wiki/API:Pageprops), and
[Wikidata date semantics](https://www.wikidata.org/wiki/Help:Dates).
