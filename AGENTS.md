# Repository Guidelines

## Goal

This repo contains the code behind a database covering the nomenclature, taxonomy, and
geographic distribution of animals. Mammals are covered comprehensively, and there is
coverage of a few other groups.

Core goals are:

- Accuracy: All information should be precise and accurate.
- Traceability: All claims should be supported by sources, and it should be possible to
  trace the database's decisions back to these sources.
- Consistency: Similar cases should be treated similarly across the database.

Important technical tools include:

- The lint system, which checks database objects against a series of invariants. Many
  lint checks infer data from external sources or other tables; such inference lints are
  often paired with checks that alert if the inferred data differs from that actually in
  the database.
- A distinction between source data, which is directly quoted from a source, and derived
  data, which is interpreted into the database's structured format.

The models aim to directly represent useful, interpretable concepts:

- Name: a name that appears in the scientific literature
- Taxon: a taxon that can be included in a classification
- Location: a specific geographical place
- Region: a defined region in the world, usually political
- Period: a period in geological time
- StratigraphicUnit: a unit like a formation or member
- Person: a person involved with data in the database
- Article: a citable work
- CitationGroup: an organizing tool for citations (usually a journal)
- NameComplex: a group of genus-group names with a shared etymological element
- SpeciesNameComplex: a group of species-group names with a shared etymological element
- OccurrenceRecord: a source-supported occurrence of a taxon in a specific place
- ClassificationEntry: a name appearing in a specific source
- Occurrence: deprecated model for storing the occurrence of a taxon in a region
- ItemFile: a file representing a whole volume or issue
- IssueDate: the date a whole journal issue was published

Two models represent private data that does not usually interact with the rest of the
database:

- Book: my private library including non-taxonomic books
- Specimen: my private biological specimens

And a few models serve narrow specialized purposes (SpeciesNameEnding, NameEnding,
ArticleComment, NameComment, CitationGroupPattern, SpecimenComment, IgnoredDoi).

## Project Structure & Module Organization

- `taxonomy/`: Core library and CLI (`shell.py`); DB models under `taxonomy/db/`.
- `hsweb/`: Minimal web UI (run with `python -m hsweb`).
- `data_import/`: Durable import infrastructure and maintained importers.
- `recs/`: Local Codex-generated recommendation artifacts. One-off extractors and
  generators go in `recs/scripts/`; active JSONL manifests go in `recs/manifests/`. Keep
  completed, superseded, and finished temporary manifests in `recs/manifests/archive/`.
  Every thread generating an MDD changefile must write it directly to
  `recs/changefiles/` with a unique descriptive JSONL filename. Keep supporting reports
  in `recs/reports/`. Leave pending changefiles in place for the user. The applicator
  moves completed files to `recs/changefiles/archive/`. These directories are
  intentionally untracked.
- `scripts/`: Durable reports, maintenance tools, and recommendation applicators
  (`python scripts/<name>.py`).
- `docs/`: User/developer docs.
- `mapper/`: Mapping helpers and inputs.
- Tests live next to modules (e.g., `taxonomy/db/models/name/test_*.py`).

## Setup, Build, and Dev Commands

- Use `/Users/jelle/py/venvs/taxonomy314/bin/python` to run Python commands.
- Install deps: `uv sync`.
- Run CLI shell: `python -m taxonomy.shell`.
- Run web app: `python -m hsweb`.
- Lint: `ruff check .` Format: `black .`. For type-checking, first create a unique cache
  directory outside the repository, then run
  `MYPY_CACHE_DIR=/tmp/taxonomy-mypy-<unique-run-id> mypy .` (replacing the placeholder
  with a value unique to that invocation).
- Codex agents must not share a mypy cache between invocations. This applies in
  particular to parallel tool calls, subagents, and other concurrent work: every mypy
  process must receive its own unique `MYPY_CACHE_DIR` outside this Dropbox checkout,
  rather than using the repository's `.mypy_cache`.
- Tests: `pytest -q` (single file: `pytest taxonomy/db/test_helpers.py`).

## Coding Style & Naming

- Python 3.14+, 4-space indent, UTF-8.
- Formatting: Black; Linting: Ruff (target py314).
- Isolate I/O and network; keep core logic in `taxonomy/`.

## Testing Guidelines

- Tests must be deterministic and offline; mock external APIs in `taxonomy/apis/*`.
- Keep fast unit tests; larger integration tests live beside modules.
- Use clirm virtual models for testing.

## Security & Configuration Tips

- Avoid committing large datasets; reference them in `docs/`.
- Keep local paths/tokens out of VCS.
- Agents must run commands that may open the taxonomy database with `CLIRM_READONLY=1`
  unless the user has explicitly authorized that exact command to write to the database.
  The project Codex configuration sets this automatically.
- Use `CLIRM_READONLY=0` only for an explicitly authorized database-writing command or
  for tests that operate exclusively on isolated temporary/in-memory databases. Keep
  ordinary tests and all read-only audits at the default value.

## Writing data import scripts

- All one-off agent-generated outputs and scripts must be placed in the `recs/` folder.
  Put one-off scripts in `recs/scripts/` and their CE, Location, or recommendation JSONL
  output in `recs/manifests/`. Reserve `data_import/` for durable infrastructure and
  intentionally maintained importers.
- Accuracy is key. Make sure the output of your script matches the classification in the
  source exactly. Make sure page numbers are correct.

## General guidelines

- Do not edit the database unless expressly intructed to do so. By default, leave
  database changes to humans.
- When evaluating a taxonomic question, prefer to use articles that are already in the
  database and library. Agents may open library PDFs that are not cached locally. Adding
  those PDFs to the local cache and allowing the library to evict other cached copies as
  part of its normal cache management are authorized without asking first. For relevant
  references missing from the database, place any downloaded source files in
  `~/Desktop/PDFs/rec-staging/` by default, following the
  [add-article intake guidance](skills/add-article/SKILL.md#2-establish-source-identity).
  If you are unable to download a copy, include a link to the article in your response.
- `*Detail` tags must be only direct quotations from sources.
- In database comments, refer to sources using the `{<article name>}` syntax, like
  `{Agathaeromys nov.pdf} says X`.
