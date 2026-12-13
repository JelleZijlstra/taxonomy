# Codex recommendations

This directory holds local, reviewable artifacts produced by Codex. One-off extraction
and recommendation generators belong in `scripts/`. Generated JSONL recommendation, CE,
and Location manifests belong in `manifests/`. Write all MDD changefiles directly to
`changefiles/` with unique, descriptive names. Keep supporting material in `reports/`.
These local directories are ignored by Git and may be created as needed.

Review an MDD changefile from the repository root with
`python scripts/mdd_taxa.py --changefile recs/changefiles/example.jsonl --dry-run`.
Omitting `--dry-run` starts interactive live review and saves each confirmed edit
immediately. When all rows have been applied or already match, the command moves the
file to `changefiles/archive/`, preserving subdirectories and earlier versions. Skipped
or unfinished work stays active. Files outside the queue stay in place.

Durable import infrastructure and command-line entry points belong in `data_import/` and
`scripts/`. The recommendation applicator's implementation lives in
`taxonomy/applicator/`; its public entry point is `scripts/apply_recommendations.py`.
Recommendation manifests should be reviewed and dry-run there before any
human-authorized database write.
