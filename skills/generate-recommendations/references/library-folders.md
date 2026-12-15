# Library folder recommendations

Use the schema-version 2 `create_library_folder` action to create an empty directory
under the configured `launcher_path`. Retain the `missing_child_folder` finding and its
Taxon or Region as evidence. Record the catalog UUID and the filenames and Article IDs
of the supporting launchers immediately inside the existing parent.

```json
{
  "schema_version": 2,
  "action": "create_library_folder",
  "confidence": "high",
  "reason": "The existing children are families and three direct launchers concern Sciuridae.",
  "evidence": [
    {
      "kind": "missing_child_folder",
      "text": "Three direct launchers support Rodentia/Sciuridae."
    }
  ],
  "folder": "Rodentia/Sciuridae",
  "match": {
    "catalog_uuid": "00000000-0000-0000-0000-000000000001",
    "launchers": [
      { "filename": "Sciuridae-ecology.pdf.taxonomy", "article_id": 1 },
      { "filename": "Sciuridae-review.pdf.taxonomy", "article_id": 2 },
      { "filename": "Sciuridae-taxonomy.pdf.taxonomy", "article_id": 3 }
    ]
  }
}
```

Planning and execution require the same catalog, an existing parent, and at least three
matching direct launchers for a missing folder. A directory already present at the exact
destination counts as complete on retry. File, symlink, and case or Unicode path
collisions fail validation. The action leaves Articles and their launchers in place. Use
`relocate_article` for separately reviewed filing work.

Use `--review --review-manual --simulate-apply --dry-run`. Simulation reproduces the
checked inputs in its private launcher tree and creates directories there. Folder
actions have no database objects to lint.
