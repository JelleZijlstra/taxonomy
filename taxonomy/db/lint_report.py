"""Shared format and location for the saved all-model lint inventory."""

import json
from pathlib import Path

from taxonomy.db.models import BaseModel

DEFAULT_OUTPUT = (
    Path(__file__).parents[2] / "recs" / "manifests" / "model_lint_issues.jsonl"
)


def load_object_ids(path: Path) -> dict[type[BaseModel], list[int]]:
    """Read and deduplicate object references, preserving report order."""
    models_by_name = {model.__name__: model for model in BaseModel.__subclasses__()}
    ids_by_model: dict[type[BaseModel], list[int]] = {}
    seen: set[tuple[type[BaseModel], int]] = set()
    with path.open(encoding="utf-8") as file:
        for line_number, line in enumerate(file, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
                if row["schema_version"] != 1:
                    raise ValueError("unsupported schema_version")
                ref = row["object"]
                model = models_by_name[ref["model"]]
                object_id = ref["id"]
                if type(object_id) is not int or object_id <= 0:
                    raise ValueError("object id must be a positive integer")
            except (ValueError, KeyError, TypeError) as exc:
                raise ValueError(
                    f"{path}:{line_number}: invalid lint report row: {exc}"
                ) from exc
            key = (model, object_id)
            if key not in seen:
                seen.add(key)
                ids_by_model.setdefault(model, []).append(object_id)
    return ids_by_model
