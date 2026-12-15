"""ISSN syntax, media and metadata sources."""

import enum
import re


class ISSNKind(enum.IntEnum):
    print = 1
    electronic = 2
    other = 3


class ISSNSource(enum.IntEnum):
    crossref = 1
    jstor = 2

    @property
    def label(self) -> str:
        return "CrossRef" if self is ISSNSource.crossref else "JSTOR"


def is_valid_issn(value: str) -> bool:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{3}[0-9X]", value):
        return False
    digits = value.replace("-", "")
    return (
        sum(
            (10 if digit == "X" else int(digit)) * weight
            for digit, weight in zip(digits, range(8, 0, -1), strict=True)
        )
        % 11
        == 0
    )


def normalize_issn(value: str | None) -> str | None:
    """Normalize harmless formatting, but never invent a corrected check digit."""
    if value is None:
        return None
    value = value.strip().upper()
    if re.fullmatch(r"[0-9]{7}[0-9X]", value):
        value = f"{value[:4]}-{value[4:]}"
    return value if is_valid_issn(value) else None
