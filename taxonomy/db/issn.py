"""ISSN syntax and modulus-11 check digits."""

import re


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
